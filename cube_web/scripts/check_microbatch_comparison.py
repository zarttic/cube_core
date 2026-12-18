"""Offline comparison of a matched singleton and compatible logical microbatch run."""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

_DIGEST = re.compile(r"[0-9a-f]{64}")
_MAX_TRACE_BYTES = 16 * 1024 * 1024


def _time(value: Any) -> float:
    if type(value) not in (int, float) or not 0 <= value <= 10**13 or not math.isfinite(value):
        raise ValueError("timestamps must be finite seconds from the same experiment clock")
    return float(value)


def _digest(value: Any) -> str:
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise ValueError("expected a redacted SHA-256 digest")
    return value


def _id(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 192:
        raise ValueError("missing or invalid actual task/Job identity")
    return value


def _peak(value: Any) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError("record positive measured RSS bytes and database connection peaks")
    return value


def _run(
    run: Any, *, singleton: bool, conditions: str,
) -> tuple[dict[str, tuple[Any, ...]], dict[str, int | float], set[str], set[str]]:
    if not isinstance(run, dict) or not isinstance(run.get("tasks"), list):
        raise ValueError("run must contain original business task records")
    if _digest(run.get("conditions_sha256")) != conditions:
        raise ValueError("the two measurements must use the same recorded comparison conditions")
    tasks: dict[str, tuple[Any, ...]] = {}
    job_scopes: dict[str, set[tuple[str, str]]] = defaultdict(set)
    job_counts: dict[str, int] = defaultdict(int)
    ids: set[str] = set()
    waits, submits, finishes = [], [], []
    for row in run["tasks"]:
        if not isinstance(row, dict) or row.get("status") != "succeeded":
            raise ValueError("measure normal successful workloads separately from fault runs")
        task_id = _id(row.get("task_id"))
        case = _digest(row.get("work_fingerprint"))
        scope = (_digest(row.get("owner_key")), _digest(row.get("authority_scope")))
        job = _id(row.get("ray_submission_id"))
        output = _digest(row.get("semantic_output_sha256"))
        a, b, c = (_time(row.get(k)) for k in ("accepted_at", "worker_started_at", "terminal_at"))
        if case in tasks or task_id in ids or not a <= b <= c:
            raise ValueError("encountered duplicate work/attempt identity or invalid chronology")
        tasks[case] = (*scope, output)
        ids.add(task_id)
        waits.append(b - a)
        submits.append(a)
        finishes.append(c)
        job_scopes[job].add(scope)
        job_counts[job] += 1
    if not 2 <= len(tasks) <= 5000:
        raise ValueError("record at least two distinct successful workloads in each arm (max 5000)")
    if any(len(scopes) != 1 for scopes in job_scopes.values()):
        raise ValueError("one Ray Job mixed different owners or authorization scopes")
    if singleton and any(count != 1 for count in job_counts.values()):
        raise ValueError("singleton comparison arm shared a Ray Job across multiple attempts")
    if not singleton and (max(job_counts.values()) <= 1 or max(job_counts.values()) > 4):
        raise ValueError("group arm must observe an actual compatible group of 2–4 original tasks")
    start, end = min(submits), max(finishes)
    first = _time(run.get("first_resource_sample_at"))
    last = _time(run.get("last_resource_sample_at"))
    count = run.get("resource_samples")
    if not first <= start < end <= last or type(count) is not int or count < 2:
        raise ValueError("resource sampling window must cover each run")
    waits.sort()
    return tasks, {
        "tasks": len(tasks), "ray_jobs": len(job_counts), "queue_wait_p95_seconds": waits[math.ceil(len(waits) * .95) - 1],
        "measured_window_seconds": end - start, "scenes_per_second": len(tasks) / (end - start),
        "driver_rss_bytes_peak": _peak(run.get("driver_rss_bytes_peak")),
        "db_connections_peak": _peak(run.get("db_connections_peak")),
    }, ids, set(job_counts)


def summarize(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or type(value.get("schema_version")) is not int or value["schema_version"] != 1:
        raise ValueError("expected version 1 microbatch comparison")
    conditions = _digest(value.get("matching_conditions_sha256"))
    singleton, baseline, single_attempts, single_jobs = _run(
        value.get("singleton"), singleton=True, conditions=conditions,
    )
    grouped, microbatch, group_attempts, group_jobs = _run(
        value.get("microbatch"), singleton=False, conditions=conditions,
    )
    if single_attempts & group_attempts or single_jobs & group_jobs:
        raise ValueError("the two arms must use independently observed task and Ray Job IDs")
    if singleton != grouped:
        raise ValueError("the two arms differ in work, owner/authorization cohort, or actual semantic output")
    return {
        "same_work_and_semantic_output": True,
        "ray_jobs_saved": baseline["ray_jobs"] - microbatch["ray_jobs"],
        "singleton": baseline,
        "microbatch": microbatch,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    try:
        with args.trace.open("rb") as stream:
            encoded = stream.read(_MAX_TRACE_BYTES + 1)
        if len(encoded) > _MAX_TRACE_BYTES:
            raise ValueError("trace exceeds the 16 MiB input limit")
        result = summarize(json.loads(encoded))
    except (OSError, ValueError, TypeError, OverflowError) as exc:
        print(f"invalid evidence: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
