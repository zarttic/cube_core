"""Evaluate recorded #56 evidence offline without connecting to cluster services."""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cube_split.partition_timing import entity_compute_window

TERMINAL = {"succeeded", "failed", "cancelled"}
GRID_METHOD = {"geohash": "logical", "mgrs": "logical", "isea4h": "entity"}


class EvidenceError(ValueError):
    """Input is incomplete or not a valid comparable measurement."""


def _seconds(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise EvidenceError(f"{field} must be finite nonnegative seconds")
    try:
        seconds = float(value)
    except OverflowError as exc:
        raise EvidenceError(f"{field} is too large") from exc
    if not math.isfinite(seconds) or seconds < 0:
        raise EvidenceError(f"{field} must be finite nonnegative seconds")
    return seconds


def _integer(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise EvidenceError(f"{field} must be a nonnegative integer")
    return value


def _label(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EvidenceError(f"{field} must be nonempty text")
    return value.strip()


def _rows(value: Any, field: str) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not value or not all(isinstance(row, dict) for row in value):
        raise EvidenceError(f"{field} must be a nonempty object array")
    return value


def _elapsed(row: dict[str, Any], start: str, end: str, *, allow_equal: bool = True) -> float:
    begin = _seconds(row.get(start), start)
    finish = _seconds(row.get(end), end)
    if finish < begin or (not allow_equal and finish == begin):
        raise EvidenceError(f"{end} must follow {start}")
    return finish - begin


def _p95(samples: list[float]) -> float | None:
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1] if samples else None


def _load_report(trace: dict[str, Any]) -> dict[str, Any]:
    tasks = _rows(trace.get("tasks"), "tasks")
    samples = _rows(trace.get("snapshots"), "snapshots")
    count = _integer(trace.get("target_scenes"), "target_scenes")
    if count not in {10, 50, 100}:
        raise EvidenceError("target_scenes must be one of 10, 50, 100")
    task_ids = [_label(row.get("task_id"), "task_id") for row in tasks]
    if len(set(task_ids)) != len(task_ids):
        raise EvidenceError("task_id cannot repeat; record retries on the same task")
    scene_keys = {
        _label(row.get("source_fingerprint"), "source_fingerprint")
        for row in tasks if row.get("kind") == "main"
    }
    main_count = sum(row.get("kind") == "main" for row in tasks)
    if main_count != count:
        raise EvidenceError("expected exactly target_scenes main inputs; record small jobs separately")

    observed_at = _seconds(trace.get("observed_at"), "observed_at")
    waits: list[float] = []
    end_to_end: list[float] = []
    starts: list[float] = []
    small_starts: list[tuple[str, float]] = []
    main_owners: set[str] = set()
    main_tasks: list[dict[str, Any]] = []
    main_succeeded = 0
    finishes: list[float] = []
    succeeded = failed = cancelled = 0
    for row in tasks:
        if row.get("kind") not in ("main", "small"):
            raise EvidenceError("task kind must be main or small")
        owner = _label(row.get("owner_key"), "owner_key")
        if row["kind"] == "main":
            main_owners.add(owner)
            main_tasks.append(row)
        submit = _seconds(row.get("submitted_at"), "submitted_at")
        if submit > observed_at:
            raise EvidenceError("submitted_at exceeds observed_at")
        starts.append(submit)
        state = row.get("status")
        if not isinstance(state, str) or state not in (*TERMINAL, "queued", "running"):
            raise EvidenceError("unknown task status")
        started = row.get("worker_started_at") is not None
        if (state in {"running", "succeeded"} and not started) or (state == "queued" and started):
            raise EvidenceError("task status conflicts with worker_started_at evidence")
        if started:
            waits.append(_elapsed(row, "submitted_at", "worker_started_at"))
            if row["worker_started_at"] > observed_at:
                raise EvidenceError("worker_started_at exceeds observed_at")
            if row["kind"] == "small":
                small_starts.append((owner, row["worker_started_at"]))
        if state in TERMINAL:
            end_to_end.append(_elapsed(row, "submitted_at", "terminal_at"))
            if row["terminal_at"] > observed_at:
                raise EvidenceError("terminal_at exceeds observed_at")
            if row.get("worker_started_at") is not None and row["worker_started_at"] > row["terminal_at"]:
                raise EvidenceError("worker_started_at exceeds terminal_at")
            if row["kind"] == "main":
                finishes.append(row["terminal_at"])
                main_succeeded += state == "succeeded"
            succeeded += state == "succeeded"
            failed += state == "failed"
            cancelled += state == "cancelled"
        elif row.get("terminal_at") is not None:
            raise EvidenceError("nonterminal task cannot have terminal_at")
    if observed_at <= min(starts):
        raise EvidenceError("observation span must be positive")

    worker_counts: list[int] = []
    snapshot_times: list[float] = []
    queue_counts: list[int] = []
    earliest_worker_ids: set[str] = set()
    seen_backlog = False
    new_worker_jobs: set[str] = set()
    previous = -1.0
    max_wait = 0.0
    for i, row in enumerate(samples):
        at = _seconds(row.get("at"), "snapshot.at")
        if at <= previous or at > observed_at:
            raise EvidenceError("snapshots must be strictly ordered and within observation")
        ids = row.get("active_worker_ids")
        busy = row.get("busy_worker_ids")
        if not isinstance(ids, list) or not isinstance(busy, list):
            raise EvidenceError("snapshots require active_worker_ids and busy_worker_ids")
        active = {_label(x, "worker_id") for x in ids}
        assigned = {_label(x, "busy_worker_id") for x in busy}
        if not assigned <= active:
            raise EvidenceError("busy_worker_ids must be among active_worker_ids")
        queued = _integer(row.get("queued"), "snapshot.queued")
        if i == 0:
            if at >= min(starts) or queued:
                raise EvidenceError("initial snapshot must precede submission and have an empty queue")
            earliest_worker_ids = active
        seen_backlog = seen_backlog or queued > 0
        if seen_backlog and any(
            task["submitted_at"] <= at and (task.get("terminal_at") is None or at < task["terminal_at"])
            for task in tasks
        ):
            new_worker_jobs.update(assigned - earliest_worker_ids)
        snapshot_times.append(at)
        worker_counts.append(len(active))
        queue_counts.append(queued)
        max_wait = max(max_wait, _seconds(row.get("oldest_wait_seconds"), "snapshot.oldest_wait_seconds"))
        previous = at

    baseline = worker_counts[0]
    peak = max(worker_counts)
    unfinished = len(tasks) - succeeded - failed - cancelled
    distinct_scenes = len(scene_keys)
    load_start = min(starts)
    observed_span = observed_at - load_start
    accepted_per_second = len(tasks) / observed_span
    succeeded_per_second = succeeded / observed_span
    expanded = peak > baseline
    last_terminal = max(
        (row["terminal_at"] for row in tasks if row["status"] in TERMINAL), default=observed_at
    )
    drained = queue_counts[-1] == 0 and unfinished == 0 and previous >= last_terminal
    drain_index = next(
        (i for i, at in enumerate(snapshot_times) if at >= last_terminal and queue_counts[i] == 0), None
    ) if drained else None
    contracted = (
        expanded and drain_index is not None and worker_counts[-1] <= baseline
        and any(workers > baseline for workers in worker_counts[drain_index:-1])
    )
    other_user_started_during_backlog = any(
        owner not in main_owners and any(
            row["submitted_at"] <= at < row["terminal_at"]
            and (row.get("worker_started_at") is None or at < row["worker_started_at"])
            for row in main_tasks
        )
        for owner, at in small_starts
    ) if len(finishes) == main_count else False
    return {
        "target_scenes": count,
        "distinct_sources": distinct_scenes,
        "repeated_main_inputs": main_count - distinct_scenes,
        "total_tasks": len(tasks),
        "succeeded": succeeded,
        "main_succeeded": main_succeeded,
        "failed": failed,
        "cancelled": cancelled,
        "unfinished": unfinished,
        "failure_rate": failed / len(tasks),
        "observed_seconds": observed_span,
        "accepted_per_observed_second": accepted_per_second,
        "succeeded_per_observed_second": succeeded_per_second,
        "queue_peak": max(queue_counts),
        "oldest_wait_seconds_peak": max_wait,
        "queue_wait_p95_seconds": _p95(waits),
        "terminal_p95_seconds": _p95(end_to_end),
        "worker_counts": {"initial": baseline, "peak": peak, "final": worker_counts[-1]},
        "expanded": expanded,
        "new_workers_did_work": len(new_worker_jobs),
        "drained": drained,
        "contracted_after_drain": contracted,
        "other_user_small_started_during_backlog": other_user_started_during_backlog,
    }


def _timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise EvidenceError(f"{field} must be an ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise EvidenceError(f"{field} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise EvidenceError(f"{field} must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def _entity_compute_report(row: dict[str, Any], *, outer_window_seconds: float | None) -> dict[str, Any]:
    expected = row.get("entity_worker_count")
    if isinstance(expected, bool) or not isinstance(expected, int) or expected <= 0:
        raise EvidenceError("succeeded entity partition requires a positive entity_worker_count")
    records = row.get("entity_workers")
    if not isinstance(records, list) or not records or not all(isinstance(record, dict) for record in records):
        raise EvidenceError("succeeded entity partition requires actual entity_workers records")
    if len(records) != expected:
        raise EvidenceError("entity_worker_count must match the recorded entity_workers")
    starts: list[datetime] = []
    finishes: list[datetime] = []
    for index, record in enumerate(records):
        if record.get("scope") != "raster_worker":
            raise EvidenceError("entity_workers must contain raster_worker timing records")
        started = _timestamp(record.get("started_at"), f"entity_workers[{index}].started_at")
        finished = _timestamp(record.get("finished_at"), f"entity_workers[{index}].finished_at")
        if finished < started:
            raise EvidenceError("entity worker finished_at must not precede started_at")
        starts.append(started)
        finishes.append(finished)
    window = entity_compute_window(records)
    if window is None:
        raise EvidenceError("entity_workers require complete valid entity_compute_intervals")
    union_start, union_finish, union_seconds = window
    if union_finish < union_start or union_seconds < 0:
        raise EvidenceError("entity compute intervals are invalid")
    worker_start = min(starts)
    worker_finish = max(finishes)
    if union_start < worker_start or union_finish > worker_finish:
        raise EvidenceError("entity compute intervals must stay within the entity worker bounds")
    worker_window = (worker_finish - worker_start).total_seconds()
    union_window = (union_finish - union_start).total_seconds()
    if outer_window_seconds is None or outer_window_seconds <= 0:
        raise EvidenceError("succeeded entity partition requires a positive outer worker window")
    if abs(worker_window - outer_window_seconds) > 1e-6:
        raise EvidenceError("entity worker span must match the outer worker time bounds")
    if union_window > worker_window + 1e-6 or float(union_seconds) > worker_window + 1e-6:
        raise EvidenceError("entity compute intervals exceed the recorded entity worker bounds")
    return {
        "seconds": float(union_seconds),
        "started_at": union_start,
        "finished_at": union_finish,
        "worker_count": len(records),
    }


def _single_report(row: dict[str, Any]) -> dict[str, Any]:
    grid = _label(row.get("grid"), "grid").lower()
    if grid not in GRID_METHOD:
        raise EvidenceError("unsupported grid")
    if _integer(row.get("bands"), "bands") != 4:
        raise EvidenceError("independent tests require the same four-band scene")
    source = _label(row.get("source_fingerprint"), "source_fingerprint")
    state = row.get("partition_status")
    visible = row.get("output_visible_at")
    if not isinstance(state, str) or state not in TERMINAL:
        raise EvidenceError("independent partition must be terminal")
    if state == "succeeded" and visible is None:
        raise EvidenceError("succeeded partition requires output visibility evidence")
    if state != "succeeded" and visible is not None:
        raise EvidenceError("failed/cancelled partition cannot supply successful visibility evidence")
    end_to_end = _elapsed(row, "submitted_at", "output_visible_at") if visible is not None else None
    if state == "succeeded" and any(row.get(k) is None for k in ("first_worker_started_at", "last_worker_finished_at")):
        raise EvidenceError("succeeded partition requires both worker window timestamps")
    workers = (
        _elapsed(row, "first_worker_started_at", "last_worker_finished_at")
        if state == "succeeded" else None
    )
    if workers is not None and not (
        row["submitted_at"] <= row["first_worker_started_at"] <= row["last_worker_finished_at"] <= visible
    ):
        raise EvidenceError("worker and output evidences must share a consistent clock")
    entity_compute = None
    if state == "succeeded" and GRID_METHOD[grid] == "entity":
        if row.get("output_fingerprint") is None:
            raise EvidenceError("succeeded entity partition requires output_fingerprint evidence")
        entity_compute = _entity_compute_report(row, outer_window_seconds=workers)
    if entity_compute is not None:
        window_gate = 0 < entity_compute["seconds"] <= 10
    else:
        window_gate = workers is not None and 0 < workers <= 10
    if not isinstance(row.get("ingested"), bool) or not isinstance(row.get("published"), bool):
        raise EvidenceError("ingested and published must be true or false")
    ingested = row["ingested"]
    published = row["published"]
    if (published and not ingested) or (ingested and state != "succeeded"):
        raise EvidenceError("publication requires successful ingest of a successful partition")
    quality = row.get("quality")
    unique_grid_count = 0
    quality_wall = quality_seconds = rate = None
    quality_pass = False
    if quality is not None or state == "succeeded":
        if not isinstance(quality, dict):
            raise EvidenceError("successful partition requires quality evidence")
        if visible is None or _seconds(quality.get("submitted_at"), "quality.submitted_at") < visible:
            raise EvidenceError("quality cannot run before partition output is visible")
        identifiers = quality.get("unique_grid_ids")
        if not isinstance(identifiers, list):
            raise EvidenceError("quality.unique_grid_ids must be an array of canonical grid identifiers")
        unique_grid_count = len({_label(x, "quality grid id") for x in identifiers})
        quality_wall = _elapsed(quality, "submitted_at", "persisted_at", allow_equal=False)
        wait = _seconds(quality.get("download_wait_sec", 0), "quality.download_wait_sec")
        if wait >= quality_wall:
            raise EvidenceError("quality.download_wait_sec must be less than the quality window")
        quality_seconds = quality_wall - wait
        rate = unique_grid_count / quality_seconds
        quality_status = quality.get("status")
        if quality_status not in ("pass", "warn", "fail", "error", "cancelled"):
            raise EvidenceError("quality status must be terminal")
        quality_pass = rate >= 2 and quality_status in ("pass", "warn")
    return {
        "grid": grid,
        "partition_method": GRID_METHOD[grid],
        "source_fingerprint": source,
        "output_fingerprint": _label(row["output_fingerprint"], "output fingerprint") if row.get("output_fingerprint") is not None else None,
        "partition_status": state,
        "end_to_end_seconds": end_to_end,
        "worker_window_seconds": workers,
        "end_to_end_at_most_10_seconds": end_to_end is not None and end_to_end <= 10,
        "worker_window_at_most_10_seconds": workers is not None and 0 < workers <= 10,
        "entity_compute_seconds": entity_compute["seconds"] if entity_compute is not None else None,
        "entity_compute_at_most_10_seconds": (
            entity_compute is not None and window_gate
        ),
        "entity_worker_count": entity_compute["worker_count"] if entity_compute is not None else None,
        "partition_window_at_most_10_seconds": window_gate,
        "quality_unique_grid_count": unique_grid_count,
        "quality_wall_seconds": quality_wall,
        "quality_seconds": quality_seconds,
        "quality_grids_per_second": rate,
        "quality_at_least_2_grids_per_second": quality_pass,
        "ingested": ingested,
        "published": published,
    }


def assess_evidence(document: Any) -> dict[str, Any]:
    if not isinstance(document, dict) or type(document.get("schema_version")) is not int or document["schema_version"] != 1:
        raise EvidenceError("scheduler evidence schema_version must be 1")
    loads = [_load_report(row) for row in _rows(document.get("load_runs"), "load_runs")]
    if {r["target_scenes"] for r in loads} != {10, 50, 100} or len(loads) != 3:
        raise EvidenceError("exactly one trace is required for each load: 10, 50, 100")
    singles = [_single_report(row) for row in _rows(document.get("independent_runs"), "independent_runs")]
    if {r["grid"] for r in singles} != set(GRID_METHOD) or len(singles) != 3:
        raise EvidenceError("exactly one independent result is required for each production grid")
    if len({r["source_fingerprint"] for r in singles}) != 1:
        raise EvidenceError("independent runs must share the same source fingerprint")
    return {
        "schema_version": 1,
        "load_runs": sorted(loads, key=lambda row: row["target_scenes"]),
        "independent_runs": singles,
        "observed_load_gates_pass": all(
            r["expanded"] and r["new_workers_did_work"] > 0 and r["contracted_after_drain"]
            and r["succeeded"] == r["total_tasks"] and r["main_succeeded"] == r["target_scenes"]
            and r["other_user_small_started_during_backlog"]
            for r in loads
        ),
        "observed_independent_gates_pass": all(
            r["partition_window_at_most_10_seconds"]
            and r["quality_at_least_2_grids_per_second"] and r["ingested"] and r["published"]
            for r in singles
        ),
        # This report alone cannot establish failure recovery or data integrity.
        "unverified_by_report": ["fault_recovery", "grid_and_pixel_parity", "isolation", "clock_sync", "resource_peaks"],
    }


_REQUIRED_FAULTS = {
    "dispatcher_restart", "duplicate_claim", "cancel", "worker_exit", "storage_unavailable",
}
_REQUIRED_DIGESTS = {"grid_ids", "indexes", "objects", "pixels", "mask"}


def _fault_recovery(rows: Any) -> dict[str, Any]:
    faults = _rows(rows, "fault_runs")
    names = [_label(row.get("fault"), "fault") for row in faults]
    if len(names) != len(_REQUIRED_FAULTS) or set(names) != _REQUIRED_FAULTS:
        raise EvidenceError("fault_runs must include each required failure injection exactly once")
    result = {}
    for name, case in zip(names, faults, strict=True):
        affected = case.get("accepted_task_ids")
        if not isinstance(affected, list) or not affected:
            raise EvidenceError("fault requires an independent list of already accepted task IDs")
        task_ids = {_label(item, "accepted task ID") for item in affected}
        if len(task_ids) != len(affected):
            raise EvidenceError("fault accepted task IDs must be distinct")
        expected_cancel = case.get("expected_cancelled_task_ids", [])
        if not isinstance(expected_cancel, list):
            raise EvidenceError("fault expected_cancelled_task_ids must be an array")
        cancelled_ids = {_label(item, "expected cancelled task ID") for item in expected_cancel}
        if (
            len(cancelled_ids) != len(expected_cancel) or not cancelled_ids <= task_ids
            or (name == "cancel") != bool(cancelled_ids)
        ):
            raise EvidenceError("only the cancel injection may name distinct expected cancellations")
        outcomes = _rows(case.get("outcomes"), "fault outcomes")
        observed = [_label(row.get("task_id"), "observed task ID") for row in outcomes]
        if len(set(observed)) != len(observed) or not set(observed) <= task_ids:
            raise EvidenceError("fault outcomes contain duplicate or unrelated task IDs")
        stop = _seconds(case.get("observed_until"), "fault observed_until")
        injected = _seconds(case.get("injected_at"), "fault injected_at")
        recovery_window = _elapsed(case, "injected_at", "observed_until", allow_equal=False)
        safe = True
        successes = cancellations = 0
        singleton_id_owner: dict[str, str] = {}
        for row in outcomes:
            status = row.get("status")
            if status not in ("succeeded", "cancelled", "failed"):
                raise EvidenceError("fault outcomes must record terminal statuses")
            when = _seconds(row.get("terminal_at"), "fault terminal_at")
            if not injected <= when <= stop:
                raise EvidenceError("fault outcome must be observed after injection within its observation")
            count = _integer(row.get("successful_versions"), "successful_versions")
            publications = _integer(row.get("publications"), "publications")
            reservations = _integer(row.get("unreleased_reservations"), "unreleased_reservations")
            successes += status == "succeeded"
            cancellations += status == "cancelled"
            expected_status = "cancelled" if row["task_id"].strip() in cancelled_ids else "succeeded"
            ids = row.get("ray_submission_ids")
            if not isinstance(ids, list):
                raise EvidenceError("fault outcome must record observed Ray submission IDs")
            unique_ids = {_label(job, "observed Ray submission ID") for job in ids}
            if unique_ids:
                task_id = row["task_id"].strip()
                for job in unique_ids:
                    if singleton_id_owner.setdefault(job, task_id) != task_id:
                        raise EvidenceError("different singleton tasks cannot share one Ray submission ID")
                remote_end = _seconds(row.get("ray_terminal_at"), "ray_terminal_at")
                released = _seconds(row.get("reservation_released_at"), "reservation_released_at")
                if released > stop or remote_end > stop:
                    raise EvidenceError("fault observed terminal/release timestamps exceed observation")
                lifecycle_ok = len(unique_ids) == 1 and injected <= remote_end <= released and when <= released
            else:
                lifecycle_ok = (expected_status == "cancelled" and row.get("ray_terminal_at") is None
                                and row.get("reservation_released_at") is None)
            safe = (safe and lifecycle_ok and status == expected_status and publications <= 1 and reservations == 0
                    and count == (1 if status == "succeeded" else 0) and publications <= count)
        result[name] = {
            "observed_seconds": recovery_window,
            "accepted": len(task_ids),
            "terminal": len(observed),
            "succeeded": successes,
            "cancelled": cancellations,
            "pass": set(observed) == task_ids and safe,
        }
    return result


def _integrity_report(rows: Any, timed: list[dict[str, Any]]) -> list[dict[str, Any]]:
    result = []
    observed = _rows(rows, "integrity_runs")
    grids = [_label(row.get("grid"), "integrity grid") for row in observed]
    if len(grids) != len(GRID_METHOD) or set(grids) != set(GRID_METHOD):
        raise EvidenceError("integrity needs exactly one row for each production grid")
    reference_by_grid = {item["grid"]: item for item in timed}
    for row in observed:
        grid = _label(row.get("grid"), "integrity grid")
        reference = reference_by_grid[grid]
        if row.get("source_fingerprint") != reference["source_fingerprint"]:
            raise EvidenceError("integrity evidence does not match the independently timed source")
        if _label(row.get("output_fingerprint"), "integrity output fingerprint") != _label(
            reference.get("output_fingerprint"), "timed output fingerprint",
        ):
            raise EvidenceError("integrity evidence does not match the independently timed output")
        expected = row.get("expected_sha256")
        actual = row.get("actual_sha256")
        if (
            not isinstance(expected, dict) or not isinstance(actual, dict)
            or set(expected) != _REQUIRED_DIGESTS or set(actual) != _REQUIRED_DIGESTS
        ):
            raise EvidenceError("integrity needs expected and actual grid/index/object/pixel/mask SHA-256")
        if any(not isinstance(x, str) or re.fullmatch("[0-9a-f]{64}", x) is None
               for x in (*expected.values(), *actual.values())):
            raise EvidenceError("integrity digests must be lowercase SHA-256")
        checked = _integer(row.get("compared_pixels"), "compared_pixels")
        matches = {key: expected[key] == actual[key] for key in sorted(_REQUIRED_DIGESTS)}
        grid_index_parity = matches["grid_ids"] and matches["indexes"]
        pixel_mask_parity = matches["pixels"] and matches["mask"]
        result.append({
            "grid": grid,
            "compared_pixels": checked,
            "matches": matches,
            "grid_index_parity": grid_index_parity,
            "pixel_mask_parity": pixel_mask_parity,
            "pass": (
                reference["partition_status"] == "succeeded"
                and checked > 0
                and all(matches.values())
                and grid_index_parity
                and pixel_mask_parity
            ),
        })
    return result


def _peak_resources(rows: Any, loads: list[dict[str, Any]]) -> list[dict[str, int | float]]:
    peaks = _rows(rows, "load_resource_peaks")
    levels = [_integer(x.get("target_scenes"), "peak target_scenes") for x in peaks]
    if len(levels) != 3 or set(levels) != {10, 50, 100}:
        raise EvidenceError("resource peaks must cover 10/50/100 scene loads")
    report = []
    by_size = {entry["target_scenes"]: entry for entry in loads}
    for row in peaks:
        window = by_size[row["target_scenes"]]
        tasks = window["tasks"]
        started = _seconds(row.get("first_sample_at"), "first_sample_at")
        ended = _seconds(row.get("last_sample_at"), "last_sample_at")
        first_submitted = min(task["submitted_at"] for task in tasks)
        last_observed = max(
            task["terminal_at"] if task.get("terminal_at") is not None else window["observed_at"]
            for task in tasks
        )
        if not started <= first_submitted <= last_observed <= ended <= window["observed_at"]:
            raise EvidenceError("resource sampling window must cover the recorded workload")
        sample_count = _integer(row.get("samples"), "resource samples")
        cpu = _integer(row.get("cpu_millicores_peak"), "cpu_millicores_peak")
        rss = _integer(row.get("worker_rss_bytes_peak"), "worker_rss_bytes_peak")
        connections = _integer(row.get("db_connections_peak"), "db_connections_peak")
        if sample_count < 2 or not cpu or not rss or not connections:
            raise EvidenceError("resource peaks need positive sampled CPU/RSS/connection measurements")
        report.append({"target_scenes": row["target_scenes"], "samples": sample_count,
                       "cpu_millicores_peak": cpu, "worker_rss_bytes_peak": rss, "db_connections_peak": connections,
                       "first_sample_at": started, "last_sample_at": ended})
    return sorted(report, key=lambda item: item["target_scenes"])


def assess_extended_evidence(document: Any) -> dict[str, Any]:
    """Measure additional gates from captured observations, not live cluster state."""
    report = assess_evidence(document)
    faults = _fault_recovery(document.get("fault_runs"))
    integrity = _integrity_report(document.get("integrity_runs"), report["independent_runs"])
    peaks = _peak_resources(document.get("load_resource_peaks"), document["load_runs"])
    report.update({
        "fault_runs": faults,
        "integrity_runs": integrity,
        "load_resource_peaks": peaks,
        "observed_extended_gates_pass": all(row["pass"] for row in faults.values()) and all(row["pass"] for row in integrity),
        "unverified_by_report": ["trace_provenance", "isolation", "clock_sync"],
    })
    return report


def read_evidence(path: Path, *, extended: bool = False) -> dict[str, Any]:
    document = json.loads(path.read_text(encoding="utf-8"))
    return assess_extended_evidence(document) if extended else assess_evidence(document)
