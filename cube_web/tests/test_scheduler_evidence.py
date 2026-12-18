import json
import subprocess
import sys
from pathlib import Path

import pytest

from cube_web.acceptance.scheduler_evidence import EvidenceError, assess_evidence


def load(count):
    return {
        "target_scenes": count, "observed_at": 50,
        "tasks": [
            {"task_id": str(i), "kind": "main", "owner_key": "big-user", "source_fingerprint": f"src-{i // 2}",
             "submitted_at": 1, "worker_started_at": 7 if i == 0 else 3, "terminal_at": 20,
             "status": "succeeded"}
            for i in range(count)
        ] + [
            {"task_id": "small", "kind": "small", "owner_key": "small-user", "submitted_at": 2,
             "worker_started_at": 5, "terminal_at": 8, "status": "succeeded"}
        ],
        "snapshots": [
            {"at": 0, "active_worker_ids": ["a"], "busy_worker_ids": [], "queued": 0, "oldest_wait_seconds": 0},
            {"at": 4, "active_worker_ids": ["a", "b"], "busy_worker_ids": ["b"], "queued": count - 4,
             "oldest_wait_seconds": 3},
            {"at": 21, "active_worker_ids": ["a", "b"], "busy_worker_ids": [], "queued": 0,
             "oldest_wait_seconds": 0},
            {"at": 40, "active_worker_ids": ["a"], "busy_worker_ids": [], "queued": 0, "oldest_wait_seconds": 0},
        ],
    }


def sample():
    return {
        "schema_version": 1,
        "load_runs": [load(count) for count in (10, 50, 100)],
        "independent_runs": [
            {"grid": grid, "bands": 4, "source_fingerprint": "gf1-same-scene",
             "partition_status": "succeeded", "submitted_at": 1,
             "first_worker_started_at": 2, "last_worker_finished_at": 9, "output_visible_at": 10,
             "quality": {"submitted_at": 15, "persisted_at": 16, "status": "pass",
                         "unique_grid_ids": ["l4:a", "l4:b", "l4:a"]},
             "ingested": True, "published": True}
            for grid in ("geohash", "mgrs", "isea4h")
        ],
    }


def test_metrics_keep_worker_and_end_to_end_separate_and_dedupe_quality_grids():
    result = assess_evidence(sample())
    assert result["observed_load_gates_pass"] and result["observed_independent_gates_pass"]
    assert "fault_recovery" in result["unverified_by_report"]
    load_case = result["load_runs"][0]
    assert load_case["distinct_sources"] == 5 and load_case["repeated_main_inputs"] == 5
    assert load_case["queue_wait_p95_seconds"] == 6
    assert load_case["terminal_p95_seconds"] == 19
    assert load_case["new_workers_did_work"] == 1
    scene = result["independent_runs"][0]
    assert scene["quality_grids_per_second"] == 2
    assert scene["worker_window_seconds"] == 7
    assert scene["end_to_end_seconds"] == 9


def test_fast_worker_does_not_imply_an_end_to_end_pass_or_publication():
    evidence = sample()
    evidence["independent_runs"][0].update(output_visible_at=14, published=False)
    result = assess_evidence(evidence)
    scene = result["independent_runs"][0]
    assert scene["worker_window_at_most_10_seconds"]
    assert not scene["end_to_end_at_most_10_seconds"]
    assert not scene["published"]
    assert not result["observed_independent_gates_pass"]


def test_launched_worker_without_work_is_not_evidence_of_effective_scale_out():
    evidence = sample()
    for load_case in evidence["load_runs"]:
        load_case["snapshots"][1]["busy_worker_ids"] = ["a"]
    result = assess_evidence(evidence)
    assert result["load_runs"][0]["expanded"]
    assert not result["observed_load_gates_pass"]


@pytest.mark.parametrize("modify", [
    lambda d: d["load_runs"][1]["tasks"][1].update(task_id="0"),
    lambda d: d["load_runs"][1]["tasks"][0].update(terminal_at=0),
    lambda d: d["load_runs"][1]["tasks"][0].update(status=[]),
    lambda d: d["load_runs"][1]["tasks"][0].update(worker_started_at=None),
    lambda d: d["load_runs"][1]["tasks"][0].update(status="queued", terminal_at=None),
    lambda d: d["load_runs"][1]["tasks"][0].update(kind={"bad": "type"}),
    lambda d: d["independent_runs"][0]["quality"].update(status=["pass"]),
    lambda d: d["independent_runs"][0].update(first_worker_started_at=None),
    lambda d: d["independent_runs"][0].update(source_fingerprint="different"),
    lambda d: d["independent_runs"][0].update(last_worker_finished_at=float("nan")),
])
def test_incomplete_or_inconsistent_evidence_is_invalid(modify):
    evidence = sample()
    modify(evidence)
    with pytest.raises(EvidenceError):
        assess_evidence(evidence)


def test_cli_distinguishes_failed_gates_from_invalid_evidence(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts" / "check_scheduler_evidence.py"
    raw = tmp_path / "evidence.json"
    evidence = sample()
    for expected, change in (
        (0, lambda: None),
        (1, lambda: evidence["independent_runs"][0].update(ingested=False, published=False)),
        (2, lambda: evidence["independent_runs"][0].update(source_fingerprint=None)),
    ):
        change()
        raw.write_text(json.dumps(evidence), encoding="utf-8")
        run = subprocess.run([sys.executable, str(script), str(raw)], capture_output=True, text=True, check=False)
        assert run.returncode == expected, run.stderr
    raw.write_text("{", encoding="utf-8")
    bad = subprocess.run([sys.executable, str(script), str(raw)], capture_output=True, text=True, check=False)
    assert bad.returncode == 2


def test_unexpected_cancellation_is_not_successful_load_completion():
    evidence = sample()
    evidence["load_runs"][0]["tasks"][0].update(status="cancelled")
    assert not assess_evidence(evidence)["observed_load_gates_pass"]


def test_contraction_needs_a_distinct_post_drain_witness():
    evidence = sample()
    evidence["load_runs"][0]["snapshots"].pop(2)
    result = assess_evidence(evidence)
    assert result["load_runs"][0]["drained"]
    assert not result["load_runs"][0]["contracted_after_drain"]
    assert not result["observed_load_gates_pass"]


def test_small_task_that_starts_before_main_backlog_is_not_fairness_evidence():
    evidence = sample()
    evidence["load_runs"][0]["tasks"][-1].update(submitted_at=0, worker_started_at=0.5)
    assert not assess_evidence(evidence)["observed_load_gates_pass"]


@pytest.mark.parametrize("modify", [
    lambda r: r["quality"].update(submitted_at=0, persisted_at=1),
    lambda r: r.update(published=True, ingested=False),
    lambda r: r.update(partition_status="failed", output_visible_at=None),
])
def test_impossible_downstream_chronology_cannot_pass(modify):
    evidence = sample()
    modify(evidence["independent_runs"][0])
    with pytest.raises(EvidenceError):
        assess_evidence(evidence)


def test_failed_partition_needs_no_fabricated_quality_record():
    evidence = sample()
    evidence["independent_runs"][0].update(
        partition_status="failed", output_visible_at=None, quality=None, ingested=False, published=False,
    )
    result = assess_evidence(evidence)
    assert result["independent_runs"][0]["quality_grids_per_second"] is None
    assert not result["observed_independent_gates_pass"]


def test_new_worker_busy_only_after_workload_finishes_is_not_evidence():
    evidence = sample()
    for load_case in evidence["load_runs"]:
        load_case["snapshots"][1]["busy_worker_ids"] = ["a"]
        load_case["snapshots"][2]["busy_worker_ids"] = ["b"]
    assert not assess_evidence(evidence)["observed_load_gates_pass"]
