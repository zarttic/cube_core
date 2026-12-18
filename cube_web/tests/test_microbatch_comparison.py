import importlib.util
from pathlib import Path

import pytest

SPEC = importlib.util.spec_from_file_location(
    "check_microbatch_comparison", Path(__file__).parents[1] / "scripts" / "check_microbatch_comparison.py",
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def _evidence():
    a = [
        {"task_id": f"task-{i}", "work_fingerprint": char * 64, "semantic_output_sha256": "a" * 64,
         "owner_key": "b" * 64, "authority_scope": "c" * 64, "status": "succeeded",
         "accepted_at": 5, "worker_started_at": 8, "terminal_at": 15, "ray_submission_id": f"job-{i}"}
        for i, char in enumerate("def")
    ]
    b = [dict(row, task_id=f"grouped-{i}", ray_submission_id="actual-microbatch-ray-id", worker_started_at=9)
         for i, row in enumerate(a)]
    options = {"conditions_sha256": "f" * 64, "first_resource_sample_at": 4, "last_resource_sample_at": 16, "resource_samples": 3,
               "driver_rss_bytes_peak": 512, "db_connections_peak": 2}
    return {"schema_version": 1, "matching_conditions_sha256": "f" * 64,
            "singleton": dict(options, tasks=a), "microbatch": dict(options, tasks=b)}


def test_comparison_reports_observed_job_count_and_regressions_honestly():
    result = MODULE.summarize(_evidence())
    assert result["ray_jobs_saved"] == 2
    assert result["singleton"]["queue_wait_p95_seconds"] == 3
    assert result["microbatch"]["queue_wait_p95_seconds"] == 4
    assert result["microbatch"]["scenes_per_second"] == .3


@pytest.mark.parametrize(("field", "replacement"), [
    ("semantic_output_sha256", "d" * 64), ("work_fingerprint", "0" * 64),
    ("owner_key", "0" * 64), ("authority_scope", "0" * 64),
    ("worker_started_at", 17), ("terminal_at", float("inf")),
])
def test_false_parity_scope_and_chronology_fail_closed(field, replacement):
    trace = _evidence()
    trace["microbatch"]["tasks"][0][field] = replacement
    with pytest.raises(ValueError):
        MODULE.summarize(trace)


def test_resource_window_must_cover_the_full_workload():
    trace = _evidence()
    trace["microbatch"]["last_resource_sample_at"] = 12
    with pytest.raises(ValueError, match="window"):
        MODULE.summarize(trace)


@pytest.mark.parametrize("count", [float("nan"), True, 2.5, "3"])
def test_resource_samples_must_be_a_real_count(count):
    trace = _evidence()
    trace["microbatch"]["resource_samples"] = count
    with pytest.raises(ValueError, match="window"):
        MODULE.summarize(trace)


@pytest.mark.parametrize("key", ["task_id", "ray_submission_id"])
def test_two_arms_cannot_reuse_attempt_or_job_ids(key):
    trace = _evidence()
    for task in trace["microbatch"]["tasks"]:
        task[key] = trace["singleton"]["tasks"][0][key] if key == "ray_submission_id" else task[key]
    if key == "task_id":
        trace["microbatch"]["tasks"][0][key] = trace["singleton"]["tasks"][0][key]
    with pytest.raises(ValueError, match="independently"):
        MODULE.summarize(trace)


def test_conditions_attestations_match():
    trace = _evidence()
    trace["singleton"]["conditions_sha256"] = "1" * 64
    with pytest.raises(ValueError, match="conditions"):
        MODULE.summarize(trace)
