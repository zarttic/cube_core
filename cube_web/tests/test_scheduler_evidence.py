import json
import subprocess
import sys
from pathlib import Path

import pytest

from cube_web.acceptance.scheduler_evidence import EvidenceError, assess_evidence, assess_extended_evidence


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


def entity_workers():
    return [
        {"scope": "raster_worker",
         "started_at": "2026-08-25T10:00:02Z", "finished_at": "2026-08-25T10:00:06Z",
         "attributes": {"partition_method": "entity", "entity_compute_intervals": [
             ["2026-08-25T10:00:02.200000Z", "2026-08-25T10:00:03.200000Z"],
             ["2026-08-25T10:00:04.000000Z", "2026-08-25T10:00:05.500000Z"],
         ]}},
        {"scope": "raster_worker",
         "started_at": "2026-08-25T10:00:03Z", "finished_at": "2026-08-25T10:00:09Z",
         "attributes": {"partition_method": "entity", "entity_compute_intervals": [
             ["2026-08-25T10:00:05.000000Z", "2026-08-25T10:00:07.000000Z"],
         ]}},
    ]


def independent_row(grid):
    row = {
        "grid": grid, "bands": 4, "source_fingerprint": "gf1-same-scene",
        "output_fingerprint": f"out-{grid}", "partition_status": "succeeded", "submitted_at": 1,
        "first_worker_started_at": 2, "last_worker_finished_at": 9, "output_visible_at": 10,
        "quality": {"submitted_at": 15, "persisted_at": 16, "status": "pass",
                    "unique_grid_ids": ["l4:a", "l4:b", "l4:a"]},
        "ingested": True, "published": True,
    }
    if grid == "isea4h":
        row.update(entity_worker_count=2, entity_workers=entity_workers())
    return row


def sample():
    return {
        "schema_version": 1,
        "load_runs": [load(count) for count in (10, 50, 100)],
        "independent_runs": [independent_row(grid) for grid in ("geohash", "mgrs", "isea4h")],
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


def test_quality_gate_excludes_only_measured_download_wait():
    evidence = sample()
    quality = evidence["independent_runs"][0]["quality"]
    quality.update(persisted_at=20, download_wait_sec=4)
    row = assess_evidence(evidence)["independent_runs"][0]
    assert row["quality_wall_seconds"] == 5
    assert row["quality_grids_per_second"] == 2
    quality["download_wait_sec"] = 5
    with pytest.raises(EvidenceError, match="download_wait_sec"):
        assess_evidence(evidence)


def test_entity_compute_union_drives_the_window_gate_and_worker_window_stays_diagnostic():
    result = assess_evidence(sample())
    assert result["observed_independent_gates_pass"]
    logical = result["independent_runs"][0]
    entity = result["independent_runs"][2]
    assert logical["partition_method"] == "logical"
    assert logical["entity_compute_seconds"] is None
    assert logical["partition_window_at_most_10_seconds"] == logical["worker_window_at_most_10_seconds"]
    assert entity["partition_method"] == "entity"
    assert entity["entity_compute_seconds"] == 4.0
    assert entity["entity_compute_at_most_10_seconds"]
    assert entity["worker_window_seconds"] == 7
    assert entity["partition_window_at_most_10_seconds"]


@pytest.mark.parametrize("modify", [
    lambda row: row.pop("entity_workers"),
    lambda row: row.pop("entity_worker_count"),
    lambda row: row.update(entity_worker_count=0),
    lambda row: row.update(entity_worker_count=3),
    lambda row: row.update(entity_worker_count=True),
    lambda row: row["entity_workers"][0].update(scope="raster_driver"),
    lambda row: row["entity_workers"][0]["attributes"].pop("entity_compute_intervals"),
    lambda row: row["entity_workers"][0]["attributes"]["entity_compute_intervals"][0].__setitem__(0, "not-a-time"),
    lambda row: row["entity_workers"][0]["attributes"]["entity_compute_intervals"][0].__setitem__(
        1, "2026-08-25T10:00:07.000000Z"),
    lambda row: row["entity_workers"][0]["attributes"].update(
        entity_compute_intervals=[["2026-08-25T10:00:02.200000Z", "2026-08-25T10:00:02.200000Z"]]),
    lambda row: row.update(first_worker_started_at=2, last_worker_finished_at=5),
])
def test_entity_evidence_requires_complete_worker_records_inside_outer_bounds(modify):
    evidence = sample()
    modify(evidence["independent_runs"][2])
    with pytest.raises(EvidenceError):
        assess_evidence(evidence)


def test_entity_worker_span_must_cover_the_whole_outer_window_not_a_smaller_subset():
    evidence = sample()
    row = evidence["independent_runs"][2]
    row["entity_worker_count"] = 1
    row["entity_workers"] = [row["entity_workers"][0]]
    with pytest.raises(EvidenceError, match="outer worker time bounds"):
        assess_evidence(evidence)


def test_succeeded_entity_requires_output_fingerprint_evidence():
    evidence = sample()
    evidence["independent_runs"][2].pop("output_fingerprint")
    with pytest.raises(EvidenceError, match="output_fingerprint"):
        assess_evidence(evidence)


def test_old_entity_rows_without_worker_records_cannot_pass():
    evidence = sample()
    evidence["independent_runs"][2].pop("entity_workers")
    evidence["independent_runs"][2].pop("entity_worker_count")
    with pytest.raises(EvidenceError):
        assess_evidence(evidence)


@pytest.mark.parametrize(("last", "visible", "passed"), [
    (12, 12, True),
    (12.001, 12.001, False),
])
def test_entity_compute_union_accepts_exactly_ten_seconds_and_rejects_longer(
    last, visible, passed,
):
    evidence = sample()
    row = evidence["independent_runs"][2]
    stamp = f"2026-08-25T10:00:{last:09.6f}Z"
    row.update(
        first_worker_started_at=2,
        last_worker_finished_at=last,
        output_visible_at=visible,
        entity_worker_count=1,
        entity_workers=[{
            "scope": "raster_worker",
            "started_at": "2026-08-25T10:00:02Z",
            "finished_at": stamp,
            "attributes": {"partition_method": "entity", "entity_compute_intervals": [
                ["2026-08-25T10:00:02.000000Z", stamp],
            ]},
        }],
    )
    result = assess_evidence(evidence)
    entity = result["independent_runs"][2]
    assert entity["entity_compute_seconds"] == pytest.approx(last - 2)
    assert entity["entity_compute_at_most_10_seconds"] is passed
    assert result["observed_independent_gates_pass"] is passed


def test_fast_worker_does_not_imply_an_end_to_end_pass_or_publication():
    evidence = sample()
    evidence["independent_runs"][0].update(output_visible_at=14, published=False)
    result = assess_evidence(evidence)
    scene = result["independent_runs"][0]
    assert scene["worker_window_at_most_10_seconds"]
    assert not scene["end_to_end_at_most_10_seconds"]
    assert not scene["published"]
    assert not result["observed_independent_gates_pass"]


def test_slow_end_to_end_is_retained_diagnostically_without_failing_the_independent_gate():
    evidence = sample()
    for row in evidence["independent_runs"]:
        row["output_visible_at"] = 12  # submitted_at=1 -> 11s end-to-end
    result = assess_evidence(evidence)
    assert result["observed_independent_gates_pass"]
    for scene in result["independent_runs"]:
        assert scene["worker_window_seconds"] == 7
        assert scene["worker_window_at_most_10_seconds"]
        assert scene["end_to_end_seconds"] == 11
        assert not scene["end_to_end_at_most_10_seconds"]


@pytest.mark.parametrize(("first", "last", "visible", "worker_ok", "end_to_end_ok"), [
    (1, 11, 11, True, True),
    (2, 12, 12, True, False),
    (2, 12.001, 12.001, False, False),
    (2, 2, 2, False, True),
])
def test_worker_window_must_be_positive_and_at_most_ten_seconds(
    first, last, visible, worker_ok, end_to_end_ok,
):
    evidence = sample()
    evidence["independent_runs"][0].update(
        first_worker_started_at=first,
        last_worker_finished_at=last,
        output_visible_at=visible,
    )
    result = assess_evidence(evidence)
    scene = result["independent_runs"][0]
    assert scene["worker_window_at_most_10_seconds"] is worker_ok
    assert scene["end_to_end_at_most_10_seconds"] is end_to_end_ok
    assert result["observed_independent_gates_pass"] is worker_ok


@pytest.mark.parametrize(("at", "valid"), [(0, True), (1, False), (2, False)])
def test_first_snapshot_must_strictly_precede_first_submission(at, valid):
    evidence = sample()
    for load_case in evidence["load_runs"]:
        load_case["snapshots"][0]["at"] = at
    if valid:
        assert assess_evidence(evidence)["observed_load_gates_pass"]
    else:
        with pytest.raises(EvidenceError, match="initial snapshot must precede"):
            assess_evidence(evidence)


def test_launched_worker_without_work_is_not_evidence_of_effective_scale_out():
    evidence = sample()
    for load_case in evidence["load_runs"]:
        load_case["snapshots"][1]["busy_worker_ids"] = ["a"]
    result = assess_evidence(evidence)
    assert result["load_runs"][0]["expanded"]
    assert not result["observed_load_gates_pass"]


def test_failed_and_invalid_entity_output_cannot_pass():
    evidence = sample()
    evidence["independent_runs"][2].update(published=False)
    assert not assess_evidence(evidence)["observed_independent_gates_pass"]

    evidence = sample()
    evidence["independent_runs"][2]["quality"].update(status="fail")
    assert not assess_evidence(evidence)["observed_independent_gates_pass"]

    evidence = sample()
    evidence["independent_runs"][2].update(
        partition_status="failed", output_visible_at=None, quality=None,
        ingested=False, published=False,
    )
    result = assess_evidence(evidence)
    assert result["independent_runs"][2]["entity_compute_seconds"] is None
    assert not result["observed_independent_gates_pass"]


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


def test_cli_timing_gates_retain_end_to_end_diagnostic_and_reject_bad_samples(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts" / "check_scheduler_evidence.py"
    raw = tmp_path / "evidence.json"
    evidence = sample()
    for row in evidence["independent_runs"]:
        row["output_visible_at"] = 12  # 7s Worker, 11s end-to-end
    raw.write_text(json.dumps(evidence), encoding="utf-8")
    run = subprocess.run([sys.executable, str(script), str(raw)], capture_output=True, text=True, check=False)
    assert run.returncode == 0, run.stderr
    payload = json.loads(run.stdout)
    assert payload["observed_independent_gates_pass"]
    assert not payload["independent_runs"][0]["end_to_end_at_most_10_seconds"]

    evidence = sample()
    evidence["independent_runs"][0].update(first_worker_started_at=2, last_worker_finished_at=2, output_visible_at=2)
    raw.write_text(json.dumps(evidence), encoding="utf-8")
    run = subprocess.run([sys.executable, str(script), str(raw)], capture_output=True, text=True, check=False)
    assert run.returncode == 1, run.stderr

    evidence = sample()
    evidence["load_runs"][0]["snapshots"][0]["at"] = 1  # not strictly before submission
    raw.write_text(json.dumps(evidence), encoding="utf-8")
    run = subprocess.run([sys.executable, str(script), str(raw)], capture_output=True, text=True, check=False)
    assert run.returncode == 2, run.stderr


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
    evidence["load_runs"][0]["tasks"][-1].update(submitted_at=0.25, worker_started_at=0.5)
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

def extended_sample():
    data = sample()
    data["fault_runs"] = [
        {"fault": fault, "accepted_task_ids": ["r1"], "injected_at": 2, "observed_until": 8,
         "expected_cancelled_task_ids": ["r1"] if fault == "cancel" else [],
         "outcomes": [{
             "task_id": "r1", "status": "cancelled" if fault == "cancel" else "succeeded",
             "terminal_at": 4, "successful_versions": 0 if fault == "cancel" else 1,
             "publications": 0, "unreleased_reservations": 0,
             "ray_submission_ids": ["stable-ray-id"], "ray_terminal_at": 4, "reservation_released_at": 5,
         }]}
        for fault in ("dispatcher_restart", "duplicate_claim", "cancel", "worker_exit", "storage_unavailable")
    ]
    data["integrity_runs"] = [
        {"grid": grid, "source_fingerprint": "gf1-same-scene", "output_fingerprint": f"out-{grid}", "compared_pixels": 8,
         "expected_sha256": dict.fromkeys(["grid_ids", "indexes", "objects", "pixels", "mask"], "0" * 64),
         "actual_sha256": dict.fromkeys(["grid_ids", "indexes", "objects", "pixels", "mask"], "0" * 64)}
        for grid in ("geohash", "mgrs", "isea4h")
    ]
    data["load_resource_peaks"] = [
        {"target_scenes": n, "samples": 6, "cpu_millicores_peak": 3000, "worker_rss_bytes_peak": 1000,
         "db_connections_peak": 2, "first_sample_at": 0, "last_sample_at": 40}
        for n in (10, 50, 100)
    ]
    return data


def test_extended_report_keeps_required_observations_separate_from_actual_provenance():
    result = assess_extended_evidence(extended_sample())
    assert result["observed_extended_gates_pass"]
    assert all(row["entity_compute_seconds"] is None or row["entity_compute_at_most_10_seconds"]
               for row in result["independent_runs"])
    assert result["fault_runs"]["cancel"]["cancelled"] == 1
    assert result["integrity_runs"][2]["matches"]["mask"]
    assert result["integrity_runs"][2]["grid_index_parity"]
    assert result["integrity_runs"][2]["pixel_mask_parity"]
    assert "trace_provenance" in result["unverified_by_report"]


@pytest.mark.parametrize("edit", [
    lambda d: d["fault_runs"][0]["accepted_task_ids"].append("lost"),
    lambda d: d["fault_runs"][1]["outcomes"][0].update(publications=2),
    lambda d: d["fault_runs"][3]["outcomes"][0].update(unreleased_reservations=1),
    lambda d: d["integrity_runs"][2]["actual_sha256"].update(mask="1" * 64),
    lambda d: d["integrity_runs"][2]["actual_sha256"].update(pixels="1" * 64),
    lambda d: d["integrity_runs"][2]["actual_sha256"].update(grid_ids="1" * 64),
    lambda d: d["integrity_runs"][2]["actual_sha256"].update(indexes="1" * 64),
    lambda d: d["integrity_runs"][0].update(compared_pixels=0),
])
def test_extended_gates_fail_for_missing_task_duplicate_publication_or_wrong_mask(edit):
    data = extended_sample()
    edit(data)
    assert not assess_extended_evidence(data)["observed_extended_gates_pass"]


def test_required_extended_cli_rejects_incomplete_capture_instead_of_passing_legacy_report(tmp_path):
    raw = tmp_path / "evidence.json"
    raw.write_text(json.dumps(sample()), encoding="utf-8")
    script = Path(__file__).resolve().parents[1] / "scripts" / "check_scheduler_evidence.py"
    result = subprocess.run([sys.executable, str(script), "--require-extended", str(raw)],
                            check=False, capture_output=True, text=True)
    assert result.returncode == 2

def test_fault_name_is_normalized_but_must_match_the_declared_cancellation():
    data = extended_sample()
    cancellation = data["fault_runs"][2]
    cancellation["fault"] = " cancel "
    cancellation["outcomes"][0].update(status="succeeded", successful_versions=1)
    assert not assess_extended_evidence(data)["observed_extended_gates_pass"]


def test_unexpected_cancellation_is_not_a_successful_recovery():
    data = extended_sample()
    case = data["fault_runs"][0]
    case["accepted_task_ids"].append("unexpected")
    case["outcomes"].append({"task_id": "unexpected", "status": "cancelled", "terminal_at": 5,
                             "successful_versions": 0, "publications": 0, "unreleased_reservations": 0,
                             "ray_submission_ids": []})
    assert not assess_extended_evidence(data)["observed_extended_gates_pass"]


def test_entity_parity_evidence_requires_successful_timed_output():
    data = extended_sample()
    data["independent_runs"][2].update(
        partition_status="failed", output_visible_at=None, quality=None,
        ingested=False, published=False,
    )
    result = assess_extended_evidence(data)
    assert not result["integrity_runs"][2]["pass"]
    assert not result["observed_extended_gates_pass"]


def test_missing_entity_integrity_row_is_incomplete_evidence():
    data = extended_sample()
    data["integrity_runs"] = [row for row in data["integrity_runs"] if row["grid"] != "isea4h"]
    with pytest.raises(EvidenceError):
        assess_extended_evidence(data)


def test_parity_must_refer_to_independently_timed_output_not_just_same_source():
    data = extended_sample()
    data["integrity_runs"][0]["output_fingerprint"] = "another-run"
    with pytest.raises(EvidenceError, match="independently timed output"):
        assess_extended_evidence(data)


@pytest.mark.parametrize("change", [
    {"ray_submission_ids": ["stable-ray-id", "wrong-replay-id"]},
    {"reservation_released_at": 3},
])
def test_extended_rejects_changed_ray_submission_identity_or_early_release(change):
    data = extended_sample()
    data["fault_runs"][1]["outcomes"][0].update(change)
    assert not assess_extended_evidence(data)["observed_extended_gates_pass"]


def test_peak_observations_must_cover_the_load_window():
    data = extended_sample()
    data["load_resource_peaks"][0].update(first_sample_at=10)
    with pytest.raises(EvidenceError, match="sampling window"):
        assess_extended_evidence(data)


def test_extended_singletons_cannot_claim_the_same_ray_submission_id():
    data = extended_sample()
    case = data["fault_runs"][0]
    case["accepted_task_ids"].append("another")
    another = dict(case["outcomes"][0], task_id="another")
    case["outcomes"].append(another)
    with pytest.raises(EvidenceError, match="different singleton"):
        assess_extended_evidence(data)
