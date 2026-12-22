import re
import time
from datetime import UTC, datetime, timedelta

import pytest

import cube_split.partition_timing as partition_timing
from cube_split.partition_timing import (
    TimingRecorder,
    carbon_compute_window,
    entity_compute_window,
    finish_partition_timing,
    partition_timing_from_workers,
)


def test_partition_timing_starts_after_the_latest_worker_started() -> None:
    marker = partition_timing_from_workers(
        {
            "workers": [
                {"scope": "logical_worker", "started_at": "2026-08-25T10:00:01Z"},
                {"scope": "logical_worker", "started_at": "2026-08-25T10:00:03Z"},
            ],
            "driver": {"scope": "logical_batch_driver", "started_at": "2026-08-25T09:59:50Z"},
        }
    )

    assert marker is not None
    assert marker["started_at"] == "2026-08-25T10:00:03Z"
    assert marker["worker_count"] == 2
    assert marker["elapsed_sec"] is None

    completed = finish_partition_timing(marker, "2026-08-25T10:00:13Z")

    assert completed is not None
    assert completed["finished_at"] == "2026-08-25T10:00:13Z"
    assert completed["elapsed_sec"] == 10.0


def test_partition_timing_does_not_invent_a_start_without_worker_records() -> None:
    assert partition_timing_from_workers({"driver": {"scope": "raster_driver"}}) is None


def test_partition_timing_reads_workers_from_combined_scene_units() -> None:
    marker = partition_timing_from_workers(
        {
            "units": [
                {"workers": [{"scope": "logical_worker", "started_at": "2026-08-25T10:00:01Z"}]},
                {"workers": [{"scope": "carbon_worker", "started_at": "2026-08-25T10:00:02Z"}]},
            ]
        }
    )

    assert marker is not None
    assert marker["started_at"] == "2026-08-25T10:00:02Z"
    assert marker["worker_count"] == 2
    assert marker["worker_scopes"] == ["carbon_worker", "logical_worker"]


def _worker(
    intervals,
    *,
    started_at="2026-08-25T10:00:00Z",
    finished_at="2026-08-25T10:00:10Z",
    scope="raster_worker",
    attributes=None,
):
    if attributes is None:
        attributes = {"partition_method": "entity", "entity_compute_intervals": intervals}
    return {
        "scope": scope,
        "started_at": started_at,
        "finished_at": finished_at,
        "attributes": attributes,
    }


def test_entity_compute_window_unions_overlaps_and_removes_worker_gaps() -> None:
    first = _worker([
        ["2026-08-25T10:00:01.000001Z", "2026-08-25T10:00:03.123456Z"],
        ["2026-08-25T10:00:06.000000Z", "2026-08-25T10:00:07.654321Z"],
    ])
    second = _worker(
        [
            ["2026-08-25T10:00:02.000000Z", "2026-08-25T10:00:04.500000Z"],
            ["2026-08-25T10:00:06.500000Z", "2026-08-25T10:00:06.750000Z"],
        ],
        started_at="2026-08-25T10:00:00.500000Z",
        finished_at="2026-08-25T10:00:09.000000Z",
    )

    window = entity_compute_window([first, second])

    expected_union = (
        (
            datetime(2026, 8, 25, 10, 0, 4, 500000, tzinfo=UTC)
            - datetime(2026, 8, 25, 10, 0, 1, 1, tzinfo=UTC)
        )
        + (
            datetime(2026, 8, 25, 10, 0, 7, 654321, tzinfo=UTC)
            - datetime(2026, 8, 25, 10, 0, 6, 0, tzinfo=UTC)
        )
    ).total_seconds()
    assert window is not None
    start, end, union_seconds = window
    assert start == datetime(2026, 8, 25, 10, 0, 1, 1, tzinfo=UTC)
    assert end == datetime(2026, 8, 25, 10, 0, 7, 654321, tzinfo=UTC)
    assert start.tzinfo is not None and start.utcoffset() == timedelta(0)
    assert end.tzinfo is not None and end.utcoffset() == timedelta(0)
    assert union_seconds == expected_union
    assert union_seconds == pytest.approx(5.15432, abs=0.0)


def test_entity_compute_window_accepts_empty_no_work_worker_but_rejects_wholly_empty() -> None:
    no_work = _worker([])
    working = _worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.250000Z"]])

    assert entity_compute_window([no_work]) is None
    assert entity_compute_window([no_work, _worker([])]) is None
    window = entity_compute_window([no_work, working])

    assert window == (
        datetime(2026, 8, 25, 10, 0, 1, tzinfo=UTC),
        datetime(2026, 8, 25, 10, 0, 2, 250000, tzinfo=UTC),
        1.25,
    )


def test_entity_compute_window_accepts_interval_at_worker_bounds_and_plus_zero_offset() -> None:
    record = _worker(
        [["2026-08-25T10:00:00.000000+00:00", "2026-08-25T10:00:10.000000+00:00"]],
        started_at="2026-08-25T10:00:00.000000+00:00",
        finished_at="2026-08-25T10:00:10.000000+00:00",
    )

    assert entity_compute_window([record]) == (
        datetime(2026, 8, 25, 10, 0, 0, tzinfo=UTC),
        datetime(2026, 8, 25, 10, 0, 10, tzinfo=UTC),
        10.0,
    )


@pytest.mark.parametrize(
    ("record", "expected"),
    [
        (None, None),
        (_worker("not-a-list"), None),
        (_worker(None), None),
        (_worker([["2026-08-25T10:00:01Z", "2026-08-25T10:00:02Z"]]), None),
        (_worker([["2026-08-25T10:00:01.000000", "2026-08-25T10:00:02.000000Z"]]), None),
        (_worker([["2026-08-25T10:00:01.000000+08:00", "2026-08-25T10:00:02.000000+08:00"]]), None),
        (_worker([["2026-08-25T10:00:01.000000Z"]]), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z", "extra"]]), None),
        (_worker([["2026-08-25T10:00:02.000000Z", "2026-08-25T10:00:02.000000Z"]]), None),
        (_worker([["2026-08-25T10:00:03.000000Z", "2026-08-25T10:00:02.000000Z"]]), None),
        (_worker([["2026-08-24T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]]), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:11.000000Z"]]), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]], scope="logical_worker"), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]], started_at=None), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]], finished_at=None), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]], started_at="2026-08-25T10:00:00"), None),
        (_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]], finished_at="2026-08-25T09:00:00Z"), None),
        (_worker(["not-an-interval"]), None),
        (_worker([[datetime(2026, 8, 25, 10, 0, 1, tzinfo=UTC), "2026-08-25T10:00:02.000000Z"]]), None),
        ({"scope": "raster_worker", "started_at": "2026-08-25T10:00:00Z", "finished_at": "2026-08-25T10:00:10Z"}, None),
        ({"scope": "raster_worker", "started_at": "2026-08-25T10:00:00Z", "finished_at": "2026-08-25T10:00:10Z", "attributes": None}, None),
    ],
)
def test_entity_compute_window_rejects_malformed_or_incomplete_worker_records(record, expected) -> None:
    assert entity_compute_window(record) is expected
    assert entity_compute_window([record]) is expected


def test_entity_compute_window_rejects_any_invalid_worker_in_complete_scene() -> None:
    good = _worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]])
    missing_intervals = _worker([], attributes={"partition_method": "entity"})
    out_of_bounds = _worker([["2026-08-25T09:59:59.000000Z", "2026-08-25T10:00:02.000000Z"]])

    assert entity_compute_window([good, missing_intervals]) is None
    assert entity_compute_window([good, out_of_bounds]) is None
    assert entity_compute_window([]) is None
    assert entity_compute_window({"workers": [good]}) is None


def test_entity_compute_window_bounds_worker_and_interval_counts(monkeypatch) -> None:
    good = _worker([
        ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"],
        ["2026-08-25T10:00:03.000000Z", "2026-08-25T10:00:04.000000Z"],
    ])
    monkeypatch.setattr(partition_timing, "_ENTITY_COMPUTE_MAX_INTERVALS", 1)
    assert entity_compute_window([good]) is None
    monkeypatch.setattr(partition_timing, "_ENTITY_COMPUTE_MAX_INTERVALS", 10)
    monkeypatch.setattr(partition_timing, "_ENTITY_COMPUTE_MAX_WORKERS", 1)
    assert entity_compute_window([good, good]) is None

def test_entity_compute_window_rejects_empty_intervals_with_actual_work_evidence() -> None:
    def record(**extra):
        worker = _worker([])
        worker.update(extra)
        return worker

    assert entity_compute_window([record(counters={"tile_count": 1})]) is None
    assert entity_compute_window([record(counters={"entity.tile_block_count": 1})]) is None
    assert entity_compute_window([record(phases={"entity.tile_write": {"count": 1, "elapsed_sec": 0.01}})]) is None
    assert entity_compute_window([record(phases={"entity.tile_stream": {"count": 1, "elapsed_sec": 0.01}})]) is None
    assert entity_compute_window([record(phases={"grid.window_calculation": {"count": 1, "elapsed_sec": 0.01}})]) is None
    assert entity_compute_window([record(counters={"tile_count": 0}, phases={
        "entity.tile_write": {"count": 0, "elapsed_sec": 0.0},
    })]) is None
    assert entity_compute_window([_worker([])]) is None


def test_entity_compute_window_rejects_partial_evidence_missing_tile_spans() -> None:
    one_span = [["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]]
    for extra in (
        {"counters": {"tile_count": 2}},
        {"phases": {"entity.tile_write": {"count": 2, "elapsed_sec": 0.01}}},
        {"phases": {"entity.tile_stream": {"count": 2, "elapsed_sec": 0.01}}},
    ):
        worker = _worker(one_span)
        worker.update(extra)
        assert entity_compute_window([worker]) is None

    complete = _worker([
        ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"],
        ["2026-08-25T10:00:03.000000Z", "2026-08-25T10:00:04.000000Z"],
    ])
    complete["counters"] = {"tile_count": 2}
    complete["phases"] = {"entity.tile_write": {"count": 2, "elapsed_sec": 0.01}}
    assert entity_compute_window([complete]) is not None


def test_compute_interval_recorder_ignores_backward_wall_clock_and_counter_jumps(monkeypatch) -> None:
    class BackwardDateTime(datetime):
        calls = 0

        @classmethod
        def now(cls, tz=None):
            cls.calls += 1
            if cls.calls == 1:
                return datetime(2026, 8, 25, 10, 0, 0, tzinfo=UTC)
            return datetime(2026, 8, 25, 9, 0, 0, tzinfo=UTC)

    with monkeypatch.context() as context:
        context.setattr(partition_timing, "datetime", BackwardDateTime)
        recorder = TimingRecorder("raster_worker", capture_compute_intervals=True)
        with recorder.phase("compute.phase", compute=True):
            time.sleep(0.002)
        record = recorder.finish()

    assert BackwardDateTime.calls == 1
    intervals = record["attributes"]["entity_compute_intervals"]
    assert len(intervals) == 1
    assert record["started_at"] == "2026-08-25T10:00:00Z"
    assert record["finished_at"] >= "2026-08-25T10:00:00.002000Z"
    assert intervals[0][0] >= "2026-08-25T10:00:00.000000Z"
    assert intervals[0][1] <= record["finished_at"]
    assert entity_compute_window([record]) is not None

    ticks = iter([100.0, 102.0, 101.5, 103.0, 103.0])
    with monkeypatch.context() as context:
        context.setattr(partition_timing, "perf_counter", lambda: next(ticks))
        recorder = TimingRecorder("raster_worker", capture_compute_intervals=True)
        with recorder.compute_interval():
            pass
        record = recorder.finish()
    assert record["attributes"]["entity_compute_intervals"] == []


def test_compute_interval_recorder_emits_microsecond_positive_spans_and_keeps_phase_diagnostics() -> None:
    recorder = TimingRecorder("raster_worker", capture_compute_intervals=True)
    with recorder.phase("compute.phase", compute=True):
        time.sleep(0.002)
    record = recorder.finish()

    assert recorder.finish() is record
    assert record["scope"] == "raster_worker"
    intervals = record["attributes"]["entity_compute_intervals"]
    assert len(intervals) == 1
    assert all(re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", value) for value in intervals[0])
    assert record["phases"]["compute.phase"]["count"] == 1
    assert record["phases"]["compute.phase"]["elapsed_sec"] >= 0.0015
    window = entity_compute_window([record])
    assert window is not None
    assert window[2] > 0.0


def test_compute_interval_recorder_is_opt_in_and_empty_work_emits_empty_list() -> None:
    logical = TimingRecorder("logical_worker")
    with logical.phase("compute.phase", compute=True):
        pass
    logical_record = logical.finish()
    assert "entity_compute_intervals" not in logical_record["attributes"]

    empty = TimingRecorder("raster_worker", capture_compute_intervals=True).finish()
    assert empty["attributes"]["entity_compute_intervals"] == []
    assert entity_compute_window([empty]) is None


def test_compute_interval_recorder_uses_custom_carbon_attribute_and_keeps_wall_fields() -> None:
    recorder = TimingRecorder(
        "carbon_worker",
        capture_compute_intervals=True,
        compute_interval_attribute="carbon_compute_intervals",
    )
    with recorder.compute_interval():
        time.sleep(0.002)
    record = recorder.finish()

    assert len(record["attributes"]["carbon_compute_intervals"]) == 1
    assert "entity_compute_intervals" not in record["attributes"]
    assert record["started_at"] and record["finished_at"]
    assert record["elapsed_sec"] >= 0.0015
    window = carbon_compute_window([record])
    assert window is not None
    assert window[2] > 0.0


def _carbon_worker(
    intervals,
    *,
    started_at="2026-08-25T10:00:00Z",
    finished_at="2026-08-25T10:00:10Z",
    **extra,
):
    worker = {
        "scope": "carbon_worker",
        "started_at": started_at,
        "finished_at": finished_at,
        "elapsed_sec": 10.0,
        "attributes": {
            "partition_method": "logical",
            "worker_hostname": "carbon-host",
            "carbon_compute_intervals": intervals,
        },
    }
    worker.update(extra)
    return worker


def test_carbon_compute_window_dedupes_shared_multiband_shards_and_unions_overlaps() -> None:
    shared = _carbon_worker(
        [
            ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:04.000000Z"],
            ["2026-08-25T10:00:06.100000Z", "2026-08-25T10:00:06.900000Z"],
        ],
        attributes={
            "partition_method": "logical",
            "asset_id": "asset-1",
            "slice": [0, 100],
            "bands": ["xco2", "sif"],
            "carbon_compute_intervals": [
                ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:04.000000Z"],
                ["2026-08-25T10:00:06.100000Z", "2026-08-25T10:00:06.900000Z"],
            ],
        },
    )
    other = _carbon_worker(
        [["2026-08-25T10:00:03.500000Z", "2026-08-25T10:00:05.250000Z"]],
        started_at="2026-08-25T10:00:00.500000Z",
        finished_at="2026-08-25T10:00:09.000000Z",
    )

    # The shared shard record is attached once per band unit; union must count it once.
    window = carbon_compute_window([shared, shared, other])

    assert window is not None
    start, end, union_seconds = window
    assert start == datetime(2026, 8, 25, 10, 0, 1, tzinfo=UTC)
    assert end == datetime(2026, 8, 25, 10, 0, 6, 900000, tzinfo=UTC)
    # [1, 4] + [3.5, 5.25] => [1, 5.25] = 4.25s; [6.1, 6.9] = 0.8s.
    assert union_seconds == pytest.approx(5.05, abs=0.0)
    assert carbon_compute_window([shared])[2] == pytest.approx(3.8, abs=0.0)


def test_carbon_compute_window_requires_intervals_only_for_actual_carbon_work() -> None:
    no_work = _carbon_worker([])
    no_work["counters"] = {"source_cache_hit_count": 1}
    no_work["phases"] = {"source.cache": {"count": 1, "elapsed_sec": 0.5}}
    working = _carbon_worker([["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]])

    assert carbon_compute_window([no_work]) is None
    assert carbon_compute_window([no_work, working])[2] == pytest.approx(1.0, abs=0.0)

    for evidence in (
        {"counters": {"observation_count": 1}},
        {"counters": {"grid_cell_count": 1}},
        {"phases": {"grid.locate": {"count": 1, "elapsed_sec": 0.01}}},
        {"phases": {"grid.geometry": {"count": 1, "elapsed_sec": 0.01}}},
        {"phases": {"carbon.partition_observation": {"count": 1, "elapsed_sec": 0.01}}},
        {"phases": {"carbon.measurement_partition": {"count": 1, "elapsed_sec": 0.01}}},
    ):
        worker = _carbon_worker([])
        worker.update(evidence)
        assert carbon_compute_window([worker]) is None


@pytest.mark.parametrize("bad", [
    "wrong_scope",
    "missing_bounds",
    "backward_bounds",
    "missing_attribute",
    "bad_timestamp",
    "zero_interval",
    "outside_bounds",
])
def test_carbon_compute_window_rejects_malformed_records(bad: str) -> None:
    intervals = [["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"]]
    worker = _carbon_worker(intervals)
    if bad == "wrong_scope":
        worker["scope"] = "logical_worker"
    elif bad == "missing_bounds":
        worker.pop("started_at")
    elif bad == "backward_bounds":
        worker["finished_at"] = "2026-08-25T09:59:59Z"
    elif bad == "missing_attribute":
        worker["attributes"].pop("carbon_compute_intervals")
    elif bad == "bad_timestamp":
        worker["attributes"]["carbon_compute_intervals"] = [["not-a-time", "2026-08-25T10:00:02.000000Z"]]
    elif bad == "zero_interval":
        worker["attributes"]["carbon_compute_intervals"] = [[
            "2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:01.000000Z",
        ]]
    elif bad == "outside_bounds":
        worker["attributes"]["carbon_compute_intervals"] = [[
            "2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:10.000001Z",
        ]]
    assert carbon_compute_window([worker]) is None
    assert carbon_compute_window([]) is None
    assert carbon_compute_window(None) is None


def test_entity_compute_window_merges_validated_extra_intervals_without_gap() -> None:
    entity = _worker([
        ["2026-08-25T10:00:01.500000Z", "2026-08-25T10:00:02.500000Z"],
        ["2026-08-25T10:00:07.000000Z", "2026-08-25T10:00:08.000000Z"],
    ])
    extra = [
        (datetime(2026, 8, 25, 10, 0, 1, tzinfo=UTC), datetime(2026, 8, 25, 10, 0, 2, tzinfo=UTC)),
        (datetime(2026, 8, 25, 10, 0, 6, tzinfo=UTC), datetime(2026, 8, 25, 10, 0, 7, tzinfo=UTC)),
    ]

    window = entity_compute_window([entity], extra_intervals=extra)

    assert window is not None
    start, end, union_seconds = window
    assert start == datetime(2026, 8, 25, 10, 0, 1, tzinfo=UTC)
    assert end == datetime(2026, 8, 25, 10, 0, 8, tzinfo=UTC)
    # [1,2.5] + [6,8] = 1.5 + 2.0
    assert union_seconds == pytest.approx(3.5, abs=0.0)
    assert entity_compute_window([entity], extra_intervals=[("bad", extra[0][0])]) is None
    assert entity_compute_window([entity], extra_intervals=[(extra[0][1], extra[0][0])]) is None
