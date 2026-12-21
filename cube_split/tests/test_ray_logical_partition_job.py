from __future__ import annotations

import gzip
import json
import sys
import time
from argparse import Namespace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from cube_web.services.partition_contracts import OutputIdentity, make_output_id
from grid_core.app.core.enums import BoundaryType
from grid_core.sdk import CubeEncoderSDK

import cube_split.jobs.ray_logical_chunk_job as logical_chunk_job
from cube_split.jobs.cancellation import shutdown_ray_if_needed
from cube_split.jobs.logical_chunk_checkpoint import build_checkpoint_record, chunk_input_fingerprint
from cube_split.jobs.logical_chunk_codec import (
    compress_logical_chunk,
    logical_chunk_id,
    logical_chunk_id_for_value,
    serialize_logical_chunk_rows,
)
from cube_split.jobs.ray_logical_chunk_job import (
    _parse_utc_timestamp,
    _persist_chunk_rows,
    _plan_logical_chunk,
    _time_bucket,
    _worker_timing,
    logical_output_id,
    run_logical_chunk_jobs,
)
from cube_split.jobs.ray_logical_partition_job import (
    _chunk_task_groups_by_actor,
    _chunk_tasks_for_ray,
    _ray_actor_options_from_env,
    _ray_partition_task_options,
    _ray_runtime_env_from_env,
    _resolve_ray_actor_parallelism,
    _resolve_ray_chunk_size,
    _resolve_ray_parallelism,
    _should_run_ingest,
    parse_args,
)
from cube_split.jobs.ray_partition_core import _group_tasks_for_local_processing, _prepare_task_rows_for_partitioning


class _FakeObjectRef:
    def __init__(self, value):
        self.value = value


class _FakeRemoteMethod:
    def __init__(self, func):
        self._func = func

    def remote(self, *args, **kwargs):
        return _FakeObjectRef(self._func(*args, **kwargs))


class _FakeActorHandle:
    def __init__(self, actor_cls):
        self._instance = actor_cls()

    def __getattr__(self, name):
        return _FakeRemoteMethod(getattr(self._instance, name))


class _FakeActorClass:
    def __init__(self, actor_cls):
        self._actor_cls = actor_cls

    def options(self, **kwargs):
        return self

    def remote(self):
        return _FakeActorHandle(self._actor_cls)


class _FakeRay:
    def __init__(self):
        self.shutdown_calls = 0
        self._initialized = False

    def remote(self, actor_cls):
        return _FakeActorClass(actor_cls)

    def init(self, **kwargs):
        self._initialized = True
        return None

    def wait(self, pending, num_returns=1, timeout=1.0):
        return pending[:num_returns], pending[num_returns:]

    def get(self, ref):
        return ref.value

    def shutdown(self):
        self.shutdown_calls += 1
        self._initialized = False

    def is_initialized(self):
        return self._initialized


class _FakeLogicalChunkRemote:
    def __init__(self, func, events):
        self._func = func
        self._events = events

    def options(self, **kwargs):
        assert kwargs == {"num_cpus": 1}
        return self

    def remote(self, value):
        self._events.append(("submit", value["name"]))
        return _FakeObjectRef(self._func(value))


class _FakeLogicalChunkRay(_FakeRay):
    def __init__(self, events):
        super().__init__()
        self._events = events

    def remote(self, func):
        return _FakeLogicalChunkRemote(func, self._events)


class _BoundedLogicalChunkRemote:
    def __init__(self, func, tracker):
        self._func = func
        self._tracker = tracker

    def options(self, **kwargs):
        self._tracker["options"].append(kwargs)
        return self

    def remote(self, value):
        self._tracker["active"] += 1
        self._tracker["maximum"] = max(self._tracker["maximum"], self._tracker["active"])
        return _FakeObjectRef(self._func(value))


class _BoundedLogicalChunkRay(_FakeRay):
    def __init__(self, tracker):
        super().__init__()
        self._tracker = tracker

    def remote(self, func):
        return _BoundedLogicalChunkRemote(func, self._tracker)

    def wait(self, pending, num_returns=1, timeout=1.0):
        ready, remaining = super().wait(pending, num_returns=num_returns, timeout=timeout)
        self._tracker["active"] -= len(ready)
        return ready, remaining


def test_chunk_tasks_for_ray_preserves_order_and_chunk_size():
    tasks = [{"id": i} for i in range(7)]
    chunks = _chunk_tasks_for_ray(tasks, chunk_size=3)

    assert [[row["id"] for row in chunk] for chunk in chunks] == [[0, 1, 2], [3, 4, 5], [6]]


def test_logical_chunk_scheduler_consumes_dataset_iterators_lazily_and_round_robin(monkeypatch):
    events = []
    fake_ray = _FakeLogicalChunkRay(events)

    def logical_values(payload):
        for index in range(3):
            name = f"{payload['dataset']['dataset_id']}:{index}"
            events.append(("yield", name))
            yield {"name": name}

    monkeypatch.setitem(__import__("sys").modules, "ray", fake_ray)
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_values", logical_values)
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_limit", lambda: 2)
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk", lambda value: {"chunk_id": value["name"]})

    payloads = [
        {
            "dataset": {"dataset_id": dataset_id},
            "task_id": f"task-{dataset_id}",
            "output_version": "v1",
            "grid_type": "isea4h",
            "requested_grid_level": 5,
            "ray_address": "auto",
        }
        for dataset_id in ("dataset-a", "dataset-b")
    ]

    outcomes = run_logical_chunk_jobs(payloads, runtime_env=None)

    assert events[:4] == [
        ("yield", "dataset-a:0"),
        ("submit", "dataset-a:0"),
        ("yield", "dataset-b:0"),
        ("submit", "dataset-b:0"),
    ]
    assert [chunk["chunk_id"] for chunk in outcomes[0]["result"]["chunks"]] == ["dataset-a:0", "dataset-a:1", "dataset-a:2"]
    assert [chunk["chunk_id"] for chunk in outcomes[1]["result"]["chunks"]] == ["dataset-b:0", "dataset-b:1", "dataset-b:2"]


def test_logical_chunk_scheduler_respects_worker_container_limit(monkeypatch):
    tracker = {"active": 0, "maximum": 0, "options": []}
    fake_ray = _BoundedLogicalChunkRay(tracker)

    monkeypatch.setitem(__import__("sys").modules, "ray", fake_ray)
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._logical_task_values",
        lambda payload: ({**payload, "name": f"{payload['dataset']['dataset_id']}:{index}"} for index in range(5)),
    )
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk",
        lambda value: {"chunk_id": value["name"]},
    )

    outcomes = run_logical_chunk_jobs([{
        "dataset": {"dataset_id": "dataset-limited"},
        "task_id": "task-limited",
        "output_version": "v1",
        "grid_type": "geohash",
        "requested_grid_level": 5,
        "worker_container_limit": 2,
        "ray_address": "auto",
    }], runtime_env=None)

    assert tracker["maximum"] == 2
    assert all(item["resources"] == {"cube_partition_worker": 1} for item in tracker["options"])
    assert len(outcomes[0]["result"]["chunks"]) == 5


class _RetryingLogicalChunkRemote:
    def __init__(self, func, ray):
        self._func = func
        self._ray = ray

    def options(self, **kwargs):
        return self

    def remote(self, value):
        self._ray.events.append(("submit", value["name"]))
        return _FakeObjectRef(self._func(value))


class _RetryingLogicalChunkRay(_FakeRay):
    def __init__(self, fail_names):
        super().__init__()
        self.fail_names = set(fail_names)
        self.failed: set[str] = set()
        self.events: list[tuple[str, str]] = []
        self.get_calls: list[str] = []

    def remote(self, func):
        return _RetryingLogicalChunkRemote(func, self)

    def wait(self, pending, num_returns=1, timeout=1.0):
        return pending[:num_returns], pending[num_returns:]

    def get(self, ref):
        value = ref.value
        self.get_calls.append(value["chunk_id"])
        if value["chunk_id"] in self.fail_names and value["chunk_id"] not in self.failed:
            self.failed.add(value["chunk_id"])
            raise RuntimeError("transient logical receipt failure")
        return value


def test_logical_batch_driver_reports_budget_peak_completed_and_retries_once(monkeypatch):
    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_MAX_RETRIES", "1")
    fake_ray = _RetryingLogicalChunkRay({"dataset-a:1"})
    monkeypatch.setitem(sys.modules, "ray", fake_ray)

    def logical_values(payload):
        dataset_id = payload["dataset"]["dataset_id"]
        for index in range(3):
            yield {"name": f"{dataset_id}:{index}"}

    worker_timing = {
        "scope": "logical_worker", "started_at": "2026-07-21T00:00:00Z",
        "finished_at": "2026-07-21T00:10:00Z", "elapsed_sec": 600.0,
        "phases": {}, "counters": {}, "attributes": {"partition_method": "logical"},
    }

    def plan(value):
        return {
            "chunk_id": value["name"],
            "timing": {**worker_timing, "attributes": dict(worker_timing["attributes"])},
        }

    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_values", logical_values)
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk", plan)

    outcomes = run_logical_chunk_jobs([
        {
            "dataset": {"dataset_id": dataset_id},
            "task_id": f"task-{dataset_id}",
            "output_version": "v1",
            "grid_type": "geohash",
            "requested_grid_level": 5,
            "worker_container_limit": 2,
            "ray_address": "auto",
        }
        for dataset_id in ("dataset-a", "dataset-b")
    ], runtime_env=None)

    assert [len(outcome["result"]["chunks"]) for outcome in outcomes] == [3, 3]
    driver_records = [
        outcome["result"]["timings"]["driver"]
        for outcome in outcomes if "driver" in outcome["result"]["timings"]
    ]
    assert len(driver_records) == 1
    driver = driver_records[0]
    assert driver["scope"] == "logical_batch_driver"
    assert driver["attributes"]["partition_method"] == "logical"
    assert driver["attributes"]["max_in_flight"] == 2
    assert driver["attributes"]["in_flight_budget"] == 2
    assert driver["attributes"]["in_flight_peak"] == 2
    assert driver["attributes"]["worker_container_limit"] == 2
    assert driver["counters"]["ray_task_submit_count"] == 7
    assert driver["counters"]["ray_task_completed_count"] == 6
    assert driver["counters"]["ray_task_retry_count"] == 1
    assert driver["counters"]["ray_wait_batch_count"] == 7
    assert driver["counters"]["ray_ready_ref_count"] == 7
    # Driver wall time comes from its own monotonic clock; huge worker timings
    # must not be summed into it, and the driver record is emitted once per batch.
    assert driver["elapsed_sec"] < 600.0
    assert driver["elapsed_sec"] >= 0.0
    for outcome in outcomes:
        for worker in outcome["result"]["timings"]["workers"]:
            assert worker["scope"] == "logical_worker"
        assert "batch_driver" not in outcome["result"]["timings"]


def test_logical_worker_timing_marks_partition_method():
    timing = _worker_timing({"shard_id": "asset-a:0", "asset": {"source_asset_id": "asset-a"}}).finish()
    assert timing["scope"] == "logical_worker"
    assert timing["attributes"]["partition_method"] == "logical"
    assert timing["attributes"]["shard_id"] == "asset-a:0"
    assert timing["attributes"]["source_asset_id"] == "asset-a"


def test_chunk_task_groups_by_actor_keeps_asset_groups_together():
    groups = [
        [{"asset_path": "/source/a.tif", "space_code": "35f4"}],
        [{"asset_path": "/source/a.tif", "space_code": "35f5"}],
        [{"asset_path": "/source/b.tif", "space_code": "36a1"}],
        [{"asset_path": "/source/a.tif", "space_code": "35f6"}],
        [{"asset_path": "/source/b.tif", "space_code": "36a2"}],
    ]

    chunks_by_actor = _chunk_task_groups_by_actor(groups, parallelism=2, chunk_size=1)

    actor_by_asset: dict[str, int] = {}
    for actor_idx, actor_chunks in enumerate(chunks_by_actor):
        for chunk in actor_chunks:
            for group in chunk:
                asset_path = group[0]["asset_path"]
                actor_by_asset.setdefault(asset_path, actor_idx)
                assert actor_by_asset[asset_path] == actor_idx
    assert actor_by_asset == {"/source/a.tif": 0, "/source/b.tif": 1}


def test_resolve_ray_parallelism_caps_by_task_count():
    assert _resolve_ray_parallelism(task_group_count=1, requested_parallelism=8) == 1
    assert _resolve_ray_parallelism(task_group_count=4, requested_parallelism=8) == 4
    assert _resolve_ray_parallelism(task_group_count=4, requested_parallelism=2) == 2


def test_resolve_ray_actor_parallelism_caps_by_asset_count():
    groups = [
        [{"asset_path": "/source/a.tif"}],
        [{"asset_path": "/source/a.tif"}],
        [{"asset_path": "/source/b.tif"}],
    ]

    assert _resolve_ray_actor_parallelism(groups, requested_parallelism=8) == 2


def test_ray_actor_options_reads_runtime_config(monkeypatch):
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_partition_job.runtime_config.env_text",
        lambda name: "node:10.3.100.180" if name == "RAY_ACTOR_NODE_RESOURCE" else "",
    )

    assert _ray_actor_options_from_env() == {"resources": {"node:10.3.100.180": 0.001}}


def test_partition_task_options_merges_worker_slot_with_node_resource(monkeypatch):
    monkeypatch.setenv("RAY_ACTOR_NODE_RESOURCE", "node:10.3.100.180")
    monkeypatch.setenv("CUBE_WEB_RAY_WORKER_RESOURCE", "cube_partition_worker")

    assert _ray_partition_task_options(3) == {
        "num_cpus": 1,
        "resources": {
            "node:10.3.100.180": 0.001,
            "cube_partition_worker": 1,
        },
    }


def test_partition_task_options_can_pin_an_explicit_node_resource(monkeypatch):
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_partition_job.runtime_config.env_text",
        lambda name, default="": {"CUBE_WEB_RAY_WORKER_RESOURCE": "cube_partition_worker"}.get(name, default),
    )

    assert _ray_partition_task_options(1, node_resource="cube_partition_worker_large") == {
        "num_cpus": 1,
        "resources": {"cube_partition_worker_large": 0.001, "cube_partition_worker": 1},
    }


def test_logical_chunk_identity_matches_partition_contract():
    identity = OutputIdentity(
        dataset_id="dataset-a", output_version="version-a", source_asset_id="asset-a", band_code="B01",
        grid_type="geohash", grid_level=6, space_code="wxyz", topology_code=None,
        time_bucket="20260701", window_identity="logical-reference",
    )
    assert logical_output_id(
        dataset_id="dataset-a", output_version="version-a", source_asset_id="asset-a", band_code="B01",
        grid_type="geohash", grid_level=6, space_code="wxyz", topology_code=None,
        time_bucket="20260701", window_identity="logical-reference",
    ) == make_output_id(identity)


def test_logical_chunk_time_bucket_uses_utc_date():
    assert _time_bucket("2026-07-21T07:15:25+08:00", "day") == "20260720"


def test_logical_chunk_time_bucket_boundaries_treat_naive_as_utc():
    assert _time_bucket("2026-07-21T00:15:25+08:00", "hour") == "2026072016"
    assert _time_bucket("2026-07-21T23:30:00-05:00", "day") == "20260722"
    assert _time_bucket("2026-07-31T23:59:59-01:00", "month") == "202608"
    assert _time_bucket("2026-07-21T23:59:59", "second") == "20260721235959"
    assert _time_bucket("2026-07-21T23:30:00Z", "day") == "20260721"
    assert _time_bucket("2026-07-21T23:30:00", "day") == "20260721"
    assert _parse_utc_timestamp("2026-07-21T07:15:25+08:00") == datetime(2026, 7, 20, 23, 15, 25, tzinfo=UTC)
    parsed = _parse_utc_timestamp("2026-07-21T07:15:25")
    assert parsed.tzinfo is UTC
    assert parsed == datetime(2026, 7, 21, 7, 15, 25, tzinfo=UTC)


def test_logical_chunk_naive_time_does_not_depend_on_machine_timezone():
    assert _time_bucket("2026-07-21T23:30:00", "day") == "20260721"
    if not hasattr(time, "tzset"):
        return
    import os

    previous = os.environ.get("TZ")
    os.environ["TZ"] = "Pacific/Kiritimati"
    time.tzset()
    try:
        assert _time_bucket("2026-07-21T00:30:00", "day") == "20260721"
        assert _parse_utc_timestamp("2026-07-21T00:30:00").hour == 0
    finally:
        if previous is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous
        time.tzset()


def test_logical_chunk_compression_is_deterministic():
    content = b'{"kind":"indexes","row":{"output_id":"output-1"}}\n'
    compressed = compress_logical_chunk(content)

    assert compressed == compress_logical_chunk(content)
    assert compressed[4:8] == b"\0\0\0\0"


def test_logical_chunk_serialization_is_independent_of_input_order():
    rows = [
        {"kind": "tiles", "row": {"output_id": "tile-2", "band_code": "B02"}},
        {"kind": "grid_cells", "row": {"output_id": "cell-1", "space_code": "35f"}},
        {"kind": "tiles", "row": {"output_id": "tile-1", "band_code": "B01"}},
    ]

    assert serialize_logical_chunk_rows(rows) == serialize_logical_chunk_rows(list(reversed(rows)))


def test_logical_chunk_identity_includes_selected_bands():
    band_1 = {"source_asset_id": "asset-1", "band_code": "B01", "attributes": {"band_unit_id": "unit-1"}}
    band_2 = {"source_asset_id": "asset-1", "band_code": "B02", "attributes": {"band_unit_id": "unit-2"}}
    common = {"dataset_id": "dataset-1", "output_version": "version-1", "shard_id": "asset-1:0"}

    assert logical_chunk_id(**common, bands=[band_1, band_2]) == logical_chunk_id(**common, bands=[band_2, band_1])
    assert logical_chunk_id(**common, bands=[band_1]) != logical_chunk_id(**common, bands=[band_2])


class _FakeStCodeCell:
    def __init__(self, space_code: str, grid_level: int = 4) -> None:
        self.space_code = space_code
        self.grid_level = grid_level
        self.topology_code = None
        self.geometry = None
        self.bbox = [114.0, 33.0, 114.1, 33.1]


class _FakeStCodeValue:
    def __init__(self, value: str) -> None:
        self.st_code = value


class _CountingStCodeSDK:
    """Encoder stub that records every ST-code call together with its address."""

    def __init__(self, cells: list[_FakeStCodeCell]) -> None:
        self._cells = cells
        self.st_code_calls: list[str] = []
        self.st_code_args: list[tuple[object, object, object]] = []

    def cover(self, **kwargs):
        return list(self._cells)

    def code_to_geometry(self, address=None):
        return {"type": "Polygon", "coordinates": [[[114.0, 33.0], [114.1, 33.0], [114.1, 33.1], [114.0, 33.1], [114.0, 33.0]]]}

    def generate_st_code(self, *, address, timestamp, time_granularity):
        self.st_code_calls.append(address.space_code)
        self.st_code_args.append((address, timestamp, time_granularity))
        return _FakeStCodeValue(f"st:{address.space_code}")


def test_plan_logical_chunk_computes_st_code_once_per_cell(monkeypatch):
    """ST code only depends on the cell, so every band must reuse one computation."""
    import gzip
    from types import SimpleNamespace

    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "")
    cells = [_FakeStCodeCell("wzz00001"), _FakeStCodeCell("wzz00002")]
    sdk = _CountingStCodeSDK(cells)
    uploaded: dict[str, bytes] = {}

    class _MissingObject(Exception):
        code = "NoSuchKey"

    class _FakeMinio:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def stat_object(self, bucket, key):
            raise _MissingObject(key)

        def put_object(self, bucket, key, data, length, content_type=None, metadata=None):
            uploaded[key] = data.getvalue()

    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", lambda: sdk)
    monkeypatch.setattr("minio.Minio", _FakeMinio)
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(endpoint="localhost:9000", access_key="key", secret_key="secret", secure=False, bucket="cube"),
    )
    # Persistence is stubbed for both codec generations: HEAD writes through
    # ``_stage_chunk_rows`` while the direct-write path uses ``_persist_chunk_rows``.
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._persist_chunk_rows",
        lambda **kwargs: {"grid_cells": 0, "tiles": 0, "indexes": 0},
        raising=False,
    )
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._stage_chunk_rows",
        lambda **kwargs: None,
        raising=False,
    )

    bands = [
        {"source_asset_id": "asset-a", "band_code": "B01", "attributes": {"band_unit_id": "unit-1"}},
        {"source_asset_id": "asset-a", "band_code": "B02", "attributes": {"band_unit_id": "unit-2"}},
    ]
    _plan_logical_chunk({
        "dataset": {"dataset_id": "dataset-a", "bands": bands},
        "asset": {"source_asset_id": "asset-a", "time_start": "2020-07-01T00:00:00Z", "cog_uri": "s3://cube/cube/x.tif"},
        "output_version": "version-a",
        "grid_type": "geohash",
        "requested_grid_level": 4,
        "cover_mode": "intersect",
        "time_granularity": "day",
        "shard_id": "asset-a:0",
        "shards": [[114.0, 33.0, 114.2, 33.2]],
    })

    assert sdk.st_code_calls == ["wzz00001", "wzz00002"], "st_code must run once per cell, not once per band"
    assert len(uploaded) == 1
    records = [json.loads(line) for line in gzip.decompress(next(iter(uploaded.values()))).decode("utf-8").splitlines()]
    index_rows = [record["row"] for record in records if record["kind"] == "indexes"]
    st_codes_by_cell: dict[str, set[str]] = {}
    for row in index_rows:
        st_codes_by_cell.setdefault(row["space_code"], set()).add(row["st_code"])
    assert st_codes_by_cell == {"wzz00001": {"st:wzz00001"}, "wzz00002": {"st:wzz00002"}}
    assert len(index_rows) == len(cells) * len(bands)


def _install_fake_logical_plan_io(monkeypatch, sdk) -> dict[str, bytes]:
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "")
    uploaded: dict[str, bytes] = {}

    class _MissingObject(Exception):
        code = "NoSuchKey"

    class _FakeMinio:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def stat_object(self, bucket, key):
            raise _MissingObject(key)

        def put_object(self, bucket, key, data, length, content_type=None, metadata=None):
            uploaded[key] = data.getvalue()

    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", lambda: sdk)
    monkeypatch.setattr("minio.Minio", _FakeMinio)
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(endpoint="localhost:9000", access_key="key", secret_key="secret", secure=False, bucket="cube"),
    )
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._persist_chunk_rows",
        lambda **kwargs: {"grid_cells": 0, "tiles": 0, "indexes": 0},
        raising=False,
    )
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._stage_chunk_rows",
        lambda **kwargs: None,
        raising=False,
    )
    return uploaded


def _logical_plan_value(
    *, time_start: str, cover_mode: str = "intersect", requested_grid_level: int = 4,
    bbox: tuple[float, float, float, float] = (114.0, 33.0, 114.2, 33.2),
) -> dict:
    bands = [
        {"source_asset_id": "asset-a", "band_code": "B01", "attributes": {"band_unit_id": "unit-1"}},
        {"source_asset_id": "asset-a", "band_code": "B02", "attributes": {"band_unit_id": "unit-2"}},
    ]
    return {
        "dataset": {"dataset_id": "dataset-a", "bands": bands},
        "asset": {
            "source_asset_id": "asset-a", "bbox": list(bbox),
            "time_start": time_start, "cog_uri": "s3://cube/cube/x.tif",
        },
        "output_version": "version-a",
        "grid_type": "geohash",
        "requested_grid_level": requested_grid_level,
        "cover_mode": cover_mode,
        "time_granularity": "day",
        "shard_id": "asset-a:0",
        "shards": [list(bbox)],
    }


def _decode_uploaded_rows(uploaded: dict[str, bytes]) -> list[dict]:
    assert len(uploaded) == 1
    content = gzip.decompress(next(iter(uploaded.values()))).decode("utf-8")
    return [json.loads(line) for line in content.splitlines()]


def test_plan_logical_chunk_parses_time_once_and_preserves_raw_acquisition_time(monkeypatch):
    cells = [_FakeStCodeCell("wzz00001"), _FakeStCodeCell("wzz00002")]
    sdk = _CountingStCodeSDK(cells)
    uploaded = _install_fake_logical_plan_io(monkeypatch, sdk)
    parses: list[str] = []
    original_parse = logical_chunk_job._parse_utc_timestamp

    def counting_parse(value: str) -> datetime:
        parses.append(value)
        return original_parse(value)

    monkeypatch.setattr(logical_chunk_job, "_parse_utc_timestamp", counting_parse)
    raw_time = "2026-07-21T07:15:25+08:00"

    _plan_logical_chunk(_logical_plan_value(time_start=raw_time))

    assert parses == [raw_time]
    assert len(sdk.st_code_args) == len(cells)
    for _address, timestamp, granularity in sdk.st_code_args:
        assert timestamp == datetime(2026, 7, 20, 23, 15, 25, tzinfo=UTC)
        assert timestamp.tzinfo is UTC
        assert granularity == "day"
    rows = _decode_uploaded_rows(uploaded)
    tiles = [record["row"] for record in rows if record["kind"] == "tiles"]
    indexes = [record["row"] for record in rows if record["kind"] == "indexes"]
    assert tiles and indexes
    assert all(row["time_bucket"] == "20260720" for row in tiles + indexes)
    assert all(row["acquisition_time"] == raw_time for row in indexes)


def test_logical_task_values_cache_one_parse_per_asset_and_preserve_identity(monkeypatch):
    monkeypatch.setenv("CUBE_LOGICAL_SHARDS_PER_TASK", "1")
    payload = {
        "dataset": {
            "dataset_id": "dataset-a",
            "assets": [{
                "source_asset_id": "asset-a",
                "bbox": [114.0, 33.0, 122.0, 41.0],
                "time_start": "2026-07-21T00:30:00",
                "cog_uri": "s3://cube/cube/x.tif",
            }],
            "bands": [
                {"source_asset_id": "asset-a", "band_code": "B01", "attributes": {"band_unit_id": "unit-1"}},
                {"source_asset_id": "asset-a", "band_code": "B02", "attributes": {"band_unit_id": "unit-2"}},
            ],
        },
        "task_id": "task-a",
        "output_version": "version-a",
        "grid_type": "geohash",
        "requested_grid_level": 4,
        "cover_mode": "intersect",
        "time_granularity": "day",
    }
    parses: list[str] = []
    original_parse = logical_chunk_job._parse_utc_timestamp

    def counting_parse(value: str) -> datetime:
        parses.append(value)
        return original_parse(value)

    monkeypatch.setattr(logical_chunk_job, "_parse_utc_timestamp", counting_parse)
    values = list(logical_chunk_job._logical_task_values(payload))

    assert len(values) >= 2
    assert parses == ["2026-07-21T00:30:00"]
    for value in values:
        assert value["asset_time_utc"] == datetime(2026, 7, 21, 0, 30, tzinfo=UTC)
        stripped = {key: item for key, item in value.items() if key != "asset_time_utc"}
        assert logical_chunk_id_for_value(value) == logical_chunk_id_for_value(stripped)
        assert chunk_input_fingerprint(value) == chunk_input_fingerprint(stripped)
        record = build_checkpoint_record(
            value=value, chunk_id=logical_chunk_id_for_value(value),
            checksum="0" * 64, byte_size=1, counts={},
        )
        assert record["chunk_id"] == logical_chunk_id_for_value(stripped)

    cells = [_FakeStCodeCell("wzz00001")]
    sdk = _CountingStCodeSDK(cells)
    uploaded = _install_fake_logical_plan_io(monkeypatch, sdk)
    parses.clear()
    _plan_logical_chunk(values[0])
    assert parses == []
    index_rows = [record["row"] for record in _decode_uploaded_rows(uploaded) if record["kind"] == "indexes"]
    assert index_rows
    assert all(row["acquisition_time"] == "2026-07-21T00:30:00" for row in index_rows)
    assert all(row["time_bucket"] == "20260721" for row in index_rows)


def test_plan_logical_chunk_st_uses_real_cell_level(monkeypatch):
    cells = [
        _FakeStCodeCell("35f04", grid_level=2),
        _FakeStCodeCell("35f05", grid_level=2),
    ]
    sdk = _CountingStCodeSDK(cells)
    uploaded = _install_fake_logical_plan_io(monkeypatch, sdk)
    raw_time = "2026-07-21T23:30:00"
    value = _logical_plan_value(
        time_start=raw_time, cover_mode="minimal", requested_grid_level=5,
        bbox=(114.0, 33.0, 114.2, 33.2),
    )

    _plan_logical_chunk(value)

    assert len(sdk.st_code_args) == len(cells)
    for address, timestamp, granularity in sdk.st_code_args:
        assert address.grid_level == 2
        assert timestamp.tzinfo is UTC
        assert timestamp == datetime(2026, 7, 21, 23, 30, tzinfo=UTC)
        assert granularity == "day"
    rows = _decode_uploaded_rows(uploaded)
    index_rows = [record["row"] for record in rows if record["kind"] == "indexes"]
    assert index_rows
    assert all(int(row["grid_level"]) == 2 for row in index_rows)
    assert all(row["time_bucket"] == "20260721" for row in index_rows)
    assert all(row["acquisition_time"] == raw_time for row in index_rows)
    st_by_cell: dict[str, set[str]] = {}
    for row in index_rows:
        st_by_cell.setdefault(row["space_code"], set()).add(row["st_code"])
    assert st_by_cell == {"35f04": {"st:35f04"}, "35f05": {"st:35f05"}}


def test_parse_args_allows_mgrs_grid_type(monkeypatch):
    monkeypatch.setattr("sys.argv", ["ray_logical_partition_job.py", "--grid-type", "mgrs"])
    args = parse_args()
    assert args.grid_type == "mgrs"


def test_parse_args_uses_production_grid_contract_without_conversion_options(monkeypatch):
    monkeypatch.setattr("sys.argv", ["ray_logical_partition_job.py", "--grid-type", "geohash"])
    args = parse_args()
    assert args.grid_type == "geohash"
    assert args.max_cells_per_asset == 0
    assert not hasattr(args, "cog_workers")
    assert not hasattr(args, "target_crs")
    assert not hasattr(args, "timing_mode")


def test_resolve_ray_parallelism_auto_uses_task_count_ceiling(monkeypatch):
    monkeypatch.setattr("cube_split.jobs.ray_logical_partition_job.os.cpu_count", lambda: 64)

    assert _resolve_ray_parallelism(task_group_count=8, requested_parallelism=0) == 8


def test_shutdown_ray_if_needed_skips_already_initialized_ray():
    fake_ray = _FakeRay()
    fake_ray._initialized = True

    shutdown_ray_if_needed(fake_ray, already_initialized=True)

    assert fake_ray.shutdown_calls == 0


def test_ray_runtime_env_passes_source_cache_dir(monkeypatch):
    monkeypatch.setenv("CUBE_SOURCE_CACHE_DIR", "/data/cube_split_source_cache")

    runtime_env = _ray_runtime_env_from_env()

    assert runtime_env is not None
    assert runtime_env["env_vars"]["CUBE_SOURCE_CACHE_DIR"] == "/data/cube_split_source_cache"
    assert ".codegraph/**" in runtime_env["excludes"]
    assert ".tmp/**" in runtime_env["excludes"]
    assert ".run/**" in runtime_env["excludes"]
    assert "cube_web/frontend/test-results/**" in runtime_env["excludes"]


def test_ray_runtime_env_propagates_logging_settings(monkeypatch):
    monkeypatch.setenv("CUBE_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("CUBE_LOG_RAY_LEVEL", "WARNING")

    runtime_env = _ray_runtime_env_from_env()

    assert runtime_env is not None
    assert runtime_env["env_vars"]["CUBE_LOG_LEVEL"] == "DEBUG"
    assert runtime_env["env_vars"]["CUBE_LOG_RAY_LEVEL"] == "WARNING"
    assert runtime_env["worker_process_setup_hook"] == "cube_split.logging_config.worker_setup"


def test_ray_runtime_env_json_keeps_operator_logging_values(monkeypatch):
    monkeypatch.setenv("RAY_RUNTIME_ENV_JSON", json.dumps({"env_vars": {"CUBE_LOG_LEVEL": "WARNING"}}))
    monkeypatch.setenv("CUBE_LOG_LEVEL", "INFO")

    runtime_env = _ray_runtime_env_from_env()

    assert runtime_env is not None
    assert runtime_env["env_vars"]["CUBE_LOG_LEVEL"] == "WARNING"
    assert runtime_env["env_vars"]["CUBE_LOG_FORMAT"] == "text"
    assert runtime_env["worker_process_setup_hook"] == "cube_split.logging_config.worker_setup"


def test_resolve_ray_chunk_size_auto_prefers_full_fanout_for_small_runs():
    assert _resolve_ray_chunk_size(task_group_count=8, parallelism=8, requested_chunk_size=0) == 1
    assert _resolve_ray_chunk_size(task_group_count=8, parallelism=4, requested_chunk_size=0) == 1


def test_resolve_ray_chunk_size_manual_value_is_preserved():
    assert _resolve_ray_chunk_size(task_group_count=8, parallelism=4, requested_chunk_size=2) == 2


def test_prepare_task_rows_for_partitioning_adds_prefix_and_time_bucket():
    rows = _prepare_task_rows_for_partitioning(
        [
            {
                "space_code": "35f04",
                "acq_time": "2026-07-21T07:15:25+08:00",
            }
        ],
        partition_prefix_len=3,
        time_granularity="day",
    )

    assert rows[0]["space_code_prefix"] == "35f"
    assert rows[0]["time_bucket"] == "20260720"


def test_group_tasks_can_split_single_asset_by_space_prefix():
    tasks = [
        {"asset_path": "/source/a.tif", "space_code": "35f04", "space_code_prefix": "35f"},
        {"asset_path": "/source/a.tif", "space_code": "35f05", "space_code_prefix": "35f"},
        {"asset_path": "/source/a.tif", "space_code": "36a01", "space_code_prefix": "36a"},
    ]

    grouped = _group_tasks_for_local_processing(tasks, split_by_space_prefix=True)

    assert [[row["space_code"] for row in group] for group in grouped] == [["35f04", "35f05"], ["36a01"]]


def test_should_run_ingest_uses_metadata_backend_and_explicit_override():
    assert _should_run_ingest(Namespace(metadata_backend="none")) is False
    assert _should_run_ingest(Namespace(metadata_backend="postgres")) is True
    assert _should_run_ingest(Namespace(metadata_backend="sqlite")) is True
    assert _should_run_ingest(Namespace(metadata_backend="postgres", ingest_enabled=False)) is False


def test_logical_partition_does_not_shutdown_shared_ray(monkeypatch, tmp_path: Path):
    fake_ray = _FakeRay()
    fake_ray._initialized = True

    shutdown_ray_if_needed(fake_ray, already_initialized=True)

    assert fake_ray.shutdown_calls == 0


def test_staging_persist_reports_no_counts(monkeypatch):
    """``staging`` must not look like a direct write that landed zero rows.

    The store tells the two modes apart by ``inserted_counts``: ``None`` (staging,
    promote still pending) versus a full per-table mapping (rows already in the
    target tables).  An empty mapping made the store skip the promote and then drop
    the staged rows, silently completing the output with zero rows.
    """
    staged: list[dict] = []
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job.runtime_config.env_text",
        lambda name, default=None: {"CUBE_LOGICAL_CHUNK_PERSIST": "staging"}.get(name, default),
    )
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job._stage_chunk_rows",
        lambda **kwargs: staged.append(kwargs),
    )

    counts = _persist_chunk_rows(
        dataset_id="dataset-a", output_version="version-a", chunk_id="chunk-a",
        rows=[{"kind": "tiles", "row": {"output_id": "tile-1"}}],
    )

    assert counts is None
    assert len(staged) == 1


def _run_production_logical_case(
    monkeypatch,
    *,
    grid_type: str,
    grid_level: int,
    asset_bbox: list[float],
    cover_mode: str,
    shards_per_task: int,
):
    monkeypatch.setenv("CUBE_LOGICAL_SHARDS_PER_TASK", str(shards_per_task))
    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_PERSIST", "direct")
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "")
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(
            endpoint="localhost:9000", access_key="key", secret_key="secret",
            secure=False, bucket="cube",
        ),
    )

    uploads: dict[str, bytes] = {}

    class _MissingObject(Exception):
        code = "NoSuchKey"

    class _FakeMinio:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def stat_object(self, bucket, key):
            raise _MissingObject(key)

        def put_object(self, bucket, key, data, length, content_type=None, metadata=None):
            uploads[key] = data.getvalue()

    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=_FakeMinio))

    persisted: list[dict] = []
    monkeypatch.setattr(
        logical_chunk_job,
        "_persist_chunk_rows",
        lambda **kwargs: persisted.append(kwargs) or {"grid_cells": 0, "tiles": 0, "indexes": 0},
    )

    dataset_bands = [
        {"source_asset_id": "asset-a", "band_code": "B01", "attributes": {"band_unit_id": "unit-b01"}},
        {"source_asset_id": "asset-a", "band_code": "B02", "attributes": {"band_unit_id": "unit-b02"}},
    ]
    payload = {
        "dataset": {
            "dataset_id": "dataset-logical",
            "assets": [{
                "source_asset_id": "asset-a",
                "bbox": asset_bbox,
                "time_start": "2020-07-01T00:00:00Z",
                "cog_uri": "s3://cube/cube/source/asset-a.tif",
            }],
            "bands": dataset_bands,
        },
        "task_id": "task-logical",
        "output_version": "version-a",
        "grid_type": grid_type,
        "requested_grid_level": grid_level,
        "cover_mode": cover_mode,
        "time_granularity": "day",
    }

    values = list(logical_chunk_job._logical_task_values(payload))
    for value in values:
        logical_chunk_job._plan_logical_chunk(value)

    baseline_sdk = CubeEncoderSDK()
    expected_cells = [
        (str(cell.space_code), int(cell.grid_level), cell.topology_code)
        for cell in baseline_sdk.cover(
            grid_type=grid_type,
            requested_grid_level=grid_level,
            cover_mode=cover_mode,
            boundary_type=BoundaryType.BBOX,
            bbox=asset_bbox,
            crs="EPSG:4326",
        )
    ]
    expected_keys = set(expected_cells)
    assert len(expected_cells) == len(expected_keys)

    all_rows = [row for entry in persisted for row in entry["rows"]]
    grid_rows = [row["row"] for row in all_rows if row["kind"] == "grid_cells"]
    grid_keys = [(row["space_code"], int(row["grid_level"]), row["topology_code"]) for row in grid_rows]
    assert set(grid_keys) == expected_keys
    assert len(grid_keys) == len(expected_keys)

    all_tiles = [row["row"] for row in all_rows if row["kind"] == "tiles"]
    all_indexes = [row["row"] for row in all_rows if row["kind"] == "indexes"]
    assert len(all_tiles) == len(expected_keys) * len(dataset_bands)
    assert len(all_indexes) == len(expected_keys) * len(dataset_bands)
    for band in dataset_bands:
        band_code = band["band_code"]
        tiles = [row for row in all_tiles if row["band_code"] == band_code]
        indexes = [row for row in all_indexes if row["band_code"] == band_code]
        assert len(tiles) == len(expected_keys)
        assert len(indexes) == len(expected_keys)
        assert {(row["space_code"], int(row["grid_level"]), row["topology_code"]) for row in tiles} == expected_keys
        assert {(row["space_code"], int(row["grid_level"]), row["topology_code"]) for row in indexes} == expected_keys
    st_codes_by_cell: dict[tuple[str, int, str | None], set[str]] = {}
    for row in all_indexes:
        st_codes_by_cell.setdefault((row["space_code"], int(row["grid_level"]), row["topology_code"]), set()).add(row["st_code"])
    assert all(len(codes) == 1 for codes in st_codes_by_cell.values())

    import gzip

    uploaded_ids = sorted(
        json.loads(line)["row"]["output_id"]
        for content in uploads.values()
        for line in gzip.decompress(content).splitlines()
    )
    assert uploaded_ids == sorted(entry["row"]["output_id"] for entry in all_rows)
    return expected_keys


@pytest.mark.parametrize("shards_per_task", [1, 4])
@pytest.mark.parametrize("cover_mode", ["intersect", "contain", "minimal"])
@pytest.mark.parametrize(
    ("grid_type", "grid_level", "asset_bbox"),
    [
        ("geohash", 4, [116.0, 39.0, 117.2, 40.0]),
        ("geohash", 5, [116.3, 39.8, 116.5, 40.0]),
        ("mgrs", 0, [5.8, 47.8, 6.4, 48.2]),
        ("mgrs", 1, [5.9, 47.9, 6.2, 48.1]),
    ],
)
def test_logical_cover_modes_match_whole_sdk_across_shards(
    monkeypatch, grid_type, grid_level, asset_bbox, cover_mode, shards_per_task,
):
    _run_production_logical_case(
        monkeypatch,
        grid_type=grid_type,
        grid_level=grid_level,
        asset_bbox=asset_bbox,
        cover_mode=cover_mode,
        shards_per_task=shards_per_task,
    )


@pytest.mark.parametrize(("grid_type", "level"), [("geohash", 5), ("mgrs", 1)])
def test_minimal_compacts_parents_across_shards(monkeypatch, grid_type, level):
    cells = _run_production_logical_case(
        monkeypatch, grid_type=grid_type, grid_level=level, asset_bbox=[112.0, 33.3, 113.3, 34.4],
        cover_mode="minimal", shards_per_task=4,
    )
    assert any(actual_level < level for _, actual_level, _ in cells)


def test_granted_logical_driver_emits_only_one_extra_real_pending_reference(monkeypatch):
    from cube_split.jobs.ray_capacity import RayCapacity

    tracker = {"active": 0, "maximum": 0, "options": []}
    monkeypatch.setitem(__import__("sys").modules, "ray", _BoundedLogicalChunkRay(tracker))
    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "4")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "shape_worker")
    monkeypatch.setenv("CUBE_LOGICAL_MAX_IN_FLIGHT", "12")
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job.read_ray_capacity",
                        lambda _ray, _options: RayCapacity(1, 1, 1, 1, 0))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_values",
                        lambda _payload: ({"name": f"chunk-{i}"} for i in range(5)))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk",
                        lambda value: {"chunk_id": value["name"]})

    outcomes = run_logical_chunk_jobs([{
        "dataset": {"dataset_id": "dataset-grant"}, "task_id": "granted", "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 4, "ray_address": "auto",
    }], runtime_env=None)
    assert len(outcomes[0]["result"]["chunks"]) == 5
    assert tracker["options"] == [{"num_cpus": 1, "resources": {"shape_worker": 1}}] * 5
    assert tracker["maximum"] == 2  # one eligible slot + one real queued task


def test_granted_logical_keeps_failed_async_cancel_refs_charged(monkeypatch):
    from cube_split.jobs.ray_capacity import RayCapacity

    tracker = {"active": 0, "maximum": 0, "options": []}

    class DelayCancelRay(_BoundedLogicalChunkRay):
        def __init__(self, tracker):
            super().__init__(tracker)
            self.cancelled = []

        def get(self, ref):
            if ref.value.get("chunk_id") == "bad:0":
                raise ValueError("first group failed")
            return super().get(ref)

        def cancel(self, ref, *, force):
            self.cancelled.append(ref)
            raise TimeoutError("cancel RPC has not taken effect")

    ray = DelayCancelRay(tracker)
    monkeypatch.setitem(__import__("sys").modules, "ray", ray)
    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "4")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "shape_worker")
    monkeypatch.setenv("CUBE_LOGICAL_MAX_IN_FLIGHT", "16")
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job.read_ray_capacity",
                        lambda _ray, _options: RayCapacity(5, 5, 5, 5, 0))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_values",
                        lambda payload: ({"name": f"{payload['dataset']['dataset_id']}:{i}"} for i in range(4)))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk",
                        lambda value: {"chunk_id": value["name"]})

    outcomes = run_logical_chunk_jobs([{
        "dataset": {"dataset_id": name}, "task_id": name, "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 4, "ray_address": "auto",
    } for name in ("bad", "good")], runtime_env=None)
    assert "error" in outcomes[0] and "result" in outcomes[1]
    assert len(ray.cancelled) > 0 and len(set(ray.cancelled)) == len(ray.cancelled)
    assert tracker["maximum"] == 4 and tracker["active"] == 0


def test_granted_logical_retry_waits_for_refreshed_probe_budget(monkeypatch):
    from cube_split.jobs.ray_capacity import RayCapacity, RayCapacityPoll

    tracker = {"active": 0, "maximum": 0, "options": []}
    now = [0.0]

    class ShrinkingRay(_BoundedLogicalChunkRay):
        active_at_wait = []

        def wait(self, pending, num_returns=1, timeout=1.0):
            self.active_at_wait.append(len(pending))
            return super().wait(pending, num_returns=num_returns, timeout=timeout)

        def get(self, ref):
            if not now[0]:
                now[0] = 1.0
                raise RuntimeError("transient receipt timeout")
            return super().get(ref)

    ray = ShrinkingRay(tracker)
    monkeypatch.setitem(__import__("sys").modules, "ray", ray)
    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "3")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "shape_worker")
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job.RayCapacityPoll",
                        lambda read, **kwargs: RayCapacityPoll(read, clock=lambda: now[0], **kwargs))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job.read_ray_capacity",
                        lambda _ray, _o: RayCapacity(0, 0, 0, 0, 1) if now[0] else RayCapacity(2, 2, 2, 2, 0))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_values",
                        lambda _payload: ({"name": f"chunk-{i}"} for i in range(3)))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk",
                        lambda value: {"chunk_id": value["name"]})

    outcomes = run_logical_chunk_jobs([{
        "dataset": {"dataset_id": "dataset-grant"}, "task_id": "granted", "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 4, "ray_address": "auto",
    }], runtime_env=None)
    assert len(outcomes[0]["result"]["chunks"]) == 3
    assert ray.active_at_wait == [3, 2, 1, 1]
