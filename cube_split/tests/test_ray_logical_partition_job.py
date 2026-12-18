from __future__ import annotations

import json
import sys
from argparse import Namespace
from pathlib import Path
from types import SimpleNamespace

import pytest
from grid_core.app.core.enums import BoundaryType
from grid_core.sdk import CubeEncoderSDK

from cube_web.services.partition_contracts import OutputIdentity, make_output_id

import cube_split.jobs.ray_logical_chunk_job as logical_chunk_job
from cube_split.jobs.cancellation import shutdown_ray_if_needed
from cube_split.jobs.logical_chunk_codec import compress_logical_chunk, logical_chunk_id, serialize_logical_chunk_rows
from cube_split.jobs.ray_logical_chunk_job import (
    _persist_chunk_rows,
    _plan_logical_chunk,
    _time_bucket,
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

    def cover(self, **kwargs):
        return list(self._cells)

    def code_to_geometry(self, address=None):
        return {"type": "Polygon", "coordinates": [[[114.0, 33.0], [114.1, 33.0], [114.1, 33.1], [114.0, 33.1], [114.0, 33.0]]]}

    def generate_st_code(self, *, address, timestamp, time_granularity):
        self.st_code_calls.append(address.space_code)
        return _FakeStCodeValue(f"st:{address.space_code}")


def test_plan_logical_chunk_computes_st_code_once_per_cell(monkeypatch):
    """ST code only depends on the cell, so every band must reuse one computation."""
    import gzip
    from types import SimpleNamespace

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

    cover_calls: list[dict] = []

    class _RecordingSDK(CubeEncoderSDK):
        def cover(self, *args, **kwargs):
            cover_calls.append(dict(kwargs))
            return super().cover(*args, **kwargs)

    monkeypatch.setattr(logical_chunk_job, "CubeEncoderSDK", lambda: _RecordingSDK())
    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", lambda: _RecordingSDK())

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
    results = [logical_chunk_job._plan_logical_chunk(value) for value in values]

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
    grid_rows = [row for row in all_rows if row["kind"] == "grid_cells"]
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

    assert len(results) == len(values)
    assert uploads
    return values, persisted, cover_calls, expected_keys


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
    values, _persisted, cover_calls, expected_keys = _run_production_logical_case(
        monkeypatch,
        grid_type=grid_type,
        grid_level=grid_level,
        asset_bbox=asset_bbox,
        cover_mode=cover_mode,
        shards_per_task=shards_per_task,
    )
    if cover_mode == "minimal":
        assert len(cover_calls) == 1
        assert cover_calls[0]["cover_mode"] == "minimal"
        assert [float(value) for value in cover_calls[0]["bbox"]] == asset_bbox
        assigned = [
            (record["space_code"], int(record["grid_level"]), record.get("topology_code"))
            for value in values
            for record in value["planned_cells"]
        ]
        assert set(assigned) == expected_keys
        assert len(assigned) == len(expected_keys)
    else:
        assert cover_calls
        assert all(call["cover_mode"] == "intersect" for call in cover_calls)
        shard_bboxes = sorted(
            tuple(float(item) for item in shard)
            for value in values
            for shard in value["shards"]
        )
        called_bboxes = sorted(tuple(float(item) for item in call["bbox"]) for call in cover_calls)
        assert called_bboxes == shard_bboxes


def test_geohash_minimal_compacts_across_shards(monkeypatch):
    asset_bbox = [115.0, 38.0, 118.0, 41.0]
    values, _persisted, cover_calls, expected_keys = _run_production_logical_case(
        monkeypatch,
        grid_type="geohash",
        grid_level=4,
        asset_bbox=asset_bbox,
        cover_mode="minimal",
        shards_per_task=4,
    )
    assert len(cover_calls) == 1
    intersect_keys = {
        (str(cell.space_code), int(cell.grid_level), cell.topology_code)
        for cell in CubeEncoderSDK().cover(
            grid_type="geohash", requested_grid_level=4, cover_mode="intersect",
            boundary_type=BoundaryType.BBOX, bbox=asset_bbox, crs="EPSG:4326",
        )
    }
    assert expected_keys != intersect_keys
    assigned = {
        (record["space_code"], int(record["grid_level"]), record.get("topology_code"))
        for value in values
        for record in value["planned_cells"]
    }
    assert assigned == expected_keys


def test_mgrs_minimal_uses_sdk_encoding_set_as_baseline(monkeypatch):
    asset_bbox = [178.0, -1.0, 179.9, 0.2]
    values, _persisted, cover_calls, expected_keys = _run_production_logical_case(
        monkeypatch,
        grid_type="mgrs",
        grid_level=1,
        asset_bbox=asset_bbox,
        cover_mode="minimal",
        shards_per_task=4,
    )
    assert len(cover_calls) == 1
    assert cover_calls[0]["cover_mode"] == "minimal"
    intersect_keys = {
        (str(cell.space_code), int(cell.grid_level), cell.topology_code)
        for cell in CubeEncoderSDK().cover(
            grid_type="mgrs", requested_grid_level=1, cover_mode="intersect",
            boundary_type=BoundaryType.BBOX, bbox=asset_bbox, crs="EPSG:4326",
        )
    }
    assert expected_keys != intersect_keys
    assigned = {
        (record["space_code"], int(record["grid_level"]), record.get("topology_code"))
        for value in values
        for record in value["planned_cells"]
    }
    assert assigned == expected_keys
