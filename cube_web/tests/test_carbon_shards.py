"""Regression tests for carbon band merging and raw-row sharding in the web runner."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import cube_web.services.partition_dataset_runner as runner_module
from cube_split.jobs.cancellation import PartitionCancelledError
from cube_web.services.partition_dataset_runner import (
    _carbon_plan_asset_payload,
    _carbon_slice_ranges,
    _run_carbon_dataset_jobs,
)


def _clear_dispatch_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "CUBE_CARBON_MAX_IN_FLIGHT",
        "CUBE_CARBON_MAX_RETRIES",
        "CUBE_LOGICAL_MAX_IN_FLIGHT",
        "CUBE_WEB_DISPATCH_TASK_SLOTS",
        "CUBE_WEB_DISPATCH_WORKER_RESOURCE",
        "RAY_ACTOR_NODE_RESOURCE",
        "CUBE_WEB_RAY_WORKER_RESOURCE",
    ):
        monkeypatch.delenv(name, raising=False)


def _carbon_payload(
    *,
    dataset_id: str = "carbon-dataset",
    task_id: str = "task-carbon",
    output_version: str = "v1",
    grid_type: str = "isea4h",
    grid_level: int = 6,
    time_granularity: str = "day",
    product_type: str = "xco2",
    source_uri: str = "s3://bucket/oco2.nc4",
    source_format: str = "netcdf",
    checksum: str = "a" * 64,
    source_asset_id: str = "asset-1",
    bands: tuple[str, ...] = ("xco2",),
    max_observations: int | None = None,
    max_cells_per_asset: int = 0,
    worker_container_limit: int = 0,
) -> dict[str, object]:
    return {
        "dataset": {
            "dataset_id": dataset_id,
            "data_type": "carbon",
            "product_type": product_type,
            "assets": [{
                "source_asset_id": source_asset_id,
                "source_uri": source_uri,
                "source_format": source_format,
                "checksum": checksum,
            }],
            "bands": [
                {"source_asset_id": source_asset_id, "band_code": band_code}
                for band_code in bands
            ],
        },
        "task_id": task_id,
        "output_version": output_version,
        "grid_type": grid_type,
        "requested_grid_level": grid_level,
        "cover_mode": "intersect",
        "max_cells_per_asset": max_cells_per_asset,
        "time_granularity": time_granularity,
        "max_observations": max_observations,
        "worker_container_limit": worker_container_limit,
        "ray_address": "10.0.0.1:6379",
    }


class _FakeRef:
    def __init__(self, index: int, function: object, payload: dict[str, object], options: dict[str, object] | None) -> None:
        self.index = index
        self.function = function
        self.payload = payload
        self.options = options or {}
        self.result: object = None
        self.error: BaseException | None = None


class _FakeRemote:
    def __init__(self, ray: "_FakeRay", function: object) -> None:
        self._ray = ray
        self._function = function
        self.options_value: dict[str, object] | None = None

    def options(self, **kwargs: object) -> "_FakeRemote":
        clone = _FakeRemote(self._ray, self._function)
        clone.options_value = kwargs
        return clone

    def remote(self, payload: dict[str, object]) -> _FakeRef:
        reference = _FakeRef(len(self._ray.submitted), self._function, payload, self.options_value)
        self._ray.submitted.append(reference)
        return reference


class _FakeRay:
    def __init__(self, handler, *, completion: str = "lifo", cpu: float | None = None) -> None:
        self.handler = handler
        self.completion = completion
        self.cpu = cpu
        self.submitted: list[_FakeRef] = []
        self.wait_calls: list[list[_FakeRef]] = []
        self.cancelled: list[_FakeRef] = []
        self.max_active = 0

    def remote(self, function: object) -> _FakeRemote:
        return _FakeRemote(self, function)

    def is_initialized(self) -> bool:
        return True

    def cluster_resources(self) -> dict[str, float]:
        return {"CPU": self.cpu} if self.cpu is not None else {}

    def wait(self, refs, num_returns: int = 1, timeout: float = 1.0):
        pending = list(refs)
        self.wait_calls.append(pending)
        self.max_active = max(self.max_active, len(pending))
        if not pending:
            return [], []
        reference = pending[-1] if self.completion == "lifo" else pending[0]
        try:
            reference.result = self.handler(reference)
        except BaseException as exc:  # noqa: BLE001 - fake Ray records task failures
            reference.error = exc
        remaining = [item for item in pending if item is not reference]
        return [reference], remaining

    def get(self, reference: _FakeRef):
        if reference.error is not None:
            raise reference.error
        return reference.result

    def cancel(self, reference: _FakeRef, force: bool = False) -> None:
        self.cancelled.append(reference)


def _install_fake_functions(monkeypatch: pytest.MonkeyPatch, plan, worker) -> None:
    plan.__name__ = "_carbon_plan_asset_payload"
    worker.__name__ = "_execute_carbon_dataset_payload"
    monkeypatch.setattr(runner_module, "_carbon_plan_asset_payload", plan)
    monkeypatch.setattr(runner_module, "_execute_carbon_dataset_payload", worker)


def _fake_worker_result(
    payload: dict[str, object],
    counts: dict[str, int],
    *,
    fail_measurement: str | None = None,
    missing_index: int | None = None,
    extra_duplicate: bool = False,
) -> dict[str, object]:
    dataset = payload["dataset"]
    assert isinstance(dataset, dict)
    assets = dataset.get("assets") or []
    assert len(assets) == 1, "worker must receive a single-asset payload"
    asset = assets[0]
    asset_id = asset["source_asset_id"]
    source_uri = str(asset["source_uri"])
    total = counts.get(source_uri, 0)
    raw_slice = payload.get("_carbon_slice")
    if raw_slice is None:
        start, stop = 0, total
        max_observations = payload.get("max_observations")
        if max_observations is not None:
            stop = min(stop, int(max_observations))
    else:
        start, stop = int(raw_slice[0]), int(raw_slice[1])
    bands = [str(band["band_code"]) for band in dataset.get("bands") or []]
    if (
        fail_measurement is not None
        and fail_measurement in bands
        and missing_index is not None
        and start <= missing_index < stop
    ):
        raise ValueError(
            f"carbon observation does not contain requested measurement {fail_measurement!r}; "
            f"available={sorted(band for band in bands if band != fail_measurement)}"
        )
    grid_type = str(payload["grid_type"])
    grid_level = int(payload["requested_grid_level"])
    tiles: list[dict[str, object]] = []
    indexes: list[dict[str, object]] = []
    cells: dict[tuple[object, ...], dict[str, object]] = {}
    for observation_index in range(start, stop):
        cell_code = f"cell-{observation_index % 3}"
        cell_key = (grid_type, grid_level, cell_code, None)
        if cell_key not in cells:
            cells[cell_key] = {
                "output_id": f"cell-{grid_type}-{grid_level}-{cell_code}",
                "grid_type": grid_type,
                "grid_level": grid_level,
                "space_code": cell_code,
                "topology_code": None,
                "geometry": {"type": "Point", "coordinates": [116.0, 39.0]},
            }
        for band_code in bands:
            output_id = f"{dataset['dataset_id']}:{payload['output_version']}:{asset_id}:{band_code}:{observation_index}"
            time_bucket = f"20260424-{observation_index:09d}"
            tiles.append({
                "output_id": output_id,
                "source_asset_id": asset_id,
                "band_code": band_code,
                "grid_type": grid_type,
                "grid_level": grid_level,
                "space_code": cell_code,
                "topology_code": None,
                "time_bucket": time_bucket,
                "bbox": [116.0, 39.0, 116.1, 39.1],
            })
            indexes.append({
                "output_id": f"{output_id}-index",
                "source_asset_id": asset_id,
                "band_code": band_code,
                "grid_type": grid_type,
                "grid_level": grid_level,
                "space_code": cell_code,
                "topology_code": None,
                "time_bucket": time_bucket,
                "attributes": {
                    "source_index": observation_index,
                    "band_code": band_code,
                },
            })
    if extra_duplicate and tiles:
        tiles.append(dict(tiles[0]))
        indexes.append(dict(indexes[0]))
    return {
        "dataset_id": dataset["dataset_id"],
        "task_id": payload["task_id"],
        "output_version": payload["output_version"],
        "grid_type": grid_type,
        "requested_grid_level": grid_level,
        "partition_method": "entity" if grid_type == "isea4h" else "logical",
        "execution_engine": "ray",
        "object_prefix": f"partition/{dataset['dataset_id']}/versions/{payload['output_version']}/",
        "tiles": tiles,
        "indexes": indexes,
        "grid_cells": list(cells.values()),
        "timings": {"worker": {
            "scope": "carbon_worker",
            "slice": None if raw_slice is None else [start, stop],
            "bands": bands,
            "asset_id": asset_id,
        }},
    }


def test_carbon_slice_ranges_are_adaptive_and_capped_around_5000() -> None:
    assert _carbon_slice_ranges(12_000, 4) == [
        (0, 3_000), (3_000, 6_000), (6_000, 9_000), (9_000, 12_000),
    ]
    assert _carbon_slice_ranges(12_000, 2) == [
        (0, 5_000), (5_000, 10_000), (10_000, 12_000),
    ]
    assert _carbon_slice_ranges(50_000, 4) == [
        (start, min(start + 5_000, 50_000)) for start in range(0, 50_000, 5_000)
    ]
    assert _carbon_slice_ranges(500, 4) == [(0, 500)]
    assert _carbon_slice_ranges(0, 4) == [(0, 0)]


def test_carbon_shards_merge_bands_plan_once_and_allocate_per_payload(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    counts = {"s3://bucket/oco2.nc4": 12_000}
    plan_calls: list[dict[str, object]] = []
    worker_calls: list[dict[str, object]] = []

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        plan_calls.append(payload)
        dataset = payload["dataset"]
        assert isinstance(dataset, dict)
        assert len(dataset["assets"]) == 1
        assert [band["band_code"] for band in dataset["bands"]] == ["xco2", "sif"]
        return {"count": counts[dataset["assets"][0]["source_uri"]]}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        worker_calls.append(payload)
        dataset = payload["dataset"]
        assert isinstance(dataset, dict)
        assert len(dataset["assets"]) == 1
        assert [band["band_code"] for band in dataset["bands"]] == ["xco2", "sif"]
        assert "_carbon_slice" in payload
        return _fake_worker_result(payload, counts, extra_duplicate=True)

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [
        _carbon_payload(bands=("xco2",), max_cells_per_asset=1, worker_container_limit=2),
        _carbon_payload(bands=("sif",), max_cells_per_asset=1, worker_container_limit=2),
    ]

    outcomes = _run_carbon_dataset_jobs(payloads, {"env_vars": {}}, None)

    assert len(plan_calls) == 1
    assert len(worker_calls) == 3
    assert [
        reference.payload["_carbon_slice"]
        for reference in ray.submitted
        if reference.function is fake_worker
    ] == [
        (0, 5_000), (5_000, 10_000), (10_000, 12_000),
    ]
    assert ray.max_active == 2
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == ["carbon-dataset"] * 2
    xco2_result, sif_result = (outcome["result"] for outcome in outcomes)
    assert len(xco2_result["tiles"]) == 12_000
    assert len(xco2_result["indexes"]) == 12_000
    assert len(sif_result["tiles"]) == 12_000
    assert len(sif_result["indexes"]) == 12_000
    assert {tile["band_code"] for tile in xco2_result["tiles"]} == {"xco2"}
    assert {tile["band_code"] for tile in sif_result["tiles"]} == {"sif"}
    assert [tile["time_bucket"] for tile in xco2_result["tiles"]] == [
        f"20260424-{index:09d}" for index in range(12_000)
    ]
    # Duplicate output rows from a worker are globally deduplicated; grid cells
    # stay unique across slices even when max_cells_per_asset is below 3.
    assert len({tile["output_id"] for tile in xco2_result["tiles"]}) == 12_000
    assert len(xco2_result["grid_cells"]) == 3
    assert len(sif_result["grid_cells"]) == 3
    assert all(cell["tile_count"] == 4_000 and cell["index_count"] == 4_000 for cell in xco2_result["grid_cells"])
    assert all(cell["tile_count"] == 4_000 and cell["index_count"] == 4_000 for cell in sif_result["grid_cells"])
    assert sum(cell["tile_count"] for cell in xco2_result["grid_cells"]) == len(xco2_result["tiles"])
    assert sum(cell["index_count"] for cell in xco2_result["grid_cells"]) == len(xco2_result["indexes"])
    assert len(xco2_result["timings"]["workers"]) == 3
    assert xco2_result["timings"]["driver"]["scope"] == "carbon_driver"
    assert ray.submitted[0].payload is not None
    assert all(ref.payload["dataset"]["bands"] for ref in ray.submitted[1:])


def test_carbon_shards_multiband_payload_counts_each_output_unit_once(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    counts = {"s3://bucket/oco2.nc4": 12_000}

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        return {"count": 12_000}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        return _fake_worker_result(payload, counts)

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)

    outcomes = _run_carbon_dataset_jobs(
        [_carbon_payload(bands=("xco2", "sif"))], None, None,
    )

    result = outcomes[0]["result"]
    assert len(result["tiles"]) == 24_000
    assert len(result["indexes"]) == 24_000
    assert len(result["grid_cells"]) == 3
    assert all(cell["tile_count"] == 8_000 and cell["index_count"] == 8_000 for cell in result["grid_cells"])
    assert sum(cell["tile_count"] for cell in result["grid_cells"]) == 24_000


def test_carbon_shards_isolate_missing_explicit_band_by_splitting(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    monkeypatch.setenv("CUBE_CARBON_MAX_RETRIES", "0")
    counts = {"s3://bucket/oco2.nc4": 12_000}
    submitted_slices: list[tuple[tuple[int, int], tuple[str, ...]]] = []

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        return {"count": 12_000}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        dataset = payload["dataset"]
        assert isinstance(dataset, dict)
        assert len(dataset["assets"]) == 1
        bands = tuple(str(band["band_code"]) for band in dataset["bands"])
        submitted_slices.append((tuple(payload["_carbon_slice"]), bands))
        return _fake_worker_result(
            payload,
            counts,
            fail_measurement="sif",
            missing_index=7_000,
        )

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [
        _carbon_payload(bands=("xco2",)),
        _carbon_payload(bands=("sif",)),
    ]

    outcomes = _run_carbon_dataset_jobs(payloads, None, None)

    assert ("result" in outcomes[0])
    assert "error" in outcomes[1] and "sif" in outcomes[1]["error"]
    xco2_result = outcomes[0]["result"]
    assert len(xco2_result["tiles"]) == 12_000
    assert {tile["band_code"] for tile in xco2_result["tiles"]} == {"xco2"}
    assert [tile["time_bucket"] for tile in xco2_result["tiles"]] == [
        f"20260424-{index:09d}" for index in range(12_000)
    ]
    assert all(cell["tile_count"] == 4_000 and cell["index_count"] == 4_000 for cell in xco2_result["grid_cells"])
    # The failing middle shard was split into one task per band; the healthy
    # outer shards stayed merged.
    assert ((5_000, 10_000), ("xco2",)) in submitted_slices
    assert ((5_000, 10_000), ("sif",)) in submitted_slices
    assert ((0, 5_000), ("xco2", "sif")) in submitted_slices
    assert ((10_000, 12_000), ("xco2", "sif")) in submitted_slices
    assert len(submitted_slices) == 5


def test_carbon_shards_fallback_preserves_budgeted_and_unsupported_semantics(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    counts = {"s3://bucket/oco2.nc4": 100}
    plan_payloads: list[dict[str, object]] = []
    worker_payloads: list[dict[str, object]] = []

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        plan_payloads.append(payload)
        return {"count": None}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        worker_payloads.append(payload)
        return _fake_worker_result(payload, counts)

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)
    budgeted = _carbon_payload(bands=("xco2",), max_observations=25, task_id="task-budget")
    unsupported = _carbon_payload(bands=("xco2", "sif"), task_id="task-unsupported")

    outcomes = _run_carbon_dataset_jobs([budgeted, unsupported], None, None)

    assert len(plan_payloads) == 1
    assert len(worker_payloads) == 2
    assert [
        reference.payload["task_id"]
        for reference in ray.submitted
        if reference.function is fake_worker
    ] == ["task-budget", "task-unsupported"]
    assert all("_carbon_slice" not in payload for payload in worker_payloads)
    worker_payloads_by_id = {payload["task_id"]: payload for payload in worker_payloads}
    assert len(worker_payloads_by_id["task-budget"]["dataset"]["bands"]) == 1
    assert len(worker_payloads_by_id["task-unsupported"]["dataset"]["bands"]) == 2
    assert [outcome["result"]["task_id"] for outcome in outcomes] == ["task-budget", "task-unsupported"]
    assert len(outcomes[0]["result"]["tiles"]) == 25
    assert len(outcomes[1]["result"]["tiles"]) == 200
    assert outcomes[0]["result"]["timings"]["workers"][0]["scope"] == "carbon_worker"
    for outcome in outcomes:
        result = outcome["result"]
        assert sum(cell["tile_count"] for cell in result["grid_cells"]) == len(result["tiles"])
        assert sum(cell["index_count"] for cell in result["grid_cells"]) == len(result["indexes"])


def test_carbon_shards_plan_failure_and_worker_failure_are_isolated(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        raise ValueError("unsupported carbon planning source")

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        if payload["task_id"] == "bad-task":
            raise ValueError("bad carbon input")
        return _fake_worker_result(payload, {"s3://bucket/oco2.nc4": 10})

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [
        _carbon_payload(task_id="bad-task"),
        _carbon_payload(task_id="good-task"),
    ]

    outcomes = _run_carbon_dataset_jobs(payloads, None, None)

    assert "error" in outcomes[0] and "bad carbon input" in outcomes[0]["error"]
    assert outcomes[1]["result"]["task_id"] == "good-task"
    assert len(outcomes[1]["result"]["tiles"]) == 10


def test_carbon_shards_retry_transient_plan_and_slice_failures(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_RETRIES", "1")
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    counts = {"s3://bucket/oco2.nc4": 12_000}
    attempts: dict[tuple[str, object], int] = {}

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        key = ("plan", None)
        attempts[key] = attempts.get(key, 0) + 1
        if attempts[key] == 1:
            raise ConnectionError("temporary planning failure")
        return {"count": 12_000}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        slice_key = tuple(payload["_carbon_slice"])
        key = ("worker", slice_key)
        attempts[key] = attempts.get(key, 0) + 1
        if slice_key == (0, 5_000) and attempts[key] == 1:
            raise ConnectionError("temporary worker failure")
        return _fake_worker_result(payload, counts)

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)

    outcomes = _run_carbon_dataset_jobs([_carbon_payload()], None, None)

    assert "result" in outcomes[0]
    assert len(outcomes[0]["result"]["tiles"]) == 12_000
    assert attempts[("plan", None)] == 2
    assert attempts[("worker", (0, 5_000))] == 2
    assert outcomes[0]["result"]["timings"]["driver"]["counters"]["ray_task_retry_count"] == 2


def test_carbon_shards_cancel_pending_execution_and_raise(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    counts = {"s3://bucket/oco2.nc4": 12_000}

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        return {"count": 12_000}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        return _fake_worker_result(payload, counts)

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload))
    monkeypatch.setitem(sys.modules, "ray", ray)
    payload = _carbon_payload()

    with pytest.raises(PartitionCancelledError):
        _run_carbon_dataset_jobs(
            [payload],
            None,
            lambda: len(ray.wait_calls) >= 2,
        )

    assert len(ray.cancelled) == 2
    assert all(reference.function is fake_worker for reference in ray.cancelled)


def test_carbon_shards_honor_dispatch_grant_without_cpu_stall(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "4")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "3")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "dispatch_worker")
    monkeypatch.setenv("RAY_ACTOR_NODE_RESOURCE", "node:10.0.0.2")
    monkeypatch.setenv("CUBE_WEB_RAY_WORKER_RESOURCE", "carbon_worker")
    counts = {"s3://bucket/oco2.nc4": 12_000}

    def fake_plan(payload: dict[str, object]) -> dict[str, object]:
        return {"count": 12_000}

    def fake_worker(payload: dict[str, object]) -> dict[str, object]:
        return _fake_worker_result(payload, counts)

    _install_fake_functions(monkeypatch, fake_plan, fake_worker)
    ray = _FakeRay(lambda reference: reference.function(reference.payload), cpu=0.5)
    monkeypatch.setitem(sys.modules, "ray", ray)

    outcomes = _run_carbon_dataset_jobs([_carbon_payload(worker_container_limit=4)], None, None)

    assert "result" in outcomes[0]
    assert ray.max_active == 3
    assert len([ref for ref in ray.submitted if ref.function is fake_worker]) == 3
    for reference in ray.submitted:
        assert reference.options["num_cpus"] == 1
        assert reference.options["resources"] == {
            "node:10.0.0.2": 0.001,
            "carbon_worker": 1,
            "dispatch_worker": 1,
        }


def test_carbon_plan_payload_uses_verified_source_and_count_api(monkeypatch) -> None:
    calls: dict[str, object] = {}
    payload = _carbon_payload(product_type="sif", bands=("SIF_758nm",))
    monkeypatch.setattr(
        runner_module.runtime_config,
        "minio_settings",
        lambda **_: SimpleNamespace(
            endpoint="minio:9000",
            access_key="key",
            secret_key="secret",
            bucket="cube",
            secure=False,
        ),
    )
    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=lambda *args, **kwargs: object()))

    def fake_verified(*, asset, client, timing):
        calls["asset"] = asset
        calls["client"] = client
        calls["timing_scope"] = timing
        return Path("/tmp/fake.sif"), "s3://bucket/fake.sif", "b" * 64, 123

    monkeypatch.setattr(runner_module, "_carbon_verified_local_source", fake_verified)
    import cube_split.partition.carbon as carbon_module

    def fake_count(path, *, product_type):
        calls["path"] = path
        calls["product_type"] = product_type
        return 17

    monkeypatch.setattr(carbon_module, "carbon_observation_count", fake_count, raising=False)

    assert _carbon_plan_asset_payload(payload) == {"count": 17}
    assert calls["asset"] == payload["dataset"]["assets"][0]
    assert calls["path"] == Path("/tmp/fake.sif")
    assert calls["product_type"] == "sif"

    monkeypatch.setattr(carbon_module, "carbon_observation_count", lambda *_a, **_k: None, raising=False)
    assert _carbon_plan_asset_payload(payload) == {"count": None}
