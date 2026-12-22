"""Regression tests for the web-side normalized partition runner orchestration."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import cube_web.services.partition_dataset_runner as runner_module
from cube_split.jobs.cancellation import PartitionCancelledError
from cube_web.services.partition_dataset_runner import (
    NormalizedPartitionDatasetRunner,
    _carbon_index_attributes,
    _consume_observation_budget,
    _execute_carbon_dataset_payload,
    _record_asset_cell,
    _run_carbon_dataset_jobs,
    _run_dataset_on_ray,
)


def test_dataset_ray_task_uses_configured_node_resource(monkeypatch) -> None:
    class FakeRemoteTask:
        def __init__(self) -> None:
            self.options_value = None

        def options(self, **kwargs):
            self.options_value = kwargs
            return self

        def remote(self, _payload):
            return "task-ref"

    class FakeRay:
        def __init__(self) -> None:
            self.task = FakeRemoteTask()

        def remote(self, _function):
            return self.task

        def is_initialized(self) -> bool:
            return True

        def get(self, ref):
            assert ref == "task-ref"
            return {"status": "completed"}

    ray = FakeRay()
    monkeypatch.setitem(sys.modules, "ray", ray)
    monkeypatch.setenv("RAY_ACTOR_NODE_RESOURCE", "node:10.3.100.180")
    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "")

    result = _run_dataset_on_ray({"ray_address": "10.3.100.182:6379"}, None)

    assert result["status"] == "completed"
    assert result["timings"]["driver"]["scope"] == "raster_driver"
    assert ray.task.options_value == {"resources": {"node:10.3.100.180": 0.001}}


def test_run_datasets_routes_mixed_batch_by_data_type_and_keeps_methods(monkeypatch) -> None:
    import cube_split.jobs.ray_entity_dataset_job as entity_module
    import cube_split.jobs.ray_logical_chunk_job as logical_module

    captured: dict[str, list[dict[str, object]]] = {"logical": [], "entity": [], "carbon": []}

    def fake_logical(payloads, _runtime_env, _cancellation_check):
        captured["logical"].extend(payloads)
        return [{"result": {"dataset_id": payload["dataset"]["dataset_id"], "partition_method": "logical"}} for payload in payloads]

    def fake_entity(payloads, _runtime_env, _cancellation_check):
        captured["entity"].extend(payloads)
        return [{"result": {"dataset_id": payload["dataset"]["dataset_id"], "partition_method": "entity"}} for payload in payloads]

    def fake_carbon(payloads, _runtime_env, _cancellation_check):
        captured["carbon"].extend(payloads)
        return [{"result": {"dataset_id": payload["dataset"]["dataset_id"], "partition_method": "logical"}} for payload in payloads]

    runner = NormalizedPartitionDatasetRunner()
    monkeypatch.setattr(runner, "_ray_execution_context", lambda: ("ray-address", {"env_vars": {}}))
    monkeypatch.setattr(runner, "_verify_assets_exist", lambda _payloads: None)
    monkeypatch.setattr(logical_module, "run_logical_chunk_jobs", fake_logical)
    monkeypatch.setattr(entity_module, "run_entity_dataset_jobs", fake_entity)
    monkeypatch.setattr(runner_module, "_run_carbon_dataset_jobs", fake_carbon)
    datasets = [
        ("logical-geohash", "optical", "geohash", 5),
        ("entity-isea4h", "optical", "isea4h", 6),
        ("carbon-isea4h", "carbon", "isea4h", 6),
        ("carbon-geohash", "carbon", "geohash", 5),
    ]
    runs = [
        {
            "dataset": SimpleNamespace(
                data_type=data_type,
                model_dump=lambda dataset_id=dataset_id, data_type=data_type, **_kwargs: {
                    "dataset_id": dataset_id, "data_type": data_type, "assets": [], "bands": [],
                },
            ),
            "task_id": f"task-{dataset_id}",
            "output_version": "v1",
            "grid_type": grid_type,
            "requested_grid_level": grid_level,
            "cover_mode": "intersect",
            "max_cells_per_asset": 0,
            "time_granularity": "day",
            "max_observations": None,
        }
        for dataset_id, data_type, grid_type, grid_level in datasets
    ]

    outcomes = runner.run_datasets(runs=runs)

    assert [payload["dataset"]["dataset_id"] for payload in captured["logical"]] == ["logical-geohash"]
    assert [payload["dataset"]["dataset_id"] for payload in captured["entity"]] == ["entity-isea4h"]
    assert [payload["dataset"]["dataset_id"] for payload in captured["carbon"]] == ["carbon-isea4h", "carbon-geohash"]
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == [
        "logical-geohash", "entity-isea4h", "carbon-isea4h", "carbon-geohash",
    ]
    assert [outcome["result"]["partition_method"] for outcome in outcomes] == [
        "logical", "entity", "logical", "logical",
    ]


def test_entity_units_use_one_batch_driver_and_keep_input_order(monkeypatch) -> None:
    import cube_split.jobs.ray_entity_dataset_job as entity_module

    observed_payloads = []

    def fake_entity_batch(payloads, _runtime_env, _cancellation_check):
        observed_payloads.extend(payloads)
        return [
            {"result": {"dataset_id": payload["dataset"]["dataset_id"]}}
            for payload in payloads
        ]

    runner = NormalizedPartitionDatasetRunner()
    monkeypatch.setattr(runner, "_ray_execution_context", lambda: ("ray-address", {"env_vars": {}}))
    monkeypatch.setattr(runner, "_verify_assets_exist", lambda _payloads: None)
    monkeypatch.setattr(entity_module, "run_entity_dataset_jobs", fake_entity_batch)
    first = SimpleNamespace(data_type="optical", model_dump=lambda **_kwargs: {"dataset_id": "first", "data_type": "optical"})
    second = SimpleNamespace(data_type="radar", model_dump=lambda **_kwargs: {"dataset_id": "second", "data_type": "radar"})

    outcomes = runner.run_datasets(
        runs=[
            {"dataset": first, "task_id": "task", "output_version": "v1", "grid_type": "isea4h", "requested_grid_level": 6, "cover_mode": "intersect", "max_cells_per_asset": 0, "time_granularity": "day", "max_observations": None},
            {"dataset": second, "task_id": "task", "output_version": "v2", "grid_type": "isea4h", "requested_grid_level": 6, "cover_mode": "intersect", "max_cells_per_asset": 0, "time_granularity": "day", "max_observations": None},
        ],
    )

    assert [payload["dataset"]["dataset_id"] for payload in observed_payloads] == ["first", "second"]
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == ["first", "second"]


def test_ray_job_driver_does_not_reapply_runtime_env(monkeypatch) -> None:
    runtime_env = {"working_dir": "gcs://package", "env_vars": {"PYTHONPATH": "."}}
    monkeypatch.setenv("CUBE_WEB_RAY_JOB_DRIVER", "1")
    assert runner_module._ray_init_runtime_env(runtime_env) is None
    monkeypatch.delenv("CUBE_WEB_RAY_JOB_DRIVER")
    assert runner_module._ray_init_runtime_env(runtime_env) == runtime_env


def test_carbon_unique_cells_are_not_limited_per_asset() -> None:
    cells: set[tuple[str, int, str | None]] = set()
    _record_asset_cell(cells, ("u4pr", 5, None), max_cells_per_asset=1)
    _record_asset_cell(cells, ("u4pr", 5, None), max_cells_per_asset=1)
    _record_asset_cell(cells, ("u4ps", 5, None), max_cells_per_asset=1)

    assert cells == {("u4pr", 5, None), ("u4ps", 5, None)}


def test_carbon_observation_budget_is_shared_across_assets() -> None:
    remaining = 100
    remaining = _consume_observation_budget(remaining, 60)
    assert remaining == 40
    remaining = _consume_observation_budget(remaining, 40)
    assert remaining == 0
    assert _consume_observation_budget(None, 1000) is None


def test_carbon_index_attributes_preserve_normalized_observation_fields() -> None:
    footprint = {"type": "Point", "coordinates": [116.3, 39.9]}
    row = {
        "satellite": "OCO2",
        "observation_id": "obs-1",
        "xco2": 410.25,
        "quality_flag": "0",
        "center_lon": 116.3,
        "center_lat": 39.9,
        "footprint_geojson": footprint,
        "source_index": None,
        "metadata_json": '{"orbit": 42}',
        "product_type": "xco2",
    }

    assert _carbon_index_attributes(row, source_index=7) == {
        "satellite": "OCO2",
        "observation_id": "obs-1",
        "xco2": 410.25,
        "quality_flag": "0",
        "center_lon": 116.3,
        "center_lat": 39.9,
        "footprint_geojson": footprint,
        "source_index": 7,
        "metadata_json": '{"orbit": 42}',
        "product_type": "xco2",
    }


def test_ray_client_uses_node_local_credentials_without_runtime_env(monkeypatch) -> None:
    captured: dict[str, object] = {}
    monkeypatch.setattr(runner_module.runtime_config, "require_ray_address", lambda: "ray://10.3.100.182:10001")
    monkeypatch.setattr(
        runner_module,
        "_run_dataset_on_ray",
        lambda payload, runtime_env, cancellation_check: captured.update(payload=payload, runtime_env=runtime_env) or {"status": "completed"},
    )
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_partition_job._ray_runtime_env_from_env",
        lambda: {"env_vars": {"CUBE_WEB_POSTGRES_DSN": "must-not-be-forwarded"}},
    )
    dataset = SimpleNamespace(data_type="optical", model_dump=lambda **_kwargs: {"dataset_id": "dataset-1"})

    result = runner_module.NormalizedPartitionDatasetRunner().run_dataset(
        dataset=dataset,
        task_id="task-1",
        output_version="version-1",
        grid_type="quadtree",
        requested_grid_level=1,
        cover_mode="covers",
    )

    assert result["status"] == "completed"
    assert result["timings"]["source_preflight"]["scope"] == "source_preflight"
    assert captured["runtime_env"] == {"env_vars": {}}
    assert captured["payload"] == {
        "dataset": {"dataset_id": "dataset-1"}, "task_id": "task-1", "output_version": "version-1",
        "grid_type": "quadtree", "requested_grid_level": 1, "cover_mode": "covers",
        "time_granularity": "day", "max_cells_per_asset": 0, "max_observations": None,
        "worker_container_limit": 0,
        "ray_address": "ray://10.3.100.182:10001",
    }


def test_batch_runner_submits_all_logical_units_to_one_ray_queue(monkeypatch) -> None:
    captured: dict[str, object] = {}
    runner = NormalizedPartitionDatasetRunner()
    monkeypatch.setattr(runner, "_ray_execution_context", lambda: ("ray-address", {"env_vars": {}}))
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job.run_logical_chunk_jobs",
        lambda payloads, runtime_env, cancellation_check: captured.update(
            payloads=payloads, runtime_env=runtime_env, cancellation_check=cancellation_check,
        ) or [{"result": {"dataset_id": payload["dataset"]["dataset_id"]}} for payload in payloads],
    )
    first = SimpleNamespace(data_type="optical", model_dump=lambda **_kwargs: {"dataset_id": "first", "data_type": "optical"})
    second = SimpleNamespace(data_type="optical", model_dump=lambda **_kwargs: {"dataset_id": "second", "data_type": "optical"})

    outcomes = runner.run_datasets(
        runs=[
            {"dataset": first, "task_id": "task", "output_version": "v1", "grid_type": "geohash", "requested_grid_level": 5, "cover_mode": "intersect", "max_cells_per_asset": 0, "time_granularity": "day", "max_observations": None, "scene_id": "scene-first", "band_unit_id": "unit-first"},
            {"dataset": second, "task_id": "task", "output_version": "v2", "grid_type": "mgrs", "requested_grid_level": 3, "cover_mode": "intersect", "max_cells_per_asset": 0, "time_granularity": "day", "max_observations": None},
        ],
    )

    assert [payload["dataset"]["dataset_id"] for payload in captured["payloads"]] == ["first", "second"]
    assert captured["runtime_env"] == {"env_vars": {}}
    assert "scene_id" not in captured["payloads"][0]
    assert "band_unit_id" not in captured["payloads"][0]
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == ["first", "second"]
    assert outcomes[0]["result"]["timings"]["source_preflight"]["scope"] == "source_preflight"
    assert outcomes[1]["result"]["timings"]["source_preflight"]["scope"] == "source_preflight"
    assert outcomes[0]["result"]["timings"]["source_preflight"]["attributes"]["dataset_id"] == "first"
    assert outcomes[1]["result"]["timings"]["source_preflight"]["attributes"]["dataset_id"] == "second"


def test_batch_runner_passes_through_logical_planned_chunk_ids(monkeypatch) -> None:
    runner = NormalizedPartitionDatasetRunner()
    monkeypatch.setattr(runner, "_ray_execution_context", lambda: ("ray-address", {"env_vars": {}}))
    monkeypatch.setattr(runner, "_verify_assets_exist", lambda _payloads: None)
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job.run_logical_chunk_jobs",
        lambda payloads, _runtime_env, _cancellation_check: [{
            "result": {
                "dataset_id": payload["dataset"]["dataset_id"],
                "planned_chunk_ids": ["chunk-a", "chunk-b"],
            }
        } for payload in payloads],
    )
    dataset = SimpleNamespace(data_type="optical", model_dump=lambda **_kwargs: {"dataset_id": "logical", "data_type": "optical"})

    outcomes = runner.run_datasets(runs=[{
        "dataset": dataset, "task_id": "task", "output_version": "v1", "grid_type": "geohash",
        "requested_grid_level": 5, "cover_mode": "intersect", "max_cells_per_asset": 0,
        "time_granularity": "day", "max_observations": None,
    }])

    assert outcomes[0]["result"]["planned_chunk_ids"] == ["chunk-a", "chunk-b"]
    assert outcomes[0]["result"]["timings"]["source_preflight"]["scope"] == "source_preflight"


def test_single_runner_passes_through_logical_planned_chunk_ids(monkeypatch) -> None:
    runner = NormalizedPartitionDatasetRunner()
    monkeypatch.setattr(runner, "_ray_execution_context", lambda: ("ray-address", {"env_vars": {}}))
    monkeypatch.setattr(runner, "_verify_assets_exist", lambda _payloads: None)
    monkeypatch.setattr(
        runner,
        "_run_payload",
        lambda payload, runtime_env, cancellation_check: {
            "dataset_id": payload["dataset"]["dataset_id"],
            "planned_chunk_ids": ["chunk-1"],
            "timings": {},
        },
    )
    dataset = SimpleNamespace(data_type="optical", model_dump=lambda **_kwargs: {"dataset_id": "logical", "data_type": "optical"})

    result = runner.run_dataset(
        dataset=dataset, task_id="task", output_version="v1", grid_type="geohash",
        requested_grid_level=5, cover_mode="intersect",
    )

    assert result["planned_chunk_ids"] == ["chunk-1"]
    assert result["timings"]["source_preflight"]["scope"] == "source_preflight"


class _FakeRef:
    def __init__(
        self,
        index: int,
        payload: dict[str, object],
        options: dict[str, object] | None,
        function: object = None,
    ) -> None:
        self.index = index
        self.payload = payload
        self.options = options or {}
        self.function = function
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
        reference = _FakeRef(
            len(self._ray.submitted), payload, self.options_value, self._function,
        )
        self._ray.submitted.append(reference)
        return reference


class _FakeRay:
    def __init__(
        self,
        handler=None,
        *,
        completion: str = "lifo",
        cpu: float | None = None,
    ) -> None:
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
            if self.handler is None:
                dataset_id = reference.payload["dataset"]["dataset_id"]
                reference.result = {"dataset_id": dataset_id}
            else:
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


def _carbon_batch_payload(dataset_id: str, *, worker_container_limit: int = 0) -> dict[str, object]:
    return {
        "dataset": {
            "dataset_id": dataset_id,
            "data_type": "carbon",
            "product_type": "xco2",
            "assets": [],
            "bands": [],
        },
        "task_id": "task-carbon",
        "output_version": "v1",
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": None,
        "worker_container_limit": worker_container_limit,
        "ray_address": "10.0.0.1:6379",
    }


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


def test_carbon_batch_bounds_in_flight_and_preserves_input_order(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    monkeypatch.setenv("RAY_ACTOR_NODE_RESOURCE", "node:10.3.100.180")
    monkeypatch.setenv("CUBE_WEB_RAY_WORKER_RESOURCE", "carbon_worker")
    ray = _FakeRay(completion="lifo")
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [
        _carbon_batch_payload(f"carbon-{index}", worker_container_limit=3)
        for index in range(5)
    ]

    outcomes = _run_carbon_dataset_jobs(payloads, {"env_vars": {}}, None)

    assert ray.max_active == 2
    assert len(ray.submitted) == 5
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == [
        "carbon-0", "carbon-1", "carbon-2", "carbon-3", "carbon-4",
    ]
    assert [reference.payload["dataset"]["dataset_id"] for reference in ray.submitted] == [
        "carbon-0", "carbon-1", "carbon-2", "carbon-3", "carbon-4",
    ]
    for reference in ray.submitted:
        assert reference.options["resources"] == {
            "node:10.3.100.180": 0.001,
            "carbon_worker": 1,
        }
    for outcome in outcomes:
        assert outcome["result"]["timings"]["driver"]["scope"] == "carbon_driver"
        assert outcome["result"]["timings"]["driver"]["attributes"]["in_flight_peak"] == 2


def test_carbon_batch_respects_cluster_cpu_capacity(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    ray = _FakeRay(cpu=2)
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [_carbon_batch_payload(f"carbon-{index}") for index in range(5)]

    outcomes = _run_carbon_dataset_jobs(payloads, None, None)

    assert len(outcomes) == 5
    assert ray.max_active == 2


def test_carbon_batch_retries_transient_failure_and_isolates_errors(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_RETRIES", "1")
    attempts: dict[str, int] = {}

    def handler(reference: _FakeRef):
        dataset_id = str(reference.payload["dataset"]["dataset_id"])
        attempts[dataset_id] = attempts.get(dataset_id, 0) + 1
        if dataset_id == "transient" and attempts[dataset_id] == 1:
            raise ConnectionError("temporary network failure")
        if dataset_id == "fatal":
            raise ValueError("bad carbon input")
        return {"dataset_id": dataset_id}

    ray = _FakeRay(handler, completion="lifo")
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [
        _carbon_batch_payload("transient"),
        _carbon_batch_payload("fatal"),
        _carbon_batch_payload("healthy-a"),
        _carbon_batch_payload("healthy-b"),
    ]

    outcomes = _run_carbon_dataset_jobs(payloads, None, None)

    assert outcomes[0]["result"]["dataset_id"] == "transient"
    assert "error" in outcomes[1] and "bad carbon input" in outcomes[1]["error"]
    assert outcomes[2]["result"]["dataset_id"] == "healthy-a"
    assert outcomes[3]["result"]["dataset_id"] == "healthy-b"
    assert attempts == {
        "transient": 2,
        "fatal": 1,
        "healthy-a": 1,
        "healthy-b": 1,
    }


def test_carbon_batch_cancellation_cancels_pending_and_raises(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    ray = _FakeRay(completion="lifo")
    monkeypatch.setitem(sys.modules, "ray", ray)
    payloads = [_carbon_batch_payload(f"carbon-{index}") for index in range(3)]

    with pytest.raises(PartitionCancelledError):
        _run_carbon_dataset_jobs(payloads, None, lambda: len(ray.wait_calls) >= 1)

    assert len(ray.submitted) == 3
    assert len(ray.cancelled) == 3

    pre_cancelled_ray = _FakeRay()
    monkeypatch.setitem(sys.modules, "ray", pre_cancelled_ray)
    with pytest.raises(PartitionCancelledError):
        _run_carbon_dataset_jobs(payloads, None, lambda: True)
    assert pre_cancelled_ray.submitted == []
    assert pre_cancelled_ray.cancelled == []


def test_run_datasets_submits_carbon_units_in_one_bounded_queue(monkeypatch) -> None:
    _clear_dispatch_env(monkeypatch)
    monkeypatch.setenv("CUBE_CARBON_MAX_IN_FLIGHT", "2")
    ray = _FakeRay(completion="lifo")
    monkeypatch.setitem(sys.modules, "ray", ray)
    runner = NormalizedPartitionDatasetRunner()
    monkeypatch.setattr(runner, "_ray_execution_context", lambda: ("ray-address", {"env_vars": {}}))
    monkeypatch.setattr(runner, "_verify_assets_exist", lambda _payloads: None)
    monkeypatch.setattr(
        runner,
        "_run_payload",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("carbon must not use the serial fallback")),
    )
    runs = [
        {
            "dataset": SimpleNamespace(
                data_type="carbon",
                model_dump=lambda dataset_id=dataset_id, **_kwargs: {
                    "dataset_id": dataset_id, "data_type": "carbon", "assets": [], "bands": [],
                },
            ),
            "task_id": "task-carbon",
            "output_version": "v1",
            "grid_type": "isea4h",
            "requested_grid_level": 6,
            "cover_mode": "intersect",
            "max_cells_per_asset": 0,
            "time_granularity": "day",
            "max_observations": None,
        }
        for dataset_id in ("carbon-0", "carbon-1", "carbon-2")
    ]

    outcomes = runner.run_datasets(runs=runs)

    assert ray.max_active == 2
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == [
        "carbon-0", "carbon-1", "carbon-2",
    ]
    assert [
        outcome["result"]["timings"]["source_preflight"]["attributes"]["dataset_id"]
        for outcome in outcomes
    ] == ["carbon-0", "carbon-1", "carbon-2"]


def _install_carbon_worker_stubs(
    monkeypatch: pytest.MonkeyPatch,
    observations: list[object],
    *,
    checksum: str = "a" * 64,
) -> None:
    import grid_core.sdk as sdk_module

    fake_minio = SimpleNamespace(Minio=lambda *args, **kwargs: object())
    monkeypatch.setitem(sys.modules, "minio", fake_minio)
    monkeypatch.setattr(
        runner_module.runtime_config,
        "minio_settings",
        lambda **_: SimpleNamespace(
            endpoint="minio:9000", access_key="key", secret_key="secret", bucket="cube", secure=False,
        ),
    )
    monkeypatch.setattr(runner_module, "_sha256_file_cached", lambda _path: (checksum, 128, False))
    import cube_split.jobs.ray_partition_core as ray_core

    monkeypatch.setattr(
        ray_core,
        "cache_source_cog",
        lambda _uri, _cache_dir, _client, _bucket, metrics=None: Path("/tmp/fake-carbon.nc4"),
    )
    import cube_split.partition.carbon as carbon_module

    monkeypatch.setattr(
        carbon_module,
        "load_observations_from_file",
        lambda _path, max_observations=None, product_type="xco2", source_uri=None: (
            list(observations) if max_observations is None else list(observations)[:max_observations]
        ),
    )


def _carbon_worker_payload(
    *,
    dataset_id: str = "carbon-dataset",
    grid_type: str = "isea4h",
    grid_level: int = 6,
    bands: tuple[str, ...] = ("xco2",),
    product_type: str = "xco2",
    checksum: str = "a" * 64,
    max_observations: int | None = None,
) -> dict[str, object]:
    return {
        "dataset": {
            "dataset_id": dataset_id,
            "data_type": "carbon",
            "product_type": product_type,
            "assets": [{
                "source_asset_id": "asset-1",
                "source_uri": "s3://bucket/oco2.nc4",
                "source_format": "netcdf",
                "checksum": checksum,
            }],
            "bands": [
                {"source_asset_id": "asset-1", "band_code": band_code}
                for band_code in bands
            ],
        },
        "task_id": "task-carbon",
        "output_version": "v1",
        "grid_type": grid_type,
        "requested_grid_level": grid_level,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": max_observations,
        "worker_container_limit": 0,
        "ray_address": "10.0.0.1:6379",
    }


@pytest.mark.parametrize(("grid_type", "grid_level"), [("isea4h", 6), ("geohash", 5), ("mgrs", 3)])
def test_carbon_worker_parity_one_locate_per_observation_and_geometry_reuse(
    monkeypatch, grid_type: str, grid_level: int,
) -> None:
    import grid_core.sdk as sdk_module
    from cube_split.partition.carbon import CarbonPartitionConfig, CarbonSatelliteObservation, partition_observation

    observations = [
        CarbonSatelliteObservation(
            satellite="OCO2", observation_id="snd-a", acq_time="2026-04-24T03:04:05Z",
            lon=116.391, lat=39.907, xco2=421.25,
            metadata={"measurement_values": {"xco2": 421.25, "sif": 0.25}, "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"}},
        ),
        CarbonSatelliteObservation(
            satellite="OCO2", observation_id="snd-b", acq_time="2026-04-24T03:04:05Z",
            lon=116.391, lat=39.907, xco2=421.75,
            metadata={"measurement_values": {"xco2": 421.75, "sif": 0.30}, "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"}},
        ),
        CarbonSatelliteObservation(
            satellite="OCO2", observation_id="snd-c", acq_time="2026-04-24T03:04:05Z",
            lon=117.5, lat=40.8, xco2=419.5,
        ),
        CarbonSatelliteObservation(
            satellite="OCO2", observation_id="snd-d", acq_time="2026-04-24T03:04:05Z",
            lon=118.9, lat=41.2, xco2=418.5, source_index=9,
        ),
    ]
    real_sdk_class = sdk_module.CubeEncoderSDK
    created: list[object] = []

    class CountingSDK:
        def __init__(self) -> None:
            self.inner = real_sdk_class()
            self.locate_calls = 0
            self.locate_space_codes_calls = 0
            self.locate_space_code_calls = 0
            self.generate_st_code_calls = 0
            self.generate_st_codes_calls = 0
            self.geometry_calls = 0
            created.append(self)

        def locate(self, **kwargs):
            self.locate_calls += 1
            return self.inner.locate(**kwargs)

        def locate_space_codes(self, grid_type, requested_grid_level, points):
            self.locate_space_codes_calls += 1
            return self.inner.locate_space_codes(grid_type, requested_grid_level, points)

        def locate_space_code(self, **kwargs):
            self.locate_space_code_calls += 1
            return self.inner.locate_space_code(**kwargs)

        def code_to_geometry(self, **kwargs):
            self.geometry_calls += 1
            return self.inner.code_to_geometry(**kwargs)

        def generate_st_code(self, **kwargs):
            self.generate_st_code_calls += 1
            return self.inner.generate_st_code(**kwargs)

        def generate_st_codes(self, grid_type, grid_level, space_codes, timestamps, time_granularity="minute"):
            self.generate_st_codes_calls += 1
            return self.inner.generate_st_codes(
                grid_type, grid_level, space_codes, timestamps, time_granularity
            )

    _install_carbon_worker_stubs(monkeypatch, observations)
    monkeypatch.setattr(sdk_module, "CubeEncoderSDK", CountingSDK)

    payload = _carbon_worker_payload(grid_type=grid_type, grid_level=grid_level)
    result = _execute_carbon_dataset_payload(payload)

    assert len(created) == 1
    sdk = created[0]
    assert sdk.locate_space_codes_calls == 1
    assert sdk.locate_calls == 0
    assert sdk.locate_space_code_calls == 0
    assert sdk.generate_st_codes_calls == 1
    assert sdk.generate_st_code_calls == 0
    unique_cells = len({
        (item.space_code, item.grid_level, item.topology_code)
        for item in (
            real_sdk_class().locate(grid_type, grid_level, [observation.lon, observation.lat])
            for observation in observations
        )
    })
    assert sdk.geometry_calls == unique_cells
    assert len(result["tiles"]) == len(observations)
    assert len(result["indexes"]) == len(observations)
    assert len(result["grid_cells"]) == unique_cells == 3
    assert len({tile["output_id"] for tile in result["tiles"]}) == len(observations)
    assert result["partition_method"] == "logical"

    config = CarbonPartitionConfig(
        grid_type=grid_type, grid_level=grid_level, time_granularity="day", product_type="xco2",
    )
    reference_sdk = real_sdk_class()
    reference_rows = []
    for observation in observations:
        address = reference_sdk.locate(grid_type, grid_level, [observation.lon, observation.lat])
        geometry = reference_sdk.code_to_geometry(address=address)
        row = partition_observation(observation, config, sdk=reference_sdk, measurement_name="xco2")
        reference_rows.append((address, geometry, row))

    for index, (observation, (address, geometry, legacy_row)) in enumerate(
        zip(observations, reference_rows, strict=True)
    ):
        result_index = result["indexes"][index]
        source_index = index if observation.source_index is None else observation.source_index
        assert result_index["attributes"]["metadata_json"] == legacy_row["metadata_json"]
        assert result_index["st_code"] == legacy_row["st_code"]
        assert result_index["time_bucket"] == f"{legacy_row['time_bucket']}-{source_index:09d}"
        assert result_index["space_code"] == address.space_code
        assert result["tiles"][index]["bbox"] == runner_module._geometry_bbox(geometry)
        assert result_index["attributes"]["satellite"] == observation.satellite
        assert result_index["attributes"]["source_index"] == source_index
        metadata = json.loads(result_index["attributes"]["metadata_json"])
        if "measurement_values" in observation.metadata:
            assert metadata["measurement_values"] == observation.metadata["measurement_values"]
            assert metadata["measurement_units"] == observation.metadata["measurement_units"]


def test_carbon_worker_separates_measurements_and_preserves_full_maps(monkeypatch) -> None:
    from cube_split.partition.carbon import CarbonSatelliteObservation

    observation = CarbonSatelliteObservation(
        satellite="TanSat",
        observation_id="snd-measure",
        acq_time="2026-04-24T03:04:05Z",
        lon=116.391,
        lat=39.907,
        xco2=421.25,
        metadata={
            "measurement_values": {"xco2": 421.25, "sif": 0.42},
            "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"},
            "orbit": 42,
        },
    )
    _install_carbon_worker_stubs(monkeypatch, [observation])
    payload = _carbon_worker_payload(bands=("xco2", "sif"))

    result = _execute_carbon_dataset_payload(payload)

    assert len(result["tiles"]) == 2
    assert len(result["indexes"]) == 2
    assert len({tile["output_id"] for tile in result["tiles"]}) == 2
    assert len(result["grid_cells"]) == 1
    by_band = {item["band_code"]: item for item in result["indexes"]}
    assert set(by_band) == {"xco2", "sif"}
    for band_code, expected_value in {"xco2": 421.25, "sif": 0.42}.items():
        attributes = by_band[band_code]["attributes"]
        metadata = json.loads(attributes["metadata_json"])
        assert attributes["xco2"] == expected_value
        assert metadata["measurement_values"] == {"xco2": 421.25, "sif": 0.42}
        assert metadata["measurement_units"] == {"xco2": "ppm", "sif": "W/m2/sr/um"}
        assert metadata["orbit"] == 42
        assert metadata["measurement_name"] == band_code


def _sif_observation():
    from cube_split.partition.carbon import CarbonSatelliteObservation

    return CarbonSatelliteObservation(
        satellite="TanSat",
        observation_id="20170209-00000000",
        acq_time="2017-02-09T00:00:00Z",
        lon=116.391,
        lat=39.907,
        xco2=1.25,
        metadata={
            "source_format": "netcdf",
            "schema_kind": "tansat_sif_l2",
            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
            "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        },
    )


def test_carbon_worker_generic_sif_keeps_one_legacy_row_with_full_map(monkeypatch) -> None:
    observation = _sif_observation()
    _install_carbon_worker_stubs(monkeypatch, [observation])
    payload = _carbon_worker_payload(
        product_type="sif",
        bands=("sif",),
    )

    result = _execute_carbon_dataset_payload(payload)

    assert len(result["tiles"]) == 1
    assert len(result["indexes"]) == 1
    assert len(result["grid_cells"]) == 1
    tile = result["tiles"][0]
    index = result["indexes"][0]
    attributes = index["attributes"]
    assert tile["band_code"] == "sif"
    assert index["band_code"] == "sif"
    assert attributes["observation_id"] == "20170209-00000000"
    assert attributes["xco2"] == 1.25
    metadata = json.loads(attributes["metadata_json"])
    assert metadata == observation.metadata
    assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
    assert metadata["measurement_units"] == {
        "SIF_758nm": "mw/m^2/sr/nm",
        "SIF_771nm": "mw/m^2/sr/nm",
    }
    assert "measurement_name" not in metadata


def test_carbon_worker_explicit_sif_bands_are_exact_facts(monkeypatch) -> None:
    observation = _sif_observation()
    _install_carbon_worker_stubs(monkeypatch, [observation])
    payload = _carbon_worker_payload(
        product_type="sif",
        bands=("SIF_758nm", "SIF_771nm"),
    )

    result = _execute_carbon_dataset_payload(payload)

    assert len(result["tiles"]) == 2
    assert len(result["indexes"]) == 2
    assert len({tile["output_id"] for tile in result["tiles"]}) == 2
    by_band = {item["band_code"]: item for item in result["indexes"]}
    assert set(by_band) == {"SIF_758nm", "SIF_771nm"}
    for band_code, expected_value in {"SIF_758nm": 1.25, "SIF_771nm": 0.25}.items():
        attributes = by_band[band_code]["attributes"]
        metadata = json.loads(attributes["metadata_json"])
        assert attributes["observation_id"] == f"20170209-00000000:{band_code}"
        assert attributes["xco2"] == expected_value
        assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
        assert metadata["measurement_units"] == {
            "SIF_758nm": "mw/m^2/sr/nm",
            "SIF_771nm": "mw/m^2/sr/nm",
        }
        assert metadata["measurement_name"] == band_code
        assert metadata["measurement_value"] == expected_value
        assert metadata["measurement_unit"] == "mw/m^2/sr/nm"


@pytest.mark.parametrize("bad_band", ["SIF_758", "SIF_999nm", "sif_758nm"])
def test_carbon_worker_rejects_non_exact_explicit_sif_band(monkeypatch, bad_band: str) -> None:
    observation = _sif_observation()
    _install_carbon_worker_stubs(monkeypatch, [observation])
    payload = _carbon_worker_payload(
        product_type="sif",
        bands=(bad_band,),
    )

    with pytest.raises(ValueError, match="requested measurement"):
        _execute_carbon_dataset_payload(payload)


def test_carbon_worker_scaled_counts_reuse_cells_without_dropping_rows(monkeypatch) -> None:
    from cube_split.partition.carbon import CarbonSatelliteObservation

    observations: list[CarbonSatelliteObservation] = []
    per_scale = (50, 200)
    timings: list[float] = []
    counts: list[tuple[int, int, int, int]] = []
    for scale_index, count in enumerate(per_scale):
        sdk_instances: list[object] = []

        class FakeSDK:
            def __init__(self) -> None:
                self.locate_calls = 0
                self.locate_space_codes_calls = 0
                self.geometry_calls = 0
                sdk_instances.append(self)

            def locate(self, grid_type: str, requested_grid_level: int, point: list[float]):
                self.locate_calls += 1
                return SimpleNamespace(
                    space_code=f"cell-{point[0]:.1f}",
                    grid_level=requested_grid_level,
                    topology_code=None,
                )

            def locate_space_codes(self, grid_type, requested_grid_level, points):
                self.locate_space_codes_calls += 1
                return [
                    SimpleNamespace(
                        space_code=f"cell-{point[0]:.1f}",
                        grid_level=requested_grid_level,
                        topology_code=None,
                    )
                    for point in points
                ]

            def generate_st_codes(self, grid_type, grid_level, space_codes, timestamps, time_granularity="minute"):
                return [f"st-{space_code}" for space_code in space_codes]

            def generate_st_code(self, *, address, timestamp, time_granularity):
                return SimpleNamespace(st_code=f"st-{address.space_code}")

            def code_to_geometry(self, address):
                self.geometry_calls += 1
                longitude = float(address.space_code.split("-", 1)[1])
                return {
                    "type": "Polygon",
                    "coordinates": [[
                        [longitude, 39.0], [longitude + 0.1, 39.0],
                        [longitude + 0.1, 39.1], [longitude, 39.1], [longitude, 39.0],
                    ]],
                }

        import grid_core.sdk as sdk_module

        monkeypatch.setattr(sdk_module, "CubeEncoderSDK", FakeSDK)

        observations = [
            CarbonSatelliteObservation(
                satellite="OCO2",
                observation_id=f"snd-{scale_index}-{index}",
                acq_time="2026-04-24T03:04:05Z",
                lon=116.0 + (index % 10) * 0.1,
                lat=39.0,
                xco2=420.0 + index,
                source_index=index,
                metadata={
                    "measurement_values": {"xco2": 420.0 + index, "sif": 0.25},
                    "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"},
                },
            )
            for index in range(count)
        ]
        _install_carbon_worker_stubs(monkeypatch, observations)
        payload = _carbon_worker_payload(bands=("xco2", "sif"))
        started = time.perf_counter()
        result = _execute_carbon_dataset_payload(payload)
        timings.append(time.perf_counter() - started)

        sdk = sdk_instances[0]
        output_ids = [tile["output_id"] for tile in result["tiles"]]
        assert sdk.locate_space_codes_calls == 1
        assert sdk.locate_calls == 0
        assert sdk.geometry_calls == 10
        assert len(output_ids) == count * 2
        assert len(set(output_ids)) == count * 2
        assert len(result["indexes"]) == count * 2
        assert len(result["grid_cells"]) == 10
        counts.append((sdk.locate_space_codes_calls, sdk.geometry_calls, len(output_ids), len(result["grid_cells"])))

    assert counts == [(1, 10, 100, 10), (1, 10, 400, 10)]
    assert timings[1] < 10.0


def test_carbon_multi_asset_shards_share_canonical_grid_cells(monkeypatch) -> None:
    from cube_split.partition.carbon import CarbonSatelliteObservation
    from cube_web.services.partition_contracts import make_grid_cell_output_id

    _clear_dispatch_env(monkeypatch)
    first_uri = "s3://bucket/one.nc4"
    second_uri = "s3://bucket/two.nc4"

    def observation(prefix: str, index: int, lon: float, lat: float) -> CarbonSatelliteObservation:
        return CarbonSatelliteObservation(
            satellite="OCO2",
            observation_id=f"{prefix}-{index}",
            acq_time="2026-04-24T03:04:05Z",
            lon=lon,
            lat=lat,
            xco2=420.0 + index,
            metadata={
                "measurement_values": {"xco2": 420.0 + index, "sif": 0.25},
                "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"},
            },
        )

    observations_by_uri = {
        first_uri: [
            observation("first", 0, 116.391, 39.907),
            observation("first", 1, 116.391, 39.907),
            observation("first", 2, 117.5, 40.8),
        ],
        second_uri: [
            observation("second", 0, 116.391, 39.907),
            observation("second", 1, 118.9, 41.2),
        ],
    }
    _install_carbon_worker_stubs(monkeypatch, observations_by_uri[first_uri])
    import cube_split.partition.carbon as carbon_module

    def fake_load(_path, max_observations=None, product_type="xco2", source_uri=None):
        rows = list(observations_by_uri[str(source_uri)])
        return rows if max_observations is None else rows[:max_observations]

    def fake_slice(_path, start_index, stop_index, *, product_type, source_uri=None):
        return list(observations_by_uri[str(source_uri)])[start_index:stop_index]

    monkeypatch.setattr(carbon_module, "load_observations_from_file", fake_load)
    monkeypatch.setattr(carbon_module, "load_carbon_observation_slice", fake_slice, raising=False)
    monkeypatch.setattr(runner_module, "_carbon_plan_asset_payload", lambda _payload: {"count": 5})
    ray = _FakeRay(lambda reference: reference.function(reference.payload), completion="lifo")
    monkeypatch.setitem(sys.modules, "ray", ray)

    payload = _carbon_worker_payload(bands=("xco2",))
    payload["dataset"]["assets"] = [
        {
            "source_asset_id": "asset-1",
            "source_uri": first_uri,
            "source_format": "netcdf",
            "checksum": "a" * 64,
        },
        {
            "source_asset_id": "asset-2",
            "source_uri": second_uri,
            "source_format": "netcdf",
            "checksum": "a" * 64,
        },
    ]
    payload["dataset"]["bands"] = [
        {"source_asset_id": "asset-1", "band_code": "xco2"},
        {"source_asset_id": "asset-1", "band_code": "sif"},
        {"source_asset_id": "asset-2", "band_code": "xco2"},
        {"source_asset_id": "asset-2", "band_code": "sif"},
    ]

    outcomes = _run_carbon_dataset_jobs([payload], None, None)
    assert "result" in outcomes[0], outcomes[0]
    result = outcomes[0]["result"]
    cells = result["grid_cells"]
    assert len(cells) == 3
    assert len({cell["output_id"] for cell in cells}) == 3
    for cell in cells:
        assert cell["output_id"] == make_grid_cell_output_id(
            dataset_id="carbon-dataset",
            output_version="v1",
            grid_type="isea4h",
            grid_level=cell["grid_level"],
            space_code=cell["space_code"],
            topology_code=cell["topology_code"],
        )
    assert len(result["tiles"]) == 10
    assert len(result["indexes"]) == 10
    assert sum(cell["tile_count"] for cell in cells) == 10
    assert sum(cell["index_count"] for cell in cells) == 10
    assert max(cell["tile_count"] for cell in cells) == 6
