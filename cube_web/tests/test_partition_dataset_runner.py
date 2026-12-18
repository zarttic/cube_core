"""Regression tests for the web-side normalized partition runner orchestration."""

from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

import cube_web.services.partition_dataset_runner as runner_module
from cube_web.services.partition_dataset_runner import (
    NormalizedPartitionDatasetRunner,
    _carbon_index_attributes,
    _consume_observation_budget,
    _record_asset_cell,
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
