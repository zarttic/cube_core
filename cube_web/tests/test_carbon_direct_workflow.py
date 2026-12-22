"""Workflow-side carbon direct marker injection and atomic publication gate."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import cube_web.services.partition_workflow as workflow_module
from cube_web.services.partition_contracts import (
    StrictPartitionRequest,
    make_output_version,
    resolve_dataset_partition,
)
from cube_web.services.partition_domain_store import (
    InMemoryPartitionDomainStore,
    OpenGaussPartitionDomainStore,
)
from cube_web.services.partition_workflow import (
    PartitionWorkflowService,
    _carbon_count_format_supported,
    _carbon_direct_requested,
)


def _asset(
    asset_id: str,
    *,
    source_uri: str = "s3://cube/source/a.nc4",
    source_format: str = "netcdf",
    scene_id: str | None = None,
) -> dict[str, Any]:
    return {
        "source_asset_id": asset_id,
        "source_uri": source_uri,
        "source_kind": "raw",
        "source_format": source_format,
        "checksum": "a" * 64,
        "time_start": "2026-07-01T00:00:00Z",
        "time_end": "2026-07-01T00:05:00Z",
        "attributes": {"scene_id": scene_id} if scene_id else {},
    }


def _band(
    asset_id: str,
    *,
    band_code: str = "B04",
    band_unit_id: str | None = None,
) -> dict[str, Any]:
    return {
        "source_asset_id": asset_id,
        "band_code": band_code,
        "band_name": band_code,
        "band_type": "spectral",
        "display_order": 0,
        "attributes": {"band_unit_id": band_unit_id} if band_unit_id else {},
    }


def _request(dataset: dict[str, Any], *, batch_id: str = "batch-carbon") -> StrictPartitionRequest:
    return StrictPartitionRequest.model_validate(
        {
            "batch_id": batch_id,
            "grid_type": "isea4h",
            "requested_grid_level": 6,
            "partition_method": "entity",
            "cover_mode": "intersect",
            "max_cells_per_asset": 0,
            "datasets": [dataset],
        }
    )


def _single_carbon_dataset(
    *,
    product_type: str = "xco2",
    source_uri: str = "s3://cube/source/a.nc4",
    source_format: str = "netcdf",
    partition: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "dataset_id": "dataset-carbon",
        "dataset_code": "CARBON",
        "dataset_title": "Carbon",
        "data_type": "carbon",
        "product_type": product_type,
        "assets": [_asset("asset-a", source_uri=source_uri, source_format=source_format)],
        "bands": [_band("asset-a")],
        **({"partition": partition} if partition else {}),
    }


def _two_scene_sif_dataset(*, scenes: bool = True) -> dict[str, Any]:
    return {
        "dataset_id": "dataset-sif",
        "dataset_code": "SIF",
        "dataset_title": "SIF two scenes",
        "data_type": "carbon",
        "product_type": "sif",
        "assets": [
            _asset("asset-1", source_uri="s3://cube/source/one.nc4", scene_id="scene-1" if scenes else None),
            _asset("asset-2", source_uri="s3://cube/source/two.nc4", scene_id="scene-2" if scenes else None),
        ],
        "bands": [
            _band("asset-1", band_code="SIF_758nm", band_unit_id="unit-1" if scenes else None),
            _band("asset-2", band_code="SIF_758nm", band_unit_id="unit-2" if scenes else None),
        ],
    }


class _FakeOpenGaussStore(OpenGaussPartitionDomainStore):
    def __init__(self) -> None:
        super().__init__()
        self.outputs: dict[tuple[str, str], dict[str, Any]] = {}
        self.recorded: list[PartitionDatasetResult] = []
        self.verified: list[PartitionDatasetResult] = []
        self.promoted: list[PartitionDatasetResult] = []
        self.completed: list[PartitionDatasetResult] = []
        self.failed: list[tuple[str, str, str]] = []

    def start_output(self, request, dataset, task_id):
        version = make_output_version(dataset.dataset_id, task_id)
        self.outputs[(dataset.dataset_id, version)] = {
            "dataset_id": dataset.dataset_id,
            "output_version": version,
            "task_id": task_id.split(":", 1)[0],
            "status": "staging",
        }
        return version

    def record_output_chunks(self, result):
        self.recorded.append(result)

    def verify_output_chunks(self, result):
        self.verified.append(result)

    def promote_logical_staging(self, result, timing=None):
        self.promoted.append(result)

    def complete_output(self, result):
        output = self.outputs[(result.dataset_id, result.output_version)]
        output["status"] = "completed"
        output["counts"] = {"tiles": 1, "indexes": 1, "grid_cells": len(result.grid_cells)}
        self.completed.append(result)
        return deepcopy(output)

    def fail_output(self, dataset_id, output_version, *, error_code, error_message):
        output = self.outputs.get((dataset_id, output_version))
        if output is not None:
            output["status"] = "failed"
        self.failed.append((dataset_id, output_version, error_code))


def _carbon_descriptor(chunk_id: str, version: str) -> dict[str, Any]:
    return {
        "chunk_id": chunk_id,
        "object_uri": f"s3://cube/partition/dataset-a/versions/{version}/logical-chunks/{chunk_id}.jsonl.gz",
        "checksum": "a" * 64,
        "byte_size": 10,
        "grid_cell_count": 0,
        "tile_count": 1,
        "index_count": 1,
        "inserted_counts": {"grid_cells": 0, "tiles": 1, "indexes": 1},
        "manifest_checksum": "c" * 64,
        "carbon_direct": True,
    }


def _cell(output_id: str = "cell-0") -> dict[str, Any]:
    return {
        "output_id": output_id,
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "space-0",
        "topology_code": None,
        "bbox": [100.0, 20.0, 101.0, 21.0],
        "geometry": {"type": "Polygon", "coordinates": []},
        "tile_count": 1,
        "index_count": 1,
    }


def _direct_result(run: dict[str, Any], chunk_id: str) -> dict[str, Any]:
    return {
        "dataset_id": run["dataset"].dataset_id,
        "task_id": run["task_id"],
        "output_version": run["output_version"],
        "grid_type": run["grid_type"],
        "requested_grid_level": run["requested_grid_level"],
        "partition_method": "entity",
        "execution_engine": "ray",
        "object_prefix": f"partition/{run['dataset'].dataset_id}/versions/{run['output_version']}/",
        "tiles": [],
        "indexes": [],
        "grid_cells": [_cell()],
        "chunks": [_carbon_descriptor(chunk_id, run["output_version"])],
        "planned_chunk_ids": [chunk_id],
    }


class _BatchRunner:
    def __init__(self, outcomes: str = "all-success") -> None:
        self.outcomes = outcomes
        self.received: list[dict[str, Any]] = []

    def run_datasets(self, *, runs, cancellation_check=None):
        self.received = [
            {key: value for key, value in run.items() if key != "dataset"}
            | {
                "dataset_id": run["dataset"].dataset_id,
                "asset_ids": [asset.source_asset_id for asset in run["dataset"].assets],
            }
            for run in runs
        ]
        results: list[dict[str, Any]] = []
        for index, run in enumerate(runs):
            if self.outcomes == "partial" and index == 1:
                results.append({"error": "worker failed"})
                continue
            results.append({"result": _direct_result(run, f"{index + 1:032x}")})
        return results


def _workflow(store, runner) -> PartitionWorkflowService:
    return PartitionWorkflowService(
        partition_service=object(),
        store=object(),
        domain_store=store,
        runner=runner,
    )


def test_carbon_direct_requested_splits_multi_scene_dataset_and_checks_count_format() -> None:
    store = _FakeOpenGaussStore()
    memory = InMemoryPartitionDomainStore()

    single = _request(_single_carbon_dataset())
    single_dataset = single.datasets[0]
    assert _carbon_direct_requested(store, single_dataset, resolve_dataset_partition(single, single_dataset)) is True
    assert _carbon_direct_requested(memory, single_dataset, resolve_dataset_partition(single, single_dataset)) is False

    two = _request(_two_scene_sif_dataset())
    two_dataset = two.datasets[0]
    two_partition = resolve_dataset_partition(two, two_dataset)
    assert _carbon_direct_requested(store, two_dataset, two_partition) is True

    no_split = _request(_two_scene_sif_dataset(scenes=False))
    no_split_dataset = no_split.datasets[0]
    assert _carbon_direct_requested(store, no_split_dataset, resolve_dataset_partition(no_split, no_split_dataset)) is False

    capped = _request(_single_carbon_dataset(partition={"max_cells_per_asset": 10}))
    capped_dataset = capped.datasets[0]
    assert _carbon_direct_requested(store, capped_dataset, resolve_dataset_partition(capped, capped_dataset)) is False

    limited = _request(_single_carbon_dataset(partition={"max_observations": 5}))
    limited_dataset = limited.datasets[0]
    assert _carbon_direct_requested(store, limited_dataset, resolve_dataset_partition(limited, limited_dataset)) is False

    unsupported = _request(
        _single_carbon_dataset(product_type="xco2", source_uri="s3://cube/source/a.sif", source_format="sif")
    )
    unsupported_dataset = unsupported.datasets[0]
    assert _carbon_count_format_supported(unsupported_dataset) is False
    assert _carbon_direct_requested(store, unsupported_dataset, resolve_dataset_partition(unsupported, unsupported_dataset)) is False


def test_batch_run_marks_carbon_direct_and_publishes_all_units(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_batch_scheduler_enabled", lambda: True)
    store = _FakeOpenGaussStore()
    runner = _BatchRunner("all-success")
    request = _request(_two_scene_sif_dataset())
    outcome = _workflow(store, runner).run(task_id="task-batch", request=request)

    assert outcome["status"] == "completed"
    assert len(runner.received) == 2
    assert all(item.get("_carbon_direct") is True for item in runner.received)
    assert sorted(asset for item in runner.received for asset in item["asset_ids"]) == ["asset-1", "asset-2"]
    assert len(store.completed) == 1
    completed = store.completed[0]
    assert len(completed.chunks) == 2
    assert completed.planned_chunk_ids == ("0" * 31 + "1", "0" * 31 + "2")
    assert completed.tiles == () and completed.indexes == ()
    assert len(completed.grid_cells) == 1
    assert completed.grid_cells[0]["tile_count"] == 2
    assert completed.grid_cells[0]["index_count"] == 2


def test_batch_run_partial_unit_failure_never_publishes_carbon_direct(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_batch_scheduler_enabled", lambda: True)
    store = _FakeOpenGaussStore()
    runner = _BatchRunner("partial")
    request = _request(_two_scene_sif_dataset())
    outcome = _workflow(store, runner).run(task_id="task-partial", request=request)

    assert outcome["status"] == "failed"
    assert store.completed == []
    assert len(store.failed) == 1
    failed = outcome["datasets"][0]
    assert failed["status"] == "failed"
    assert any(item["status"] == "failed" for item in failed.get("scenes", []))


def test_batch_run_capped_carbon_stays_inline_without_marker(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_batch_scheduler_enabled", lambda: True)
    store = _FakeOpenGaussStore()
    request = _request(_single_carbon_dataset(partition={"max_cells_per_asset": 10}))
    runner = _BatchRunner()
    runner.received = []

    def run_datasets(*, runs, cancellation_check=None):
        runner.received = [{k: v for k, v in run.items() if k != "dataset"} for run in runs]
        return [
            {
                "result": {
                    "dataset_id": run["dataset"].dataset_id,
                    "task_id": run["task_id"],
                    "output_version": run["output_version"],
                    "grid_type": run["grid_type"],
                    "requested_grid_level": run["requested_grid_level"],
                    "partition_method": "entity",
                    "object_prefix": f"partition/{run['dataset'].dataset_id}/versions/{run['output_version']}/",
                    "tiles": [],
                    "indexes": [],
                    "grid_cells": [],
                }
            }
            for run in runs
        ]

    runner.run_datasets = run_datasets  # type: ignore[method-assign]
    outcome = _workflow(store, runner).run(task_id="task-capped", request=request)
    assert outcome["status"] == "completed"
    assert all("_carbon_direct" not in item for item in runner.received)
    assert store.completed and store.completed[0].chunks == ()


def test_non_batch_run_passes_carbon_direct_keyword_only_for_formal_store() -> None:
    class _Runner:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        def run_dataset(self, *, dataset, task_id, output_version, grid_type, requested_grid_level, cover_mode, **kwargs):
            self.calls.append({"dataset_id": dataset.dataset_id, **kwargs})
            return {
                "dataset_id": dataset.dataset_id,
                "task_id": task_id,
                "output_version": output_version,
                "grid_type": grid_type,
                "requested_grid_level": requested_grid_level,
                "partition_method": "entity",
                "object_prefix": f"partition/{dataset.dataset_id}/versions/{output_version}/",
                "tiles": [],
                "indexes": [],
                "grid_cells": [],
            }

    request = _request(_single_carbon_dataset())
    store = _FakeOpenGaussStore()
    runner = _Runner()
    outcome = _workflow(store, runner).run(task_id="task-inline", request=request)
    assert outcome["status"] == "completed"
    assert runner.calls[0].get("_carbon_direct") is True

    memory = InMemoryPartitionDomainStore()
    memory_runner = _Runner()
    outcome = _workflow(memory, memory_runner).run(task_id="task-memory", request=request)
    assert outcome["status"] == "completed"
    assert "_carbon_direct" not in memory_runner.calls[0]
