from __future__ import annotations

import logging
import threading
import time
from copy import deepcopy
from typing import Any

import pytest

import cube_web.services.partition_workflow as workflow_module
from cube_web.services.http_errors import HTTPException
from cube_web.services.partition_contracts import PartitionDatasetResult, StrictPartitionRequest, make_output_version
from cube_web.services.partition_job_store import InMemoryPartitionJobStore, PartitionBatchAlreadyActiveError
from cube_web.services.partition_service import PartitionService, PartitionTask
from cube_web.services.partition_workflow import (
    PartitionWorkflowService,
    _combine_batch_unit_outcomes,
    _dataset_partitions,
    _failed_band_unit_ids,
    _filter_retry_datasets,
    _merge_scene_rows,
)


def _request() -> StrictPartitionRequest:
    return StrictPartitionRequest.model_validate(
        {
            "batch_id": "batch-01",
            "grid_type": "geohash",
            "requested_grid_level": 7,
            "partition_method": "logical",
            "datasets": [
                _dataset("dataset-ok"),
            ],
        }
    )


def _request_with_datasets(*dataset_ids: str) -> StrictPartitionRequest:
    payload = _request().model_dump(mode="json")
    payload["datasets"] = [_dataset(dataset_id) for dataset_id in dataset_ids]
    return StrictPartitionRequest.model_validate(payload)


def _dataset(dataset_id: str, data_type: str = "optical") -> dict[str, Any]:
    carbon = data_type == "carbon"
    return {
        "dataset_id": dataset_id,
        "dataset_code": dataset_id.upper(),
        "dataset_title": dataset_id,
        "data_type": data_type,
        "assets": [
            {
                "source_asset_id": f"asset-{dataset_id}",
                **(
                    {
                        "source_uri": f"s3://cube/cube/source/carbon/{dataset_id}.nc4",
                        "source_kind": "raw",
                        "source_format": "netcdf",
                    }
                    if carbon
                    else {"cog_uri": f"s3://cube/loader/{dataset_id}.tif"}
                ),
                "checksum": "a" * 64,
                "bbox": [100.0, 20.0, 101.0, 21.0],
                "crs": "EPSG:4326",
                "time_start": "2026-07-01T00:00:00Z",
                "time_end": "2026-07-01T00:05:00Z",
            }
        ],
        "bands": [
            {
                "source_asset_id": f"asset-{dataset_id}",
                "band_code": "B01",
                "band_name": "Band 1",
                "band_type": "spectral",
                "display_order": 1,
            }
        ],
    }


class FakeDomainStore:
    def __init__(self) -> None:
        self.outputs: dict[tuple[str, str], dict[str, Any]] = {}
        self.datasets: dict[str, dict[str, Any]] = {}
        self.completed: list[dict[str, Any]] = []
        self.failed: list[dict[str, Any]] = []

    def start_output(self, request, dataset, task_id):
        version = make_output_version(dataset.dataset_id, task_id)
        self.outputs[(dataset.dataset_id, version)] = {
            "dataset_id": dataset.dataset_id,
            "output_version": version,
            "status": "staging",
            "task_id": task_id,
        }
        self.datasets.setdefault(dataset.dataset_id, {"partition_status": "running", "current_output_version": None})
        return version

    def complete_output(self, result):
        output = self.outputs[(result.dataset_id, result.output_version)]
        output["status"] = "completed"
        output["counts"] = {
            "tiles": len(result.tiles),
            "indexes": len(result.indexes),
            "grid_cells": len(result.grid_cells),
        }
        self.datasets[result.dataset_id].update(
            {"partition_status": "completed", "current_output_version": result.output_version}
        )
        self.completed.append(result.model_dump(mode="json"))
        return deepcopy(output)

    def fail_output(self, dataset_id, output_version, *, error_code, error_message):
        output = self.outputs[(dataset_id, output_version)]
        output.update({"status": "failed", "error_code": error_code, "error_message": error_message})
        self.datasets[dataset_id]["partition_status"] = "failed"
        self.failed.append(deepcopy(output))

    def resolve_output_version(self, dataset_id, output_version=None):
        version = output_version or self.datasets[dataset_id]["current_output_version"]
        if not version:
            raise KeyError(dataset_id)
        return version

    def get_dataset(self, dataset_id):
        return deepcopy(self.datasets[dataset_id])

    def list_indexes(self, dataset_id, **_kwargs):
        return [row for row in self.completed if row["dataset_id"] == dataset_id]


class FakeJobStore:
    def __init__(self) -> None:
        self.cancelled_tasks: set[str] = set()
        self.attempts: list[tuple[str, str]] = []

    def request_cancel(self, task_id: str):
        self.cancelled_tasks.add(task_id)

    def is_cancel_requested(self, task_id: str) -> bool:
        return task_id in self.cancelled_tasks


class FakeRunner:
    def __init__(self) -> None:
        self.failed: set[str] = set()
        self.calls: list[dict[str, Any]] = []

    def fail_dataset(self, dataset_id: str, error: Exception) -> None:
        self.failed.add(dataset_id)
        setattr(self, f"error_{dataset_id}", error)

    def run_dataset(self, *, dataset, task_id, output_version, grid_type, requested_grid_level, cover_mode):
        self.calls.append(
            {
                "dataset_id": dataset.dataset_id,
                "grid_type": grid_type,
                "requested_grid_level": requested_grid_level,
                "cover_mode": cover_mode,
            }
        )
        if dataset.dataset_id in self.failed:
            raise getattr(self, f"error_{dataset.dataset_id}")
        return {
            "dataset_id": dataset.dataset_id,
            "task_id": task_id,
            "output_version": output_version,
            "grid_type": grid_type,
            "requested_grid_level": requested_grid_level,
            "partition_method": "entity" if grid_type == "isea4h" else "logical",
            "ray_parallelism": 16,
            "object_prefix": "",
            "tiles": [{"output_id": f"tile-{dataset.dataset_id}"}],
            "indexes": [{"output_id": f"index-{dataset.dataset_id}"}],
            "grid_cells": [{"output_id": f"cell-{dataset.dataset_id}"}],
        }


class BatchRunner(FakeRunner):
    def __init__(self, domain_store: FakeDomainStore) -> None:
        super().__init__()
        self.domain_store = domain_store
        self.batch_calls: list[list[dict[str, Any]]] = []
        self.staging_snapshots: list[list[str]] = []

    def run_datasets(self, *, runs, cancellation_check):
        self.batch_calls.append(runs)
        self.staging_snapshots.append([output["status"] for output in self.domain_store.outputs.values()])
        outcomes = []
        for run in runs:
            outcomes.append({"result": self.run_dataset(
                dataset=run["dataset"],
                task_id=run["task_id"],
                output_version=run["output_version"],
                grid_type=run["grid_type"],
                requested_grid_level=run["requested_grid_level"],
                cover_mode=run["cover_mode"],
            )})
        return outcomes


def _workflow(domain_store, runner, job_store=None) -> PartitionWorkflowService:
    return PartitionWorkflowService(
        PartitionService(),
        store=job_store,
        domain_store=domain_store,
        runner=runner,
    )


def test_batch_runner_receives_all_datasets_after_outputs_enter_staging(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_batch_scheduler_enabled", lambda: True)
    domain_store = FakeDomainStore()
    runner = BatchRunner(domain_store)
    workflow = _workflow(domain_store, runner, FakeJobStore())

    result = workflow.run(task_id="task-batch", request=_request_with_datasets("dataset-one", "dataset-two"))

    assert result["status"] == "completed"
    assert len(runner.batch_calls) == 1
    assert [run["dataset"].dataset_id for run in runner.batch_calls[0]] == ["dataset-one", "dataset-two"]
    assert runner.staging_snapshots == [["staging", "staging"]]


def test_workflow_persists_partition_start_after_all_workers_started() -> None:
    class TimedRunner(FakeRunner):
        def run_dataset(self, **kwargs):
            result = super().run_dataset(
                dataset=kwargs["dataset"],
                task_id=kwargs["task_id"],
                output_version=kwargs["output_version"],
                grid_type=kwargs["grid_type"],
                requested_grid_level=kwargs["requested_grid_level"],
                cover_mode=kwargs["cover_mode"],
            )
            result["timings"] = {
                "workers": [
                    {"scope": "raster_worker", "started_at": "2026-08-25T10:00:01Z"},
                    {"scope": "raster_worker", "started_at": "2026-08-25T10:00:03Z"},
                ]
            }
            return result

    result = _workflow(FakeDomainStore(), TimedRunner(), FakeJobStore()).run(task_id="task-timed", request=_request())

    assert result["datasets"][0]["timings"]["partition"] == {
        "schema_version": 1,
        "scope": "partition_to_ingest",
        "started_at": "2026-08-25T10:00:03Z",
        "finished_at": None,
        "elapsed_sec": None,
        "start_condition": "all_workers_started_partitioning",
        "end_condition": "all_ingest_completed",
        "worker_count": 2,
        "worker_scopes": ["raster_worker"],
    }


def test_batch_runner_receives_task_worker_container_limit(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_batch_scheduler_enabled", lambda: True)
    request = _request().model_copy(update={"worker_container_limit": 3})
    domain_store = FakeDomainStore()
    runner = BatchRunner(domain_store)

    result = _workflow(domain_store, runner, FakeJobStore()).run(task_id="task-workers", request=request)

    assert result["status"] == "completed"
    assert runner.batch_calls[0][0]["worker_container_limit"] == 3


def test_batch_scheduler_toggle_preserves_legacy_dataset_execution(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_batch_scheduler_enabled", lambda: False)
    domain_store = FakeDomainStore()
    runner = BatchRunner(domain_store)
    workflow = _workflow(domain_store, runner, FakeJobStore())

    result = workflow.run(task_id="task-legacy", request=_request_with_datasets("dataset-one", "dataset-two"))

    assert result["status"] == "completed"
    assert runner.batch_calls == []
    assert [call["dataset_id"] for call in runner.calls] == ["dataset-one", "dataset-two"]


def test_batch_scheduler_is_disabled_without_explicit_flag(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_WEB_RAY_BATCH_SCHEDULER", raising=False)
    # The local .cube_web.env file may enable the batch scheduler; isolate the
    # test from any repository-local runtime configuration file.
    monkeypatch.setenv("CUBE_WEB_ENV_FILE", "/nonexistent-cube-web-env-file")

    assert workflow_module.ray_batch_scheduler_enabled() is False


def test_per_batch_submission_locks_isolate_unrelated_batches() -> None:
    workflow = _workflow(FakeDomainStore(), FakeRunner(), InMemoryPartitionJobStore())
    first_entered = threading.Event()
    second_entered = threading.Event()
    release = threading.Event()

    def hold(batch_id: str, entered: threading.Event) -> None:
        with workflow._lock_for_batch(batch_id):
            entered.set()
            release.wait(timeout=1)

    first = threading.Thread(target=hold, args=("batch-a", first_entered))
    second = threading.Thread(target=hold, args=("batch-b", second_entered))
    first.start()
    assert first_entered.wait(timeout=1)
    second.start()
    assert second_entered.wait(timeout=1)
    release.set()
    first.join(timeout=1)
    second.join(timeout=1)
    assert not first.is_alive()
    assert not second.is_alive()


def test_ray_reconcile_logs_status_errors(caplog) -> None:
    workflow = _workflow(FakeDomainStore(), FakeRunner(), InMemoryPartitionJobStore())

    class FailingSubmitter:
        def status(self, _ray_job_id: str) -> str:
            raise RuntimeError("dashboard unavailable")

    workflow.ray_job_submitter = FailingSubmitter()
    with caplog.at_level(logging.WARNING, logger="cube_web.services.partition_workflow"):
        workflow._reconcile_ray_job_attempt("task-01", "ray-job-01")

    assert "task-01" in caplog.text
    assert "ray-job-01" in caplog.text


def test_reconcile_local_worker_loss_closes_staged_output() -> None:
    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store, task_id="task-restart")
    domain_store = FakeDomainStore()
    request = _request()
    domain_store.start_output(request, request.datasets[0], "task-restart")
    store.attempts["task-restart"]["status"] = "running"
    store.batches["batch-01"]["status"] = "running"
    workflow = _workflow(domain_store, FakeRunner(), store)

    workflow.reconcile_orphaned_tasks()

    attempt = store.get_attempt("task-restart")
    assert attempt is not None
    assert attempt["status"] == "manual_required"
    output_version = make_output_version("dataset-ok", "task-restart")
    assert domain_store.outputs[("dataset-ok", output_version)]["status"] == "failed"


def test_cancelled_runner_result_closes_staged_output_without_succeeding_attempt() -> None:
    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store, task_id="task-cancelled-result")
    domain_store = FakeDomainStore()
    request = _request()
    domain_store.start_output(request, request.datasets[0], "task-cancelled-result")
    store.attempts["task-cancelled-result"]["status"] = "running"
    store.batches["batch-01"]["status"] = "running"
    workflow = _workflow(domain_store, FakeRunner(), store)

    workflow.on_task_succeeded(
        "task-cancelled-result",
        {"batch_id": "batch-01", "status": "cancelled", "datasets": []},
    )

    attempt = store.get_attempt("task-cancelled-result")
    assert attempt is not None
    assert attempt["status"] == "cancelled"
    output_version = make_output_version("dataset-ok", "task-cancelled-result")
    assert domain_store.outputs[("dataset-ok", output_version)]["status"] == "failed"


def test_reconcile_ray_failure_closes_staged_output(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_job_executor_enabled", lambda: True)
    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store, task_id="task-ray")
    domain_store = FakeDomainStore()
    request = _request()
    domain_store.start_output(request, request.datasets[0], "task-ray")
    store.attempts["task-ray"]["status"] = "running"
    store.batches["batch-01"]["status"] = "running"
    store.set_ray_job_id("task-ray", "ray-job-01")

    class FailedSubmitter:
        def status(self, _ray_job_id: str) -> str:
            return "FAILED"

    workflow = PartitionWorkflowService(
        PartitionService(),
        store=store,
        domain_store=domain_store,
        runner=FakeRunner(),
        ray_job_submitter=FailedSubmitter(),
    )

    workflow.reconcile_orphaned_tasks()

    attempt = store.get_attempt("task-ray")
    assert attempt is not None
    assert attempt["status"] == "failed"
    assert attempt["error_type"] == "ray_job_failed"
    output_version = make_output_version("dataset-ok", "task-ray")
    assert domain_store.outputs[("dataset-ok", output_version)]["status"] == "failed"


def test_retry_waits_for_transient_output_cleanup() -> None:
    class FlakyDomainStore(FakeDomainStore):
        failures_remaining = 2

        def fail_output(self, dataset_id, output_version, *, error_code, error_message):
            if self.failures_remaining:
                self.failures_remaining -= 1
                raise RuntimeError("temporary database outage")
            return super().fail_output(
                dataset_id,
                output_version,
                error_code=error_code,
                error_message=error_message,
            )

    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store)
    domain_store = FlakyDomainStore()
    request = _request()
    domain_store.start_output(request, request.datasets[0], "task-failed")
    workflow = _workflow(domain_store, FakeRunner(), store)

    with pytest.raises(HTTPException) as exc_info:
        workflow.retry_task("task-failed")
    assert exc_info.value.status_code == 503
    output_version = make_output_version("dataset-ok", "task-failed")
    assert domain_store.outputs[("dataset-ok", output_version)]["status"] == "staging"

    retry = workflow.retry_task("task-failed")
    assert retry.task_id != "task-failed"
    assert domain_store.outputs[("dataset-ok", output_version)]["status"] == "failed"


class _PersistentStoreAdapter:
    """Exercise the Ray Job path while retaining the in-memory store's behavior."""

    def __init__(self) -> None:
        self._store = InMemoryPartitionJobStore()

    def __getattr__(self, name: str):
        return getattr(self._store, name)


class _BlockingSubmitter:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.entered = threading.Event()
        self.release = threading.Event()
        self._lock = threading.Lock()

    def submit(self, task_id: str) -> str:
        with self._lock:
            self.calls.append(task_id)
            self.entered.set()
        self.release.wait(timeout=2)
        return f"ray-{task_id}"


def test_ray_submission_is_parallel_across_batches_and_deduplicated_per_batch(monkeypatch) -> None:
    monkeypatch.setattr(workflow_module, "ray_job_executor_enabled", lambda: True)
    store = _PersistentStoreAdapter()
    submitter = _BlockingSubmitter()
    workflow = PartitionWorkflowService(
        PartitionService(),
        store=store,
        domain_store=FakeDomainStore(),
        runner=FakeRunner(),
        ray_job_submitter=submitter,
    )
    results: list[PartitionTask] = []

    def submit(request: StrictPartitionRequest) -> None:
        results.append(workflow.submit_strict("optical", request))

    first_request = _request().model_copy(update={"batch_id": "batch-a"})
    first = threading.Thread(target=submit, args=(first_request,))
    first.start()
    assert submitter.entered.wait(timeout=1)

    second_request = _request().model_copy(update={"batch_id": "batch-b"})
    second = threading.Thread(target=submit, args=(second_request,))
    second.start()
    deadline = time.monotonic() + 1
    while len(submitter.calls) < 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(submitter.calls) == 2

    duplicate = threading.Thread(target=submit, args=(first_request,))
    duplicate.start()
    duplicate.join(timeout=1)
    assert not duplicate.is_alive()
    assert len(submitter.calls) == 2

    submitter.release.set()
    first.join(timeout=2)
    second.join(timeout=2)
    assert not first.is_alive()
    assert not second.is_alive()
    assert len(results) == 3
    assert len({task.task_id for task in results if task.task_id in submitter.calls}) == 2


def _seed_failed_retry_attempt(
    store: InMemoryPartitionJobStore,
    *,
    task_id: str = "task-failed",
    data_type: str = "optical",
    payload: dict[str, Any] | None = None,
) -> None:
    request_payload = payload or _request().model_dump(mode="json")
    request_payload["strict_partition_request"] = True
    store.ensure_runtime_batch(
        batch_id="batch-01",
        batch_name="batch-01",
        data_type=data_type,
        payload=request_payload,
    )
    store.create_attempt(
        task_id=task_id,
        batch_id="batch-01",
        operation="optical_run",
        payload=request_payload,
    )
    store.attempts[task_id]["status"] = "failed"
    store.attempts[task_id]["error_message"] = "partition failed"
    store.batches["batch-01"]["status"] = "failed"


def test_batch_commits_successful_dataset_when_sibling_fails() -> None:
    request = _request_with_datasets("dataset-ok", "dataset-fail")
    domain_store = FakeDomainStore()
    runner = FakeRunner()
    runner.fail_dataset("dataset-fail", RuntimeError("unreadable loader COG"))

    result = _workflow(domain_store, runner, FakeJobStore()).run(task_id="task-batch", request=request)

    expected = {
        "batch_id": "batch-01",
        "status": "partial_failure",
        "datasets": [
            {
                "dataset_id": "dataset-ok",
                "output_version": make_output_version("dataset-ok", "task-batch"),
                "status": "completed",
                "counts": {"tiles": 1, "indexes": 1, "grid_cells": 1},
            },
            {
                "dataset_id": "dataset-fail",
                "output_version": make_output_version("dataset-fail", "task-batch"),
                "status": "failed",
                "error": {"code": "partition_execution_failed", "message": "unreadable loader COG"},
            },
        ],
    }
    assert {
        **result,
        "datasets": [{key: value for key, value in item.items() if key != "timings"} for item in result["datasets"]],
    } == expected
    assert result["datasets"][0]["timings"]["workflow"]["scope"] == "workflow_dataset"
    assert result["datasets"][1]["timings"]["workflow"]["scope"] == "workflow_dataset"
    assert domain_store.resolve_output_version("dataset-ok") == make_output_version("dataset-ok", "task-batch")
    assert domain_store.completed[0]["ray_parallelism"] == 16
    with pytest.raises(KeyError):
        domain_store.resolve_output_version("dataset-fail")


def test_same_dataset_tracks_scene_partial_failure_and_commits_successful_scene() -> None:
    payload = _request().model_dump(mode="json")
    first_asset = payload["datasets"][0]["assets"][0]
    first_asset["attributes"] = {"scene_id": "scene-ok"}
    second_asset = {**first_asset, "source_asset_id": "asset-scene-fail", "attributes": {"scene_id": "scene-fail"}}
    payload["datasets"][0]["assets"] = [first_asset, second_asset]
    payload["datasets"][0]["bands"].append(
        {**payload["datasets"][0]["bands"][0], "source_asset_id": "asset-scene-fail"}
    )
    request = StrictPartitionRequest.model_validate(payload)

    class SceneRunner(FakeRunner):
        def run_dataset(self, *, dataset, task_id, output_version, grid_type, requested_grid_level, cover_mode):
            asset = dataset.assets[0]
            scene_id = asset.attributes["scene_id"]
            if scene_id == "scene-fail":
                raise RuntimeError("scene source unreadable")
            result = super().run_dataset(
                dataset=dataset,
                task_id=task_id,
                output_version=output_version,
                grid_type=grid_type,
                requested_grid_level=requested_grid_level,
                cover_mode=cover_mode,
            )
            for noun in ("tiles", "indexes", "grid_cells"):
                result[noun][0]["output_id"] += f"-{scene_id}"
            result["timings"] = {
                "workers": [{"scope": "raster_worker", "started_at": "2026-08-25T10:00:03Z"}]
            }
            return result

    domain_store = FakeDomainStore()
    result = _workflow(domain_store, SceneRunner(), FakeJobStore()).run(task_id="task-scenes", request=request)

    assert result["status"] == "partial_failure"
    assert result["datasets"][0]["status"] == "partial_failure"
    assert result["datasets"][0]["scenes"] == [
        {"scene_id": "scene-ok", "band_unit_id": "asset-dataset-ok:B01", "status": "completed"},
        {
            "scene_id": "scene-fail",
            "band_unit_id": "asset-scene-fail:B01",
            "status": "failed",
            "error": {"code": "partition_execution_failed", "message": "scene source unreadable"},
        },
    ]
    assert "partition" not in result["datasets"][0]["timings"]
    assert domain_store.resolve_output_version("dataset-ok") == make_output_version("dataset-ok", "task-scenes")


def _planned_result(planned, chunk_id: str, output_id: str) -> dict[str, Any]:
    return {
        "dataset_id": "dataset-a",
        "task_id": "task-a",
        "output_version": "v1",
        "grid_type": "geohash",
        "requested_grid_level": 5,
        "partition_method": "logical",
        "object_prefix": "",
        "tiles": [{"output_id": output_id}],
        "indexes": [],
        "grid_cells": [],
        "chunks": [{
            "chunk_id": chunk_id,
            "object_uri": f"s3://cube/partition/dataset-a/versions/v1/logical-chunks/{chunk_id}.jsonl.gz",
            "checksum": "a" * 64,
            "byte_size": 1,
            "grid_cell_count": 0,
            "tile_count": 1,
            "index_count": 0,
        }],
        **({} if planned is None else {"planned_chunk_ids": planned}),
    }


def test_combine_batch_unit_outcomes_preserves_planned_chunk_ids() -> None:
    item = {
        "track_scenes": True,
        "units": [
            {
                "scene_id": "scene-a",
                "band_unit_id": "unit-a",
                "outcome": {"result": _planned_result(("chunk-a",), "chunk-a", "tile-a")},
            },
            {
                "scene_id": "scene-b",
                "band_unit_id": "unit-b",
                "outcome": {"result": _planned_result(("chunk-b",), "chunk-b", "tile-b")},
            },
        ],
    }

    result, outcomes = _combine_batch_unit_outcomes(item)

    assert result.planned_chunk_ids == ("chunk-a", "chunk-b")
    assert [chunk["chunk_id"] for chunk in result.chunks] == ["chunk-a", "chunk-b"]
    assert outcomes is not None and all(outcome["status"] == "completed" for outcome in outcomes)


def test_combine_batch_unit_outcomes_rejects_mixed_missing_planned_chunk_ids() -> None:
    item = {
        "track_scenes": True,
        "units": [
            {
                "scene_id": "scene-a",
                "band_unit_id": "unit-a",
                "outcome": {"result": _planned_result(("chunk-a",), "chunk-a", "tile-a")},
            },
            {
                "scene_id": "scene-b",
                "band_unit_id": "unit-b",
                "outcome": {"result": _planned_result(None, "chunk-b", "tile-b")},
            },
        ],
    }

    with pytest.raises(ValueError, match="cannot mix"):
        _combine_batch_unit_outcomes(item)


def test_combine_batch_unit_outcomes_keeps_legacy_missing_plan_absent() -> None:
    item = {
        "track_scenes": True,
        "units": [
            {
                "scene_id": "scene-a",
                "band_unit_id": "unit-a",
                "outcome": {"result": _planned_result(None, "chunk-a", "tile-a")},
            },
        ],
    }

    result, _outcomes = _combine_batch_unit_outcomes(item)

    assert result.planned_chunk_ids is None


def test_scene_grid_cells_merge_shared_counts_without_mutating_inputs() -> None:
    row = {
        "output_id": "cell-a", "grid_type": "geohash", "grid_level": 5,
        "space_code": "whrx4", "topology_code": "t",
        "bbox": [1, 2, 3, 4], "tile_count": 2, "index_count": 3,
    }
    first = PartitionDatasetResult.model_validate({
        "dataset_id": "dataset-a", "task_id": "task-a", "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical",
        "object_prefix": "", "tiles": [], "indexes": [], "grid_cells": [row],
    })
    second = first.model_copy(update={
        "grid_cells": ({**row, "output_id": "cell-b", "tile_count": 4, "index_count": 5},)
    })

    merged = _merge_scene_rows([first, second], "grid_cells")

    assert len(merged) == 1
    assert merged[0]["tile_count"] == 6
    assert merged[0]["index_count"] == 8
    assert first.grid_cells[0]["tile_count"] == 2


def test_single_scene_grid_merge_validates_and_dedupes_identical_rows() -> None:
    result = PartitionDatasetResult.model_validate({
        "dataset_id": "dataset-a", "task_id": "task-a", "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical",
        "object_prefix": "", "tiles": [
            {"output_id": "tile-a", "tile_uri": "s3://cube/a.tif"},
            {"output_id": "tile-a", "tile_uri": "s3://cube/a.tif"},
        ], "indexes": [], "grid_cells": [],
    })

    merged = _merge_scene_rows([result], "tiles")

    assert len(merged) == 1
    assert merged[0]["tile_uri"] == "s3://cube/a.tif"


def test_single_scene_grid_merge_rejects_conflicting_duplicate_keys() -> None:
    result = PartitionDatasetResult.model_validate({
        "dataset_id": "dataset-a", "task_id": "task-a", "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical",
        "object_prefix": "", "tiles": [
            {"output_id": "tile-a", "tile_uri": "s3://cube/a.tif"},
            {"output_id": "tile-a", "tile_uri": "s3://cube/b.tif"},
        ], "indexes": [], "grid_cells": [],
    })

    with pytest.raises(ValueError, match="conflicting tiles output_id"):
        _merge_scene_rows([result], "tiles")


def test_combine_single_unit_rejects_conflicting_duplicate_tiles() -> None:
    item = {
        "track_scenes": False,
        "units": [{
            "scene_id": None,
            "band_unit_id": None,
            "outcome": {"result": {
                "dataset_id": "dataset-a", "task_id": "task-a", "output_version": "v1",
                "grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical",
                "object_prefix": "", "tiles": [
                    {"output_id": "tile-a", "tile_uri": "s3://cube/a.tif"},
                    {"output_id": "tile-a", "tile_uri": "s3://cube/b.tif"},
                ], "indexes": [], "grid_cells": [],
            }},
        }],
    }

    with pytest.raises(ValueError, match="conflicting tiles output_id"):
        _combine_batch_unit_outcomes(item)


def test_single_scene_grid_merge_reuses_rows_without_copying() -> None:
    result = PartitionDatasetResult.model_validate({
        "dataset_id": "dataset-a", "task_id": "task-a", "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical",
        "object_prefix": "", "tiles": [{"output_id": "tile-a"}], "indexes": [], "grid_cells": [],
    })

    merged = _merge_scene_rows([result], "tiles")

    assert merged is result.tiles


def test_scene_grid_cells_merge_by_database_natural_key() -> None:
    first = PartitionDatasetResult.model_validate(
        {
            "dataset_id": "dataset-a", "task_id": "task-a", "output_version": "v1",
            "grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical",
            "object_prefix": "", "tiles": [], "indexes": [],
            "grid_cells": [{"output_id": "cell-scene-a", "grid_type": "geohash", "grid_level": 5, "space_code": "whrx4", "topology_code": "t", "bbox": [1, 2, 3, 4]}],
        }
    )
    second = first.model_copy(
        update={"grid_cells": ({**first.grid_cells[0], "output_id": "cell-scene-b"},)}
    )

    merged = _merge_scene_rows([first, second], "grid_cells")

    assert len(merged) == 1
    assert merged[0]["space_code"] == "whrx4"


def test_cancel_after_ray_before_commit_cannot_switch_pointer() -> None:
    domain_store = FakeDomainStore()
    old = "old-version"
    domain_store.datasets["dataset-ok"] = {"partition_status": "completed", "current_output_version": old}
    runner = FakeRunner()
    job_store = FakeJobStore()
    workflow = _workflow(domain_store, runner, job_store)
    workflow.after_ray = lambda: job_store.request_cancel("task-batch")

    result = workflow.run(task_id="task-batch", request=_request())

    assert result["datasets"][0]["status"] == "cancelled"
    assert domain_store.resolve_output_version("dataset-ok") == old
    assert domain_store.completed == []


def test_restart_without_local_task_requires_manual_recovery() -> None:
    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store, task_id="task-restart")
    store.attempts["task-restart"]["status"] = "running"
    store.batches["batch-01"]["status"] = "running"
    workflow = _workflow(FakeDomainStore(), FakeRunner(), store)

    workflow.reconcile_orphaned_tasks()

    attempt = store.get_attempt("task-restart")
    assert attempt is not None
    assert attempt["status"] == "manual_required"
    assert attempt["error_type"] == "local_worker_lost"
    assert store.get_batch("batch-01")["status"] == "manual_required"


def test_workflow_passes_cancellation_check_to_dataset_runner() -> None:
    domain_store = FakeDomainStore()
    job_store = FakeJobStore()

    class CancellingRunner(FakeRunner):
        def run_dataset(self, *, task_id, cancellation_check=None, **kwargs):
            assert cancellation_check is not None
            job_store.request_cancel(task_id)
            if cancellation_check():
                from cube_split.jobs.cancellation import PartitionCancelledError

                raise PartitionCancelledError("Partition task cancelled")
            return super().run_dataset(task_id=task_id, **kwargs)

    result = _workflow(domain_store, CancellingRunner(), job_store).run(task_id="task-cancel", request=_request())

    assert result["status"] == "cancelled"
    assert domain_store.completed == []


def test_duplicate_dataset_is_rejected_before_attempt_creation() -> None:
    request = _request()
    duplicate = request.model_copy(update={"datasets": (request.datasets[0], request.datasets[0])})
    domain_store = FakeDomainStore()
    job_store = FakeJobStore()

    with pytest.raises(ValueError, match="duplicate dataset_id"):
        _workflow(domain_store, FakeRunner(), job_store).run(task_id="task-duplicate", request=duplicate)
    assert job_store.attempts == []
    assert domain_store.outputs == {}


def test_workflow_executes_same_dataset_selections_with_distinct_grids_in_one_task() -> None:
    payload = _request().model_dump(mode="json")
    geohash = _dataset("dataset-ok")
    geohash.update({
        "selection_id": "load-geohash:dataset-ok",
        "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
    })
    mgrs = deepcopy(geohash)
    mgrs.update({
        "selection_id": "load-mgrs:dataset-ok",
        "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"},
    })
    payload["datasets"] = [geohash, mgrs]
    request = StrictPartitionRequest.model_validate(payload)

    domain_store = FakeDomainStore()
    result = _workflow(domain_store, FakeRunner(), FakeJobStore()).run(task_id="task-one", request=request)

    assert result["status"] == "completed"
    assert [item["selection_id"] for item in result["datasets"]] == [
        "load-geohash:dataset-ok", "load-mgrs:dataset-ok",
    ]
    assert len({item["output_version"] for item in result["datasets"]}) == 2
    assert {item["grid_type"] for item in domain_store.completed} == {"geohash", "mgrs"}


def test_failed_output_does_not_mutate_sibling_rows() -> None:
    request = _request_with_datasets("dataset-ok", "dataset-fail")
    domain_store = FakeDomainStore()
    runner = FakeRunner()
    runner.fail_dataset("dataset-fail", RuntimeError("unreadable loader COG"))

    _workflow(domain_store, runner, FakeJobStore()).run(task_id="task-isolation", request=request)

    assert domain_store.get_dataset("dataset-ok")["partition_status"] == "completed"
    assert domain_store.get_dataset("dataset-fail")["partition_status"] == "failed"
    assert {row["dataset_id"] for row in domain_store.list_indexes("dataset-ok")} == {"dataset-ok"}


def test_submit_strict_executes_dataset_workflow_through_domain_store() -> None:
    domain_store = FakeDomainStore()
    job_store = InMemoryPartitionJobStore()
    service = PartitionService()
    workflow = PartitionWorkflowService(
        service,
        store=job_store,
        domain_store=domain_store,
        runner=FakeRunner(),
    )

    task = workflow.submit_strict("optical", _request())
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        attempt = job_store.get_attempt(task.task_id)
        if attempt and attempt["status"] == "succeeded":
            break
        time.sleep(0.01)

    attempt = job_store.get_attempt(task.task_id)
    assert attempt is not None
    assert attempt["status"] == "succeeded"
    assert domain_store.completed[0]["dataset_id"] == "dataset-ok"
    assert domain_store.completed[0]["task_id"] == task.task_id


def test_submit_strict_returns_existing_task_after_cross_worker_attempt_conflict(monkeypatch) -> None:
    job_store = InMemoryPartitionJobStore()
    workflow = PartitionWorkflowService(PartitionService(), store=job_store, domain_store=FakeDomainStore(), runner=FakeRunner())
    existing = PartitionTask(task_id="already-running", status="running", data_type="optical", operation="run", created_at=0, updated_at=0)

    def reject_duplicate_attempt(**_kwargs):
        raise PartitionBatchAlreadyActiveError("batch is active")

    calls = 0

    def active_task_after_conflict(_batch):
        nonlocal calls
        calls += 1
        return existing if calls >= 2 else None

    monkeypatch.setattr(job_store, "create_attempt", reject_duplicate_attempt)
    monkeypatch.setattr(workflow, "_active_task_for_batch", active_task_after_conflict)

    assert workflow.submit_strict("optical", _request()) is existing


def test_submit_mixed_persists_effective_dataset_partitions() -> None:
    payload = _request().model_dump(mode="json")
    payload["datasets"] = [
        {**_dataset("dataset-optical", "optical"), "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"}},
        {**_dataset("dataset-radar", "radar"), "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"}},
    ]
    payload["datasets"][1]["assets"][0]["cog_uri"] = payload["datasets"][0]["assets"][0]["cog_uri"]
    request = StrictPartitionRequest.model_validate(payload)
    store = InMemoryPartitionJobStore()
    runner = FakeRunner()
    workflow = _workflow(FakeDomainStore(), runner, store)

    task = workflow.submit_mixed(request)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        attempt = store.get_attempt(task.task_id)
        if attempt and attempt["status"] == "succeeded":
            break
        time.sleep(0.01)

    attempt = store.get_attempt(task.task_id)
    assert attempt is not None
    assert attempt["status"] == "succeeded"
    assert attempt["payload"]["strict_partition_request"] is True
    assert attempt["payload"]["dataset_partitions"] == [
        {"dataset_id": "dataset-optical", "data_type": "optical", "grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical", "max_observations": 0},
        {"dataset_id": "dataset-radar", "data_type": "radar", "grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical", "max_observations": 0},
    ]
    assert {row["data_type"] for row in store.list_assets("batch-01")} == {"optical", "radar"}
    assert [(call["dataset_id"], call["grid_type"], call["requested_grid_level"]) for call in runner.calls] == [
        ("dataset-optical", "mgrs", 1),
        ("dataset-radar", "mgrs", 1),
    ]
    assert workflow.get_batch("batch-01")["batch_id"] == "batch-01"


def test_dataset_partitions_classify_carbon_isea4h_as_logical_and_raster_as_entity() -> None:
    payload = _request().model_dump(mode="json")
    payload["grid_type"] = "isea4h"
    payload["requested_grid_level"] = 6
    payload["partition_method"] = "entity"
    payload["datasets"] = [
        {**_dataset("dataset-optical", "optical"), "partition": {"partition_method": "entity"}},
        {**_dataset("dataset-carbon", "carbon"), "partition": {"partition_method": "entity", "max_observations": 50}},
    ]
    request = StrictPartitionRequest.model_validate(payload)

    assert request.partition_method == "entity"
    assert _dataset_partitions(request) == [
        {
            "dataset_id": "dataset-optical", "data_type": "optical", "grid_type": "isea4h",
            "requested_grid_level": 6, "partition_method": "entity", "max_observations": 0,
        },
        {
            "dataset_id": "dataset-carbon", "data_type": "carbon", "grid_type": "isea4h",
            "requested_grid_level": 6, "partition_method": "logical", "max_observations": 50,
        },
    ]


def test_submit_mixed_rejects_homogeneous_and_completed_dataset_partition() -> None:
    store = InMemoryPartitionJobStore()
    workflow = _workflow(FakeDomainStore(), FakeRunner(), store)
    with pytest.raises(Exception, match="at least two dataset data types"):
        workflow.submit_mixed(_request())

    payload = _request().model_dump(mode="json")
    payload["datasets"].append({**_dataset("dataset-radar", "radar"), "partition": {"grid_type": "geohash", "requested_grid_level": 7, "partition_method": "logical"}})
    request = StrictPartitionRequest.model_validate(payload)
    first = workflow.submit_mixed(request)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        attempt = store.get_attempt(first.task_id)
        if attempt and attempt["status"] == "manual_required":
            break
        time.sleep(0.01)

    with pytest.raises(Exception, match="already completed"):
        workflow.submit_mixed(request)

    # A record that merged a repeat submission re-runs its whole target, so the
    # completed-key filter must not reject the identical submission.
    resubmitted = workflow.submit_mixed(request, resubmit=True)
    assert resubmitted.task_id != first.task_id
    resubmit_attempt = store.get_attempt(resubmitted.task_id)
    assert resubmit_attempt is not None
    assert len(resubmit_attempt["payload"]["datasets"]) == 2


def test_submit_mixed_partial_failure_retries_only_failed_dataset() -> None:
    payload = _request().model_dump(mode="json")
    payload["datasets"] = [
        {**_dataset("dataset-optical", "optical"), "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"}},
        {**_dataset("dataset-radar", "radar"), "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"}},
    ]
    payload["datasets"][1]["assets"][0]["cog_uri"] = payload["datasets"][0]["assets"][0]["cog_uri"]
    request = StrictPartitionRequest.model_validate(payload)
    store = InMemoryPartitionJobStore()
    runner = FakeRunner()
    runner.fail_dataset("dataset-radar", RuntimeError("temporary radar failure"))
    workflow = _workflow(FakeDomainStore(), runner, store)

    first = workflow.submit_mixed(request)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        attempt = store.get_attempt(first.task_id)
        if attempt and attempt["status"] == "manual_required":
            break
        time.sleep(0.01)

    first_attempt = store.get_attempt(first.task_id)
    assert first_attempt is not None
    assert first_attempt["status"] == "manual_required"
    assert first_attempt["runner_result"]["status"] == "partial_failure"
    assert first_attempt["error_message"] == "temporary radar failure"
    assert store.get_batch("batch-01")["status"] == "manual_required"
    assert {asset["data_type"]: asset["status"] for asset in store.list_assets("batch-01")} == {
        "optical": "succeeded",
        "radar": "failed",
    }

    runner.failed.clear()
    second = workflow.retry_task(first.task_id)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        attempt = store.get_attempt(second.task_id)
        if attempt and attempt["status"] == "succeeded":
            break
        time.sleep(0.01)

    second_attempt = store.get_attempt(second.task_id)
    assert second_attempt is not None
    assert second_attempt["error_message"] is None
    assert second_attempt["failure_reason"] is None
    assert [item["dataset_id"] for item in second_attempt["payload"]["datasets"]] == ["dataset-radar"]
    assert [call["dataset_id"] for call in runner.calls] == ["dataset-optical", "dataset-radar", "dataset-radar"]
    assert {asset["data_type"]: asset["status"] for asset in store.list_assets("batch-01")} == {
        "optical": "succeeded",
        "radar": "succeeded",
    }


def test_retry_same_dataset_keeps_only_failed_scene_assets_and_bands() -> None:
    payload = _request().model_dump(mode="json")
    dataset = payload["datasets"][0]
    first_asset = dataset["assets"][0]
    first_asset.update({"source_asset_id": "asset-scene-ok", "attributes": {"scene_id": "scene-ok"}})
    failed_asset = {
        **first_asset,
        "source_asset_id": "asset-scene-fail",
        "cog_uri": "s3://cube/loader/scene-fail.tif",
        "attributes": {"scene_id": "scene-fail"},
    }
    dataset["assets"] = [first_asset, failed_asset]
    dataset["bands"] = [
        {
            **dataset["bands"][0],
            "source_asset_id": "asset-scene-ok",
            "band_code": "B01",
            "band_name": "Scene OK Band",
        },
        {
            **dataset["bands"][0],
            "source_asset_id": "asset-scene-fail",
            "band_code": "B02",
            "band_name": "Scene Failed Band",
        },
    ]
    request = StrictPartitionRequest.model_validate(payload)

    class FailOneSceneOnceRunner(FakeRunner):
        def __init__(self) -> None:
            super().__init__()
            self.failed_once = False

        def run_dataset(self, *, dataset, task_id, output_version, grid_type, requested_grid_level, cover_mode):
            scene_id = dataset.assets[0].attributes["scene_id"]
            self.calls.append(
                {
                    "scene_id": scene_id,
                    "asset_ids": [asset.source_asset_id for asset in dataset.assets],
                    "bands": [(band.source_asset_id, band.band_code) for band in dataset.bands],
                }
            )
            if scene_id == "scene-fail" and not self.failed_once:
                self.failed_once = True
                raise RuntimeError("temporary scene failure")
            return {
                "dataset_id": dataset.dataset_id,
                "task_id": task_id,
                "output_version": output_version,
                "grid_type": grid_type,
                "requested_grid_level": requested_grid_level,
                "partition_method": "logical",
                "object_prefix": "",
                "tiles": [{"output_id": f"tile-{scene_id}"}],
                "indexes": [{"output_id": f"index-{scene_id}"}],
                "grid_cells": [{"output_id": f"cell-{scene_id}"}],
            }

    store = InMemoryPartitionJobStore()
    runner = FailOneSceneOnceRunner()
    workflow = _workflow(FakeDomainStore(), runner, store)

    first = workflow.submit_strict("optical", request)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        first_attempt = store.get_attempt(first.task_id)
        if first_attempt and first_attempt["status"] == "manual_required":
            break
        time.sleep(0.01)

    first_attempt = store.get_attempt(first.task_id)
    assert first_attempt is not None
    assert first_attempt["status"] == "manual_required"
    assert first_attempt["runner_result"]["datasets"][0]["scenes"] == [
        {"scene_id": "scene-ok", "band_unit_id": "asset-scene-ok:B01", "status": "completed"},
        {
            "scene_id": "scene-fail",
            "band_unit_id": "asset-scene-fail:B02",
            "status": "failed",
            "error": {"code": "partition_execution_failed", "message": "temporary scene failure"},
        },
    ]

    second = workflow.retry_task(first.task_id)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        second_attempt = store.get_attempt(second.task_id)
        if second_attempt and second_attempt["status"] == "succeeded":
            break
        time.sleep(0.01)

    second_attempt = store.get_attempt(second.task_id)
    assert second_attempt is not None
    assert second_attempt["status"] == "succeeded"
    retry_dataset = second_attempt["payload"]["datasets"][0]
    assert [asset["source_asset_id"] for asset in retry_dataset["assets"]] == ["asset-scene-fail"]
    assert [(band["source_asset_id"], band["band_code"]) for band in retry_dataset["bands"]] == [
        ("asset-scene-fail", "B02")
    ]
    assert runner.calls == [
        {
            "scene_id": "scene-ok",
            "asset_ids": ["asset-scene-ok"],
            "bands": [("asset-scene-ok", "B01")],
        },
        {
            "scene_id": "scene-fail",
            "asset_ids": ["asset-scene-fail"],
            "bands": [("asset-scene-fail", "B02")],
        },
        {
            "scene_id": "scene-fail",
            "asset_ids": ["asset-scene-fail"],
            "bands": [("asset-scene-fail", "B02")],
        },
    ]


def test_failed_band_selector_excludes_pending_cancelled_and_completed_bands() -> None:
    attempt = {
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-a",
                "status": "partial_failure",
                "scenes": [
                    {"scene_id": "scene-failed", "band_unit_id": "band-failed", "status": "failed"},
                    {"scene_id": "scene-pending", "band_unit_id": "band-pending", "status": "pending"},
                    {"scene_id": "scene-cancelled", "band_unit_id": "band-cancelled", "status": "cancelled"},
                    {"scene_id": "scene-completed", "band_unit_id": "band-completed", "status": "completed"},
                ],
            }],
        }
    }

    assert _failed_band_unit_ids(attempt) == {"dataset-a": {"band-failed"}}


def test_failed_unit_filter_does_not_expand_an_explicit_empty_scene_set() -> None:
    request = _request()

    with pytest.raises(HTTPException, match="no failed data units"):
        _filter_retry_datasets(request.datasets, {"dataset-ok": set()})


def test_completed_task_can_retry_explicit_quality_failed_band_units() -> None:
    store = InMemoryPartitionJobStore()
    runner = FakeRunner()
    workflow = _workflow(FakeDomainStore(), runner, store)

    first = workflow.submit_strict("optical", _request())
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if store.get_attempt(first.task_id).get("status") == "succeeded":
            break
        time.sleep(0.01)

    second = workflow.retry_task(
        first.task_id,
        retry_band_unit_ids={"dataset-ok": {"asset-dataset-ok:B01"}},
        retry_strategy="quality_failed_units",
    )
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if store.get_attempt(second.task_id).get("status") == "succeeded":
            break
        time.sleep(0.01)

    second_attempt = store.get_attempt(second.task_id)
    assert second_attempt is not None
    assert second_attempt["retry_strategy"] == "quality_failed_units"
    assert [band["band_code"] for band in second_attempt["payload"]["datasets"][0]["bands"]] == ["B01"]
    assert [call["dataset_id"] for call in runner.calls] == ["dataset-ok", "dataset-ok"]


def test_quality_failed_unit_filter_excludes_completed_datasets_and_bands() -> None:
    payload = _request_with_datasets("dataset-ok", "dataset-fail").model_dump(mode="json")
    fail_ds = payload["datasets"][1]
    second_asset = {
        **fail_ds["assets"][0],
        "source_asset_id": "asset-dataset-fail-2",
        "cog_uri": "s3://cube/loader/dataset-fail-2.tif",
    }
    fail_ds["assets"].append(second_asset)
    fail_ds["bands"].append({
        **fail_ds["bands"][0],
        "source_asset_id": "asset-dataset-fail-2",
        "band_code": "B02",
        "band_name": "Band 2",
        "display_order": 2,
    })
    request = StrictPartitionRequest.model_validate(payload)

    filtered = _filter_retry_datasets(
        request.datasets,
        {"dataset-fail": {"asset-dataset-fail:B01"}},
    )

    assert [d.dataset_id for d in filtered] == ["dataset-fail"]
    assert [b.band_code for b in filtered[0].bands] == ["B01"]
    assert [a.source_asset_id for a in filtered[0].assets] == ["asset-dataset-fail"]

    # Failure-execution selectors must also drop fully completed datasets.
    failed_map = _failed_band_unit_ids({
        "runner_result": {
            "datasets": [
                {
                    "dataset_id": "dataset-ok",
                    "status": "completed",
                    "scenes": [{"scene_id": "s-ok", "band_unit_id": "asset-dataset-ok:B01", "status": "completed"}],
                },
                {
                    "dataset_id": "dataset-fail",
                    "status": "partial_failure",
                    "scenes": [
                        {"scene_id": "s-fail-1", "band_unit_id": "asset-dataset-fail:B01", "status": "failed"},
                        {"scene_id": "s-ok-2", "band_unit_id": "asset-dataset-fail-2:B02", "status": "completed"},
                    ],
                },
            ]
        }
    })
    failed_filtered = _filter_retry_datasets(request.datasets, failed_map)
    assert [d.dataset_id for d in failed_filtered] == ["dataset-fail"]
    assert [b.band_code for b in failed_filtered[0].bands] == ["B01"]

    with pytest.raises(HTTPException, match="no failed data units"):
        _filter_retry_datasets(request.datasets, {})


def test_completed_multi_dataset_retry_runs_only_quality_failed_dataset() -> None:
    store = InMemoryPartitionJobStore()
    runner = FakeRunner()
    workflow = _workflow(FakeDomainStore(), runner, store)

    first = workflow.submit_strict("optical", _request_with_datasets("dataset-ok", "dataset-fail"))
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        first_attempt = store.get_attempt(first.task_id)
        if first_attempt and first_attempt["status"] == "succeeded":
            break
        time.sleep(0.01)
    assert store.get_attempt(first.task_id)["status"] == "succeeded"

    second = workflow.retry_task(
        first.task_id,
        retry_band_unit_ids={"dataset-fail": {"asset-dataset-fail:B01"}},
        retry_strategy="quality_failed_units",
    )
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        second_attempt = store.get_attempt(second.task_id)
        if second_attempt and second_attempt["status"] == "succeeded":
            break
        time.sleep(0.01)

    second_attempt = store.get_attempt(second.task_id)
    assert second_attempt is not None
    assert second_attempt["status"] == "succeeded"
    assert [d["dataset_id"] for d in second_attempt["payload"]["datasets"]] == ["dataset-fail"]
    assert [call["dataset_id"] for call in runner.calls] == ["dataset-ok", "dataset-fail", "dataset-fail"]


def test_retry_rejects_missing_and_non_latest_tasks() -> None:
    store = InMemoryPartitionJobStore()
    workflow = _workflow(FakeDomainStore(), FakeRunner(), store)

    with pytest.raises(HTTPException, match="Managed partition task not found") as missing:
        workflow.retry_task("missing-task")
    assert missing.value.status_code == 404

    _seed_failed_retry_attempt(store)
    store.batches["batch-01"]["last_task_id"] = "newer-task"
    with pytest.raises(HTTPException, match="Only the latest partition task") as stale:
        workflow.retry_task("task-failed")
    assert stale.value.status_code == 409


def test_retry_rejects_payload_that_no_longer_matches_the_production_contract() -> None:
    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store)
    store.attempts["task-failed"]["payload"] = {
        "strict_partition_request": True,
        "batch_id": "batch-01",
        "datasets": "not-a-dataset-list",
    }
    workflow = _workflow(FakeDomainStore(), FakeRunner(), store)

    with pytest.raises(HTTPException, match="payload is no longer retryable") as rejected:
        workflow.retry_task("task-failed")
    assert rejected.value.status_code == 409


def test_retry_rejects_legacy_non_normalized_data_type() -> None:
    store = InMemoryPartitionJobStore()
    _seed_failed_retry_attempt(store, data_type="legacy-optical")
    workflow = _workflow(FakeDomainStore(), FakeRunner(), store)

    with pytest.raises(HTTPException, match="no retryable normalized data type") as rejected:
        workflow.retry_task("task-failed")
    assert rejected.value.status_code == 409


def test_bounded_carbon_smoke_does_not_block_different_observation_limit() -> None:
    payload = _request().model_dump(mode="json")
    payload["datasets"] = [
        _dataset("dataset-optical", "optical"),
        {
            **_dataset("dataset-carbon", "carbon"),
            "partition": {"grid_type": "geohash", "requested_grid_level": 7, "partition_method": "logical", "max_observations": 100},
        },
    ]
    request = StrictPartitionRequest.model_validate(payload)
    store = InMemoryPartitionJobStore()
    runner = FakeRunner()
    workflow = _workflow(FakeDomainStore(), runner, store)
    first = workflow.submit_mixed(request)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if store.get_attempt(first.task_id).get("status") == "succeeded":
            break
        time.sleep(0.01)

    payload["datasets"][1]["partition"]["max_observations"] = 200
    second_request = StrictPartitionRequest.model_validate(payload)
    second = workflow.submit_mixed(second_request)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if store.get_attempt(second.task_id).get("status") == "succeeded":
            break
        time.sleep(0.01)

    second_attempt = store.get_attempt(second.task_id)
    assert [item["dataset_id"] for item in second_attempt["payload"]["datasets"]] == ["dataset-carbon"]
    assert second_attempt["payload"]["dataset_partitions"][0]["max_observations"] == 200
