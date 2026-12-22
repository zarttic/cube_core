from __future__ import annotations

import json
from copy import deepcopy
from datetime import date, datetime, timezone
from typing import Any

import pytest
from cube_split.partition.carbon import CarbonSatelliteObservation
from fastapi import FastAPI, Request
from grid_core.sdk import CubeEncoderSDK
from fastapi.testclient import TestClient
from pydantic import ValidationError

from cube_web.routes.auth import Actor
from cube_web.routes.partition import import_partition_schema_payload
from cube_web.routes.scene_partition import create_scene_partition_router
from cube_web.schemas import PartitionSchemaImportRequest
from cube_web.services.partition_contracts import DatasetInput
from cube_web.services.scene_contracts import ScenePartitionRunRequest
from cube_web.services.scene_repository import (
    OpenGaussSceneRepository,
    PartitionRunInProgressError,
    _load_schema_datasets,
    _partition_batch_timing,
    _partition_compute_timing,
    _partition_execution_timing,
    _partition_method_timings,
    _partition_scene_idempotency_key,
    _partition_submission_changes,
    _partition_worker_timing,
    _partition_write_timing,
)
from cube_web.services.scene_service import SceneDomainService, build_partition_execution_request


def _dataset(dataset_id: str, data_type: str, scene_id: str) -> DatasetInput:
    carbon = data_type == "carbon"
    uri = f"s3://cube/source/{scene_id}.nc" if carbon else f"s3://cube/source/{scene_id}.tif"
    asset: dict[str, Any] = {
        "source_asset_id": f"asset-{scene_id}",
        "checksum": "a" * 64,
        "time_start": "2026-07-01T00:00:00Z",
        "time_end": "2026-07-01T01:00:00Z",
        "attributes": {"scene_id": scene_id},
    }
    if carbon:
        asset.update({"source_uri": uri, "source_kind": "raw", "source_format": "netcdf"})
    else:
        asset.update({"cog_uri": uri, "bbox": [100, 20, 101, 21], "crs": "EPSG:4326"})
    return DatasetInput.model_validate(
        {
            "dataset_id": dataset_id,
            "dataset_code": dataset_id.upper(),
            "dataset_title": dataset_id,
            "data_type": data_type,
            "assets": [asset],
            "bands": [
                {
                    "source_asset_id": f"asset-{scene_id}",
                    "band_code": "XCO2" if carbon else "B04",
                    "band_name": "XCO2" if carbon else "Red",
                    "band_type": "variable" if carbon else "spectral",
                    "display_order": 0,
                }
            ],
        }
    )


def _payload() -> dict[str, Any]:
    return {
        "partition_run_id": "partition-run-001",
        "source_batch_ids": ["load-001"],
        "datasets": [
            {
                "dataset_id": "dataset-optical",
                "scene_ids": ["scene-optical"],
                "band_unit_ids": ["band-scene-optical-b04"],
                "partition": {
                    "grid_type": "isea4h",
                    "requested_grid_level": 6,
                    "partition_method": "entity",
                    "cover_mode": "intersect",
                },
            },
            {
                "dataset_id": "dataset-carbon",
                "scene_ids": ["scene-carbon"],
                "band_unit_ids": ["band-scene-carbon-xco2"],
                "partition": {
                    "grid_type": "isea4h",
                    "requested_grid_level": 6,
                    "partition_method": "entity",
                    "max_observations": 50,
                },
            },
        ],
    }


class _Task:
    task_id = "partition-task-001"

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "status": "queued",
            "data_type": "mixed",
            "operation": "run",
        }


class _Workflow:
    def __init__(self) -> None:
        self.request = None
        self.retry = None
        self.cancelled = None
        self.submit_kwargs = {}

    def submit_mixed(self, request, **kwargs):
        self.request = request
        self.submit_kwargs = kwargs
        return _Task()

    def submit_strict(self, data_type, request, **kwargs):
        self.request = request
        self.submit_kwargs = kwargs
        return _Task()

    def retry_task(self, task_id, **kwargs):
        self.retry = (task_id, kwargs)
        return _Task()

    def force_cancel_task(self, task_id):
        self.cancelled = task_id
        return {"task_id": task_id, "status": "cancelled"}

    def get_task(self, _task_id):
        return _Task()


class _Repository:
    def __init__(self) -> None:
        self.bound = None
        self.run_request = None
        self.run_requested_by = None
        self.materialize_calls = 0
        self.fail_materialize = False
        self.existing_run = None
        self.merge_run = None
        self.in_progress_error = None
        self.failed_run = None
        self.drafts = {}
        self.reload_batch = None
        self.rebound = None
        self.quality_failed_bands = []
        self.quality_batch_kwargs = []

    def list_load_batches(self, **_kwargs):
        return [{"load_batch_id": "load-001", "batch_name": "Loader batch", "scene_count": 2}]

    def get_load_batch(self, load_batch_id):
        if load_batch_id != "load-001":
            return None
        return {"load_batch_id": load_batch_id, "batch_name": "Loader batch"}

    def list_load_batch_scenes(self, _load_batch_id, **_kwargs):
        return [
            {
                "scene_id": "scene-optical",
                "dataset_id": "dataset-optical",
                "dataset_code": "OPTICAL",
                "dataset_title": "Optical",
                "data_type": "optical",
            },
            {
                "scene_id": "scene-carbon",
                "dataset_id": "dataset-carbon",
                "dataset_code": "CARBON",
                "dataset_title": "Carbon",
                "data_type": "carbon",
                "product_type": "tansat",
                "source_uri": "s3://cube/source/scene-carbon.nc",
                "load_status": "succeeded",
            },
        ]

    def list_carbon_preview_sources(self, source_batch_ids, scene_ids):
        if tuple(source_batch_ids) != ("load-001",) or tuple(scene_ids) != ("scene-carbon",):
            return []
        return [{
            "load_batch_id": "load-001",
            "scene_id": "scene-carbon",
            "source_uri": "s3://cube/source/load-001/scene-carbon.nc",
            "product_type": "tansat",
        }]

    def materialize_partition_datasets(self, request):
        self.materialize_calls += 1
        if self.fail_materialize:
            raise ValueError("scenes are not linked to source_batch_ids: ['scene-carbon']")
        if len(request.datasets) == 1:
            selection = request.datasets[0]
            if selection.dataset_id == "dataset-optical":
                return (_dataset("dataset-optical", "optical", "scene-optical"),)
            return (_dataset("dataset-carbon", "carbon", "scene-carbon"),)
        return (
            _dataset("dataset-optical", "optical", "scene-optical"),
            _dataset("dataset-carbon", "carbon", "scene-carbon"),
        )

    def create_partition_draft(self, *, draft_id, draft_name, data_type, source_batch_ids, selection, created_by):
        draft = {
            "draft_id": draft_id, "draft_name": draft_name, "data_type": data_type, "source_load_batch_ids": list(source_batch_ids),
            "selection": selection, "status": "pending", "created_by": created_by,
        }
        self.drafts[draft_id] = draft
        return draft

    def list_partition_drafts(self, *, data_type=None, limit=100):
        return [draft for draft in self.drafts.values() if draft["status"] == "pending" and (data_type is None or draft["data_type"] == data_type)][:limit]

    def mark_partition_draft_submitted(self, draft_id, partition_run_id):
        draft = self.drafts.get(draft_id)
        if draft is None or draft["status"] != "pending":
            return None
        draft.update(status="submitted", submitted_partition_run_id=partition_run_id)
        return draft

    def create_dataset_reload_batch(self, **kwargs):
        self.reload_batch = kwargs
        return {
            "load_batch_id": kwargs["load_batch_id"], "batch_name": kwargs["batch_name"],
            "source_type": "dataset_reload", "status": "succeeded", "dataset_count": 1,
            "scene_count": len(kwargs["scene_ids"]),
        }

    def create_partition_run(self, request, *, requested_by="system"):
        self.run_request = request
        self.run_requested_by = requested_by
        if self.in_progress_error is not None:
            raise self.in_progress_error
        if self.existing_run is not None:
            return self.existing_run
        if self.merge_run is not None:
            return {**self.merge_run, "created": True, "merged": True}
        return {
            "partition_run_id": request.partition_run_id,
            "status": "pending",
            "created": True,
            "merged": False,
            "attempt_no": 1,
        }

    def bind_partition_task(self, partition_run_id, task_id):
        self.bound = (partition_run_id, task_id)

    def rebind_partition_task(self, source_task_id, task_id, **kwargs):
        self.rebound = (source_task_id, task_id, kwargs)
        return "partition-run-001"

    def update_partition_task(self, *_args, **_kwargs):
        return "partition-run-001"

    def fail_partition_run(self, partition_run_id, error_message):
        self.failed_run = (partition_run_id, error_message)

    def list_partition_quality_batches(self, **_kwargs):
        self.quality_batch_kwargs.append(_kwargs)
        return [{
            "partition_run_id": "partition-run-001", "band_count": 2, "quality_pass_count": 1,
            "datasets": [{"dataset_id": "dataset-optical", "dataset_code": "OPTICAL-001", "dataset_title": "光学数据集"}],
        }]

    def get_partition_quality_batch(self, partition_run_id):
        if partition_run_id != "partition-run-001":
            return None
        return {
            "partition_run_id": partition_run_id,
            "source_load_batch_ids": ["load-001", "load-002"],
            "summary": {"band_count": 2, "quality_pass_count": 1},
            "datasets": [{
                "dataset_id": "dataset-optical",
                "dataset_code": "OPTICAL-001",
                "dataset_title": "光学数据集",
                "scenes": [{"scene_id": "scene-optical", "bands": []}],
                "quality_runs": [{
                    "quality_run_id": "quality-run-001", "output_version": "output-001", "status": "pass",
                    "results_complete": True,
                    "items": [{"rule_code": "index_schema", "status": "pass", "finding_count": 0, "error_count": 0, "warning_count": 0}],
                }],
            }],
        }

    def list_partition_quality_targets(self, partition_run_id):
        return [{"dataset_id": "dataset-optical", "output_version": "output-001"}] if partition_run_id == "partition-run-001" else []

    def get_partition_run_task_id(self, partition_run_id):
        return "partition-task-001" if partition_run_id == "partition-run-001" else None

    def list_failed_quality_band_unit_ids(self, partition_run_id):
        return self.quality_failed_bands if partition_run_id == "partition-run-001" else []


@pytest.fixture
def api():
    repository = _Repository()
    workflow = _Workflow()
    app = FastAPI()

    @app.middleware("http")
    async def actor(request: Request, call_next):
        role = request.headers.get("x-test-role", "admin")
        request.state.actor = Actor(username=role, role=role)
        return await call_next(request)

    app.include_router(
        create_scene_partition_router(
            SceneDomainService(repository, workflow, quality_requester=lambda dataset_id, output_version, actor: {
                "dataset_id": dataset_id, "output_version": output_version, "requested_by": actor.username,
            })
        ),
        prefix="/v1",
    )
    return TestClient(app), repository, workflow


def test_load_batch_scenes_are_grouped_by_dataset(api) -> None:
    client, _, _ = api

    response = client.get("/v1/partition/load-batches/load-001/scenes")

    assert response.status_code == 200
    body = response.json()
    assert body["scene_count"] == 2
    assert [item["dataset_id"] for item in body["datasets"]] == ["dataset-optical", "dataset-carbon"]
    assert body["datasets"][0]["scenes"][0]["scene_id"] == "scene-optical"


def test_dataset_reload_load_batch_exposes_only_selected_bands(api) -> None:
    client, repository, _ = api
    repository.get_load_batch = lambda _load_batch_id: {
        "load_batch_id": "dataset-reload-001",
        "batch_name": "B04 重剖分",
        "attributes": {
            "reload_selection": {
                "datasets": [{
                    "dataset_id": "dataset-optical",
                    "band_unit_ids": ["band-scene-optical-b04"],
                }],
            },
        },
    }
    repository.list_load_batch_scenes = lambda *_args, **_kwargs: [{
        "scene_id": "scene-optical",
        "dataset_id": "dataset-optical",
        "dataset_code": "OPTICAL",
        "dataset_title": "Optical",
        "data_type": "optical",
        "bands": [
            {"band_unit_id": "band-scene-optical-b04", "band_code": "B04"},
            {"band_unit_id": "band-scene-optical-b08", "band_code": "B08"},
        ],
    }]

    response = client.get("/v1/partition/load-batches/dataset-reload-001/scenes")

    assert response.status_code == 200
    bands = response.json()["datasets"][0]["scenes"][0]["bands"]
    assert [band["band_unit_id"] for band in bands] == ["band-scene-optical-b04"]


def test_carbon_footprint_preview_reads_selected_source_scene(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    source_uris: list[str] = []

    def resolve_source(source_uri, *_args, **_kwargs):
        source_uris.append(source_uri)
        return str(source_path)

    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", resolve_source)
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda *_args, **_kwargs: [
            CarbonSatelliteObservation(
                satellite="TanSat", observation_id="obs-1", acq_time="2026-07-01T00:00:00Z",
                lon=100.5, lat=20.5, xco2=420.0,
                footprint=[[100.0, 20.0], [101.0, 20.0], [100.5, 21.0]], source_index=3,
            ),
            CarbonSatelliteObservation(
                satellite="TanSat", observation_id="obs-2", acq_time="2026-07-01T00:00:01Z",
                lon=100.75, lat=20.25, xco2=421.0, source_index=4,
            ),
        ],
    )

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"], "limit": 50,
    })

    assert response.status_code == 200
    assert source_uris == ["s3://cube/source/load-001/scene-carbon.nc"]
    assert response.json() == {
        "items": [{
            "scene_id": "scene-carbon", "source_batch_id": "load-001", "observation_id": "obs-1", "source_index": 3,
            "geometry": {"type": "Polygon", "coordinates": [[[100.0, 20.0], [101.0, 20.0], [100.5, 21.0], [100.0, 20.0]]]},
        }, {
            "scene_id": "scene-carbon", "source_batch_id": "load-001", "observation_id": "obs-2", "source_index": 4,
            "geometry": {"type": "Point", "coordinates": [100.75, 20.25]},
        }],
        "truncated": False,
        "unavailable_sources": [],
    }


def test_carbon_footprint_preview_skips_unavailable_source(api, monkeypatch) -> None:
    client, _, _ = api

    def missing_source(*_args, **_kwargs):
        raise FileNotFoundError("source object is missing")

    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", missing_source)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"], "limit": 50,
    })

    assert response.status_code == 200
    assert response.json() == {
        "items": [],
        "truncated": False,
        "unavailable_sources": [{
            "scene_id": "scene-carbon",
            "source_batch_id": "load-001",
            "reason": "source_not_found",
        }],
    }


def test_carbon_grid_preview_covers_observation_footprints(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda *_args, **_kwargs: [
            CarbonSatelliteObservation(
                satellite="TanSat", observation_id="obs-1", acq_time="2026-07-01T00:00:00Z",
                lon=100.5, lat=20.5, xco2=420.0,
                footprint=[[100.0, 20.0], [101.0, 20.0], [100.5, 21.0]], source_index=3,
            ),
        ],
    )

    response = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "isea4h", "requested_grid_level": 6,
    })

    assert response.status_code == 200
    body = response.json()
    assert body["items"][0]["geometry"]["type"] == "Polygon"
    assert body["cells"]
    assert body["cells"][0]["grid_type"] == "isea4h"
    assert body["cell_limit_reached"] is False


def _carbon_observation(index: int, *, footprint: list[list[float]] | None = None) -> CarbonSatelliteObservation:
    return CarbonSatelliteObservation(
        satellite="TanSat", observation_id=f"obs-{index}", acq_time="2026-07-01T00:00:00Z",
        lon=100.5 + index, lat=20.5, xco2=420.0 + index,
        footprint=footprint or [[100.0 + index, 20.0], [100.5 + index, 20.0], [100.25 + index, 20.5]],
        source_index=index,
    )


def test_carbon_footprint_preview_honors_sample_limit_and_reports_truncation(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    observations = [_carbon_observation(index) for index in range(3)]
    load_limits: list[int | None] = []

    def fake_load(_path, max_observations=None, product_type="xco2", *, source_uri):
        assert source_uri == "s3://cube/source/load-001/scene-carbon.nc"
        load_limits.append(max_observations)
        return observations[:max_observations] if max_observations is not None else observations

    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr("cube_web.services.scene_service.load_observations_from_file", fake_load)

    truncated = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"], "limit": 2,
    })
    exact = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"], "limit": 3,
    })

    assert truncated.status_code == 200
    assert [item["observation_id"] for item in truncated.json()["items"]] == ["obs-0", "obs-1"]
    assert truncated.json()["truncated"] is True
    assert exact.status_code == 200
    assert [item["observation_id"] for item in exact.json()["items"]] == ["obs-0", "obs-1", "obs-2"]
    assert exact.json()["truncated"] is False
    # One extra sample is requested only to distinguish an exact boundary.
    assert load_limits == [3, 4]


def test_carbon_preview_default_sample_limit_is_bounded(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    observations = [_carbon_observation(index) for index in range(3)]
    monkeypatch.setenv("CUBE_WEB_PREVIEW_MAX_SAMPLES", "2")
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda _path, max_observations=None, **_kwargs: observations[:max_observations],
    )

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
    })

    assert response.status_code == 200
    assert [item["observation_id"] for item in response.json()["items"]] == ["obs-0", "obs-1"]
    assert response.json()["truncated"] is True


def _patch_carbon_multi_source_preview(
    monkeypatch,
    tmp_path,
    repository,
    observations: dict[str, list[CarbonSatelliteObservation]],
) -> tuple[list[tuple[str, int | None]], list[str]]:
    for name in observations:
        (tmp_path / name).write_bytes(b"fixture")
    resolved: list[str] = []
    loaded: list[tuple[str, int | None]] = []

    def resolve(source_uri, *_args, **_kwargs):
        resolved.append(source_uri)
        return str(tmp_path / source_uri.rsplit("/", 1)[-1])

    def fake_load(path, max_observations=None, **_kwargs):
        loaded.append((path.name, max_observations))
        rows = observations[path.name]
        return rows[:max_observations] if max_observations is not None else rows

    repository.list_carbon_preview_sources = lambda *_args, **_kwargs: [
        {
            "load_batch_id": "load-001",
            "scene_id": f"scene-{name.removesuffix('.nc')}",
            "source_uri": f"s3://cube/source/{name}",
            "product_type": "tansat",
        }
        for name in observations
    ]
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", resolve)
    monkeypatch.setattr("cube_web.services.scene_service.load_observations_from_file", fake_load)
    return loaded, resolved


def test_carbon_preview_allocates_sample_budget_fairly_across_sources(api, monkeypatch, tmp_path) -> None:
    client, repository, _ = api
    observations = {
        "a.nc": [_carbon_observation(index) for index in range(2)],
        "b.nc": [_carbon_observation(2)],
        "c.nc": [_carbon_observation(3)],
    }
    loaded, resolved = _patch_carbon_multi_source_preview(monkeypatch, tmp_path, repository, observations)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"],
        "scene_ids": ["scene-a", "scene-b", "scene-c"],
        "limit": 2,
    })

    assert response.status_code == 200
    assert [item["observation_id"] for item in response.json()["items"]] == ["obs-0", "obs-2"]
    assert response.json()["truncated"] is True
    # Every source is probed at (tentative share + 1); the exhausted source
    # never lets an earlier source consume the whole budget.
    assert loaded == [("a.nc", 2), ("b.nc", 2), ("c.nc", 1)]
    assert resolved == ["s3://cube/source/a.nc", "s3://cube/source/b.nc", "s3://cube/source/c.nc"]


def test_carbon_preview_splits_budget_evenly_when_all_sources_have_data(api, monkeypatch, tmp_path) -> None:
    client, repository, _ = api
    observations = {
        name: [_carbon_observation(offset + index) for index in range(10)]
        for name, offset in (("a.nc", 0), ("b.nc", 10), ("c.nc", 20))
    }
    loaded, _ = _patch_carbon_multi_source_preview(monkeypatch, tmp_path, repository, observations)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"],
        "scene_ids": ["scene-a", "scene-b", "scene-c"],
        "limit": 12,
    })

    assert response.status_code == 200
    body = response.json()
    assert [item["scene_id"] for item in body["items"]] == (
        ["scene-a"] * 4 + ["scene-b"] * 4 + ["scene-c"] * 4
    )
    assert [item["observation_id"] for item in body["items"]] == (
        [f"obs-{index}" for index in range(4)]
        + [f"obs-{index}" for index in range(10, 14)]
        + [f"obs-{index}" for index in range(20, 24)]
    )
    assert body["truncated"] is True
    assert loaded == [("a.nc", 5), ("b.nc", 5), ("c.nc", 5)]


def test_carbon_preview_redistributes_unused_budget_to_remaining_sources(api, monkeypatch, tmp_path) -> None:
    client, repository, _ = api
    observations = {
        "a.nc": [_carbon_observation(index) for index in range(3)],
        "b.nc": [],
        "c.nc": [_carbon_observation(10 + index) for index in range(20)],
    }
    loaded, _ = _patch_carbon_multi_source_preview(monkeypatch, tmp_path, repository, observations)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"],
        "scene_ids": ["scene-a", "scene-b", "scene-c"],
        "limit": 12,
    })

    assert response.status_code == 200
    body = response.json()
    assert [item["scene_id"] for item in body["items"]] == ["scene-a"] * 3 + ["scene-c"] * 9
    assert [item["observation_id"] for item in body["items"]] == (
        ["obs-0", "obs-1", "obs-2"] + [f"obs-{index}" for index in range(10, 19)]
    )
    assert body["truncated"] is True
    # a.nc is exhausted at 3 and b.nc is empty, so c.nc is re-read only up to
    # its enlarged share + 1 (9 + 1); no source is read beyond budget + 1.
    assert loaded == [("a.nc", 5), ("b.nc", 5), ("c.nc", 5), ("c.nc", 10)]


def test_carbon_preview_all_sources_short_fills_everything_without_truncation(api, monkeypatch, tmp_path) -> None:
    client, repository, _ = api
    observations = {
        "a.nc": [_carbon_observation(index) for index in range(1)],
        "b.nc": [_carbon_observation(10 + index) for index in range(2)],
        "c.nc": [_carbon_observation(20 + index) for index in range(3)],
    }
    loaded, _ = _patch_carbon_multi_source_preview(monkeypatch, tmp_path, repository, observations)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"],
        "scene_ids": ["scene-a", "scene-b", "scene-c"],
        "limit": 12,
    })

    assert response.status_code == 200
    body = response.json()
    assert [item["scene_id"] for item in body["items"]] == ["scene-a"] + ["scene-b"] * 2 + ["scene-c"] * 3
    assert body["truncated"] is False
    assert loaded == [("a.nc", 5), ("b.nc", 5), ("c.nc", 5)]


def test_carbon_preview_zero_share_sources_are_probed_for_truncation(api, monkeypatch, tmp_path) -> None:
    client, repository, _ = api
    observations = {
        "a.nc": [_carbon_observation(index) for index in range(10)],
        "b.nc": [_carbon_observation(10 + index) for index in range(10)],
        "c.nc": [_carbon_observation(20 + index) for index in range(10)],
    }
    loaded, _ = _patch_carbon_multi_source_preview(monkeypatch, tmp_path, repository, observations)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"],
        "scene_ids": ["scene-a", "scene-b", "scene-c"],
        "limit": 2,
    })

    assert response.status_code == 200
    body = response.json()
    assert [item["scene_id"] for item in body["items"]] == ["scene-a", "scene-b"]
    assert body["truncated"] is True
    assert loaded == [("a.nc", 2), ("b.nc", 2), ("c.nc", 1)]


def test_carbon_preview_redistributes_budget_past_unavailable_source(api, monkeypatch, tmp_path) -> None:
    client, repository, _ = api
    observations = {
        "a.nc": [_carbon_observation(index) for index in range(10)],
        "b.nc": [_carbon_observation(10 + index) for index in range(20)],
        "c.nc": [_carbon_observation(30 + index) for index in range(20)],
    }
    loaded, _ = _patch_carbon_multi_source_preview(monkeypatch, tmp_path, repository, observations)

    missing_name = "a.nc"

    def resolve(source_uri, *_args, **_kwargs):
        if source_uri.endswith(f"/{missing_name}"):
            raise FileNotFoundError("source object is missing")
        return str(tmp_path / source_uri.rsplit("/", 1)[-1])

    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", resolve)

    response = client.post("/v1/partition/carbon/footprints", json={
        "source_batch_ids": ["load-001"],
        "scene_ids": ["scene-a", "scene-b", "scene-c"],
        "limit": 8,
    })

    assert response.status_code == 200
    body = response.json()
    assert [item["scene_id"] for item in body["items"]] == ["scene-b"] * 4 + ["scene-c"] * 4
    assert body["truncated"] is True
    assert body["unavailable_sources"] == [{
        "scene_id": "scene-a",
        "source_batch_id": "load-001",
        "reason": "source_not_found",
    }]
    assert loaded == [("b.nc", 4), ("c.nc", 3), ("b.nc", 5), ("c.nc", 5)]


def test_carbon_grid_preview_cell_limit_is_exact_and_not_silent(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    footprint = [[100.0, 20.0], [101.0, 20.0], [101.0, 21.0], [100.0, 21.0]]
    geometry = {"type": "Polygon", "coordinates": [footprint + [footprint[0]]]}
    direct_cells = CubeEncoderSDK().cover(
        grid_type="isea4h", requested_grid_level=6, cover_mode="intersect",
        boundary_type="polygon", geometry=geometry, bbox=None, crs="EPSG:4326",
    )
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda *_args, **_kwargs: [_carbon_observation(0, footprint=footprint)],
    )

    capped = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "isea4h", "requested_grid_level": 6, "max_cells": 2,
    })
    exact = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "isea4h", "requested_grid_level": 6, "max_cells": len(direct_cells),
    })

    assert len(direct_cells) == 4
    assert len(capped.json()["cells"]) == 2
    assert capped.json()["cell_limit_reached"] is True
    assert len(exact.json()["cells"]) == len(direct_cells)
    assert exact.json()["cell_limit_reached"] is False
    assert {cell["space_code"] for cell in exact.json()["cells"]} == {cell.space_code for cell in direct_cells}


def test_carbon_grid_preview_exact_boundary_does_not_flag_untruncated_duplicates(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    observations = [
        CarbonSatelliteObservation(
            satellite="TanSat", observation_id=f"point-{index}", acq_time="2026-07-01T00:00:00Z",
            lon=100.5 + 0.05 * index, lat=20.5, xco2=420.0, source_index=index,
        )
        for index in range(2)
    ]
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr("cube_web.services.scene_service.load_observations_from_file", lambda *_args, **_kwargs: observations)

    response = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "isea4h", "requested_grid_level": 6, "max_cells": 1,
    })

    assert response.status_code == 200
    assert len(response.json()["cells"]) == 1
    assert response.json()["cell_limit_reached"] is False


def test_carbon_grid_preview_caches_repeated_shapes(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    footprint = [[99.0, 19.0], [102.0, 19.0], [102.0, 22.0], [99.0, 22.0]]
    observations = [_carbon_observation(0, footprint=footprint), _carbon_observation(1, footprint=footprint)]
    cover_calls: list[dict] = []
    original_cover = CubeEncoderSDK.cover

    def counting_cover(self, **kwargs):
        cover_calls.append(kwargs)
        return original_cover(self, **kwargs)

    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr("cube_web.services.scene_service.load_observations_from_file", lambda *_args, **_kwargs: observations)
    monkeypatch.setattr(CubeEncoderSDK, "cover", counting_cover)

    response = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "isea4h", "requested_grid_level": 6,
    })

    assert response.status_code == 200
    assert len(response.json()["items"]) == 2
    assert len(response.json()["cells"]) == 16
    assert len(cover_calls) == 1


@pytest.mark.parametrize(
    ("grid_type", "grid_level", "footprint"),
    [
        ("geohash", 5, [[100.4, 20.4], [100.41, 20.4], [100.41, 20.41], [100.4, 20.41]]),
        ("isea4h", 6, [[100.4, 20.4], [100.6, 20.4], [100.6, 20.6], [100.4, 20.6]]),
        ("mgrs", 3, [[100.4, 20.4], [100.401, 20.4], [100.401, 20.401], [100.4, 20.401]]),
    ],
)
def test_carbon_grid_preview_matches_direct_cover_for_all_grid_types(
    api, monkeypatch, tmp_path, grid_type, grid_level, footprint,
) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    geometry = {"type": "Polygon", "coordinates": [footprint + [footprint[0]]]}
    expected = CubeEncoderSDK().cover(
        grid_type=grid_type, requested_grid_level=grid_level, cover_mode="intersect",
        boundary_type="polygon", geometry=geometry, bbox=None, crs="EPSG:4326",
    )
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda *_args, **_kwargs: [_carbon_observation(0, footprint=footprint)],
    )

    response = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": grid_type, "requested_grid_level": grid_level,
    })

    assert response.status_code == 200
    assert {cell["space_code"] for cell in response.json()["cells"]} == {cell.space_code for cell in expected}
    assert response.json()["cell_limit_reached"] is False


def test_carbon_grid_preview_tiled_large_footprint_stays_exact(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    footprint = [[100.0, 20.0], [101.0, 20.0], [101.0, 21.0], [100.0, 21.0]]
    geometry = {"type": "Polygon", "coordinates": [footprint + [footprint[0]]]}
    expected = CubeEncoderSDK().cover(
        grid_type="geohash", requested_grid_level=5, cover_mode="intersect",
        boundary_type="polygon", geometry=geometry, bbox=None, crs="EPSG:4326",
    )
    assert len(expected) > 512
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda *_args, **_kwargs: [_carbon_observation(0, footprint=footprint)],
    )

    response = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "geohash", "requested_grid_level": 5,
    })

    assert response.status_code == 200
    assert len(response.json()["cells"]) == len(expected)
    assert {cell["space_code"] for cell in response.json()["cells"]} == {cell.space_code for cell in expected}
    assert response.json()["cell_limit_reached"] is False


def test_carbon_grid_preview_near_peak_limit_is_bounded_and_explicit_across_requests(
    api, monkeypatch, tmp_path,
) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    monkeypatch.delenv("CUBE_WEB_PREVIEW_MAX_CELLS", raising=False)
    footprint = [[0.0, 0.0], [40.0, 0.0], [40.0, 40.0], [0.0, 40.0]]
    observations = [_carbon_observation(index, footprint=footprint) for index in range(2)]
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda _path, max_observations=None, **_kwargs: (
            observations[:max_observations] if max_observations is not None else observations
        ),
    )

    import time
    import tracemalloc

    peaks: list[int] = []
    bodies: list[dict] = []
    for _ in range(2):
        tracemalloc.start()
        started = time.perf_counter()
        response = client.post("/v1/partition/carbon/grid-preview", json={
            "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
            "grid_type": "geohash", "requested_grid_level": 4, "limit": 1,
        })
        elapsed = time.perf_counter() - started
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert response.status_code == 200
        assert elapsed < 30.0
        body = response.json()
        peaks.append(peak)
        bodies.append(body)
        assert len(body["items"]) == 1
        assert body["truncated"] is True  # sample limit is explicit
        assert len(body["cells"]) == 10_000
        assert body["cell_limit_reached"] is True  # cell limit is explicit

    assert {cell["space_code"] for cell in bodies[0]["cells"]} == {
        cell["space_code"] for cell in bodies[1]["cells"]
    }
    assert peaks[1] <= peaks[0] * 1.5 + 8 * 1024 * 1024
    assert max(peaks) < 128 * 1024 * 1024


def test_carbon_grid_preview_interior_fast_path_matches_cover(api, monkeypatch, tmp_path) -> None:
    client, _, _ = api
    source_path = tmp_path / "tansat.nc"
    source_path.write_bytes(b"fixture")
    footprint = [[100.4, 20.4], [100.6, 20.4], [100.6, 20.6], [100.4, 20.6]]
    geometry = {"type": "Polygon", "coordinates": [footprint + [footprint[0]]]}
    expected_cells = CubeEncoderSDK().cover(
        grid_type="isea4h", requested_grid_level=6, cover_mode="intersect",
        boundary_type="polygon", geometry=geometry, bbox=None, crs="EPSG:4326",
    )
    assert len(expected_cells) == 1
    expected = expected_cells[0].model_dump(mode="json")
    monkeypatch.setattr("cube_web.services.scene_service.resolve_asset_source_path", lambda *_args, **_kwargs: str(source_path))
    monkeypatch.setattr(
        "cube_web.services.scene_service.load_observations_from_file",
        lambda *_args, **_kwargs: [_carbon_observation(0, footprint=footprint)],
    )

    def fail_cover(*_args, **_kwargs):
        raise AssertionError("interior footprint should not call cover")

    monkeypatch.setattr(CubeEncoderSDK, "cover", fail_cover)

    response = client.post("/v1/partition/carbon/grid-preview", json={
        "source_batch_ids": ["load-001"], "scene_ids": ["scene-carbon"],
        "grid_type": "isea4h", "requested_grid_level": 6,
    })

    assert response.status_code == 200
    assert response.json()["cells"] == [expected]
    assert response.json()["cell_limit_reached"] is False


def test_scene_partition_run_uses_distinct_run_and_source_batch_ids(api) -> None:
    client, repository, workflow = api
    payload = _payload()
    payload["worker_container_limit"] = 2

    response = client.post("/v1/partition/runs", json=payload)

    assert response.status_code == 202
    assert response.json() == {
        "partition_run_id": "partition-run-001",
        "source_batch_ids": ["load-001"],
        "task_id": "partition-task-001",
        "status": "queued",
        "data_type": "mixed",
        "operation": "run",
        "merged": False,
        "attempt_no": 1,
    }
    assert repository.run_requested_by == "admin"
    assert workflow.request.batch_id == "partition-run-001"
    assert "load-001" not in workflow.request.batch_id
    assert repository.bound == ("partition-run-001", "partition-task-001")
    assert repository.run_request.datasets[0].band_unit_ids == ("band-scene-optical-b04",)
    assert [dataset.dataset_id for dataset in workflow.request.datasets] == ["dataset-optical", "dataset-carbon"]
    assert workflow.request.datasets[0].partition.partition_method == "entity"
    assert workflow.request.datasets[1].partition.grid_type == "isea4h"
    assert workflow.request.datasets[1].partition.partition_method == "logical"
    assert workflow.request.partition_method == "entity"
    assert workflow.request.worker_container_limit == 2


def test_build_partition_execution_request_canonicalizes_legacy_carbon_first() -> None:
    request = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "partition-run-carbon-first",
        "source_batch_ids": ["load-001"],
        "datasets": [
            {
                "dataset_id": "dataset-carbon",
                "scene_ids": ["scene-carbon"],
                "partition": {"grid_type": "isea4h", "requested_grid_level": 6, "partition_method": "entity"},
            },
            {
                "dataset_id": "dataset-optical",
                "scene_ids": ["scene-optical"],
                "partition": {"grid_type": "isea4h", "requested_grid_level": 6, "partition_method": "entity"},
            },
        ],
    })
    datasets = (
        _dataset("dataset-carbon", "carbon", "scene-carbon"),
        _dataset("dataset-optical", "optical", "scene-optical"),
    )

    strict = build_partition_execution_request(request, datasets)

    assert strict.grid_type == "isea4h"
    assert strict.partition_method == "logical"
    assert [dataset.partition.partition_method for dataset in strict.datasets] == ["logical", "entity"]
    assert strict.datasets[1].partition.grid_type == "isea4h"


def test_scene_partition_run_requires_admin(api) -> None:
    client, repository, workflow = api

    response = client.post("/v1/partition/runs", json=_payload(), headers={"x-test-role": "user"})

    assert response.status_code == 403
    assert repository.run_request is None
    assert workflow.request is None


def test_scene_partition_run_rejects_scene_outside_selected_load_batches(api) -> None:
    client, repository, _ = api
    repository.fail_materialize = True

    response = client.post("/v1/partition/runs", json=_payload())

    assert response.status_code == 422
    assert "not linked to source_batch_ids" in response.json()["detail"]
    assert repository.run_request is not None
    assert repository.failed_run[0] == "partition-run-001"


def test_scene_partition_run_replay_returns_original_task_without_resubmit(api) -> None:
    client, repository, workflow = api
    repository.existing_run = {
        "partition_run_id": "partition-run-001",
        "status": "queued",
        "created": False,
        "attempt_no": 1,
        "attributes": {"task_id": "partition-task-existing"},
    }

    response = client.post("/v1/partition/runs", json=_payload())

    assert response.status_code == 202
    assert response.json()["task_id"] == "partition-task-existing"
    assert response.json()["merged"] is False
    assert response.json()["attempt_no"] == 1
    assert workflow.request is None
    assert repository.bound is None
    assert repository.materialize_calls == 0


def test_scene_partition_run_merges_repeat_submission_into_open_record(api) -> None:
    client, repository, workflow = api
    repository.merge_run = {
        "partition_run_id": "partition-run-open",
        "status": "queued",
        "attempt_no": 2,
        "submission_count": 2,
        "attributes": {"task_id": "partition-task-previous"},
    }

    response = client.post("/v1/partition/runs", json=_payload())

    assert response.status_code == 202
    body = response.json()
    assert body["partition_run_id"] == "partition-run-open"
    assert body["merged"] is True
    assert body["attempt_no"] == 2
    assert repository.bound == ("partition-run-open", "partition-task-001")
    assert workflow.submit_kwargs == {"resubmit": True}
    assert workflow.request.batch_id == "partition-run-open"


def test_scene_partition_run_rejects_a_target_with_an_in_progress_record(api) -> None:
    client, repository, workflow = api
    repository.in_progress_error = PartitionRunInProgressError("partition-run-open", "running")

    response = client.post("/v1/partition/runs", json=_payload())

    assert response.status_code == 409
    assert response.json()["detail"] == {
        "code": "partition_run_in_progress",
        "message": "同一剖分目标已有进行中的任务，请等待完成、取消或重试该记录",
        "partition_run_id": "partition-run-open",
        "status": "running",
    }
    assert workflow.request is None
    assert repository.bound is None


def test_partition_quality_is_grouped_by_partition_run_and_can_start_dataset_quality(api) -> None:
    client, repository, _ = api

    listed = client.get("/v1/partition/runs")
    filtered = client.get(
        "/v1/partition/runs?keyword=dataset-optical&data_type=optical&status=completed"
        "&created_from=2026-08-01&created_to=2026-08-24&page=2&page_size=10"
    )
    detail = client.get("/v1/partition/runs/partition-run-001/quality")
    submitted = client.post("/v1/partition/runs/partition-run-001/quality")

    assert listed.status_code == 200
    assert listed.json()["items"][0]["partition_run_id"] == "partition-run-001"
    assert listed.json()["items"][0]["datasets"][0] == {
        "dataset_id": "dataset-optical", "dataset_code": "OPTICAL-001", "dataset_title": "光学数据集",
    }
    assert filtered.status_code == 200
    assert filtered.json()["page"] == 2
    assert filtered.json()["page_size"] == 10
    assert repository.quality_batch_kwargs[-1] == {
        "keyword": "dataset-optical",
        "data_type": "optical",
        "status": "completed",
        "created_from": date(2026, 8, 1),
        "created_to": date(2026, 8, 24),
        "page": 2,
        "page_size": 10,
    }
    assert detail.json()["source_load_batch_ids"] == ["load-001", "load-002"]
    assert detail.json()["datasets"][0]["dataset_title"] == "光学数据集"
    assert detail.json()["datasets"][0]["scenes"][0]["scene_id"] == "scene-optical"
    assert detail.json()["datasets"][0]["quality_runs"][0]["items"][0]["rule_code"] == "index_schema"
    assert submitted.status_code == 202
    assert submitted.json()["quality_runs"] == [{
        "dataset_id": "dataset-optical", "output_version": "output-001", "requested_by": "admin",
    }]


def test_partition_run_can_be_force_cancelled_from_its_detail(api) -> None:
    client, _, workflow = api

    response = client.post("/v1/partition/runs/partition-run-001/cancel")

    assert response.status_code == 200
    assert response.json() == {
        "partition_run_id": "partition-run-001",
        "task_id": "partition-task-001",
        "status": "cancelled",
    }
    assert workflow.cancelled == "partition-task-001"


def test_partition_quality_repository_filters_creation_dates_inclusive() -> None:
    statements = []

    class Cursor:
        def __init__(self):
            self.description = []
            self.current_sql = ""

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            self.current_sql = sql
            statements.append((sql, params))
            if "COUNT(*)" in sql:
                self.description = [("total",)]
            else:
                self.description = [("partition_run_id",)]

        def fetchall(self):
            return [(1,)] if "COUNT(*)" in self.current_sql else [("partition-run-001",)]

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

    result = OpenGaussSceneRepository(None, connection_factory=Connection).list_partition_quality_batches(
        created_from=date(2026, 8, 1),
        created_to=date(2026, 8, 24),
    )

    list_sql, list_params = statements[0]
    count_sql, count_params = statements[1]
    assert "pr.created_at >= %s::date" in list_sql
    assert "pr.created_at < (%s::date + INTERVAL '1 day')" in list_sql
    assert list_params[:2] == (date(2026, 8, 1), date(2026, 8, 24))
    assert count_params == (date(2026, 8, 1), date(2026, 8, 24))
    assert result["total"] == 1


def test_partition_quality_detail_keeps_historical_output_quality_results() -> None:
    statements = []
    run_id = "partition-run-history"
    output_version = "output-history"

    class Cursor:
        def __init__(self):
            self.current_sql = ""
            self.description = []
            self.rows = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            self.current_sql = sql
            statements.append((sql, params))
            if "SELECT pr.partition_run_id, pr.status" in sql:
                self._set_rows({
                    "partition_run_id": run_id,
                    "status": "completed",
                    "source_load_batch_ids": "[]",
                    "source_load_batch_names": "[]",
                    "error_message": None,
                    "created_at": datetime(2026, 8, 24, tzinfo=timezone.utc),
                    "started_at": None,
                    "completed_at": None,
                })
            elif "SELECT prs.dataset_id" in sql:
                self._set_rows({
                    "dataset_id": "dataset-history",
                    "dataset_code": "DATASET-HISTORY",
                    "dataset_title": "历史输出数据集",
                    "data_type": "optical",
                    "product_type": "surface_reflectance",
                    "scene_id": "scene-history",
                    "scene_key": "SCENE-HISTORY",
                    "acquisition_time": None,
                    "source_load_batch_id": "load-history",
                    "source_load_batch_name": "历史载入",
                    "band_unit_id": "band-history",
                    "band_code": "B04",
                    "band_name": "Red",
                    "band_type": "spectral",
                    "unit": None,
                    "display_order": 1,
                    "grid_type": "geohash",
                    "grid_level": 5,
                    "partition_status": "completed",
                    "quality_status": "pass",
                    "ingest_status": "pending",
                    "output_version": output_version,
                    "attempt_no": 1,
                    "error_message": None,
                })
            elif "WITH targets AS" in sql:
                self._set_rows({
                    "quality_run_id": "quality-run-history",
                    "dataset_id": "dataset-history",
                    "output_version": output_version,
                    "quality_status": "pass",
                    "result_complete": True,
                    "execution_error": None,
                    "started_at": datetime(2026, 8, 24, 1, tzinfo=timezone.utc),
                    "completed_at": datetime(2026, 8, 24, 1, 1, tzinfo=timezone.utc),
                    "checked_grid_count": 10,
                    "error_logs": "[]",
                    "rule_code": "index_schema",
                    "rule_status": "pass",
                    "finding_count": 0,
                    "error_count": 0,
                    "warning_count": 0,
                    "rule_execution_error": None,
                })
            elif "SELECT task_id, status, operation" in sql:
                self._set_rows({}, rows=[])
            elif "SELECT count(*) AS total" in sql:
                self._set_rows({"total": 1, "completed": 0})
            elif "SELECT max(completed_at) AS completed_at" in sql:
                self._set_rows({}, rows=[])

        def _set_rows(self, row, *, rows=None):
            self.description = [(key,) for key in row]
            self.rows = list(rows if rows is not None else [tuple(row.values())])

        def fetchone(self):
            return self.rows[0] if self.rows else None

        def fetchall(self):
            return self.rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

    detail = OpenGaussSceneRepository(None, connection_factory=Connection).get_partition_quality_batch(run_id)

    quality_run = detail["datasets"][0]["quality_runs"][0]
    assert quality_run["quality_run_id"] == "quality-run-history"
    assert quality_run["items"][0]["rule_code"] == "index_schema"
    quality_sql = next(sql for sql, _ in statements if "WITH targets AS" in sql)
    assert "JOIN LATERAL" in quality_sql
    assert "d.current_output_version" not in quality_sql


def test_partition_batch_timing_finishes_only_after_all_ingest_units_complete() -> None:
    timing = _partition_batch_timing(
        [{
            "status": "succeeded",
            "runner_result": {
                "datasets": [{
                    "timings": {
                        "partition": {
                            "scope": "partition_to_ingest",
                            "started_at": "2026-08-25T10:00:03Z",
                        },
                        "workers": [{"scope": "raster_worker", "started_at": "2026-08-25T10:00:03Z"}],
                    },
                }],
            },
        }],
        ingest_total=2,
        ingest_completed=2,
        ingest_completed_at=datetime(2026, 8, 25, 10, 0, 13, tzinfo=timezone.utc),
    )

    assert timing is not None
    assert timing["started_at"] == "2026-08-25T10:00:03Z"
    assert timing["elapsed_sec"] == 10.0


def test_partition_execution_timing_excludes_quality_and_ingest_waits() -> None:
    timing = _partition_execution_timing([{
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "timings": {
                    "workflow": {
                        "scope": "workflow_dataset",
                        "started_at": "2026-08-25T10:00:01Z",
                        "finished_at": "2026-08-25T10:00:06.906950Z",
                        "elapsed_sec": 5.90695,
                    },
                },
            }],
        },
    }])

    assert timing is not None
    assert timing["scope"] == "partition_execution"
    assert timing["elapsed_sec"] == 5.90695


def test_partition_compute_and_write_timings_are_separated() -> None:
    timing_records = {
        "datasets": [{
            "timings": {
                "driver": {
                    "scope": "logical_batch_driver",
                    "started_at": "2026-08-25T10:00:01Z",
                    "finished_at": "2026-08-25T10:00:03.250000Z",
                    "elapsed_sec": 2.25,
                },
                "workflow": {
                    "scope": "workflow_dataset",
                    "started_at": "2026-08-25T10:00:00Z",
                    "finished_at": "2026-08-25T10:00:20Z",
                    "elapsed_sec": 20.0,
                    "phases": {
                        "opengauss.start_output": {"elapsed_sec": 0.01, "count": 1},
                        "opengauss.record_output_chunks": {"elapsed_sec": 0.1, "count": 1},
                        "opengauss.verify_output_chunks": {"elapsed_sec": 0.2, "count": 1},
                        "opengauss.promote_logical_staging": {"elapsed_sec": 16.3, "count": 1},
                        "opengauss.complete_output": {"elapsed_sec": 0.3, "count": 1},
                    },
                },
            },
        }]}
    attempts = [{"status": "succeeded", "runner_result": timing_records}]

    compute = _partition_compute_timing(attempts)
    write = _partition_write_timing(attempts)

    assert compute is not None
    assert compute["scope"] == "partition_compute"
    assert compute["elapsed_sec"] == 2.25
    assert write is not None
    assert write["scope"] == "partition_write"
    assert write["elapsed_sec"] == 16.9
    assert "opengauss.start_output" not in write["phases"]
    assert write["phases"]["opengauss.promote_logical_staging"]["elapsed_sec"] == 16.3


def test_partition_worker_timing_uses_first_start_and_last_finish() -> None:
    timing = _partition_worker_timing([{
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "timings": {
                    "driver": {
                        "scope": "raster_batch_driver",
                        "started_at": "2026-08-25T10:00:00Z",
                        "finished_at": "2026-08-25T10:00:10Z",
                        "elapsed_sec": 10.0,
                    },
                    "units": [{
                        "workers": [
                            {
                                "scope": "raster_worker",
                                "started_at": "2026-08-25T10:00:01Z",
                                "finished_at": "2026-08-25T10:00:04Z",
                                "elapsed_sec": 3.0,
                            },
                            {
                                "scope": "raster_worker",
                                "started_at": "2026-08-25T10:00:02Z",
                                "finished_at": "2026-08-25T10:00:06Z",
                                "elapsed_sec": 4.0,
                            },
                        ],
                    }],
                    "workers": [{
                        "scope": "raster_worker",
                        "started_at": "2026-08-25T10:00:03Z",
                        "finished_at": "2026-08-25T10:00:05Z",
                        "elapsed_sec": 2.0,
                    }],
                },
            }],
        },
    }])

    assert timing is not None
    assert timing["scope"] == "partition_workers"
    assert timing["started_at"] == "2026-08-25T10:00:01Z"
    assert timing["finished_at"] == "2026-08-25T10:00:06Z"
    assert timing["elapsed_sec"] == 5.0
    assert timing["worker_count"] == 3
    assert timing["attributes"]["worker_scopes"] == ["raster_worker"]


def _method_worker(
    scope: str,
    started_at: str,
    finished_at: str,
    method: str,
    hostname: str,
    intervals: list[list[str]] | None = None,
) -> dict:
    attributes = {"partition_method": method, "worker_hostname": hostname}
    if intervals is not None:
        attributes["entity_compute_intervals"] = intervals
    return {
        "scope": scope,
        "started_at": started_at,
        "finished_at": finished_at,
        "elapsed_sec": 1.0,
        "attributes": attributes,
    }


def _entity_batch_driver(task_count: int) -> dict:
    return {
        "scope": "raster_batch_driver",
        "started_at": "2026-08-25T10:00:00Z",
        "finished_at": "2026-08-25T10:01:00Z",
        "elapsed_sec": 60.0,
        "attributes": {"partition_method": "entity"},
        "counters": {"ray_task_completed_count": task_count},
    }


def _entity_unit_timing(
    index: int,
    count: int,
    intervals: list[list[str]],
    *,
    hostname: str = "entity-host",
    include_index: bool = True,
) -> dict:
    attributes: dict[str, Any] = {"partition_method": "entity"}
    if include_index:
        attributes.update({"batch_unit_index": index, "batch_unit_count": count})
    worker = _method_worker(
        "raster_worker",
        "2026-08-25T10:00:00Z",
        "2026-08-25T10:01:00Z",
        "entity",
        f"{hostname}-{index}",
        intervals,
    )
    return {
        "driver": {
            "scope": "raster_driver",
            "started_at": "2026-08-25T10:00:00Z",
            "finished_at": "2026-08-25T10:01:00Z",
            "elapsed_sec": 60.0,
            "attributes": attributes,
        },
        "workers": [worker],
    }


def test_partition_method_timings_split_mixed_routes_without_gap() -> None:
    logical_driver = {
        "scope": "logical_batch_driver",
        "started_at": "2026-08-25T10:00:00Z",
        "finished_at": "2026-08-25T10:00:09Z",
        "elapsed_sec": 1.5,
        "attributes": {
            "partition_method": "logical",
            "in_flight_peak": 2,
            "in_flight_budget": 4,
        },
        "counters": {"ray_task_completed_count": 3, "ray_task_submit_count": 5},
    }
    entity_driver = {
        "scope": "raster_batch_driver",
        "started_at": "2026-08-25T11:00:00Z",
        "finished_at": "2026-08-25T11:00:10Z",
        "elapsed_sec": 7.25,
        "attributes": {
            "partition_method": "entity",
            "in_flight_peak": 5,
            "in_flight_budget": 6,
        },
        "counters": {"ray_task_completed_count": 8, "ray_task_submit_count": 9},
    }
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "timings": {
                "workflow": {
                    "scope": "workflow_dataset",
                    "started_at": "2026-08-25T09:59:59Z",
                    "finished_at": "2026-08-25T11:10:00Z",
                    "elapsed_sec": 4201.0,
                },
                "driver": {
                    "scope": "ray_job_driver",
                    "started_at": "2026-08-25T09:59:58Z",
                    "finished_at": "2026-08-25T11:10:01Z",
                    "elapsed_sec": 4203.0,
                },
                "units": [
                    {
                        "driver": logical_driver,
                        "workers": [
                            _method_worker(
                                "logical_worker",
                                "2026-08-25T10:00:00.500000Z",
                                "2026-08-25T10:00:01Z",
                                "logical",
                                "logical-host-a",
                            ),
                            _method_worker(
                                "logical_worker",
                                "2026-08-25T10:00:01.200000Z",
                                "2026-08-25T10:00:02Z",
                                "logical",
                                "logical-host-b",
                            ),
                        ],
                    },
                    {
                        "driver": entity_driver,
                        "workers": [
                            _method_worker(
                                "raster_worker",
                                "2026-08-25T11:00:00.200000Z",
                                "2026-08-25T11:00:02Z",
                                "entity",
                                "entity-host-a",
                                [["2026-08-25T11:00:00.200000Z", "2026-08-25T11:00:01.200000Z"]],
                            ),
                            _method_worker(
                                "raster_worker",
                                "2026-08-25T11:00:03Z",
                                "2026-08-25T11:00:03.800000Z",
                                "entity",
                                "entity-host-b",
                                [["2026-08-25T11:00:03.000000Z", "2026-08-25T11:00:03.500000Z"]],
                            ),
                        ],
                    },
                ],
                "public": [
                    {
                        "scope": "source_preflight",
                        "started_at": "2026-08-25T09:59:58Z",
                        "finished_at": "2026-08-25T09:59:59Z",
                        "elapsed_sec": 1.0,
                    },
                    {
                        "scope": "carbon_driver",
                        "started_at": "2026-08-25T12:00:00Z",
                        "finished_at": "2026-08-25T12:01:00Z",
                        "elapsed_sec": 60.0,
                    },
                    {
                        "scope": "carbon_worker",
                        "started_at": "2026-08-25T12:00:01Z",
                        "finished_at": "2026-08-25T12:00:02Z",
                        "elapsed_sec": 1.0,
                    },
                ],
            },
        },
    }

    timing = _partition_method_timings([attempt])

    logical = timing["logical"]
    entity = timing["entity"]
    assert logical is not None and entity is not None
    assert logical["partition_method"] == "logical"
    assert logical["batch_scope"] == "mixed_method_batch"
    assert logical["elapsed_sec"] is None
    assert logical["basis"] == "driver_compute_diagnostic"
    assert logical["start_condition"] is None
    assert logical["end_condition"] is None
    assert logical["driver_elapsed_sec"] == 1.5
    assert logical["driver_scopes"] == ["logical_batch_driver"]
    assert logical["driver_count"] == 1
    assert logical["started_at"] is None and logical["finished_at"] is None
    assert logical["driver_started_at"] == "2026-08-25T10:00:00Z"
    assert logical["driver_finished_at"] == "2026-08-25T10:00:09Z"
    assert logical["worker_started_at"] == "2026-08-25T10:00:00.500000Z"
    assert logical["worker_finished_at"] == "2026-08-25T10:00:02Z"
    assert logical["worker_elapsed_sec"] == 1.5
    assert logical["worker_count"] == 2
    assert logical["task_count"] == 3
    assert logical["in_flight_peak"] == 2
    assert logical["in_flight_budget"] == 4
    assert entity["partition_method"] == "entity"
    assert entity["batch_scope"] == "mixed_method_batch"
    assert entity["elapsed_sec"] is None
    assert entity["basis"] == "entity_compute_union"
    assert entity["start_condition"] == "first_entity_compute_started"
    assert entity["end_condition"] == "last_entity_compute_finished"
    assert entity["driver_elapsed_sec"] == 7.25
    assert entity["driver_scopes"] == ["raster_batch_driver"]
    assert entity["worker_elapsed_sec"] == 3.6
    assert entity["worker_count"] == 2
    assert entity["task_count"] == 8
    assert entity["in_flight_peak"] == 5
    assert entity["in_flight_budget"] == 6
    assert entity["worker_started_at"] == "2026-08-25T11:00:00.200000Z"
    assert entity["worker_finished_at"] == "2026-08-25T11:00:03.800000Z"


def test_partition_method_timings_deduplicates_attached_records_and_prefers_batch_driver() -> None:
    batch_driver = {
        "scope": "logical_batch_driver",
        "started_at": "2026-08-25T10:00:00Z",
        "finished_at": "2026-08-25T10:00:02Z",
        "elapsed_sec": 2.0,
        "attributes": {"partition_method": "logical", "in_flight_peak": 4, "in_flight_budget": 8},
        "counters": {"ray_task_completed_count": 4},
    }
    individual_driver = {
        "scope": "logical_driver",
        "started_at": "2026-08-25T10:00:00Z",
        "finished_at": "2026-08-25T10:00:20Z",
        "elapsed_sec": 20.0,
        "attributes": {"partition_method": "logical"},
    }
    worker = _method_worker(
        "logical_worker",
        "2026-08-25T10:00:00.250000Z",
        "2026-08-25T10:00:01.750000Z",
        "logical",
        "logical-host",
    )
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [
                {
                    "timings": {
                        "driver": deepcopy(batch_driver),
                        "workers": [deepcopy(worker)],
                    },
                },
                {
                    "timings": {
                        "driver": deepcopy(individual_driver),
                        "units": [
                            {
                                "driver": deepcopy(batch_driver),
                                "workers": [deepcopy(worker), deepcopy(worker)],
                            },
                        ],
                        "workers": [deepcopy(worker), deepcopy(worker), deepcopy(worker)],
                    },
                },
            ],
        },
    }

    timing = _partition_method_timings([attempt])

    logical = timing["logical"]
    assert logical is not None
    assert logical["elapsed_sec"] is None
    assert logical["driver_elapsed_sec"] == 2.0
    assert logical["driver_scopes"] == ["logical_batch_driver"]
    assert logical["driver_count"] == 1
    assert logical["worker_count"] == 1
    assert logical["task_count"] == 4
    assert logical["in_flight_peak"] == 4
    assert logical["in_flight_budget"] == 8
    assert timing["entity"] is None


def test_partition_method_timings_fall_back_to_individual_drivers_without_gaps() -> None:
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "timings": {
                "units": [
                    {
                        "driver": {
                            "scope": "raster_driver",
                            "started_at": "2026-08-25T10:00:00Z",
                            "finished_at": "2026-08-25T10:00:01Z",
                            "elapsed_sec": 1.0,
                            "attributes": {"partition_method": "entity"},
                        },
                        "workers": [_method_worker(
                            "raster_worker",
                            "2026-08-25T10:00:00.100000Z",
                            "2026-08-25T10:00:00.900000Z",
                            "entity",
                            "entity-host-a",
                        )],
                    },
                    {
                        "driver": {
                            "scope": "raster_driver",
                            "started_at": "2026-08-25T12:00:00Z",
                            "finished_at": "2026-08-25T12:00:02.500000Z",
                            "elapsed_sec": 2.5,
                            "attributes": {"partition_method": "entity"},
                        },
                        "workers": [_method_worker(
                            "raster_worker",
                            "2026-08-25T12:00:00.200000Z",
                            "2026-08-25T12:00:02Z",
                            "entity",
                            "entity-host-b",
                        )],
                    },
                ],
            },
        },
    }

    timing = _partition_method_timings([attempt])

    entity = timing["entity"]
    assert entity is not None
    assert entity["elapsed_sec"] is None
    assert entity["basis"] == "entity_compute_union"
    assert entity["driver_elapsed_sec"] == 3.5
    assert entity["driver_scopes"] == ["raster_driver"]
    assert entity["driver_count"] == 2
    assert entity["started_at"] is None and entity["finished_at"] is None
    assert entity["driver_started_at"] == "2026-08-25T10:00:00Z"
    assert entity["driver_finished_at"] == "2026-08-25T12:00:02.500000Z"
    assert entity["worker_count"] == 2
    assert entity["task_count"] == 2
    assert entity["in_flight_peak"] is None
    assert entity["in_flight_budget"] is None
    assert timing["logical"] is None


def test_partition_method_timings_handles_missing_duration_and_empty_data() -> None:
    assert _partition_method_timings([]) == {"logical": None, "entity": None}
    assert _partition_method_timings([{"status": "failed", "runner_result": {}}]) == {
        "logical": None,
        "entity": None,
    }

    missing_duration = {
        "status": "succeeded",
        "runner_result": {
            "timings": {
                "driver": {
                    "scope": "raster_batch_driver",
                    "started_at": "2026-08-25T10:00:00Z",
                    "finished_at": "2026-08-25T10:00:05Z",
                    "attributes": {"partition_method": "entity"},
                },
                "workers": [
                    {
                        "scope": "raster_worker",
                        "attributes": {"partition_method": "entity"},
                    },
                ],
            },
        },
    }

    timing = _partition_method_timings([missing_duration])

    entity = timing["entity"]
    assert entity is not None
    assert entity["elapsed_sec"] is None
    assert entity["driver_elapsed_sec"] is None
    assert entity["started_at"] is None and entity["finished_at"] is None
    assert entity["driver_started_at"] == "2026-08-25T10:00:00Z"
    assert entity["driver_finished_at"] == "2026-08-25T10:00:05Z"
    assert entity["worker_started_at"] is None
    assert entity["worker_finished_at"] is None
    assert entity["worker_elapsed_sec"] is None
    assert entity["worker_count"] == 1
    assert entity["task_count"] == 1
    assert timing["logical"] is None


def test_partition_method_timings_entity_uses_entity_compute_union_for_overlapping_multiband_utc() -> None:
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "scenes": [
                    {"scene_id": "scene-entity", "band_unit_id": "band-1"},
                    {"scene_id": "scene-entity", "band_unit_id": "band-2"},
                ],
            }],
            "timings": {
                "driver": {
                    "scope": "raster_batch_driver",
                    "started_at": "2026-08-25T09:00:00Z",
                    "finished_at": "2026-08-25T09:00:20Z",
                    "elapsed_sec": 8.0,
                    "attributes": {
                        "partition_method": "entity",
                        "in_flight_peak": 2,
                        "in_flight_budget": 3,
                    },
                    "counters": {"ray_task_completed_count": 2},
                },
                "workers": [
                    {
                        "scope": "raster_worker",
                        "started_at": "2026-08-25T10:00:00Z",
                        "finished_at": "2026-08-25T10:00:04Z",
                        "elapsed_sec": 4.0,
                        "attributes": {
                            "partition_method": "entity",
                            "worker_hostname": "host-a",
                            "entity_compute_intervals": [
                                ["2026-08-25T10:00:00.500000Z", "2026-08-25T10:00:01.500000Z"],
                                ["2026-08-25T10:00:02.000000Z", "2026-08-25T10:00:02.500000Z"],
                            ],
                        },
                    },
                    {
                        "scope": "raster_worker",
                        "started_at": "2026-08-25T10:00:02Z",
                        "finished_at": "2026-08-25T10:00:05Z",
                        "elapsed_sec": 3.0,
                        "attributes": {
                            "partition_method": "entity",
                            "worker_hostname": "host-b",
                            "entity_compute_intervals": [
                                ["2026-08-25T10:00:02.250000Z", "2026-08-25T10:00:03.500000Z"],
                            ],
                        },
                    },
                ],
            },
        },
    }

    timing = _partition_method_timings([attempt])

    entity = timing["entity"]
    assert entity is not None
    assert entity["batch_scope"] == "single_scene"
    assert entity["scene_count"] == 1
    assert entity["elapsed_sec"] == 2.5
    assert entity["basis"] == "entity_compute_union"
    assert entity["start_condition"] == "first_entity_compute_started"
    assert entity["end_condition"] == "last_entity_compute_finished"
    assert entity["driver_elapsed_sec"] == 8.0
    assert entity["started_at"] == "2026-08-25T10:00:00.500000Z"
    assert entity["finished_at"] == "2026-08-25T10:00:03.500000Z"
    assert entity["worker_started_at"] == "2026-08-25T10:00:00Z"
    assert entity["worker_finished_at"] == "2026-08-25T10:00:05Z"
    assert entity["worker_elapsed_sec"] == 5.0
    assert entity["worker_count"] == 2
    assert entity["task_count"] == 2
    attempt["runner_result"]["timings"]["driver"]["counters"]["ray_task_completed_count"] = 5
    assert _partition_method_timings([attempt])["entity"]["elapsed_sec"] is None
    assert entity["in_flight_peak"] == 2
    assert entity["in_flight_budget"] == 3
    assert timing["logical"] is None


def test_partition_method_timings_entity_worker_window_keeps_gap_and_ignores_invalid_times() -> None:
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "scenes": [{"scene_id": "scene-entity"}],
            }],
            "timings": {
                "driver": {
                    "scope": "raster_driver",
                    "started_at": "2026-08-25T09:59:59Z",
                    "finished_at": "2026-08-25T10:00:07Z",
                    "elapsed_sec": 9.0,
                    "attributes": {"partition_method": "entity"},
                },
                "workers": [
                    _method_worker(
                        "raster_worker",
                        "2026-08-25T10:00:00Z",
                        "2026-08-25T10:00:02Z",
                        "entity",
                        "host-a",
                        [["2026-08-25T10:00:00.100000Z", "2026-08-25T10:00:01.000000Z"]],
                    ),
                    _method_worker(
                        "raster_worker",
                        "2026-08-25T10:00:05Z",
                        "2026-08-25T10:00:07Z",
                        "entity",
                        "host-b",
                        [["2026-08-25T10:00:05.100000Z", "2026-08-25T10:00:06.000000Z"]],
                    ),
                    {
                        "scope": "raster_worker",
                        "started_at": "not-a-time",
                        "finished_at": "2026-08-25T10:00:09Z",
                        "attributes": {"partition_method": "entity", "worker_hostname": "host-c"},
                    },
                    {
                        "scope": "raster_worker",
                        "started_at": "2026-08-25T10:00:10Z",
                        "finished_at": "2026-08-25T10:00:09Z",
                        "attributes": {"partition_method": "entity", "worker_hostname": "host-d"},
                    },
                ],
            },
        },
    }

    timing = _partition_method_timings([attempt])

    entity = timing["entity"]
    assert entity is not None
    assert entity["batch_scope"] == "single_scene"
    assert entity["elapsed_sec"] is None
    assert entity["basis"] == "entity_compute_union"
    assert entity["driver_elapsed_sec"] == 9.0
    assert entity["worker_started_at"] == "2026-08-25T10:00:00Z"
    assert entity["worker_finished_at"] == "2026-08-25T10:00:07Z"
    assert entity["worker_elapsed_sec"] == 7.0
    assert entity["worker_count"] == 4
    assert entity["task_count"] == 4


def test_partition_method_timings_multi_scene_marks_batch_scope_and_hides_single_scene_metric() -> None:
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "scenes": [{"scene_id": "scene-1"}, {"scene_id": "scene-2"}],
            }],
            "timings": {
                "driver": {
                    "scope": "raster_batch_driver",
                    "started_at": "2026-08-25T10:00:00Z",
                    "finished_at": "2026-08-25T10:00:12Z",
                    "elapsed_sec": 6.0,
                    "attributes": {"partition_method": "entity"},
                    "counters": {"ray_task_completed_count": 6},
                },
                "workers": [
                    _method_worker(
                        "raster_worker",
                        "2026-08-25T10:00:01Z",
                        "2026-08-25T10:00:05Z",
                        "entity",
                        "host-a",
                        [["2026-08-25T10:00:01.100000Z", "2026-08-25T10:00:02.000000Z"]],
                    ),
                    _method_worker(
                        "raster_worker",
                        "2026-08-25T10:00:04Z",
                        "2026-08-25T10:00:08Z",
                        "entity",
                        "host-b",
                        [["2026-08-25T10:00:04.100000Z", "2026-08-25T10:00:05.000000Z"]],
                    ),
                ],
            },
        },
    }

    timing = _partition_method_timings([attempt])

    entity = timing["entity"]
    assert entity is not None
    assert entity["batch_scope"] == "multi_scene_batch"
    assert entity["scene_count"] == 2
    assert entity["elapsed_sec"] is None
    assert entity["driver_elapsed_sec"] == 6.0
    assert entity["worker_started_at"] == "2026-08-25T10:00:01Z"
    assert entity["worker_finished_at"] == "2026-08-25T10:00:08Z"
    assert entity["worker_elapsed_sec"] == 7.0
    assert entity["worker_count"] == 2
    assert entity["task_count"] == 6


def test_partition_method_timings_entity_without_workers_does_not_report_single_scene_latency() -> None:
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "scenes": [{"scene_id": "scene-entity"}],
            }],
            "timings": {
                "driver": {
                    "scope": "raster_batch_driver",
                    "started_at": "2026-08-25T10:00:00Z",
                    "finished_at": "2026-08-25T10:00:05Z",
                    "attributes": {
                        "partition_method": "entity",
                        "in_flight_peak": 0,
                        "in_flight_budget": 4,
                    },
                    "counters": {"ray_task_completed_count": 0},
                },
            },
        },
    }

    timing = _partition_method_timings([attempt])

    entity = timing["entity"]
    assert entity is not None
    assert entity["batch_scope"] == "single_scene"
    assert entity["scene_count"] == 1
    assert entity["elapsed_sec"] is None
    assert entity["basis"] == "entity_compute_union"
    assert entity["start_condition"] == "first_entity_compute_started"
    assert entity["end_condition"] == "last_entity_compute_finished"
    assert entity["driver_elapsed_sec"] is None
    assert entity["worker_elapsed_sec"] is None
    assert entity["worker_count"] == 0
    assert entity["task_count"] == 0
    assert entity["in_flight_peak"] == 0
    assert entity["in_flight_budget"] == 4


def test_partition_method_timings_multi_scene_groups_by_driver_unit_index() -> None:
    scenes = [
        {"scene_id": "scene-a", "band_unit_id": "band-a1", "status": "completed"},
        {"scene_id": "scene-a", "band_unit_id": "band-a2", "status": "completed"},
        {"scene_id": "scene-b", "band_unit_id": "band-b1", "status": "completed"},
        {"scene_id": "scene-b", "band_unit_id": "band-b2", "status": "completed"},
    ]
    unit_a1 = _entity_unit_timing(0, 4, [
        ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"],
        ["2026-08-25T10:00:02.500000Z", "2026-08-25T10:00:03.000000Z"],
    ])
    unit_a2 = _entity_unit_timing(1, 4, [
        ["2026-08-25T10:00:01.500000Z", "2026-08-25T10:00:02.500000Z"],
    ])
    unit_b1 = _entity_unit_timing(2, 4, [
        ["2026-08-25T10:00:05.000000Z", "2026-08-25T10:00:06.000000Z"],
    ])
    unit_b2 = _entity_unit_timing(3, 4, [
        ["2026-08-25T10:00:05.500000Z", "2026-08-25T10:00:06.250000Z"],
    ])
    unit_a1["batch_driver"] = _entity_batch_driver(4)
    # The timing list is intentionally reordered; batch_unit_index maps it back
    # to the dataset's scenes list.
    units = [unit_b2, unit_a1, unit_b1, unit_a2]
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "status": "completed",
                "scenes": scenes,
                "timings": {"units": units},
            }],
        },
    }

    entity = _partition_method_timings([attempt])["entity"]

    assert entity is not None
    assert entity["batch_scope"] == "multi_scene_batch"
    assert entity["scene_count"] == 2
    assert entity["elapsed_sec"] is None
    assert entity["batch_elapsed_sec"] == 3.25
    assert entity["scene_timings"] == [
        {"scene_id": "scene-a", "elapsed_sec": 2.0},
        {"scene_id": "scene-b", "elapsed_sec": 1.25},
    ]

    # Overlap across scenes counts once, not once per scene.
    unit_b1.update(_entity_unit_timing(2, 4, [
        ["2026-08-25T10:00:02.000000Z", "2026-08-25T10:00:04.000000Z"],
    ]))
    assert _partition_method_timings([attempt])["entity"]["batch_elapsed_sec"] == 3.75
    units.append({"workers": [_method_worker(
        "logical_worker", "2026-08-25T10:00:03Z", "2026-08-25T10:00:05Z", "logical", "logical-host",
    )]})
    # [1, 5] and [5.5, 6.25] remain disjoint.
    assert _partition_method_timings([attempt])["entity"]["combined_elapsed_sec"] == 4.75


def test_partition_method_timings_single_scene_keeps_elapsed_and_adds_scene_timing() -> None:
    unit_a = _entity_unit_timing(0, 2, [
        ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"],
    ])
    unit_b = _entity_unit_timing(1, 2, [
        ["2026-08-25T10:00:01.500000Z", "2026-08-25T10:00:03.000000Z"],
    ])
    unit_a["batch_driver"] = _entity_batch_driver(2)
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "status": "completed",
                "scenes": [
                    {"scene_id": "scene-only", "band_unit_id": "band-1", "status": "completed"},
                    {"scene_id": "scene-only", "band_unit_id": "band-2", "status": "completed"},
                ],
                "timings": {"units": [unit_a, unit_b]},
            }],
        },
    }

    entity = _partition_method_timings([attempt])["entity"]

    assert entity is not None
    assert entity["batch_scope"] == "single_scene"
    assert entity["scene_count"] == 1
    assert entity["elapsed_sec"] == 2.0
    assert entity["scene_timings"] == [{"scene_id": "scene-only", "elapsed_sec": 2.0}]


@pytest.mark.parametrize("untrustworthy", [
    "missing_unit",
    "missing_driver_index",
    "duplicate_driver_index",
    "failed_scene",
    "unaccounted_worker",
    "malformed_worker_intervals",
])
def test_partition_method_timings_omits_scene_timings_when_mapping_untrustworthy(untrustworthy: str) -> None:
    scenes = [
        {"scene_id": "scene-a", "band_unit_id": "band-a", "status": "completed"},
        {"scene_id": "scene-b", "band_unit_id": "band-b", "status": "completed"},
    ]
    unit_a = _entity_unit_timing(0, 2, [
        ["2026-08-25T10:00:01.000000Z", "2026-08-25T10:00:02.000000Z"],
    ])
    unit_b = _entity_unit_timing(1, 2, [
        ["2026-08-25T10:00:03.000000Z", "2026-08-25T10:00:04.000000Z"],
    ])
    unit_a["batch_driver"] = _entity_batch_driver(2)
    timings: dict[str, Any] = {"units": [unit_a, unit_b]}
    if untrustworthy == "missing_unit":
        timings["units"] = [unit_a]
    elif untrustworthy == "missing_driver_index":
        unit_b["driver"]["attributes"].pop("batch_unit_index")
    elif untrustworthy == "duplicate_driver_index":
        unit_b["driver"]["attributes"]["batch_unit_index"] = 0
    elif untrustworthy == "failed_scene":
        scenes[1]["status"] = "failed"
    elif untrustworthy == "unaccounted_worker":
        timings["workers"] = [_method_worker(
            "raster_worker",
            "2026-08-25T10:00:00Z",
            "2026-08-25T10:01:00Z",
            "entity",
            "stray-host",
            [["2026-08-25T10:00:04.500000Z", "2026-08-25T10:00:05.000000Z"]],
        )]
    elif untrustworthy == "malformed_worker_intervals":
        unit_b["workers"][0]["attributes"]["entity_compute_intervals"] = [
            ["2026-08-25T10:00:03.000000Z", "not-a-time"],
        ]
    attempt = {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "dataset-entity",
                "status": "completed",
                "scenes": scenes,
                "timings": timings,
            }],
        },
    }

    entity = _partition_method_timings([attempt])["entity"]

    assert entity is not None
    assert "scene_timings" not in entity


def test_partition_quality_failure_can_resubmit_only_failed_band_units(api) -> None:
    client, repository, workflow = api
    repository.quality_failed_bands = [{"dataset_id": "dataset-optical", "band_unit_id": "band-scene-optical-b04"}]

    response = client.post("/v1/partition/runs/partition-run-001/retry-failed")

    assert response.status_code == 202
    assert workflow.retry == (
        "partition-task-001",
        {
            "retry_band_unit_ids": {"dataset-optical": {"band-scene-optical-b04"}},
            "retry_strategy": "quality_failed_units",
        },
    )
    assert repository.rebound == (
        "partition-task-001",
        "partition-task-001",
        {"band_unit_ids": ("band-scene-optical-b04",)},
    )


def test_data_management_selection_creates_a_pending_partition_draft(api) -> None:
    client, _, _ = api
    payload = {
        "data_type": "optical",
        "draft_name": "光学验收剖分批次",
        "source_batch_ids": ["load-001"],
        "datasets": [{
            "dataset_id": "dataset-optical",
            "band_unit_ids": ["band-scene-optical-b04"],
            "scenes": [{"scene_id": "scene-optical", "source_batch_ids": ["load-001"]}],
            "partition": {
                "grid_type": "isea4h", "requested_grid_level": 6,
                "partition_method": "entity", "cover_mode": "intersect",
            },
        }],
    }

    created = client.post("/v1/partition/drafts", json=payload)
    assert created.status_code == 201
    draft_id = created.json()["draft_id"]
    assert created.json()["draft_name"] == "光学验收剖分批次"
    assert client.get("/v1/partition/drafts?data_type=optical").json()["items"][0]["draft_id"] == draft_id

    submitted = client.post(f"/v1/partition/drafts/{draft_id}/submitted", json={"partition_run_id": "partition-run-001"})
    assert submitted.status_code == 200
    assert submitted.json()["status"] == "submitted"
    assert client.get("/v1/partition/drafts?data_type=optical").json()["items"] == []


def test_confirmed_dataset_reload_creates_a_formal_load_batch(api) -> None:
    client, repository, _ = api
    payload = {
        "data_type": "optical", "draft_name": "山东 MGRS 重新载入",
        "source_batch_ids": ["load-001"],
        "datasets": [{
            "dataset_id": "dataset-optical", "band_unit_ids": ["band-scene-optical-b04"],
            "scenes": [{"scene_id": "scene-optical", "source_batch_ids": ["load-001"]}],
            "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"},
        }],
    }

    response = client.post("/v1/partition/reload-batches", json=payload)

    assert response.status_code == 201
    body = response.json()
    assert body["load_batch_id"].startswith("dataset-reload-")
    assert body["source_type"] == "dataset_reload"
    assert body["selection"]["datasets"][0]["source_batch_id"] == body["load_batch_id"]
    assert body["selection"]["datasets"][0]["grid_config_locked"] is True
    assert repository.reload_batch["source_batch_ids"] == ("load-001",)


def test_scene_partition_run_submission_failure_releases_claim(api) -> None:
    client, repository, workflow = api
    workflow.submit_mixed = lambda _request: (_ for _ in ()).throw(RuntimeError("queue unavailable"))

    with pytest.raises(RuntimeError, match="queue unavailable"):
        client.post("/v1/partition/runs", json=_payload())

    assert repository.failed_run == ("partition-run-001", "queue unavailable")


def test_scene_service_projects_workflow_task_events() -> None:
    class Workflow:
        def add_task_event_listener(self, listener):
            self.listener = listener

    repository = _Repository()
    repository.events = []
    repository.update_partition_task = lambda task_id, status, result=None: repository.events.append((task_id, status, result))
    workflow = Workflow()
    SceneDomainService(repository, workflow)

    workflow.listener("partition-task-001", "partial_failure", {"datasets": []})

    assert repository.events == [("partition-task-001", "partial_failure", {"datasets": []})]


def test_scene_service_rebinds_retry_through_task_ancestry() -> None:
    class Store:
        attempts = {
            "partition-task-retry-1": {"source_task_id": "partition-task-original"},
        }

        def get_attempt(self, task_id):
            return self.attempts.get(task_id)

    class CurrentTask:
        def to_dict(self):
            return {"task_id": "partition-task-retry-2", "status": "completed", "result": {"datasets": []}}

    class Workflow:
        store = Store()

        def get_task(self, task_id):
            assert task_id == "partition-task-retry-2"
            return CurrentTask()

    class Repository:
        def __init__(self):
            self.rebinds = []
            self.events = []

        def rebind_partition_task(self, source_task_id, task_id):
            self.rebinds.append((source_task_id, task_id))
            return "partition-run-001" if source_task_id == "partition-task-original" else None

        def update_partition_task(self, task_id, status, result=None):
            self.events.append((task_id, status, result))

    repository = Repository()
    service = SceneDomainService(repository, Workflow())

    partition_run_id = service.bind_partition_retry("partition-task-retry-1", "partition-task-retry-2")

    assert partition_run_id == "partition-run-001"
    assert repository.rebinds == [
        ("partition-task-retry-1", "partition-task-retry-2"),
        ("partition-task-original", "partition-task-retry-2"),
    ]
    assert repository.events == [
        ("partition-task-retry-2", "completed", {"datasets": []}),
    ]


def test_scene_service_retry_event_recovers_a_missed_initial_rebind() -> None:
    class Store:
        def get_attempt(self, task_id):
            assert task_id == "partition-task-retry"
            return {"source_task_id": "partition-task-original"}

    class CurrentTask:
        def to_dict(self):
            return {"task_id": "partition-task-retry", "status": "running", "result": None}

    class Workflow:
        store = Store()

        def add_task_event_listener(self, listener):
            self.listener = listener

        def get_task(self, task_id):
            assert task_id == "partition-task-retry"
            return CurrentTask()

    class Repository:
        def __init__(self):
            self.updates = []
            self.rebinds = []

        def update_partition_task(self, task_id, status, result=None):
            self.updates.append((task_id, status, result))
            return "partition-run-001" if len(self.updates) > 1 else None

        def rebind_partition_task(self, source_task_id, task_id):
            self.rebinds.append((source_task_id, task_id))
            return "partition-run-001"

    workflow = Workflow()
    repository = Repository()
    SceneDomainService(repository, workflow)

    workflow.listener("partition-task-retry", "running", None)

    assert repository.rebinds == [("partition-task-original", "partition-task-retry")]
    assert repository.updates == [
        ("partition-task-retry", "running", None),
        ("partition-task-retry", "running", None),
    ]


def test_partition_projection_advances_dataset_current_output() -> None:
    statements = []

    class Cursor:
        rowcount = 1
        description = ()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            statements.append((sql, params))

        def fetchone(self):
            return ("partition-run-001",)

        def fetchall(self):
            return []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

        def commit(self):
            return None

    repository = OpenGaussSceneRepository(None, connection_factory=Connection)
    repository.update_partition_task(
        "partition-task-001",
        "completed",
        {"datasets": [{"dataset_id": "dataset-optical", "status": "completed", "output_version": "output-v2"}]},
    )

    assert any(
        "UPDATE datasets SET current_output_version" in sql
        and params == ("output-v2", "dataset-optical")
        for sql, params in statements
    )
    run_update = next(sql for sql, _ in statements if "UPDATE partition_runs SET status" in sql)
    assert "CASE status" in run_update
    assert "END < %s\n                      )" in run_update
    lookup_sql, lookup_params = next(sql_params for sql_params in statements if "SELECT pr.partition_run_id" in sql_params[0])
    assert "partition_job_attempts" in lookup_sql
    assert lookup_params == ("partition-task-001", "partition-task-001")


def test_partition_projection_skips_duplicate_terminal_callback() -> None:
    statements = []

    class Cursor:
        rowcount = 0
        description = ()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            statements.append((sql, params))

        def fetchone(self):
            return ("partition-run-001",)

        def fetchall(self):
            return []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

        def commit(self):
            return None

    repository = OpenGaussSceneRepository(None, connection_factory=Connection)
    repository.update_partition_task(
        "partition-task-001",
        "completed",
        {"datasets": [{"dataset_id": "dataset-optical", "status": "completed", "output_version": "output-v2"}]},
    )

    assert not any("UPDATE partition_run_scenes" in sql for sql, _ in statements)


def test_partition_task_binding_does_not_regress_running_projection() -> None:
    statements = []

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            statements.append((sql, params))

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

        def commit(self):
            return None

    repository = OpenGaussSceneRepository(None, connection_factory=Connection)
    repository.bind_partition_task("partition-run-001", "partition-task-001")

    run_bind_sql = next(sql for sql, _ in statements if "UPDATE partition_runs" in sql)
    assert "CASE WHEN status = 'pending' THEN 'queued' ELSE status END" in run_bind_sql


def test_retry_rebind_preserves_completed_scene_outputs() -> None:
    statements = []

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            statements.append((sql, params))

        def fetchone(self):
            return ("partition-run-001",)

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

        def commit(self):
            return None

    repository = OpenGaussSceneRepository(None, connection_factory=Connection)

    assert repository.rebind_partition_task("partition-task-old", "partition-task-new") == "partition-run-001"

    scene_update = next(sql for sql, _ in statements if "UPDATE partition_run_scenes SET status='queued'" in sql)
    assert "status <> 'completed'" in scene_update


def test_partition_projection_does_not_regress_terminal_run() -> None:
    statements = []

    class Cursor:
        rowcount = 1
        description = ()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            statements.append((sql, params))
            if "UPDATE partition_runs SET status" in sql:
                self.rowcount = 0

        def fetchone(self):
            return ("partition-run-001",)

        def fetchall(self):
            return []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return Cursor()

        def commit(self):
            return None

    repository = OpenGaussSceneRepository(None, connection_factory=Connection)
    repository.update_partition_task("partition-task-new", "queued")

    assert not any("UPDATE partition_run_scenes" in sql for sql, _ in statements)


def test_create_partition_run_keeps_one_row_per_scene_under_a_shared_selection_id() -> None:
    """A dataset-scoped selection_id must not collapse its scenes into one row.

    The frontend sends a single ``{load_batch_id}:{dataset_id}`` selection_id for
    every scene of a dataset, so the run/selection pair alone cannot identify a
    row. Without scene_id in the merge key the second scene is silently dropped
    and its grid status stays queued forever.
    """
    statements: list[tuple[str, Any]] = []

    class Cursor:
        description = (("partition_run_id",), ("attributes",))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            self.last_sql = " ".join(str(sql).split())
            statements.append((self.last_sql, params))

        def fetchone(self):
            if "INSERT INTO partition_runs" in self.last_sql:
                return ("partition-run-001", json.dumps({"contract": "scene-domain-v1"}))
            if "FROM load_batch_scenes" in self.last_sql:
                return ("load-001",)
            return None

        def fetchall(self):
            if "FROM scene_bands" in self.last_sql:
                return [("band-scene-optical-b04",)]
            return []

    cursor = Cursor()

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def cursor(self):
            return cursor

        def commit(self):
            return None

    request = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "partition-run-001",
        "source_batch_ids": ["load-001"],
        "datasets": [{
            "selection_id": "load-001:dataset-carbon",
            "source_batch_id": "load-001",
            "dataset_id": "dataset-carbon",
            "scene_ids": ["scene-carbon-0301", "scene-carbon-0302"],
            "partition": {
                "grid_type": "isea4h",
                "requested_grid_level": 6,
                "partition_method": "entity",
            },
        }],
    })

    repository = OpenGaussSceneRepository(None, connection_factory=Connection)
    # The submission identity is resolved by its own reader; this test pins the
    # write loop that has to key every scene of a shared selection separately.
    repository._resolve_partition_submission = lambda _request: ({"datasets": []}, "merge-key")
    repository.create_partition_run(request)

    merges = [
        params for sql, params in statements
        if "MERGE INTO partition_run_scenes" in sql
    ]
    assert [params[2] for params in merges] == ["scene-carbon-0301", "scene-carbon-0302"]
    assert {params[1] for params in merges} == {"load-001:dataset-carbon"}
    assert len({params[6] for params in merges}) == 2

    merge_sql = next(sql for sql, _ in statements if "MERGE INTO partition_run_scenes" in sql)
    assert "target.scene_id = source.scene_id" in merge_sql


def test_scene_contract_rejects_legacy_batch_id_and_allows_separate_source_selections() -> None:
    payload = _payload()
    payload["batch_id"] = "load-001"

    with pytest.raises(ValidationError) as exc_info:
        ScenePartitionRunRequest.model_validate(payload)

    errors = exc_info.value.errors()
    assert any(error["type"] == "extra_forbidden" and error["loc"] == ("batch_id",) for error in errors)

    duplicate_payload = _payload()
    duplicate_payload["source_batch_ids"] = ["load-001", "load-002"]
    duplicate_payload["datasets"] = [
        {
            "selection_id": "load-001:geohash",
            "source_batch_id": "load-001",
            "dataset_id": "dataset-optical",
            "scene_ids": ["scene-optical"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        },
        {
            "selection_id": "load-002:mgrs",
            "source_batch_id": "load-002",
            "dataset_id": "dataset-optical",
            "scene_ids": ["scene-optical"],
            "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"},
        },
    ]
    request = ScenePartitionRunRequest.model_validate(duplicate_payload)
    assert len(request.datasets) == 2


@pytest.mark.parametrize(
    "partition_override",
    [
        {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"},
        {"grid_type": "isea4h", "requested_grid_level": 5, "partition_method": "entity"},
    ],
    ids=("different-grid-type", "different-grid-level"),
)
def test_scene_contract_allows_mixed_grid_configuration_in_one_run(partition_override) -> None:
    payload = _payload()
    payload["datasets"][1]["partition"].update(partition_override)

    assert ScenePartitionRunRequest.model_validate(payload).datasets[1].partition.grid_type == partition_override["grid_type"]


def test_execution_request_does_not_copy_source_batch_ids_into_dataset_identity() -> None:
    request = ScenePartitionRunRequest.model_validate(_payload())
    datasets = (
        _dataset("dataset-optical", "optical", "scene-optical"),
        _dataset("dataset-carbon", "carbon", "scene-carbon"),
    )

    adapted = build_partition_execution_request(request, datasets)

    dumped = adapted.model_dump(mode="json")
    assert dumped["batch_id"] == "partition-run-001"
    assert "source_batch_ids" not in dumped
    assert dumped["worker_container_limit"] == 0
    assert deepcopy(request.source_batch_ids) == ("load-001",)


def test_load_schema_supports_multiple_datasets_and_multiple_assets_per_scene() -> None:
    datasets = _load_schema_datasets(
        {
            "load_batch_id": "load-mixed",
            "datasets": [
                {
                    "dataset_id": "dataset-optical",
                    "data_type": "optical",
                    "scenes": [
                        {
                            "scene_key": "scene-a",
                            "assets": [
                                {
                                    "asset_id": "asset-red",
                                    "source_uri": "s3://cube/source/red.tif",
                                    "checksum": "a" * 64,
                                    "acquisition_time": "2026-07-01T00:00:00Z",
                                    "bbox": [100, 20, 101, 21],
                                    "crs": "EPSG:4326",
                                    "resolution": "10m",
                                    "bands": [{"band_code": "B04", "band_name": "Red"}],
                                },
                                {
                                    "asset_id": "asset-nir",
                                    "source_uri": "s3://cube/source/nir.tif",
                                    "checksum": "b" * 64,
                                    "acquisition_time": "2026-07-01T00:00:00Z",
                                    "bbox": [100, 20, 101, 21],
                                    "crs": "EPSG:4326",
                                    "bands": [{"band_code": "B08", "band_name": "NIR"}],
                                },
                            ],
                        }
                    ],
                },
                {
                    "dataset_id": "dataset-carbon",
                    "data_type": "carbon",
                    "scenes": [
                        {
                            "scene_key": "orbit-1",
                            "source_uri": "s3://cube/source/orbit-1.nc",
                            "observation_id": "orbit-1",
                            "variable": "xco2",
                        }
                    ],
                },
            ],
        },
        load_batch_id="load-mixed",
    )

    assert [dataset["dataset_id"] for dataset in datasets] == ["dataset-optical", "dataset-carbon"]
    assert [asset["asset_id"] for asset in datasets[0]["scenes"][0]["assets"]] == ["asset-red", "asset-nir"]
    assert datasets[0]["scenes"][0]["attributes"]["resolution"] == "10m"
    assert datasets[0]["scenes"][0]["assets"][0]["attributes"]["resolution"] == "10m"
    assert datasets[1]["scenes"][0]["assets"][0]["bands"][0]["band_code"] == "xco2"


def test_load_schema_generates_stable_band_code_at_ingest_boundary() -> None:
    manifest = {
        "source_system": "loader-a",
        "datasets": [
            {
                "dataset_id": "dataset-optical",
                "data_type": "optical",
                "product_type": "surface-reflectance",
                "scenes": [
                    {
                        "scene_key": "scene-a",
                        "source_uri": "s3://cube/source/a.tif",
                        "asset_id": "asset-a",
                        "bands": [{"band_name": "Red"}, {"band_name": "NIR"}],
                    }
                ],
            }
        ],
    }

    first = _load_schema_datasets(manifest, load_batch_id="load-001")[0]["scenes"][0]["assets"][0]["bands"]
    later = _load_schema_datasets(manifest, load_batch_id="load-002")[0]["scenes"][0]["assets"][0]["bands"]
    other_product = deepcopy(manifest)
    other_product["datasets"][0]["product_type"] = "top-of-atmosphere"
    other = _load_schema_datasets(other_product, load_batch_id="load-003")[0]["scenes"][0]["assets"][0]["bands"]

    assert [band["band_code"] for band in first] == [band["band_code"] for band in later]
    assert first[0]["band_code"].startswith("auto-optical-")
    assert first[0]["band_code"] != first[1]["band_code"]
    assert first[0]["band_code"] != other[0]["band_code"]
    assert first[0]["band_type"] == "spectral"
    assert first[0]["attributes"] == {
        "band_code_generated": True,
        "band_code_basis": "data_type+product_type+asset_id+band_index",
        "source_band_index": 1,
    }


def test_load_schema_preserves_source_native_band_code() -> None:
    dataset = _load_schema_datasets(
        {
            "datasets": [
                {
                    "dataset_id": "dataset-radar",
                    "data_type": "radar",
                    "scenes": [
                        {
                            "source_uri": "s3://cube/source/vv.tif",
                            "asset_id": "asset-vv",
                            "bands": [{"code": "VV", "band_name": "Vertical transmit vertical receive"}],
                        }
                    ],
                }
            ]
        },
        load_batch_id="load-radar",
    )[0]

    band = dataset["scenes"][0]["assets"][0]["bands"][0]
    assert band["band_code"] == "VV"
    assert band["band_type"] == "polarization"
    assert band["attributes"] == {"source_band_index": 1}


def test_multi_asset_scene_uses_scene_level_acquisition_time_as_fallback() -> None:
    scene = _load_schema_datasets(
        {"datasets": [{
            "dataset_id": "dataset-optical", "data_type": "optical",
            "scenes": [{
                "scene_key": "scene-a", "acquisition_time": "2024-06-15T00:00:00Z",
                "assets": [{
                    "asset_id": "asset-a", "source_uri": "s3://user-1/cog/a.tif",
                    "bands": [{"band_code": "B04"}],
                }],
            }],
        }]},
        load_batch_id="load-scene-time",
    )[0]["scenes"][0]

    assert scene["acquisition_time"] == "2024-06-15T00:00:00Z"


def test_multi_asset_scene_requires_asset_level_band_mapping() -> None:
    with pytest.raises(ValueError, match="declare bands on each asset"):
        _load_schema_datasets(
            {
                "source_system": "loader-a",
                "datasets": [
                    {
                        "dataset_id": "dataset-a",
                        "data_type": "optical",
                        "scenes": [
                            {
                                "scene_key": "scene-a",
                                "bands": ["B04"],
                                "assets": [{"asset_id": "a", "source_uri": "s3://cube/source/a.tif"}],
                            }
                        ],
                    }
                ],
            },
            load_batch_id="load-001",
        )


def test_load_schema_rejects_data_asset_without_band_units() -> None:
    with pytest.raises(ValueError, match="data asset requires at least one band"):
        _load_schema_datasets(
            {"datasets": [{
                "dataset_id": "dataset-optical",
                "data_type": "optical",
                "scenes": [{"source_uri": "s3://cube/source/a.tif", "asset_id": "asset-a"}],
            }]},
            load_batch_id="load-no-bands",
        )


@pytest.mark.parametrize("indexes, message", [
    ([0], "positive integer"),
    ([1.9], "positive integer"),
    ([True], "positive integer"),
    ([1, 1], "duplicate source_band_index"),
])
def test_load_schema_rejects_invalid_source_band_indexes(indexes, message) -> None:
    bands = [
        {"band_code": f"B{position + 1}", "source_band_index": source_index}
        for position, source_index in enumerate(indexes)
    ]
    with pytest.raises(ValueError, match=message):
        _load_schema_datasets(
            {"datasets": [{
                "dataset_id": "dataset-optical",
                "data_type": "optical",
                "scenes": [{"source_uri": "s3://cube/source/a.tif", "asset_id": "asset-a", "bands": bands}],
            }]},
            load_batch_id="load-invalid-indexes",
        )


def test_multi_dataset_schema_import_uses_formal_scene_domain() -> None:
    class SceneService:
        def import_load_schema(self, payload):
            assert len(payload["datasets"]) == 2
            return {"load_batch_id": payload["load_batch_id"], "status": "succeeded", "dataset_count": 2, "scene_count": 2}

    payload = {"load_batch_id": "load-mixed", "datasets": [{"dataset_id": "a"}, {"dataset_id": "b"}]}

    result = import_partition_schema_payload(object(), SceneService(), payload)

    assert result["status"] == "imported"
    assert result["load_batch_id"] == "load-mixed"
    assert result["dataset_count"] == 2


def test_public_import_contract_accepts_explicit_load_batch_id() -> None:
    payload = PartitionSchemaImportRequest.model_validate(
        {
            "load_batch_id": "load-mixed",
            "datasets": [{"dataset_id": "dataset-a", "scenes": [{"scene_key": "scene-a"}]}],
        }
    )

    assert payload.load_batch_id == "load-mixed"


def test_scene_import_is_additive_and_writes_scene_assets_and_bands(monkeypatch) -> None:
    # 身份模式必须显式固定：否则本机 .cube_web.env 的配置会改变期望值
    monkeypatch.setenv("CUBE_WEB_IMPORT_DATASET_IDENTITY", "legacy")

    class Cursor:
        def __init__(self):
            self.statements = []
            self.last_sql = ""

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, params=()):
            self.last_sql = " ".join(sql.split())
            self.statements.append((self.last_sql, params))

        def fetchone(self):
            if self.last_sql.startswith("SELECT scene_id,dataset_id FROM scenes"):
                return ("persisted-scene", "dataset-a")
            return None

    class Connection:
        def __init__(self):
            self.cursor_instance = Cursor()
            self.committed = False

        def cursor(self):
            return self.cursor_instance

        def commit(self):
            self.committed = True

        def close(self):
            return None

    connection = Connection()
    repository = OpenGaussSceneRepository(None, connection_factory=lambda: connection)

    result = repository.upsert_load_schema(
        {
            "load_batch_id": "load-001",
            "datasets": [
                {
                    "dataset_id": "dataset-a",
                    "data_type": "optical",
                    "scenes": [
                        {
                            "scene_key": "scene-a",
                            "source_uri": "s3://cube/source/a.tif",
                            "asset_id": "asset-a",
                            "checksum": "a" * 64,
                            "acquisition_time": "2026-07-01T00:00:00Z",
                            "bbox": [100, 20, 101, 21],
                            "crs": "EPSG:4326",
                            "bands": [{"band_name": "Red"}],
                        }
                    ],
                }
            ],
        }
    )

    sql = "\n".join(statement for statement, _ in connection.cursor_instance.statements)
    assert result == {
        "load_batch_id": "load-001",
        "status": "succeeded",
        "dataset_count": 1,
        "scene_count": 1,
        "dataset_identity": {"mode": "legacy", "resolutions": []},
        "content_refreshes": [],
    }
    assert connection.committed is True
    assert "MERGE INTO load_batches" in sql
    assert "MERGE INTO scenes" in sql
    assert "MERGE INTO scene_assets" in sql
    assert "MERGE INTO scene_bands" in sql
    assert "MERGE INTO load_batch_scenes" in sql
    # 导入路径现在也写批次→数据集血缘（load_batch_sources），供“多批次挂同一数据集”追溯
    assert "MERGE INTO load_batch_sources" in sql
    assert "DELETE FROM" not in sql
    assert "DROP TABLE" not in sql
    band_write = next(
        params
        for statement, params in connection.cursor_instance.statements
        if statement.startswith("MERGE INTO scene_bands")
    )
    assert band_write[2].startswith("band-")
    assert band_write[3].startswith("auto-optical-")
    assert band_write[4:6] == ("Red", "spectral")
    assert json.loads(band_write[8])["band_code_generated"] is True
    assert json.loads(band_write[8])["source_band_index"] == 1


def test_partition_scene_idempotency_is_scoped_to_run() -> None:
    config = {"grid_type": "isea4h", "requested_grid_level": 6, "partition_method": "entity"}

    first = _partition_scene_idempotency_key("run-a", "scene-a", config)
    retry = _partition_scene_idempotency_key("run-b", "scene-a", config)

    assert first != retry
    assert first == _partition_scene_idempotency_key("run-a", "scene-a", config)


def test_partition_submission_changes_record_parameter_differences() -> None:
    previous = {
        "source_batch_ids": ["load-b"],
        "selection_source": "load_batch",
        "worker_container_limit": 0,
        "datasets": [{
            "dataset_id": "dataset-optical",
            "selection_id": "load-b:dataset-optical",
            "source_batch_id": "load-b",
            "scene_ids": ["scene-a"],
            "band_unit_ids": ["band-a-b04"],
            "grid": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    }
    current = deepcopy(previous)
    current["worker_container_limit"] = 2
    current["datasets"][0]["band_unit_ids"] = ["band-a-b04", "band-a-b08"]
    current["datasets"][0]["grid"]["requested_grid_level"] = 5

    changes = _partition_submission_changes(previous, current)

    assert changes["identical"] is False
    assert changes["first"] is False
    fields = {item["field"]: (item["before"], item["after"]) for item in changes["fields"]}
    assert fields["worker_container_limit"] == (0, 2)
    assert fields["datasets.dataset-optical|load-b:dataset-optical.band_unit_ids"] == (
        ["band-a-b04"], ["band-a-b04", "band-a-b08"],
    )
    assert fields["datasets.dataset-optical|load-b:dataset-optical.grid.requested_grid_level"] == (4, 5)
    assert _partition_submission_changes(current, deepcopy(current)) == {
        "identical": True, "first": False, "fields": [],
    }
    assert _partition_submission_changes(None, current) == {"identical": False, "first": True, "fields": []}


def test_partition_submission_identity_uses_effective_bands_and_checksums() -> None:
    repository = OpenGaussSceneRepository(None)
    checksum = {"value": "a" * 64}

    def read(sql, _params):
        normalized = " ".join(str(sql).split())
        if "FROM load_batches" in normalized:
            return [{"load_batch_id": "load-001", "attributes": {}}]
        if "FROM scene_bands" in normalized:
            return [
                {"scene_id": "scene-a", "band_unit_id": "band-a-b04", "asset_id": "asset-a"},
                {"scene_id": "scene-a", "band_unit_id": "band-a-b08", "asset_id": "asset-a"},
            ]
        if "FROM scene_assets" in normalized:
            return [{"scene_id": "scene-a", "asset_id": "asset-a", "checksum": checksum["value"]}]
        if "FROM load_batch_scenes" in normalized:
            return [{"scene_id": "scene-a", "load_batch_id": "load-001"}]
        raise AssertionError(normalized)

    repository._read = read
    implicit = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "run-implicit",
        "source_batch_ids": ["load-001"],
        "datasets": [{
            "dataset_id": "dataset-a", "selection_id": "batch-a:dataset-a", "scene_ids": ["scene-a"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    })
    explicit = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "run-explicit",
        "source_batch_ids": ["load-001"],
        "worker_container_limit": 3,
        "datasets": [{
            "dataset_id": "dataset-a", "selection_id": "batch-b:dataset-a", "scene_ids": ["scene-a"],
            "band_unit_ids": ["band-a-b08", "band-a-b04"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    })
    higher_level = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "run-higher",
        "source_batch_ids": ["load-001"],
        "datasets": [{
            "dataset_id": "dataset-a", "scene_ids": ["scene-a"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 5, "partition_method": "logical"},
        }],
    })
    other_grid = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "run-mgrs",
        "source_batch_ids": ["load-001"],
        "datasets": [{
            "dataset_id": "dataset-a", "scene_ids": ["scene-a"],
            "partition": {"grid_type": "mgrs", "requested_grid_level": 1, "partition_method": "logical"},
        }],
    })

    implicit_parameters, implicit_key = repository._resolve_partition_submission(implicit)
    explicit_parameters, explicit_key = repository._resolve_partition_submission(explicit)
    higher_parameters, higher_key = repository._resolve_partition_submission(higher_level)
    _, other_grid_key = repository._resolve_partition_submission(other_grid)

    assert implicit_parameters["datasets"][0]["band_unit_ids"] == ["band-a-b04", "band-a-b08"]
    assert implicit_parameters["datasets"][0]["source_batch_id"] == "load-001"
    # Implicit all-bands, a different selection_id, a different container limit and
    # a different grid level are parameters of the same record; only the grid type
    # and the data selection build the record identity.
    assert implicit_key == explicit_key
    assert implicit_key == higher_key
    assert higher_parameters["datasets"][0]["grid"]["requested_grid_level"] == 5
    assert explicit_parameters["worker_container_limit"] == 3
    assert explicit_parameters["datasets"][0]["selection_id"] == "batch-b:dataset-a"
    assert implicit_key != other_grid_key

    checksum["value"] = "b" * 64
    _, changed_content_key = repository._resolve_partition_submission(implicit)
    assert changed_content_key != implicit_key


def test_opengauss_load_batch_scenes_include_ordered_band_metadata() -> None:
    repository = OpenGaussSceneRepository(None)

    def read(sql, _params):
        if "SELECT status FROM load_batches" in sql:
            return [{"status": "succeeded"}]
        if "FROM load_batch_scenes" in sql:
            return [{
                "scene_id": "scene-a", "dataset_id": "dataset-a", "dataset_code": "DS-A",
                "dataset_title": "Optical A", "data_type": "optical", "product_type": "L2A",
                "load_batch_id": "load-a", "load_status": "succeeded",
                "attributes": {"resolution": "10m"},
            }]
        if "FROM scene_bands" in sql:
            return [
                {"scene_id": "scene-a", "asset_id": "asset-a", "band_unit_id": "band-a-b04", "band_code": "B04", "band_name": "红光", "band_type": "spectral", "unit": None, "display_order": 1, "attributes": {}},
                {"scene_id": "scene-a", "asset_id": "asset-a", "band_unit_id": "band-a-b08", "band_code": "B08", "band_name": "近红外", "band_type": "spectral", "unit": None, "display_order": 2, "attributes": {}},
            ]
        if "FROM partition_data_unit_grid_status" in sql:
            return []
        raise AssertionError(sql)

    repository._read = read
    rows = repository.list_load_batch_scenes("load-a")

    assert [band["band_code"] for band in rows[0]["bands"]] == ["B04", "B08"]
    assert [band["band_unit_id"] for band in rows[0]["bands"]] == ["band-a-b04", "band-a-b08"]


def test_pending_load_batch_filter_uses_selected_bands_for_dataset_reload() -> None:
    repository = OpenGaussSceneRepository(None)
    statements: list[tuple[str, Any]] = []

    def read(sql, params):
        normalized = " ".join(str(sql).split())
        statements.append((normalized, params))
        if normalized.startswith("SELECT COUNT(*) AS total FROM load_batches"):
            return [{"total": 0}]
        if normalized.startswith("SELECT DISTINCT d.dataset_id"):
            return []
        return []

    repository._read = read
    result = repository.list_load_batches(status="succeeded", page=2, page_size=20)

    assert result["items"] == []
    pending_sql = statements[0][0]
    assert "JOIN scenes pending_scene ON pending_scene.scene_id=pending_band.scene_id" in pending_sql
    assert "lb.source_type, 'subsystem_import') <> 'dataset_reload'" in pending_sql
    assert "jsonb_array_elements(COALESCE(lb.attributes->'reload_selection'->'datasets'" in pending_sql
    assert "jsonb_array_elements_text(COALESCE(selected_dataset->'band_unit_ids'" in pending_sql
    assert "selected_band.band_unit_id=pending_band.band_unit_id" in pending_sql
    assert len(statements) == 3


def test_load_batch_partition_rejects_a_band_already_ingested_for_the_same_grid() -> None:
    repository = OpenGaussSceneRepository(None)

    def read(sql, params):
        if "FROM load_batches" in sql:
            return [{"load_batch_id": "load-a"}]
        if "FROM scenes s" in sql:
            return [{
                "scene_id": "scene-a", "dataset_id": "dataset-a", "dataset_code": "DS-A",
                "dataset_title": "Optical A", "data_type": "optical", "product_type": "L2A",
                "dataset_attributes": {}, "load_batch_id": "load-a",
            }]
        if "FROM scene_assets" in sql:
            return []
        if "SELECT b.* FROM scene_bands" in sql:
            return [{"scene_id": "scene-a", "asset_id": "asset-a", "band_unit_id": "band-a-b04"}]
        if "SELECT DISTINCT g.band_unit_id,g.grid_type,g.grid_level" in sql:
            assert params[-2:] == ("geohash", 4)
            return [{"band_unit_id": "band-a-b04", "grid_type": "geohash", "grid_level": 4}]
        raise AssertionError(sql)

    repository._read = read
    request = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "partition-run-a",
        "source_batch_ids": ["load-a"],
        "selection_source": "load_batch",
        "datasets": [{
            "dataset_id": "dataset-a", "scene_ids": ["scene-a"], "band_unit_ids": ["band-a-b04"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    })

    with pytest.raises(ValueError, match="already partitioned and ingested"):
        repository.materialize_partition_datasets(request)


def test_load_batch_partition_allows_an_ingested_band_for_a_different_grid() -> None:
    repository = OpenGaussSceneRepository(None)

    def read(sql, params):
        if "FROM load_batches" in sql:
            return [{"load_batch_id": "load-a"}]
        if "FROM scenes s" in sql:
            return [{
                "scene_id": "scene-a", "dataset_id": "dataset-a", "dataset_code": "DS-A",
                "dataset_title": "Optical A", "data_type": "optical", "product_type": None,
                "dataset_attributes": {}, "load_batch_id": "load-a",
            }]
        if "FROM scene_assets" in sql:
            return [{
                "scene_id": "scene-a", "asset_id": "asset-a", "cog_uri": "s3://cube/source/a.tif",
                "checksum": "a" * 64, "acquisition_time": "2026-07-01T00:00:00Z",
                "bbox": [100, 20, 101, 21], "crs": "EPSG:4326", "attributes": {},
            }]
        if "SELECT b.* FROM scene_bands" in sql:
            return [{
                "scene_id": "scene-a", "asset_id": "asset-a", "band_unit_id": "band-a-b04",
                "band_code": "B04", "band_name": "Red", "band_type": "spectral",
                "unit": None, "display_order": 0, "attributes": {},
            }]
        if "SELECT DISTINCT g.band_unit_id,g.grid_type,g.grid_level" in sql:
            assert params[-2:] == ("geohash", 4)
            # An existing MGRS output must not block a Geohash request.
            return []
        raise AssertionError(sql)

    repository._read = read
    request = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "partition-run-new",
        "source_batch_ids": ["load-a"],
        "selection_source": "load_batch",
        "datasets": [{
            "dataset_id": "dataset-a", "scene_ids": ["scene-a"], "band_unit_ids": ["band-a-b04"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    })

    datasets = repository.materialize_partition_datasets(request)

    assert [dataset.dataset_id for dataset in datasets] == ["dataset-a"]
    assert datasets[0].bands[0].source_asset_id == "asset-a"


def test_dataset_reload_materialization_rejects_a_band_outside_the_reload_selection() -> None:
    repository = OpenGaussSceneRepository(None)

    def read(sql, _params):
        if "FROM load_batches" in sql:
            return [{
                "load_batch_id": "dataset-reload-a",
                "attributes": {
                    "reload_selection": {
                        "datasets": [{
                            "dataset_id": "dataset-a",
                            "band_unit_ids": ["band-a-b04"],
                        }],
                    },
                },
            }]
        if "FROM scenes s" in sql:
            return [{
                "scene_id": "scene-a", "dataset_id": "dataset-a", "dataset_code": "DS-A",
                "dataset_title": "Dataset A", "data_type": "optical", "product_type": None,
                "dataset_attributes": {}, "load_batch_id": "dataset-reload-a",
            }]
        raise AssertionError(sql)

    repository._read = read
    request = ScenePartitionRunRequest.model_validate({
        "partition_run_id": "partition-run-reload-a",
        "source_batch_ids": ["dataset-reload-a"],
        "selection_source": "load_batch",
        "datasets": [{
            "dataset_id": "dataset-a", "source_batch_id": "dataset-reload-a",
            "scene_ids": ["scene-a"], "band_unit_ids": ["band-a-b08"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    })

    with pytest.raises(ValueError, match="not part of the selected dataset reload batch"):
        repository.materialize_partition_datasets(request)


def test_load_batch_scene_groups_include_resolution_grid_recommendations() -> None:
    repository = _Repository()
    repository.list_load_batch_scenes = lambda *_args, **_kwargs: [{
        "scene_id": "scene-optical", "dataset_id": "dataset-optical",
        "dataset_code": "OPTICAL", "dataset_title": "Optical", "data_type": "optical",
        "attributes": {"resolution": "10m"},
    }]
    service = SceneDomainService(repository, _Workflow())

    result = service.list_load_batch_scenes("load-001")

    assert result["datasets"][0]["resolution_m"] == 10
    assert result["datasets"][0]["suggested_grid_levels"] == {"geohash": 5, "mgrs": 0, "isea4h": 6}


def test_geographic_scene_resolution_keeps_degrees_and_recommends_geohash() -> None:
    repository = _Repository()
    repository.list_load_batch_scenes = lambda *_args, **_kwargs: [{
        "scene_id": "scene-optical", "dataset_id": "dataset-optical",
        "dataset_code": "OPTICAL", "dataset_title": "Optical", "data_type": "optical",
        "crs": "EPSG:4326", "attributes": {"resolution_m": 0.00030906354339487385},
    }]
    service = SceneDomainService(repository, _Workflow())

    dataset = service.list_load_batch_scenes("load-001")["datasets"][0]

    assert dataset["crs"] == "EPSG:4326"
    assert dataset["resolution_native"] == pytest.approx(0.00030906354339487385)
    assert dataset["resolution_unit"] == "degree"
    assert dataset["resolution_m"] == pytest.approx(34.403, rel=1e-3)
    assert dataset["suggested_grid_type"] == "geohash"
    assert dataset["suggested_grid_levels"] == {"geohash": 4, "mgrs": 0, "isea4h": 4}


def test_projected_scene_resolution_keeps_meters_and_recommends_mgrs() -> None:
    repository = _Repository()
    repository.list_load_batch_scenes = lambda *_args, **_kwargs: [{
        "scene_id": "scene-radar", "dataset_id": "dataset-radar",
        "dataset_code": "RADAR", "dataset_title": "Radar", "data_type": "radar",
        "crs": "EPSG:32650", "attributes": {"resolution_m": 10},
    }]
    service = SceneDomainService(repository, _Workflow())

    dataset = service.list_load_batch_scenes("load-001")["datasets"][0]

    assert dataset["resolution_native"] == 10
    assert dataset["resolution_unit"] == "m"
    assert dataset["resolution_m"] == 10
    assert dataset["suggested_grid_type"] == "mgrs"
    assert dataset["suggested_grid_levels"] == {"geohash": 5, "mgrs": 0, "isea4h": 6}


def _carbon_worker_timing(
    scene_id: str,
    asset_id: str,
    started_at: str,
    finished_at: str,
    intervals: list[list[str]],
    *,
    dataset_id: str = "carbon-ds",
) -> dict[str, Any]:
    return {
        "scope": "carbon_worker",
        "started_at": started_at,
        "finished_at": finished_at,
        "elapsed_sec": 1.0,
        "phases": {"carbon.measurement_partition": {"count": 1, "elapsed_sec": 0.1}},
        "counters": {"observation_count": 1, "grid_cell_count": 1},
        "attributes": {
            "partition_method": "logical",
            "dataset_id": dataset_id,
            "scene_id": scene_id,
            "asset_id": asset_id,
            "worker_hostname": f"host-{scene_id}",
            "carbon_compute_intervals": intervals,
        },
    }


def _carbon_batch_attempt(*, scene_b_status: str = "completed") -> dict[str, Any]:
    driver = {
        "scope": "carbon_driver",
        "started_at": "2026-08-25T09:59:59Z",
        "finished_at": "2026-08-25T10:00:10Z",
        "elapsed_sec": 11.0,
        "attributes": {"partition_method": "logical", "in_flight_peak": 2, "in_flight_budget": 4},
        "counters": {"ray_task_completed_count": 3, "ray_task_submit_count": 3},
    }
    shared_a = _carbon_worker_timing(
        "scene-a", "asset-a",
        "2026-08-25T10:00:00.100000Z", "2026-08-25T10:00:07.000000Z",
        [["2026-08-25T10:00:01.100000Z", "2026-08-25T10:00:04.200000Z"]],
    )
    other_a = _carbon_worker_timing(
        "scene-a", "asset-a",
        "2026-08-25T10:00:02.000000Z", "2026-08-25T10:00:08.000000Z",
        [["2026-08-25T10:00:03.700000Z", "2026-08-25T10:00:05.200000Z"]],
    )
    worker_b = _carbon_worker_timing(
        "scene-b", "asset-b",
        "2026-08-25T10:00:04.000000Z", "2026-08-25T10:00:09.000000Z",
        [["2026-08-25T10:00:04.500000Z", "2026-08-25T10:00:06.200000Z"]],
    )

    def unit(workers):
        return {"driver": deepcopy(driver), "workers": deepcopy(workers)}

    shared_workers = [shared_a, other_a]
    return {
        "status": "succeeded",
        "runner_result": {
            "datasets": [{
                "dataset_id": "carbon-ds",
                "status": "completed",
                "scenes": [
                    {"scene_id": "scene-a", "band_unit_id": "asset-a:xco2", "status": "completed"},
                    {"scene_id": "scene-a", "band_unit_id": "asset-a:sif", "status": "completed"},
                    {"scene_id": "scene-b", "band_unit_id": "asset-b:xco2", "status": scene_b_status},
                ],
                "timings": {
                    "units": [
                        unit(shared_workers),
                        unit(shared_workers),
                        unit([worker_b]),
                    ],
                },
            }],
        },
    }


def test_partition_method_timings_carbon_unions_deduped_shared_shards_per_scene_and_total() -> None:
    timing = _partition_method_timings([_carbon_batch_attempt()])

    assert timing["entity"] is None
    logical = timing["logical"]
    assert logical is not None
    assert logical["partition_method"] == "logical"
    assert logical["batch_scope"] == "multi_scene_batch"
    assert logical["scene_count"] == 2
    assert logical["basis"] == "driver_compute_diagnostic"
    # Legacy wall fields stay intact.
    assert logical["elapsed_sec"] is None
    assert logical["driver_elapsed_sec"] == 11.0
    assert logical["driver_scopes"] == ["carbon_driver"]
    assert logical["driver_count"] == 1
    assert logical["driver_started_at"] == "2026-08-25T09:59:59Z"
    assert logical["driver_finished_at"] == "2026-08-25T10:00:10Z"
    assert logical["worker_started_at"] == "2026-08-25T10:00:00.100000Z"
    assert logical["worker_finished_at"] == "2026-08-25T10:00:09Z"
    assert logical["worker_elapsed_sec"] == 8.9
    assert logical["worker_count"] == 3
    assert logical["task_count"] == 3
    # Pure compute: shared band shard counted once; overlapping shards unioned.
    assert logical["compute_basis"] == "carbon_compute_union"
    assert logical["compute_worker_count"] == 3
    assert logical["compute_started_at"] == "2026-08-25T10:00:01.100000Z"
    assert logical["compute_finished_at"] == "2026-08-25T10:00:06.200000Z"
    assert logical["compute_elapsed_sec"] == pytest.approx(5.1)
    assert logical["compute_scene_timings"] == [
        {
            "scene_id": "scene-a",
            "elapsed_sec": 4.1,
            "started_at": "2026-08-25T10:00:01.100000Z",
            "finished_at": "2026-08-25T10:00:05.200000Z",
        },
        {
            "scene_id": "scene-b",
            "elapsed_sec": 1.7,
            "started_at": "2026-08-25T10:00:04.500000Z",
            "finished_at": "2026-08-25T10:00:06.200000Z",
        },
    ]


def test_partition_method_timings_carbon_omits_untrustworthy_scene_or_interval_compute() -> None:
    failed_scene = _partition_method_timings([_carbon_batch_attempt(scene_b_status="failed")])
    logical = failed_scene["logical"]
    assert logical is not None
    assert logical["compute_elapsed_sec"] == pytest.approx(5.1)
    assert logical["compute_scene_timings"] is None
    assert logical["worker_elapsed_sec"] == 8.9

    attempt = _carbon_batch_attempt()
    malformed = attempt["runner_result"]["datasets"][0]["timings"]["units"][0]["workers"][0]
    malformed["attributes"]["carbon_compute_intervals"] = [[
        "2026-08-25T10:00:01.100000Z", "2026-08-25T10:00:08.000000Z",
    ]]
    timing = _partition_method_timings([attempt])["logical"]
    assert timing is not None
    assert timing["compute_basis"] == "carbon_compute_union"
    assert timing["compute_started_at"] is None
    assert timing["compute_finished_at"] is None
    assert timing["compute_elapsed_sec"] is None
    assert timing["compute_scene_timings"] is None
    # Wall timing is still available when compute evidence is malformed.
    assert timing["worker_elapsed_sec"] == 8.9
    assert timing["driver_elapsed_sec"] == 11.0


def test_partition_method_timings_mixed_logical_workers_do_not_report_carbon_basis() -> None:
    attempt = _carbon_batch_attempt()
    attempt["runner_result"]["datasets"].append({
        "dataset_id": "optical-ds",
        "status": "completed",
        "scenes": [{"scene_id": "optical-scene", "band_unit_id": "optical:b1", "status": "completed"}],
        "timings": {
            "units": [{
                "workers": [
                    _method_worker(
                        "logical_worker",
                        "2026-08-25T10:00:01Z",
                        "2026-08-25T10:00:02Z",
                        "logical",
                        "logical-host",
                    ),
                ],
            }],
        },
    })

    logical = _partition_method_timings([attempt])["logical"]

    assert logical is not None
    assert logical["worker_count"] == 4
    assert logical["driver_elapsed_sec"] == 11.0
    assert logical["worker_elapsed_sec"] == 8.9
    # Carbon-only compute fields would understate the mixed logical batch.
    for key in (
        "compute_basis",
        "compute_started_at",
        "compute_finished_at",
        "compute_elapsed_sec",
        "compute_worker_count",
        "compute_scene_timings",
    ):
        assert key not in logical


def test_partition_method_timings_mixed_entity_and_carbon_combined_uses_carbon_compute_intervals() -> None:
    attempt = _carbon_batch_attempt()
    entity_worker_1 = _method_worker(
        "raster_worker",
        "2026-08-25T10:00:00Z",
        "2026-08-25T10:00:10Z",
        "entity",
        "entity-host-a",
        [["2026-08-25T10:00:00.000000Z", "2026-08-25T10:00:01.500000Z"]],
    )
    entity_worker_2 = _method_worker(
        "raster_worker",
        "2026-08-25T10:00:00Z",
        "2026-08-25T10:00:10Z",
        "entity",
        "entity-host-b",
        [["2026-08-25T10:00:06.000000Z", "2026-08-25T10:00:07.500000Z"]],
    )
    attempt["runner_result"]["timings"] = {
        "driver": {
            "scope": "raster_batch_driver",
            "started_at": "2026-08-25T10:00:00Z",
            "finished_at": "2026-08-25T10:00:10Z",
            "elapsed_sec": 10.0,
            "attributes": {"partition_method": "entity"},
            "counters": {"ray_task_completed_count": 2},
        },
        "workers": [entity_worker_1, entity_worker_2],
    }

    timing = _partition_method_timings([attempt])
    logical = timing["logical"]
    entity = timing["entity"]

    assert logical is not None and entity is not None
    assert logical["batch_scope"] == "mixed_method_batch"
    assert logical["compute_basis"] == "carbon_compute_union"
    assert logical["compute_elapsed_sec"] == pytest.approx(5.1)
    assert logical["worker_elapsed_sec"] == 8.9
    assert entity["batch_elapsed_sec"] == pytest.approx(3.0)
    # Carbon intervals [1.1, 4.2], [3.7, 5.2], [4.5, 6.2] plus entity
    # [0, 1.5], [6, 7.5] union to [0, 7.5] = 7.5s. The old wall logical
    # window [0.1, 9.0] would have produced 8.9s and included idle gaps.
    assert entity["combined_elapsed_sec"] == pytest.approx(7.5)
