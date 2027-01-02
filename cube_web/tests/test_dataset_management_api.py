from __future__ import annotations

import time
from threading import Event

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from cube_web.routes.auth import Actor
from cube_web.routes.datasets import create_datasets_router
from cube_web.services.dataset_management import (
    DatasetManagementService,
    InMemoryDatasetManagementRepository,
    ManagedDatasetQuery,
    OpenGaussDatasetManagementRepository,
)
from cube_web.services.partition_service import PartitionTaskStore


def _fixture() -> tuple[TestClient, InMemoryDatasetManagementRepository, dict[str, list]]:
    repository = InMemoryDatasetManagementRepository(
        datasets={
            "dataset-a": {
                "dataset_id": "dataset-a", "dataset_code": "DS-A", "dataset_title": "Optical A",
                "data_type": "optical", "product_type": "L2A", "status": "active",
                "current_output_version": "out-a", "description": "first", "keywords": ["cloud"],
                "created_at": "2026-07-01T00:00:00+00:00", "updated_at": "2026-07-15T00:00:00+00:00",
            },
            "dataset-b": {
                "dataset_id": "dataset-b", "dataset_code": "DS-B", "dataset_title": "Radar B",
                "data_type": "radar", "product_type": "GRD", "status": "active",
                "current_output_version": None, "description": "second", "keywords": [],
                "created_at": "2026-07-02T00:00:00+00:00", "updated_at": "2026-07-16T00:00:00+00:00",
            },
        },
        details={
            "dataset-a": {
                "scenes": [
                    {"scene_id": "scene-a1", "dataset_id": "dataset-a", "scene_key": "A1", "status": "available", "acquisition_time": "2026-06-01T00:00:00+00:00", "source_uri": "s3://cube/a1.tif"},
                    {"scene_id": "scene-a2", "dataset_id": "dataset-a", "scene_key": "A2", "status": "failed", "acquisition_time": "2026-06-02T00:00:00+00:00", "source_uri": "s3://cube/a2.tif"},
                ],
                "assets": [{"scene_id": "scene-a1", "asset_id": "asset-a1", "source_uri": "s3://cube/a1.tif"}],
                "bands": [{"scene_id": "scene-a1", "asset_id": "asset-a1", "band_unit_id": "band-a1-b01", "band_code": "B01"}],
                "outputs": [{"output_version": "out-a", "status": "completed"}],
                "grid": [{"output_id": "grid-a", "space_code": "wx4"}],
                "tiles": [{"output_id": "tile-a", "output_version": "out-a", "status": "ready"}],
                "indexes": [{"output_id": "index-a", "st_code": "wx4-2026"}],
                "ingest-records": [{"ingest_run_id": "ingest-a", "scene_id": "scene-a2", "band_unit_ids": ["band-a2-b01"], "status": "failed", "error_message": "bad tile", "provenance": {"quality_run_id": "quality-a"}}],
                "quality": [{"quality_run_id": "quality-a", "output_version": "out-a", "status": "pass"}],
                "publications": [{"publication_id": "11111111-1111-1111-1111-111111111111", "status": "active"}],
                "provenance": [{"relation_type": "load_batch", "load_batch_id": "load-1", "status": "succeeded"}],
            },
            "dataset-b": {"scenes": []},
        },
    )
    task_store = PartitionTaskStore(max_workers=1)
    repository.task_store = task_store
    hooks: dict[str, list] = {"quality": [], "publish": [], "withdraw": []}

    def quality(dataset_id, actor):
        hooks["quality"].append((dataset_id, actor.username))
        return {"quality_run_id": "quality-new", "dataset_id": dataset_id, "status": "pending"}

    def publish(dataset_id, actor, targets=()):
        hooks["publish"].append((dataset_id, actor.username))
        return {"publication_id": "publication-new", "dataset_id": dataset_id, "status": "active"}

    def withdraw(dataset_id, publication_id, reason, actor):
        hooks["withdraw"].append((dataset_id, publication_id, reason, actor.username))
        return {"publication_id": publication_id, "dataset_id": dataset_id, "status": "withdrawn"}

    service = DatasetManagementService(repository, quality_hook=quality, publish_hook=publish, withdraw_hook=withdraw)
    app = FastAPI()

    @app.middleware("http")
    async def actor(request: Request, call_next):
        role = request.headers.get("x-test-role", "admin")
        request.state.actor = Actor(username=role, role=role)
        return await call_next(request)

    app.include_router(create_datasets_router(service, task_store=task_store), prefix="/v1")
    return TestClient(app), repository, hooks


def _wait_for_task(repository, task_id: str) -> dict:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        task = repository.task_store.get(task_id)
        if task is not None and task.status in {"completed", "failed", "cancelled"}:
            return task.to_dict()
        time.sleep(0.01)
    task = repository.task_store.get(task_id)
    assert task is not None
    return task.to_dict()


def test_list_exposes_scene_aggregates_filters_and_stable_paging() -> None:
    client, _, _ = _fixture()
    response = client.get("/v1/datasets", params={"keyword": "Optical", "data_type": "optical", "page_size": 1})
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert {
        "dataset_id": "dataset-a", "scene_count": 2, "ready_scene_count": 1,
        "failed_scene_count": 1, "ingest_status": "failed", "quality_status": "pass",
        "publish_status": "active", "archived": False,
    }.items() <= body["items"][0].items()
    assert body["summary"] == {
        "dataset_count": 2, "scene_count": 2, "ready_scene_count": 1, "failed_scene_count": 1,
    }
    assert client.get("/v1/datasets", params={"ingest_status": "failed"}).json()["total"] == 1
    assert client.get("/v1/datasets", params={"archived": "true"}).json()["total"] == 0
    invalid = client.get("/v1/datasets", params={"sort_by": "raw_sql"})
    assert invalid.status_code == 422
    assert invalid.json()["detail"]["code"] == "invalid_dataset_query"


def test_all_management_detail_domains_are_paginated() -> None:
    client, _, _ = _fixture()
    details = (
        "scenes", "assets", "bands", "outputs", "grid", "tiles", "indexes",
        "ingest-records", "quality", "publications", "provenance",
    )
    for detail in details:
        response = client.get(f"/v1/datasets/dataset-a/{detail}", params={"page": 1, "page_size": 1})
        assert response.status_code == 200, (detail, response.text)
        assert set(response.json()) == {"items", "total", "page", "page_size"}
        assert response.json()["total"] >= 1
    missing = client.get("/v1/datasets/missing/scenes")
    assert missing.status_code == 404
    assert missing.json()["detail"]["code"] == "dataset_not_found"


def test_dataset_visibility_restrictions_filter_list_detail_and_tiles() -> None:
    client, repository, _ = _fixture()

    repository.replace_hidden_roles("dataset-a", ("NORMAL", "SCIENTIST"), actor="admin")

    normal_headers = {"x-test-role": "NORMAL"}
    assert [row["dataset_id"] for row in client.get("/v1/datasets", headers=normal_headers).json()["items"]] == ["dataset-b"]
    assert client.get("/v1/datasets/dataset-a", headers=normal_headers).status_code == 404
    assert client.get("/v1/datasets/dataset-a/tiles", headers=normal_headers).status_code == 404
    assert client.get("/v1/datasets/dataset-a", headers={"x-test-role": "ADVANCED"}).status_code == 200


def test_admin_replaces_dataset_role_restrictions() -> None:
    client, _, _ = _fixture()

    saved = client.put("/v1/datasets/dataset-a/role-restrictions", json={"hidden_roles": ["普通用户", "SCIENTIST"]})
    assert saved.status_code == 200
    assert saved.json() == {"hidden_roles": ["NORMAL", "SCIENTIST"]}
    assert client.get("/v1/datasets/dataset-a/role-restrictions").json() == saved.json()
    invalid = client.put("/v1/datasets/dataset-a/role-restrictions", json={"hidden_roles": ["guest"]})
    assert invalid.status_code == 422
    assert client.put("/v1/datasets/dataset-a/role-restrictions", json={"hidden_roles": ["ADMIN"]}).status_code == 422
    assert client.get("/v1/datasets/dataset-a/role-restrictions", headers={"x-test-role": "NORMAL"}).status_code == 403


def test_opengauss_role_visibility_filter_uses_dataset_restrictions() -> None:
    condition, params = OpenGaussDatasetManagementRepository._visibility_filter("普通用户")

    assert "dataset_role_restrictions" in condition
    assert params == ("NORMAL",)
    assert OpenGaussDatasetManagementRepository._visibility_filter("ADMIN") == ("", ())


def test_scene_detail_embeds_band_units_for_three_level_management() -> None:
    client, _, _ = _fixture()

    body = client.get("/v1/datasets/dataset-a/scenes", params={"page": 1, "page_size": 20}).json()

    assert body["items"][0]["scene_id"] == "scene-a1"
    assert body["items"][0]["bands"] == [{
        "scene_id": "scene-a1", "asset_id": "asset-a1",
        "band_unit_id": "band-a1-b01", "band_code": "B01",
    }]


def test_tile_and_ingest_detail_rows_expose_the_concrete_quality_record() -> None:
    client, _, _ = _fixture()

    tile = client.get("/v1/datasets/dataset-a/tiles").json()["items"][0]
    ingest = client.get("/v1/datasets/dataset-a/ingest-records").json()["items"][0]

    assert tile["quality_run_id"] == "quality-a"
    assert ingest["quality_run_id"] == "quality-a"


def test_ingest_record_detail_sanitizes_legacy_database_error_and_retry_history() -> None:
    client, repository, _ = _fixture()
    raw = (
        'duplicate key value violates unique constraint "rs_cube_cell_fact_grid_type_grid_level_space_code_time_buck_key" '
        "DETAIL: Key (grid_type, grid_level, space_code, time_bucket, band, cube_version)="
        "(mgrs, 0, 49SFU, 202106, band1, v1) already exists."
    )
    row = repository.details["dataset-a"]["ingest-records"][0]
    row["error_message"] = raw
    row["provenance"]["retry_history"] = [{
        "error_message": raw, "retried_by": "admin",
        "retried_at": "2026-12-22T09:00:00+00:00", "attempt_count": 1,
    }]

    detail = client.get("/v1/datasets/dataset-a/ingest-records").json()["items"][0]
    assert "唯一键冲突" in detail["error_message"]
    history_error = detail["provenance"]["retry_history"][0]["error_message"]
    assert "唯一键冲突" in history_error
    for message in (detail["error_message"], history_error):
        assert "DETAIL:" not in message
        assert "rs_cube_cell_fact" not in message
        assert "49SFU" not in message

    retried = client.post("/v1/datasets/dataset-a/bands/band-a2-b01/ingest-retry", json={})
    assert retried.status_code == 202
    retried_history_error = retried.json()["provenance"]["retry_history"][0]["error_message"]
    assert "唯一键冲突" in retried_history_error
    assert "DETAIL:" not in retried_history_error


def test_metadata_and_scene_reassignment_are_audited() -> None:
    client, repository, _ = _fixture()
    updated = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Optical A revised", "description": "reviewed", "keywords": ["cloud", "2026"],
    })
    assert updated.status_code == 200
    assert updated.json()["dataset_title"] == "Optical A revised"
    assert repository.metadata_audit[-1]["changed_by"] == "admin"
    empty = client.patch("/v1/datasets/dataset-a", json={})
    assert empty.status_code == 422

    moved = client.post("/v1/datasets/dataset-a/scenes/scene-a1/reassign", json={
        "target_dataset_id": "dataset-b", "reason": "metadata correction",
    })
    assert moved.status_code == 200
    assert {
        "scene_id": "scene-a1", "previous_dataset_id": "dataset-a", "dataset_id": "dataset-b",
        "reason": "metadata correction", "changed_by": "admin",
    }.items() <= moved.json().items()
    assert client.get("/v1/datasets/dataset-a/scenes").json()["total"] == 1
    assert client.get("/v1/datasets/dataset-b/scenes").json()["total"] == 1


def test_metadata_expected_timestamp_rejects_stale_tab_and_remains_backwards_compatible() -> None:
    client, repository, _ = _fixture()
    original = client.get("/v1/datasets/dataset-a").json()["updated_at"]
    first = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Tab one", "expected_updated_at": original,
    })
    assert first.status_code == 200
    first_updated = first.json()["updated_at"]
    assert first_updated != original
    assert repository.datasets["dataset-a"]["updated_at"] == first_updated

    stale = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Tab two", "expected_updated_at": original,
    })
    assert stale.status_code == 409
    assert stale.json()["detail"] == {
        "code": "dataset_metadata_conflict",
        "message": "数据集元数据已被其他页面修改，请载入最新内容后再保存",
    }
    assert client.get("/v1/datasets/dataset-a").json()["dataset_title"] == "Tab one"

    second = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Tab two refreshed", "expected_updated_at": first_updated,
    })
    assert second.status_code == 200
    second_updated = second.json()["updated_at"]
    assert second_updated != first_updated
    assert repository.datasets["dataset-a"]["updated_at"] == second_updated

    legacy = client.patch("/v1/datasets/dataset-a", json={"description": "legacy client"})
    assert legacy.status_code == 200
    assert legacy.json()["description"] == "legacy client"
    assert repository.metadata_audit[-1]["changed_at"] == legacy.json()["updated_at"]

    empty_expected = client.patch("/v1/datasets/dataset-a", json={"expected_updated_at": original})
    assert empty_expected.status_code == 422
    invalid_expected = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "bad", "expected_updated_at": "not-a-timestamp",
    })
    assert invalid_expected.status_code == 422


def test_rapid_metadata_edits_advance_subsecond_timestamps() -> None:
    client, repository, _ = _fixture()
    repository.datasets["dataset-a"]["updated_at"] = "2026-07-15T00:00:00.123456+00:00"
    first = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Rapid one", "expected_updated_at": "2026-07-15T00:00:00.123456+00:00",
    })
    second = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Rapid two", "expected_updated_at": first.json()["updated_at"],
    })
    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["updated_at"] != second.json()["updated_at"]
    assert second.json()["updated_at"] > first.json()["updated_at"]
    assert len(first.json()["updated_at"].partition(".")[2]) >= 6
    assert repository.datasets["dataset-a"]["updated_at"] == second.json()["updated_at"]
    stale = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Stale", "expected_updated_at": first.json()["updated_at"],
    })
    assert stale.status_code == 409


def test_metadata_timestamp_comparison_accepts_utc_z_suffix() -> None:
    client, _, _ = _fixture()
    original = client.get("/v1/datasets/dataset-a").json()["updated_at"]
    updated = client.patch("/v1/datasets/dataset-a", json={
        "dataset_title": "Z suffix",
        "expected_updated_at": original.replace("+00:00", "Z"),
    })
    assert updated.status_code == 200
    assert updated.json()["dataset_title"] == "Z suffix"


def test_failed_band_retry_and_actions_use_injected_domain_hooks() -> None:
    client, repository, hooks = _fixture()
    retry = client.post("/v1/datasets/dataset-a/bands/band-a2-b01/ingest-retry", json={})
    assert retry.status_code == 202
    assert retry.json()["status"] == "queued"
    conflict = client.post("/v1/datasets/dataset-a/bands/band-a2-b01/ingest-retry", json={})
    assert conflict.status_code == 409

    assert client.post("/v1/datasets/dataset-a/quality-runs", json={}).status_code == 202
    blocked = client.post("/v1/datasets/dataset-a/publish", json={})
    assert blocked.status_code == 409
    assert blocked.json()["detail"]["message"] == "publication requires completed ingest"
    repository.details["dataset-a"]["ingest-records"].append({
        "ingest_run_id": "ingest-a-completed", "scene_id": "scene-a2", "band_unit_ids": ["band-a2-b02"], "status": "completed"
    })
    assert client.post("/v1/datasets/dataset-a/publish", json={}).status_code == 201
    publication_id = "11111111-1111-1111-1111-111111111111"
    withdrawn = client.post(f"/v1/datasets/dataset-a/publications/{publication_id}/withdraw", json={})
    assert withdrawn.status_code == 200
    assert client.post("/v1/datasets/dataset-a/publications/not-a-uuid/withdraw", json={}).status_code == 422
    assert hooks == {
        "quality": [("dataset-a", "admin")],
        "publish": [("dataset-a", "admin")],
        "withdraw": [("dataset-a", publication_id, "数据管理页面撤回", "admin")],
    }
    unsupported = client.post("/v1/datasets/dataset-b/quality-runs", json={})
    assert unsupported.status_code == 409
    assert unsupported.json()["detail"]["code"] == "dataset_action_conflict"


def test_admin_deletes_one_band_grid_without_touching_other_grid_types() -> None:
    client, repository, _ = _fixture()
    details = repository.details["dataset-a"]
    details["bands"][0]["grid_statuses"] = [{
        "grid_type": "geohash", "grid_level": 5,
        "partition_status": "completed", "quality_status": "pass", "ingest_status": "pending",
    }, {
        "grid_type": "mgrs", "grid_level": 1,
        "partition_status": "completed", "quality_status": "pass", "ingest_status": "pending",
    }]
    details["grid"] = [
        {"output_id": "grid-geohash", "band_unit_id": "band-a1-b01", "grid_type": "geohash"},
        {"output_id": "grid-mgrs", "band_unit_id": "band-a1-b01", "grid_type": "mgrs"},
    ]
    details["tiles"] = [
        {"output_id": "tile-geohash", "source_asset_id": "asset-a1", "band_code": "B01", "grid_type": "geohash"},
        {"output_id": "tile-mgrs", "source_asset_id": "asset-a1", "band_code": "B01", "grid_type": "mgrs"},
    ]
    details["indexes"] = [
        {"output_id": "index-geohash", "source_asset_id": "asset-a1", "band_code": "B01", "grid_type": "geohash"},
        {"output_id": "index-mgrs", "source_asset_id": "asset-a1", "band_code": "B01", "grid_type": "mgrs"},
    ]

    response = client.delete("/v1/datasets/dataset-a/bands/band-a1-b01/grids/geohash")

    assert response.status_code == 202
    task = _wait_for_task(repository, response.json()["task_id"])
    assert task["status"] == "completed"
    assert task["result"]["deleted_statuses"] == 1
    assert task["result"]["deleted_tiles"] == 1
    assert task["result"]["deleted_indexes"] == 1
    assert [row["grid_type"] for row in details["grid"]] == ["mgrs"]
    assert [row["grid_type"] for row in details["tiles"]] == ["mgrs"]
    assert [row["grid_type"] for row in details["indexes"]] == ["mgrs"]
    assert [row["grid_type"] for row in details["bands"][0]["grid_statuses"]] == ["mgrs"]


def test_admin_grid_delete_returns_before_long_running_cleanup_finishes() -> None:
    client, repository, _ = _fixture()
    details = repository.details["dataset-a"]
    details["bands"][0]["grid_statuses"] = [{
        "grid_type": "geohash", "grid_level": 5,
        "partition_status": "completed", "quality_status": "pass", "ingest_status": "pending",
    }]
    started = Event()
    release = Event()
    original_delete = repository.delete_band_grid

    def blocking_delete(dataset_id: str, band_unit_id: str, grid_type: str, *, actor: str) -> dict:
        started.set()
        assert release.wait(timeout=5)
        return original_delete(dataset_id, band_unit_id, grid_type, actor=actor)

    repository.delete_band_grid = blocking_delete  # type: ignore[method-assign]
    response = client.delete("/v1/datasets/dataset-a/bands/band-a1-b01/grids/geohash")

    assert response.status_code == 202
    assert started.wait(timeout=5)
    assert repository.task_store.get(response.json()["task_id"]).status == "running"
    release.set()
    assert _wait_for_task(repository, response.json()["task_id"])["status"] == "completed"


def test_admin_deletes_ingested_band_grid_and_ingest_record() -> None:
    client, repository, _ = _fixture()
    details = repository.details["dataset-a"]
    repository.details["dataset-a"]["bands"][0]["grid_statuses"] = [{
        "grid_type": "geohash", "grid_level": 5,
        "partition_status": "completed", "quality_status": "pass", "ingest_status": "completed",
        "output_version": "out-a",
    }]
    details["grid"] = [{"output_id": "grid-geohash", "band_unit_id": "band-a1-b01", "grid_type": "geohash"}]
    details["tiles"] = [{
        "output_id": "tile-geohash", "output_version": "out-a", "source_asset_id": "asset-a1",
        "band_code": "B01", "grid_type": "geohash",
    }]
    details["indexes"] = [{
        "output_id": "index-geohash", "output_version": "out-a", "source_asset_id": "asset-a1",
        "band_code": "B01", "grid_type": "geohash",
    }]
    details["ingest-records"] = [{
        "ingest_run_id": "ingest-a1", "scene_id": "scene-a1", "output_version": "out-a",
        "band_unit_ids": ["band-a1-b01"], "status": "completed",
    }]

    response = client.delete("/v1/datasets/dataset-a/bands/band-a1-b01/grids/geohash")

    assert response.status_code == 202
    task = _wait_for_task(repository, response.json()["task_id"])
    assert task["status"] == "completed"
    assert task["result"]["deleted_ingest_records"] == 1
    assert details["grid"] == []
    assert details["tiles"] == []
    assert details["indexes"] == []
    assert details["ingest-records"] == []
    assert details["bands"][0]["grid_statuses"] == []


def test_active_grid_workflow_cannot_be_deleted() -> None:
    client, repository, _ = _fixture()
    repository.details["dataset-a"]["bands"][0]["grid_statuses"] = [{
        "grid_type": "geohash", "grid_level": 5,
        "partition_status": "running", "quality_status": "pending", "ingest_status": "pending",
    }]

    response = client.delete("/v1/datasets/dataset-a/bands/band-a1-b01/grids/geohash")

    assert response.status_code == 409
    assert "剖分中" in response.json()["detail"]["message"]


def test_publish_requires_passed_quality_even_after_ingest_completed() -> None:
    client, repository, hooks = _fixture()
    repository.details["dataset-a"]["ingest-records"].append({
        "ingest_run_id": "ingest-completed", "scene_id": "scene-a1", "band_unit_ids": ["band-a1-b01"], "status": "completed"
    })
    repository.details["dataset-a"]["quality"].append({
        "quality_run_id": "quality-failed", "status": "fail"
    })

    response = client.post("/v1/datasets/dataset-a/publish", json={})

    assert response.status_code == 409
    assert response.json()["detail"]["message"] == "publication requires a passing quality decision"
    assert hooks["publish"] == []


def test_archive_preserves_scenes_and_source_objects() -> None:
    client, repository, _ = _fixture()
    before = repository.list_detail("dataset-a", "assets", limit=20, offset=0)[0]
    response = client.post("/v1/datasets/dataset-a/archive", json={"reason": "retention policy"})
    assert response.status_code == 200
    assert response.json()["archived"] is True
    assert repository.list_detail("dataset-a", "assets", limit=20, offset=0)[0] == before
    assert {
        "action": "archive", "reason": "retention policy", "physical_data_deleted": False,
    }.items() <= repository.metadata_audit[-1].items()
    audit_count = len(repository.metadata_audit)
    assert client.post("/v1/datasets/dataset-a/archive", json={"reason": "repeated request"}).status_code == 200
    assert len(repository.metadata_audit) == audit_count


def test_admin_deletes_dataset_and_its_managed_records() -> None:
    """DELETE queues the deletion (202) and the job is observable until it ends.

    The heavy lifting moved from the request to the background worker after a
    790 s synchronous delete stalled the whole database (2026-09-19), so the API
    contract is now "queue + poll" instead of "block until everything is gone".
    """
    client, repository, _ = _fixture()
    details = repository.details["dataset-a"]
    details["load_batches"] = [{"load_batch_id": "load-1", "status": "succeeded"}]
    details["tiles"][0]["tile_uri"] = "s3://cube/partition/dataset-a/versions/out-a/tile.tif"
    details["indexes"][0]["value_ref_uri"] = "s3://cube/partition/dataset-a/versions/out-a/index.json"
    details["tiles"].append({"output_id": "tile-source", "tile_uri": "s3://cube/source/keep.tif"})

    response = client.delete("/v1/datasets/dataset-a")

    assert response.status_code == 202
    body = response.json()
    assert body["dataset_id"] == "dataset-a"
    assert body["status"] in {"queued", "running", "succeeded"}
    deletion_id = body["deletion_id"]

    job = client.get(f"/v1/datasets/deletions/{deletion_id}")
    assert job.status_code == 200
    assert job.json()["status"] == "succeeded"
    assert client.get("/v1/datasets/dataset-a").status_code == 404
    assert client.get("/v1/datasets/dataset-b").status_code == 200
    assert "dataset-a" not in repository.details


def test_deletion_queue_rejects_a_second_request_for_the_same_dataset() -> None:
    client, repository, _ = _fixture()
    repository.deletions["dataset-deletion-inflight"] = {
        "deletion_id": "dataset-deletion-inflight",
        "dataset_id": "dataset-a",
        "dataset_title": "dataset-a",
        "status": "running",
        "requested_by": "admin",
        "requested_at": "2026-09-19T00:00:00+00:00",
        "started_at": "2026-09-19T00:00:01+00:00",
        "finished_at": None,
        "attempt_count": 1,
        "progress": {"deleted_total": 0, "steps": []},
        "result": None,
        "error_message": None,
        "updated_at": "2026-09-19T00:00:01+00:00",
    }

    response = client.delete("/v1/datasets/dataset-a")

    assert response.status_code == 409
    assert "dataset-deletion-inflight" in response.json()["detail"]["message"]
    assert "dataset-a" in repository.datasets


def test_deletion_queue_lists_and_filters_jobs() -> None:
    client, repository, _ = _fixture()
    client.delete("/v1/datasets/dataset-a")

    listed = client.get("/v1/datasets/deletions", params={"page": 1, "page_size": 10})
    assert listed.status_code == 200
    payload = listed.json()
    assert payload["total"] == 1
    assert payload["items"][0]["dataset_id"] == "dataset-a"
    assert payload["items"][0]["status"] == "succeeded"

    filtered = client.get("/v1/datasets/deletions", params={"status": "failed"})
    assert filtered.status_code == 200
    assert filtered.json()["total"] == 0

    missing = client.get("/v1/datasets/deletions/dataset-deletion-missing")
    assert missing.status_code == 404


def test_dataset_delete_waits_for_active_workflows() -> None:
    client, repository, _ = _fixture()
    repository.details["dataset-a"]["outputs"][0]["status"] = "running"

    response = client.delete("/v1/datasets/dataset-a")

    assert response.status_code == 409
    assert "运行中的" in response.json()["detail"]["message"]
    assert "dataset-a" in repository.datasets


def test_dataset_mutations_require_admin() -> None:
    client, repository, hooks = _fixture()
    headers = {"x-test-role": "user"}
    publication_id = "11111111-1111-1111-1111-111111111111"
    requests = (
        client.patch(
            "/v1/datasets/dataset-a",
            json={"dataset_title": "unauthorized"},
            headers=headers,
        ),
        client.post(
            "/v1/datasets/dataset-a/scenes/scene-a1/reassign",
            json={"target_dataset_id": "dataset-b", "reason": "unauthorized"},
            headers=headers,
        ),
        client.post("/v1/datasets/dataset-a/quality-runs", json={}, headers=headers),
        client.post("/v1/datasets/dataset-a/bands/band-a2-b01/ingest-retry", json={}, headers=headers),
        client.post("/v1/datasets/dataset-a/publish", json={}, headers=headers),
        client.post(
            f"/v1/datasets/dataset-a/publications/{publication_id}/withdraw",
            json={},
            headers=headers,
        ),
        client.post(
            "/v1/datasets/dataset-a/archive",
            json={"reason": "unauthorized"},
            headers=headers,
        ),
        client.delete("/v1/datasets/dataset-a", headers=headers),
    )

    assert [response.status_code for response in requests] == [403] * len(requests)
    assert repository.datasets["dataset-a"]["dataset_title"] == "Optical A"
    assert client.get("/v1/datasets/dataset-a", headers=headers).status_code == 200
    assert repository.list_detail("dataset-a", "scenes", limit=20, offset=0)[1] == 2
    assert repository.details["dataset-a"]["ingest-records"][0]["status"] == "failed"
    assert hooks == {"quality": [], "publish": [], "withdraw": []}


def test_opengauss_provenance_uses_formal_domain_relations() -> None:
    sql, params = OpenGaussDatasetManagementRepository._detail_sql("provenance", "dataset-a")
    assert "migration_lineage" not in sql
    assert "load_batch_scenes" in sql
    assert "partition_run_scenes" in sql
    assert "ingest_run_scenes" in sql
    assert "scene_dataset_audit" in sql
    assert len(params) == 6
    tile_sql, _ = OpenGaussDatasetManagementRepository._detail_sql("tiles", "dataset-a")
    index_sql, _ = OpenGaussDatasetManagementRepository._detail_sql("indexes", "dataset-a")
    output_sql, _ = OpenGaussDatasetManagementRepository._detail_sql("outputs", "dataset-a")
    assert "'executor-' || md5(o.task_id)" in output_sql
    assert "migration_lineage" not in tile_sql
    assert "st.st_code" in tile_sql
    assert "i.time_bucket=t.time_bucket" in tile_sql
    assert "partition_quality_runs" in tile_sql
    assert "quality_run_id" in tile_sql
    ingest_sql, _ = OpenGaussDatasetManagementRepository._detail_sql("ingest-records", "dataset-a")
    assert "provenance->>'quality_run_id' AS quality_run_id" in ingest_sql
    assert "migration_lineage" not in index_sql


def test_opengauss_dataset_list_has_no_migration_shadow_filter() -> None:
    sql = OpenGaussDatasetManagementRepository._overview_sql("")
    assert "rs-dataset" not in sql
    assert "legacy_dataset" not in sql


def test_opengauss_native_dataset_status_uses_its_own_partition_identity() -> None:
    overview = OpenGaussDatasetManagementRepository._overview_sql("")
    filters, _ = OpenGaussDatasetManagementRepository._filters(
        ManagedDatasetQuery(quality_status="pass", publish_status="active")
    )
    quality, _ = OpenGaussDatasetManagementRepository._detail_sql("quality", "dataset-a")
    publications, _ = OpenGaussDatasetManagementRepository._detail_sql("publications", "dataset-a")
    assert "pd.dataset_id=d.dataset_id" in overview
    assert "pp.dataset_id=d.dataset_id" in overview
    assert "pd.dataset_id=d.dataset_id" in filters
    assert "pp.dataset_id=d.dataset_id" in filters
    assert "d.dataset_id=q.dataset_id" in quality
    assert "d.dataset_id=p.dataset_id" in publications


def test_opengauss_native_dataset_details_use_own_partition_identity() -> None:
    for detail in ("outputs", "grid", "tiles", "indexes", "quality", "publications"):
        sql, _ = OpenGaussDatasetManagementRepository._detail_sql(detail, "dataset-native")
        assert "legacy_partition_dataset_id" not in sql


def test_opengauss_dataset_summary_uses_same_canonical_filter() -> None:
    filter_sql = OpenGaussDatasetManagementRepository._canonical_dataset_filter("d")
    assert filter_sql == "TRUE"
