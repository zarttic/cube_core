"""In-process Web, isolated PostgreSQL, and fake Ray; no external service calls."""
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from test_partition_dataset_workflow import FakeDomainStore, FakeRunner
from test_partition_dispatch_store import _check_again, _FakeRayJobs
from test_partition_dispatch_store import attempts as attempts

from cube_web.routes.auth import Actor
from cube_web.routes.partition import create_partition_router
from cube_web.routes.scene_partition import create_scene_partition_router
from cube_web.services.partition_contracts import StrictPartitionRequest
from cube_web.services.partition_dispatch_store import DURABLE_DISPATCH_PAYLOAD_KEY
from cube_web.services.partition_dispatcher import PartitionDispatcher
from cube_web.services.partition_job_store import PostgresPartitionJobStore
from cube_web.services.partition_service import PartitionService
from cube_web.services.partition_workflow import PartitionWorkflowService
from cube_web.services.scene_contracts import ScenePartitionRunRequest
from cube_web.services.scene_domain_schema import apply_scene_domain_schema
from cube_web.services.scene_repository import OpenGaussSceneRepository, PartitionRunClaimLost
from cube_web.services.scene_service import SceneDomainService


def _seed_target(store: PostgresPartitionJobStore, name: str) -> dict[str, Any]:
    with store._connect() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO datasets (dataset_id,dataset_code,dataset_title,data_type) VALUES (%s,%s,%s,'optical')",
            (name, name, name),
        )
        cur.execute(
            """
            INSERT INTO scenes (scene_id,dataset_id,scene_key,identity_key,source_uri,checksum,bbox,crs,acquisition_time)
            VALUES (%s,%s,%s,%s,'s3://fixture/never-read.tif',%s,'[100,20,101,21]','EPSG:4326','2026-01-01T00:00:00Z')
            """,
            (f"scene-{name}", name, name, name, "a" * 64),
        )
        cur.execute(
            """
            INSERT INTO scene_assets (scene_id,asset_id,source_uri,cog_uri,asset_role,source_kind,source_format,checksum,bbox,crs)
            VALUES (%s,%s,'s3://fixture/never-read.tif','s3://fixture/never-read.tif','data','cog','cog',%s,'[100,20,101,21]','EPSG:4326')
            """,
            (f"scene-{name}", f"asset-{name}", "a" * 64),
        )
        cur.execute(
            """
            INSERT INTO scene_bands (scene_id,asset_id,band_unit_id,band_code,band_name,band_type,display_order)
            VALUES (%s,%s,%s,'B04','Red','spectral',1)
            """,
            (f"scene-{name}", f"asset-{name}", f"band-{name}"),
        )
        cur.execute(
            "INSERT INTO load_batches (load_batch_id,batch_name,status) VALUES (%s,%s,'succeeded')",
            (f"load-{name}", name),
        )
        cur.execute(
            """
            INSERT INTO load_batch_scenes (load_batch_id,scene_id,source_asset_id,source_uri,load_status)
            VALUES (%s,%s,%s,'s3://fixture/never-read.tif','succeeded')
            """,
            (f"load-{name}", f"scene-{name}", f"asset-{name}"),
        )
        conn.commit()
    return {
        "partition_run_id": f"run-{name}",
        "source_batch_ids": [f"load-{name}"],
        "datasets": [{
            "dataset_id": name,
            "scene_ids": [f"scene-{name}"],
            "band_unit_ids": [f"band-{name}"],
            "partition": {"grid_type": "geohash", "requested_grid_level": 4, "partition_method": "logical"},
        }],
    }


class _NeverDirectRay:
    def submit(self, task_id):
        pytest.fail(f"Web must not directly submit durable attempt {task_id}")


class Harness:
    def __init__(self, attempts: PostgresPartitionJobStore, monkeypatch):
        self.attempts = attempts
        self.domain = FakeDomainStore()
        self.runner = FakeRunner()
        self.repo = OpenGaussSceneRepository(attempts.dsn)
        with attempts._connect() as conn:
            apply_scene_domain_schema(conn)
        monkeypatch.setenv("CUBE_WEB_PARTITION_EXECUTOR", "ray_job")
        monkeypatch.setenv("CUBE_WEB_DURABLE_PARTITION_ADMISSION", "1")
        monkeypatch.setenv("CUBE_WEB_DISPATCH_ADMISSION_LIMIT", "1")
        monkeypatch.setenv("CUBE_WEB_RAY_BATCH_SCHEDULER", "0")

    def web(self):
        app = FastAPI()

        @app.middleware("http")
        async def inject_test_actor(request: Request, call_next):
            request.state.actor = Actor(username="test-user", role=request.headers.get("x-test-role", "ADMIN"))
            return await call_next(request)

        store = PostgresPartitionJobStore(self.attempts.dsn)
        service = PartitionService()
        workflow = PartitionWorkflowService(
            service, store, domain_store=self.domain, runner=self.runner, ray_job_submitter=_NeverDirectRay(),
            scene_repository=self.repo,
        )
        scene = SceneDomainService(self.repo, workflow)
        app.include_router(create_scene_partition_router(scene), prefix="/v1")
        app.include_router(create_partition_router(service, workflow, scene), prefix="/v1")
        return TestClient(app), workflow

    def dispatcher(self, workflow, ray):
        return PartitionDispatcher(
            workflow.store, ray, max_active=1, recheck_seconds=5, lease_seconds=60,
            reconcile_terminal=workflow.reconcile_deferred_terminal,
        )


def test_initial_run_is_bound_before_dispatch_and_survives_web_restart(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "scene-a")
    with h.web()[0] as web:
        assert web.post("/v1/partition/runs", json=payload, headers={"x-test-role": "NORMAL"}).status_code == 403
        accepted = web.post("/v1/partition/runs", json=payload)
        assert accepted.status_code == 202, accepted.text
        task = accepted.json()["task_id"]
        assert accepted.json()["status"] == "queued"
    assert h.repo.get_partition_run_task_id("run-scene-a") == task

    restarted, workflow = h.web()
    assert workflow.reconcile_orphaned_tasks() == 0
    with restarted as web:
        assert web.get(f"/v1/partition/tasks/{task}").json()["status"] == "queued"
        assert web.post("/v1/partition/runs", json=payload).json()["task_id"] == task
        # Same run ID, different payload is not silently accepted.
        changed = {**payload, "worker_container_limit": 2}
        assert web.post("/v1/partition/runs", json=changed).status_code == 422

    class _ExecuteOnce(_FakeRayJobs):
        def submit(self, task_id):
            assert h.repo.get_partition_run_task_id("run-scene-a") == task_id
            returned_id = super().submit(task_id)
            assert workflow.store.start_attempt(task_id)
            assert not workflow.store.start_attempt(task_id)
            payload = {
                k: v for k, v in workflow.store.get_attempt(task_id)["payload"].items()
                if k not in {DURABLE_DISPATCH_PAYLOAD_KEY, "strict_partition_request", "dataset_partitions"}
            }
            request = StrictPartitionRequest.model_validate(payload)
            result = workflow.run(task_id=task_id, request=request)
            workflow.on_task_succeeded(task_id, result)
            self.remote[task_id] = "SUCCEEDED"
            return returned_id

    ray = _ExecuteOnce()
    dispatcher = h.dispatcher(workflow, ray)
    assert dispatcher.step().outcome == "submitted"
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT status FROM partition_runs WHERE partition_run_id = %s", (payload["partition_run_id"],))
        assert cursor.fetchone() == ("queued",)  # Worker result is committed; dispatcher alone projects terminal.
    _check_again(attempts, task)
    assert dispatcher.step().outcome == "released"
    assert len(h.domain.completed) == 1 and len(h.runner.calls) == 1
    assert h.repo.get_partition_run_task_id("run-scene-a") == task
    assert workflow.get_task(task).status == "completed"
    assert ray.submissions == [task]
    with h.web()[0] as web:
        request_for_repeat = {**payload, "partition_run_id": "run-repeat"}
        assert web.post("/v1/partition/runs", json=request_for_repeat).status_code == 409
        assert web.post(f"/v1/partition/tasks/{task}/retry").status_code == 409


def test_backpressure_can_retry_same_id_after_preclaim_cancellation(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    one = _seed_target(attempts, "a")
    two = _seed_target(attempts, "b")
    with h.web()[0] as web:
        task_one = web.post("/v1/partition/runs", json=one).json()["task_id"]
        refused = web.post("/v1/partition/runs", json=two)
        assert refused.status_code == 429 and refused.headers["retry-after"] == "5"
        assert attempts.get_batch(two["partition_run_id"])["attempt_count"] == 0
        assert h.repo.get_partition_run_task_id(two["partition_run_id"]) is None
        assert web.post(f"/v1/partition/tasks/{task_one}/cancel").json()["status"] == "cancelled"
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status FROM partition_runs WHERE partition_run_id = %s", (one["partition_run_id"],))
            assert cursor.fetchone() == ("cancelled",)
            cursor.execute(
                "SELECT status FROM partition_run_submissions WHERE partition_run_id = %s",
                (one["partition_run_id"],),
            )
            assert cursor.fetchone() == ("cancelled",)
            cursor.execute("SELECT terminal_reason FROM partition_dispatch_queue WHERE task_id = %s", (task_one,))
            assert cursor.fetchone() == ("CANCELLED_BEFORE_CLAIM",)
        accepted = web.post("/v1/partition/runs", json=two)
        assert accepted.status_code == 202, accepted.text
        assert attempts.get_batch(two["partition_run_id"])["attempt_count"] == 1


def test_ambiguous_post_cancel_keeps_attempt_nonterminal_until_verified_stop(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    one = _seed_target(attempts, "a")
    two = _seed_target(attempts, "b")
    web, workflow = h.web()
    ray = _FakeRayJobs()
    ray.lose_submit_reply = True
    dispatcher = h.dispatcher(workflow, ray)
    with web:
        task = web.post("/v1/partition/runs", json=one).json()["task_id"]
        assert dispatcher.step().outcome == "submission_uncertain"
        assert web.post(f"/v1/partition/tasks/{task}/terminate").json()["status"] == "cancel_requested"
        assert not attempts.start_attempt(task)
        ray.hide_next_lookup = True
        _check_again(attempts, task)
        assert dispatcher.step().outcome == "remote_missing"
        assert web.post("/v1/partition/runs", json=two).status_code == 429
        _check_again(attempts, task)
        assert dispatcher.step().outcome == "stop_requested"
        assert web.get(f"/v1/partition/tasks/{task}").json()["status"] == "cancel_requested"
        assert web.post("/v1/partition/runs", json=two).status_code == 429
        ray.remote[task] = "STOPPED"
        _check_again(attempts, task)
        assert dispatcher.step().outcome == "released"
        assert web.get(f"/v1/partition/tasks/{task}").json()["status"] == "cancelled"
        assert web.post("/v1/partition/runs", json=two).status_code == 202
    assert ray.submissions == [task]
    assert len(h.domain.completed) == 0


def test_scene_bind_failure_rolls_back_attempt_enqueue_and_projection(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "a")
    real_bind = h.repo.bind_initial_partition_task_in_transaction

    def fail_after_writing(cursor, run_id, task_id, **kwargs):
        real_bind(cursor, run_id, task_id, **kwargs)
        raise PartitionRunClaimLost("synthetic bind failure after writes")

    with h.web()[0] as web:
        with monkeypatch.context() as patches:
            patches.setattr(h.repo, "bind_initial_partition_task_in_transaction", fail_after_writing)
            rejected = web.post("/v1/partition/runs", json=payload)
            assert rejected.status_code == 409
        assert h.repo.get_partition_run_task_id(payload["partition_run_id"]) is None
        assert attempts.get_batch(payload["partition_run_id"])["attempt_count"] == 0
        accepted = web.post("/v1/partition/runs", json=payload)
        assert accepted.status_code == 202, accepted.text
        assert attempts.get_batch(payload["partition_run_id"])["attempt_count"] == 1



def test_expired_prebinding_claim_can_be_retried_and_old_writer_cannot_fail_it(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "a")
    run = h.repo.create_partition_run(ScenePartitionRunRequest.model_validate(payload), dispatch_initial_only=True)
    run_id = payload["partition_run_id"]
    old_claim = run["attributes"]["claim_token"]
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute(
            """
            UPDATE partition_runs
            SET attributes = attributes || '{"claim_expires_at": "2024-01-01T00:00:00Z"}'::jsonb
            WHERE partition_run_id = %s
            """,
            (run_id,),
        )
        conn.commit()
    with h.web()[0] as restarted:
        response = restarted.post("/v1/partition/runs", json=payload)
        assert response.status_code == 202, response.text
        task = response.json()["task_id"]
        h.repo.fail_partition_run(run_id, "old process resumed", expected_claim_token=old_claim)
        assert restarted.post("/v1/partition/runs", json=payload).json()["task_id"] == task
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status FROM partition_runs WHERE partition_run_id = %s", (run_id,))
            assert cursor.fetchone() == ("queued",)


@pytest.mark.parametrize("already_terminal", [False, True])
def test_fresh_durable_run_cannot_return_or_reuse_unrelated_legacy_batch(attempts, monkeypatch, already_terminal) -> None:
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "a")
    run_id = payload["partition_run_id"]
    attempts.ensure_runtime_batch(batch_id=run_id, batch_name=run_id, data_type="optical", payload={})
    attempts.create_attempt(task_id="other-legacy-task", batch_id=run_id, operation="test_run", payload={})
    if already_terminal:
        assert attempts.start_attempt("other-legacy-task")
        attempts.succeed_attempt("other-legacy-task", {"status": "completed"})
    with h.web()[0] as web:
        response = web.post("/v1/partition/runs", json=payload)
        assert response.status_code == 409
        assert "conflicts" in response.json()["detail"]
    assert h.repo.get_partition_run_task_id(run_id) is None
    assert attempts.get_batch(run_id)["attempt_count"] == 1
    assert attempts.get_attempt("other-legacy-task")["status"] == ("succeeded" if already_terminal else "queued")


def test_remote_terminal_does_not_release_before_scene_projection_recovers(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    one = _seed_target(attempts, "a")
    two = _seed_target(attempts, "b")
    web, workflow = h.web()
    ray = _FakeRayJobs()
    dispatcher = h.dispatcher(workflow, ray)
    with web:
        task = web.post("/v1/partition/runs", json=one).json()["task_id"]
        assert dispatcher.step().outcome == "submitted"
        assert attempts.start_attempt(task)
        attempts.succeed_attempt(task, {"status": "completed"})
        ray.remote[task] = "SUCCEEDED"
        _check_again(attempts, task)
        with monkeypatch.context() as patches:
            def failed_projection(*args, **kwargs):
                raise RuntimeError("isolated transient scene projection write failure")
            patches.setattr(h.repo, "update_partition_task", failed_projection)
            assert dispatcher.step().outcome == "business_reconcile_needed"
            assert web.post("/v1/partition/runs", json=two).status_code == 429
        _check_again(attempts, task)
        assert dispatcher.step().outcome == "released"
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status FROM partition_runs WHERE partition_run_id = %s", (one["partition_run_id"],))
            assert cursor.fetchone() == ("completed",)
        assert web.post("/v1/partition/runs", json=two).status_code == 202


def test_new_id_can_replace_failed_unbound_stub_but_old_request_cannot_reclaim_it(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    one = _seed_target(attempts, "a")
    blocked = _seed_target(attempts, "b")
    replacement = {**blocked, "partition_run_id": "replacement-for-b"}
    with h.web()[0] as web:
        first = web.post("/v1/partition/runs", json=one).json()["task_id"]
        assert web.post("/v1/partition/runs", json=blocked).status_code == 429
        assert web.post(f"/v1/partition/tasks/{first}/cancel").status_code == 200
        accepted = web.post("/v1/partition/runs", json=replacement)
        assert accepted.status_code == 202, accepted.text
        assert web.post("/v1/partition/runs", json=blocked).status_code == 409
    assert h.repo.get_partition_run_task_id(blocked["partition_run_id"]) is None
    assert h.repo.get_partition_run_task_id(replacement["partition_run_id"]) == accepted.json()["task_id"]


def test_terminal_scene_mismatch_is_held_instead_of_releasing(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    one = _seed_target(attempts, "a")
    two = _seed_target(attempts, "b")
    web, workflow = h.web()
    ray = _FakeRayJobs()
    dispatcher = h.dispatcher(workflow, ray)
    with web:
        task = web.post("/v1/partition/runs", json=one).json()["task_id"]
        assert dispatcher.step().outcome == "submitted"
        assert web.post(f"/v1/partition/tasks/{task}/cancel").json()["status"] == "cancel_requested"
        # Simulate an old or external projector delivering a contradictory
        # completed SceneRun. New durable drivers never project terminal raw results.
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("UPDATE partition_runs SET status = 'completed' WHERE partition_run_id = %s", (one["partition_run_id"],))
            conn.commit()
        ray.remote[task] = "STOPPED"
        _check_again(attempts, task)
        assert dispatcher.step().outcome == "business_reconcile_needed"
        assert attempts.get_attempt(task)["status"] == "cancelled"
        assert web.post("/v1/partition/runs", json=two).status_code == 429


def test_missing_binding_never_uses_legacy_batch_id_as_projection_target(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "a")
    run_id = payload["partition_run_id"]
    web, workflow = h.web()
    ray = _FakeRayJobs()
    dispatcher = h.dispatcher(workflow, ray)
    with web:
        task = web.post("/v1/partition/runs", json=payload).json()["task_id"]
    assert dispatcher.step().outcome == "submitted"
    assert attempts.start_attempt(task)
    attempts.succeed_attempt(task, {"status": "completed"})
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("UPDATE partition_runs SET attributes = attributes - 'task_id' WHERE partition_run_id = %s", (run_id,))
        conn.commit()
    ray.remote[task] = "SUCCEEDED"
    _check_again(attempts, task)
    assert dispatcher.step().outcome == "business_reconcile_needed"
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT status FROM partition_runs WHERE partition_run_id = %s", (run_id,))
        assert cursor.fetchone() == ("queued",)


def test_missing_binding_preclaim_cancel_does_not_notify_legacy_projection(attempts, monkeypatch) -> None:
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "a")
    run_id = payload["partition_run_id"]
    web, workflow = h.web()
    with web:
        task = web.post("/v1/partition/runs", json=payload).json()["task_id"]
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("UPDATE partition_runs SET attributes = attributes - 'task_id' WHERE partition_run_id = %s", (run_id,))
            conn.commit()
        assert web.post(f"/v1/partition/tasks/{task}/cancel").json()["status"] == "cancelled"
    dispatcher = h.dispatcher(workflow, _FakeRayJobs())
    assert dispatcher.step().outcome == "business_reconcile_needed"
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT status FROM partition_runs WHERE partition_run_id = %s", (run_id,))
        assert cursor.fetchone() == ("queued",)
        cursor.execute("SELECT released_at FROM partition_dispatch_queue WHERE task_id = %s", (task,))
        assert cursor.fetchone() == (None,)


def test_durable_scene_cancelled_attempt_can_retry_after_settlement(attempts, monkeypatch):
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "retry-cancelled")
    run = payload["partition_run_id"]
    web, workflow = h.web()
    with web:
        original = web.post("/v1/partition/runs", json=payload).json()["task_id"]
        assert web.post(f"/v1/partition/tasks/{original}/cancel").json()["status"] == "cancelled"
        # Keep one well-defined entry point. The generic legacy rebinder stays gated.
        assert web.post(f"/v1/partition/tasks/{original}/retry").status_code == 409
        response = web.post(f"/v1/partition/runs/{run}/retry-failed")
        assert response.status_code == 202, response.text
        replacement = response.json()["task_id"]
        assert replacement != original
        assert web.post(f"/v1/partition/runs/{run}/retry-failed").status_code == 409
    assert workflow.store.get_attempt(replacement)["requested_by"] == "test-user"
    assert workflow.store.get_attempt(replacement)["source_task_id"] == original
    assert h.repo.get_partition_run_task_id(run) == replacement
    ray = _FakeRayJobs()
    assert h.dispatcher(workflow, ray).step().task_id == replacement
    assert ray.submissions == [replacement]


def test_durable_retry_does_not_rebind_while_prior_terminal_still_reserved(attempts, monkeypatch):
    h = Harness(attempts, monkeypatch)
    monkeypatch.setenv("CUBE_WEB_DISPATCH_ADMISSION_LIMIT", "2")
    payload = _seed_target(attempts, "retry-held")
    run = payload["partition_run_id"]
    web, workflow = h.web()
    with web:
        original = web.post("/v1/partition/runs", json=payload).json()["task_id"]
        ray = _FakeRayJobs()
        scheduler = h.dispatcher(workflow, ray)
        assert scheduler.step().outcome == "submitted"
        ray.remote[original] = "FAILED"
        assert workflow.reconcile_deferred_terminal(original, "FAILED")
        assert web.post(f"/v1/partition/runs/{run}/retry-failed").status_code == 409
        assert h.repo.get_partition_run_task_id(run) == original
        assert len(workflow.store.list_attempts(run)) == 1
        _check_again(attempts, original)
        assert scheduler.step().outcome == "released"
        accepted = web.post(f"/v1/partition/runs/{run}/retry-failed")
        assert accepted.status_code == 202, accepted.text
        assert h.repo.get_partition_run_task_id(run) == accepted.json()["task_id"]


def test_durable_retry_skips_completed_output_even_if_projection_looks_cancelled(attempts, monkeypatch):
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "hidden-committed")
    run = payload["partition_run_id"]
    web, workflow = h.web()
    with web:
        original = web.post("/v1/partition/runs", json=payload).json()["task_id"]
        assert web.post(f"/v1/partition/tasks/{original}/cancel").json()["status"] == "cancelled"
        before = workflow.store.get_batch(run)
        with attempts._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO partition_output_versions (
                    dataset_id,output_version,task_id,grid_type,requested_grid_level,
                    requested_grid_level_name,partition_method,status,object_prefix,completed_at
                ) VALUES ('hidden-committed','committed-fixture',%s,'geohash',4,'4',
                          'logical','completed','s3://fixture/committed',now())
                """,
                (original,),
            )
            cur.execute(
                "UPDATE scene_assets SET cog_uri='s3://fixture/new-unaccepted.tif' WHERE asset_id='asset-hidden-committed'"
            )
            conn.commit()
        rejected = web.post(f"/v1/partition/runs/{run}/retry-failed")
        assert rejected.status_code == 409, rejected.text
        assert workflow.store.get_batch(run)["normalized_payload"] == before["normalized_payload"]
        assert workflow.store.get_batch(run)["attempt_count"] == before["attempt_count"]
        assert len(workflow.store.list_attempts(run)) == 1
        assert h.repo.get_partition_run_task_id(run) == original


def test_durable_retry_fails_closed_if_prior_settlement_receipt_is_missing(attempts, monkeypatch):
    h = Harness(attempts, monkeypatch)
    payload = _seed_target(attempts, "missing-retry-receipt")
    run = payload["partition_run_id"]
    web, workflow = h.web()
    with web:
        original = web.post("/v1/partition/runs", json=payload).json()["task_id"]
        assert web.post(f"/v1/partition/tasks/{original}/cancel").json()["status"] == "cancelled"
        with attempts._connect() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM partition_dispatch_queue WHERE task_id = %s", (original,))
            conn.commit()
        rejected = web.post(f"/v1/partition/runs/{run}/retry-failed")
        assert rejected.status_code == 409, rejected.text
        assert h.repo.get_partition_run_task_id(run) == original
        assert len(workflow.store.list_attempts(run)) == 1
