"""Disposable Postgres and a simulated Ray Job API; no cluster traffic."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest
from test_partition_dispatch_budget import _policy
from test_partition_dispatch_fairness import _admit, _fair
from test_partition_dispatch_store import _batch, _enqueue
from test_partition_dispatch_store import attempts as attempts

from cube_web.services import postprocess_dispatcher
from cube_web.services.partition_dispatch_store import PartitionDispatchStore, _lock_budget
from cube_web.services.partition_job_store import PostgresPartitionJobStore
from cube_web.services.postprocess_dispatch_store import (
    PostprocessDispatchStore,
    PostprocessDomainClaim,
    PostprocessJobReceipt,
    PostprocessKey,
    target_fingerprint,
)
from cube_web.services.postprocess_dispatcher import PostprocessDispatcher, RayPostprocessJobControl

TARGET = "http://127.0.0.1:40005"
MANIFEST = "e" * 64
POLICY = _policy(cpu=3000, memory=6144, worker=3, desired=2)


def _current(_cur):
    return True


def _reserve(
    store, kind="quality", business_id="run-1", generation="1", owner="alice",
    *, policy=POLICY, slots=2, max_active=8, fairness=None, guard=_current,
):
    key = PostprocessKey(kind, business_id, generation)
    return store.reserve(
        key, owner=owner, target=TARGET, manifest_sha256=MANIFEST, desired_slots=slots,
        max_active=max_active, lease_seconds=90, policy=policy, claim_is_current=PostprocessDomainClaim(key, owner, guard), fairness=fairness,
    )


def _due(attempts, submission_id):
    with attempts._connect() as conn:
        conn.execute(
            """
            UPDATE postprocess_dispatch_reservation
            SET lease_expires_at = clock_timestamp() - interval '1 second', next_check_at = clock_timestamp()
            WHERE submission_id = %s
            """,
            (submission_id,),
        )


def _receipt(lease, status="RUNNING", **replace_payload):
    return PostprocessJobReceipt(
        target_fingerprint(TARGET),
        {
            "status": status, "metadata": lease.job_metadata(), "type": "SUBMISSION",
            "submission_id": lease.submission_id, **replace_payload,
        },
    )


def test_partition_quality_and_ingest_race_over_same_resource_envelope(attempts):
    _batch(attempts, 1)
    _enqueue(attempts, 1)
    wait = Barrier(3)

    def claim(kind):
        store = PostgresPartitionJobStore(attempts.dsn)
        wait.wait(timeout=10)
        if kind == "partition":
            return PartitionDispatchStore(store).claim(max_active=8, lease_seconds=90, resource_policy=POLICY)
        return _reserve(PostprocessDispatchStore(store), kind, business_id=f"{kind}-same-id")

    with ThreadPoolExecutor(max_workers=3) as workers:
        outcomes = dict(zip(("partition", "quality", "ingest"), workers.map(claim, ("partition", "quality", "ingest"))))
    admitted = [lease for lease in outcomes.values() if lease]
    assert sorted(lease.slot_grant for lease in admitted) == [1, 2]
    assert {lease.slot_resource for lease in admitted} == {"worker"}
    with attempts._connect() as conn:
        grants = conn.execute(
            """
            SELECT resource_reservation FROM partition_dispatch_queue WHERE released_at IS NULL AND reserved_at IS NOT NULL
            UNION ALL
            SELECT resource_reservation FROM postprocess_dispatch_reservation WHERE released_at IS NULL
            """
        ).fetchall()
    assert len(grants) == 2
    assert {key: sum(row[0][key] for row in grants) for key in ("cpu_millis", "memory_mib", "worker")} == {
        "cpu_millis": 3000, "memory_mib": 6144, "worker": 3,
    }


def test_fair_owner_and_total_driver_caps_work_both_directions(attempts):
    resources = _policy(cpu=9000, memory=18432, worker=9, desired=3)
    fair = _fair(owner=1)
    queue = PartitionDispatchStore(attempts)
    post = PostprocessDispatchStore(attempts)
    alice_task = _admit(attempts, 1, "alice", "logical")
    bob_task = _admit(attempts, 2, "bob", "entity")
    quality = _reserve(post, policy=resources, fairness=fair, max_active=2)
    assert quality and quality.slot_grant == 2
    partition = queue.claim(max_active=2, lease_seconds=90, resource_policy=resources, fairness_policy=fair)
    assert partition.task_id == bob_task
    assert not _reserve(post, "ingest", owner="charlie", policy=resources, fairness=fair, max_active=2)
    assert post.request_cancel(quality.key)
    assert post.release_unsubmitted(quality)
    assert not _reserve(post, "ingest", owner="bob", policy=resources, fairness=fair, max_active=2)
    alternate = _policy(cpu=2000, memory=4096, worker=2)
    assert not _reserve(post, "ingest", owner="charlie", policy=alternate, fairness=fair, max_active=2)
    assert queue.claim(max_active=2, lease_seconds=90, resource_policy=resources, fairness_policy=fair).task_id == alice_task


def test_no_same_business_retry_until_positive_terminal_receipt(attempts):
    store = PostprocessDispatchStore(attempts)
    lease = _reserve(store, max_active=1)
    assert lease and store.start_submission(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, _current))
    assert not store.start_submission(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, _current))
    assert not _reserve(store, generation="2", max_active=1)
    assert store.request_cancel(lease.key)
    assert not store.release_unsubmitted(lease)
    _due(attempts, lease.submission_id)
    assert store.claim_due(target="http://127.0.0.1:40006", lease_seconds=90) is None
    recovered = store.claim_due(target=TARGET, lease_seconds=90)
    assert recovered == replace(lease, lease_generation=lease.lease_generation + 1, cancel_requested=True, submission_started=True)
    assert not store.settle(lease, _receipt(lease, "STOPPED"))
    wrong_grant = replace(recovered, slot_grant=1)
    assert not store.settle(wrong_grant, _receipt(wrong_grant, "STOPPED"))
    with pytest.raises(ValueError, match="persisted identity"):
        store.settle(recovered, _receipt(recovered, "STOPPED", metadata={**recovered.job_metadata(), "cube_job_kind": "ingest"}))
    with pytest.raises(ValueError, match="verified terminal"):
        store.settle(recovered, _receipt(recovered))
    assert not _reserve(store, "ingest", max_active=1)
    assert store.settle(recovered, _receipt(recovered, "STOPPED"))
    assert not _reserve(store, max_active=1)  # a terminal generation cannot get a second Ray ID
    retry = _reserve(store, generation="2", max_active=1, slots=1)
    assert retry and retry.submission_id != lease.submission_id and retry.slot_grant == 1


def test_claim_guard_and_pre_submit_cancellation_are_fenced(attempts):
    store = PostprocessDispatchStore(attempts)
    assert not _reserve(store, guard=lambda cur: False)
    lease = _reserve(store)
    assert not store.release_unsubmitted(lease)
    assert not store.start_submission(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, lambda cur: False))
    assert not store.request_cancel(PostprocessKey("quality", "run-1", "older"))
    assert store.request_cancel(lease.key)
    assert not store.start_submission(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, _current))  # stale in-memory lease is harmless
    assert store.release_unsubmitted(lease)
    with attempts._connect() as conn:
        assert conn.execute("SELECT terminal_reason FROM postprocess_dispatch_reservation").fetchall() == [("UNSUBMITTED",)]


def test_an_older_poller_cannot_make_a_fresh_partition_reservation(attempts):
    from psycopg.errors import CheckViolation

    _batch(attempts, 1)
    _enqueue(attempts, 1)
    store = PostprocessDispatchStore(attempts)
    lease = _reserve(store, slots=1)
    assert lease
    with pytest.raises(CheckViolation, match="must account for live postprocess"), attempts._connect() as conn:
        with conn.cursor() as cur:
            _lock_budget(cur)
            cur.execute("UPDATE partition_dispatch_queue SET reserved_at = now() WHERE task_id = 'partition-test-1'")
    # A current dispatcher's transaction counts both jobs and may use the rest.
    partition = PartitionDispatchStore(attempts).claim(max_active=8, lease_seconds=90, resource_policy=POLICY)
    assert partition and partition.slot_grant == 2


def test_lost_post_reply_missing_job_and_stop_ack_keep_budget_until_confirmed_terminal(attempts):
    class Ray:
        address = TARGET
        response = None
        stop_calls = 0

        def lookup(self, lease):
            if isinstance(self.response, Exception):
                raise self.response
            return self.response

        def stop(self, lease):
            self.stop_calls += 1
            return True

    def launch(lease):
        calls.append((lease.submission_id, lease.slot_grant, lease.slot_resource))
        raise TimeoutError("mock timeout after remote accept")

    calls = []
    store = PostprocessDispatchStore(attempts)
    ray = Ray()
    dispatcher = PostprocessDispatcher(store, ray, lease_seconds=90, recheck_seconds=1)
    lease = _reserve(store, max_active=1, slots=1)
    assert dispatcher.submit(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, _current), launch_read_only=launch).outcome == "submission_uncertain"
    assert dispatcher.submit(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, _current), launch_read_only=launch).outcome == "submission_disallowed"
    assert calls == [(lease.submission_id, 1, "worker")]
    assert store.request_cancel(lease.key)

    for response, expected in (
        (None, "remote_missing"),
        (TimeoutError("mock status timeout"), "lookup_uncertain"),
        (_receipt(lease, submission_id="other"), "lookup_uncertain"),
        (
            _receipt(lease, "STOPPED", metadata={**lease.job_metadata(), "cube_postprocess_manifest_sha256": "a" * 64}),
            "lookup_uncertain",
        ),
        (_receipt(lease), "stop_requested"),
        (_receipt(lease, "STOPPED"), "released"),
    ):
        assert not _reserve(store, "ingest", max_active=1)
        _due(attempts, lease.submission_id)
        ray.response = response
        assert dispatcher.reconcile_one().outcome == expected
    assert ray.stop_calls == 1
    assert _reserve(store, "ingest", max_active=1)


def test_ray_control_uses_uncached_positive_identity_and_exact_not_found(monkeypatch):
    class Reply:
        status_code = 404
        text = "proxy not found"

        def json(self):
            return self.payload

    class Jobs:
        def _do_request(self, method, url):
            assert method == "GET"
            queries.append(url)
            return reply

    queries = []
    reply = Reply()
    monkeypatch.setattr(postprocess_dispatcher, "_job_client", lambda address: Jobs())
    from cube_web.services.postprocess_dispatch_store import PostprocessLease

    lease = PostprocessLease(
        PostprocessKey("quality", "run-1", "1"), "alice", "postprocess-quality-fixed-id",
        target_fingerprint(TARGET), MANIFEST, 1, 1, "worker", True, False,
    )
    api = RayPostprocessJobControl(TARGET)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        api.lookup(lease)
    reply.text = f"Job {lease.submission_id} does not exist"
    assert api.lookup(lease) is None
    reply.status_code = 200
    reply.payload = _receipt(lease, "RUNNING").payload
    assert api.lookup(lease).status(lease) == "RUNNING"
    reply.payload = _receipt(lease, "SUCCEEDED").payload
    assert api.lookup(lease).status(lease) == "SUCCEEDED"
    assert queries == [f"/api/jobs/{lease.submission_id}"] * 4


def test_coordinators_can_reconcile_their_exact_business_generation_without_consuming_others(attempts):
    store = PostprocessDispatchStore(attempts)
    quality = _reserve(store, slots=1)
    ingest = _reserve(store, "ingest", slots=1)
    for lease in (quality, ingest):
        assert store.start_submission(lease, claim_is_current=PostprocessDomainClaim(lease.key, lease.owner, _current))
        _due(attempts, lease.submission_id)
    assert store.claim_due(target=TARGET, lease_seconds=90, key=PostprocessKey("ingest", "run-1", "older")) is None
    recovered = store.claim_due(target=TARGET, lease_seconds=90, key=ingest.key)
    assert recovered and recovered.submission_id == ingest.submission_id
    assert store.get_settlement(ingest) is None
    assert store.settle(recovered, _receipt(ingest, "SUCCEEDED"))
    assert store.get_settlement(ingest).status == "SUCCEEDED"  # old local lease may read its durable terminal fact
    assert store.get_settlement(replace(ingest, manifest_sha256="f" * 64)) is None
    assert store.get_settlement(quality) is None
    assert store.claim_due(target=TARGET, lease_seconds=90).submission_id == quality.submission_id
