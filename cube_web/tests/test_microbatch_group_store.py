"""Group lease admission and recovery on disposable PostgreSQL with fake Ray."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest
from test_deferred_scene_admission import Harness
from test_partition_dispatch_fairness import RESOURCES, _fair
from test_partition_dispatch_store import attempts as attempts
from test_partition_microbatch import PROFILE, _auth_web, _signed, _submit, _target

from cube_web.services.microbatch_group_poller import MicrobatchGroupPoller
from cube_web.services.microbatch_group_store import GroupJobReceipt, MicrobatchGroupStore, VerifiedImmutableObject
from cube_web.services.partition_dispatch_store import PartitionDispatchStore
from cube_web.services.partition_job_store import PostgresPartitionJobStore

RAY_TARGET = "a" * 64


def _receipt(group, status):
    return GroupJobReceipt(
        group.ray_target_fingerprint, group.group_id, group.submission_id, group.manifest_fingerprint(),
        status, "SUBMISSION", "partition_microbatch",
    )


def _fixtures(attempts, monkeypatch, *, other=False):
    h = Harness(attempts, monkeypatch)
    with _auth_web(h, monkeypatch) as web:
        first = _submit(web, _target(attempts, "one"))
        second = _submit(web, _target(attempts, "two"))
        third = _submit(
            web, _target(attempts, "three"), _signed(username="different", sub="different"),
        ) if other else None
    with attempts._connect() as conn:
        rows = conn.execute("SELECT asset_uri,checksum FROM partition_dispatch_microbatch_eligibility").fetchall()
    proofs = {
        uri: VerifiedImmutableObject(PROFILE.realm(), uri, checksum, f"immutable-test-version-{n}")
        for n, (uri, checksum) in enumerate(rows)
    }
    return h, (first, second), third, proofs


def _reserve(store, tasks, proofs, *, max_active=2):
    return store.reserve(
        tasks, profile=PROFILE, verified_sources=proofs, resource_policy=RESOURCES, fairness_policy=_fair(owner=1),
        max_active=max_active, max_cost=80, lease_seconds=90, ray_target_fingerprint=RAY_TARGET,
    )


def _rows(attempts):
    with attempts._connect() as conn:
        return conn.execute(
            "SELECT task_id, microbatch_group_id, microbatch_is_anchor, slot_grant, released_at IS NOT NULL "
            "FROM partition_dispatch_queue ORDER BY created_at,task_id",
        ).fetchall()


def _due(attempts, group):
    with attempts._connect() as conn:
        conn.execute(
            "UPDATE partition_dispatch_microbatch_groups SET next_check_at = clock_timestamp() - interval '1 second', "
            "lease_expires_at = clock_timestamp() - interval '1 second' WHERE group_id=%s",
            (group.group_id,),
        )


def test_reserve_same_fair_head_and_one_shared_driver_across_processes(attempts, monkeypatch):
    _, tasks, peer, proofs = _fixtures(attempts, monkeypatch, other=True)
    barrier = Barrier(2)

    def _concurrent(_):
        store = MicrobatchGroupStore(PostgresPartitionJobStore(attempts.dsn))
        store.ensure_schema()
        barrier.wait(timeout=10)
        return _reserve(store, tasks, proofs)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(_concurrent, range(2)))
    held, = [item for item in results if item is not None]
    assert held.task_ids == tasks and held.slot_grant == 1 and held.submission_id not in tasks
    assert _rows(attempts) == [
        (tasks[0], held.group_id, True, 1, False),
        (tasks[1], held.group_id, False, None, False),
        (peer, None, False, None, False),
    ]
    assert PartitionDispatchStore(attempts).claim(max_active=2, lease_seconds=90) is None  # conflicting policies
    compatible = PartitionDispatchStore(attempts).claim(
        max_active=2, lease_seconds=90, resource_policy=RESOURCES, fairness_policy=_fair(owner=1),
    )
    assert compatible.task_id == peer
    assert attempts.get_attempt(tasks[0])["status"] == attempts.get_attempt(tasks[1])["status"] == "queued"


def test_missing_or_wrong_physical_proof_and_changed_catalog_remain_singletons(attempts, monkeypatch):
    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group = MicrobatchGroupStore(attempts)
    assert _reserve(group, tasks, None) is None
    assert _reserve(group, tasks, {}) is None
    wrong = {k: replace(v, realm="not-issued-for-this-tenant") for k, v in proofs.items()}
    assert _reserve(group, tasks, wrong) is None
    with attempts._connect() as conn:
        conn.execute("UPDATE scene_assets SET cog_uri='s3://fixture/changed.tif' WHERE asset_id='asset-two'")
    assert _reserve(group, tasks, proofs) is None
    queued = PartitionDispatchStore(attempts).claim(max_active=2, lease_seconds=90)
    assert queued.task_id == tasks[0]


def test_stale_group_lease_cannot_release_and_unsubmitted_drops_back_to_singleton(attempts, monkeypatch):
    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    first = MicrobatchGroupStore(attempts)
    group = _reserve(first, tasks, proofs)
    _due(attempts, group)
    restarted = MicrobatchGroupStore(PostgresPartitionJobStore(attempts.dsn))
    inherited = restarted.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert inherited == replace(group, generation=2)
    assert not restarted.release_unsubmitted(group)
    assert not restarted.confirm(replace(inherited, task_ids=tuple(reversed(tasks))))
    assert not restarted.release_terminal(inherited)
    assert restarted.release_unsubmitted(inherited)
    assert _reserve(restarted, tasks, proofs) is None
    assert PartitionDispatchStore(attempts).claim(max_active=2, lease_seconds=90).task_id in tasks


def test_lost_group_post_no_release_no_parent_stop_and_distinct_terminal_projection(attempts, monkeypatch):
    h, tasks, peer, proofs = _fixtures(attempts, monkeypatch, other=True)
    group_db = MicrobatchGroupStore(attempts)
    lease = _reserve(group_db, tasks, proofs, max_active=1)
    _, workflow = h.web()

    class FakeRay:
        target_fingerprint = RAY_TARGET
        remote = {}
        submissions = []

        def lookup(self, group):
            assert group.task_ids == tasks and group.source_versions == lease.source_versions
            status = self.remote.get(group.submission_id)
            return _receipt(group, status) if status else None

        def submit(self, group):
            self.submissions.append(group.submission_id)
            self.remote[group.submission_id] = "RUNNING"
            raise TimeoutError("isolated fake Ray accepted before response was lost")

    ray = FakeRay()
    poller = MicrobatchGroupPoller(
        group_db, ray, verify_launch=lambda _group: True, reconcile_member=workflow.reconcile_deferred_terminal,
        recheck_seconds=10,
    )
    assert poller.run(lease).outcome == "submission_uncertain"
    assert ray.submissions == [lease.submission_id]
    _due(attempts, lease)
    recovered = MicrobatchGroupStore(PostgresPartitionJobStore(attempts.dsn)).reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert recovered.submission_started and not recovered.confirmed and recovered.slot_grant == lease.slot_grant
    assert not group_db.release_unsubmitted(recovered)
    first = h.web()[1]
    assert first.cancel_task(tasks[0])["status"] == "cancelled"
    assert first.store.get_attempt(tasks[1])["status"] == "queued"
    assert poller.run(recovered).outcome == "remote_active"
    affected = _rows(attempts)[:2]
    assert all(row[1] == lease.group_id and not row[4] for row in affected)
    blocked = PartitionDispatchStore(attempts).claim(
        max_active=1, lease_seconds=90, resource_policy=RESOURCES, fairness_policy=_fair(owner=1),
    )
    assert blocked is None
    _due(attempts, lease)
    retired = group_db.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert retired.confirmed and not group_db.release_terminal(retired)
    ray.remote[lease.submission_id] = "FAILED"
    assert poller.run(retired).outcome == "released"
    assert attempts.get_attempt(tasks[0])["status"] == "cancelled"
    assert attempts.get_attempt(tasks[1])["status"] == "queued"  # never entered; singleton fallback
    assert ray.submissions == [lease.submission_id]
    assert _rows(attempts)[:2] == [
        (tasks[0], lease.group_id, True, 1, True),
        (tasks[1], None, False, None, False),
    ]
    assert PartitionDispatchStore(attempts).claim(
        max_active=1, lease_seconds=90, resource_policy=RESOURCES, fairness_policy=_fair(owner=1),
    ).task_id == peer


def test_preflight_rejection_releases_only_after_known_cancel_projection(attempts, monkeypatch):
    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group_db = MicrobatchGroupStore(attempts)
    lease = _reserve(group_db, tasks, proofs)
    _, workflow = h.web()
    assert workflow.cancel_task(tasks[0])["status"] == "cancelled"

    class FakeRay:
        target_fingerprint = RAY_TARGET

        def lookup(self, group):
            assert group.submission_id == lease.submission_id
            return None

        def submit(self, _group):
            raise AssertionError("preflight rejected group; no POST allowed")

    assert not group_db.release_unsubmitted(lease)
    gate = MicrobatchGroupPoller(
        group_db, FakeRay(), verify_launch=lambda _: False,
        reconcile_member=workflow.reconcile_deferred_terminal, recheck_seconds=10,
    )
    assert gate.run(lease).outcome == "released_unsubmitted"
    assert _rows(attempts) == [
        (tasks[0], lease.group_id, True, 1, True),
        (tasks[1], None, False, None, False),
    ]
    assert PartitionDispatchStore(attempts).claim(max_active=2, lease_seconds=90).task_id == tasks[1]


def test_shared_driver_skips_cancelled_member_and_executes_only_peer_once(attempts, monkeypatch):
    from cube_web.services.microbatch_group_runner import GroupDriverBlocked, run_group_members

    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease)
    _, workflow = h.web()
    assert workflow.cancel_task(tasks[0])["status"] == "cancelled"
    visits = []

    def failed_independently(member):
        visits.append((member.task_id, member.source_version, member.slot_grant))
        assert member.start_original_attempt()
        attempts.fail_attempt(member.task_id, "isolated member failure", manual_required=True)

    adapter = dict(verify_member_input=lambda member: member.source_version in lease.source_versions,
                   execute_member=failed_independently)
    assert run_group_members(groups, lease, **adapter) == (tasks[1],)
    assert visits == [(tasks[1], lease.source_versions[1], lease.slot_grant)]
    with pytest.raises(GroupDriverBlocked, match="does not own"):
        run_group_members(groups, lease, **adapter)
    assert attempts.get_attempt(tasks[0])["status"] == "cancelled"
    assert attempts.get_attempt(tasks[1])["status"] == "manual_required"


def test_group_terminal_without_member_drain_proof_does_not_free_slots(attempts, monkeypatch):
    from cube_split.jobs.logical_member_fence import LogicalMemberBoundaryUncertain, logical_submission_unknown

    from cube_web.services.microbatch_group_runner import run_group_members

    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease) and groups.confirm(lease)
    calls = []

    def uncertain(member):
        calls.append(member.task_id)
        assert member.start_original_attempt()
        attempts.fail_attempt(member.task_id, "isolated uncertain launch", manual_required=True)
        assert logical_submission_unknown()

    with pytest.raises(LogicalMemberBoundaryUncertain, match="no trackable reference"):
        run_group_members(groups, lease, verify_member_input=lambda _: True, execute_member=uncertain)
    assert calls == [tasks[0]] and attempts.get_attempt(tasks[1])["status"] == "queued"
    _, workflow = h.web()
    for task in tasks:
        assert workflow.reconcile_deferred_terminal(task, "FAILED")
    assert groups.observe_remote(lease, _receipt(lease, "FAILED"))
    assert not groups.release_terminal(lease)
    assert all(not row[4] for row in _rows(attempts))


def test_latched_abort_never_authorizes_post_after_poller_restart(attempts, monkeypatch):
    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group_db = MicrobatchGroupStore(attempts)
    original = _reserve(group_db, tasks, proofs)
    assert group_db.abort_unsubmitted(original)
    _due(attempts, original)
    takeover = group_db.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert takeover.generation == original.generation + 1
    assert not group_db.record_submission_start(takeover)
    assert group_db.release_unsubmitted(takeover)


def test_individual_runner_error_does_not_stop_healthy_peer_when_drained(attempts, monkeypatch):
    from cube_web.services.microbatch_group_runner import run_group_members

    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group_db = MicrobatchGroupStore(attempts)
    lease = _reserve(group_db, tasks, proofs)
    assert group_db.record_submission_start(lease)
    calls = []

    def execute(member):
        calls.append(member.task_id)
        assert member.start_original_attempt()
        if member.task_id == tasks[0]:
            attempts.fail_attempt(member.task_id, "demonstration of independent failure", manual_required=True)
            raise RuntimeError("failure already persisted")
        attempts.succeed_attempt(member.task_id, {"status": "completed"})

    assert run_group_members(group_db, lease, verify_member_input=lambda _: True, execute_member=execute) == tasks
    assert calls == list(tasks)
    assert attempts.get_attempt(tasks[0])["status"] == "manual_required"
    assert attempts.get_attempt(tasks[1])["status"] == "succeeded"


def test_partial_failure_member_preserves_own_projection_and_settles_group(attempts, monkeypatch):
    from cube_web.services.microbatch_group_runner import run_group_members

    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group_db = MicrobatchGroupStore(attempts)
    lease = _reserve(group_db, tasks, proofs)
    assert group_db.record_submission_start(lease) and group_db.confirm(lease)
    _, workflow = h.web()

    def run(member):
        assert member.start_original_attempt()
        result = {"status": "partial_failure" if member.task_id == tasks[0] else "completed", "datasets": []}
        workflow.on_task_succeeded(member.task_id, result)

    assert run_group_members(group_db, lease, verify_member_input=lambda _: True, execute_member=run) == tasks
    assert all(workflow.reconcile_deferred_terminal(task, "SUCCEEDED") for task in tasks)
    with attempts._connect() as conn:
        assert {
            row[0] for row in conn.execute("SELECT status FROM partition_runs").fetchall()
        } == {"partial_failure", "completed"}
    assert group_db.observe_remote(lease, _receipt(lease, "SUCCEEDED"))
    assert group_db.release_terminal(lease)



def test_foreign_ray_target_is_never_contacted_and_absent_same_target_never_reposts(attempts, monkeypatch):
    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group_db = MicrobatchGroupStore(attempts)
    lease = _reserve(group_db, tasks, proofs, max_active=1)
    _, workflow = h.web()
    calls = []

    class FakeRay:
        target_fingerprint = RAY_TARGET

        def lookup(self, group):
            calls.append(("lookup", group.submission_id))
            return None

        def submit(self, group):
            calls.append(("submit", group.submission_id))
            raise TimeoutError("ambiguous POST")

    ray = FakeRay()
    poller = MicrobatchGroupPoller(
        group_db, ray, verify_launch=lambda _: True, reconcile_member=workflow.reconcile_deferred_terminal,
        recheck_seconds=10,
    )
    assert poller.run(lease).outcome == "submission_uncertain"
    ray.target_fingerprint = "b" * 64
    _due(attempts, lease)
    second = group_db.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert second.ray_target_fingerprint == RAY_TARGET
    assert poller.run(second).outcome == "target_mismatch"
    assert calls == [("lookup", lease.submission_id), ("submit", lease.submission_id)]
    ray.target_fingerprint = RAY_TARGET
    _due(attempts, lease)
    third = group_db.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert poller.run(third).outcome == "unconfirmed_remote_missing"
    assert not group_db.record_submission_start(third)
    assert calls == [("lookup", lease.submission_id), ("submit", lease.submission_id), ("lookup", lease.submission_id)]
    assert all(not item[4] for item in _rows(attempts))


def test_terminal_receipt_is_exact_and_durable_when_ray_metadata_disappears(attempts, monkeypatch):
    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    group_db = MicrobatchGroupStore(attempts)
    lease = _reserve(group_db, tasks, proofs)
    assert group_db.record_submission_start(lease)
    assert group_db.confirm(lease)  # POST acknowledgement alone proves no terminal.
    assert not group_db.release_terminal(lease)
    good = _receipt(lease, "FAILED")
    for mismatch in (
        replace(good, manifest_fingerprint="wrong"),
        replace(good, submission_id=tasks[0]),
        replace(good, ray_target_fingerprint="b" * 64),
        replace(good, job_type="DRIVER"),
    ):
        assert not group_db.observe_remote(lease, mismatch)
        assert not group_db.release_terminal(lease)
    assert group_db.observe_remote(lease, good)
    assert group_db.acquire_driver(lease) is None
    assert not group_db.observe_remote(lease, _receipt(lease, "RUNNING"))
    _due(attempts, lease)
    inherited = group_db.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)

    class UnreachableRay:
        target_fingerprint = RAY_TARGET

        def lookup(self, _group):
            raise AssertionError("a previously persisted exact terminal receipt is sufficient")

        def submit(self, _group):
            raise AssertionError("never resubmit terminal group")

    worker = MicrobatchGroupPoller(
        group_db, UnreachableRay(), verify_launch=lambda _: False,
        reconcile_member=lambda *_: False, recheck_seconds=5,
    )
    assert worker.run(inherited).outcome == "released"
    assert _rows(attempts) == [(task, None, False, None, False) for task in tasks]
    assert all(attempts.get_attempt(task)["status"] == "queued" for task in tasks)


def test_member_preflight_rejection_before_entry_can_follow_normal_singleton_path(attempts, monkeypatch):

    from cube_web.services.microbatch_group_runner import GroupDriverBlocked, run_group_members

    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease)

    def should_not_run(_):
        pytest.fail("bad pin must not launch a member")

    with pytest.raises(GroupDriverBlocked, match="could not be verified"):
        run_group_members(groups, lease, verify_member_input=lambda _: False, execute_member=should_not_run)
    assert groups.observe_remote(lease, _receipt(lease, "FAILED"))
    assert groups.terminal_members_to_project(lease) == ()
    assert groups.release_terminal(lease)
    assert _rows(attempts) == [(task, None, False, None, False) for task in tasks]


def test_group_driver_executes_normal_business_runner_not_singleton_and_projects_separately(attempts, monkeypatch):

    from cube_web.jobs.partition_batch_job import _execute_task
    from cube_web.jobs.partition_microbatch_job import execute_persisted_group
    from cube_web.services.microbatch_group_runner import GroupDriverBlocked

    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease)
    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", str(lease.slot_grant))
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", lease.slot_resource)
    monkeypatch.setenv("CUBE_WEB_POSTGRES_DSN", attempts.dsn)
    monkeypatch.setattr("cube_web.jobs.partition_batch_job.OpenGaussPartitionDomainStore", lambda **_: h.domain)
    monkeypatch.setattr("cube_web.jobs.partition_batch_job.NormalizedPartitionDatasetRunner", lambda: h.runner)

    class VersionCheck:
        def __init__(self):
            self.observed = []

        def verify(self, uri, checksum, *, version_id):
            self.observed.append((uri, checksum, version_id))
            proof = proofs[uri]
            return proof if proof.checksum == checksum and proof.version_id == version_id else None

    checker = VersionCheck()
    args = dict(group_id=lease.group_id, submission_id=lease.submission_id,
                target_fingerprint=lease.ray_target_fingerprint, immutable_sources=checker)
    with pytest.raises(RuntimeError, match="no live durable dispatch reservation"):
        _execute_task(tasks[0], bound_store=attempts)
    with pytest.raises(GroupDriverBlocked, match="no matching issued"):
        execute_persisted_group(attempts, **args, manifest_fingerprint="0" * 64)
    assert execute_persisted_group(attempts, **args, manifest_fingerprint=lease.manifest_fingerprint()) == tasks
    assert [entry[2] for entry in checker.observed] == list(lease.source_versions)
    assert len(h.runner.calls) == 2 and len(h.domain.completed) == 2
    with attempts._connect() as conn:
        assert conn.execute("SELECT count(*) FROM partition_runs WHERE status='running'").fetchone() == (2,)
    assert all(attempts.get_attempt(task)["status"] == "succeeded" for task in tasks)
    assert groups.observe_remote(lease, _receipt(lease, "SUCCEEDED"))
    _, workflow = h.web()
    assert all(workflow.reconcile_deferred_terminal(task, "SUCCEEDED") for task in tasks)
    assert groups.release_terminal(lease)
    with attempts._connect() as conn:
        assert conn.execute("SELECT count(*) FROM partition_runs WHERE status='completed'").fetchone() == (2,)


def test_group_shares_limits_and_owner_rotation_with_live_postprocess(attempts, monkeypatch):
    from test_postprocess_dispatch import _reserve as reserve_postprocess

    from cube_web.services.postprocess_dispatch_store import PostprocessDispatchStore

    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    post = PostprocessDispatchStore(attempts)
    settings = {"policy": RESOURCES, "fairness": _fair(owner=1), "max_active": 2, "slots": 1}
    quality = reserve_postprocess(post, owner="analyst-a", **settings)
    assert quality is not None
    groups = MicrobatchGroupStore(attempts)
    assert _reserve(groups, tasks, proofs) is None
    assert post.request_cancel(quality.key) and post.release_unsubmitted(quality)
    group = _reserve(groups, tasks, proofs)
    assert group is not None
    assert reserve_postprocess(post, "ingest", owner="analyst-a", **settings) is None
    ingest = reserve_postprocess(post, "ingest", owner="another", **settings)
    assert ingest is not None
    assert reserve_postprocess(post, "quality", "one-more", owner="third", **settings) is None


def test_old_budget_allocator_and_wrong_target_cannot_acquire_fresh_work(attempts, monkeypatch):
    from psycopg.errors import CheckViolation

    _, tasks, peer, proofs = _fixtures(attempts, monkeypatch, other=True)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert lease is not None
    # Even stage8's old joint-budget marker is insufficient before it learns
    # how to count an active group and exclude the parked members.
    with pytest.raises(CheckViolation, match="live microbatch reservations"):
        with attempts._connect() as conn:
            conn.execute("SELECT set_config('cube.dispatch_joint_budget_v1','1',TRUE)")
            conn.execute(
                "UPDATE partition_dispatch_queue SET reserved_at=clock_timestamp() WHERE task_id=%s",
                (peer,),
            )
    _due(attempts, lease)
    assert groups.reclaim(lease_seconds=90, ray_target_fingerprint="b" * 64) is None
    handover = groups.reclaim(lease_seconds=90, ray_target_fingerprint=RAY_TARGET)
    assert handover.generation == lease.generation + 1


def test_worker_actually_connected_to_pinned_session_before_any_nested_ray_work(monkeypatch):
    import sys
    from types import SimpleNamespace

    from cube_web.jobs.partition_microbatch_job import verify_local_ray_session
    from cube_web.services.microbatch_group_runner import GroupDriverBlocked

    worker = SimpleNamespace(global_worker=SimpleNamespace(node=SimpleNamespace(session_name="unexpected")))
    calls = []
    state = {"initialized": False}

    def initialize(**kwargs):
        calls.append(("init", kwargs["address"]))
        assert __import__("os").environ["RAY_ADDRESS"] == "auto"
        state["initialized"] = True

    def disconnect():
        calls.append(("disconnect",))
        state["initialized"] = False

    fake = SimpleNamespace(
        __version__="2.55.1", _private=SimpleNamespace(worker=worker), init=initialize, shutdown=disconnect,
        is_initialized=lambda: state["initialized"],
    )
    monkeypatch.setitem(sys.modules, "ray", fake)
    monkeypatch.setitem(sys.modules, "ray._private", fake._private)
    monkeypatch.setenv("RAY_ADDRESS", "ray://not-the-configured-head.invalid:10001")
    with pytest.raises(GroupDriverBlocked, match="actual connected"):
        verify_local_ray_session("expected")
    assert calls == [("init", "auto"), ("disconnect",)]
    worker.global_worker.node.session_name = "expected"
    verify_local_ray_session("expected")
    assert calls[-1] == ("init", "auto")


@pytest.mark.parametrize("changed", ["access", "bands", "bbox", "crs"])
def test_original_group_start_rechecks_catalog_after_reservation(attempts, monkeypatch, changed):

    from cube_web.services.microbatch_group_runner import GroupDriverBlocked, run_group_members

    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease)
    edits = {
        "access": "INSERT INTO dataset_role_restrictions(dataset_id,role,created_by) VALUES ('one','NORMAL','fixture')",
        "bands": "UPDATE scene_bands SET band_code='B08' WHERE asset_id='asset-one'",
        "bbox": "UPDATE scene_assets SET bbox='[100,20,102,22]'::jsonb WHERE asset_id='asset-one'",
        "crs": "UPDATE scene_assets SET crs='EPSG:3857' WHERE asset_id='asset-one'",
    }
    started = []

    def late_change(_member):
        with attempts._connect() as conn:
            conn.execute(edits[changed])
        return True  # Physical MinIO object was independently verified.

    def run(member):
        started.append(member.start_original_attempt())

    with pytest.raises(GroupDriverBlocked, match="did not persist a terminal result"):
        run_group_members(groups, lease, verify_member_input=late_change, execute_member=run)
    assert started == [None]
    assert attempts.get_attempt(tasks[0])["status"] == "queued"
    assert groups.observe_remote(lease, _receipt(lease, "FAILED"))
    assert groups.terminal_members_to_project(lease) == ()
    assert groups.release_terminal(lease)
    assert _rows(attempts) == [(task, None, False, None, False) for task in tasks]


def test_cancel_between_member_entry_and_original_start_is_an_empty_positive_boundary(attempts, monkeypatch):
    from cube_web.services.microbatch_group_runner import run_group_members

    h, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease)
    _, workflow = h.web()
    launches = []

    def execute(member):
        if member.task_id == tasks[0]:
            assert workflow.cancel_task(member.task_id)["status"] == "cancelled"
            assert member.start_original_attempt() is None
        else:
            assert member.start_original_attempt()
            launches.append(member.task_id)
            attempts.succeed_attempt(member.task_id, {"status": "completed"})

    assert run_group_members(groups, lease, verify_member_input=lambda _: True, execute_member=execute) == tasks
    assert launches == [tasks[1]]
    assert groups.observe_remote(lease, _receipt(lease, "SUCCEEDED"))
    assert all(workflow.reconcile_deferred_terminal(task, "SUCCEEDED") for task in tasks)
    assert groups.release_terminal(lease)



def test_inconsistent_cancelled_scene_never_starts_queued_group_attempt(attempts, monkeypatch):
    from cube_web.services.microbatch_group_runner import GroupDriverBlocked, run_group_members

    _, tasks, _, proofs = _fixtures(attempts, monkeypatch)
    groups = MicrobatchGroupStore(attempts)
    lease = _reserve(groups, tasks, proofs)
    assert groups.record_submission_start(lease)
    started = []

    def execute(member):
        with attempts._connect() as conn:
            conn.execute("UPDATE partition_runs SET status='cancelled' WHERE attributes ->> 'task_id'=%s", (member.task_id,))
        started.append(member.start_original_attempt())

    with pytest.raises(GroupDriverBlocked, match="did not persist a terminal result"):
        run_group_members(groups, lease, verify_member_input=lambda _: True, execute_member=execute)
    assert started == [None]
    assert attempts.get_attempt(tasks[0])["status"] == "queued"
    assert groups.observe_remote(lease, _receipt(lease, "FAILED"))
    assert not groups.release_terminal(lease)
