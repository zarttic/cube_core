"""Database fairness checks using isolated local PostgreSQL; no live Ray."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from test_partition_dispatch_budget import _policy
from test_partition_dispatch_store import _batch
from test_partition_dispatch_store import attempts as attempts

from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.partition_dispatch_store import PartitionDispatchStore
from cube_web.services.partition_job_store import PostgresPartitionJobStore

RESOURCES = _policy(cpu=9000, memory=18432, worker=9, desired=1)


def _fair(*, owner=2, logical=4, entity=4, shares=None, priorities=None):
    return DispatchFairnessPolicy.from_mapping({
        "per_owner_limit": owner, "class_limits": {"logical": logical, "entity": entity},
        "class_soft_shares": shares or {}, "class_priorities": priorities or {}, "promotion_seconds": 60,
    })


def _admit(store, n, verified_owner, *kinds, **untrusted):
    _batch(store, n)
    attempt = f"partition-fair-{n}"
    store.create_attempt(
        batch_id=f"batch-{n}", task_id=attempt, operation="run", requested_by=verified_owner,
        payload={
            **untrusted,
            "strict_partition_request": True,
            "dataset_partitions": [{"partition_method": kind} for kind in kinds],
        },
        dispatch_admission_limit=20,
    )
    return attempt


def _allocate(queue, policy):
    return queue.claim(max_active=8, lease_seconds=90, resource_policy=RESOURCES, fairness_policy=policy)


def _owner_turns(store):
    with store._connect() as connection:
        return dict(connection.execute("SELECT owner, last_turn_at FROM partition_dispatch_owner_turn").fetchall())


def test_concurrent_dispatchers_enforce_verified_account_cap_and_restart_preserves_turns(attempts):
    policy = _fair(owner=1)
    first = _admit(attempts, 1, "a", "logical")
    same_account = _admit(attempts, 2, "a", "logical", owner="b", priority=2)
    other_account = _admit(attempts, 3, "b", "logical", owner="spoof")
    barrier = Barrier(2)

    def claim(_n):
        queue = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
        barrier.wait(timeout=10)
        return _allocate(queue, policy)

    with ThreadPoolExecutor(max_workers=2) as threads:
        leases = {lease.task_id: lease for lease in threads.map(claim, (1, 2))}
    assert set(leases) == {first, other_account}
    restarted = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
    assert _allocate(restarted, policy) is None
    initial_turns = _owner_turns(attempts)
    assert set(initial_turns) == {"a", "b"}
    assert restarted.defer(leases[first], delay_seconds=0)
    takeover = _allocate(restarted, policy)
    assert takeover.task_id == first and takeover.generation == leases[first].generation + 1
    assert takeover.slot_grant == 1 and takeover.submission_id == leases[first].submission_id
    assert _owner_turns(attempts) == initial_turns
    assert restarted.release_terminal(takeover, status="STOPPED")
    assert _allocate(restarted, policy).task_id == same_account
    later_turns = _owner_turns(attempts)
    assert later_turns["a"] > initial_turns["a"] and later_turns["b"] == initial_turns["b"]


def test_persisted_round_robin_prefers_unserved_account_before_older_backlog(attempts):
    policy = _fair()
    queue = PartitionDispatchStore(attempts)
    older = _admit(attempts, 1, "a", "logical")
    _admit(attempts, 2, "a", "logical")
    later = _admit(attempts, 3, "b", "logical")
    assert _allocate(queue, policy).task_id == older
    assert _allocate(PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn)), policy).task_id == later


def test_mixed_work_consumes_both_hard_caps_while_a_feasible_pure_job_can_progress(attempts):
    queue = PartitionDispatchStore(attempts)
    policy = _fair(logical=1, entity=1)
    logical = _admit(attempts, 1, "a", "logical")
    mixed = _admit(attempts, 2, "b", "entity", "logical", "logical")
    entity = _admit(attempts, 3, "c", "entity")
    x = _allocate(queue, policy)
    y = _allocate(queue, policy)
    assert (x.task_id, y.task_id) == (logical, entity)
    assert _allocate(queue, policy) is None
    assert queue.release_terminal(x, status="SUCCEEDED")
    assert _allocate(queue, policy) is None  # entity still blocks mixed
    assert queue.release_terminal(y, status="SUCCEEDED")
    z = _allocate(queue, policy)
    assert z.task_id == mixed
    _admit(attempts, 4, "d", "logical")
    _admit(attempts, 5, "e", "entity")
    assert _allocate(queue, policy) is None  # the mixed job occupies both ceilings


def test_soft_shares_prefer_other_class_under_contention_but_can_be_borrowed(attempts):
    queue = PartitionDispatchStore(attempts)
    policy = _fair(shares={"logical": 1, "entity": 1})
    first = _admit(attempts, 1, "a", "logical")
    fallback = _admit(attempts, 2, "b", "logical")
    preferred = _admit(attempts, 3, "c", "entity")
    assert [_allocate(queue, policy).task_id for _ in range(3)] == [first, preferred, fallback]


def test_only_admin_config_affects_priority_and_wait_aging_overrides_on_database_clock(attempts):
    queue = PartitionDispatchStore(attempts)
    policy = _fair(priorities={"logical": 2, "entity": 0})
    low = _admit(attempts, 1, "a", "entity", priority=2)
    high = _admit(attempts, 2, "b", "logical", priority=0)
    assert _allocate(queue, policy).task_id == high
    newer_high = _admit(attempts, 3, "c", "logical")
    with attempts._connect() as connection:
        connection.execute(
            "UPDATE partition_dispatch_queue SET created_at = clock_timestamp() - interval '121 seconds' WHERE task_id = %s",
            (low,),
        )
    assert _allocate(queue, policy).task_id == low
    assert _allocate(queue, policy).task_id == newer_high


@pytest.mark.parametrize("alternate", [None, _fair(owner=1, logical=1)])
def test_mismatched_pollers_only_reconcile_existing_reservations_until_drain(attempts, alternate):
    queue = PartitionDispatchStore(attempts)
    original = _fair()
    first = _admit(attempts, 1, "a", "logical")
    second = _admit(attempts, 2, "b", "logical")
    live = _allocate(queue, original)
    assert live.task_id == first
    reader = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
    assert _allocate(reader, alternate) is None
    assert queue.defer(live, delay_seconds=0)
    replacement = _allocate(reader, alternate)
    assert replacement.task_id == first and replacement.generation == live.generation + 1
    assert set(_owner_turns(attempts)) == {"a"}
    assert _allocate(reader, alternate) is None
    assert reader.release_terminal(replacement, status="STOPPED")
    assert _allocate(reader, alternate).task_id == second
    assert _allocate(queue, original) is None


def test_missing_server_kind_does_not_acquire_fair_reservation(attempts):
    queue = PartitionDispatchStore(attempts)
    invalid = _admit(attempts, 1, "invalid")
    qualified = _admit(attempts, 2, "verified", "logical")
    assert _allocate(queue, _fair()).task_id == qualified
    assert _allocate(queue, _fair()) is None
    assert attempts.get_attempt(invalid)["status"] == "queued"


def test_schema_upgrade_keeps_resource_reservation_and_legacy_none_behavior(attempts):
    first = _admit(attempts, 1, "a", "logical")
    second = _admit(attempts, 2, "b", "logical")
    queue = PartitionDispatchStore(attempts)
    legacy = _allocate(queue, None)
    assert legacy.task_id == first and legacy.slot_grant == 1
    with attempts._connect() as connection:
        connection.execute("DROP TABLE partition_dispatch_owner_turn")
        connection.execute("ALTER TABLE partition_dispatch_control DROP COLUMN fairness_policy")
        connection.execute("ALTER TABLE partition_dispatch_control DROP COLUMN last_lease_reconciled")
    migrated = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
    assert _allocate(migrated, _fair()) is None
    assert _owner_turns(attempts) == {}
    assert attempts.get_dispatch_slot_grant(first) == 1
    assert migrated.release_terminal(legacy, status="STOPPED")
    assert _allocate(migrated, _fair()).task_id == second



def test_concurrent_class_cap_stays_atomic_across_accounts(attempts):
    policy = _fair(logical=1, entity=1)
    first = _admit(attempts, 1, "a", "logical")
    _admit(attempts, 2, "b", "logical")
    entity = _admit(attempts, 3, "c", "entity")
    barrier = Barrier(3)

    def claim(_n):
        queue = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
        barrier.wait(timeout=10)
        return _allocate(queue, policy)

    with ThreadPoolExecutor(max_workers=3) as threads:
        observed = list(threads.map(claim, range(3)))
    assert {lease.task_id if lease else None for lease in observed} == {first, entity, None}



def test_due_replay_and_fresh_grants_alternate_across_poller_restarts(attempts):
    policy = _fair()
    queue = PartitionDispatchStore(attempts)
    running = _admit(attempts, 1, "a", "logical")
    first = _allocate(queue, policy)
    assert first.task_id == running
    assert queue.defer(first, delay_seconds=0)
    new = _admit(attempts, 2, "b", "entity")
    replay = _allocate(PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn)), policy)
    assert replay.task_id == running and replay.generation == first.generation + 1
    assert queue.defer(replay, delay_seconds=0)
    fresh = _allocate(PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn)), policy)
    assert fresh.task_id == new
    assert _allocate(queue, policy).task_id == running


def test_web_authenticated_principal_beats_client_owner_and_priority(attempts, monkeypatch):
    from test_deferred_scene_admission import Harness, _seed_target

    harness = Harness(attempts, monkeypatch)
    request = _seed_target(attempts, "owned")
    spoofed = {**request, "priority": 2, "requested_by": "some-other-account"}
    with harness.web()[0] as web:
        assert web.post("/v1/partition/runs", json=spoofed).status_code == 422
        result = web.post("/v1/partition/runs", json=request)
        assert result.status_code == 202, result.text
    task = result.json()["task_id"]
    assert attempts.get_attempt(task)["requested_by"] == "test-user"
    lease = _allocate(PartitionDispatchStore(attempts), _fair())
    assert lease.task_id == task
    assert set(_owner_turns(attempts)) == {"test-user"}
