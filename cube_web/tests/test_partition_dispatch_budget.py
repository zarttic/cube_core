"""Real isolated DB tests; all Ray status and submissions are synthetic."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from test_partition_dispatch_store import _batch, _check_again, _enqueue
from test_partition_dispatch_store import attempts as attempts

from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy
from cube_web.services.partition_dispatch_store import PartitionDispatchStore
from cube_web.services.partition_dispatcher import PartitionDispatcher
from cube_web.services.partition_job_store import PostgresPartitionJobStore


def _policy(*, cpu: int, memory: int, worker: int, desired: int = 2) -> DispatchResourcePolicy:
    return DispatchResourcePolicy.from_mapping({
        "capacity": {"cpu_millis": cpu, "memory_mib": memory, "worker": worker},
        "per_slot": {"cpu_millis": 1000, "memory_mib": 2048, "worker": 1},
        "max_slots_per_driver": desired,
    })


@pytest.mark.parametrize(
    "cpu,memory,worker",
    [(3000, 12000, 9), (9000, 6144, 9), (9000, 12000, 3)],
    ids=["cpu-limited", "memory-limited", "label-limited"],
)
def test_concurrent_driver_claims_cannot_exceed_any_resource_dimension(attempts, cpu, memory, worker) -> None:
    for n in (1, 2, 3):
        _batch(attempts, n)
        _enqueue(attempts, n)
    policy = _policy(cpu=cpu, memory=memory, worker=worker)
    simultaneous = Barrier(2)

    def allocate(_):
        queue = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
        simultaneous.wait(timeout=10)
        return queue.claim(max_active=4, lease_seconds=90, resource_policy=policy)

    with ThreadPoolExecutor(max_workers=2) as workers:
        leases = list(workers.map(allocate, (1, 2)))
    assert {lease.slot_grant for lease in leases} == {1, 2}
    assert len({lease.task_id for lease in leases}) == 2
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute(
            "SELECT resource_reservation FROM partition_dispatch_queue "
            "WHERE reserved_at IS NOT NULL AND released_at IS NULL"
        )
        reserved = [row[0] for row in cursor.fetchall()]
    assert {key: sum(row[key] for row in reserved) for key in ("cpu_millis", "memory_mib", "worker")} == {
        "cpu_millis": 3000, "memory_mib": 6144, "worker": 3,
    }

    queue = PartitionDispatchStore(attempts)
    assert queue.claim(max_active=4, lease_seconds=90, resource_policy=policy) is None
    released = next(lease for lease in leases if lease.slot_grant == 2)
    assert queue.release_terminal(released, status="FAILED")
    third = queue.claim(max_active=4, lease_seconds=90, resource_policy=policy)
    assert third and third.slot_grant == 2 and third.task_id not in {lease.task_id for lease in leases}


def test_policy_switch_never_reprices_a_live_driver_and_reuses_original_grant_after_takeover(attempts) -> None:
    for n in (1, 2, 3):
        _batch(attempts, n)
        _enqueue(attempts, n)
    original = _policy(cpu=6000, memory=16384, worker=8)
    new = _policy(cpu=1000, memory=2048, worker=1)
    queue = PartitionDispatchStore(attempts)
    first = queue.claim(max_active=3, lease_seconds=90, resource_policy=original)
    assert first and first.slot_grant == 2
    assert queue.claim(max_active=10, lease_seconds=90, resource_policy=original) is None
    assert queue.claim(max_active=3, lease_seconds=90, resource_policy=new) is None
    assert queue.claim(max_active=3, lease_seconds=90) is None
    assert queue.defer(first, delay_seconds=0)
    inherited = queue.claim(max_active=3, lease_seconds=90, resource_policy=new)
    assert inherited and inherited.slot_grant == 2
    assert inherited.submission_id == first.submission_id and inherited.generation == 2
    assert attempts.get_dispatch_slot_grant(inherited.task_id) == 2
    assert not queue.release_terminal(first, status="STOPPED")
    assert queue.release_terminal(inherited, status="STOPPED")
    second = queue.claim(max_active=3, lease_seconds=90, resource_policy=new)
    assert second and second.slot_grant == 1 and second.task_id != first.task_id


def test_resource_policy_waits_for_previous_unbudgeted_work_to_drain(attempts) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    queue = PartitionDispatchStore(attempts)
    previous = queue.claim(max_active=4, lease_seconds=90)
    assert previous and previous.slot_grant is None
    policy = _policy(cpu=5000, memory=10000, worker=4)
    assert queue.claim(max_active=4, lease_seconds=90, resource_policy=policy) is None
    assert queue.release_terminal(previous, status="SUCCEEDED")
    current = queue.claim(max_active=4, lease_seconds=90, resource_policy=policy)
    assert current and current.slot_grant == 2


def test_reservation_uses_payload_limit_but_cannot_be_changed_by_a_new_poller(attempts) -> None:
    _batch(attempts, 1)
    attempts.create_attempt(
        batch_id="batch-1", task_id="partition-test-1", operation="test_run",
        payload={"worker_container_limit": 1}, dispatch_admission_limit=5,
    )
    policy = _policy(cpu=5000, memory=10000, worker=4, desired=3)
    queue = PartitionDispatchStore(attempts)
    first = queue.claim(max_active=3, lease_seconds=90, resource_policy=policy)
    assert first and first.slot_grant == 1
    assert queue.defer(first, delay_seconds=0)
    new = queue.claim(max_active=3, lease_seconds=90, resource_policy=policy)
    assert new and new.slot_grant == 1 and new.submission_id == first.submission_id
    assert attempts.get_dispatch_slot_grant(first.task_id) == 1


def test_lost_ray_reply_and_takeover_use_same_grant_until_remote_termination(attempts) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    policy = _policy(cpu=2000, memory=4096, worker=2)
    alternate = _policy(cpu=1000, memory=2048, worker=1)
    calls = []
    remote = {}

    class FakeJobs:
        def lookup(self, task_id, submission_id, *, slot_grant=None, slot_resource=None):
            calls.append(("lookup", task_id, submission_id, slot_grant, slot_resource))
            return remote.get(submission_id)

        def submit(self, task_id, *, slot_grant=None, slot_resource=None):
            calls.append(("submit", task_id, task_id, slot_grant, slot_resource))
            assert attempts.get_dispatch_grant(task_id) == (slot_grant, slot_resource)
            remote[task_id] = "RUNNING"
            raise TimeoutError("isolated lost reply after remote accepted")

    def dispatcher(resources):
        return PartitionDispatcher(
            PostgresPartitionJobStore(attempts.dsn), FakeJobs(), max_active=3, lease_seconds=90, recheck_seconds=30,
            resource_policy=resources,
        )

    first = dispatcher(policy).step()
    assert first and first.outcome == "submission_uncertain"
    assert dispatcher(alternate).step() is None
    _check_again(attempts, first.task_id)
    assert dispatcher(alternate).step().outcome == "remote_active"
    assert dispatcher(alternate).step() is None
    assert calls == [
        ("lookup", first.task_id, first.task_id, 2, "worker"),
        ("submit", first.task_id, first.task_id, 2, "worker"),
        ("lookup", first.task_id, first.task_id, 2, "worker"),
    ]
    attempts.mark_cancelled(first.task_id)  # Local state alone must not free the reservation.
    assert dispatcher(alternate).step() is None
    remote[first.task_id] = "STOPPED"
    _check_again(attempts, first.task_id)
    assert dispatcher(alternate).step().outcome == "released"
    second = dispatcher(alternate).step()
    assert second and second.task_id != first.task_id and calls[-1] == ("submit", second.task_id, second.task_id, 1, "worker")


def test_forward_schema_upgrade_preserves_existing_unbudgeted_reservation(attempts) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    legacy = PartitionDispatchStore(attempts).claim(max_active=4, lease_seconds=90)
    assert legacy and legacy.slot_grant is None
    # Recreate the previous dispatch schema shape in this disposable namespace;
    # the row still has an accepted lease/reservation and no metered fields.
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("ALTER TABLE partition_dispatch_control DROP COLUMN resource_policy")
        cursor.execute("ALTER TABLE partition_dispatch_queue DROP COLUMN slot_grant")
        cursor.execute("ALTER TABLE partition_dispatch_queue DROP COLUMN resource_reservation")
        conn.commit()

    start = Barrier(2)

    def migrate(_):
        store = PostgresPartitionJobStore(attempts.dsn)
        start.wait(timeout=10)
        store.ensure_dispatch_schema()

    with ThreadPoolExecutor(max_workers=2) as workers:
        list(workers.map(migrate, [1, 2]))
    upgraded = PostgresPartitionJobStore(attempts.dsn)
    queue = PartitionDispatchStore(upgraded)
    assert upgraded.get_dispatch_grant(legacy.task_id) == (None, None)
    budget = _policy(cpu=2000, memory=4096, worker=2)
    assert queue.claim(max_active=4, lease_seconds=90, resource_policy=budget) is None
    assert queue.release_terminal(legacy, status="STOPPED")
    lease = queue.claim(max_active=4, lease_seconds=90, resource_policy=budget)
    assert lease and lease.slot_grant == 2 and lease.slot_resource == "worker"
