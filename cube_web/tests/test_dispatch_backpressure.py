from test_partition_dispatch_store import _batch, _enqueue
from test_partition_dispatch_store import attempts as attempts

from cube_web.services.dispatch_backpressure import DispatchBackpressure, configured_dispatch_backpressure
from cube_web.services.partition_dispatch_store import PartitionDispatchStore
from cube_web.services.partition_dispatcher import PartitionDispatcher


def test_bounded_probe_fails_closed_and_recovers_after_cooldown():
    now = [0.0]
    calls = []

    def sample():
        calls.append(now[0])
        if len(calls) == 2:
            raise TimeoutError("delayed MinIO")
        return True

    pressure = DispatchBackpressure(sample=sample, interval=5, cooldown=20, clock=lambda: now[0])
    assert pressure()
    now[0] = 2
    assert pressure() and calls == [0]
    now[0] = 5
    assert not pressure()
    now[0] = 24.9
    assert not pressure() and calls == [0, 5]
    now[0] = 25
    assert pressure() and calls == [0, 5, 25]


def test_gate_is_default_off(monkeypatch, attempts):
    monkeypatch.delenv("CUBE_WEB_DISPATCH_PRESSURE_GATE", raising=False)
    assert configured_dispatch_backpressure(attempts) is None


def test_pressure_preserves_active_terminal_reconcile_and_waiters(attempts):
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    queue = PartitionDispatchStore(attempts)
    running = queue.claim(max_active=2, lease_seconds=15)
    assert queue.record_submission_start(running)
    assert queue.confirm(running)
    assert queue.defer(running, delay_seconds=0)
    assert attempts.start_attempt(running.task_id)

    class FakeRay:
        def lookup(self, task, submission):
            assert task == running.task_id and submission == running.submission_id
            return "FAILED"

    def reconcile(task, status):
        assert status == "FAILED"
        attempts.fail_attempt(task, "the fake job failed")
        return True

    worker = PartitionDispatcher(
        attempts, FakeRay(), max_active=2, lease_seconds=15, recheck_seconds=5,
        allow_fresh=lambda: False, reconcile_terminal=reconcile,
    )
    assert worker.step().outcome == "released"
    assert worker.step() is None
    assert queue.claim(max_active=2, lease_seconds=15).task_id != running.task_id


def test_pre_post_narrowing_stops_previously_reserved_unsubmitted(attempts):
    _batch(attempts, 1)
    _enqueue(attempts, 1)
    queue = PartitionDispatchStore(attempts)
    lease = queue.claim(max_active=1, lease_seconds=15)
    assert queue.defer(lease, delay_seconds=0)

    class FakeRay:
        def lookup(self, task, submission):
            assert task == lease.task_id and submission == lease.submission_id
            return None

    worker = PartitionDispatcher(
        attempts, FakeRay(), max_active=1, lease_seconds=15, recheck_seconds=5, allow_fresh=lambda: False,
    )
    assert worker.step().outcome == "admission_backpressure"
    with attempts._connect() as conn:
        assert conn.execute("SELECT submission_started_at FROM partition_dispatch_queue").fetchone()[0] is None


def test_async_unavailable_probe_never_blocks_the_dispatch_loop():
    from threading import Event

    started, unblock = Event(), Event()

    def sample():
        started.set()
        return unblock.wait(2.0)

    pressure = DispatchBackpressure(sample=sample, async_probe=True)
    try:
        assert not pressure()
        assert started.wait(1.0)
        assert not pressure() and not unblock.is_set()
    finally:
        unblock.set()
