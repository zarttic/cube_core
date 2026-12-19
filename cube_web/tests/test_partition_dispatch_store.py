"""Durability/race checks against an isolated PostgreSQL-compatible database."""
from __future__ import annotations

import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from cube_web.services.partition_dispatch_store import PartitionDispatchQueueFull, PartitionDispatchStore
from cube_web.services.partition_job_store import PartitionBatchAlreadyActiveError, PostgresPartitionJobStore

_TEST_DB_DIALECTS: dict[str, str] = {}


def dispatch_test_dialect(dsn: str) -> str:
    cached = _TEST_DB_DIALECTS.get(dsn)
    if cached:
        return cached

    import psycopg
    from psycopg.conninfo import make_conninfo

    probe = make_conninfo(dsn, options="-c search_path= -c statement_timeout=8000")
    with psycopg.connect(probe, connect_timeout=8) as conn:
        version = str(conn.execute("SELECT version()").fetchone()[0])
    dialect = "opengauss" if "opengauss" in version.lower() else "postgresql"
    _TEST_DB_DIALECTS[dsn] = dialect
    return dialect


def dispatch_test_dsn(
    raw_dsn: str,
    *,
    search_path: str,
    lock_timeout_ms: int = 5000,
    statement_timeout_ms: int = 30000,
    extra_options: str = "",
) -> str:
    from psycopg.conninfo import make_conninfo

    if dispatch_test_dialect(raw_dsn) == "opengauss":
        # openGauss has no lock_timeout parameter; DDL and row/DML locks use
        # two separate millisecond settings.
        lock_options = (
            f"-c lockwait_timeout={int(lock_timeout_ms)} "
            f"-c update_lockwait_timeout={int(lock_timeout_ms)}"
        )
    else:
        lock_options = f"-c lock_timeout={int(lock_timeout_ms)}"
    options = (
        f"-c search_path={search_path} {lock_options} "
        f"-c statement_timeout={int(statement_timeout_ms)}"
    )
    if extra_options.strip():
        options = f"{options} {extra_options.strip()}"
    return make_conninfo(raw_dsn, options=options)


def set_local_lock_timeout(connection, milliseconds: int) -> None:
    version = str(connection.execute("SELECT version()").fetchone()[0])
    if "opengauss" in version.lower():
        connection.execute(f"SET LOCAL lockwait_timeout = {int(milliseconds)}")
        connection.execute(f"SET LOCAL update_lockwait_timeout = {int(milliseconds)}")
    else:
        connection.execute(f"SET LOCAL lock_timeout = '{int(milliseconds)}ms'")


def lock_timeout_error_type(dsn: str):
    if dispatch_test_dialect(dsn) == "opengauss":
        from psycopg.errors import DatabaseError

        return DatabaseError
    from psycopg.errors import LockNotAvailable

    return LockNotAvailable


@pytest.fixture
def attempts() -> Iterator[PostgresPartitionJobStore]:
    dsn = os.environ.get("CUBE_TEST_DISPATCH_DATABASE_DSN")
    if not dsn:
        pytest.skip("CUBE_TEST_DISPATCH_DATABASE_DSN must point at an isolated test database")

    import psycopg
    from psycopg import sql

    schema = f"test_dispatch_{uuid4().hex}"
    admin_dsn = dispatch_test_dsn(dsn, search_path="", lock_timeout_ms=5000, statement_timeout_ms=30000)
    with psycopg.connect(admin_dsn, autocommit=True, connect_timeout=8) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            # Exclude public so a missing fixture object can't resolve to a live table.
            scoped = dispatch_test_dsn(dsn, search_path=schema, lock_timeout_ms=5000, statement_timeout_ms=30000)
            store = PostgresPartitionJobStore(scoped)
            store.ensure_schema()
            yield store
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _batch(store: PostgresPartitionJobStore, n: int) -> None:
    store.ensure_runtime_batch(batch_id=f"batch-{n}", batch_name=f"batch-{n}", data_type="optical", payload={})


def _enqueue(store: PostgresPartitionJobStore, n: int, *, limit: int = 10) -> None:
    store.create_attempt(
        batch_id=f"batch-{n}", task_id=f"partition-test-{n}", operation="test_run",
        payload={}, dispatch_admission_limit=limit,
    )


def test_queue_and_attempt_commit_together_and_loser_can_retry(attempts: PostgresPartitionJobStore) -> None:
    _batch(attempts, 1)
    _batch(attempts, 2)
    start = Barrier(2)

    def admit(n: int) -> tuple[int, bool]:
        other = PostgresPartitionJobStore(attempts.dsn)
        start.wait(timeout=10)
        try:
            _enqueue(other, n, limit=1)
        except PartitionDispatchQueueFull:
            return n, False
        return n, True

    with ThreadPoolExecutor(max_workers=2) as threads:
        outcomes = dict(threads.map(admit, [1, 2]))

    assert sorted(outcomes.values()) == [False, True]
    winner = next(n for n, ok in outcomes.items() if ok)
    loser = next(n for n, ok in outcomes.items() if not ok)
    assert attempts.get_attempt(f"partition-test-{winner}")["status"] == "queued"
    assert attempts.get_attempt(f"partition-test-{loser}") is None
    assert attempts.get_batch(f"batch-{loser}")["attempt_count"] == 0
    assert attempts.get_batch(f"batch-{loser}")["status"] == "pending"

    # A fresh store can dispatch the persisted winner. Retrying the same
    # active target through the legacy path cannot allocate another attempt.
    restarted = PostgresPartitionJobStore(attempts.dsn)
    dispatch = PartitionDispatchStore(restarted)
    with pytest.raises(PartitionBatchAlreadyActiveError):
        restarted.create_attempt(
            batch_id=f"batch-{winner}", task_id="duplicate", operation="test_run",
            payload={}, dispatch_admission_limit=1,
        )
    lease = dispatch.claim(max_active=1, lease_seconds=60)
    assert lease and lease.task_id == f"partition-test-{winner}"
    assert dispatch.release_terminal(lease, status="SUCCEEDED")
    _enqueue(restarted, loser, limit=1)
    assert dispatch.claim(max_active=1, lease_seconds=60).task_id == f"partition-test-{loser}"


def test_parallel_dispatchers_share_budget_and_expired_lease_is_fenced(attempts: PostgresPartitionJobStore) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    starter = Barrier(2)

    def claim(_: int):
        dispatch = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
        starter.wait(timeout=10)
        return dispatch.claim(max_active=1, lease_seconds=60)

    with ThreadPoolExecutor(max_workers=2) as threads:
        leases = list(threads.map(claim, [1, 2]))
    lease, = [item for item in leases if item is not None]
    restarted = PartitionDispatchStore(PostgresPartitionJobStore(attempts.dsn))
    assert restarted.confirm(lease)
    assert restarted.claim(max_active=1, lease_seconds=60) is None
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute(
            "UPDATE partition_dispatch_queue SET lease_expires_at = now() - interval '1 second' WHERE task_id = %s",
            (lease.task_id,),
        )
        conn.commit()

    recovered = restarted.claim(max_active=1, lease_seconds=60)
    assert recovered and recovered.task_id == lease.task_id
    assert recovered.submission_id == lease.submission_id
    assert recovered.generation == lease.generation + 1
    assert recovered.ray_job_confirmed
    assert not restarted.confirm(lease)
    assert not restarted.release_terminal(lease, status="FAILED")
    assert restarted.claim(max_active=1, lease_seconds=60) is None
    with pytest.raises(ValueError, match="terminal"):
        restarted.release_terminal(recovered, status="RUNNING")
    assert restarted.release_terminal(recovered, status="STOPPED")
    assert restarted.claim(max_active=1, lease_seconds=60).task_id != lease.task_id


def test_unknown_remote_status_keeps_slot_and_ordinary_attempt_is_not_dispatched(attempts: PostgresPartitionJobStore) -> None:
    _batch(attempts, 1)
    attempts.create_attempt(batch_id="batch-1", task_id="ordinary", operation="test_run", payload={})
    dispatch = PartitionDispatchStore(attempts)
    assert dispatch.claim(max_active=1, lease_seconds=60) is None
    for n in (2, 3):
        _batch(attempts, n)
        _enqueue(attempts, n)
    first = dispatch.claim(max_active=1, lease_seconds=60)
    assert first
    assert dispatch.defer(first, delay_seconds=0)
    assert not dispatch.confirm(first)
    again = dispatch.claim(max_active=1, lease_seconds=60)
    assert again and again.submission_id == first.submission_id
    assert not again.ray_job_confirmed
    assert dispatch.defer(again, delay_seconds=3600)
    assert dispatch.claim(max_active=1, lease_seconds=60) is None
    assert attempts.get_attempt(again.task_id)["status"] == "queued"


def test_attempt_and_batch_deletion_cannot_drop_live_dispatch_reservation(attempts: PostgresPartitionJobStore) -> None:
    from psycopg.errors import ForeignKeyViolation

    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    dispatch = PartitionDispatchStore(attempts)
    live = dispatch.claim(max_active=1, lease_seconds=60)
    assert live and live.task_id == "partition-test-1"

    for table, column, value in (
        ("partition_job_attempts", "task_id", live.task_id),
        ("partition_batches", "batch_id", "batch-1"),
    ):
        with pytest.raises(ForeignKeyViolation), attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute(f"DELETE FROM {table} WHERE {column} = %s", (value,))
    assert not dispatch.prune_released(live.task_id)
    assert dispatch.claim(max_active=1, lease_seconds=60) is None

    assert dispatch.release_terminal(live, status="STOPPED")
    assert dispatch.prune_released(live.task_id)
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("DELETE FROM partition_batches WHERE batch_id = %s", ("batch-1",))
        conn.commit()
    assert attempts.get_attempt(live.task_id) is None
    assert dispatch.claim(max_active=1, lease_seconds=60).task_id == "partition-test-2"


def test_lease_starts_after_budget_lock_and_fences_write_after_row_lock(attempts: PostgresPartitionJobStore) -> None:
    from threading import Event
    from time import sleep

    _batch(attempts, 1)
    _enqueue(attempts, 1)
    dispatch = PartitionDispatchStore(attempts)
    started = Event()

    def claim():
        started.set()
        return dispatch.claim(max_active=1, lease_seconds=1)

    def confirm(lease):
        started.set()
        return dispatch.confirm(lease)

    with ThreadPoolExecutor(max_workers=1) as executor:
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT singleton FROM partition_dispatch_control FOR UPDATE")
            future = executor.submit(claim)
            assert started.wait(10)
            sleep(1.15)
            assert not future.done()
            conn.commit()
        lease = future.result(timeout=10)
        assert lease
        assert dispatch.confirm(lease)

        started.clear()
        with attempts._connect() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT task_id FROM partition_dispatch_queue FOR UPDATE")
            future = executor.submit(confirm, lease)
            assert started.wait(10)
            sleep(1.15)
            assert not future.done()
            conn.commit()
        assert not future.result(timeout=10)


def test_admission_is_fail_safe_under_repeatable_read(attempts: PostgresPartitionJobStore) -> None:
    from psycopg.errors import SerializationFailure

    from cube_web.services.partition_dispatch_store import enqueue

    for n in (1, 2):
        _batch(attempts, n)
    # Simulate a stale database snapshot and a conflicting admission committed
    # by a different process. The underlying business attempt is also rolled back.
    attempts.ensure_dispatch_schema()
    with pytest.raises(SerializationFailure), attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cursor.execute("SELECT count(*) FROM partition_dispatch_queue")
        assert cursor.fetchone() == (0,)
        cursor.execute(
            """INSERT INTO partition_job_attempts
               (task_id,batch_id,operation,status,attempt_no,payload)
               VALUES ('stale-attempt','batch-2','test_run','queued',1,'{}')"""
        )
        _enqueue(PostgresPartitionJobStore(attempts.dsn), 1, limit=1)
        enqueue(cursor, task_id="stale-attempt", max_outstanding=1)
    assert attempts.get_attempt("stale-attempt") is None
    with pytest.raises(PartitionDispatchQueueFull):
        _enqueue(attempts, 2, limit=1)


class _FakeRayJobs:
    def __init__(self) -> None:
        self.remote: dict[str, str] = {}
        self.submissions: list[str] = []
        self.lookups: list[str] = []
        self.stops: list[str] = []
        self.lose_submit_reply = False
        self.lose_stop_reply = False
        self.hide_next_lookup = False
        self.lookup_unavailable = False

    def lookup(self, task_id: str, submission_id: str) -> str | None:
        assert task_id == submission_id
        self.lookups.append(submission_id)
        if self.lookup_unavailable:
            raise TimeoutError("lookup timeout")
        if self.hide_next_lookup:
            self.hide_next_lookup = False
            return None
        return self.remote.get(submission_id)

    def submit(self, task_id: str) -> str:
        self.submissions.append(task_id)
        if task_id in self.remote:
            raise ValueError("duplicate submission ID")
        self.remote[task_id] = "PENDING"
        if self.lose_submit_reply:
            self.lose_submit_reply = False
            raise TimeoutError("response lost after submission")
        return task_id

    def stop(self, ray_job_id: str) -> bool:
        self.stops.append(ray_job_id)
        if self.lose_stop_reply:
            self.lose_stop_reply = False
            raise TimeoutError("response lost during stop")
        return True


def _poller(attempts: PostgresPartitionJobStore, ray: _FakeRayJobs):
    from cube_web.services.partition_dispatcher import PartitionDispatcher

    return PartitionDispatcher(
        PostgresPartitionJobStore(attempts.dsn), ray, max_active=1, lease_seconds=60, recheck_seconds=1
    )


def _check_again(attempts: PostgresPartitionJobStore, task_id: str) -> None:
    with attempts._connect() as conn, conn.cursor() as cursor:
        cursor.execute(
            "UPDATE partition_dispatch_queue SET next_check_at = now() - interval '1 second' WHERE task_id = %s",
            (task_id,),
        )
        conn.commit()


def test_dispatcher_recovers_lost_reply_and_duplicate_id_without_early_release(attempts: PostgresPartitionJobStore) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    task = "partition-test-1"
    ray = _FakeRayJobs()
    ray.lose_submit_reply = True
    assert _poller(attempts, ray).step().outcome == "submission_uncertain"
    assert attempts.get_attempt(task)["status"] == "queued"

    # A replacement that sees a missing record also reuses the stable ID. Ray
    # rejects the duplicate, and a following lookup attaches to the same job.
    ray.hide_next_lookup = True
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "submission_uncertain"
    assert ray.submissions == [task, task]
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "remote_active"
    assert _poller(attempts, ray).step() is None  # #2 cannot take the live slot.

    ray.remote[task] = "SUCCEEDED"
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "business_reconcile_needed"
    assert _poller(attempts, ray).step() is None  # Remote terminal is insufficient.
    assert attempts.start_attempt(task)
    attempts.succeed_attempt(task, {"status": "completed"})
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "released"
    assert _poller(attempts, ray).step().task_id == "partition-test-2"
    assert ray.submissions == [task, task, "partition-test-2"]


def test_cancel_after_submit_intent_holds_slot_during_missing_reply_and_stop(attempts: PostgresPartitionJobStore) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    task = "partition-test-1"
    ray = _FakeRayJobs()
    ray.lose_submit_reply = True
    assert _poller(attempts, ray).step().outcome == "submission_uncertain"
    assert attempts.request_cancel(task)["status"] == "cancelled"

    ray.hide_next_lookup = True
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "remote_missing"
    assert _poller(attempts, ray).step() is None
    assert ray.submissions == [task]

    ray.remote[task] = "RUNNING"
    ray.lose_stop_reply = True
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "stop_uncertain"
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "stop_requested"
    assert _poller(attempts, ray).step() is None
    assert ray.stops == [task, task]

    ray.remote[task] = "STOPPED"
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "released"
    assert _poller(attempts, ray).step().task_id == "partition-test-2"


def test_cancel_without_submit_intent_releases_only_after_verified_absence(attempts: PostgresPartitionJobStore) -> None:
    for n in (1, 2):
        _batch(attempts, n)
        _enqueue(attempts, n)
    task = "partition-test-1"
    assert attempts.request_cancel(task)["status"] == "cancelled"
    ray = _FakeRayJobs()
    ray.lookup_unavailable = True
    assert _poller(attempts, ray).step().outcome == "lookup_uncertain"
    assert _poller(attempts, ray).step() is None
    ray.lookup_unavailable = False
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "unsubmitted_released"
    assert ray.submissions == []
    assert _poller(attempts, ray).step().task_id == "partition-test-2"


def test_confirmed_job_that_disappears_is_not_resubmitted(attempts: PostgresPartitionJobStore) -> None:
    _batch(attempts, 1)
    _enqueue(attempts, 1)
    task = "partition-test-1"
    ray = _FakeRayJobs()
    assert _poller(attempts, ray).step().outcome == "submitted"
    del ray.remote[task]
    _check_again(attempts, task)
    assert _poller(attempts, ray).step().outcome == "remote_missing"
    assert ray.submissions == [task]


def test_cancel_after_lookup_before_submit_authorization_blocks_post(monkeypatch, attempts: PostgresPartitionJobStore) -> None:
    _batch(attempts, 1)
    _enqueue(attempts, 1)
    task = "partition-test-1"
    ray = _FakeRayJobs()
    dispatcher = _poller(attempts, ray)
    authorize = dispatcher._queue.record_submission_start

    def cancel_before_authorization(lease):
        assert attempts.request_cancel(task)["status"] == "cancelled"
        return authorize(lease)

    monkeypatch.setattr(dispatcher._queue, "record_submission_start", cancel_before_authorization)
    assert dispatcher.step().outcome == "submission_disallowed"
    assert ray.submissions == []
    _check_again(attempts, task)
    assert dispatcher.step().outcome == "unsubmitted_released"


def test_expired_dispatcher_cannot_confirm_late_submit_reply(attempts: PostgresPartitionJobStore) -> None:
    _batch(attempts, 1)
    _enqueue(attempts, 1)
    task = "partition-test-1"

    class _ReplacementDuringSubmit(_FakeRayJobs):
        def submit(self, task_id: str) -> str:
            with attempts._connect() as conn, conn.cursor() as cursor:
                cursor.execute(
                    """UPDATE partition_dispatch_queue
                       SET lease_expires_at = now() - interval '1 second'
                       WHERE task_id = %s AND submission_started_at IS NOT NULL""",
                    (task_id,),
                )
                assert cursor.rowcount == 1  # Separate connection observes the committed submission intent.
                conn.commit()
            replacement = PartitionDispatchStore(attempts)
            lease = replacement.claim(max_active=1, lease_seconds=60)
            assert lease and lease.generation == 2 and lease.submission_started
            assert replacement.defer(lease, delay_seconds=0)
            return super().submit(task_id)

    ray = _ReplacementDuringSubmit()
    assert _poller(attempts, ray).step().outcome == "lease_lost"
    assert _poller(attempts, ray).step().outcome == "remote_active"
    assert attempts.get_attempt(task)["status"] == "queued"
    assert ray.submissions == [task]
