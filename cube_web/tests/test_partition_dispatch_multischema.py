"""Multi-schema scheduler regression suite against a disposable PostgreSQL database."""
from __future__ import annotations

import json
import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Barrier
from uuid import uuid4

import pytest
from test_partition_dispatch_store import _batch, _enqueue, _FakeRayJobs, dispatch_test_dsn

from cube_web.services.partition_dispatch_store import PartitionDispatchQueueFull
from cube_web.services.partition_dispatcher import PartitionDispatcher
from cube_web.services.partition_domain_schema import PARTITION_DOMAIN_SCHEMA_VERSION
from cube_web.services.partition_job_store import PostgresPartitionJobStore


@dataclass(frozen=True)
class Schemas:
    target: str
    fallback: str
    raw_dsn: str
    dsn: str
    target_only_dsn: str
    fallback_dsn: str


@pytest.fixture
def schemas() -> Iterator[Schemas]:
    raw_dsn = os.environ.get("CUBE_TEST_DISPATCH_DATABASE_DSN")
    if not raw_dsn:
        pytest.skip("CUBE_TEST_DISPATCH_DATABASE_DSN must point at an isolated test database")

    import psycopg
    from psycopg import sql

    token = uuid4().hex
    # The target's mixed-case name also tests safe identifier quoting.
    target, fallback = f"Dispatch_{token}", f"dispatch_neighbor_{token}"
    admin_dsn = dispatch_test_dsn(
        raw_dsn, search_path="", lock_timeout_ms=1200, statement_timeout_ms=8000,
    )
    with psycopg.connect(admin_dsn, autocommit=True, connect_timeout=8) as conn:
        for name in (target, fallback):
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        scoped = dispatch_test_dsn(
            raw_dsn, search_path=f'"{target}",{fallback}', lock_timeout_ms=1200, statement_timeout_ms=8000,
        )
        target_only = dispatch_test_dsn(
            raw_dsn, search_path=f'"{target}"', lock_timeout_ms=1200, statement_timeout_ms=8000,
        )
        neighbor = dispatch_test_dsn(
            raw_dsn, search_path=fallback, lock_timeout_ms=1200, statement_timeout_ms=8000,
        )
        try:
            yield Schemas(target, fallback, raw_dsn, scoped, target_only, neighbor)
        finally:
            for name in (target, fallback):
                conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


def _initialize(schemas: Schemas):
    # Both namespaces have the same named database objects.
    standalone = PostgresPartitionJobStore(schemas.target_only_dsn)
    standalone.ensure_dispatch_schema()
    neighbor = PostgresPartitionJobStore(schemas.fallback_dsn)
    neighbor.ensure_dispatch_schema()
    # Seed independently: otherwise the old implementation falsely treats an
    # empty target as ready from the neighbor alone, masking the duplicate check.
    return PostgresPartitionJobStore(schemas.dsn), neighbor


def _version(store):
    with store._connect() as conn:
        return conn.execute(
            "SELECT schema_version, installed_at FROM partition_domain_schema_version WHERE singleton = TRUE",
        ).fetchone()


def _object_exists(conn, schema: str, name: str) -> bool:
    return bool(conn.execute(
        "SELECT count(*) FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s",
        (schema, name),
    ).fetchone()[0])


class _IsolationStore(PostgresPartitionJobStore):
    def __init__(self, dsn: str, isolation: str) -> None:
        super().__init__(dsn)
        self._isolation = isolation.upper()

    def _connect(self):
        base = super()._connect()
        isolation = self._isolation

        @contextmanager
        def scoped():
            with base as conn:
                # SET TRANSACTION applies to the first statement in this new
                # transaction and is portable across PostgreSQL and openGauss.
                conn.execute(f"SET TRANSACTION ISOLATION LEVEL {isolation}")
                yield conn

        return scoped()


def test_ready_schema_does_not_attempt_ddl_even_with_neighbor_objects_and_ddl_lock(schemas: Schemas) -> None:
    target, neighbor = _initialize(schemas)
    target_before, neighbor_before = _version(target), _version(neighbor)

    # Normal reads and writes are allowed while ALTER TABLE would block.
    with target._connect() as holder:
        assert holder.execute("SELECT current_schema()").fetchone() == (schemas.target,)
        holder.execute("LOCK TABLE partition_batches IN ROW SHARE MODE")
        fresh = PostgresPartitionJobStore(schemas.dsn)
        fresh.ensure_dispatch_schema()
        assert fresh.list_batches() == []
    assert _version(target) == target_before
    assert _version(neighbor) == neighbor_before


def test_empty_target_does_not_borrow_ready_fallback(schemas: Schemas) -> None:
    neighbor = PostgresPartitionJobStore(schemas.fallback_dsn)
    neighbor.ensure_dispatch_schema()
    neighbor_before = _version(neighbor)
    target = PostgresPartitionJobStore(schemas.dsn)
    with target._connect() as conn:
        assert not _object_exists(conn, schemas.target, "partition_job_attempts")
        assert _object_exists(conn, schemas.fallback, "partition_job_attempts")
        assert not target._schema_ready(conn)
    target.ensure_dispatch_schema()
    with target._connect() as conn:
        assert _object_exists(conn, schemas.target, "partition_job_attempts")
    assert _version(neighbor) == neighbor_before


@pytest.mark.parametrize(
    ("object_name", "object_kind"),
    [
        ("partition_domain_schema_version", "TABLE"),
        ("partition_quality_errors", "TABLE"),
        ("idx_partition_attempts_batch", "INDEX"),
        ("idx_partition_dispatch_available", "INDEX"),
        ("idx_postprocess_dispatch_one_live", "INDEX"),
    ],
)
def test_missing_local_markers_are_not_satisfied_by_later_schema(
    schemas: Schemas, object_name: str, object_kind: str,
) -> None:
    from psycopg import sql

    target, neighbor = _initialize(schemas)
    neighbor_before = _version(neighbor)
    with target._connect() as conn:
        conn.execute(
            sql.SQL("DROP {} {}").format(sql.SQL(object_kind), sql.Identifier(schemas.target, object_name)),
        )
        # The same-named fallback object still exists in the later schema.
        assert _object_exists(conn, schemas.fallback, object_name)
        assert not _object_exists(conn, schemas.target, object_name)
        if object_name == "partition_domain_schema_version":
            # The fallback has a valid version and must not make the target ready.
            assert conn.execute(
                "SELECT schema_version FROM partition_domain_schema_version WHERE singleton",
            ).fetchone() == (PARTITION_DOMAIN_SCHEMA_VERSION,)
            assert not target._schema_ready(conn)
    fresh = PostgresPartitionJobStore(schemas.dsn)
    fresh.ensure_dispatch_schema()
    with target._connect() as conn:
        assert _object_exists(conn, schemas.target, object_name)
    assert _version(neighbor) == neighbor_before


@pytest.mark.parametrize("local_version", [None, "older-fixture-version"])
def test_empty_or_older_local_version_does_not_borrow_neighbor_version(schemas: Schemas, local_version) -> None:
    target, neighbor = _initialize(schemas)
    neighbor_before = _version(neighbor)
    with target._connect() as conn:
        if local_version is None:
            conn.execute("DELETE FROM partition_domain_schema_version WHERE singleton")
        else:
            conn.execute("UPDATE partition_domain_schema_version SET schema_version=%s WHERE singleton", (local_version,))
        assert not target._schema_ready(conn)
    PostgresPartitionJobStore(schemas.dsn).ensure_dispatch_schema()
    assert _version(target)[0] == PARTITION_DOMAIN_SCHEMA_VERSION
    assert _version(neighbor) == neighbor_before


def test_wrong_table_with_same_index_name_cannot_set_schema_ready(schemas: Schemas) -> None:
    from psycopg import sql

    target, neighbor = _initialize(schemas)
    neighbor_before = _version(neighbor)
    target_before = _version(target)
    with target._connect() as conn:
        conn.execute(
            sql.SQL("DROP INDEX {}").format(sql.Identifier(schemas.target, "idx_partition_attempts_batch")),
        )
        conn.execute("CREATE INDEX idx_partition_attempts_batch ON partition_assets (batch_id)")
        assert not target._schema_ready(conn)
    fresh = PostgresPartitionJobStore(schemas.dsn)
    with pytest.raises(RuntimeError, match="schema markers are incomplete"):
        fresh.ensure_schema()
    assert _version(neighbor) == neighbor_before
    assert _version(target) == target_before


def test_repairing_missing_index_preserves_failed_ingest(schemas: Schemas) -> None:
    from psycopg import sql

    target, _ = _initialize(schemas)
    _batch(target, 1)
    with target._connect() as conn:
        conn.execute(
            "UPDATE partition_batches SET status='succeeded', ingest_status='failed', "
            "ingest_job_id='fixture-job', ingest_error='fixture retained failure' WHERE batch_id='batch-1'",
        )
        conn.execute(
            sql.SQL("DROP INDEX {}").format(sql.Identifier(schemas.target, "idx_partition_attempts_batch")),
        )
    rebuilt = PostgresPartitionJobStore(schemas.dsn)
    rebuilt.ensure_dispatch_schema()
    with rebuilt._connect() as conn:
        assert conn.execute(
            "SELECT ingest_status, ingest_job_id, ingest_error FROM partition_batches WHERE batch_id='batch-1'",
        ).fetchone() == ("failed", "fixture-job", "fixture retained failure")


def test_missing_ingest_status_is_backfilled_before_setting_default(schemas: Schemas) -> None:
    target, _ = _initialize(schemas)
    for n in (1, 2):
        _batch(target, n)
    for batch_id in ("batch-carbon", "batch-carbon-done"):
        target.ensure_runtime_batch(
            batch_id=batch_id,
            batch_name=batch_id,
            data_type="carbon",
            payload={"ingest_enabled": True},
        )
    with target._connect() as conn:
        conn.execute("UPDATE partition_batches SET status='succeeded'")
        conn.execute(
            "UPDATE partition_batches SET normalized_payload=%s::jsonb WHERE batch_id=%s",
            (json.dumps({"ingest_enabled": False}), "batch-2"),
        )
        conn.execute(
            "UPDATE partition_batches SET ingested_at=now() WHERE batch_id=%s",
            ("batch-carbon-done",),
        )
        conn.execute("ALTER TABLE partition_batches DROP COLUMN ingest_status")
    rebuilt = PostgresPartitionJobStore(schemas.dsn)
    rebuilt.ensure_dispatch_schema()
    _batch(rebuilt, 3)
    with rebuilt._connect() as conn:
        assert conn.execute(
            "SELECT batch_id, ingest_status FROM partition_batches ORDER BY batch_id",
        ).fetchall() == [
            ("batch-1", "ingested"),
            ("batch-2", "ready"),
            ("batch-3", "not_ready"),
            ("batch-carbon", "ready"),
            ("batch-carbon-done", "ingested"),
        ]


@pytest.mark.parametrize("isolation", ["read committed", "repeatable read"])
def test_two_schema_admission_and_first_poll_keep_single_atomic_winner(schemas: Schemas, isolation: str) -> None:
    from psycopg.errors import SerializationFailure

    target, neighbor = _initialize(schemas)
    for n in (1, 2):
        _batch(target, n)
        _batch(neighbor, n)
    marker = _version(target)
    # The actual reservation transaction, not just the fixture, runs at this isolation.
    dsn = dispatch_test_dsn(
        schemas.raw_dsn, search_path=f'"{schemas.target}",{schemas.fallback}',
        lock_timeout_ms=1200, statement_timeout_ms=8000,
    )
    with _IsolationStore(dsn, isolation)._connect() as verification:
        assert verification.execute("SHOW transaction_isolation").fetchone() == (isolation,)
    simultaneous = Barrier(2)

    def admit(n):
        worker = _IsolationStore(dsn, isolation)
        simultaneous.wait(timeout=5)
        try:
            _enqueue(worker, n, limit=1)
        except (PartitionDispatchQueueFull, SerializationFailure):
            return n, False
        return n, True

    with ThreadPoolExecutor(max_workers=2) as threads:
        results = dict(threads.map(admit, (1, 2)))
    winner, = [n for n, accepted in results.items() if accepted]
    loser = 3 - winner
    assert target.get_attempt(f"partition-test-{loser}") is None
    assert target.get_batch(f"batch-{loser}")["attempt_count"] == 0
    assert all(neighbor.list_attempts(f"batch-{n}") == [] for n in (1, 2))
    assert _version(target) == marker

    fake_ray = _FakeRayJobs()
    dispatcher = PartitionDispatcher(
        _IsolationStore(dsn, isolation), fake_ray,
        max_active=1, lease_seconds=90, recheck_seconds=5,
    )
    first = dispatcher.step()
    assert first.task_id == f"partition-test-{winner}" and first.outcome == "submitted"
    assert fake_ray.submissions == [f"partition-test-{winner}"]
    assert dispatcher.step() is None
