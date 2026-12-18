"""Durable dispatch admission and leases for managed Ray partition attempts.

A reservation represents a potentially live Ray Job. Expiring a dispatcher's
lease does NOT release its reservation or permit a new submission identity.
The dispatcher must reconcile the same submission ID before it frees a slot.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy, ResourceEnvelope, grant_slots, reservation_grant

if TYPE_CHECKING:
    from cube_web.services.partition_job_store import PostgresPartitionJobStore

DURABLE_DISPATCH_PAYLOAD_KEY = "_durable_dispatch"

_TERMINAL_RAY_STATUSES = frozenset({"SUCCEEDED", "FAILED", "STOPPED"})


class PartitionDispatchQueueFull(RuntimeError):
    """The persisted admission budget is exhausted; a caller can retry."""


@dataclass(frozen=True)
class DispatchLease:
    task_id: str
    submission_id: str
    generation: int
    ray_job_confirmed: bool
    submission_started: bool = False
    slot_grant: int | None = None
    slot_resource: str | None = None


def schema_ready(cursor: Any) -> bool:
    cursor.execute(
        """
        SELECT count(*) = 4 FROM information_schema.columns WHERE table_schema = current_schema()
          AND ((table_name = 'partition_dispatch_queue'
                AND column_name IN ('submission_started_at','slot_grant','resource_reservation'))
               OR (table_name = 'partition_dispatch_control' AND column_name = 'resource_policy'))
        """
    )
    row = cursor.fetchone()
    return bool(row and row[0])


def apply_schema(cursor: Any) -> None:
    # PartitionJobStore ensures the version row exists. Lock it only during the
    # separate dispatcher migration, not while transacting normal queue items.
    cursor.execute("SELECT singleton FROM partition_domain_schema_version WHERE singleton = TRUE FOR UPDATE")
    if schema_ready(cursor):
        return
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_control (
          singleton BOOLEAN PRIMARY KEY CHECK (singleton),
          revision BIGINT NOT NULL DEFAULT 0,
          resource_policy JSONB
        )
        """
    )
    cursor.execute(
        """
        INSERT INTO partition_dispatch_control (singleton)
        SELECT TRUE WHERE NOT EXISTS (SELECT 1 FROM partition_dispatch_control)
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_queue (
          task_id TEXT PRIMARY KEY REFERENCES partition_job_attempts(task_id) ON DELETE RESTRICT,
          submission_id TEXT NOT NULL UNIQUE,
          generation BIGINT NOT NULL DEFAULT 0,
          created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
          next_check_at TIMESTAMPTZ NOT NULL DEFAULT now(),
          lease_expires_at TIMESTAMPTZ,
          reserved_at TIMESTAMPTZ,
          ray_job_confirmed BOOLEAN NOT NULL DEFAULT FALSE,
          submission_started_at TIMESTAMPTZ,
          slot_grant INTEGER CHECK (slot_grant BETWEEN 1 AND 64),
          resource_reservation JSONB,
          released_at TIMESTAMPTZ,
          terminal_reason TEXT
        )
        """
    )
    for statement in (
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS submission_started_at TIMESTAMPTZ",
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS slot_grant INTEGER CHECK (slot_grant BETWEEN 1 AND 64)",
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS resource_reservation JSONB",
        "ALTER TABLE partition_dispatch_control ADD COLUMN IF NOT EXISTS resource_policy JSONB",
    ):
        cursor.execute(statement)
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_partition_dispatch_available
        ON partition_dispatch_queue (next_check_at, created_at, task_id)
        WHERE released_at IS NULL
        """
    )


def _lock_budget(cursor: Any) -> dict[str, Any] | None:
    # Change the row, not just lock it. Under REPEATABLE READ a transaction
    # with a stale snapshot must fail with a serialization error instead of
    # counting an outdated queue behind an unchanged lock row.
    cursor.execute(
        "UPDATE partition_dispatch_control SET revision = revision + 1 WHERE singleton = TRUE RETURNING resource_policy"
    )
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError("partition dispatch budget is not initialized")
    return row[0]


def ray_submission_id(task_id: str) -> str:
    """The attempt identity remains stable across dispatcher takeovers."""
    return f"partition-{task_id.removeprefix('partition-')}"


def enqueue(cursor: Any, *, task_id: str, max_outstanding: int) -> None:
    """Insert the dispatch intent using the *same transaction* as the attempt."""
    if max_outstanding < 1:
        raise ValueError("max_outstanding must be positive")
    _lock_budget(cursor)
    cursor.execute("SELECT count(*) FROM partition_dispatch_queue WHERE released_at IS NULL")
    if cursor.fetchone()[0] >= max_outstanding:
        raise PartitionDispatchQueueFull("Partition dispatch queue is full; retry later")
    cursor.execute(
        "INSERT INTO partition_dispatch_queue (task_id, submission_id) VALUES (%s, %s)",
        (task_id, ray_submission_id(task_id)),
    )


class PartitionDispatchStore:
    def __init__(self, attempt_store: PostgresPartitionJobStore) -> None:
        self._attempt_store = attempt_store

    def claim(
        self, *, max_active: int, lease_seconds: int, resource_policy: DispatchResourcePolicy | None = None,
    ) -> DispatchLease | None:
        if max_active < 1 or lease_seconds < 1:
            raise ValueError("max_active and lease_seconds must be positive")
        self._attempt_store.ensure_dispatch_schema()
        with self._attempt_store._connect() as conn, conn.cursor() as cur:
            configured = resource_policy.snapshot(max_active_drivers=max_active) if resource_policy else None
            existing_policy = _lock_budget(cur)
            cur.execute(
                "SELECT slot_grant, resource_reservation FROM partition_dispatch_queue "
                "WHERE reserved_at IS NOT NULL AND released_at IS NULL"
            )
            active = cur.fetchall()
            # A policy change never drops or re-prices a live reservation.
            # Conflicting pollers may take over those exact reservations but
            # cannot admit new work until the old policy drains.
            has_capacity = len(active) < max_active and (not active or configured == existing_policy)
            available_slots = None
            if has_capacity and resource_policy is not None:
                if any(slot is None or not isinstance(vector, dict) for slot, vector in active):
                    has_capacity = False
                else:
                    for slots, vector in active:
                        reservation_grant(slots, vector)
                    resources = [ResourceEnvelope.from_mapping(vector) for _, vector in active]
                    available_slots = grant_slots(
                        capacity=resource_policy.capacity,
                        reserved=resources,
                        per_slot=resource_policy.per_slot,
                        desired=resource_policy.max_slots_per_driver,
                    )
                    has_capacity = available_slots > 0
            elif has_capacity and resource_policy is None and any(slot is not None or vector is not None for slot, vector in active):
                has_capacity = False

            cur.execute(
                """
                SELECT task_id, reserved_at FROM partition_dispatch_queue
                WHERE released_at IS NULL AND next_check_at <= clock_timestamp()
                  AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
                  AND (reserved_at IS NOT NULL OR %s)
                ORDER BY next_check_at, created_at, task_id
                LIMIT 1 FOR UPDATE
                """,
                (has_capacity,),
            )
            row = cur.fetchone()
            if row is None:
                conn.commit()
                return None

            task_id, reserved_at = row
            chosen_slots = None
            chosen_vector = None
            if reserved_at is None:
                if configured != existing_policy:
                    cur.execute(
                        "UPDATE partition_dispatch_control SET resource_policy = %s WHERE singleton = TRUE",
                        (self._attempt_store._jsonb(configured) if configured is not None else None,),
                    )
                if resource_policy is not None:
                    if available_slots is None or available_slots < 1:
                        raise RuntimeError("No resource envelope available for a fresh partition reservation")
                    cur.execute("SELECT payload FROM partition_job_attempts WHERE task_id = %s", (task_id,))
                    attempt = cur.fetchone()
                    if attempt is None:
                        raise RuntimeError("Partition dispatch attempt disappeared during reservation")
                    requested = attempt[0].get("worker_container_limit") if isinstance(attempt[0], dict) else None
                    chosen_slots = min(available_slots, requested) if type(requested) is int and requested > 0 else available_slots
                    chosen_vector = self._attempt_store._jsonb(resource_policy.per_slot.multiply(chosen_slots).totals())

            cur.execute(
                """
                UPDATE partition_dispatch_queue
                SET slot_grant = CASE WHEN reserved_at IS NULL THEN %s ELSE slot_grant END,
                    resource_reservation = CASE WHEN reserved_at IS NULL THEN %s ELSE resource_reservation END,
                    reserved_at = COALESCE(reserved_at, clock_timestamp()),
                    generation = generation + 1,
                    lease_expires_at = clock_timestamp() + %s * interval '1 second'
                WHERE task_id = %s
                RETURNING task_id, submission_id, generation, ray_job_confirmed,
                          submission_started_at IS NOT NULL, slot_grant, resource_reservation
                """,
                (chosen_slots, chosen_vector, lease_seconds, task_id),
            )
            row = cur.fetchone()
            slots, worker = reservation_grant(row[5], row[6])
            lease = DispatchLease(*row[:5], slots, worker)
            conn.commit()
            return lease

    def confirm(self, lease: DispatchLease) -> bool:
        """Latch observed Ray acceptance; false means this lease can no longer write."""
        return self._update_held(lease, "ray_job_confirmed = TRUE")

    def record_submission_start(self, lease: DispatchLease) -> bool:
        """Durably permit POST for this generation only if the attempt is queued.

        The attempt lock orders this intent with attempt cancellation. Cancellation
        that commits *after* the intent may still race a POST; the driver start
        guard and remote reconciliation handle that case, never a new Ray ID.
        """
        self._attempt_store.ensure_dispatch_schema()
        with self._attempt_store._connect() as conn, conn.cursor() as cur:
            self._lock_lease_row(cur, lease)
            cur.execute("SELECT status FROM partition_job_attempts WHERE task_id = %s FOR UPDATE", (lease.task_id,))
            attempt = cur.fetchone()
            if not attempt or attempt[0] != "queued":
                conn.commit()
                return False
            cur.execute(
                """
                UPDATE partition_dispatch_queue
                SET submission_started_at = COALESCE(submission_started_at, clock_timestamp())
                WHERE task_id = %s AND submission_id = %s AND generation = %s
                  AND released_at IS NULL AND lease_expires_at > clock_timestamp()
                  AND NOT ray_job_confirmed
                """,
                (lease.task_id, lease.submission_id, lease.generation),
            )
            recorded = cur.rowcount == 1
            conn.commit()
            return recorded

    def release_unsubmitted(self, lease: DispatchLease) -> bool:
        """Free an abandoned attempt only if no remote submission was permitted."""
        return self._update_held(
            lease,
            "lease_expires_at = NULL, released_at = clock_timestamp(), terminal_reason = 'UNSUBMITTED'",
            require_unsubmitted=True,
        )

    def defer(self, lease: DispatchLease, *, delay_seconds: int) -> bool:
        """Release the lease, not its capacity reservation, for later reconciliation."""
        if delay_seconds < 0:
            raise ValueError("delay_seconds must not be negative")
        return self._update_held(
            lease,
            "lease_expires_at = NULL, next_check_at = clock_timestamp() + %s * interval '1 second'",
            (delay_seconds,),
        )

    def release_terminal(self, lease: DispatchLease, *, status: str) -> bool:
        """Release budget only after observing a terminal state for this Ray Job."""
        if status not in _TERMINAL_RAY_STATUSES:
            raise ValueError("terminal Ray Job status is required to release a dispatch slot")
        return self._update_held(
            lease, "lease_expires_at = NULL, released_at = clock_timestamp(), terminal_reason = %s", (status,)
        )

    def prune_released(self, task_id: str) -> bool:
        """Remove settled dispatch history before deleting the associated attempt.

        The FK restricts deleting an attempt or batch while any dispatch row
        exists; a still-live reservation cannot be implicitly released.
        """
        self._attempt_store.ensure_dispatch_schema()
        with self._attempt_store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM partition_dispatch_queue WHERE task_id = %s AND released_at IS NOT NULL",
                (task_id,),
            )
            deleted = cur.rowcount == 1
            conn.commit()
            return deleted

    @staticmethod
    def _lock_lease_row(cursor: Any, lease: DispatchLease) -> None:
        cursor.execute(
            "SELECT task_id FROM partition_dispatch_queue WHERE task_id = %s FOR UPDATE",
            (lease.task_id,),
        )

    def _update_held(
        self,
        lease: DispatchLease,
        assignment: str,
        params: tuple[Any, ...] = (),
        *,
        require_unsubmitted: bool = False,
    ) -> bool:
        self._attempt_store.ensure_dispatch_schema()
        with self._attempt_store._connect() as conn, conn.cursor() as cur:
            # Check wall time after acquiring the row lock, not at transaction
            # start or when the UPDATE first visits a row locked by another writer.
            self._lock_lease_row(cur, lease)
            extra = ""
            if require_unsubmitted:
                cur.execute("SELECT status FROM partition_job_attempts WHERE task_id = %s FOR UPDATE", (lease.task_id,))
                row = cur.fetchone()
                if not row or row[0] not in {"cancelled", "failed", "manual_required", "succeeded"}:
                    conn.commit()
                    return False
                extra = "AND submission_started_at IS NULL AND NOT ray_job_confirmed"
            cur.execute(
                f"""
                UPDATE partition_dispatch_queue SET {assignment}
                WHERE task_id = %s AND submission_id = %s AND generation = %s
                  AND released_at IS NULL AND lease_expires_at > clock_timestamp()
                  {extra}
                """,
                (*params, lease.task_id, lease.submission_id, lease.generation),
            )
            updated = cur.rowcount == 1
            conn.commit()
            return updated
