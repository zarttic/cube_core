"""Durable dispatch admission and leases for managed Ray partition attempts.

A reservation represents a potentially live Ray Job. Expiring a dispatcher's
lease does NOT release its reservation or permit a new submission identity.
The dispatcher must reconcile the same submission ID before it frees a slot.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from cube_web.services.dispatch_fairness import DispatchCandidate, DispatchFairnessPolicy, next_candidate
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
        SELECT count(*) = 10
          AND EXISTS (
              SELECT 1 FROM pg_catalog.pg_class c
              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema()
                AND c.relname = 'postprocess_dispatch_reservation' AND c.relkind = 'r'
          )
          AND 3 = (
              SELECT count(*) FROM pg_catalog.pg_indexes
              WHERE schemaname = current_schema()
                AND ((tablename = 'partition_dispatch_queue'
                      AND indexname = 'idx_partition_dispatch_available')
                     OR (tablename = 'postprocess_dispatch_reservation'
                         AND indexname IN ('idx_postprocess_dispatch_one_live','idx_postprocess_dispatch_available')))
          )
          AND EXISTS (
              SELECT 1 FROM pg_catalog.pg_trigger t
              JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema() AND c.relname = 'partition_dispatch_queue'
                AND t.tgname = 'partition_dispatch_joint_budget' AND t.tgenabled = 'O'
          )
          AND EXISTS (
              SELECT 1 FROM pg_catalog.pg_trigger t
              JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema() AND c.relname = 'partition_dispatch_queue'
                AND t.tgname = 'partition_dispatch_microbatch_budget' AND t.tgenabled = 'O'
          )
        FROM information_schema.columns WHERE table_schema = current_schema()
          AND ((table_name = 'partition_dispatch_queue'
                AND column_name IN ('submission_started_at','slot_grant','resource_reservation','microbatch_group_id','microbatch_is_anchor'))
               OR (table_name = 'partition_dispatch_control' AND column_name IN ('resource_policy','fairness_policy','last_lease_reconciled'))
               OR (table_name = 'partition_dispatch_owner_turn' AND column_name IN ('owner','last_turn_at')))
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
          resource_policy JSONB,
          fairness_policy JSONB,
          last_lease_reconciled BOOLEAN NOT NULL DEFAULT FALSE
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
          microbatch_group_id TEXT,
          microbatch_is_anchor BOOLEAN NOT NULL DEFAULT FALSE,
          released_at TIMESTAMPTZ,
          terminal_reason TEXT
        )
        """
    )
    for statement in (
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS submission_started_at TIMESTAMPTZ",
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS slot_grant INTEGER CHECK (slot_grant BETWEEN 1 AND 64)",
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS resource_reservation JSONB",
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS microbatch_group_id TEXT",
        "ALTER TABLE partition_dispatch_queue ADD COLUMN IF NOT EXISTS microbatch_is_anchor BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE partition_dispatch_control ADD COLUMN IF NOT EXISTS resource_policy JSONB",
        "ALTER TABLE partition_dispatch_control ADD COLUMN IF NOT EXISTS fairness_policy JSONB",
        "ALTER TABLE partition_dispatch_control ADD COLUMN IF NOT EXISTS last_lease_reconciled BOOLEAN NOT NULL DEFAULT FALSE",
    ):
        cursor.execute(statement)
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_owner_turn (
          owner TEXT PRIMARY KEY CHECK (owner <> ''),
          last_turn_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_partition_dispatch_available
        ON partition_dispatch_queue (next_check_at, created_at, task_id)
        WHERE released_at IS NULL
        """
    )

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS postprocess_dispatch_reservation (
          kind TEXT NOT NULL CHECK (kind IN ('quality','ingest')),
          business_id TEXT NOT NULL CHECK (length(business_id) BETWEEN 1 AND 192),
          business_generation TEXT NOT NULL CHECK (length(business_generation) BETWEEN 1 AND 128),
          owner TEXT NOT NULL CHECK (length(owner) BETWEEN 1 AND 192),
          submission_id TEXT NOT NULL UNIQUE,
          target_fingerprint TEXT NOT NULL CHECK (length(target_fingerprint) = 64),
          manifest_sha256 TEXT NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
          lease_generation BIGINT NOT NULL DEFAULT 1 CHECK (lease_generation > 0),
          reserved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
          lease_expires_at TIMESTAMPTZ,
          next_check_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
          submission_started_at TIMESTAMPTZ,
          cancel_requested_at TIMESTAMPTZ,
          slot_grant INTEGER NOT NULL CHECK (slot_grant BETWEEN 1 AND 64),
          resource_reservation JSONB NOT NULL,
          released_at TIMESTAMPTZ,
          terminal_reason TEXT CHECK (terminal_reason IN ('UNSUBMITTED','SUCCEEDED','FAILED','STOPPED')),
          PRIMARY KEY (kind, business_id, business_generation),
          CHECK ((released_at IS NULL) = (terminal_reason IS NULL)),
          CHECK (terminal_reason IS NULL OR
                 ((terminal_reason = 'UNSUBMITTED') = (submission_started_at IS NULL)))
        )
        """
    )
    cursor.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_postprocess_dispatch_one_live
        ON postprocess_dispatch_reservation (kind, business_id) WHERE released_at IS NULL
        """
    )
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_postprocess_dispatch_available
        ON postprocess_dispatch_reservation (target_fingerprint, next_check_at, reserved_at, submission_id)
        WHERE released_at IS NULL
        """
    )
    # Old partition pollers share the revision lock but do not count quality
    # or ingest. Block their fresh claims when these reservations are present.
    # This is an upgrade guard, not a security boundary against direct SQL.
    # Hold the queue table exclusively while guards are replaced so an old
    # poller cannot claim capacity with the triggers absent. openGauss lacks
    # CREATE OR REPLACE TRIGGER and current_setting(name, missing_ok).
    cursor.execute("LOCK TABLE partition_dispatch_queue IN ACCESS EXCLUSIVE MODE")
    cursor.execute(
        """
        CREATE OR REPLACE FUNCTION partition_dispatch_require_joint_budget()
        RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        DECLARE
          budget_flag TEXT;
        BEGIN
          BEGIN
            budget_flag := current_setting('cube.dispatch_joint_budget_v1');
          EXCEPTION WHEN undefined_object THEN
            budget_flag := NULL;
          END;
          IF budget_flag IS DISTINCT FROM '1'
             AND EXISTS (SELECT 1 FROM postprocess_dispatch_reservation WHERE released_at IS NULL)
          THEN
            RAISE EXCEPTION 'partition dispatch poller must account for live postprocess reservations'
              USING ERRCODE = 'check_violation';
          END IF;
          RETURN NEW;
        END;
        $$
        """
    )
    cursor.execute("DROP TRIGGER IF EXISTS partition_dispatch_joint_budget ON partition_dispatch_queue")
    cursor.execute(
        """
        CREATE TRIGGER partition_dispatch_joint_budget BEFORE UPDATE OF reserved_at
        ON partition_dispatch_queue FOR EACH ROW
        WHEN (OLD.reserved_at IS NULL AND NEW.reserved_at IS NOT NULL)
        EXECUTE FUNCTION partition_dispatch_require_joint_budget()
        """
    )

    # Mixed-version guard: only allocators that read this ledger may claim
    # fresh capacity while its group reservations are live.
    cursor.execute(
        """
        CREATE OR REPLACE FUNCTION partition_dispatch_require_microbatch_budget()
        RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
        DECLARE
          budget_flag TEXT;
        BEGIN
          BEGIN
            budget_flag := current_setting('cube.dispatch_microbatch_budget_v1');
          EXCEPTION WHEN undefined_object THEN
            budget_flag := NULL;
          END;
          IF budget_flag IS DISTINCT FROM '1'
             AND EXISTS (
                 SELECT 1 FROM partition_dispatch_queue
                 WHERE microbatch_group_id IS NOT NULL AND microbatch_is_anchor AND released_at IS NULL
             )
          THEN
            RAISE EXCEPTION 'partition dispatcher must account for live microbatch reservations'
              USING ERRCODE = 'check_violation';
          END IF;
          RETURN NEW;
        END;
        $$
        """
    )
    cursor.execute("DROP TRIGGER IF EXISTS partition_dispatch_microbatch_budget ON partition_dispatch_queue")
    cursor.execute(
        """
        CREATE TRIGGER partition_dispatch_microbatch_budget BEFORE UPDATE OF reserved_at
        ON partition_dispatch_queue FOR EACH ROW
        WHEN (OLD.reserved_at IS NULL AND NEW.reserved_at IS NOT NULL)
        EXECUTE FUNCTION partition_dispatch_require_microbatch_budget()
        """
    )


def _lock_budget(cursor: Any) -> tuple[dict[str, Any] | None, dict[str, Any] | None, bool]:
    # Change the row, not just lock it. Under REPEATABLE READ a transaction
    # with a stale snapshot must fail with a serialization error instead of
    # counting an outdated queue behind an unchanged lock row.
    cursor.execute(
        """
        UPDATE partition_dispatch_control SET revision = revision + 1 WHERE singleton = TRUE
        RETURNING resource_policy, fairness_policy, last_lease_reconciled
        """
    )
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError("partition dispatch budget is not initialized")
    return row[0], row[1], row[2]


def _active_resource_rows(cursor: Any) -> list[tuple[int | None, dict[str, int] | None]]:
    """Read the common ledger while holding the budget revision lock."""
    cursor.execute(
        """
        SELECT slot_grant, resource_reservation FROM partition_dispatch_queue
        WHERE reserved_at IS NOT NULL AND released_at IS NULL
          AND (microbatch_group_id IS NULL OR microbatch_is_anchor)
        UNION ALL
        SELECT slot_grant, resource_reservation FROM postprocess_dispatch_reservation
        WHERE released_at IS NULL
        """
    )
    rows = cursor.fetchall()
    cursor.execute(
        "SELECT set_config('cube.dispatch_joint_budget_v1', '1', TRUE), "
        "set_config('cube.dispatch_microbatch_budget_v1', '1', TRUE)"
    )
    return rows


def _capacity(
    active: list[tuple[int | None, dict[str, int] | None]],
    *,
    max_active: int,
    configured: dict[str, Any] | None,
    existing: dict[str, Any] | None,
    fairness: dict[str, Any] | None,
    existing_fairness: dict[str, Any] | None,
    policy: DispatchResourcePolicy | None,
) -> tuple[bool, int | None]:
    # Never re-price a live reservation or let mismatched pollers admit work.
    if len(active) >= max_active or (active and (configured, fairness) != (existing, existing_fairness)):
        return False, None
    if policy is None:
        return not any(slot is not None or vector is not None for slot, vector in active), None
    if any(slot is None or not isinstance(vector, dict) for slot, vector in active):
        return False, None
    resources = []
    for slots, vector in active:
        reservation_grant(slots, vector)
        resources.append(ResourceEnvelope.from_mapping(vector))
    available = grant_slots(
        capacity=policy.capacity, reserved=resources, per_slot=policy.per_slot, desired=policy.max_slots_per_driver,
    )
    return available > 0, available


def _owner_postprocess_active(cursor: Any) -> Counter[str]:
    cursor.execute(
        "SELECT owner, count(*) FROM postprocess_dispatch_reservation WHERE released_at IS NULL GROUP BY owner"
    )
    return Counter(dict(cursor.fetchall()))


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


def _candidate_rows(cursor: Any, *, reserved: bool) -> list[tuple[Any, ...]]:
    # dataset_partitions is written by the strict Workflow after resolving each
    # dataset's execution contract. Fetch only those method names, not the full
    # potentially large request payload, and never use a serialized user priority.
    category = "IS NOT NULL" if reserved else "IS NULL"
    ready = "AND (q.microbatch_group_id IS NULL OR q.microbatch_is_anchor)" if reserved else """
      AND q.next_check_at <= clock_timestamp()
      AND (q.lease_expires_at IS NULL OR q.lease_expires_at <= clock_timestamp())
    """
    cursor.execute(
        f"""
        SELECT q.task_id, a.requested_by, q.created_at,
            ARRAY(
                SELECT DISTINCT CASE
                    WHEN COALESCE(part ->> 'data_type', '') = 'carbon' THEN 'logical'
                    ELSE part ->> 'partition_method'
                END
                FROM jsonb_array_elements(CASE
                    WHEN a.payload ->> 'strict_partition_request' = 'true'
                      AND jsonb_typeof(a.payload -> 'dataset_partitions') = 'array'
                    THEN a.payload -> 'dataset_partitions'
                    ELSE '[]'::jsonb END
                ) AS ds_part(part)
            ) AS methods
        FROM partition_dispatch_queue q JOIN partition_job_attempts a ON a.task_id = q.task_id
        WHERE q.released_at IS NULL AND q.reserved_at {category}
        {ready}
        ORDER BY q.created_at, q.task_id
        """
    )
    return cursor.fetchall()


def _select_fair_new(cursor: Any, policy: DispatchFairnessPolicy) -> DispatchCandidate | None:
    cursor.execute("SELECT clock_timestamp()")
    now = cursor.fetchone()[0]
    owner_active = _owner_postprocess_active(cursor)
    class_active: Counter[str] = Counter()
    for task_id, owner, queued_at, methods in _candidate_rows(cursor, reserved=True):
        try:
            item = policy.candidate(task_id, owner, methods, queued_at)
        except (TypeError, ValueError):
            # Unclassifiable live jobs cannot lead to understated hard caps.
            return None
        owner_active[item.owner] += 1
        class_active.update(item.required_classes)

    candidates = []
    for task_id, owner, queued_at, methods in _candidate_rows(cursor, reserved=False):
        try:
            candidates.append(policy.candidate(task_id, owner, methods, queued_at))
        except (TypeError, ValueError):
            continue  # No grant for an unverified owner/class outside the contract.
    if not candidates:
        return None
    owners = sorted({item.owner for item in candidates})
    cursor.execute(
        "SELECT owner, last_turn_at FROM partition_dispatch_owner_turn WHERE owner = ANY(%s::text[])",
        (owners,),
    )
    return next_candidate(
        candidates,
        now=now,
        owner_active=owner_active,
        class_active=class_active,
        owner_last_turn=dict(cursor.fetchall()),
        per_owner_limit=policy.per_owner_limit,
        class_limits=dict(policy.class_limits),
        class_soft_shares=dict(policy.class_soft_shares),
        promotion_seconds=policy.promotion_seconds,
    )


def _advance_turn(cursor: Any, owner: str) -> None:
    cursor.execute(
        """
        MERGE INTO partition_dispatch_owner_turn target
        USING (SELECT %s::text AS owner, clock_timestamp() AS turn_at) source
        ON (target.owner = source.owner)
        WHEN MATCHED THEN UPDATE SET last_turn_at = source.turn_at
        WHEN NOT MATCHED THEN INSERT (owner, last_turn_at) VALUES (source.owner, source.turn_at)
        """,
        (owner,),
    )


def _claim_ready_row(cursor: Any, *, allow_fresh: bool) -> tuple[str, Any] | None:
    cursor.execute(
        """
        SELECT task_id, reserved_at FROM partition_dispatch_queue
        WHERE released_at IS NULL AND microbatch_group_id IS NULL AND next_check_at <= clock_timestamp()
          AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
          AND (reserved_at IS NOT NULL OR %s)
        ORDER BY next_check_at, created_at, task_id
        LIMIT 1 FOR UPDATE
        """,
        (allow_fresh,),
    )
    return cursor.fetchone()


def _lock_fair_candidate(cursor: Any, chosen: DispatchCandidate | None) -> tuple[str, Any] | None:
    if chosen is None:
        return None
    cursor.execute(
        """
        SELECT task_id, reserved_at FROM partition_dispatch_queue
        WHERE task_id = %s AND reserved_at IS NULL AND released_at IS NULL AND microbatch_group_id IS NULL
          AND next_check_at <= clock_timestamp()
          AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
        FOR UPDATE
        """,
        (chosen.task_id,),
    )
    return cursor.fetchone()


class PartitionDispatchStore:
    def __init__(self, attempt_store: PostgresPartitionJobStore) -> None:
        self._attempt_store = attempt_store

    def claim(
        self, *, max_active: int, lease_seconds: int, resource_policy: DispatchResourcePolicy | None = None,
        fairness_policy: DispatchFairnessPolicy | None = None, allow_fresh: bool = True,
    ) -> DispatchLease | None:
        if max_active < 1 or lease_seconds < 1:
            raise ValueError("max_active and lease_seconds must be positive")
        if fairness_policy is not None and resource_policy is None:
            raise ValueError("fair dispatch requires a shared resource policy")
        self._attempt_store.ensure_dispatch_schema()
        with self._attempt_store._connect() as conn, conn.cursor() as cur:
            configured = resource_policy.snapshot(max_active_drivers=max_active) if resource_policy else None
            fair_policy = fairness_policy.snapshot() if fairness_policy else None
            existing_policy, existing_fair_policy, last_reconciled = _lock_budget(cur)
            has_capacity, available_slots = _capacity(
                _active_resource_rows(cur), max_active=max_active, configured=configured, existing=existing_policy,
                fairness=fair_policy, existing_fairness=existing_fair_policy, policy=resource_policy,
            )

            chosen = None
            if allow_fresh and has_capacity and fairness_policy is not None:
                # Alternate when both kinds are ready, persisted across poller
                # restarts. Remote checks must not starve fresh eligible work
                # (or vice versa during a large admission burst).
                row = None if last_reconciled else _claim_ready_row(cur, allow_fresh=False)
                if row is None:
                    candidate = _select_fair_new(cur, fairness_policy)
                    row = _lock_fair_candidate(cur, candidate)
                    if row is not None:
                        chosen = candidate
                    elif last_reconciled:
                        row = _claim_ready_row(cur, allow_fresh=False)
            else:
                row = _claim_ready_row(cur, allow_fresh=allow_fresh and has_capacity and fairness_policy is None)
            if row is None:
                conn.commit()
                return None

            task_id, reserved_at = row
            chosen_slots = None
            chosen_vector = None
            if reserved_at is None:
                if configured != existing_policy or fair_policy != existing_fair_policy:
                    cur.execute(
                        "UPDATE partition_dispatch_control SET resource_policy = %s, fairness_policy = %s WHERE singleton = TRUE",
                        (
                            self._attempt_store._jsonb(configured) if configured is not None else None,
                            self._attempt_store._jsonb(fair_policy) if fair_policy is not None else None,
                        ),
                    )
                if chosen is not None:
                    _advance_turn(cur, chosen.owner)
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

            if fair_policy is not None or existing_fair_policy is not None:
                cur.execute(
                    "UPDATE partition_dispatch_control SET last_lease_reconciled = %s WHERE singleton = TRUE",
                    (reserved_at is not None,),
                )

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
            returned = cur.fetchone()
            if returned is None:
                raise RuntimeError("leased partition reservation disappeared before acknowledgment")
            task_id, submission, generation, confirmed, begun, slot_grant, envelope = returned
            slots, worker = reservation_grant(slot_grant, envelope)
            lease = DispatchLease(task_id, submission, generation, confirmed, begun, slots, worker)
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
