"""Postprocessing reservations on the partition dispatcher's shared budget.

Only a trusted Web coordinator with an authoritative business claim may admit
or submit. Expiry fences the coordinator, not the Ray job or its allocation.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import uuid4

from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy, reservation_grant
from cube_web.services.partition_dispatch_store import (
    _active_resource_rows,
    _advance_turn,
    _capacity,
    _lock_budget,
)
from cube_web.services.partition_job_store import PostgresPartitionJobStore

PostprocessKind = Literal["quality", "ingest"]
ClaimGuard = Callable[[Any], bool]

_RAY_STATUS = frozenset({"PENDING", "RUNNING", "SUCCEEDED", "FAILED", "STOPPED"})
_RAY_TERMINAL = frozenset({"SUCCEEDED", "FAILED", "STOPPED"})
_LEASE_COLUMNS = """
    kind, business_id, business_generation, owner, submission_id, target_fingerprint,
    manifest_sha256, lease_generation, slot_grant, resource_reservation, submission_started_at IS NOT NULL,
    cancel_requested_at IS NOT NULL
"""


def _identifier(value: str, limit: int) -> None:
    if not isinstance(value, str) or not value.strip() or len(value) > limit or "\0" in value:
        raise ValueError("invalid postprocessing dispatch identity")


def target_fingerprint(target: str) -> str:
    """Bind a lease to the explicitly configured Ray Job API address."""
    _identifier(target, 1024)
    return hashlib.sha256(target.encode()).hexdigest()


def _positive(value: int) -> bool:
    return type(value) is int and value > 0


@dataclass(frozen=True)
class PostprocessKey:
    kind: PostprocessKind
    business_id: str
    business_generation: str

    def __post_init__(self) -> None:
        if self.kind not in ("quality", "ingest"):
            raise ValueError("unsupported postprocessing kind")
        _identifier(self.business_id, 192)
        _identifier(self.business_generation, 128)

    def values(self) -> tuple[str, str, str]:
        return self.kind, self.business_id, self.business_generation

    def digest(self) -> str:
        return hashlib.sha256(json.dumps(self.values(), separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class PostprocessDomainClaim:
    """Bind a trusted database guard to exactly its business key and principal."""

    key: PostprocessKey
    owner: str
    verify: ClaimGuard

    def __post_init__(self) -> None:
        _identifier(self.owner, 192)

    def __call__(self, cursor: Any) -> bool:
        return self.verify(cursor)


def _check_claim_binding(guard: PostprocessDomainClaim, key: PostprocessKey, owner: str) -> None:
    if not isinstance(guard, PostprocessDomainClaim) or (guard.key, guard.owner) != (key, owner):
        raise ValueError("postprocessing claim must match the reservation identity and owner")


@dataclass(frozen=True)
class PostprocessLease:
    key: PostprocessKey
    owner: str
    submission_id: str
    target_fingerprint: str
    manifest_sha256: str
    lease_generation: int
    slot_grant: int
    slot_resource: str
    submission_started: bool
    cancel_requested: bool

    def job_metadata(self) -> dict[str, str]:
        return {
            "cube_job_kind": self.key.kind,
            "cube_postprocess_identity": self.key.digest(),
            "cube_postprocess_manifest_sha256": self.manifest_sha256,
            "cube_dispatch_slot_grant": str(self.slot_grant),
            "cube_dispatch_slot_resource": self.slot_resource,
        }


@dataclass(frozen=True)
class PostprocessSettlement:
    status: str
    released_at: datetime
    cancel_requested: bool


@dataclass(frozen=True)
class PostprocessJobReceipt:
    """An uncached Ray Jobs GET response, fetched from the configured target."""

    target_fingerprint: str
    payload: object

    def status(self, lease: PostprocessLease) -> str:
        if not isinstance(self.payload, dict):
            raise ValueError("invalid postprocessing Ray Job response")
        metadata = self.payload.get("metadata")
        status = self.payload.get("status")
        if (
            self.target_fingerprint != lease.target_fingerprint
            or self.payload.get("type") != "SUBMISSION"
            or self.payload.get("submission_id") != lease.submission_id
            or not isinstance(metadata, dict)
            or any(metadata.get(key) != value for key, value in lease.job_metadata().items())
            or not isinstance(status, str)
            or status not in _RAY_STATUS
        ):
            raise ValueError("postprocessing Ray Job response does not match the persisted identity")
        return status


def _lease(row: tuple[Any, ...]) -> PostprocessLease:
    slots, worker = reservation_grant(row[8], row[9])
    if slots is None or worker is None:
        raise RuntimeError("postprocessing reservation is missing the common Worker grant")
    return PostprocessLease(
        PostprocessKey(row[0], row[1], row[2]), row[3], row[4], row[5], row[6], row[7], slots, worker, row[10], row[11],
    )


class PostprocessDispatchStore:
    """No automatic startup hook; use only with the existing domain coordinator."""

    def __init__(self, attempts: PostgresPartitionJobStore) -> None:
        self._attempts = attempts

    def reserve(
        self,
        key: PostprocessKey,
        *,
        owner: str,
        target: str,
        manifest_sha256: str,
        desired_slots: int,
        max_active: int,
        lease_seconds: int,
        policy: DispatchResourcePolicy,
        claim_is_current: PostprocessDomainClaim,
        fairness: DispatchFairnessPolicy | None = None,
    ) -> PostprocessLease | None:
        """Reserve for a verified current quality attempt or ingest claim.

        The callback must attest the exact kind, business ID, generation and
        principal under the authoritative Postgres business row locks. It may
        not do network I/O or acquire the budget lock. Lock order for admission
        is budget, then domain. Neither retries nor repeated reservations for an
        already-known generation get another Ray ID.
        """
        _identifier(owner, 192)
        _check_claim_binding(claim_is_current, key, owner)
        fingerprint = target_fingerprint(target)
        if not isinstance(manifest_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", manifest_sha256) is None:
            raise ValueError("a canonical manifest SHA-256 is required")
        if not all(_positive(value) for value in (desired_slots, max_active, lease_seconds)) or desired_slots > 64:
            raise ValueError("valid desired_slots, max_active and lease_seconds are required")
        self._attempts.ensure_dispatch_schema()
        with self._attempts._connect() as conn, conn.cursor() as cur:
            configured = policy.snapshot(max_active_drivers=max_active)
            configured_fair = fairness.snapshot() if fairness else None
            existing, existing_fair, _ = _lock_budget(cur)
            cur.execute(
                """
                SELECT 1 FROM postprocess_dispatch_reservation
                WHERE kind = %s AND business_id = %s AND (business_generation = %s OR released_at IS NULL)
                """,
                key.values(),
            )
            if cur.fetchone():
                conn.commit()
                return None
            allowed, available = _capacity(
                _active_resource_rows(cur), max_active=max_active,
                configured=configured, existing=existing,
                fairness=configured_fair, existing_fairness=existing_fair, policy=policy,
            )
            if not allowed or not available:
                conn.commit()
                return None
            if fairness is not None:
                cur.execute(
                    """
                    SELECT count(*) FROM (
                      SELECT 1 FROM partition_dispatch_queue q JOIN partition_job_attempts a USING (task_id)
                      WHERE q.reserved_at IS NOT NULL AND q.released_at IS NULL AND a.requested_by = %s
                        AND (q.microbatch_group_id IS NULL OR q.microbatch_is_anchor)
                      UNION ALL
                      SELECT 1 FROM postprocess_dispatch_reservation WHERE released_at IS NULL AND owner = %s
                    ) active
                    """,
                    (owner, owner),
                )
                if cur.fetchone()[0] >= fairness.per_owner_limit:
                    conn.commit()
                    return None
            if not claim_is_current(cur):
                conn.commit()
                return None
            slots = min(available, desired_slots)
            if (existing, existing_fair) != (configured, configured_fair):
                cur.execute(
                    "UPDATE partition_dispatch_control SET resource_policy = %s, fairness_policy = %s WHERE singleton",
                    (self._attempts._jsonb(configured), self._attempts._jsonb(configured_fair) if configured_fair else None),
                )
            if fairness is not None:
                _advance_turn(cur, owner)
            cur.execute(
                f"""
                INSERT INTO postprocess_dispatch_reservation
                  (kind, business_id, business_generation, owner, submission_id, target_fingerprint,
                   manifest_sha256, slot_grant, resource_reservation, lease_expires_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp() + %s * interval '1 second')
                RETURNING {_LEASE_COLUMNS}
                """,
                (
                    *key.values(), owner, f"postprocess-{key.kind}-{uuid4().hex}", fingerprint, manifest_sha256, slots,
                    self._attempts._jsonb(policy.per_slot.multiply(slots).totals()), lease_seconds,
                ),
            )
            lease = _lease(cur.fetchone())
            conn.commit()
            return lease

    def claim_due(
        self, *, target: str, lease_seconds: int, key: PostprocessKey | None = None,
    ) -> PostprocessLease | None:
        """Take over reconciliation, optionally only for the coordinator's exact business key."""
        fingerprint = target_fingerprint(target)
        if not _positive(lease_seconds):
            raise ValueError("lease_seconds must be positive")
        self._attempts.ensure_dispatch_schema()
        identity_filter = "AND (kind, business_id, business_generation) = (%s, %s, %s)" if key else ""
        with self._attempts._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE postprocess_dispatch_reservation p
                SET lease_generation = lease_generation + 1,
                    lease_expires_at = clock_timestamp() + %s * interval '1 second'
                WHERE p.submission_id = (
                    SELECT submission_id FROM postprocess_dispatch_reservation
                    WHERE target_fingerprint = %s AND released_at IS NULL AND next_check_at <= clock_timestamp()
                      AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
                      {identity_filter}
                    ORDER BY next_check_at, reserved_at, submission_id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                RETURNING {_LEASE_COLUMNS}
                """,
                (lease_seconds, fingerprint, *(key.values() if key else ())),
            )
            row = cur.fetchone()
            conn.commit()
            return _lease(row) if row else None

    def get_settlement(self, lease: PostprocessLease) -> PostprocessSettlement | None:
        """Read the recorded compute outcome, never a business/publication authorization."""
        self._attempts.ensure_dispatch_schema()
        with self._attempts._connect() as conn, conn.cursor() as cur:
            return self._get_settlement(cur, lease)

    @staticmethod
    def _get_settlement(cur: Any, lease: PostprocessLease, *, lock: bool = False) -> PostprocessSettlement | None:
        guard = " FOR SHARE" if lock else ""
        cur.execute(
            """
            SELECT terminal_reason, released_at, cancel_requested_at IS NOT NULL FROM postprocess_dispatch_reservation
            WHERE (kind, business_id, business_generation) = (%s, %s, %s)
              AND owner = %s AND submission_id = %s AND target_fingerprint = %s
              AND manifest_sha256 = %s AND released_at IS NOT NULL
              AND slot_grant = %s AND (resource_reservation - 'cpu_millis' - 'memory_mib')
                  = json_build_object(%s::text, slot_grant)::jsonb
            """ + guard,
            (
                *lease.key.values(), lease.owner, lease.submission_id, lease.target_fingerprint,
                lease.manifest_sha256, lease.slot_grant, lease.slot_resource,
            ),
        )
        row = cur.fetchone()
        return PostprocessSettlement(*row) if row else None

    @classmethod
    def accepts_successful_result(cls, cur: Any, lease: PostprocessLease, *, claim: PostprocessDomainClaim) -> bool:
        """Recheck exact success and the business guard on the caller's write transaction.

        The caller must already have validated the returned artifact against the
        exact manifest and scope, and must not commit/release locks before its
        final write. This neither mutates the domain nor approves publication.
        """
        _check_claim_binding(claim, lease.key, lease.owner)
        settlement = cls._get_settlement(cur, lease, lock=True)
        return settlement is not None and settlement.status == "SUCCEEDED" and not settlement.cancel_requested and claim(cur)

    def success_is_current(self, lease: PostprocessLease, *, claim: PostprocessDomainClaim) -> bool:
        """Short prefetch fence; the write transaction must check again."""
        with self._attempts._connect() as conn, conn.cursor() as cur:
            return self.accepts_successful_result(cur, lease, claim=claim)

    def retire_before_submit(self, lease: PostprocessLease) -> bool:
        """The holder may retire a reservation whose one-shot POST was never permitted."""
        return self._update_held(
            lease,
            "lease_expires_at = NULL, released_at = clock_timestamp(), terminal_reason = 'UNSUBMITTED'",
            extra="AND submission_started_at IS NULL",
        )

    def request_cancel(self, key: PostprocessKey) -> bool:
        """Called after authoritative business cancellation; never releases capacity."""
        self._attempts.ensure_dispatch_schema()
        with self._attempts._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE postprocess_dispatch_reservation
                SET cancel_requested_at = COALESCE(cancel_requested_at, clock_timestamp()),
                    next_check_at = LEAST(next_check_at, clock_timestamp())
                WHERE kind = %s AND business_id = %s AND business_generation = %s
                """,
                key.values(),
            )
            matched = cur.rowcount == 1
            conn.commit()
            return matched

    def start_submission(self, lease: PostprocessLease, *, claim_is_current: PostprocessDomainClaim) -> bool:
        """One durable submit permit per exact job. Never retry an ambiguous POST."""
        _check_claim_binding(claim_is_current, lease.key, lease.owner)
        return self._update_held(
            lease, "submission_started_at = clock_timestamp()",
            extra="AND submission_started_at IS NULL AND cancel_requested_at IS NULL",
            claim_is_current=claim_is_current,
        )

    def release_unsubmitted(self, lease: PostprocessLease) -> bool:
        """Only a durably cancelled key with no submit permit can be released this way."""
        return self._update_held(
            lease,
            "lease_expires_at = NULL, released_at = clock_timestamp(), terminal_reason = 'UNSUBMITTED'",
            extra="AND submission_started_at IS NULL AND cancel_requested_at IS NOT NULL",
        )

    def defer(self, lease: PostprocessLease, *, delay_seconds: int) -> bool:
        if type(delay_seconds) is not int or delay_seconds < 0:
            raise ValueError("delay_seconds must be nonnegative")
        return self._update_held(
            lease, "lease_expires_at = NULL, next_check_at = clock_timestamp() + %s * interval '1 second'",
            (delay_seconds,),
        )

    def settle(self, lease: PostprocessLease, receipt: PostprocessJobReceipt) -> bool:
        """Record positive terminal evidence, not a change in business state or publication."""
        status = receipt.status(lease)
        if status not in _RAY_TERMINAL:
            raise ValueError("a verified terminal Ray Job response is required")
        return self._update_held(
            lease,
            "lease_expires_at = NULL, released_at = clock_timestamp(), terminal_reason = %s",
            (status,),
            extra="AND submission_started_at IS NOT NULL",
        )

    def _update_held(
        self,
        lease: PostprocessLease,
        assignment: str,
        params: tuple[Any, ...] = (),
        *,
        extra: str = "",
        claim_is_current: ClaimGuard | None = None,
    ) -> bool:
        self._attempts.ensure_dispatch_schema()
        with self._attempts._connect() as conn, conn.cursor() as cur:
            # This row already exists; unlike reserve(), this transaction
            # cannot insert a new grant or take the global budget lock. A new
            # reserve() for the same key returns immediately if this row is
            # still active, before that transaction takes any domain locks.
            cur.execute(
                """
                SELECT submission_id FROM postprocess_dispatch_reservation
                WHERE submission_id = %s AND lease_generation = %s AND released_at IS NULL
                  AND lease_expires_at > clock_timestamp()
                FOR UPDATE
                """,
                (lease.submission_id, lease.lease_generation),
            )
            if cur.fetchone() is None or (claim_is_current is not None and not claim_is_current(cur)):
                conn.commit()
                return False
            # Check by DB wall time again after acquiring all locks. Neither a
            # stale coordinator nor a different target may settle a newer lease.
            cur.execute(
                f"""
                UPDATE postprocess_dispatch_reservation SET {assignment}
                WHERE kind = %s AND business_id = %s AND business_generation = %s
                  AND owner = %s AND submission_id = %s AND target_fingerprint = %s AND lease_generation = %s
                  AND manifest_sha256 = %s AND slot_grant = %s
                  AND (resource_reservation - 'cpu_millis' - 'memory_mib')
                      = json_build_object(%s::text, slot_grant)::jsonb
                  AND released_at IS NULL AND lease_expires_at > clock_timestamp()
                  {extra}
                """,
                (
                    *params, *lease.key.values(), lease.owner, lease.submission_id,
                    lease.target_fingerprint, lease.lease_generation, lease.manifest_sha256, lease.slot_grant, lease.slot_resource,
                ),
            )
            matched = cur.rowcount == 1
            conn.commit()
            return matched
