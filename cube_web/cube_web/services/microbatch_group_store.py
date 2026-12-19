"""Transactional admission and sticky remote reconciliation for a logical group.

The production poller intentionally has no group submitter yet. The group store
expects already verified object-lock/version evidence from a trusted internal
caller; catalog checksums are not evidence of physical object immutability.
"""
from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy, reservation_grant
from cube_web.services.partition_dispatch_store import (
    _active_resource_rows,
    _advance_turn,
    _capacity,
    _lock_budget,
    _select_fair_new,
)
from cube_web.services.partition_microbatch import (
    MicrobatchProfile,
    _catalog,
    _digest,
    ensure_microbatch_schema,
    microbatch_plan,
    read_eligible_members,
)

if TYPE_CHECKING:
    from cube_web.services.partition_job_store import PostgresPartitionJobStore

_TARGET = re.compile(r"^[0-9a-f]{64}$")
_REMOTE_TERMINAL = frozenset({"FAILED", "STOPPED", "SUCCEEDED"})


@dataclass(frozen=True)
class VerifiedImmutableObject:
    """Result of a trusted check (not a client declaration or catalog record)."""

    realm: str
    uri: str
    checksum: str
    version_id: str

    def matches(self, *, profile: MicrobatchProfile, uri: str, checksum: str) -> bool:
        return (
            self.realm == profile.realm() and self.uri == uri and self.checksum == checksum
            and isinstance(self.version_id, str) and 0 < len(self.version_id) <= 256
            and self.version_id == self.version_id.strip() and self.version_id.lower() != "null"
        )


@dataclass(frozen=True)
class GroupLease:
    group_id: str
    submission_id: str
    task_ids: tuple[str, ...]
    generation: int
    submission_started: bool
    confirmed: bool
    slot_grant: int
    slot_resource: str
    source_versions: tuple[str, ...]
    ray_target_fingerprint: str
    source_realm: str

    def manifest_fingerprint(self) -> str:
        canonical = json.dumps([
            "partition-microbatch-v1", self.group_id, self.submission_id, self.ray_target_fingerprint,
            self.task_ids, self.source_versions, self.source_realm, self.slot_grant, self.slot_resource,
        ], separators=(",", ":"))
        return sha256(canonical.encode()).hexdigest()


@dataclass(frozen=True)
class GroupJobReceipt:
    """An exact external Ray record decoded by a trusted transport adapter."""

    ray_target_fingerprint: str
    group_id: str
    submission_id: str
    manifest_fingerprint: str
    status: str
    job_type: str
    job_kind: str

    def matches(self, manifest: GroupLease) -> bool:
        return (
            self.ray_target_fingerprint == manifest.ray_target_fingerprint
            and self.group_id == manifest.group_id and self.submission_id == manifest.submission_id
            and self.manifest_fingerprint == manifest.manifest_fingerprint()
            and self.job_type == "SUBMISSION" and self.job_kind == "partition_microbatch"
            and isinstance(self.status, str) and (self.status in _REMOTE_TERMINAL or self.status in {"PENDING", "RUNNING"})
        )


def _group_schema(cursor: Any) -> None:
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_microbatch_groups (
          group_id TEXT PRIMARY KEY, submission_id TEXT NOT NULL UNIQUE, owner TEXT NOT NULL,
          ray_target_fingerprint TEXT NOT NULL, source_realm TEXT NOT NULL,
          members TEXT[] NOT NULL
            CHECK (COALESCE(array_length(members, 1), 0) BETWEEN 2 AND 8),
          source_versions TEXT[] NOT NULL
            CHECK (COALESCE(array_length(source_versions, 1), 0)
                   = COALESCE(array_length(members, 1), 0)),
          authorization_expires_at TIMESTAMPTZ NOT NULL, catalog_authority TEXT NOT NULL,
          slot_grant INTEGER NOT NULL CHECK (slot_grant BETWEEN 1 AND 64),
          resource_reservation JSONB NOT NULL,
          generation BIGINT NOT NULL DEFAULT 1, lease_expires_at TIMESTAMPTZ NOT NULL,
          next_check_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
          submission_started_at TIMESTAMPTZ, submission_aborted_at TIMESTAMPTZ,
          confirmed_at TIMESTAMPTZ, driver_token TEXT,
          terminal_observed_at TIMESTAMPTZ, observed_terminal_status TEXT,
          released_at TIMESTAMPTZ, terminal_reason TEXT
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_microbatch_members (
          group_id TEXT NOT NULL REFERENCES partition_dispatch_microbatch_groups(group_id) ON DELETE RESTRICT,
          task_id TEXT UNIQUE NOT NULL REFERENCES partition_dispatch_queue(task_id) ON DELETE RESTRICT,
          ordinal INTEGER NOT NULL CHECK (ordinal BETWEEN 0 AND 7),
          entered_at TIMESTAMPTZ, ended_at TIMESTAMPTZ,
          PRIMARY KEY (group_id, ordinal)
        )
        """
    )


_SELECT_LEASE = """group_id, submission_id, members, generation,
    submission_started_at IS NOT NULL, confirmed_at IS NOT NULL, slot_grant, resource_reservation, source_versions, ray_target_fingerprint, source_realm"""


def _lease(row: tuple[Any, ...]) -> GroupLease:
    slots, label = reservation_grant(row[6], row[7])
    if slots is None or label is None:
        raise RuntimeError("microbatch group does not have a valid metered grant")
    return GroupLease(row[0], row[1], tuple(row[2]), row[3], row[4], row[5], slots, label, tuple(row[8]), row[9], row[10])


def _lock_member_catalog(cursor: Any, task_ids: tuple[str, ...]) -> None:
    # Parent key locks exclude newly inserted conflicting restrictions or
    # bands. Existing child rows are separately locked against field updates.
    queries = (
        ("datasets", "d", "d.dataset_id=e.dataset_id", "dataset_id", "UPDATE"),
        ("scenes", "d", "d.scene_id=e.scene_id", "scene_id", "UPDATE"),
        ("scene_assets", "d", "d.scene_id=e.scene_id AND d.asset_id=e.asset_id", "asset_id", "UPDATE"),
        ("dataset_role_restrictions", "d", "d.dataset_id=e.dataset_id", "dataset_id", "SHARE"),
        ("scene_bands", "d", "d.scene_id=e.scene_id AND d.asset_id=e.asset_id", "band_code", "SHARE"),
    )
    for table, alias, join, order, mode in queries:
        cursor.execute(
            f"SELECT d.{order} FROM {table} {alias} JOIN partition_dispatch_microbatch_eligibility e ON {join} "
            f"WHERE e.task_id=ANY(%s::text[]) ORDER BY e.task_id,d.{order} FOR {mode} OF d",
            (list(task_ids),),
        )
        cursor.fetchall()


class MicrobatchGroupStore:
    def __init__(self, store: PostgresPartitionJobStore) -> None:
        self._store = store
        self._schema_ready = False

    def ensure_schema(self) -> None:
        if self._schema_ready:
            return
        ensure_microbatch_schema(self._store)

        def ready(cursor: Any) -> bool:
            cursor.execute(
                "SELECT count(*) = 2 FROM information_schema.tables WHERE table_schema=current_schema() "
                "AND table_name IN ('partition_dispatch_microbatch_groups','partition_dispatch_microbatch_members')"
            )
            return bool(cursor.fetchone()[0])

        with self._store._connect() as conn, conn.cursor() as cur:
            if not ready(cur):
                cur.execute("SELECT singleton FROM partition_domain_schema_version WHERE singleton = TRUE FOR UPDATE")
                if not ready(cur):
                    _group_schema(cur)
        self._schema_ready = True

    def reserve(
        self, task_ids: tuple[str, ...], *, profile: MicrobatchProfile,
        verified_sources: Mapping[str, VerifiedImmutableObject] | None,
        resource_policy: DispatchResourcePolicy, fairness_policy: DispatchFairnessPolicy,
        max_cost: int, max_active: int, lease_seconds: int, ray_target_fingerprint: str,
    ) -> GroupLease | None:
        """Reserve only the compatible set containing the current fair queue head."""
        if min(max_active, lease_seconds) < 1:
            raise ValueError("group active limit and lease must be positive")
        if not isinstance(ray_target_fingerprint, str) or not _TARGET.fullmatch(ray_target_fingerprint):
            raise ValueError("an exact verified Ray cluster fingerprint is required")
        if verified_sources is None or not 2 <= len(task_ids) <= 8 or len(set(task_ids)) != len(task_ids):
            return None
        self.ensure_schema()
        with self._store._connect() as conn, conn.cursor() as cur:
            configured = resource_policy.snapshot(max_active_drivers=max_active)
            configured_fairness = fairness_policy.snapshot()
            current, current_fairness, _ = _lock_budget(cur)
            cur.execute(
                "SELECT 1 FROM partition_dispatch_microbatch_groups "
                "WHERE released_at IS NULL AND ray_target_fingerprint <> %s LIMIT 1",
                (ray_target_fingerprint,),
            )
            if cur.fetchone() is not None:
                return None
            active = _active_resource_rows(cur)
            has_capacity, slots = _capacity(
                active, max_active=max_active, configured=configured, existing=current,
                fairness=configured_fairness, existing_fairness=current_fairness, policy=resource_policy,
            )
            if not has_capacity or slots is None:
                return None
            head = _select_fair_new(cur, fairness_policy)
            if head is None or head.task_id not in task_ids:
                return None
            # The global allocator lock excludes every other reservation.
            # Lock the actual member rows before eligibility so concurrent Web
            # cancels or another direct singleton path cannot slip into the group.
            cur.execute(
                """
                SELECT task_id FROM partition_dispatch_queue
                WHERE task_id = ANY(%s::text[]) AND reserved_at IS NULL AND released_at IS NULL
                  AND microbatch_group_id IS NULL AND submission_started_at IS NULL
                  AND ray_job_confirmed = FALSE
                ORDER BY task_id FOR UPDATE
                """,
                (list(task_ids),),
            )
            if len(cur.fetchall()) != len(task_ids):
                return None
            cur.execute(
                "SELECT 1 FROM partition_dispatch_microbatch_members WHERE task_id = ANY(%s::text[]) LIMIT 1",
                (list(task_ids),),
            )
            if cur.fetchone() is not None:
                return None  # A detached, never-submitted member stays singleton next time.
            _lock_member_catalog(cur, task_ids)
            items = read_eligible_members(cur, task_ids, profile, max_cost=max_cost)
            if items is None or items[0].task_id != head.task_id:
                return None
            source_versions = []
            for item in items:
                proof = verified_sources.get(item.asset_uri)
                if proof is None or not proof.matches(profile=profile, uri=item.asset_uri, checksum=item.checksum):
                    return None
                source_versions.append(proof.version_id)
            cur.execute(
                "SELECT payload ->> 'worker_container_limit' FROM partition_job_attempts WHERE task_id = %s",
                (head.task_id,),
            )
            requested = cur.fetchone()[0]
            if isinstance(requested, str) and requested.isdecimal() and int(requested) > 0:
                slots = min(slots, int(requested))
            vector = self._store._jsonb(resource_policy.per_slot.multiply(slots).totals())
            plan, _ = microbatch_plan(items)
            if not active:
                cur.execute(
                    "UPDATE partition_dispatch_control SET resource_policy=%s,fairness_policy=%s WHERE singleton=TRUE",
                    (self._store._jsonb(configured), self._store._jsonb(configured_fairness)),
                )
            cur.execute(
                "UPDATE partition_dispatch_control SET last_lease_reconciled=FALSE WHERE singleton=TRUE"
            )
            _advance_turn(cur, head.owner)
            cur.execute(
                f"""
                INSERT INTO partition_dispatch_microbatch_groups
                  (group_id,submission_id,owner,ray_target_fingerprint,source_realm,members,source_versions,
                   authorization_expires_at,catalog_authority,slot_grant,resource_reservation,lease_expires_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp() + %s * interval '1 second')
                RETURNING {_SELECT_LEASE}
                """,
                (plan.plan_id, plan.submission_id, head.owner, ray_target_fingerprint, profile.realm(),
                 list(plan.task_ids), source_versions,
                 min(item.expires_at for item in items), items[0].authority, slots, vector, lease_seconds),
            )
            lease = _lease(cur.fetchone())
            for ordinal, task in enumerate(lease.task_ids):
                cur.execute(
                    "INSERT INTO partition_dispatch_microbatch_members (group_id,task_id,ordinal) VALUES (%s,%s,%s)",
                    (lease.group_id, task, ordinal),
                )
                cur.execute(
                    """
                    UPDATE partition_dispatch_queue
                    SET microbatch_group_id=%s,microbatch_is_anchor=%s,
                        reserved_at=clock_timestamp(),next_check_at='infinity',
                        slot_grant=%s,resource_reservation=%s
                    WHERE task_id=%s AND reserved_at IS NULL AND released_at IS NULL
                    """,
                    (lease.group_id, not ordinal, slots if not ordinal else None, vector if not ordinal else None, task),
                )
                if cur.rowcount != 1:
                    raise RuntimeError("group member reservation was not atomic")
            return lease

    def reclaim(self, *, lease_seconds: int, ray_target_fingerprint: str) -> GroupLease | None:
        """Take over the identical remote Job ID and grant, never a fresh group."""
        if lease_seconds < 1:
            raise ValueError("lease must be positive")
        if not isinstance(ray_target_fingerprint, str) or not _TARGET.fullmatch(ray_target_fingerprint):
            raise ValueError("an exact verified Ray cluster fingerprint is required")
        self.ensure_schema()
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT group_id FROM partition_dispatch_microbatch_groups
                WHERE ray_target_fingerprint=%s AND released_at IS NULL AND next_check_at <= clock_timestamp()
                  AND lease_expires_at <= clock_timestamp()
                ORDER BY next_check_at, group_id LIMIT 1 FOR UPDATE SKIP LOCKED
                """,
                (ray_target_fingerprint,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            cur.execute(
                f"""
                UPDATE partition_dispatch_microbatch_groups SET generation=generation+1,
                    lease_expires_at=clock_timestamp() + %s * interval '1 second'
                WHERE group_id=%s RETURNING {_SELECT_LEASE}
                """,
                (lease_seconds, row[0]),
            )
            return _lease(cur.fetchone())

    @staticmethod
    def _lock_held(cur: Any, lease: GroupLease) -> bool:
        cur.execute(
            f"""
            SELECT {_SELECT_LEASE} FROM partition_dispatch_microbatch_groups
            WHERE group_id=%s AND submission_id=%s AND generation=%s AND ray_target_fingerprint=%s AND released_at IS NULL
            FOR UPDATE
            """,
            (lease.group_id, lease.submission_id, lease.generation, lease.ray_target_fingerprint),
        )
        row = cur.fetchone()
        if row is None:
            return False
        actual = _lease(row)
        if lease.manifest_fingerprint() != actual.manifest_fingerprint():
            return False
        cur.execute(
            """
            SELECT lease_expires_at > clock_timestamp() FROM partition_dispatch_microbatch_groups WHERE group_id=%s
            """,
            (lease.group_id,),
        )
        return bool(cur.fetchone()[0])

    def record_submission_start(self, lease: GroupLease) -> bool:
        """Pre-POST latch; no active approval, missing members, or expiry means no POST."""
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_groups g
                SET submission_started_at=clock_timestamp()
                WHERE group_id=%s AND submission_started_at IS NULL AND confirmed_at IS NULL AND submission_aborted_at IS NULL
                  AND authorization_expires_at > clock_timestamp()
                  AND EXISTS (
                     SELECT 1 FROM partition_dispatch_microbatch_members m
                     JOIN partition_job_attempts a ON a.task_id=m.task_id
                     WHERE m.group_id=g.group_id AND a.status='queued'
                  )
                """,
                (lease.group_id,),
            )
            return cur.rowcount == 1

    def confirm(self, lease: GroupLease) -> bool:
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_groups
                SET confirmed_at=COALESCE(confirmed_at,clock_timestamp())
                WHERE group_id=%s AND submission_started_at IS NOT NULL
                """,
                (lease.group_id,),
            )
            return cur.rowcount == 1

    def defer(self, lease: GroupLease, *, seconds: int) -> bool:
        if seconds < 0:
            raise ValueError("delay cannot be negative")
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_groups
                SET next_check_at=clock_timestamp() + %s * interval '1 second',lease_expires_at=clock_timestamp()
                WHERE group_id=%s
                """,
                (seconds, lease.group_id),
            )
            return cur.rowcount == 1

    def driver_manifest(
        self, *, group_id: str, submission_id: str, ray_target_fingerprint: str, manifest_fingerprint: str,
    ) -> GroupLease | None:
        """Read exact persisted identity for the Ray entrypoint before any member work."""
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {_SELECT_LEASE} FROM partition_dispatch_microbatch_groups
                WHERE group_id=%s AND submission_id=%s AND ray_target_fingerprint=%s
                  AND submission_started_at IS NOT NULL AND released_at IS NULL
                  AND terminal_observed_at IS NULL AND authorization_expires_at > clock_timestamp()
                """,
                (group_id, submission_id, ray_target_fingerprint),
            )
            row = cur.fetchone()
            if row is None:
                return None
            manifest = _lease(row)
            return manifest if manifest.manifest_fingerprint() == manifest_fingerprint else None

    def member_source(
        self, *, group_id: str, token: str, task_id: str, source_version: str,
    ) -> tuple[str, str] | None:
        """Trust only durable server captured source facts and existing pinned version."""
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT e.asset_uri,e.checksum FROM partition_dispatch_microbatch_groups g
                JOIN partition_dispatch_microbatch_members m ON m.group_id=g.group_id
                JOIN partition_dispatch_microbatch_eligibility e ON e.task_id=m.task_id
                WHERE g.group_id=%s AND g.driver_token=%s AND m.task_id=%s
                  AND g.source_versions[m.ordinal+1]=%s AND g.released_at IS NULL
                  AND g.terminal_observed_at IS NULL AND g.authorization_expires_at > clock_timestamp()
                """,
                (group_id, token, task_id, source_version),
            )
            return cur.fetchone()

    def start_member_attempt(
        self, *, manifest: GroupLease, token: str, task_id: str, source_version: str,
    ) -> dict[str, Any] | None:
        """Start the original attempt in the same transaction as the exact group/scene guards."""
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT slot_grant,resource_reservation FROM partition_dispatch_microbatch_groups
                WHERE group_id=%s AND submission_id=%s AND driver_token=%s AND ray_target_fingerprint=%s
                  AND released_at IS NULL
                FOR UPDATE
                """,
                (manifest.group_id, manifest.submission_id, token, manifest.ray_target_fingerprint),
            )
            group = cur.fetchone()
            if group is None or reservation_grant(*group) != (manifest.slot_grant, manifest.slot_resource):
                return None
            cur.execute(
                """
                SELECT q.task_id FROM partition_dispatch_queue q WHERE q.task_id=%s
                  AND q.microbatch_group_id=%s AND q.released_at IS NULL FOR UPDATE OF q
                """,
                (task_id, manifest.group_id),
            )
            if cur.fetchone() is None:
                return None
            _lock_member_catalog(cur, (task_id,))
            cur.execute(
                """
                SELECT a.payload,e.payload_digest,e.dataset_id,e.scene_id,e.asset_id,e.asset_uri,e.checksum,e.band_ids,
                       e.catalog_scope,e.catalog_revision,a.status,
                       (a.requested_by=e.owner AND e.owner=g.owner AND e.authority=g.catalog_authority
                        AND g.source_realm=%s AND e.expires_at > clock_timestamp()
                        AND g.authorization_expires_at > clock_timestamp())
                FROM partition_dispatch_microbatch_members m
                JOIN partition_dispatch_microbatch_groups g ON g.group_id=m.group_id
                JOIN partition_job_attempts a ON a.task_id=m.task_id
                JOIN partition_dispatch_microbatch_eligibility e ON e.task_id=m.task_id
                JOIN partition_runs r ON r.partition_run_id=a.batch_id AND r.attributes ->> 'task_id'=m.task_id
                WHERE m.group_id=%s AND m.task_id=%s AND m.entered_at IS NOT NULL AND m.ended_at IS NULL
                  AND g.source_versions[m.ordinal+1]=%s
                  AND ((a.status='queued' AND r.status='queued')
                    OR (a.status='cancelled' AND r.status IN ('queued','cancelled')))
                FOR UPDATE OF a,r,e
                """,
                (manifest.source_realm, manifest.group_id, task_id, source_version),
            )
            attempt = cur.fetchone()
            if attempt is None:
                return None
            if attempt[10] == "cancelled":
                # This cancel won before the work-start CAS: no member was
                # launched. Record a positive empty boundary, not ambiguity.
                cur.execute(
                    "UPDATE partition_dispatch_microbatch_members SET ended_at=clock_timestamp() "
                    "WHERE group_id=%s AND task_id=%s AND ended_at IS NULL",
                    (manifest.group_id, task_id),
                )
                return None
            payload = attempt[0]
            valid = bool(attempt[-1] and _digest(payload) == attempt[1])
            if valid:
                current = _catalog(
                    cur, dataset_id=attempt[2], scene_id=attempt[3], asset_id=attempt[4], asset_uri=attempt[5],
                    checksum=attempt[6], band_ids=tuple(attempt[7]), expected_payload=payload,
                )
                valid = current == (tuple(attempt[8]), attempt[9])
            if valid:
                # Check after every potentially blocking row lock rather than
                # using the request/transaction start timestamp.
                cur.execute(
                    """
                    SELECT g.terminal_observed_at IS NULL
                      AND LEAST(g.authorization_expires_at,e.expires_at) > clock_timestamp()
                    FROM partition_dispatch_microbatch_groups g
                    JOIN partition_dispatch_microbatch_eligibility e ON e.task_id=%s
                    WHERE g.group_id=%s
                    """,
                    (task_id, manifest.group_id),
                )
                valid = bool(cur.fetchone()[0])
            if not valid:
                # The original task is still queued under our locks. Nothing
                # has been issued for it; clear the prospective member entry
                # so exact group terminal can return it to singleton.
                cur.execute(
                    """
                    UPDATE partition_dispatch_microbatch_members SET entered_at=NULL
                    WHERE group_id=%s AND task_id=%s AND ended_at IS NULL
                    """,
                    (manifest.group_id, task_id),
                )
                return None
            return payload if self._store._start_pending_attempt(cur, task_id) else None

    def acquire_driver(self, manifest: GroupLease) -> str | None:
        """CAS one Driver for this existing Ray group, not bound to poller generation."""
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {_SELECT_LEASE} FROM partition_dispatch_microbatch_groups
                WHERE group_id=%s AND submission_id=%s AND ray_target_fingerprint=%s AND released_at IS NULL
                  AND submission_started_at IS NOT NULL AND driver_token IS NULL AND terminal_observed_at IS NULL
                  AND authorization_expires_at > clock_timestamp()
                FOR UPDATE
                """,
                (manifest.group_id, manifest.submission_id, manifest.ray_target_fingerprint),
            )
            row = cur.fetchone()
            if row is None:
                return None
            actual = _lease(row)
            if actual.manifest_fingerprint() != manifest.manifest_fingerprint():
                return None
            token = uuid4().hex
            cur.execute(
                "UPDATE partition_dispatch_microbatch_groups SET driver_token=%s WHERE group_id=%s",
                (token, manifest.group_id),
            )
            return token

    def check_driver_member(self, *, group_id: str, token: str, task_id: str) -> str:
        """Inspect eligibility before running a version/authority preflight."""
        return self._prepare_driver_member(group_id=group_id, token=token, task_id=task_id, enter=False)

    def enter_driver_member(self, *, group_id: str, token: str, task_id: str) -> str:
        """Record sequential start authority; a cancelled member is skipped exactly once."""
        return self._prepare_driver_member(group_id=group_id, token=token, task_id=task_id, enter=True)

    def _prepare_driver_member(self, *, group_id: str, token: str, task_id: str, enter: bool) -> str:
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT a.status,m.ordinal FROM partition_dispatch_microbatch_groups g
                JOIN partition_dispatch_microbatch_members m ON m.group_id=g.group_id
                JOIN partition_job_attempts a ON a.task_id=m.task_id
                WHERE g.group_id=%s AND g.driver_token=%s AND g.released_at IS NULL
                  AND g.terminal_observed_at IS NULL AND g.authorization_expires_at > clock_timestamp()
                  AND m.task_id=%s AND m.entered_at IS NULL
                  AND NOT EXISTS (
                    SELECT 1 FROM partition_dispatch_microbatch_members prior
                    WHERE prior.group_id=m.group_id AND prior.ordinal < m.ordinal AND prior.ended_at IS NULL
                  )
                FOR UPDATE OF g,m
                """,
                (group_id, token, task_id),
            )
            row = cur.fetchone()
            if row is None or row[0] not in {"queued", "cancelled"}:
                return "blocked"
            cancelled = row[0] == "cancelled"
            if not enter:
                return "cancelled" if cancelled else "execute"
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_members SET entered_at=clock_timestamp(),
                  ended_at=CASE WHEN %s THEN clock_timestamp() ELSE NULL END WHERE group_id=%s AND task_id=%s
                """,
                (cancelled, group_id, task_id),
            )
            return "cancelled" if cancelled else "execute"

    def finish_driver_member(self, *, group_id: str, token: str, task_id: str) -> bool:
        """Latch a terminal business result only after the caller drained its Ray references."""
        with self._store._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_members m SET ended_at=COALESCE(ended_at,clock_timestamp())
                WHERE m.group_id=%s AND m.task_id=%s AND m.entered_at IS NOT NULL
                  AND EXISTS (SELECT 1 FROM partition_dispatch_microbatch_groups g
                    WHERE g.group_id=m.group_id AND g.driver_token=%s AND g.released_at IS NULL)
                  AND EXISTS (SELECT 1 FROM partition_job_attempts a WHERE a.task_id=m.task_id
                    AND a.status IN ('cancelled','failed','manual_required','succeeded'))
                """,
                (group_id, task_id, token),
            )
            return cur.rowcount == 1

    def abort_unsubmitted(self, lease: GroupLease) -> bool:
        """Irreversibly close future POST before any unsubmitted business callback."""
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_groups
                SET submission_aborted_at=COALESCE(submission_aborted_at,clock_timestamp())
                WHERE group_id=%s AND submission_started_at IS NULL AND confirmed_at IS NULL
                """,
                (lease.group_id,),
            )
            return cur.rowcount == 1

    def release_unsubmitted(self, lease: GroupLease) -> bool:
        """Detach queued members only when the group never acquired a right to POST."""
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            cur.execute(
                """
                SELECT 1 FROM partition_dispatch_microbatch_groups
                WHERE group_id=%s AND submission_started_at IS NULL AND confirmed_at IS NULL
                """,
                (lease.group_id,),
            )
            if cur.fetchone() is None:
                return False
            cur.execute(
                """
                SELECT task_id FROM partition_dispatch_queue
                WHERE microbatch_group_id=%s AND released_at IS NULL
                ORDER BY task_id FOR UPDATE
                """,
                (lease.group_id,),
            )
            if len(cur.fetchall()) != len(lease.task_ids):
                return False
            cur.execute(
                """
                SELECT a.task_id,a.status,r.status
                FROM partition_dispatch_microbatch_members m
                JOIN partition_job_attempts a ON a.task_id=m.task_id
                JOIN partition_runs r ON r.partition_run_id=a.batch_id AND r.attributes ->> 'task_id'=m.task_id
                WHERE m.group_id=%s
                """,
                (lease.group_id,),
            )
            rows = cur.fetchall()
            if len(rows) != len(lease.task_ids) or any((attempt, scene) not in {
                ("queued", "queued"), ("cancelled", "cancelled"),
            } for _, attempt, scene in rows):
                return False
            for task_id, attempt, _ in rows:
                if attempt == "queued":
                    cur.execute(
                        """
                        UPDATE partition_dispatch_queue SET microbatch_group_id=NULL,microbatch_is_anchor=FALSE,
                          reserved_at=NULL,slot_grant=NULL,resource_reservation=NULL,next_check_at=clock_timestamp()
                        WHERE task_id=%s AND microbatch_group_id=%s
                        """,
                        (task_id, lease.group_id),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE partition_dispatch_queue SET released_at=clock_timestamp(),terminal_reason='GROUP_UNSUBMITTED'
                        WHERE task_id=%s AND microbatch_group_id=%s
                        """,
                        (task_id, lease.group_id),
                    )
                if cur.rowcount != 1:
                    raise RuntimeError("unsubmitted group detach was not atomic")
            cur.execute(
                "UPDATE partition_dispatch_microbatch_groups SET released_at=clock_timestamp(), "
                "terminal_reason='UNSUBMITTED' WHERE group_id=%s",
                (lease.group_id,),
            )
            return cur.rowcount == 1

    def observe_remote(self, lease: GroupLease, receipt: GroupJobReceipt) -> bool:
        """Latch authoritative identity/status, never a POST acknowledgement as terminal."""
        if not isinstance(receipt, GroupJobReceipt) or not receipt.matches(lease):
            return False
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            terminal = receipt.status in _REMOTE_TERMINAL
            cur.execute(
                """
                UPDATE partition_dispatch_microbatch_groups
                SET confirmed_at=COALESCE(confirmed_at,clock_timestamp()),
                    terminal_observed_at=CASE WHEN %s THEN COALESCE(terminal_observed_at,clock_timestamp())
                                              ELSE terminal_observed_at END,
                    observed_terminal_status=CASE WHEN %s THEN %s ELSE observed_terminal_status END
                WHERE group_id=%s AND submission_started_at IS NOT NULL
                  AND (observed_terminal_status IS NULL OR observed_terminal_status=%s)
                """,
                (terminal, terminal, receipt.status, lease.group_id, receipt.status),
            )
            return cur.rowcount == 1

    def terminal_observation(self, lease: GroupLease) -> str | None:
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return None
            cur.execute(
                "SELECT observed_terminal_status FROM partition_dispatch_microbatch_groups WHERE group_id=%s",
                (lease.group_id,),
            )
            result = cur.fetchone()[0]
            return result if result in _REMOTE_TERMINAL else None

    def terminal_members_to_project(self, lease: GroupLease) -> tuple[str, ...] | None:
        """Skip never-entered queued members so exact terminal can return them to singleton."""
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return None
            cur.execute(
                """
                SELECT m.task_id FROM partition_dispatch_microbatch_members m
                JOIN partition_job_attempts a ON a.task_id=m.task_id
                JOIN partition_runs r ON r.partition_run_id=a.batch_id AND r.attributes ->> 'task_id'=m.task_id
                WHERE m.group_id=%s AND NOT (m.entered_at IS NULL AND a.status='queued' AND r.status='queued')
                  AND EXISTS (SELECT 1 FROM partition_dispatch_microbatch_groups g WHERE g.group_id=m.group_id
                              AND g.terminal_observed_at IS NOT NULL)
                ORDER BY m.ordinal
                """,
                (lease.group_id,),
            )
            return tuple(row[0] for row in cur.fetchall())

    def release_terminal(self, lease: GroupLease) -> bool:
        """Requires durable exact remote terminal plus separately projected member outcomes."""
        with self._store._connect() as conn, conn.cursor() as cur:
            if not self._lock_held(cur, lease):
                return False
            cur.execute(
                "SELECT COALESCE(array_length(members, 1), 0),observed_terminal_status FROM partition_dispatch_microbatch_groups "
                "WHERE group_id=%s",
                (lease.group_id,),
            )
            size, ray_status = cur.fetchone()
            if ray_status not in _REMOTE_TERMINAL:
                return False
            cur.execute(
                "SELECT task_id FROM partition_dispatch_queue "
                "WHERE microbatch_group_id=%s AND released_at IS NULL ORDER BY task_id FOR UPDATE",
                (lease.group_id,),
            )
            if len(cur.fetchall()) != size:
                return False
            cur.execute(
                """
                SELECT m.task_id,m.entered_at IS NULL,m.ended_at IS NOT NULL,a.status,r.status,
                       a.runner_result ->> 'status'
                FROM partition_dispatch_microbatch_members m
                JOIN partition_job_attempts a ON a.task_id=m.task_id
                JOIN partition_runs r ON r.partition_run_id=a.batch_id AND r.attributes ->> 'task_id'=m.task_id
                WHERE m.group_id=%s ORDER BY m.ordinal
                """,
                (lease.group_id,),
            )
            rows = cur.fetchall()
            if len(rows) != size:
                return False
            detach = []
            release = []
            for task_id, unentered, drained, attempt_status, scene_status, runner_status in rows:
                if unentered and attempt_status == scene_status == "queued":
                    detach.append(task_id)
                    continue
                if not unentered and not drained:
                    return False
                projected = {
                    "succeeded": "completed", "cancelled": "cancelled",
                    "manual_required": "partial_failure" if runner_status == "partial_failure" else "failed",
                    "failed": "partial_failure" if runner_status == "partial_failure" else "failed",
                }.get(attempt_status)
                if projected is None or scene_status != projected:
                    return False
                release.append(task_id)
            cur.execute(
                """
                UPDATE partition_dispatch_queue SET released_at=clock_timestamp(), terminal_reason=%s
                WHERE microbatch_group_id=%s AND released_at IS NULL AND task_id=ANY(%s::text[])
                """,
                (f"GROUP_RAY_{ray_status}", lease.group_id, release),
            )
            if cur.rowcount != len(release):
                raise RuntimeError("group member release was not atomic")
            cur.execute(
                """
                UPDATE partition_dispatch_queue SET microbatch_group_id=NULL,microbatch_is_anchor=FALSE,
                  reserved_at=NULL,slot_grant=NULL,resource_reservation=NULL,next_check_at=clock_timestamp()
                WHERE microbatch_group_id=%s AND released_at IS NULL AND task_id=ANY(%s::text[])
                """,
                (lease.group_id, detach),
            )
            if cur.rowcount != len(detach):
                raise RuntimeError("group fallback was not atomic")
            cur.execute(
                "UPDATE partition_dispatch_microbatch_groups SET released_at=clock_timestamp(),terminal_reason=%s "
                "WHERE group_id=%s",
                (ray_status, lease.group_id),
            )
            return cur.rowcount == 1
