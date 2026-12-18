"""Opt-in group reconciliation unit. Not wired into the standalone daemon yet."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from cube_web.services.microbatch_group_store import GroupJobReceipt, GroupLease, MicrobatchGroupStore


class GroupRayJobs(Protocol):
    target_fingerprint: str

    def lookup(self, group: GroupLease) -> GroupJobReceipt | None:
        """Lookup exact Ray ID and verify the full immutable group manifest."""

    def submit(self, group: GroupLease) -> str:
        """Submit one group Driver with the unchanged ID, grant and membership."""


@dataclass(frozen=True)
class GroupStep:
    group_id: str
    outcome: str


class MicrobatchGroupPoller:
    def __init__(
        self,
        store: MicrobatchGroupStore,
        ray: GroupRayJobs,
        *,
        verify_launch: Callable[[GroupLease], bool],
        reconcile_member: Callable[[str, str], bool],
        recheck_seconds: int,
    ) -> None:
        if recheck_seconds < 1:
            raise ValueError("group recheck interval must be positive")
        self._store = store
        self._ray = ray
        self._verify_launch = verify_launch
        self._reconcile_member = reconcile_member
        self._recheck_seconds = recheck_seconds

    def run(self, lease: GroupLease) -> GroupStep:
        """One tick on an already held lease. Member cancellation never stops the whole Job."""
        if self._ray.target_fingerprint != lease.ray_target_fingerprint:
            return self._defer(lease, "target_mismatch")
        observed = self._store.terminal_observation(lease)
        if observed is not None:
            return self._project_terminal(lease, observed)
        try:
            remote = self._ray.lookup(lease)
        except Exception:
            return self._defer(lease, "lookup_uncertain")
        if remote is None:
            if lease.confirmed:
                return self._defer(lease, "confirmed_remote_missing")
            if lease.submission_started:
                return self._defer(lease, "unconfirmed_remote_missing")
            if not self._verify_launch(lease) or not self._store.record_submission_start(lease):
                # A lease that once permitted POST is permanently sticky until
                # the same remote ID is observed terminal, even if expiry or a
                # new preflight prevents another POST.
                if self._store.abort_unsubmitted(lease):
                    for task_id in lease.task_ids:
                        self._reconcile_member(task_id, "UNSUBMITTED")
                    if self._store.release_unsubmitted(lease):
                        return GroupStep(lease.group_id, "released_unsubmitted")
                return self._defer(lease, "submission_disallowed")
            try:
                identity = self._ray.submit(lease)
            except Exception:
                return self._defer(lease, "submission_uncertain")
            if identity != lease.submission_id:
                return self._defer(lease, "submission_uncertain")
            if not self._store.confirm(lease):
                return GroupStep(lease.group_id, "lease_lost")
            return self._defer(lease, "submitted")
        if not isinstance(remote, GroupJobReceipt) or not remote.matches(lease):
            return self._defer(lease, "lookup_uncertain")
        if not self._store.observe_remote(lease, remote):
            return self._defer(lease, "receipt_conflict")
        if remote.status in {"PENDING", "RUNNING"}:
            return self._defer(lease, "remote_active")
        return self._project_terminal(lease, remote.status)

    def _project_terminal(self, lease: GroupLease, terminal: str) -> GroupStep:
        project = self._store.terminal_members_to_project(lease)
        if project is None:
            return GroupStep(lease.group_id, "lease_lost")
        results = [self._reconcile_member(task, terminal) for task in project]
        if all(results) and self._store.release_terminal(lease):
            return GroupStep(lease.group_id, "released")
        return self._defer(lease, "business_reconcile_needed")

    def _defer(self, lease: GroupLease, outcome: str) -> GroupStep:
        held = self._store.defer(lease, seconds=self._recheck_seconds)
        return GroupStep(lease.group_id, outcome if held else "lease_lost")
