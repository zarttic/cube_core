"""Reconcile one durable dispatch reservation with its same Ray submission ID.

This service has no startup hook and no Web route. The caller must first close
the atomic admission/scene binding gap; never point it at legacy direct jobs.
"""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, Protocol

from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy
from cube_web.services.partition_dispatch_store import DispatchLease, PartitionDispatchStore
from cube_web.services.partition_job_store import PostgresPartitionJobStore

logger = logging.getLogger(__name__)
_ATTEMPT_TERMINAL = frozenset({"cancelled", "failed", "manual_required", "succeeded"})
_RAY_TERMINAL = frozenset({"SUCCEEDED", "FAILED", "STOPPED"})


class PartitionRayJobs(Protocol):
    def lookup(
        self, task_id: str, submission_id: str, *, slot_grant: int | None = None, slot_resource: str | None = None,
    ) -> str | None: ...
    def submit(self, task_id: str, *, slot_grant: int | None = None, slot_resource: str | None = None) -> str: ...
    def stop(self, ray_job_id: str) -> bool: ...


_Outcome = Literal[
    "submitted",
    "lookup_uncertain",
    "submission_uncertain",
    "submission_disallowed",
    "admission_backpressure",
    "unsubmitted_released",
    "remote_missing",
    "remote_active",
    "stop_requested",
    "stop_uncertain",
    "business_reconcile_needed",
    "released",
    "lease_lost",
]


@dataclass(frozen=True)
class DispatchStep:
    task_id: str
    outcome: _Outcome


class PartitionDispatcher:
    def __init__(
        self,
        attempts: PostgresPartitionJobStore,
        ray: PartitionRayJobs,
        *,
        max_active: int,
        lease_seconds: int,
        recheck_seconds: int,
        reconcile_terminal: Callable[[str, str], bool] | None = None,
        resource_policy: DispatchResourcePolicy | None = None,
        fairness_policy: DispatchFairnessPolicy | None = None,
        allow_fresh: Callable[[], bool] | None = None,
    ) -> None:
        if min(max_active, lease_seconds, recheck_seconds) < 1:
            raise ValueError("max_active, lease_seconds and recheck_seconds must be positive")
        self._attempts = attempts
        self._queue = PartitionDispatchStore(attempts)
        self._ray = ray
        self._max_active = max_active
        self._lease_seconds = lease_seconds
        self._recheck_seconds = recheck_seconds
        self._reconcile_terminal = reconcile_terminal
        self._resource_policy = resource_policy
        self._fairness_policy = fairness_policy
        self._allow_fresh = allow_fresh or (lambda: True)

    def step(self) -> DispatchStep | None:
        allow_fresh = self._allow_fresh()
        lease = self._queue.claim(
            max_active=self._max_active, lease_seconds=self._lease_seconds,
            resource_policy=self._resource_policy, fairness_policy=self._fairness_policy, allow_fresh=allow_fresh,
        )
        if lease is None:
            return None
        try:
            if lease.slot_grant is None:
                remote = self._ray.lookup(lease.task_id, lease.submission_id)
            else:
                remote = self._ray.lookup(
                    lease.task_id, lease.submission_id, slot_grant=lease.slot_grant, slot_resource=lease.slot_resource,
                )
        except Exception as exc:
            logger.warning("dispatch.lookup_uncertain task=%s error_type=%s", lease.task_id, type(exc).__name__)
            return self._defer(lease, "lookup_uncertain")
        attempt = self._attempts.get_attempt(lease.task_id)
        # A well-formed dispatch row has an attempt FK; fail closed if unavailable.
        state = str((attempt or {}).get("status") or "")
        if remote is None:
            if state in _ATTEMPT_TERMINAL and not lease.submission_started and not lease.ray_job_confirmed:
                if self._reconcile_terminal is not None and not self._reconcile_terminal(lease.task_id, "UNSUBMITTED"):
                    return self._defer(lease, "business_reconcile_needed")
                if self._queue.release_unsubmitted(lease):
                    return DispatchStep(lease.task_id, "unsubmitted_released")
                return self._defer(lease, "submission_disallowed")
            if state != "queued" or lease.ray_job_confirmed:
                # Absence is not proof of termination: POST may be in flight,
                # a confirmed job may have been deleted, or the cluster replaced.
                return self._defer(lease, "remote_missing")
            if not allow_fresh and not lease.submission_started:
                return self._defer(lease, "admission_backpressure")
            if not self._queue.record_submission_start(lease):
                return self._defer(lease, "submission_disallowed")
            try:
                if lease.slot_grant is None:
                    accepted_id = self._ray.submit(lease.task_id)
                else:
                    accepted_id = self._ray.submit(
                        lease.task_id, slot_grant=lease.slot_grant, slot_resource=lease.slot_resource,
                    )
            except Exception as exc:
                # This includes Ray duplicate-ID and transport timeout responses.
                # Do not mark the attempt failed or retry with a new ID.
                logger.warning("dispatch.submit_uncertain task=%s error_type=%s", lease.task_id, type(exc).__name__)
                return self._defer(lease, "submission_uncertain")
            if accepted_id != lease.submission_id:
                logger.warning("dispatch.submit_unexpected_id task=%s", lease.task_id)
                return self._defer(lease, "submission_uncertain")
            if not self._queue.confirm(lease):
                return DispatchStep(lease.task_id, "lease_lost")
            return self._defer(lease, "submitted")

        if remote not in _RAY_TERMINAL and remote not in {"PENDING", "RUNNING"}:
            return self._defer(lease, "lookup_uncertain")
        if not self._queue.confirm(lease):
            return DispatchStep(lease.task_id, "lease_lost")
        if remote in _RAY_TERMINAL:
            if self._reconcile_terminal is not None:
                if not self._reconcile_terminal(lease.task_id, remote):
                    return self._defer(lease, "business_reconcile_needed")
                current = self._attempts.get_attempt(lease.task_id)
                state = str((current or {}).get("status") or "")
            if state not in _ATTEMPT_TERMINAL:
                # The remote job is gone, but output/attempt reconciliation is
                # still outstanding. Keep the budget and expose an explicit gate.
                return self._defer(lease, "business_reconcile_needed")
            released = self._queue.release_terminal(lease, status=remote)
            return DispatchStep(lease.task_id, "released" if released else "lease_lost")
        if state in {"cancel_requested", "cancelled"}:
            try:
                stop_requested = self._ray.stop(lease.submission_id)
            except Exception as exc:
                logger.warning("dispatch.stop_uncertain task=%s error_type=%s", lease.task_id, type(exc).__name__)
                return self._defer(lease, "stop_uncertain")
            # Even a successful stop call is not a terminal status.
            return self._defer(lease, "stop_requested" if stop_requested else "stop_uncertain")
        return self._defer(lease, "remote_active")

    def _defer(self, lease: DispatchLease, outcome: _Outcome) -> DispatchStep:
        owned = self._queue.defer(lease, delay_seconds=self._recheck_seconds)
        return DispatchStep(lease.task_id, outcome if owned else "lease_lost")
