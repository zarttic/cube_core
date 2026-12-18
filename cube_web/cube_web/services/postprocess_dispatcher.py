"""Coordinator-side postprocessing reconciliation; not a startup hook."""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol
from urllib.parse import quote

from cube_web.services.postprocess_dispatch_store import (
    _RAY_TERMINAL,
    PostprocessDispatchStore,
    PostprocessDomainClaim,
    PostprocessJobReceipt,
    PostprocessKey,
    PostprocessLease,
    target_fingerprint,
)

logger = logging.getLogger(__name__)


class PostprocessRayJobs(Protocol):
    address: str
    lease_target: str

    def lookup(self, lease: PostprocessLease) -> PostprocessJobReceipt | None: ...
    def stop(self, lease: PostprocessLease) -> bool: ...


class RayPostprocessJobControl:
    """Inspect/stop the known Job; only a separate read-only launcher may submit it."""

    def __init__(self, address: str, *, lease_target: str, job_client: Any) -> None:
        self._fingerprint = target_fingerprint(lease_target)
        self._address = address
        self._lease_target = lease_target
        self._client = job_client

    @property
    def address(self) -> str:
        return self._address

    @property
    def lease_target(self) -> str:
        return self._lease_target

    def _check_target(self, lease: PostprocessLease) -> None:
        if lease.target_fingerprint != self._fingerprint:
            raise ValueError("configured Ray Job API does not match the reservation")
        if lease.slot_grant != 1:
            raise ValueError("a direct read-only Ray job must have exactly one Worker slot")

    def lookup(self, lease: PostprocessLease) -> PostprocessJobReceipt | None:
        self._check_target(lease)
        submission_id = lease.submission_id

        response = self._client._do_request("GET", f"/api/jobs/{quote(submission_id, safe='')}")
        # A generic proxy 404 is not a Ray Job API response.
        if response.status_code == 404 and response.text.strip() == f"Job {submission_id} does not exist":
            return None
        if response.status_code != 200:
            raise RuntimeError(f"postprocessing Ray Job lookup returned HTTP {response.status_code}")
        receipt = PostprocessJobReceipt(self._fingerprint, response.json())
        receipt.status(lease)
        return receipt

    def stop(self, lease: PostprocessLease) -> bool:
        self._check_target(lease)
        return bool(self._client.stop_job(lease.submission_id))


_Outcome = Literal[
    "submission_disallowed", "submission_uncertain", "submitted", "awaiting_submit",
    "lookup_uncertain", "remote_missing", "remote_active", "stop_requested",
    "stop_uncertain", "unsubmitted_released", "released", "lease_lost",
]


@dataclass(frozen=True)
class PostprocessStep:
    submission_id: str
    outcome: _Outcome


class PostprocessDispatcher:
    def __init__(
        self, store: PostprocessDispatchStore, ray_jobs: PostprocessRayJobs, *, lease_seconds: int, recheck_seconds: int,
    ) -> None:
        if any(type(value) is not int or value < 1 for value in (lease_seconds, recheck_seconds)):
            raise ValueError("positive lease_seconds and recheck_seconds are required")
        self._store = store
        self._ray = ray_jobs
        self._lease_target = self._ray.lease_target
        self._fingerprint = target_fingerprint(self._lease_target)
        self._lease_seconds = lease_seconds
        self._recheck_seconds = recheck_seconds

    def submit(
        self,
        lease: PostprocessLease,
        *,
        claim_is_current: PostprocessDomainClaim,
        launch_read_only: Callable[[PostprocessLease], str],
    ) -> PostprocessStep:
        """Spend a one-shot permit. The launcher is a trusted coordinator implementation.

        The launcher must submit only this ID and metadata on this target, use
        the persisted grant, and grant neither SQL nor publication access to
        the remote job. Build/validate the scoped snapshot before this call.
        Neither a success response nor timeout permits re-submission.
        """
        if lease.target_fingerprint != self._fingerprint:
            raise ValueError("configured Ray Job API does not match the reservation")
        # One synchronous direct Worker per Job; its terminal status is not
        # a receipt for independently scheduled child tasks.
        if lease.slot_grant != 1 or not self._store.start_submission(lease, claim_is_current=claim_is_current):
            return PostprocessStep(lease.submission_id, "submission_disallowed")
        try:
            result = launch_read_only(lease)
        except Exception as exc:
            logger.warning("postprocess.submit_uncertain job=%s error_type=%s", lease.submission_id, type(exc).__name__)
            return self._defer(lease, "submission_uncertain")
        return self._defer(lease, "submitted" if result == lease.submission_id else "submission_uncertain")

    def reconcile_one(
        self, *, key: PostprocessKey | None = None, retire_abandoned_unsubmitted: bool = False,
    ) -> PostprocessStep | None:
        lease = self._store.claim_due(target=self._lease_target, lease_seconds=self._lease_seconds, key=key)
        if lease is None:
            return None
        # claim_due() fenced the previous lease. With no one-shot intent, a
        # stale coordinator may leave an input object but can never POST a job.
        if retire_abandoned_unsubmitted and not lease.submission_started and self._store.retire_before_submit(lease):
            return PostprocessStep(lease.submission_id, "unsubmitted_released")
        return self.reconcile(lease)

    def reconcile(self, lease: PostprocessLease) -> PostprocessStep:
        if lease.target_fingerprint != self._fingerprint:
            raise ValueError("configured Ray Job API does not match the reservation")
        if not lease.submission_started:
            if lease.cancel_requested and self._store.release_unsubmitted(lease):
                return PostprocessStep(lease.submission_id, "unsubmitted_released")
            return self._defer(lease, "awaiting_submit")

        try:
            response = self._ray.lookup(lease)
            status = response.status(lease) if response is not None else None
        except Exception as exc:
            logger.warning("postprocess.lookup_uncertain job=%s error_type=%s", lease.submission_id, type(exc).__name__)
            return self._defer(lease, "lookup_uncertain")
        if status is None:
            # A POST could have been accepted even after a crashed client or
            # lost response. Never infer that a Ray job ceased from absence.
            return self._defer(lease, "remote_missing")
        if status in _RAY_TERMINAL:
            settled = self._store.settle(lease, response)
            return PostprocessStep(lease.submission_id, "released" if settled else "lease_lost")
        if lease.cancel_requested:
            try:
                accepted = self._ray.stop(lease)
            except Exception as exc:
                logger.warning("postprocess.stop_uncertain job=%s error_type=%s", lease.submission_id, type(exc).__name__)
                accepted = False
            # A stop acknowledgement is not a terminal receipt.
            return self._defer(lease, "stop_requested" if accepted else "stop_uncertain")
        return self._defer(lease, "remote_active")

    def _defer(self, lease: PostprocessLease, outcome: _Outcome) -> PostprocessStep:
        owned = self._store.defer(lease, delay_seconds=self._recheck_seconds)
        return PostprocessStep(lease.submission_id, outcome if owned else "lease_lost")
