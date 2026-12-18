"""Opt-in bounded coordinator for exact direct Worker results."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from dataclasses import dataclass
from time import monotonic, sleep
from typing import Any, Protocol

from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible

from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy
from cube_web.services.postprocess_dispatch_store import (
    PostprocessDispatchStore,
    PostprocessDomainClaim,
    PostprocessJobReceipt,
    PostprocessLease,
)
from cube_web.services.postprocess_dispatcher import PostprocessDispatcher, PostprocessRayJobs
from cube_web.services.postprocess_launcher import collect_direct_postprocess, submit_direct_postprocess
from cube_web.services.postprocess_mailbox import PostprocessManifest, PreparedMailbox, stage_mailbox

logger = logging.getLogger(__name__)


class PostprocessExecutionError(RuntimeError):
    """An eligible isolated job did not return an authorized result; never fall back."""


class MailboxTransport(Protocol):
    def stage(self, lease: PostprocessLease, manifest: PostprocessManifest) -> PreparedMailbox: ...
    def authenticate_target(self) -> None: ...
    def launch(self, lease: PostprocessLease, manifest: PostprocessManifest, mailbox: PreparedMailbox) -> str: ...
    def fetch(
        self, lease: PostprocessLease, manifest: PostprocessManifest, mailbox: PreparedMailbox, receipt: PostprocessJobReceipt,
    ) -> Any: ...


@dataclass(frozen=True, repr=False)
class MinioRayPostprocessTransport:
    """Web-only TLS bucket client; Workers receive only per-object capabilities."""

    client: Any
    host: str
    bucket: str
    prefix: str
    lease_target: str
    ttl_seconds: int
    job_client: Any

    def stage(self, lease: PostprocessLease, manifest: PostprocessManifest) -> PreparedMailbox:
        return stage_mailbox(
            self.client, host=self.host, bucket=self.bucket, prefix=self.prefix,
            manifest=manifest, submission_id=lease.submission_id, capability_ttl_seconds=self.ttl_seconds,
        )

    def authenticate_target(self) -> None:
        self.job_client.transport.check_session()

    def launch(self, lease: PostprocessLease, manifest: PostprocessManifest, mailbox: PreparedMailbox) -> str:
        return submit_direct_postprocess(
            lease, lease_target=self.lease_target, job_client=self.job_client, manifest=manifest, mailbox=mailbox.worker_caps,
        )

    def fetch(
        self, lease: PostprocessLease, manifest: PostprocessManifest, mailbox: PreparedMailbox, receipt: PostprocessJobReceipt,
    ) -> Any:
        return collect_direct_postprocess(
            lease, receipt=receipt, manifest=manifest, mailbox=mailbox.worker_caps, signed_get_url=mailbox.coordinator_get,
        )


@dataclass(frozen=True, repr=False)
class CompletedPostprocess:
    lease: PostprocessLease
    claim: PostprocessDomainClaim
    value: Any

    def verify_at_write(self, connection: Any) -> None:
        with connection.cursor() as cur:
            if not PostprocessDispatchStore.accepts_successful_result(cur, self.lease, claim=self.claim):
                raise PostprocessExecutionError("Worker result lost its authoritative claim before write")


class DirectPostprocessCoordinator:
    def __init__(
        self,
        store: PostprocessDispatchStore,
        ray: PostprocessRayJobs,
        transport: MailboxTransport | None,
        *,
        policy: DispatchResourcePolicy,
        max_active: int,
        lease_seconds: int,
        recheck_seconds: int,
        timeout_seconds: float,
        fairness: DispatchFairnessPolicy | None = None,
        stopped: Callable[[], bool] = lambda: False,
        allow_fresh: Callable[[], bool] = lambda: True,
        wait: Callable[[float], Any] = sleep,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("direct postprocessing requires a positive bounded timeout")
        self._store = store
        self._ray = ray
        self._transport = transport
        self._dispatch = PostprocessDispatcher(store, ray, lease_seconds=lease_seconds, recheck_seconds=recheck_seconds)
        self._policy = policy
        self._fairness = fairness
        self._max_active = max_active
        self._lease = lease_seconds
        self._timeout = timeout_seconds
        self._stopped = stopped
        self._allow_fresh = allow_fresh
        self._wait = wait
        self._clock = clock

    def deadline(self) -> float:
        return self._clock() + self._timeout

    def reconcile_abandoned(self) -> None:
        self._dispatch.reconcile_one(retire_abandoned_unsubmitted=True)

    def execute(
        self,
        manifest: PostprocessManifest,
        claim: PostprocessDomainClaim,
        *,
        alive: Callable[[], bool],
        deadline: float,
    ) -> CompletedPostprocess:
        if self._transport is None:
            raise PostprocessExecutionError("this coordinator is configured for reconciliation only")
        if manifest.kind != claim.key.kind or manifest.business_identity != claim.key.digest():
            raise PostprocessExecutionError("manifest does not match the authoritative domain claim")
        digest = manifest.sha256()
        deadline = min(deadline, self.deadline())
        lease = None

        def check(stage: str) -> float:
            if self._stopped() or not alive():
                raise PostprocessExecutionError("direct postprocessing lost its domain lease or was stopped")
            remaining = deadline - self._clock()
            if remaining <= 0:
                raise PostprocessExecutionError(f"direct postprocessing timed out {stage}; no local replay")
            return remaining

        try:
            while lease is None:
                check("waiting for a shared Worker slot")
                if not self._allow_fresh():
                    self._wait(min(0.5, check("waiting for shared service pressure to clear")))
                    continue
                lease = self._store.reserve(
                    claim.key, owner=claim.owner, target=self._ray.lease_target, manifest_sha256=digest, desired_slots=1,
                    max_active=self._max_active, lease_seconds=self._lease, policy=self._policy,
                    claim_is_current=claim, fairness=self._fairness,
                )
                if lease is None:
                    self._wait(min(0.5, check("waiting for a shared Worker slot")))
            staged = self._transport.stage(lease, manifest)
            if staged.input_sha256 != digest:
                raise PostprocessExecutionError("staged Worker manifest did not match its immutable reservation")
            check("staging the exact Worker snapshot")
            # Confirm private credentials and incarnation before consuming
            # the sticky permit. The launcher rechecks at the actual POST.
            self._transport.authenticate_target()
            check("authenticating the exact Ray incarnation")
            submitted = self._dispatch.submit(
                lease, claim_is_current=claim, launch_read_only=lambda held: self._transport.launch(held, manifest, staged),
            )
            if submitted.outcome == "submission_disallowed":
                raise PostprocessExecutionError("the authoritative claim did not allow direct Worker submission")
            while True:
                check("waiting for positive Ray terminal evidence")
                self._dispatch.reconcile_one(key=claim.key)
                settlement = self._store.get_settlement(lease)
                if settlement is None:
                    self._wait(min(0.5, check("waiting for positive Ray terminal evidence")))
                    continue
                if settlement.status != "SUCCEEDED" or settlement.cancel_requested:
                    raise PostprocessExecutionError("the exact direct Worker Job did not succeed")
                check("proving the result before reading")
                if not self._store.success_is_current(lease, claim=claim):
                    raise PostprocessExecutionError("the result is no longer authorized for this claim")
                receipt = self._ray.lookup(lease)
                if receipt is None or receipt.status(lease) != "SUCCEEDED":
                    raise PostprocessExecutionError("uncached Ray Job result identity is no longer verifiable")
                check("before downloading the exact Worker result")
                if not self._store.success_is_current(lease, claim=claim):
                    raise PostprocessExecutionError("the result is no longer authorized for download")
                value = self._transport.fetch(lease, manifest, staged, receipt)
                check("validating the exact Worker result")
                return CompletedPostprocess(lease, claim, value)
        except BaseException as exc:
            if lease is not None:
                try:
                    # First latch cancellation so a concurrent settlement
                    # cannot make an abandoned result eligible for publication.
                    self._store.request_cancel(lease.key)
                    self._store.release_unsubmitted(lease)
                except Exception as cleanup_error:
                    logger.warning("postprocess.cleanup_deferred error_type=%s", type(cleanup_error).__name__)
            if isinstance(exc, ReadOnlyTransferNotEligible):
                raise PostprocessExecutionError("direct Worker could not finish; no local replay") from None
            raise
