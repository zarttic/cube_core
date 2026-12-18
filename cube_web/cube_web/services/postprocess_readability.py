"""Readability executor for isolated, budgeted one-slot Ray Jobs."""

from __future__ import annotations

import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from typing import Any

from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible

from cube_web.jobs.postprocess_source_identity import canonical_source_key
from cube_web.services.postprocess_claim_guards import quality_readability_claim
from cube_web.services.postprocess_coordinator import CompletedPostprocess, DirectPostprocessCoordinator, PostprocessExecutionError
from cube_web.services.postprocess_mailbox import MailboxError
from cube_web.services.postprocess_manifests import readability_manifest
from cube_web.services.quality_rules import QualityFinding
from cube_web.services.quality_worker import QualityReadabilityRequest, ReadabilityResult


class DirectReadabilityExecutor:
    def __init__(
        self, coordinator: DirectPostprocessCoordinator, *, source_bucket: str, source_prefix: str,
        parallelism: int = 1, shard_rows: int = 32,
    ) -> None:
        if not source_bucket or type(parallelism) is not int or not 1 <= parallelism <= 4:
            raise ValueError("an explicit read-only source bucket and parallelism in 1–4 are required")
        if type(shard_rows) is not int or not 1 <= shard_rows <= 64:
            raise ValueError("readability direct Job shard size must be in 1–64")
        self._coordinator = coordinator
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", source_prefix):
            raise ValueError("a distinct read-only source key prefix is required")
        self._source_bucket = source_bucket
        self._source_prefix = source_prefix
        self._parallelism = parallelism
        self._shard_rows = shard_rows

    def __call__(self, request: QualityReadabilityRequest, pulse: Callable[[], bool]) -> ReadabilityResult:
        if request.lease is None or not request.requested_by or request.lease.quality_run_id != request.quality_run_id:
            raise PostprocessExecutionError("readability requires the original authenticated quality lease")
        if len(request.rows) > 256 * self._shard_rows:
            raise ReadOnlyTransferNotEligible("readability needs more than 256 direct Jobs")
        for row in request.rows:
            for name in ("source_uri", "cog_uri"):
                value = row.get(name)
                if not isinstance(value, str) or not value:
                    continue
                try:
                    canonical_source_key(value, self._source_bucket, self._source_prefix)
                except MailboxError:
                    raise ReadOnlyTransferNotEligible("asset outside the canonical Worker source prefix") from None
        tasks = []
        for offset in range(0, len(request.rows), self._shard_rows):
            ordinal = offset // self._shard_rows
            claim = quality_readability_claim(
                request.lease, dataset_id=request.dataset_id, output_version=request.output_version,
                data_type=request.data_type, rule_version=request.rule_version,
                requested_by=request.requested_by, shard_ordinal=ordinal,
            )
            manifest = readability_manifest(
                identity=claim.key.digest(), run_id=str(request.quality_run_id), dataset_id=request.dataset_id,
                output_version=request.output_version, rule_version=request.rule_version,
                data_type=request.data_type, ordinal=ordinal, scoped_rows=list(request.rows[offset:offset + self._shard_rows]),
            )
            # Validate all payloads before any shard may submit.
            manifest.to_bytes()
            tasks.append((manifest, claim))
        deadline = self._coordinator.deadline()
        lock = Lock()
        aborted = Event()

        def alive() -> bool:
            with lock:
                return not aborted.is_set() and pulse()

        def compute(work) -> CompletedPostprocess:
            try:
                return self._coordinator.execute(*work, alive=alive, deadline=deadline)
            except BaseException:
                aborted.set()
                raise

        with ThreadPoolExecutor(max_workers=self._parallelism, thread_name_prefix="cube-readability-job") as pool:
            completed = list(pool.map(compute, tasks))
        findings: list[QualityFinding] = []
        for result in completed:
            if not isinstance(result.value, list) or any(not isinstance(item, QualityFinding) for item in result.value):
                raise PostprocessExecutionError("direct readability returned invalid findings")
            findings.extend(result.value)

        def verify_all(connection: Any) -> None:
            for result in completed:
                result.verify_at_write(connection)

        return ReadabilityResult(tuple(findings), verify_all)
