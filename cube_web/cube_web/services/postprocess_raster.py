"""Prepare one authoritative scene band off-connection, commit it through Web."""

from __future__ import annotations

from time import monotonic
from typing import Any

from cube_split.ingest.managed_output_ingest import ManagedRasterRows, _load_snapshot
from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible

from cube_web.services.ingest_worker import VerifiedRasterPreparation
from cube_web.services.postprocess_claim_guards import ingest_raster_claim
from cube_web.services.postprocess_coordinator import DirectPostprocessCoordinator, PostprocessExecutionError
from cube_web.services.postprocess_manifests import raster_manifest


class DirectRasterExecutor:
    def __init__(self, coordinator: DirectPostprocessCoordinator) -> None:
        self._coordinator = coordinator

    def __call__(
        self, repository: Any, claimed_item: dict[str, Any], *, claim_token: str, dataset_id: str,
        output_dataset_id: str, output_version: str, ingest_job_id: str,
        scene_ids: tuple[str, ...], band_unit_ids: tuple[str, ...],
    ) -> VerifiedRasterPreparation | None:
        with repository.pool.connection() as connection:
            snapshot = _load_snapshot(connection, dataset_id, output_dataset_id, output_version, scene_ids, band_unit_ids)
        data_type = snapshot["dataset"]["data_type"]
        method = snapshot["output"]["partition_method"]
        if data_type == "carbon" or (data_type == "product" and method == "logical"):
            return None  # Those operators never use raster preparation.
        owner = claimed_item.get("requested_by")
        if not isinstance(owner, str) or not owner:
            raise PostprocessExecutionError("direct raster conversion needs the DB-backed ingest owner")
        claim = ingest_raster_claim(snapshot, claimed_item=claimed_item, claim_token=claim_token, requested_by=owner)
        metadata = {
            "dataset_id": dataset_id, "output_dataset_id": output_dataset_id, "output_version": output_version,
            "job_id": ingest_job_id, "scene_ids": scene_ids, "entity": method == "entity",
        }
        try:
            manifest = raster_manifest(snapshot, identity=claim.key.digest(), **metadata)
            manifest.to_bytes()
        except ReadOnlyTransferNotEligible:
            return None  # Safe only before reserve or any possibility of a remote POST.
        next_pulse = 0.0

        def alive() -> bool:
            nonlocal next_pulse
            if monotonic() < next_pulse:
                return True
            # Keep the exact current claim alive while not holding a pool
            # connection across object or Ray API I/O; never revive 5m+ claims.
            with repository.pool.connection() as connection, connection.cursor() as cur:
                cur.execute(
                    """
                    UPDATE ingest_run_scenes s SET updated_at=clock_timestamp()
                    WHERE s.ingest_run_id=%s AND s.scene_id=%s AND s.output_version=%s AND s.status='running'
                      AND s.provenance->>'ingest_claim_token'=%s
                      AND s.updated_at >= clock_timestamp() - interval '5 minutes'
                      AND EXISTS (
                        SELECT 1 FROM ingest_runs r WHERE r.ingest_run_id=s.ingest_run_id
                          AND r.status='running' AND r.dataset_id=%s AND r.requested_by=%s
                      )
                    """,
                    (
                        claimed_item["ingest_run_id"], claimed_item["scene_id"], output_version,
                        claim_token, dataset_id, owner,
                    ),
                )
                retained = cur.rowcount == 1
            if retained:
                next_pulse = monotonic() + 2
            return retained

        receipt = self._coordinator.execute(manifest, claim, alive=alive, deadline=self._coordinator.deadline())
        if not isinstance(receipt.value, ManagedRasterRows):
            raise PostprocessExecutionError("direct raster conversion returned invalid ingest rows")

        def read_prepared(current: dict[str, Any], **scope) -> ManagedRasterRows:
            # Rebuild exact wire bytes with only current, scoped authoritative
            # data. Post-submit ineligibility is a hard stop, not local fallback.
            try:
                rebuilt = raster_manifest(current, identity=claim.key.digest(), **scope)
                unchanged = rebuilt.sha256() == manifest.sha256()
            except ReadOnlyTransferNotEligible:
                unchanged = False
            if not unchanged:
                raise PostprocessExecutionError("raster inputs changed after the direct Worker was submitted")
            return receipt.value

        def verify_at_write(connection: Any, _snapshot: dict[str, Any]) -> None:
            receipt.verify_at_write(connection)

        return VerifiedRasterPreparation(read_prepared, verify_at_write)
