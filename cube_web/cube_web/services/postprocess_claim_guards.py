"""Domain-backed permits for the opt-in read-only quality and ingest jobs."""
from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

from cube_web.services.postprocess_dispatch_store import PostprocessDomainClaim, PostprocessKey
from cube_web.services.quality_repository import QualityLease
from cube_web.services.ray_ingest_guard import PreparedIngestScopeChanged, verify_prepared_output


def quality_readability_claim(
    lease: QualityLease,
    *,
    dataset_id: str,
    output_version: str,
    rule_version: str,
    data_type: str,
    requested_by: str,
    shard_ordinal: int = 0,
    lease_seconds: int = 300,
) -> PostprocessDomainClaim:
    """Verify the server-created attempt, version and exact readability rule snapshot."""
    if (
        type(lease.attempt_count) is not int or lease.attempt_count < 1 or not lease.claimed_by
        or type(shard_ordinal) is not int or not 0 <= shard_ordinal < 256
        or type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600
        or not all(isinstance(value, str) and value.strip() for value in (dataset_id, output_version, rule_version, data_type))
    ):
        raise ValueError("incomplete quality scope, attempt or lease")
    key = PostprocessKey("quality", f"{lease.quality_run_id}:{shard_ordinal}", str(lease.attempt_count))

    def current(cur: Any) -> bool:
        # Existing quality start/finish lock the run before updating the
        # dataset; never reverse that order across the shared dispatcher.
        cur.execute("SELECT quality_run_id FROM partition_quality_runs WHERE quality_run_id = %s FOR SHARE", (lease.quality_run_id,))
        if cur.fetchone() is None:
            return False
        cur.execute(
            """
            SELECT rule_snapshot FROM partition_quality_runs
            WHERE quality_run_id = %s AND dataset_id = %s AND output_version = %s
              AND requested_by = %s AND claimed_by = %s AND attempt_count = %s AND status = 'running'
            """,
            (
                lease.quality_run_id, dataset_id, output_version, requested_by,
                lease.claimed_by, lease.attempt_count,
            ),
        )
        row = cur.fetchone()
        if row is None or not isinstance(row[0], list):
            return False
        matching = [item for item in row[0] if isinstance(item, dict) and item.get("code") == "asset_readability"]
        if len(matching) != 1 or matching[0].get("implementation_version") != rule_version:
            return False
        cur.execute(
            """
            SELECT dataset_id FROM partition_datasets
            WHERE dataset_id = %s AND data_type = %s AND current_output_version = %s AND current_quality_run_id = %s
            FOR SHARE
            """,
            (dataset_id, data_type, output_version, lease.quality_run_id),
        )
        if cur.fetchone() is None:
            return False
        cur.execute(
            """
            SELECT status FROM partition_output_versions
            WHERE dataset_id = %s AND output_version = %s FOR SHARE
            """,
            (dataset_id, output_version),
        )
        if cur.fetchone() != ("completed",):
            return False
        cur.execute(
            """
            SELECT 1 FROM partition_quality_runs
            WHERE quality_run_id = %s AND claimed_at >= clock_timestamp() - %s * interval '1 second'
            """,
            (lease.quality_run_id, lease_seconds),
        )
        return cur.fetchone() is not None

    return PostprocessDomainClaim(key, requested_by, current)


def ingest_raster_claim(
    snapshot: Mapping[str, Any],
    *,
    claimed_item: Mapping[str, Any],
    claim_token: str,
    requested_by: str,
) -> PostprocessDomainClaim:
    """Verify exactly one claimed scene band using the same scope as ingest commit."""
    source = snapshot["output"].get("dataset_id")
    target = snapshot["dataset"].get("dataset_id")
    version = snapshot["output"].get("output_version")
    run_id = claimed_item.get("ingest_run_id")
    scene = claimed_item.get("scene_id")
    bands = claimed_item.get("band_unit_ids")
    if (
        not all(isinstance(value, str) and value.strip() for value in (source, target, version, run_id, scene, claim_token))
        or not isinstance(bands, (tuple, list)) or len(bands) != 1 or not isinstance(bands[0], str) or not bands[0].strip()
        or claimed_item.get("dataset_id") != target or claimed_item.get("output_version") != version
    ):
        raise ValueError("incomplete ingest claim or non-matching scene band scope")
    # A new ingest run claiming the same version/scene/band is still the same
    # logical key; only the claim token supplies the business generation.
    scope_hash = hashlib.sha256(json.dumps([source, target, version, scene, bands[0]], separators=(",", ":")).encode())
    key = PostprocessKey("ingest", scope_hash.hexdigest(), claim_token)
    selected = {
        "dataset_id": target, "output_version": version, "ingest_run_id": run_id,
        "scene_id": scene, "band_unit_ids": (bands[0],),
    }
    # Keep only the copied scope needed by the shared guard; no SQL credentials
    # or raster payloads are part of this local guard or the Ray Job metadata.
    scoped_snapshot = {
        "dataset": {"dataset_id": target},
        "output": {"dataset_id": source, "output_version": version},
        "scene_assets": tuple({key: row.get(key) for key in ("asset_id", "scene_id")} for row in snapshot.get("scene_assets", ())),
        "indexes": tuple({key: row.get(key) for key in ("source_asset_id", "band_unit_id")} for row in snapshot.get("indexes", ())),
    }

    def current(cur: Any) -> bool:
        try:
            verify_prepared_output(cur.connection, scoped_snapshot, claimed_items=(selected,), claim_token=claim_token)
        except PreparedIngestScopeChanged:
            return False
        # The shared scope verifier holds parent/child locks. Read the exact
        # authenticated owner and claim freshness, not the runner identity.
        cur.execute(
            """
            SELECT 1 FROM ingest_runs r JOIN ingest_run_scenes s USING (ingest_run_id)
            WHERE r.ingest_run_id = %s AND r.dataset_id = %s AND r.requested_by = %s AND s.scene_id = %s
              AND s.updated_at >= clock_timestamp() - interval '5 minutes'
            """,
            (run_id, target, requested_by, scene),
        )
        return cur.fetchone() is not None

    return PostprocessDomainClaim(key, requested_by, current)
