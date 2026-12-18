"""Commit-time scope checks for an explicitly granted remote raster conversion."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


class PreparedIngestScopeChanged(RuntimeError):
    """Do not write prepared rows after output, approval or scope changed."""


def verify_prepared_output(
    connection: Any,
    snapshot: dict[str, Any],
    *,
    claimed_items: Sequence[Mapping[str, Any]],
    claim_token: str,
) -> None:
    """Lock the current version, quality approval and selected live band rows.

    This is a conservative remote-path fence: historical-but-permitted outputs
    remain on the original local path. The separate completion callback still
    owns claim settlement, version success, and ingest state transitions.
    """
    output = snapshot["output"]
    source_dataset = output.get("dataset_id")
    target_dataset = snapshot["dataset"].get("dataset_id")
    version = output.get("output_version")
    if not source_dataset or not target_dataset or not version or not claim_token or not claimed_items:
        raise PreparedIngestScopeChanged("prepared ingest has incomplete claim or version scope")
    selection: set[tuple[str, str]] = set()
    for item in claimed_items:
        scene, bands = item.get("scene_id"), item.get("band_unit_ids")
        if (not isinstance(scene, str) or not scene or not isinstance(bands, (list, tuple)) or not bands
                or not all(isinstance(band, str) and band for band in bands)):
            raise PreparedIngestScopeChanged("prepared remote ingest needs explicitly selected scene bands")
        pairs = {(scene, band) for band in bands}
        if selection & pairs:
            raise PreparedIngestScopeChanged("prepared ingest claims overlap in scene band scope")
        selection.update(pairs)
    assets: dict[str, str] = {}
    for row in snapshot.get("scene_assets", ()):
        asset, scene = row.get("asset_id"), row.get("scene_id")
        if (not isinstance(asset, str) or not asset or not isinstance(scene, str) or not scene
                or (asset in assets and assets[asset] != scene)):
            raise PreparedIngestScopeChanged("prepared ingest has an invalid scene/asset mapping")
        assets[asset] = scene
    indexed: set[tuple[str, str]] = set()
    for row in snapshot.get("indexes", ()):
        asset, band = row.get("source_asset_id"), row.get("band_unit_id")
        if not isinstance(asset, str) or asset not in assets or not isinstance(band, str) or not band:
            raise PreparedIngestScopeChanged("prepared ingest index is not mapped to a claimed scene band")
        indexed.add((assets[asset], band))
    if indexed != selection:
        raise PreparedIngestScopeChanged("prepared ingest indexes do not exactly match the claimed scene bands")
    with connection.cursor() as cur:
        cur.execute(
            """
            SELECT current_output_version,current_quality_run_id,quality_status
            FROM partition_datasets WHERE dataset_id=%s FOR UPDATE
            """,
            (source_dataset,),
        )
        dataset = cur.fetchone()
        if dataset is None or dataset[0] != version or not dataset[1] or dataset[2] not in {"pass", "warn"}:
            raise PreparedIngestScopeChanged("prepared ingest output or current quality selection changed")
        quality_id = str(dataset[1])
        cur.execute(
            "SELECT status FROM partition_output_versions WHERE dataset_id=%s AND output_version=%s FOR SHARE",
            (source_dataset, version),
        )
        if cur.fetchone() != ("completed",):
            raise PreparedIngestScopeChanged("prepared ingest output no longer completed")
        cur.execute(
            """
            SELECT status,result_complete,error_count,rule_set_version
            FROM partition_quality_runs
            WHERE dataset_id=%s AND output_version=%s AND quality_run_id=%s
            """,
            (source_dataset, version, quality_id),
        )
        quality = cur.fetchone()
        if quality is None or quality[0] != dataset[2] or quality[1] is not True or quality[2] != 0:
            raise PreparedIngestScopeChanged("prepared ingest quality result is incomplete or no longer usable")
        if quality[0] == "warn":
            cur.execute(
                """
                SELECT approval_id FROM partition_quality_warn_approvals
                WHERE dataset_id=%s AND output_version=%s AND quality_run_id=%s AND rule_set_version=%s
                FOR SHARE
                """,
                (source_dataset, version, quality_id, quality[3]),
            )
            if cur.fetchone() is None:
                raise PreparedIngestScopeChanged("prepared ingest warning approval is missing")

        # Match cancellation's parent-to-child lock order.
        for run_id in sorted({str(item["ingest_run_id"]) for item in claimed_items}):
            cur.execute(
                "SELECT status FROM ingest_runs WHERE ingest_run_id=%s AND dataset_id=%s FOR UPDATE",
                (run_id, target_dataset),
            )
            if cur.fetchone() != ("running",):
                raise PreparedIngestScopeChanged("prepared ingest parent run is no longer running")

        for item in sorted(claimed_items, key=lambda row: (str(row["ingest_run_id"]), str(row["scene_id"]))):
            if item.get("dataset_id") != target_dataset or item.get("output_version") != version:
                raise PreparedIngestScopeChanged("prepared ingest claim refers to a different output")
            bands = sorted(set(item.get("band_unit_ids") or ()))
            if not bands:
                raise PreparedIngestScopeChanged("prepared remote ingest needs explicitly selected bands")
            cur.execute(
                """
                SELECT irs.status,irs.output_version,ir.dataset_id,irs.band_unit_ids,
                    irs.provenance->>'ingest_claim_token',irs.provenance->>'quality_run_id'
                FROM ingest_run_scenes irs JOIN ingest_runs ir ON ir.ingest_run_id=irs.ingest_run_id
                WHERE irs.ingest_run_id=%s AND irs.scene_id=%s FOR UPDATE OF irs
                """,
                (item["ingest_run_id"], item["scene_id"]),
            )
            claim = cur.fetchone()
            if (
                claim is None or claim[0] != "running" or claim[1] != version or claim[2] != target_dataset
                or sorted(set(claim[3] or ())) != bands or claim[4] != claim_token or claim[5] != quality_id
            ):
                raise PreparedIngestScopeChanged("prepared ingest has a stale claim, band scope or quality run")
            cur.execute(
                """
                SELECT band_unit_id,quality_status FROM partition_data_unit_grid_status
                WHERE dataset_id=%s AND scene_id=%s AND output_version=%s AND band_unit_id=ANY(%s)
                  AND partition_status='completed'
                ORDER BY band_unit_id,grid_type,grid_level FOR UPDATE
                """,
                (target_dataset, item["scene_id"], version, bands),
            )
            scoped = cur.fetchall()
            if {band for band, _ in scoped} != set(bands) or any(state not in {"pass", "warn"} for _, state in scoped):
                raise PreparedIngestScopeChanged("prepared ingest band quality or output scope changed")
