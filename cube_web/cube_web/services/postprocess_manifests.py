"""Construct minimal Job work payloads from a controller's already verified scope."""

from __future__ import annotations

from datetime import date
from typing import Any

from cube_split.ingest.ray_ingest_prepare import build_raster_preparation

from cube_web.services.postprocess_mailbox import MailboxError, PostprocessManifest
from cube_web.services.ray_quality_compute import _portable_asset_rows


def readability_manifest(
    *, identity: str, run_id: str, dataset_id: str, output_version: str, rule_version: str,
    data_type: str, ordinal: int, scoped_rows: list[dict[str, Any]],
) -> PostprocessManifest:
    if (type(ordinal) is not int or not 0 <= ordinal < 256 or not 1 <= len(scoped_rows) <= 64
            or any(row.get("dataset_id") != dataset_id or row.get("output_version") != output_version for row in scoped_rows)):
        raise MailboxError("readability manifest rows must come from the selected output scope")
    rows = [
        {**row, "dataset_id": dataset_id, "output_version": output_version}
        for row in _portable_asset_rows(scoped_rows)
    ]
    return PostprocessManifest("quality", identity, output_version, {
        "run_id": run_id, "dataset_id": dataset_id, "rule_version": rule_version, "data_type": data_type,
        "ordinal": ordinal, "rows": rows,
    })


def _normalize_timestamps(row: dict[str, Any]) -> dict[str, Any]:
    return {key: value.isoformat() if key in {"acquisition_time", "time_start"} and isinstance(value, date)
            else value for key, value in row.items()}


def raster_manifest(
    snapshot: dict[str, Any], *, identity: str, dataset_id: str, output_dataset_id: str,
    output_version: str, job_id: str, scene_ids: tuple[str, ...], entity: bool,
) -> PostprocessManifest:
    # Reuse the same strict controller-side size, capability-URI, scope,
    # band/asset and current output checks as the prepared raster helper.
    prepared = build_raster_preparation(
        snapshot, dataset_id=dataset_id, output_dataset_id=output_dataset_id, output_version=output_version,
        job_id=job_id, scene_ids=scene_ids, entity=entity,
    )
    reduced = dict(prepared.snapshot)
    reduced["output"] = {
        "dataset_id": output_dataset_id, "output_version": output_version,
        "partition_method": "entity" if entity else "logical", "status": "completed",
    }
    reduced["indexes"] = [
        {**_normalize_timestamps(row), "dataset_id": output_dataset_id, "output_version": output_version}
        for row in reduced["indexes"]
    ]
    reduced["scene_assets"] = [_normalize_timestamps(row) for row in reduced["scene_assets"]]
    return PostprocessManifest("ingest", identity, output_version, {
        "dataset_id": dataset_id, "output_dataset_id": output_dataset_id, "job_id": job_id,
        "scene_ids": list(scene_ids), "entity": entity, "snapshot": reduced,
    })
