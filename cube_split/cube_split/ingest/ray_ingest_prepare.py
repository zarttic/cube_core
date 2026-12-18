"""Optional remote raster preparation; SQL writes still belong to the ingest owner."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlsplit

from cube_split.ingest.managed_output_ingest import ManagedRasterRows, prepare_managed_raster_rows
from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible, run_read_only_shards

_MAX_ROWS = 10_000
_MAX_TRANSFER_BYTES = 16 * 1024 * 1024
_INDEX_FIELDS = frozenset({
    "source_asset_id", "acquisition_time", "time_start", "cog_uri", "source_uri", "band_code",
    "grid_type", "grid_level", "space_code", "topology_code", "cell_bbox", "cell_geometry",
    "value_ref_uri", "time_bucket", "st_code", "width", "height",
})


@dataclass(frozen=True)
class RasterPreparation:
    dataset_id: str
    output_dataset_id: str
    output_version: str
    job_id: str
    snapshot: dict[str, Any]
    entity: bool


def _prepare_worker(payload: RasterPreparation) -> tuple[str, str, str, str, ManagedRasterRows]:
    rows = prepare_managed_raster_rows(
        payload.snapshot, payload.output_version, payload.job_id, entity=payload.entity,
    )
    return payload.dataset_id, payload.output_dataset_id, payload.output_version, payload.job_id, rows


def build_raster_preparation(
    snapshot: dict[str, Any], *, dataset_id: str, output_dataset_id: str, output_version: str,
    job_id: str, scene_ids: tuple[str, ...], entity: bool,
) -> RasterPreparation:
    """Validate and project the minimal immutable input of a direct one-slot Worker."""
    original_dataset = snapshot["dataset"]
    data_type = original_dataset.get("data_type")
    output = snapshot["output"]
    method = "entity" if entity else "logical"
    if (original_dataset.get("dataset_id") != dataset_id or output.get("dataset_id") != output_dataset_id
            or data_type not in ("optical", "radar", "product") or (data_type == "product" and not entity)
            or output.get("partition_method") != method or output.get("status") != "completed"
            or output.get("output_version") != output_version):
        raise ValueError("raster preparation requires the selected completed output and method")
    indexes = snapshot["indexes"]
    scene_assets = snapshot["scene_assets"]
    if not all(isinstance(value, str) and value.strip() for value in (dataset_id, output_dataset_id, output_version, job_id)):
        raise ValueError("managed raster snapshot identities are required")
    if len(indexes) > _MAX_ROWS or len(scene_assets) > _MAX_ROWS:
        raise ReadOnlyTransferNotEligible("managed raster snapshot exceeds the one-slot preparation envelope")
    if not indexes or any(
        ix.get("dataset_id") != output_dataset_id or ix.get("output_version") != output_version for ix in indexes
    ):
        raise ValueError("raster preparation indexes are outside the selected output dataset/version")
    expected_scenes = set(scene_ids)
    if not expected_scenes or any(asset.get("scene_id") not in expected_scenes for asset in scene_assets):
        raise ValueError("raster preparation assets are outside the selected scenes")
    selected_assets = {asset.get("asset_id") for asset in scene_assets}
    if any(index.get("source_asset_id") not in selected_assets for index in indexes):
        raise ValueError("raster preparation indexes are outside the selected assets")
    attrs = original_dataset.get("attributes") or {}
    if isinstance(attrs, str):
        attrs = json.loads(attrs)
    if not isinstance(attrs, dict) or (attrs.get("sensor") is not None and not isinstance(attrs["sensor"], str)):
        raise ReadOnlyTransferNotEligible("raster sensor metadata not eligible for remote transfer")
    rows = [{key: value for key, value in row.items() if key in _INDEX_FIELDS} for row in indexes]
    for row in rows:
        for key in ("cog_uri", "source_uri", "value_ref_uri"):
            value = row.get(key)
            if not value:
                continue
            if not isinstance(value, str):
                raise ReadOnlyTransferNotEligible("raster URI field not eligible for remote transfer")
            try:
                uri = urlsplit(value.strip())
                eligible = (uri.scheme == "s3" and bool(uri.netloc) and not (
                    uri.username or uri.password or uri.query or "@" in uri.netloc
                ))
                if uri.fragment:
                    eligible = (eligible and key == "value_ref_uri" and not entity
                                and re.fullmatch(r"window=-?\d+,-?\d+,\d+,\d+", uri.fragment) is not None)
            except ValueError:
                eligible = False
            if not eligible:
                raise ReadOnlyTransferNotEligible("raster URI not eligible for remote transfer")
    assets = [
        {key: value for key, value in row.items() if key in {"scene_id", "asset_id", "acquisition_time"}}
        for row in scene_assets
    ]
    reduced = {
        "dataset": {"dataset_id": dataset_id, "data_type": original_dataset["data_type"],
                    "attributes": {"sensor": attrs.get("sensor")}},
        "scene_assets": assets,
        "indexes": rows,
    }
    # Bound the whole snapshot rather than silently splitting competing facts.
    if len(json.dumps(reduced, default=str, ensure_ascii=False).encode("utf-8")) > _MAX_TRANSFER_BYTES:
        raise ReadOnlyTransferNotEligible("managed raster snapshot exceeds the transfer envelope")
    return RasterPreparation(dataset_id, output_dataset_id, output_version, job_id, reduced, entity)


def prepare_raster_on_ray(
    ray: Any,
    snapshot: dict[str, Any],
    *,
    dataset_id: str,
    output_dataset_id: str,
    output_version: str,
    job_id: str,
    scene_ids: tuple[str, ...],
    entity: bool,
    worker_resource: str,
    granted_slots: int,
    lease_alive: Callable[[], bool],
    timeout_seconds: float,
) -> ManagedRasterRows:
    """Prepare one bounded immutable scene snapshot with an approved one-slot grant.

    Keep all candidate rows together, otherwise per-shard winners could change
    the cube's deterministic winner. Scope and lease are owned by the caller;
    this worker only returns rows and holds no connection or write callback.
    """
    if type(granted_slots) is not int or granted_slots != 1:
        raise ValueError("raster preparation requires an approved one-slot grant")
    payload = build_raster_preparation(
        snapshot, dataset_id=dataset_id, output_dataset_id=output_dataset_id, output_version=output_version,
        job_id=job_id, scene_ids=scene_ids, entity=entity,
    )
    [(actual_dataset, actual_output_dataset, actual_version, actual_job, result)] = run_read_only_shards(
        ray, _prepare_worker, [payload], worker_resource=worker_resource, granted_slots=granted_slots,
        lease_alive=lease_alive, timeout_seconds=timeout_seconds,
    )
    if ((actual_dataset, actual_output_dataset, actual_version, actual_job)
            != (dataset_id, output_dataset_id, output_version, job_id)
            or not isinstance(result, ManagedRasterRows) or result.dataset_id != dataset_id):
        raise RuntimeError("ingest preparation returned a different output identity")
    return result
