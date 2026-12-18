"""Distributed, metadata-only logical grid chunk generation for Ray workers."""

from __future__ import annotations

import json
import logging
import os
from collections import deque
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace
from typing import Any, Callable, Iterator

from grid_core.sdk import CubeEncoderSDK

from cube_split import runtime_config
from cube_split.jobs.logical_chunk_codec import compress_logical_chunk, logical_chunk_id, serialize_logical_chunk_rows
from cube_split.jobs.logical_cover import (
    asset_bbox_for_value,
    asset_covers_cell,
    asset_polygon,
    bucket_minimal_cells_by_chunk,
    cell_geometry_geojson,
    cell_key,
    cell_owner_point,
    cell_record,
    normalize_cover_mode,
    plan_minimal_asset_cells,
    shard_owns_point,
    value_shards_own_minimal_cell,
)
from cube_split.jobs.logical_sharding import iter_shards, plan_logical_shards
from cube_split.logging_config import ray_logging_level
from cube_split.partition_timing import TimingRecorder

logger = logging.getLogger(__name__)


def _ray_init_runtime_env(runtime_env: dict[str, Any] | None) -> dict[str, Any] | None:
    """Avoid reapplying a Ray Job's runtime environment from its own driver."""
    if os.environ.get("CUBE_WEB_RAY_JOB_DRIVER") == "1":
        return None
    return runtime_env


def _stage_chunk_rows(
    *, dataset_id: str, output_version: str, chunk_id: str, rows: list[dict[str, Any]],
) -> None:
    """Persist a chunk's rows in the version-isolated OpenGauss staging table."""
    dsn = runtime_config.require_postgres_dsn()
    import psycopg

    values = [
        (dataset_id, output_version, chunk_id, number, item["kind"], json.dumps(item["row"], separators=(",", ":")))
        for number, item in enumerate(rows)
    ]
    with psycopg.connect(dsn, client_encoding="UTF8") as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT count(*) FROM partition_logical_staging_rows "
                "WHERE dataset_id=%s AND output_version=%s AND chunk_id=%s",
                (dataset_id, output_version, chunk_id),
            )
            existing = int(cursor.fetchone()[0])
            if existing == len(values):
                return
            if existing:
                raise RuntimeError(f"logical staging chunk is incomplete: {chunk_id}")
            with cursor.copy(
                "COPY partition_logical_staging_rows "
                "(dataset_id,output_version,chunk_id,row_number,kind,payload) FROM STDIN"
            ) as copy:
                for row in values:
                    copy.write_row(row)
        connection.commit()


def logical_output_id(
    *, dataset_id: str, output_version: str, source_asset_id: str, band_code: str,
    grid_type: str, grid_level: int, space_code: str, topology_code: str | None,
    time_bucket: str, window_identity: str,
) -> str:
    """Match the normalized partition output identity without importing cube_web."""
    identity = {
        "dataset_id": dataset_id, "output_version": output_version, "source_asset_id": source_asset_id,
        "band_code": band_code, "grid_type": grid_type, "grid_level": grid_level,
        "space_code": space_code, "topology_code": topology_code, "time_bucket": time_bucket,
        "window_identity": window_identity,
    }
    return sha256(json.dumps(identity, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def _time_bucket(value: str, granularity: str) -> str:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).strftime(
        {"second": "%Y%m%d%H%M%S", "minute": "%Y%m%d%H%M", "hour": "%Y%m%d%H", "day": "%Y%m%d", "month": "%Y%m"}[granularity]
    )


def _iter_shards(
    bbox: list[float] | tuple[float, float, float, float], degrees: float,
) -> Iterator[tuple[float, float, float, float]]:
    """Equal-sided shards (kept for callers that still pass a single ``degrees``)."""
    return iter_shards(bbox, degrees, degrees)


def _shards(bbox: list[float] | tuple[float, float, float, float], degrees: float) -> list[tuple[float, float, float, float]]:
    return list(_iter_shards(bbox, degrees))


def logical_chunk_persist_mode() -> str:
    """How a Ray worker persists its chunk rows.

    ``direct`` (default) writes the target tables once; ``staging`` keeps the legacy
    JSONB staging flow for rollback.  See ``logical_row_writer`` for measurements.
    """
    raw = str(runtime_config.env_text("CUBE_LOGICAL_CHUNK_PERSIST", "direct") or "").strip().lower()
    return "staging" if raw == "staging" else "direct"


def _persist_chunk_rows(
    *, dataset_id: str, output_version: str, chunk_id: str, rows: list[dict[str, Any]],
) -> dict[str, int] | None:
    """Persist one chunk's rows and report how many landed per target table.

    ``None`` means the rows went to the JSONB staging table and still have to be
    promoted by the web process; reporting an empty mapping would make the store
    mistake a staging chunk for a direct write and skip the promote.
    """
    if logical_chunk_persist_mode() == "staging":
        _stage_chunk_rows(
            dataset_id=dataset_id, output_version=output_version, chunk_id=chunk_id, rows=rows,
        )
        return None
    from cube_split.jobs.logical_row_writer import write_chunk_rows

    return write_chunk_rows(
        dsn=runtime_config.require_postgres_dsn(),
        dataset_id=dataset_id, output_version=output_version, rows=rows,
    )


def _logical_task_limit(requested_limit: int | None = None) -> int:
    try:
        explicit_limit = int(requested_limit or 0)
    except (TypeError, ValueError):
        explicit_limit = 0
    if explicit_limit > 0:
        return explicit_limit
    raw = runtime_config.env_text("CUBE_LOGICAL_MAX_IN_FLIGHT", "4")
    try:
        return max(1, int(raw))
    except ValueError:
        return 4


def _shard_plan_summary(plan: Any) -> dict[str, Any]:
    return {
        "mode": plan.mode, "shards": plan.shard_count, "chunks": plan.chunk_count,
        "est_cells": plan.estimated_cells, "est_rows": plan.estimated_rows,
        "rows_per_chunk": plan.rows_per_chunk, "cells_per_shard": plan.cells_per_shard,
        "shard_width_deg": round(plan.shard_width, 5), "shard_height_deg": round(plan.shard_height, 5),
        "reason": plan.reason,
    }


def _logical_task_values(payload: dict[str, Any]) -> Iterator[dict[str, Any]]:
    per_task = max(1, int(runtime_config.env_text("CUBE_LOGICAL_SHARDS_PER_TASK", "16")))
    planner_sdk = CubeEncoderSDK()
    cover_mode = normalize_cover_mode(payload.get("cover_mode"))
    for asset in payload["dataset"]["assets"]:
        bands = [band for band in payload["dataset"]["bands"] if band["source_asset_id"] == asset["source_asset_id"]]
        plan = plan_logical_shards(
            sdk=planner_sdk,
            bbox=asset["bbox"],
            grid_type=str(payload["grid_type"]),
            grid_level=int(payload["requested_grid_level"]),
            bands=len(bands) or 1,
            shards_per_task=per_task,
        )
        plan_summary = _shard_plan_summary(plan)
        if cover_mode == "minimal":
            shards = list(iter_shards(asset["bbox"], plan.shard_width, plan.shard_height))
            asset_bbox = [float(value) for value in asset["bbox"][:4]]
            cells = plan_minimal_asset_cells(
                planner_sdk,
                grid_type=str(payload["grid_type"]),
                grid_level=int(payload["requested_grid_level"]),
                asset_bbox=asset_bbox,
            )
            buckets = bucket_minimal_cells_by_chunk(
                shards, cells, asset_bbox=asset_bbox, per_task=per_task,
            )
            for chunk_index, start in enumerate(range(0, len(shards), per_task)):
                yield {
                    **payload,
                    "cover_mode": cover_mode,
                    "asset": asset,
                    "shards": shards[start : start + per_task],
                    "shard_id": f"{asset['source_asset_id']}:{chunk_index}",
                    "planned_cells": buckets.get(chunk_index, []),
                    "shard_plan": plan_summary,
                }
            continue
        shards: list[tuple[float, float, float, float]] = []
        shard_number = 0
        for shard in iter_shards(asset["bbox"], plan.shard_width, plan.shard_height):
            shards.append(shard)
            if len(shards) < per_task:
                continue
            yield {
                **payload,
                "cover_mode": cover_mode,
                "asset": asset,
                "shards": shards,
                "shard_id": f"{asset['source_asset_id']}:{shard_number}",
                "shard_plan": plan_summary,
            }
            shard_number += 1
            shards = []
        if shards:
            yield {
                **payload,
                "cover_mode": cover_mode,
                "asset": asset,
                "shards": shards,
                "shard_id": f"{asset['source_asset_id']}:{shard_number}",
                "shard_plan": plan_summary,
            }


def _plan_logical_chunk(value: dict[str, Any]) -> dict[str, Any]:
    import socket
    from io import BytesIO

    from grid_core.app.core.enums import BoundaryType
    from grid_core.app.models.grid_address import GridAddress
    from grid_core.sdk import CubeEncoderSDK
    from minio import Minio

    dataset, asset = value["dataset"], value["asset"]
    timing = TimingRecorder("logical_worker")
    timing.set_attribute("worker_hostname", socket.gethostname())
    timing.set_attribute("shard_id", value["shard_id"])
    timing.set_attribute("source_asset_id", asset["source_asset_id"])
    sdk = CubeEncoderSDK()
    grid_type, level = value["grid_type"], int(value["requested_grid_level"])
    cover_mode = normalize_cover_mode(value.get("cover_mode"))
    asset_bbox = asset_bbox_for_value(value)
    asset_poly = asset_polygon(asset_bbox)
    bucket = _time_bucket(asset["time_start"], value["time_granularity"])
    timestamp = datetime.fromisoformat(asset["time_start"].replace("Z", "+00:00"))
    bands = [band for band in dataset["bands"] if band["source_asset_id"] == asset["source_asset_id"]]
    cells: dict[tuple[str, int, str | None], dict[str, Any]] = {}
    rows: list[dict[str, Any]] = []
    geometry_cache: dict[tuple[str, int, str | None], dict[str, Any]] = {}
    shape_cache: dict[tuple[str, int, str | None], Any] = {}
    owner_point_cache: dict[tuple[str, int, str | None], tuple[float, float]] = {}
    contain_cache: dict[tuple[str, int, str | None], bool] = {}

    def remember_cell(cell: Any) -> None:
        key = cell_key(cell)
        if key in cells:
            return
        cell_geometry = cell_geometry_geojson(sdk, cell, grid_type, geometry_cache)
        topology_code = getattr(cell, "topology_code", None)
        cells[key] = {
            "output_id": logical_output_id(
                dataset_id=dataset["dataset_id"], output_version=value["output_version"],
                source_asset_id="_grid", band_code="_cell", grid_type=grid_type,
                grid_level=int(cell.grid_level), space_code=cell.space_code,
                topology_code=topology_code, time_bucket="_", window_identity="cell",
            ),
            "grid_type": grid_type, "grid_level": int(cell.grid_level),
            "space_code": cell.space_code, "topology_code": topology_code,
            "bbox": cell.bbox, "geometry": cell_geometry,
        }

    if cover_mode == "minimal" and "planned_cells" in value:
        with timing.phase("grid.cover"):
            timing.add_counter("grid_shard_count", len(value["shards"]))
            for record in value["planned_cells"]:
                remember_cell(
                    SimpleNamespace(
                        grid_type=str(record.get("grid_type") or grid_type),
                        grid_level=int(record["grid_level"]),
                        space_code=str(record["space_code"]),
                        topology_code=record.get("topology_code"),
                        bbox=[float(item) for item in record["bbox"]],
                        geometry=record.get("geometry"),
                    )
                )
    elif cover_mode == "minimal":
        # Direct worker invocation without planner-assigned cells: compute the whole
        # compact cover once and keep only the cells owned by this chunk's shards.
        with timing.phase("grid.cover"):
            timing.add_counter("grid_shard_count", len(value["shards"]))
            covered_cells = sdk.cover(
                grid_type=grid_type,
                requested_grid_level=level,
                cover_mode="minimal",
                boundary_type=BoundaryType.BBOX,
                bbox=asset_bbox,
                crs="EPSG:4326",
            )
        for cell in covered_cells:
            record = cell_record(cell, grid_type)
            if value_shards_own_minimal_cell(value["shards"], record, asset_bbox=asset_bbox):
                remember_cell(cell)
    else:
        for shard in value["shards"]:
            with timing.phase("grid.cover"):
                covered = sdk.cover(
                    grid_type=grid_type,
                    requested_grid_level=level,
                    cover_mode="intersect",
                    boundary_type=BoundaryType.BBOX,
                    bbox=shard,
                    crs="EPSG:4326",
                )
            timing.add_counter("grid_shard_count")
            for cell in covered:
                key = cell_key(cell)
                if key in cells:
                    continue
                if cover_mode == "contain":
                    contained = contain_cache.get(key)
                    if contained is None:
                        contained = asset_covers_cell(
                            sdk, cell, grid_type=grid_type, asset_bbox=asset_bbox, asset_poly=asset_poly,
                            geometry_cache=geometry_cache, shape_cache=shape_cache,
                        )
                        contain_cache[key] = contained
                    if not contained:
                        continue
                point = owner_point_cache.get(key)
                if point is None:
                    point = cell_owner_point(
                        sdk, cell, grid_type=grid_type, asset_bbox=asset_bbox, asset_poly=asset_poly,
                        geometry_cache=geometry_cache, shape_cache=shape_cache,
                    )
                    owner_point_cache[key] = point
                if not shard_owns_point(shard, point, asset_bbox):
                    continue
                remember_cell(cell)
    with timing.phase("logical.row_generation"):
        for cell_info in cells.values():
            timing.add_counter("grid_cell_count")
            cell_grid_level = int(cell_info["grid_level"])
            address = GridAddress(
                grid_type=grid_type, grid_level=cell_grid_level,
                space_code=cell_info["space_code"], topology_code=cell_info["topology_code"],
            )
            # ST code is derived from (grid_type, grid_level, space_code, time_code) only, so all bands
            # of one cell share a single computation: 2 bands save 1/2 and 4 bands save 3/4 of the
            # segment (measured 4000 cells x 4 bands: 111ms -> 27ms; output bytes are unchanged).
            st_code = sdk.generate_st_code(
                address=address, timestamp=timestamp, time_granularity=value["time_granularity"],
            ).st_code
            for band in bands:
                output_id = logical_output_id(
                    dataset_id=dataset["dataset_id"], output_version=value["output_version"],
                    source_asset_id=asset["source_asset_id"], band_code=band["band_code"],
                    grid_type=grid_type, grid_level=cell_grid_level,
                    space_code=cell_info["space_code"], topology_code=cell_info["topology_code"],
                    time_bucket=bucket, window_identity="logical-reference",
                )
                base = {
                    "source_asset_id": asset["source_asset_id"], "band_code": band["band_code"],
                    "grid_type": grid_type, "grid_level": cell_grid_level,
                    "space_code": cell_info["space_code"], "topology_code": cell_info["topology_code"],
                    "time_bucket": bucket,
                }
                rows.append({"kind": "tiles", "row": {"output_id": output_id, **base, "tile_uri": asset["cog_uri"], "tile_kind": "logical_reference", "bbox": cell_info["bbox"]}})
                rows.append({"kind": "indexes", "row": {"output_id": f"{output_id}-index", "tile_output_id": None, **base, "acquisition_time": asset["time_start"], "st_code": st_code, "value_ref_uri": asset["cog_uri"], "window_col_off": None, "window_row_off": None, "window_width": None, "window_height": None, "attributes": {"band_unit_id": (band.get("attributes") or {}).get("band_unit_id")}}})
    rows = [{"kind": "grid_cells", "row": row} for row in cells.values()] + rows
    with timing.phase("logical.chunk_serialize"):
        content = serialize_logical_chunk_rows(rows)
        body = compress_logical_chunk(content)
    checksum = sha256(body).hexdigest()
    chunk_id = logical_chunk_id(
        dataset_id=dataset["dataset_id"], output_version=value["output_version"],
        shard_id=value["shard_id"], bands=bands,
    )
    settings = runtime_config.minio_settings()
    key = f"partition/{dataset['dataset_id']}/versions/{value['output_version']}/logical-chunks/{chunk_id}.jsonl.gz"
    client = Minio(settings.endpoint, access_key=settings.access_key, secret_key=settings.secret_key, secure=settings.secure)
    with timing.phase("minio.chunk_stat"):
        try:
            existing = client.stat_object(settings.bucket, key)
        except Exception as exc:
            if getattr(exc, "code", None) not in {"NoSuchKey", "NoSuchObject", "ResourceNotFound"}:
                raise
            existing = None
    if existing is None:
        with timing.phase("minio.chunk_upload"):
            client.put_object(settings.bucket, key, BytesIO(body), len(body), content_type="application/gzip", metadata={"checksum-sha256": checksum})
    else:
        metadata = {str(name).lower(): str(item) for name, item in (getattr(existing, "metadata", {}) or {}).items()}
        if int(getattr(existing, "size", -1)) != len(body) or (metadata.get("checksum-sha256") or metadata.get("x-amz-meta-checksum-sha256")) != checksum:
            raise RuntimeError(f"immutable logical chunk collision for {key}")
    with timing.phase("opengauss.logical_stage"):
        inserted_counts = _persist_chunk_rows(
            dataset_id=dataset["dataset_id"], output_version=value["output_version"],
            chunk_id=chunk_id, rows=rows,
        )
    timing.add_counter("tile_row_count", sum(row["kind"] == "tiles" for row in rows))
    timing.add_counter("index_row_count", sum(row["kind"] == "indexes" for row in rows))
    return {
        "chunk_id": chunk_id,
        "object_uri": f"s3://{settings.bucket}/{key}",
        "checksum": checksum,
        "byte_size": len(body),
        "grid_cell_count": len(cells),
        "tile_count": sum(row["kind"] == "tiles" for row in rows),
        "index_count": sum(row["kind"] == "indexes" for row in rows),
        "inserted_counts": inserted_counts,
        "timing": timing.finish(),
    }


def run_logical_chunk_jobs(
    payloads: list[dict[str, Any]], runtime_env: dict[str, Any] | None,
    cancellation_check: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    """Plan all logical dataset chunks through one bounded Ray queue."""
    import ray

    driver_timing = TimingRecorder("logical_batch_driver")
    driver_timing.set_attribute("ray_address", payloads[0]["ray_address"])
    driver_timing.set_attribute("payload_count", len(payloads))
    if not ray.is_initialized():
        with driver_timing.phase("ray.init"):
            ray.init(
                address=payloads[0]["ray_address"],
                ignore_reinit_error=True,
                include_dashboard=False,
                logging_level=ray_logging_level(),
                runtime_env=_ray_init_runtime_env(runtime_env),
            )
            logger.info("ray.initialized address=%s chunks=%s", payloads[0]["ray_address"] or "auto", len(payloads))
    else:
        driver_timing.add_counter("ray_init_reused")
    plan_chunk = ray.remote(_plan_logical_chunk)
    queued = deque(range(len(payloads)))
    task_values = [iter(_logical_task_values(payload)) for payload in payloads]
    chunks: list[list[dict[str, Any]]] = [[] for _ in payloads]
    errors: list[str | None] = [None for _ in payloads]
    pending: dict[Any, int] = {}
    from cube_split.jobs.ray_logical_partition_job import _ray_partition_task_options

    requested_limit = payloads[0].get("worker_container_limit")
    limit = _logical_task_limit(requested_limit) if requested_limit else _logical_task_limit()
    while queued or pending:
        while queued and len(pending) < limit:
            index = queued.popleft()
            if errors[index] is not None:
                continue
            try:
                with driver_timing.phase("ray.task_prepare"):
                    value = next(task_values[index])
            except StopIteration:
                continue
            with driver_timing.phase("ray.task_submit"):
                options = _ray_partition_task_options(value.get("worker_container_limit"))
                pending[plan_chunk.options(**options).remote(value)] = index
            driver_timing.add_counter("ray_task_submit_count")
            queued.append(index)
        if cancellation_check and cancellation_check():
            for ref in pending:
                ray.cancel(ref, force=True)
            from cube_split.jobs.cancellation import PartitionCancelledError
            raise PartitionCancelledError("Partition task cancelled")
        if not pending:
            continue
        with driver_timing.phase("ray.wait"):
            ready, _ = ray.wait(list(pending), num_returns=1, timeout=1.0)
        for ref in ready:
            index = pending.pop(ref)
            try:
                with driver_timing.phase("ray.result_get"):
                    chunks[index].append(ray.get(ref))
            except Exception as exc:
                errors[index] = str(exc)
                for active_ref, active_index in tuple(pending.items()):
                    if active_index == index:
                        ray.cancel(active_ref, force=True)
                        pending.pop(active_ref)
    result_payloads: list[tuple[dict[str, Any], list[dict[str, Any]]] | None] = []
    with driver_timing.phase("driver.result_merge"):
        for index, payload in enumerate(payloads):
            if errors[index] is not None:
                result_payloads.append(None)
                continue
            worker_timings = [chunk["timing"] for chunk in chunks[index] if isinstance(chunk.get("timing"), dict)]
            result_payloads.append((payload, worker_timings))
    driver_record = driver_timing.finish()
    first_success_index = next(
        (index for index, outcome in enumerate(result_payloads) if outcome is not None),
        None,
    )
    results = []
    for index, payload in enumerate(payloads):
        if errors[index] is not None:
            results.append({"error": errors[index]})
            continue
        result_payload = result_payloads[index]
        if result_payload is None:
            results.append({"error": "logical result assembly failed"})
            continue
        _payload, worker_timings = result_payload
        timings = {"workers": worker_timings}
        if index == first_success_index:
            timings["driver"] = driver_record
        results.append({"result": {
                "dataset_id": payload["dataset"]["dataset_id"], "task_id": payload["task_id"],
                "output_version": payload["output_version"], "grid_type": payload["grid_type"],
                "requested_grid_level": payload["requested_grid_level"], "partition_method": "logical",
                "execution_engine": "ray",
                "object_prefix": f"partition/{payload['dataset']['dataset_id']}/versions/{payload['output_version']}/",
                "tiles": [], "indexes": [], "grid_cells": [], "chunks": chunks[index],
                "timings": timings,
        }})
    return results


def run_logical_chunk_job(
    payload: dict[str, Any], runtime_env: dict[str, Any] | None,
    cancellation_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Submit one logical dataset through the batch scheduler compatibility path."""
    outcome = run_logical_chunk_jobs([payload], runtime_env, cancellation_check)[0]
    if "error" in outcome:
        raise RuntimeError(str(outcome["error"]))
    return outcome["result"]
