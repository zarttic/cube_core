from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable

from cube_split import runtime_config
from cube_split.ingest.dataset_cleanup import make_ingest_job_id
from cube_split.ingest.managed_output_ingest import ManagedRasterRows, ingest_managed_output
from psycopg.rows import dict_row

from cube_web.services.error_messages import sanitize_error_message
from cube_web.services.ingest_repository import OpenGaussIngestRepository

DEFAULT_INGEST_MAX_WORKERS = 4


@dataclass(frozen=True)
class VerifiedRasterPreparation:
    read_prepared: Callable[..., ManagedRasterRows]
    verify_at_write: Callable[[Any, dict[str, Any]], None]


DirectRasterExecutor = Callable[..., VerifiedRasterPreparation | None]


def _resolve_ingest_max_workers() -> int:
    raw = runtime_config.env_text("CUBE_WEB_INGEST_MAX_WORKERS")
    if not raw:
        return DEFAULT_INGEST_MAX_WORKERS
    try:
        return max(1, int(raw))
    except ValueError:
        return DEFAULT_INGEST_MAX_WORKERS


def process_queued_ingest_scenes(
    *,
    limit: int = 10,
    repository: Any | None = None,
    verifier: Callable[[Any, dict[str, str]], str | None] | None = None,
    executor: Callable[..., Any] | None = None,
    max_workers: int | None = None,
    direct_raster: DirectRasterExecutor | None = None,
) -> int:
    """Ingest quality-approved managed outputs, then complete their Scenes."""
    repo = repository or OpenGaussIngestRepository(runtime_config.postgres_dsn())
    verify = verifier or _verify_partition_output
    execute = executor or ingest_managed_output
    if direct_raster is not None and executor is not None:
        raise ValueError("direct raster preparation must use the authoritative ingest writer")
    claimed = repo.claim_queued_outputs(limit=limit)
    worker_count = max(1, max_workers or _resolve_ingest_max_workers())
    if len(claimed) < 2 or worker_count == 1:
        return sum(_process_claimed_group(repo, group, verify=verify, execute=execute, production_execution=executor is None, direct_raster=direct_raster) for group in claimed)
    with ThreadPoolExecutor(max_workers=min(worker_count, len(claimed)), thread_name_prefix="cube-web-ingest-group") as pool:
        futures = [
            pool.submit(_process_claimed_group, repo, group, verify=verify, execute=execute, production_execution=executor is None, direct_raster=direct_raster)
            for group in claimed
        ]
        return sum(future.result() for future in futures)


def _process_claimed_group(
    repo: Any,
    group: dict[str, Any],
    *,
    verify: Callable[[Any, dict[str, str]], str | None],
    execute: Callable[..., Any],
    production_execution: bool,
    direct_raster: DirectRasterExecutor | None = None,
) -> int:
    """Process one claimed Dataset/output group.

    组内每个 item 是一个 band unit，行键分属不同波段（互不冲突），因此按 worker 数并行处理：
    串行会把 “单景全部波段” 的入库耗时变成 “波段数 × 单波段”（实测 4×~0.3 s 也是可观成本）。
    """
    items = tuple(group["items"])
    worker_count = max(1, _resolve_ingest_max_workers())
    if len(items) < 2 or worker_count == 1:
        return sum(
            _process_claimed_item(repo, group, item, verify=verify, execute=execute, production_execution=production_execution, direct_raster=direct_raster)
            for item in items
        )
    with ThreadPoolExecutor(max_workers=min(worker_count, len(items)), thread_name_prefix="cube-web-ingest-item") as pool:
        futures = [
            pool.submit(_process_claimed_item, repo, group, item, verify=verify, execute=execute,
                        production_execution=production_execution, direct_raster=direct_raster)
            for item in items
        ]
        return sum(future.result() for future in futures)


def _process_claimed_item(
    repo: Any,
    group: dict[str, Any],
    item: dict[str, Any],
    *,
    verify: Callable[[Any, dict[str, str]], str | None],
    execute: Callable[..., Any],
    production_execution: bool,
    direct_raster: DirectRasterExecutor | None = None,
) -> int:
    """Process one claimed band unit under its claim token (one connection per item)."""
    claim_token = str(group.get("claim_token") or "")
    try:
        output_dataset_id = str(verify(repo, item) or "")
        if not output_dataset_id:
            raise RuntimeError("ingest band unit does not resolve to a managed output Dataset")
        band_unit_ids = tuple(str(value) for value in item.get("band_unit_ids") or ())
        if len(band_unit_ids) != 1:
            raise RuntimeError("ingest execution unit must contain exactly one band")
        band_unit_id = band_unit_ids[0]
        ingest_job_id = make_ingest_job_id(
            str(group["dataset_id"]), str(group["output_version"]), band_unit_id
        )
        kwargs = {
            "dataset_id": group["dataset_id"], "output_dataset_id": output_dataset_id,
            "output_version": group["output_version"], "ingest_job_id": ingest_job_id,
            "scene_ids": (item["scene_id"],), "band_unit_ids": (band_unit_id,),
        }
        if production_execution:
            prepared = direct_raster(repo, item, claim_token=claim_token, **kwargs) if direct_raster is not None else None
            if prepared is not None:
                kwargs.update(raster_preparer=prepared.read_prepared, verify_prepared_output=prepared.verify_at_write)
            with repo.pool.connection() as connection:
                execute(connection, **kwargs, before_commit=lambda conn, unit=item: repo.complete_claimed_output(conn, (unit,), claim_token))
        else:
            execute(repo, **kwargs)
            repo.complete_scene(item["ingest_run_id"], item["scene_id"])
        return 1
    except Exception as exc:
        error_message = sanitize_error_message(exc, default="入库执行失败") or "入库执行失败"
        if production_execution and claim_token:
            repo.fail_claimed_output((item,), claim_token, error_message)
        else:
            try:
                repo.fail_scene(item["ingest_run_id"], item["scene_id"], error_message)
            except Exception:
                pass
        return 0


def _verify_partition_output(repository: OpenGaussIngestRepository, item: dict[str, str]) -> str:
    with repository.pool.connection() as connection, connection.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT d.dataset_id AS output_dataset_id,
                   prs.status AS scene_partition_status,prs.output_version AS scene_output_version
            FROM datasets d
            JOIN partition_run_scenes prs ON prs.dataset_id=d.dataset_id AND prs.scene_id=%s
            WHERE d.dataset_id=%s AND prs.output_version=%s
            ORDER BY prs.updated_at DESC LIMIT 1
            """,
            (item["scene_id"], item["dataset_id"], item["output_version"]),
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("partition Scene output is missing")
        if row["scene_partition_status"] != "completed" or str(row["scene_output_version"] or "") != item["output_version"]:
            raise RuntimeError("partition Scene output is not completed")
        cur.execute(
            """
            SELECT status FROM partition_output_versions
            WHERE dataset_id=%s AND output_version=%s
            """,
            (row["output_dataset_id"], item["output_version"]),
        )
        output = cur.fetchone()
        if output is None or output["status"] != "completed":
            raise RuntimeError("partition output version is not completed")
        cur.execute(
            """
            SELECT
              (SELECT count(*) FROM partition_indexes WHERE dataset_id=%s AND output_version=%s) AS index_count,
              (SELECT count(*) FROM partition_tiles WHERE dataset_id=%s AND output_version=%s) AS tile_count,
              (SELECT count(*) FROM partition_grid_cells WHERE dataset_id=%s AND output_version=%s) AS grid_cell_count
            """,
            (
                row["output_dataset_id"], item["output_version"],
                row["output_dataset_id"], item["output_version"],
                row["output_dataset_id"], item["output_version"],
            ),
        )
        counts = cur.fetchone()
        if counts is None or int(counts["index_count"] or 0) == 0 or int(counts["grid_cell_count"] or 0) == 0:
            raise RuntimeError("partition output has no managed indexes or grid cells")
        return str(row["output_dataset_id"])
