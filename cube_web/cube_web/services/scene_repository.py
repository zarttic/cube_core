from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from typing import Any, Iterator
from uuid import uuid4

from cube_split.partition_timing import (
    carbon_compute_intervals,
    carbon_compute_window,
    entity_compute_window,
    finish_partition_timing,
    partition_timing_from_workers,
)
from psycopg.errors import UniqueViolation

from cube_web.services import dataset_identity
from cube_web.services.partition_contracts import BandInput, DatasetInput, SourceAssetInput
from cube_web.services.partition_defaults import resolution_metadata_from_assets
from cube_web.services.quality_contracts import quality_run_metrics
from cube_web.services.scene_contracts import (
    SceneDatasetSelection,
    ScenePartitionRunRequest,
    partition_merge_identity_key,
    reload_selection_band_unit_ids,
)

logger = logging.getLogger(__name__)

_TERMINAL_PARTITION_RUN_STATUSES = frozenset({"completed", "partial_failure", "failed", "cancelled"})


class PartitionRunDurableMergeUnavailable(RuntimeError):
    """Repeat execution has not been enabled in durable dispatch mode."""


class PartitionRunClaimLost(RuntimeError):
    """A stale Web request must not bind or overwrite someone else's run."""


class PartitionRunInProgressError(RuntimeError):
    """An open record exists but its current attempt has not finished yet."""

    def __init__(self, partition_run_id: str, status: str) -> None:
        super().__init__(f"partition run is still {status}: {partition_run_id}")
        self.partition_run_id = partition_run_id
        self.status = status


class OpenGaussSceneRepository:
    def __init__(self, dsn: str | None, *, connection_factory: Any | None = None) -> None:
        self.dsn = dsn
        self.connection_factory = connection_factory

    def list_partition_quality_batches(
        self,
        *,
        keyword: str | None = None,
        data_type: str | None = None,
        status: str | None = None,
        created_from: date | None = None,
        created_to: date | None = None,
        page: int = 1,
        page_size: int = 20,
        limit: int | None = None,
    ) -> dict[str, Any]:
        if limit is not None:
            page = 1
            page_size = limit
        page = max(1, int(page))
        page_size = max(1, min(int(page_size), 500))

        clauses = ["1=1"]
        params: list[Any] = []
        if keyword:
            keyword_value = f"%{keyword}%"
            clauses.append(
                "(pr.partition_run_id ILIKE %s "
                "OR EXISTS ("
                "SELECT 1 FROM jsonb_array_elements_text(pr.source_load_batch_ids) "
                "AS source_batch(load_batch_id) "
                "LEFT JOIN load_batches source_lb ON source_lb.load_batch_id=source_batch.load_batch_id "
                "WHERE source_batch.load_batch_id ILIKE %s OR source_lb.batch_name ILIKE %s) "
                "OR EXISTS ("
                "SELECT 1 FROM partition_run_scenes search_prs "
                "JOIN datasets search_d ON search_d.dataset_id=search_prs.dataset_id "
                "WHERE search_prs.partition_run_id=pr.partition_run_id "
                "AND (search_d.dataset_id ILIKE %s OR search_d.dataset_code ILIKE %s "
                "OR search_d.dataset_title ILIKE %s)))"
            )
            params.extend([keyword_value] * 6)
        if data_type:
            clauses.append(
                "EXISTS (SELECT 1 FROM partition_run_scenes typed_prs "
                "JOIN datasets typed_d ON typed_d.dataset_id=typed_prs.dataset_id "
                "WHERE typed_prs.partition_run_id=pr.partition_run_id AND typed_d.data_type=%s)"
            )
            params.append(data_type)
        if status:
            clauses.append("pr.status=%s")
            params.append(status)
        if created_from:
            clauses.append("pr.created_at >= %s::date")
            params.append(created_from)
        if created_to:
            clauses.append("pr.created_at < (%s::date + INTERVAL '1 day')")
            params.append(created_to)
        # A batch whose datasets were all deleted has nothing left to show: once it
        # is no longer running, hide it instead of listing an empty batch.  The
        # deletion job also removes such rows; this keeps any legacy leftover out
        # of the list too.
        clauses.append(
            "(pr.status IN ('pending','queued','running','retrying','cancel_requested') "
            " OR EXISTS (SELECT 1 FROM partition_run_scenes visible_prs "
            "             WHERE visible_prs.partition_run_id = pr.partition_run_id))"
        )
        where = " AND ".join(clauses)

        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT pr.partition_run_id, pr.status, pr.source_load_batch_ids,
                           COALESCE((
                               SELECT json_agg(COALESCE(lb.batch_name, source_batch.load_batch_id) ORDER BY source_batch.ordinality)
                               FROM jsonb_array_elements_text(pr.source_load_batch_ids) WITH ORDINALITY AS source_batch(load_batch_id, ordinality)
                               LEFT JOIN load_batches lb ON lb.load_batch_id=source_batch.load_batch_id
                           ), '[]'::json) AS source_load_batch_names,
                           COALESCE((
                               SELECT json_agg(
                                   json_build_object(
                                       'dataset_id', run_dataset.dataset_id,
                                       'dataset_code', run_dataset.dataset_code,
                                       'dataset_title', run_dataset.dataset_title
                                   ) ORDER BY run_dataset.dataset_code, run_dataset.dataset_id
                               )
                               FROM (
                                   SELECT DISTINCT d.dataset_id, d.dataset_code, d.dataset_title
                                   FROM partition_run_scenes run_prs
                                   JOIN datasets d ON d.dataset_id=run_prs.dataset_id
                                   WHERE run_prs.partition_run_id=pr.partition_run_id
                               ) run_dataset
                           ), '[]'::json) AS datasets,
                           pr.error_message,
                           pr.created_at, pr.started_at, pr.completed_at,
                           pr.last_submitted_at, pr.submission_count,
                           count(DISTINCT prs.dataset_id) AS dataset_count,
                           count(DISTINCT prs.scene_id) AS scene_count,
                           count(DISTINCT g.band_unit_id) AS band_count,
                           count(DISTINCT g.band_unit_id) FILTER (WHERE g.partition_status='completed') AS partitioned_count,
                           count(DISTINCT g.band_unit_id) FILTER (WHERE g.partition_status='failed') AS partition_failed_count,
                           count(DISTINCT g.band_unit_id) FILTER (WHERE g.quality_status IN ('pass','warn')) AS quality_pass_count,
                           count(DISTINCT g.band_unit_id) FILTER (WHERE g.quality_status IN ('fail','error')) AS quality_failed_count,
                           count(DISTINCT g.band_unit_id) FILTER (WHERE g.ingest_status='completed') AS ingested_count,
                           count(DISTINCT g.band_unit_id) FILTER (WHERE g.ingest_status='failed') AS ingest_failed_count
                    FROM partition_runs pr
                    LEFT JOIN partition_run_scenes prs ON prs.partition_run_id=pr.partition_run_id
                    LEFT JOIN partition_data_unit_grid_status g ON g.partition_run_id=pr.partition_run_id
                    WHERE """ + where + """
                    GROUP BY pr.partition_run_id
                    ORDER BY COALESCE(pr.last_submitted_at, pr.created_at) DESC, pr.partition_run_id DESC
                    LIMIT %s OFFSET %s
                    """,
                    (*params, page_size, (page - 1) * page_size),
                )
                rows = _all(cursor)
                cursor.execute(
                    "SELECT COUNT(*) AS total FROM partition_runs pr WHERE " + where,
                    tuple(params),
                )
                count_rows = _all(cursor)
        items = [self._partition_quality_summary(row) for row in rows]
        total = int((count_rows[0] if count_rows else {}).get("total") or 0)
        return {"items": items, "total": total, "page": page, "page_size": page_size}

    def create_partition_draft(
        self,
        *,
        draft_id: str,
        draft_name: str,
        data_type: str,
        source_batch_ids: tuple[str, ...],
        selection: dict[str, Any],
        created_by: str,
    ) -> dict[str, Any]:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO partition_drafts (draft_id,draft_name,data_type,source_load_batch_ids,selection,created_by)
                    VALUES (%s,%s,%s,%s::jsonb,%s::jsonb,%s)
                    RETURNING *
                    """,
                    (draft_id, draft_name, data_type, json.dumps(list(source_batch_ids)), json.dumps(selection), created_by),
                )
                row = _one(cursor)
            connection.commit()
        return _partition_draft(row or {})

    def list_partition_drafts(self, *, data_type: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        where = "WHERE status='pending'"
        params: list[Any] = []
        if data_type:
            where += " AND data_type=%s"
            params.append(data_type)
        params.append(limit)
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"SELECT * FROM partition_drafts {where} ORDER BY created_at DESC,draft_id DESC LIMIT %s",
                    tuple(params),
                )
                return [_partition_draft(row) for row in _all(cursor)]

    def mark_partition_draft_submitted(self, draft_id: str, partition_run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE partition_drafts SET status='submitted',submitted_partition_run_id=%s,updated_at=now()
                    WHERE draft_id=%s AND status='pending' RETURNING *
                    """,
                    (partition_run_id, draft_id),
                )
                row = _one(cursor)
            connection.commit()
        return _partition_draft(row) if row else None

    def create_dataset_reload_batch(
        self,
        *,
        load_batch_id: str,
        batch_name: str,
        source_batch_ids: tuple[str, ...],
        dataset_id: str,
        scene_ids: tuple[str, ...],
        selection: dict[str, Any],
        created_by: str,
    ) -> dict[str, Any]:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT lbs.load_batch_id,lbs.scene_id,lbs.source_asset_id,lbs.source_uri,lbs.checksum
                    FROM load_batch_scenes lbs
                    JOIN scenes s ON s.scene_id=lbs.scene_id
                    WHERE lbs.load_batch_id=ANY(%s::text[])
                      AND s.dataset_id=%s
                      AND lbs.scene_id=ANY(%s::text[])
                      AND lbs.load_status IN ('succeeded','duplicate')
                    ORDER BY lbs.scene_id,lbs.load_batch_id
                    """,
                    (list(source_batch_ids), dataset_id, list(scene_ids)),
                )
                source_rows = _all(cursor)
                rows_by_scene: dict[str, dict[str, Any]] = {}
                for row in source_rows:
                    rows_by_scene.setdefault(str(row["scene_id"]), row)
                missing_scenes = sorted(set(scene_ids) - set(rows_by_scene))
                if missing_scenes:
                    raise ValueError(f"reload scenes are not available in the selected load batches: {missing_scenes}")
                cursor.execute(
                    """
                    INSERT INTO load_batches (
                      load_batch_id,batch_name,source_system,source_type,created_by,status,attributes,loaded_at
                    ) VALUES (%s,%s,'dataset-management','dataset_reload',%s,'succeeded',%s::jsonb,now())
                    """,
                    (
                        load_batch_id,
                        batch_name,
                        created_by,
                        json.dumps({
                            "reload_selection": selection,
                            "source_dataset_id": dataset_id,
                            "source_batch_ids": sorted({str(row["load_batch_id"]) for row in source_rows}),
                        }),
                    ),
                )
                source_pairs = sorted({(str(row["load_batch_id"]), dataset_id) for row in source_rows})
                for source_load_batch_id, source_dataset_id in source_pairs:
                    cursor.execute(
                        """
                        INSERT INTO load_batch_sources (
                          load_batch_id,source_load_batch_id,source_dataset_id,created_by
                        ) VALUES (%s,%s,%s,%s)
                        """,
                        (load_batch_id, source_load_batch_id, source_dataset_id, created_by),
                    )
                for scene_id in scene_ids:
                    source = rows_by_scene[scene_id]
                    cursor.execute(
                        """
                        INSERT INTO load_batch_scenes (
                          load_batch_id,scene_id,source_asset_id,source_uri,checksum,load_status,attributes
                        ) VALUES (%s,%s,%s,%s,%s,'succeeded',%s::jsonb)
                        """,
                        (
                            load_batch_id,
                            scene_id,
                            source.get("source_asset_id"),
                            source["source_uri"],
                            source.get("checksum"),
                            json.dumps({
                                "source_type": "dataset_reload",
                                "source_load_batch_id": source["load_batch_id"],
                            }),
                        ),
                    )
            connection.commit()
        return {
            "load_batch_id": load_batch_id,
            "batch_name": batch_name,
            "source_type": "dataset_reload",
            "status": "succeeded",
            "dataset_count": 1,
            "scene_count": len(scene_ids),
        }

    def get_partition_quality_batch(self, partition_run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT pr.partition_run_id, pr.status, pr.source_load_batch_ids,
                           COALESCE((
                               SELECT json_agg(COALESCE(lb.batch_name, source_batch.load_batch_id) ORDER BY source_batch.ordinality)
                               FROM jsonb_array_elements_text(pr.source_load_batch_ids) WITH ORDINALITY AS source_batch(load_batch_id, ordinality)
                               LEFT JOIN load_batches lb ON lb.load_batch_id=source_batch.load_batch_id
                           ), '[]'::json) AS source_load_batch_names,
                           pr.error_message,
                           pr.created_at, pr.started_at, pr.completed_at,
                           pr.last_submitted_at, pr.submission_count
                    FROM partition_runs pr WHERE pr.partition_run_id=%s
                    """,
                    (partition_run_id,),
                )
                run = _one(cursor)
                if run is None:
                    return None
                cursor.execute(
                    """
                    SELECT prs.dataset_id, d.dataset_code, d.dataset_title, d.data_type, d.product_type,
                           prs.scene_id, s.scene_key, s.acquisition_time, prs.source_load_batch_id,
                           source_lb.batch_name AS source_load_batch_name,
                           sb.band_unit_id, sb.band_code, sb.band_name, sb.band_type, sb.unit, sb.display_order,
                           g.grid_type, g.grid_level, g.partition_status, g.quality_status, g.ingest_status,
                           g.output_version, g.attempt_no, g.error_message
                    FROM partition_run_scenes prs
                    JOIN datasets d ON d.dataset_id=prs.dataset_id
                    JOIN scenes s ON s.scene_id=prs.scene_id
                    LEFT JOIN load_batches source_lb ON source_lb.load_batch_id=prs.source_load_batch_id
                    JOIN scene_bands sb ON sb.scene_id=prs.scene_id
                    JOIN scene_assets sa ON sa.scene_id=sb.scene_id AND sa.asset_id=sb.asset_id AND sa.asset_role='data'
                    LEFT JOIN partition_data_unit_grid_status g ON g.partition_run_id=prs.partition_run_id
                      AND g.band_unit_id=sb.band_unit_id
                    WHERE prs.partition_run_id=%s
                      AND (
                        COALESCE(jsonb_array_length(prs.grid_config->'band_unit_ids'), 0)=0
                        OR sb.band_unit_id IN (
                          SELECT jsonb_array_elements_text(prs.grid_config->'band_unit_ids')
                        )
                      )
                    ORDER BY d.dataset_code, s.acquisition_time NULLS LAST, s.scene_key, sb.display_order, sb.band_code
                    """,
                    (partition_run_id,),
                )
                rows = _all(cursor)
                cursor.execute(
                    """
                    WITH targets AS (
                      SELECT DISTINCT dataset_id, output_version
                      FROM partition_data_unit_grid_status
                      WHERE partition_run_id=%s AND output_version IS NOT NULL
                    )
                    SELECT q.quality_run_id, q.dataset_id, q.output_version, q.status AS quality_status,
                           q.result_complete, q.last_error AS execution_error, q.started_at, q.completed_at,
                           o.grid_cell_count AS checked_grid_count,
                           SUM((r.metrics->>'download_wait_sec')::float8) OVER (PARTITION BY q.quality_run_id) AS download_wait_sec,
                           COALESCE((
                               SELECT json_agg(
                                   json_build_object(
                                       'quality_error_id', quality_error.quality_error_id,
                                       'error_code', quality_error.error_code,
                                       'message', quality_error.message,
                                       'source_asset_id', quality_error.source_asset_id,
                                       'band_code', quality_error.band_code,
                                       'output_id', quality_error.output_id,
                                       'index_id', quality_error.index_id,
                                       'tile_id', quality_error.tile_id,
                                       'row_number', quality_error.row_number,
                                       'field', quality_error.field_name,
                                       -- OpenGauss: json_build_object() aborts with "cache lookup failed for type"
                                       -- when handed a jsonb value, so cast the jsonb column down to json.
                                       'context', quality_error.context::json
                                   ) ORDER BY quality_error.created_at
                               )
                               FROM (
                                   SELECT e.quality_error_id, e.error_code, e.message, e.source_asset_id, e.band_code,
                                          e.output_id, e.index_id, e.tile_id, e.row_number, e.field_name, e.context, e.created_at
                                   FROM partition_quality_errors e
                                   WHERE e.quality_run_id=q.quality_run_id
                                   ORDER BY e.created_at
                                   LIMIT 20
                               ) quality_error
                           ), '[]'::json) AS error_logs,
                           r.rule_code, r.status AS rule_status, r.finding_count, r.error_count, r.warning_count,
                           r.execution_error AS rule_execution_error
                    FROM targets t
                    JOIN LATERAL (
                        SELECT quality_run.*
                        FROM partition_quality_runs quality_run
                        WHERE quality_run.dataset_id=t.dataset_id
                          AND quality_run.output_version=t.output_version
                        ORDER BY quality_run.quality_sequence DESC, quality_run.created_at DESC, quality_run.quality_run_id DESC
                        LIMIT 1
                    ) q ON TRUE
                    LEFT JOIN partition_output_versions o ON o.dataset_id=q.dataset_id AND o.output_version=q.output_version
                    LEFT JOIN partition_quality_results r ON r.quality_run_id=q.quality_run_id
                    ORDER BY q.dataset_id, q.output_version, r.rule_code
                    """,
                    (partition_run_id,),
                )
                quality_rows = _all(cursor)
                cursor.execute(
                    """
                    SELECT task_id, status, operation, attempt_no, retry_strategy, error_type,
                           error_message, failure_reason, source_task_id, created_at, started_at, finished_at, runner_result
                    FROM partition_job_attempts WHERE batch_id=%s
                    ORDER BY attempt_no, created_at, task_id
                    """,
                    (partition_run_id,),
                )
                attempts = _all(cursor)
                cursor.execute(
                    """
                    SELECT s.submission_id, s.attempt_no, s.requested_run_id, s.requested_by,
                           s.parameters, s.changes, s.status, s.task_ids, s.error_message,
                           s.created_at, s.started_at, s.finished_at,
                           o.dataset_id AS output_dataset_id, o.output_version, o.grid_type,
                           o.requested_grid_level, o.status AS output_status, o.grid_cell_count,
                           q.quality_run_id, q.status AS quality_status, q.completed_at AS quality_completed_at
                    FROM partition_run_submissions s
                    LEFT JOIN partition_output_versions o ON o.task_id IN (
                        SELECT jsonb_array_elements_text(s.task_ids)
                    )
                    LEFT JOIN LATERAL (
                        SELECT quality_run_id, status, completed_at FROM partition_quality_runs
                        WHERE dataset_id=o.dataset_id AND output_version=o.output_version
                        ORDER BY quality_sequence DESC, created_at DESC, quality_run_id DESC
                        LIMIT 1
                    ) q ON TRUE
                    WHERE s.partition_run_id=%s
                    ORDER BY s.attempt_no, o.dataset_id
                    """,
                    (partition_run_id,),
                )
                submission_rows = _all(cursor)
                cursor.execute(
                    "SELECT count(*) AS total, count(*) FILTER (WHERE ingest_status='completed') AS completed "
                    "FROM partition_data_unit_grid_status WHERE partition_run_id=%s",
                    (partition_run_id,),
                )
                ingest_state = _one(cursor) or {}
                cursor.execute(
                    "SELECT max(completed_at) AS completed_at FROM ingest_runs "
                    "WHERE partition_run_id=%s AND status='completed'",
                    (partition_run_id,),
                )
                ingest_completion = _one(cursor) or {}
        batch = self._partition_quality_summary(run)
        batch["submissions"] = _partition_submissions(submission_rows)
        batch["partition_worker_timing"] = _partition_worker_timing(attempts)
        batch["partition_compute_timing"] = _partition_compute_timing(attempts)
        batch["partition_method_timings"] = _partition_method_timings(attempts)
        batch["partition_write_timing"] = _partition_write_timing(attempts)
        batch["partition_execution_timing"] = _partition_execution_timing(attempts)
        batch["partition_timing"] = _partition_batch_timing(
            attempts,
            ingest_total=int(ingest_state.get("total") or 0),
            ingest_completed=int(ingest_state.get("completed") or 0),
            ingest_completed_at=ingest_completion.get("completed_at"),
        )
        for attempt in attempts:
            attempt.pop("runner_result", None)
        quality_runs: dict[tuple[str, str], dict[str, Any]] = {}
        for row in quality_rows:
            dataset_id = str(row["dataset_id"])
            output_version = str(row["output_version"])
            error_logs = row.get("error_logs") or []
            if isinstance(error_logs, str):
                try:
                    error_logs = json.loads(error_logs)
                except json.JSONDecodeError:
                    error_logs = []
            if not isinstance(error_logs, list):
                error_logs = []
            quality_run = quality_runs.setdefault(
                (dataset_id, output_version),
                {
                    "quality_run_id": str(row["quality_run_id"]),
                    "output_version": output_version,
                    "status": row["quality_status"],
                    "results_complete": bool(row["result_complete"]),
                    "execution_error": row.get("execution_error"),
                    "error_logs": [item for item in error_logs if isinstance(item, dict)],
                    "started_at": row["started_at"],
                    "completed_at": row["completed_at"],
                    "metrics": quality_run_metrics(
                        checked_grid_count=row.get("checked_grid_count", 0),
                        download_wait_sec=row.get("download_wait_sec"),
                        started_at=row["started_at"],
                        completed_at=row["completed_at"],
                    ),
                    "items": [],
                },
            )
            if row["rule_code"] is not None:
                quality_run["items"].append(
                    {
                        "rule_code": row["rule_code"],
                        "status": row["rule_status"],
                        "finding_count": int(row["finding_count"] or 0),
                        "error_count": int(row["error_count"] or 0),
                        "warning_count": int(row["warning_count"] or 0),
                        "execution_error": row.get("rule_execution_error"),
                    }
                )
        datasets: dict[str, dict[str, Any]] = {}
        for row in rows:
            dataset_id = str(row["dataset_id"])
            dataset = datasets.setdefault(
                dataset_id,
                {
                    "dataset_id": dataset_id,
                    "dataset_code": row["dataset_code"],
                    "dataset_title": row["dataset_title"],
                    "data_type": row["data_type"],
                    "product_type": row["product_type"],
                    "scenes": [],
                    "_scenes": {},
                },
            )
            scene_id = str(row["scene_id"])
            scene = dataset["_scenes"].setdefault(
                scene_id,
                {
                    "scene_id": scene_id,
                    "scene_name": row["scene_key"],
                    "acquisition_time": row["acquisition_time"],
                    "source_load_batch_id": row["source_load_batch_id"],
                    "source_load_batch_name": row.get("source_load_batch_name"),
                    "bands": [],
                },
            )
            if scene not in dataset["scenes"]:
                dataset["scenes"].append(scene)
            scene["bands"].append(
                {
                    "band_unit_id": row["band_unit_id"],
                    "band_code": row["band_code"],
                    "band_name": row["band_name"],
                    "band_type": row["band_type"],
                    "unit": row["unit"],
                    "grid_type": row["grid_type"],
                    "grid_level": row["grid_level"],
                    "partition_status": row["partition_status"] or "pending",
                    "quality_status": row["quality_status"] or "pending",
                    "ingest_status": row["ingest_status"] or "pending",
                    "output_version": row["output_version"],
                    "attempt_no": int(row["attempt_no"] or 0),
                    "error_message": row["error_message"],
                }
            )
        for dataset in datasets.values():
            dataset.pop("_scenes", None)
            dataset["quality_runs"] = [
                quality_run for (dataset_id, _), quality_run in quality_runs.items()
                if dataset_id == dataset["dataset_id"]
            ]
        batch["datasets"] = list(datasets.values())
        batch["summary"] = _partition_batch_summary(rows)
        batch["attempts"] = attempts
        return batch

    def list_partition_quality_targets(self, partition_run_id: str) -> list[dict[str, Any]]:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT DISTINCT g.dataset_id, g.output_version
                    FROM partition_data_unit_grid_status g
                    WHERE g.partition_run_id=%s AND g.partition_status='completed'
                      AND g.output_version IS NOT NULL
                      AND g.quality_status IN ('pending','fail','error')
                    ORDER BY g.dataset_id, g.output_version
                    """,
                    (partition_run_id,),
                )
                return _all(cursor)

    def get_partition_run_task_id(self, partition_run_id: str) -> str | None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT attributes->>'task_id' FROM partition_runs WHERE partition_run_id=%s",
                    (partition_run_id,),
                )
                row = cursor.fetchone()
        return str(row[0]) if row and row[0] else None

    def list_failed_quality_band_unit_ids(self, partition_run_id: str) -> list[dict[str, Any]]:
        return self._read(
            """
            SELECT DISTINCT dataset_id, band_unit_id
            FROM partition_data_unit_grid_status
            WHERE partition_run_id=%s AND partition_status='completed'
              AND quality_status IN ('fail','error')
            ORDER BY dataset_id, band_unit_id
            """,
            (partition_run_id,),
        )

    @staticmethod
    def _partition_quality_summary(row: dict[str, Any]) -> dict[str, Any]:
        value = dict(row)
        source_batches = value.get("source_load_batch_ids")
        if isinstance(source_batches, str):
            try:
                source_batches = json.loads(source_batches)
            except json.JSONDecodeError:
                source_batches = []
        if not isinstance(source_batches, list):
            source_batches = []
        value["source_load_batch_ids"] = [str(item) for item in source_batches]
        source_names = value.get("source_load_batch_names")
        if isinstance(source_names, str):
            try:
                source_names = json.loads(source_names)
            except json.JSONDecodeError:
                source_names = []
        if not isinstance(source_names, list):
            source_names = []
        value["source_load_batch_names"] = [str(item) for item in source_names]
        datasets = value.get("datasets")
        if isinstance(datasets, str):
            try:
                datasets = json.loads(datasets)
            except json.JSONDecodeError:
                datasets = []
        if not isinstance(datasets, list):
            datasets = []
        value["datasets"] = [
            {
                "dataset_id": str(item.get("dataset_id") or ""),
                "dataset_code": str(item.get("dataset_code") or ""),
                "dataset_title": str(item.get("dataset_title") or ""),
            }
            for item in datasets
            if isinstance(item, dict) and item.get("dataset_id")
        ]
        for key in (
            "dataset_count", "scene_count", "band_count", "partitioned_count", "partition_failed_count",
            "quality_pass_count", "quality_failed_count", "ingested_count", "ingest_failed_count",
            "submission_count",
        ):
            if key in value:
                value[key] = int(value[key] or 0)
        return value

    def upsert_load_schema(self, payload: dict[str, Any]) -> dict[str, Any]:
        load_batch_id = str(payload.get("load_batch_id") or "").strip()
        if not load_batch_id:
            raise ValueError("load_batch_id is required")
        created_by = str(payload.get("source_system") or payload.get("created_by") or "loader")
        datasets = _load_schema_datasets(payload, load_batch_id=load_batch_id)
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    MERGE INTO load_batches target USING (
                      SELECT %s::text AS load_batch_id, %s::text AS batch_name,
                             %s::text AS source_system, %s::jsonb AS attributes,
                             %s::timestamptz AS loaded_at
                    ) source ON (target.load_batch_id = source.load_batch_id)
                    WHEN MATCHED THEN UPDATE SET
                      batch_name = source.batch_name, source_system = source.source_system,
                      attributes = target.attributes || source.attributes,
                      loaded_at = COALESCE(source.loaded_at, target.loaded_at), updated_at = now()
                    WHEN NOT MATCHED THEN INSERT (
                      load_batch_id, batch_name, source_system, status, attributes, loaded_at
                    ) VALUES (
                      source.load_batch_id, source.batch_name, source.source_system,
                      'pending', source.attributes, source.loaded_at
                    )
                    """,
                    (
                        load_batch_id,
                        str(payload.get("batch_name") or load_batch_id),
                        str(payload.get("source_system") or "loader"),
                        json.dumps({"schema_version": payload.get("schema_version") or "1.0"}),
                        payload.get("loaded_at"),
                    ),
                )
                scene_count = 0
                identity_resolutions: list[dict[str, Any]] = []
                content_refreshes: list[dict[str, Any]] = []
                for dataset in datasets:
                    # Name mode: resolve the dataset by (dataset_title, data_type) before the
                    # MERGE, so a re-imported product appends into the dataset it already has
                    # instead of creating another batch-derived copy.
                    if dataset_identity.uses_name_identity(dataset):
                        payload_dataset_id = str(dataset["dataset_id"])
                        existing, candidates = dataset_identity.match_dataset_by_name(
                            cursor,
                            dataset_title=str(dataset["dataset_title"]),
                            data_type=str(dataset["data_type"]),
                        )
                        if len(candidates) > 1:
                            # Legacy duplicates that were never archived: never fail the
                            # import, but make the ambiguity loud (audit + log + response).
                            logger.warning(
                                "import identity is ambiguous for %r / %s: %d live datasets, using %s",
                                dataset["dataset_title"],
                                dataset["data_type"],
                                len(candidates),
                                existing["dataset_id"] if existing else None,
                            )
                        if existing is not None:
                            dataset["dataset_id"] = str(existing["dataset_id"])
                            dataset["dataset_code"] = str(existing["dataset_code"])
                            identity_resolutions.append(
                                {
                                    "dataset_id": dataset["dataset_id"],
                                    "previous_dataset_id": payload_dataset_id,
                                    "action": "reused",
                                    "ambiguous": len(candidates) > 1,
                                    "candidate_dataset_ids": [str(row["dataset_id"]) for row in candidates],
                                }
                            )
                        else:
                            identity_resolutions.append(
                                {
                                    "dataset_id": payload_dataset_id,
                                    "previous_dataset_id": None,
                                    "action": "created",
                                }
                            )
                    cursor.execute(
                        """
                        MERGE INTO datasets target USING (
                          SELECT %s::text AS dataset_id, %s::text AS dataset_code,
                                 %s::text AS dataset_title, %s::text AS data_type,
                                 %s::text AS product_type, %s::text AS status,
                                 %s::numeric AS assignment_confidence, %s::text AS assignment_issue,
                                 %s::boolean AS auto_ingest_allowed, %s::jsonb AS attributes
                        ) source ON (target.dataset_id = source.dataset_id)
                        WHEN MATCHED THEN UPDATE SET
                          dataset_code = source.dataset_code, dataset_title = source.dataset_title,
                          data_type = source.data_type, product_type = source.product_type,
                          assignment_confidence = source.assignment_confidence,
                          assignment_issue = source.assignment_issue,
                          auto_ingest_allowed = source.auto_ingest_allowed,
                          attributes = target.attributes || source.attributes, updated_at = now()
                        WHEN NOT MATCHED THEN INSERT (
                          dataset_id,dataset_code,dataset_title,data_type,product_type,status,
                          assignment_confidence,assignment_issue,auto_ingest_allowed,attributes
                        ) VALUES (
                          source.dataset_id,source.dataset_code,source.dataset_title,source.data_type,
                          source.product_type,source.status,source.assignment_confidence,
                          source.assignment_issue,source.auto_ingest_allowed,source.attributes
                        )
                        """,
                        (
                            dataset["dataset_id"],
                            dataset["dataset_code"],
                            dataset["dataset_title"],
                            dataset["data_type"],
                            dataset.get("product_type"),
                            dataset["status"],
                            dataset["assignment_confidence"],
                            dataset.get("assignment_issue"),
                            dataset["auto_ingest_allowed"],
                            json.dumps(dataset["attributes"]),
                        ),
                    )
                    for resolution in [entry for entry in identity_resolutions if entry["dataset_id"] == str(dataset["dataset_id"])][-1:]:
                        dataset_identity.record_identity_audit(
                            cursor,
                            dataset_id=str(dataset["dataset_id"]),
                            load_batch_id=load_batch_id,
                            action=str(resolution["action"]),
                            previous_dataset_id=resolution["previous_dataset_id"],
                            details={
                                key: value
                                for key, value in (
                                    ("ambiguous", resolution.get("ambiguous")),
                                    ("candidate_dataset_ids", resolution.get("candidate_dataset_ids")),
                                )
                                if value
                            }
                            or None,
                        )
                    # Lineage: one row per batch -> dataset, so a dataset can carry many
                    # batches and the import itself stays idempotent on retries.
                    cursor.execute(
                        """MERGE INTO load_batch_sources target USING (
                             SELECT %s::text AS load_batch_id, %s::text AS source_load_batch_id,
                                    %s::text AS source_dataset_id, %s::text AS created_by
                           ) source ON (
                             target.load_batch_id = source.load_batch_id
                             AND target.source_load_batch_id = source.source_load_batch_id
                             AND target.source_dataset_id = source.source_dataset_id
                           )
                           WHEN NOT MATCHED THEN INSERT (
                             load_batch_id, source_load_batch_id, source_dataset_id, created_by
                           ) VALUES (
                             source.load_batch_id, source.source_load_batch_id,
                             source.source_dataset_id, source.created_by
                           )""",
                        (load_batch_id, load_batch_id, dataset["dataset_id"], created_by),
                    )
                    for scene in dataset["scenes"]:
                        cursor.execute(
                            "SELECT scene_id,dataset_id,checksum FROM scenes WHERE identity_key = %s FOR UPDATE",
                            (scene["identity_key"],),
                        )
                        identity_row = cursor.fetchone()
                        refreshed_in_place = False
                        if identity_row is not None:
                            stored_checksum = str(identity_row[2] or "")
                            incoming_checksum = str(scene.get("checksum") or "")
                            # A re-import with an unchanged identity but a new COG revision is a
                            # refresh, not a conflict: keep the scene and point it at the new
                            # revision, recording the previous checksum in the audit trail.
                            if stored_checksum and incoming_checksum and stored_checksum != incoming_checksum:
                                refreshed_in_place = _refresh_scene_assets_in_place(
                                    cursor,
                                    scene_id=str(identity_row[0]),
                                    assets=scene["assets"],
                                )
                                dataset_identity.record_scene_content_refresh(
                                    cursor,
                                    scene_id=str(identity_row[0]),
                                    load_batch_id=load_batch_id,
                                    previous_checksum=stored_checksum,
                                    incoming_checksum=incoming_checksum,
                                    refreshed_in_place=refreshed_in_place,
                                )
                                content_refreshes.append(
                                    {
                                        "scene_id": str(identity_row[0]),
                                        "previous_checksum": stored_checksum,
                                        "checksum": incoming_checksum,
                                        "refreshed_in_place": refreshed_in_place,
                                    }
                                )
                                if not refreshed_in_place:
                                    logger.warning(
                                        "scene content refresh fell back to the multi-asset merge "
                                        "(scene_id=%s, assets=%d)",
                                        identity_row[0],
                                        len(scene["assets"]),
                                    )
                        cursor.execute(
                            """
                            MERGE INTO scenes target USING (
                              SELECT %s::text AS scene_id, %s::text AS dataset_id,
                                     %s::text AS scene_key, %s::text AS identity_key,
                                     %s::text AS source_asset_id, %s::text AS source_uri,
                                     %s::text AS checksum, %s::timestamptz AS acquisition_time,
                                     %s::jsonb AS bbox, %s::text AS crs,
                                     %s::double precision AS resolution_native,
                                     %s::text AS resolution_unit,
                                     %s::double precision AS resolution_m,
                                     %s::text AS suggested_grid_type,
                                     %s::jsonb AS attributes
                            ) source ON (target.identity_key = source.identity_key)
                            WHEN MATCHED THEN UPDATE SET
                              source_asset_id = source.source_asset_id, source_uri = source.source_uri,
                              checksum = source.checksum, acquisition_time = source.acquisition_time,
                              bbox = source.bbox, crs = source.crs,
                              resolution_native = source.resolution_native,
                              resolution_unit = source.resolution_unit,
                              resolution_m = source.resolution_m,
                              suggested_grid_type = source.suggested_grid_type,
                              attributes = target.attributes || source.attributes, updated_at = now()
                            WHEN NOT MATCHED THEN INSERT (
                              scene_id,dataset_id,scene_key,identity_key,source_asset_id,source_uri,
                              checksum,acquisition_time,bbox,crs,resolution_native,resolution_unit,
                              resolution_m,suggested_grid_type,status,attributes
                            ) VALUES (
                              source.scene_id,source.dataset_id,source.scene_key,source.identity_key,
                              source.source_asset_id,source.source_uri,source.checksum,
                              source.acquisition_time,source.bbox,source.crs,source.resolution_native,
                              source.resolution_unit,source.resolution_m,source.suggested_grid_type,
                              'loaded',source.attributes
                            )
                            """,
                            (
                                scene["scene_id"],
                                dataset["dataset_id"],
                                scene["scene_key"],
                                scene["identity_key"],
                                scene["source_asset_id"],
                                scene["source_uri"],
                                scene.get("checksum"),
                                scene.get("acquisition_time"),
                                json.dumps(scene.get("bbox")),
                                scene.get("crs"),
                                scene.get("resolution_native"),
                                scene.get("resolution_unit"),
                                scene.get("resolution_m"),
                                scene.get("suggested_grid_type"),
                                json.dumps(scene["attributes"]),
                            ),
                        )
                        cursor.execute(
                            "SELECT scene_id,dataset_id FROM scenes WHERE identity_key = %s FOR UPDATE",
                            (scene["identity_key"],),
                        )
                        persisted = cursor.fetchone()
                        if persisted is None:
                            raise RuntimeError("scene merge returned no identity row")
                        persisted_scene_id, persisted_dataset_id = str(persisted[0]), str(persisted[1])
                        if persisted_dataset_id != dataset["dataset_id"]:
                            raise ValueError(
                                f"scene identity already belongs to dataset {persisted_dataset_id}: {scene['scene_key']}"
                            )
                        for asset in scene["assets"]:
                            if refreshed_in_place and _is_single_data_asset(asset):
                                # The asset row (and its bands, hence every band_unit_id
                                # referenced by earlier partitions/ingest runs) is kept;
                                # only the revision fields move forward.
                                continue
                            cursor.execute(
                                """
                                MERGE INTO scene_assets target USING (
                                  SELECT %s::text AS scene_id, %s::text AS asset_id,
                                         %s::text AS source_uri, %s::text AS cog_uri,
                                         %s::text AS asset_role, %s::text AS source_kind,
                                         %s::text AS source_format, %s::text AS checksum,
                                         %s::timestamptz AS acquisition_time, %s::jsonb AS bbox,
                                         %s::text AS crs, %s::jsonb AS attributes
                                ) source ON (target.scene_id = source.scene_id AND target.asset_id = source.asset_id)
                                WHEN MATCHED THEN UPDATE SET
                                  source_uri = source.source_uri, cog_uri = source.cog_uri,
                                  asset_role = source.asset_role, source_kind = source.source_kind,
                                  source_format = source.source_format, checksum = source.checksum,
                                  acquisition_time = source.acquisition_time, bbox = source.bbox,
                                  crs = source.crs, attributes = target.attributes || source.attributes,
                                  updated_at = now()
                                WHEN NOT MATCHED THEN INSERT (
                                  scene_id,asset_id,source_uri,cog_uri,asset_role,source_kind,
                                  source_format,checksum,acquisition_time,bbox,crs,attributes
                                ) VALUES (
                                  source.scene_id,source.asset_id,source.source_uri,source.cog_uri,
                                  source.asset_role,source.source_kind,source.source_format,source.checksum,
                                  source.acquisition_time,source.bbox,source.crs,source.attributes
                                )
                                """,
                                (
                                    persisted_scene_id, asset["asset_id"], asset["source_uri"], asset.get("cog_uri"),
                                    asset["asset_role"], asset["source_kind"], asset["source_format"], asset.get("checksum"),
                                    asset.get("acquisition_time"), json.dumps(asset.get("bbox")), asset.get("crs"),
                                    json.dumps(asset["attributes"]),
                                ),
                            )
                            for band in asset["bands"]:
                                cursor.execute(
                                    """
                                    MERGE INTO scene_bands target USING (
                                      SELECT %s::text AS scene_id, %s::text AS asset_id,
                                             %s::text AS band_unit_id, %s::text AS band_code, %s::text AS band_name,
                                             %s::text AS band_type, %s::text AS unit,
                                             %s::int AS display_order, %s::jsonb AS attributes
                                    ) source ON (
                                      target.scene_id = source.scene_id AND target.asset_id = source.asset_id
                                      AND target.band_code = source.band_code
                                    )
                                    WHEN MATCHED THEN UPDATE SET
                                      band_unit_id = source.band_unit_id,
                                      band_name = source.band_name, band_type = source.band_type,
                                      unit = source.unit, display_order = source.display_order,
                                      attributes = target.attributes || source.attributes
                                    WHEN NOT MATCHED THEN INSERT (
                                      scene_id,asset_id,band_unit_id,band_code,band_name,band_type,unit,display_order,attributes
                                    ) VALUES (
                                      source.scene_id,source.asset_id,source.band_unit_id,source.band_code,source.band_name,
                                      source.band_type,source.unit,source.display_order,source.attributes
                                    )
                                    """,
                                    (
                                        persisted_scene_id, asset["asset_id"],
                                        _band_unit_id(persisted_scene_id, asset["asset_id"], band["band_code"]),
                                        band["band_code"], band["band_name"],
                                        band["band_type"], band.get("unit"), band["display_order"], json.dumps(band["attributes"]),
                                    ),
                                )
                        cursor.execute(
                            """
                            MERGE INTO load_batch_scenes target USING (
                              SELECT %s::text AS load_batch_id, %s::text AS scene_id,
                                     %s::text AS source_asset_id, %s::text AS source_uri,
                                     %s::text AS checksum, %s::jsonb AS attributes
                            ) source ON (
                              target.load_batch_id = source.load_batch_id AND target.scene_id = source.scene_id
                            )
                            WHEN MATCHED THEN UPDATE SET
                              source_asset_id = source.source_asset_id, source_uri = source.source_uri,
                              checksum = source.checksum, load_status = 'succeeded', error_message = NULL,
                              attributes = target.attributes || source.attributes, updated_at = now()
                            WHEN NOT MATCHED THEN INSERT (
                              load_batch_id,scene_id,source_asset_id,source_uri,checksum,load_status,attributes
                            ) VALUES (
                              source.load_batch_id,source.scene_id,source.source_asset_id,
                              source.source_uri,source.checksum,'succeeded',source.attributes
                            )
                            """,
                            (
                                load_batch_id,
                                persisted_scene_id,
                                scene["source_asset_id"],
                                scene["source_uri"],
                                scene.get("checksum"),
                                json.dumps({"schema_import": True}),
                            ),
                        )
                        scene_count += 1
                cursor.execute(
                    "UPDATE load_batches SET status = 'succeeded', updated_at = now() WHERE load_batch_id = %s",
                    (load_batch_id,),
                )
            connection.commit()
        return {
            "load_batch_id": load_batch_id,
            "status": "succeeded",
            "dataset_count": len(datasets),
            "scene_count": scene_count,
            "dataset_identity": {
                "mode": dataset_identity.identity_mode(),
                "resolutions": identity_resolutions,
            },
            "content_refreshes": content_refreshes,
        }

    @contextmanager
    def _connection(self) -> Iterator[Any]:
        if self.connection_factory is not None:
            connection = self.connection_factory()
            if hasattr(connection, "__enter__"):
                with connection as borrowed:
                    yield borrowed
                return
            try:
                yield connection
            finally:
                close = getattr(connection, "close", None)
                if close is not None:
                    close()
            return
        if not self.dsn:
            raise RuntimeError("OpenGauss DSN is required")
        from cube_web.services.db_pool import _PostgresPool

        with _PostgresPool.for_dsn(self.dsn).connection() as connection:
            yield connection

    def list_load_batches(
        self,
        *,
        status: str | None = None,
        data_type: str | None = None,
        keyword: str | None = None,
        dataset_id: str | None = None,
        page: int = 1,
        page_size: int = 20,
        limit: int | None = None,
    ) -> dict[str, Any]:
        if limit is not None:
            page = 1
            page_size = limit
        page = max(1, int(page))
        page_size = max(1, min(int(page_size), 500))

        pending_condition = (
            "EXISTS (SELECT 1 FROM load_batch_scenes pending_lbs "
            "JOIN scene_bands pending_band ON pending_band.scene_id=pending_lbs.scene_id "
            "JOIN scenes pending_scene ON pending_scene.scene_id=pending_band.scene_id "
            "JOIN datasets pending_dataset ON pending_dataset.dataset_id=pending_scene.dataset_id "
            "JOIN scene_assets pending_asset ON pending_asset.scene_id=pending_band.scene_id "
            "AND pending_asset.asset_id=pending_band.asset_id AND pending_asset.asset_role='data' "
            "WHERE pending_lbs.load_batch_id=lb.load_batch_id "
            "AND COALESCE(pending_dataset.status, '') <> 'archived' "
            "AND COALESCE(pending_scene.status, '') <> 'archived' "
            "AND ("
            "COALESCE(lb.source_type, 'subsystem_import') <> 'dataset_reload' "
            "OR NOT EXISTS ("
            "SELECT 1 FROM jsonb_array_elements(COALESCE(lb.attributes->'reload_selection'->'datasets','[]'::jsonb)) selected_dataset "
            "WHERE selected_dataset->>'dataset_id'=pending_scene.dataset_id) "
            "OR EXISTS ("
            "SELECT 1 FROM jsonb_array_elements(COALESCE(lb.attributes->'reload_selection'->'datasets','[]'::jsonb)) selected_dataset "
            "WHERE selected_dataset->>'dataset_id'=pending_scene.dataset_id "
            "AND EXISTS ("
            "SELECT 1 FROM jsonb_array_elements_text(COALESCE(selected_dataset->'band_unit_ids','[]'::jsonb)) selected_band(band_unit_id) "
            "WHERE selected_band.band_unit_id=pending_band.band_unit_id))) "
            "AND ("
            "(COALESCE(lb.source_type, 'subsystem_import') = 'dataset_reload' "
            "AND EXISTS ("
            "SELECT 1 FROM jsonb_array_elements(COALESCE(lb.attributes->'reload_selection'->'datasets','[]'::jsonb)) selected_dataset "
            "CROSS JOIN LATERAL jsonb_array_elements_text(COALESCE(selected_dataset->'band_unit_ids','[]'::jsonb)) selected_band(band_unit_id) "
            "WHERE selected_dataset->>'dataset_id'=pending_scene.dataset_id "
            "AND selected_band.band_unit_id=pending_band.band_unit_id "
            "AND NOT EXISTS ("
            "SELECT 1 FROM partition_data_unit_grid_status done_grid "
            "WHERE done_grid.band_unit_id=pending_band.band_unit_id "
            "AND done_grid.grid_type=COALESCE(selected_dataset->'partition'->>'grid_type', '') "
            "AND done_grid.grid_level=COALESCE(NULLIF(selected_dataset->'partition'->>'requested_grid_level', '')::int, 0) "
            "AND done_grid.ingest_status='completed'))) "
            "OR (COALESCE(lb.source_type, 'subsystem_import') <> 'dataset_reload' "
            "AND NOT EXISTS ("
            "SELECT 1 FROM partition_data_unit_grid_status done_grid "
            "WHERE done_grid.band_unit_id=pending_band.band_unit_id AND done_grid.ingest_status='completed'))"
            "))"
        )

        def build_where(*, include_dataset: bool) -> tuple[list[str], list[Any]]:
            where: list[str] = []
            params: list[Any] = []
            if status:
                where.append("lb.status = %s")
                params.append(status)
            else:
                where.append("lb.status NOT IN ('succeeded', 'archived')")
            if data_type:
                where.append(
                    "EXISTS (SELECT 1 FROM load_batch_scenes typed_lbs "
                    "JOIN scenes typed_scene ON typed_scene.scene_id = typed_lbs.scene_id "
                    "JOIN datasets typed_dataset ON typed_dataset.dataset_id = typed_scene.dataset_id "
                    "WHERE typed_lbs.load_batch_id = lb.load_batch_id "
                    "AND COALESCE(typed_dataset.status, '') <> 'archived' "
                    "AND COALESCE(typed_scene.status, '') <> 'archived' "
                    "AND typed_dataset.data_type = %s)"
                )
                params.append(data_type)
            if keyword:
                where.append("(lb.load_batch_id ILIKE %s OR lb.batch_name ILIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%"])
            where.append(pending_condition)
            if include_dataset and dataset_id:
                where.append(
                    "EXISTS (SELECT 1 FROM load_batch_scenes dataset_lbs "
                    "JOIN scenes dataset_scene ON dataset_scene.scene_id = dataset_lbs.scene_id "
                    "WHERE dataset_lbs.load_batch_id = lb.load_batch_id "
                    "AND dataset_scene.dataset_id = %s)"
                )
                params.append(dataset_id)
            return where, params

        where, params = build_where(include_dataset=True)
        sql = """
            SELECT lb.*, count(DISTINCT s.dataset_id) AS dataset_count,
                   count(lbs.scene_id) AS scene_count
            FROM load_batches lb
            LEFT JOIN load_batch_scenes lbs ON lbs.load_batch_id = lb.load_batch_id
            LEFT JOIN scenes s ON s.scene_id = lbs.scene_id
        """
        sql += " WHERE " + " AND ".join(where)
        sql += " GROUP BY lb.load_batch_id ORDER BY lb.created_at DESC, lb.load_batch_id DESC LIMIT %s OFFSET %s"
        rows = self._read(sql, (*params, page_size, (page - 1) * page_size))

        count_where, count_params = build_where(include_dataset=True)
        count_rows = self._read(
            "SELECT COUNT(*) AS total FROM load_batches lb WHERE " + " AND ".join(count_where),
            tuple(count_params),
        )
        total = int((count_rows[0] if count_rows else {}).get("total") or 0)

        option_where, option_params = build_where(include_dataset=False)
        dataset_options = self._read(
            "SELECT DISTINCT d.dataset_id, d.dataset_code, d.dataset_title "
            "FROM load_batches lb "
            "JOIN load_batch_scenes lbs ON lbs.load_batch_id = lb.load_batch_id "
            "JOIN scenes s ON s.scene_id = lbs.scene_id "
            "JOIN datasets d ON d.dataset_id = s.dataset_id "
            "WHERE " + " AND ".join(option_where) + " "
            "AND COALESCE(d.status, '') <> 'archived' "
            "AND COALESCE(s.status, '') <> 'archived' "
            "ORDER BY d.dataset_code NULLS LAST, d.dataset_id",
            tuple(option_params),
        )
        return {
            "items": rows,
            "load_batches": rows,
            "total": total,
            "page": page,
            "page_size": page_size,
            "dataset_options": dataset_options,
        }

    def archive_load_batch(self, load_batch_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE load_batches
                    SET status = 'archived',
                        updated_at = now()
                    WHERE load_batch_id = %s
                    RETURNING *
                    """,
                    (load_batch_id,),
                )
                row = cursor.fetchone()
                archived = None
                if row is not None:
                    columns = [column[0] for column in cursor.description or []]
                    archived = dict(zip(columns, row))
            connection.commit()
        return archived

    def get_load_batch(self, load_batch_id: str) -> dict[str, Any] | None:
        rows = self._read(
            """
            SELECT lb.*, count(DISTINCT s.dataset_id) AS dataset_count,
                   count(lbs.scene_id) AS scene_count
            FROM load_batches lb
            LEFT JOIN load_batch_scenes lbs ON lbs.load_batch_id = lb.load_batch_id
            LEFT JOIN scenes s ON s.scene_id = lbs.scene_id
            WHERE lb.load_batch_id = %s
            GROUP BY lb.load_batch_id
            """,
            (load_batch_id,),
        )
        if not rows:
            return None
        row = rows[0]
        if str(row.get("status") or "") == "archived":
            return None
        return row

    def list_load_batch_scenes(
        self,
        load_batch_id: str,
        *,
        status: str | None = None,
        data_type: str | None = None,
        dataset_id: str | None = None,
    ) -> list[dict[str, Any]]:
        batch_rows = self._read(
            "SELECT status FROM load_batches WHERE load_batch_id = %s",
            (load_batch_id,),
        )
        if batch_rows and str(batch_rows[0].get("status") or "") == "archived":
            return []
        where = ["lbs.load_batch_id = %s"]
        params: list[Any] = [load_batch_id]
        if status:
            where.append("lbs.load_status = %s")
            params.append(status)
        if data_type:
            where.append("d.data_type = %s")
            params.append(data_type)
        if dataset_id:
            where.append("d.dataset_id = %s")
            params.append(dataset_id)
        scenes = self._read(
            """
            SELECT s.*, d.dataset_code, d.dataset_title, d.data_type, d.product_type,
                   lbs.load_batch_id, lbs.load_status, lbs.error_message AS load_error,
                   lbs.attributes AS load_attributes
            FROM load_batch_scenes lbs
            JOIN scenes s ON s.scene_id = lbs.scene_id
            JOIN datasets d ON d.dataset_id = s.dataset_id
            WHERE """
            + " AND ".join(where)
            + " ORDER BY d.dataset_code, s.acquisition_time, s.scene_id",
            tuple(params),
        )
        scene_ids = [str(scene["scene_id"]) for scene in scenes]
        band_rows = self._read(
            "SELECT b.scene_id,b.asset_id,b.band_unit_id,b.band_code,b.band_name,b.band_type,b.unit,b.display_order,b.attributes "
            "FROM scene_bands b JOIN scene_assets a ON a.scene_id=b.scene_id AND a.asset_id=b.asset_id "
            "WHERE b.scene_id = ANY(%s::text[]) AND a.asset_role='data' "
            "ORDER BY b.scene_id,b.display_order,b.band_code",
            (scene_ids,),
        ) if scene_ids else []
        bands_by_scene: dict[str, list[dict[str, Any]]] = {}
        for band in band_rows:
            bands_by_scene.setdefault(str(band["scene_id"]), []).append(band)
        band_unit_ids = [str(row["band_unit_id"]) for row in band_rows if row.get("band_unit_id")]
        grid_status_rows = self._read(
            "SELECT band_unit_id,grid_type,grid_level,partition_status,quality_status,ingest_status,"
            "partition_run_id,output_version,error_message,attempt_no FROM partition_data_unit_grid_status "
            "WHERE band_unit_id=ANY(%s::text[]) ORDER BY band_unit_id,grid_type,grid_level",
            (band_unit_ids,),
        ) if band_unit_ids else []
        statuses_by_band: dict[str, list[dict[str, Any]]] = {}
        for status in grid_status_rows:
            statuses_by_band.setdefault(str(status["band_unit_id"]), []).append(status)
        for scene in scenes:
            scene_bands = bands_by_scene.get(str(scene["scene_id"]), [])
            for band in scene_bands:
                band["grid_statuses"] = statuses_by_band.get(str(band.get("band_unit_id")), [])
            scene["bands"] = scene_bands
        return scenes

    def list_carbon_preview_sources(
        self,
        source_batch_ids: tuple[str, ...],
        scene_ids: tuple[str, ...],
    ) -> list[dict[str, Any]]:
        return self._read(
            """
            SELECT lbs.load_batch_id,lbs.scene_id,lbs.source_uri,d.product_type
            FROM load_batch_scenes lbs
            JOIN scenes s ON s.scene_id=lbs.scene_id
            JOIN datasets d ON d.dataset_id=s.dataset_id
            WHERE lbs.load_batch_id=ANY(%s::text[])
              AND lbs.scene_id=ANY(%s::text[])
              AND lbs.load_status IN ('succeeded','duplicate')
              AND d.data_type='carbon'
            ORDER BY lbs.load_batch_id,lbs.scene_id
            """,
            (list(source_batch_ids), list(scene_ids)),
        )

    def materialize_partition_datasets(self, request: ScenePartitionRunRequest) -> tuple[DatasetInput, ...]:
        selected_scene_ids = [scene_id for item in request.datasets for scene_id in item.scene_ids]
        batch_rows = self._read(
            "SELECT load_batch_id,attributes FROM load_batches WHERE load_batch_id = ANY(%s::text[]) ORDER BY load_batch_id",
            (list(request.source_batch_ids),),
        )
        known_batches = {str(row["load_batch_id"]) for row in batch_rows}
        missing_batches = sorted(set(request.source_batch_ids) - known_batches)
        if missing_batches:
            raise ValueError(f"source load batches not found: {missing_batches}")
        reload_band_unit_ids_by_batch: dict[tuple[str, str], set[str]] = {}
        for row in batch_rows:
            batch_id = str(row["load_batch_id"])
            for selection in request.datasets:
                selected_band_unit_ids = reload_selection_band_unit_ids(
                    row.get("attributes"),
                    str(selection.dataset_id),
                )
                if selected_band_unit_ids is not None:
                    reload_band_unit_ids_by_batch[(batch_id, str(selection.dataset_id))] = selected_band_unit_ids
        for selection in request.datasets:
            selection_batch_id = selection.source_batch_id or (
                request.source_batch_ids[0] if len(request.source_batch_ids) == 1 else None
            )
            reload_band_unit_ids = reload_band_unit_ids_by_batch.get(
                (str(selection_batch_id or ""), str(selection.dataset_id)),
            )
            if reload_band_unit_ids is None:
                continue
            disallowed_band_units = set(selection.band_unit_ids or ()) - reload_band_unit_ids
            if disallowed_band_units:
                raise ValueError(
                    "band units are not part of the selected dataset reload batch: "
                    + ", ".join(sorted(disallowed_band_units))
                )
        rows = self._read(
            """
            SELECT s.*, d.dataset_code, d.dataset_title, d.data_type, d.product_type,
                   d.attributes AS dataset_attributes, lbs.load_batch_id
            FROM scenes s
            JOIN datasets d ON d.dataset_id = s.dataset_id
            JOIN load_batch_scenes lbs ON lbs.scene_id = s.scene_id
            WHERE s.scene_id = ANY(%s::text[])
              AND lbs.load_batch_id = ANY(%s::text[])
              AND lbs.load_status IN ('succeeded','duplicate')
            ORDER BY d.dataset_id, s.scene_id, lbs.load_batch_id
            """,
            (selected_scene_ids, list(request.source_batch_ids)),
        )
        by_scene: dict[str, dict[str, Any]] = {}
        batches_by_scene: dict[str, set[str]] = {}
        for row in rows:
            scene_id = str(row["scene_id"])
            by_scene.setdefault(scene_id, row)
            batches_by_scene.setdefault(scene_id, set()).add(str(row["load_batch_id"]))
        missing = sorted(set(selected_scene_ids) - set(by_scene))
        if missing:
            raise ValueError(f"scenes are not eligible in source_batch_ids: {missing}")
        used_batches = {batch_id for values in batches_by_scene.values() for batch_id in values}
        unused_batches = sorted(set(request.source_batch_ids) - used_batches)
        if unused_batches:
            raise ValueError(f"source load batches contain no selected eligible scenes: {unused_batches}")
        asset_rows = self._read(
            "SELECT * FROM scene_assets WHERE scene_id = ANY(%s::text[]) AND asset_role = 'data' ORDER BY scene_id, asset_id",
            (selected_scene_ids,),
        )
        band_rows = self._read(
            "SELECT b.* FROM scene_bands b "
            "JOIN scene_assets a ON a.scene_id=b.scene_id AND a.asset_id=b.asset_id "
            "WHERE b.scene_id = ANY(%s::text[]) AND a.asset_role='data' "
            "ORDER BY b.scene_id, b.asset_id, b.display_order, b.band_code",
            (selected_scene_ids,),
        )
        assets_by_scene: dict[str, list[dict[str, Any]]] = {}
        bands_by_scene: dict[str, list[dict[str, Any]]] = {}
        for asset in asset_rows:
            assets_by_scene.setdefault(str(asset["scene_id"]), []).append(asset)
        for band in band_rows:
            bands_by_scene.setdefault(str(band["scene_id"]), []).append(band)

        materialized: list[DatasetInput] = []
        for selection in request.datasets:
            selection_batch_id = selection.source_batch_id or (
                request.source_batch_ids[0] if len(request.source_batch_ids) == 1 else None
            )
            scene_rows = [by_scene[scene_id] for scene_id in selection.scene_ids]
            if selection_batch_id:
                unavailable = [scene_id for scene_id in selection.scene_ids if selection_batch_id not in batches_by_scene[scene_id]]
                if unavailable:
                    raise ValueError(
                        f"scenes are not eligible in source_batch_id={selection_batch_id}: {unavailable}"
                    )
            mismatched = [row["scene_id"] for row in scene_rows if str(row["dataset_id"]) != selection.dataset_id]
            if mismatched:
                raise ValueError(f"scenes do not belong to dataset {selection.dataset_id}: {mismatched}")
            assets: list[SourceAssetInput] = []
            bands: list[BandInput] = []
            selected_band_units = set(selection.band_unit_ids or ())
            reload_band_unit_ids = reload_band_unit_ids_by_batch.get(
                (str(selection_batch_id or ""), str(selection.dataset_id)),
            )
            if reload_band_unit_ids is not None:
                selected_band_units = selected_band_units or set(reload_band_unit_ids)
            if selected_band_units:
                available_band_units = {
                    str(item.get("band_unit_id") or "")
                    for scene_id in selection.scene_ids
                    for item in bands_by_scene.get(scene_id, [])
                }
                missing_band_units = sorted(selected_band_units - available_band_units)
                if missing_band_units:
                    raise ValueError(f"band units do not belong to selected scenes: {missing_band_units}")
            selected_for_grid = selected_band_units or {
                str(item.get("band_unit_id") or "")
                for scene_id in selection.scene_ids
                for item in bands_by_scene.get(scene_id, [])
                if item.get("band_unit_id")
            }
            if selected_for_grid:
                ingested_rows = self._read(
                    "SELECT DISTINCT g.band_unit_id,g.grid_type,g.grid_level "
                    "FROM partition_data_unit_grid_status g "
                    "WHERE g.band_unit_id=ANY(%s::text[]) "
                    "AND g.grid_type=%s AND g.grid_level=%s "
                    "AND g.partition_status='completed' "
                    "AND g.ingest_status IN ('queued','running','completed') "
                    "ORDER BY g.band_unit_id,g.grid_type,g.grid_level",
                    (
                        sorted(selected_for_grid),
                        selection.partition.grid_type,
                        selection.partition.requested_grid_level,
                    ),
                )
                if ingested_rows:
                    labels = [
                        f"{row['band_unit_id']}({row['grid_type']}/L{row['grid_level']})"
                        for row in ingested_rows
                    ]
                    raise ValueError(
                        "band units already partitioned and ingested: "
                        + ", ".join(labels)
                    )
            for row in scene_rows:
                scene_id = str(row["scene_id"])
                selected_band_rows = [
                    item for item in bands_by_scene.get(scene_id, [])
                    if not selected_band_units or str(item.get("band_unit_id") or "") in selected_band_units
                ]
                selected_asset_ids = {str(item["asset_id"]) for item in selected_band_rows}
                scene_assets, scene_bands = _scene_inputs(
                    row,
                    [item for item in assets_by_scene.get(scene_id, []) if str(item["asset_id"]) in selected_asset_ids],
                    selected_band_rows,
                    {selection_batch_id} if selection_batch_id else batches_by_scene[scene_id],
                )
                assets.extend(scene_assets)
                bands.extend(scene_bands)
            first = scene_rows[0]
            materialized.append(
                DatasetInput(
                    selection_id=selection.selection_id,
                    dataset_id=selection.dataset_id,
                    dataset_code=str(first["dataset_code"]),
                    dataset_title=str(first["dataset_title"]),
                    data_type=str(first["data_type"]),
                    product_type=first.get("product_type"),
                    assets=tuple(assets),
                    bands=tuple(bands),
                    attributes={
                        **_json_object(first.get("dataset_attributes")),
                        "source_load_batch_id": selection_batch_id,
                    },
                    partition=selection.partition,
                )
            )
        return tuple(materialized)

    def create_partition_run(
        self,
        request: ScenePartitionRunRequest,
        *,
        requested_by: str = "system",
        dispatch_initial_only: bool = False,
    ) -> dict[str, Any]:
        """Create a partition record or append an attempt to its open record.

        One submission target (data selection + grid) owns at most one open
        record. Re-submitting the same target before ingest reopens that record
        and records a new submission instead of creating a sibling run that would
        take over the single current grid-status row.
        """
        fingerprint = sha256(request.model_dump_json().encode("utf-8")).hexdigest()
        parameters, merge_key = self._resolve_partition_submission(request)
        claim = {
            "claim_token": uuid4().hex,
            "claim_expires_at": (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat(),
        }

        def attempt() -> dict[str, Any]:
            return self._create_or_merge_partition_run(
                request,
                parameters=parameters,
                merge_key=merge_key,
                fingerprint=fingerprint,
                claim=claim,
                requested_by=requested_by,
                dispatch_initial_only=dispatch_initial_only,
            )

        try:
            return attempt()
        except UniqueViolation:
            # The open-record index rejected a concurrent first submission. By the
            # time the index reports the conflict the winner has committed, so one
            # retry resolves into a merge or an explicit in-progress conflict.
            return attempt()

    def _create_or_merge_partition_run(
        self,
        request: ScenePartitionRunRequest,
        *,
        parameters: dict[str, Any],
        merge_key: str,
        fingerprint: str,
        claim: dict[str, str],
        requested_by: str,
        dispatch_initial_only: bool = False,
    ) -> dict[str, Any]:
        run_id = request.partition_run_id
        merged = False
        new_submission = False
        with self._connection() as connection:
            with connection.cursor() as cursor:
                existing = self._lock_partition_run(cursor, run_id)
                if existing is not None:
                    attributes = _json_object(existing.get("attributes"))
                    if attributes.get("request_fingerprint") != fingerprint:
                        raise ValueError(f"partition_run_id belongs to a different request: {run_id}")
                    if (
                        attributes.get("durable_admission") is True and not attributes.get("task_id")
                        and existing.get("merge_state") == "closed"
                    ):
                        raise PartitionRunDurableMergeUnavailable("This unbound request ID was superseded; use the current request ID")
                    created = attributes.get("claim_token") == claim["claim_token"]
                    if not created:
                        cursor.execute(
                            """
                            UPDATE partition_runs
                            SET status = 'pending', error_message = NULL,
                                completed_at = NULL, attributes = attributes || %s::jsonb
                            WHERE partition_run_id = %s AND (attributes ->> 'task_id') IS NULL
                              AND (merge_state = 'open' OR (attributes ->> 'durable_admission') IS DISTINCT FROM 'true')
                              AND (
                                status = 'failed'
                                OR (
                                  status = 'pending' AND COALESCE(
                                    NULLIF(attributes ->> 'claim_expires_at','')::timestamptz,
                                    created_at + interval '60 seconds'
                                  ) < now()
                                )
                              )
                            RETURNING *
                            """,
                            (json.dumps(claim), run_id),
                        )
                        reclaimed = _one(cursor)
                        if reclaimed is None:
                            connection.commit()
                            return {
                                **existing,
                                "created": False,
                                "merged": False,
                                "attempt_no": max(1, int(existing.get("submission_count") or 0)),
                            }
                        existing = reclaimed
                    run = existing
                else:
                    open_run = self._lock_open_partition_run(cursor, merge_key)
                    if open_run is not None:
                        open_run_id = str(open_run["partition_run_id"])
                        if self._partition_run_has_ingest(cursor, open_run_id):
                            # Ingest seals a record: a later submission opens a new
                            # record instead of changing an already-consumed output.
                            cursor.execute(
                                "UPDATE partition_runs SET merge_state='closed' "
                                "WHERE partition_run_id=%s",
                                (open_run_id,),
                            )
                            open_run = None
                        elif str(open_run["status"]) not in _TERMINAL_PARTITION_RUN_STATUSES:
                            connection.commit()
                            raise PartitionRunInProgressError(open_run_id, str(open_run["status"]))
                    if dispatch_initial_only and open_run is not None:
                        prior = _json_object(open_run.get("attributes"))
                        if (
                            open_run.get("status") == "failed" and prior.get("durable_admission") is True
                            and not prior.get("task_id")
                        ):
                            cursor.execute(
                                """
                                SELECT 1 FROM partition_job_attempts WHERE batch_id = %s
                                  AND payload ->> '_durable_dispatch' = 'true' LIMIT 1
                                """,
                                (open_run_id,),
                            )
                            if cursor.fetchone() is None:
                                # The open target's row is locked. Retire only
                                # the failed stub; its late binding is fenced.
                                cursor.execute(
                                    "UPDATE partition_runs SET merge_state='closed' WHERE partition_run_id=%s",
                                    (open_run_id,),
                                )
                                open_run = None
                        if open_run is not None:
                            raise PartitionRunDurableMergeUnavailable(
                                "A repeat submission for this target is not enabled in durable dispatch mode"
                            )
                    if open_run is not None:
                        merged = True
                        run_id = str(open_run["partition_run_id"])
                        cursor.execute(
                            """
                            UPDATE partition_runs
                            SET status='pending', error_message=NULL, completed_at=NULL, started_at=NULL,
                                last_submitted_at=now(), submission_count=submission_count+1,
                                attributes = attributes - 'task_id' - 'retry_source_task_id'
                            WHERE partition_run_id=%s
                            RETURNING *
                            """,
                            (run_id,),
                        )
                        run = _one(cursor)
                        if run is None:
                            raise RuntimeError("merged partition run disappeared")
                        # The previous attempt's rows are history: its quality runs and
                        # output version stay queryable through the submission history,
                        # while the record's live grid state is rebuilt for the new
                        # attempt. The level may differ, so drop the record's current
                        # rows instead of resetting only the matching ones. Do not mark
                        # the old output 'superseded': a delayed quality outbox event
                        # for it would then retry forever.
                        cursor.execute("DELETE FROM partition_run_scenes WHERE partition_run_id=%s", (run_id,))
                        cursor.execute("DELETE FROM partition_data_unit_grid_status WHERE partition_run_id=%s", (run_id,))
                        new_submission = True
                    else:
                        cursor.execute(
                            """
                            INSERT INTO partition_runs (
                              partition_run_id,status,source_load_batch_ids,attributes,
                              merge_key,merge_state,last_submitted_at,submission_count
                            ) VALUES (%s,'pending',%s::jsonb,%s::jsonb,%s,'open',now(),1)
                            RETURNING *
                            """,
                            (
                                run_id,
                                json.dumps(list(request.source_batch_ids)),
                                json.dumps({
                                    "contract": "scene-domain-v1", "request_fingerprint": fingerprint,
                                    **({"durable_admission": True} if dispatch_initial_only else {}), **claim,
                                }),
                                merge_key,
                            ),
                        )
                        run = _one(cursor)
                        if run is None:
                            raise RuntimeError("partition run insert returned no row")
                        new_submission = True
                attempt_no = max(1, int(run.get("submission_count") or 1))
                if new_submission:
                    previous = self._latest_submission_parameters(cursor, run_id)
                    cursor.execute(
                        """
                        INSERT INTO partition_run_submissions (
                          submission_id,partition_run_id,attempt_no,requested_run_id,requested_by,
                          request_fingerprint,parameters,changes,status
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,'queued')
                        """,
                        (
                            f"partition-submission-{uuid4().hex[:16]}",
                            run_id,
                            attempt_no,
                            request.partition_run_id,
                            requested_by,
                            fingerprint,
                            json.dumps(parameters),
                            json.dumps(_partition_submission_changes(previous, parameters)),
                        ),
                    )
                self._write_partition_run_rows(cursor, request, run_id)
            connection.commit()
        return {**run, "partition_run_id": run_id, "created": True, "merged": merged, "attempt_no": attempt_no}

    @staticmethod
    def _lock_partition_run(cursor: Any, partition_run_id: str) -> dict[str, Any] | None:
        cursor.execute("SELECT * FROM partition_runs WHERE partition_run_id = %s FOR UPDATE", (partition_run_id,))
        return _one(cursor)

    @staticmethod
    def _lock_open_partition_run(cursor: Any, merge_key: str) -> dict[str, Any] | None:
        cursor.execute(
            "SELECT * FROM partition_runs WHERE merge_key = %s AND merge_state = 'open' "
            "ORDER BY created_at DESC, partition_run_id DESC LIMIT 1 FOR UPDATE",
            (merge_key,),
        )
        return _one(cursor)

    @staticmethod
    def _partition_run_has_ingest(cursor: Any, partition_run_id: str) -> bool:
        cursor.execute("SELECT 1 FROM ingest_runs WHERE partition_run_id = %s LIMIT 1", (partition_run_id,))
        return cursor.fetchone() is not None

    @staticmethod
    def _latest_submission_parameters(cursor: Any, partition_run_id: str) -> dict[str, Any] | None:
        cursor.execute(
            "SELECT parameters FROM partition_run_submissions WHERE partition_run_id = %s "
            "ORDER BY attempt_no DESC LIMIT 1",
            (partition_run_id,),
        )
        row = _one(cursor)
        return _json_object(row.get("parameters")) if row is not None else None

    def _resolve_partition_submission(self, request: ScenePartitionRunRequest) -> tuple[dict[str, Any], str]:
        """Resolve a submission into canonical parameters and its record identity.

        The identity is the data selection (scenes, effective bands, asset
        checksums) plus the grid *type*. The grid level, the source load batch
        and the worker container limit stay parameters, so they are recorded as
        differences instead of splitting the record.
        """
        scene_ids = sorted({scene_id for selection in request.datasets for scene_id in selection.scene_ids})
        batch_rows = self._read(
            "SELECT load_batch_id, attributes FROM load_batches "
            "WHERE load_batch_id = ANY(%s::text[]) ORDER BY load_batch_id",
            (list(request.source_batch_ids),),
        )
        known_batches = {str(row["load_batch_id"]) for row in batch_rows}
        missing_batches = sorted(set(request.source_batch_ids) - known_batches)
        if missing_batches:
            raise ValueError(f"source load batches not found: {missing_batches}")
        reload_bands: dict[tuple[str, str], set[str]] = {}
        for row in batch_rows:
            for selection in request.datasets:
                bands = reload_selection_band_unit_ids(row.get("attributes"), str(selection.dataset_id))
                if bands is not None:
                    reload_bands[(str(row["load_batch_id"]), str(selection.dataset_id))] = bands
        band_rows = self._read(
            "SELECT scene_id, band_unit_id, asset_id FROM scene_bands "
            "WHERE scene_id = ANY(%s::text[]) AND band_unit_id IS NOT NULL "
            "ORDER BY scene_id, band_unit_id",
            (scene_ids,),
        )
        bands_by_scene: dict[str, list[dict[str, Any]]] = {}
        for row in band_rows:
            bands_by_scene.setdefault(str(row["scene_id"]), []).append(row)
        asset_rows = self._read(
            "SELECT scene_id, asset_id, checksum FROM scene_assets "
            "WHERE scene_id = ANY(%s::text[]) AND asset_role = 'data' ORDER BY scene_id, asset_id",
            (scene_ids,),
        )
        checksums = {
            (str(row["scene_id"]), str(row["asset_id"])): str(row.get("checksum") or "")
            for row in asset_rows
        }
        link_rows = self._read(
            "SELECT scene_id, load_batch_id FROM load_batch_scenes "
            "WHERE scene_id = ANY(%s::text[]) AND load_batch_id = ANY(%s::text[]) "
            "ORDER BY scene_id, load_batch_id",
            (scene_ids, list(request.source_batch_ids)),
        )
        linked_batches: dict[str, list[str]] = {}
        for row in link_rows:
            linked_batches.setdefault(str(row["scene_id"]), []).append(str(row["load_batch_id"]))

        parameters: list[dict[str, Any]] = []
        content: list[dict[str, Any]] = []
        for selection in request.datasets:
            dataset_id = str(selection.dataset_id)
            explicit = set(selection.band_unit_ids or ())
            selection_batch_id: str | None = None
            content_scenes: list[dict[str, Any]] = []
            for scene_id in selection.scene_ids:
                batches = [
                    batch_id for batch_id in linked_batches.get(scene_id, [])
                    if selection.source_batch_id is None or batch_id == selection.source_batch_id
                ]
                if not batches:
                    raise ValueError(f"scene is not linked to a selected load batch: {scene_id}")
                source_load_batch_id = batches[0]
                selection_batch_id = selection_batch_id or source_load_batch_id
                scene_bands = bands_by_scene.get(scene_id, [])
                scene_band_ids = {str(row["band_unit_id"]) for row in scene_bands}
                reload = reload_bands.get((source_load_batch_id, dataset_id))
                if explicit:
                    effective = explicit & scene_band_ids
                elif reload is not None:
                    effective = reload & scene_band_ids
                else:
                    effective = scene_band_ids
                content_scenes.append({
                    "scene_id": scene_id,
                    "bands": sorted(
                        (
                            {
                                "band_unit_id": str(row["band_unit_id"]),
                                "asset_id": str(row["asset_id"]),
                                "checksum": checksums.get((scene_id, str(row["asset_id"])), ""),
                            }
                            for row in scene_bands
                            if str(row["band_unit_id"]) in effective
                        ),
                        key=lambda band: band["band_unit_id"],
                    ),
                })
            parameters.append({
                "dataset_id": dataset_id,
                "selection_id": selection.selection_id or "",
                "source_batch_id": selection_batch_id or selection.source_batch_id,
                "scene_ids": sorted(selection.scene_ids),
                "band_unit_ids": sorted({
                    band["band_unit_id"] for scene in content_scenes for band in scene["bands"]
                }),
                "grid": selection.partition.model_dump(mode="json", exclude_none=True),
            })
            # selection_id and the source batch stay submission parameters: the
            # record identity is the data selection and the grid only, so the same
            # scenes re-submitted from another load batch still merge.
            content.append({"dataset_id": dataset_id, "scenes": sorted(content_scenes, key=lambda scene: scene["scene_id"])})
        parameters.sort(key=lambda item: (item["dataset_id"], item["selection_id"]))
        content.sort(key=lambda item: (item["dataset_id"], json.dumps(item["scenes"], ensure_ascii=True, sort_keys=True)))
        identity = [
            {
                "dataset_id": item["dataset_id"],
                "scene_ids": item["scene_ids"],
                "band_unit_ids": item["band_unit_ids"],
                "grid_type": str((item["grid"] or {}).get("grid_type") or ""),
            }
            for item in parameters
        ]
        submission_parameters = {
            "source_batch_ids": sorted(str(value) for value in request.source_batch_ids),
            "selection_source": request.selection_source,
            "worker_container_limit": int(request.worker_container_limit),
            "datasets": parameters,
        }
        return submission_parameters, partition_merge_identity_key(identity, content)

    def _write_partition_run_rows(self, cursor: Any, request: ScenePartitionRunRequest, partition_run_id: str) -> None:
        for selection in request.datasets:
            for scene_id in selection.scene_ids:
                selection_id = selection.selection_id or _partition_selection_id(selection, scene_id)
                grid_config = selection.partition.model_dump(mode="json", exclude_none=True)
                if selection.band_unit_ids:
                    cursor.execute(
                        """SELECT band_unit_id FROM scene_bands
                           WHERE scene_id=%s AND band_unit_id=ANY(%s::text[])
                           ORDER BY band_unit_id""",
                        (scene_id, list(selection.band_unit_ids)),
                    )
                    grid_config["band_unit_ids"] = [str(row[0]) for row in cursor.fetchall()]
                cursor.execute(
                    "SELECT band_unit_id FROM scene_bands WHERE scene_id=%s AND band_unit_id IS NOT NULL "
                    "AND (%s::text[] IS NULL OR band_unit_id=ANY(%s::text[]))",
                    (scene_id, list(selection.band_unit_ids) if selection.band_unit_ids else None,
                     list(selection.band_unit_ids) if selection.band_unit_ids else None),
                )
                selected_grid_bands = [str(row[0]) for row in cursor.fetchall()]
                cursor.execute(
                    """
                    SELECT load_batch_id FROM load_batch_scenes
                    WHERE scene_id = %s AND load_batch_id = ANY(%s::text[])
                      AND (%s::text IS NULL OR load_batch_id = %s)
                    ORDER BY load_batch_id LIMIT 1
                    """,
                    (scene_id, list(request.source_batch_ids), selection.source_batch_id, selection.source_batch_id),
                )
                source_row = cursor.fetchone()
                if source_row is None:
                    raise ValueError(f"scene is not linked to a selected load batch: {scene_id}")
                source_load_batch_id = str(source_row[0])
                identity = _partition_scene_idempotency_key(
                    partition_run_id, scene_id, grid_config, source_load_batch_id,
                )
                cursor.execute(
                    """
                    MERGE INTO partition_run_scenes target USING (
                      SELECT %s::text AS partition_run_id, %s::text AS selection_id, %s::text AS scene_id,
                        %s::text AS dataset_id, %s::text AS source_load_batch_id,
                        %s::jsonb AS grid_config, %s::text AS idempotency_key
                    ) source ON (
                      target.partition_run_id = source.partition_run_id
                      AND target.selection_id = source.selection_id
                      AND target.scene_id = source.scene_id
                    )
                    WHEN NOT MATCHED THEN INSERT (
                      partition_run_id, selection_id, scene_id, dataset_id, source_load_batch_id,
                      status, grid_config, idempotency_key
                    ) VALUES (
                      source.partition_run_id, source.selection_id, source.scene_id, source.dataset_id,
                      source.source_load_batch_id, 'pending', source.grid_config,
                      source.idempotency_key
                    )
                    """,
                    (
                        partition_run_id,
                        selection_id,
                        scene_id,
                        selection.dataset_id,
                        source_load_batch_id,
                        json.dumps(grid_config),
                        identity,
                    ),
                )
                grid_type = str(grid_config.get("grid_type") or "geohash")
                grid_level = int(grid_config.get("requested_grid_level") or 0)
                for band_unit_id in selected_grid_bands:
                    cursor.execute(
                        """
                        MERGE INTO partition_data_unit_grid_status target USING (
                          SELECT %s::text AS dataset_id, %s::text AS scene_id, %s::text AS band_unit_id,
                                 %s::text AS grid_type, %s::int AS grid_level, %s::text AS partition_run_id
                        ) source ON (
                          target.band_unit_id=source.band_unit_id
                          AND target.grid_type=source.grid_type
                          AND target.grid_level=source.grid_level
                        )
                        WHEN MATCHED THEN UPDATE SET partition_run_id=source.partition_run_id,
                          partition_status=CASE WHEN target.partition_status IN ('failed','cancelled') THEN 'pending' ELSE target.partition_status END,
                          error_message=NULL, updated_at=now()
                        WHEN NOT MATCHED THEN INSERT (dataset_id,scene_id,band_unit_id,grid_type,grid_level,partition_run_id)
                          VALUES (source.dataset_id,source.scene_id,source.band_unit_id,source.grid_type,source.grid_level,source.partition_run_id)
                        """,
                        (selection.dataset_id, scene_id, band_unit_id, grid_type, grid_level, partition_run_id),
                    )

    def bind_partition_task(self, partition_run_id: str, task_id: str) -> None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                self.bind_initial_partition_task_in_transaction(cursor, partition_run_id, task_id)
            connection.commit()

    def bind_initial_partition_task_in_transaction(
        self, cursor: Any, partition_run_id: str, task_id: str, *, expected_claim_token: str | None = None,
    ) -> None:
        """Bind the scene projection before durable dispatch can see the attempt."""
        where = "partition_run_id = %s"
        args: tuple[Any, ...] = (json.dumps({"task_id": task_id}), partition_run_id)
        if expected_claim_token is not None:
            where += (
                " AND status = 'pending' AND merge_state = 'open' AND attributes ->> 'claim_token' = %s"
                " AND NULLIF(attributes ->> 'claim_expires_at', '')::timestamptz > clock_timestamp()"
            )
            args = (*args, expected_claim_token)
        cursor.execute(
            f"""
            UPDATE partition_runs
            SET status = CASE WHEN status = 'pending' THEN 'queued' ELSE status END,
                attributes = (attributes - 'claim_token') || %s::jsonb
            WHERE {where}
            """,
            args,
        )
        if expected_claim_token is not None and cursor.rowcount != 1:
            raise PartitionRunClaimLost("Partition run claim expired or was replaced before binding")

        cursor.execute(
            """
            UPDATE partition_run_scenes SET status = 'queued', updated_at = now()
            WHERE partition_run_id = %s AND status = 'pending'
            """,
            (partition_run_id,),
        )
        cursor.execute(
            "UPDATE partition_data_unit_grid_status SET partition_status='queued',error_message=NULL,updated_at=now() "
            "WHERE partition_run_id=%s AND partition_status='pending'",
            (partition_run_id,),
        )
        cursor.execute(
            """
            UPDATE partition_run_submissions
            SET task_ids = CASE WHEN task_ids ? %s THEN task_ids ELSE task_ids || %s::jsonb END,
                status='queued', error_message=NULL,
                started_at=COALESCE(started_at, now()), finished_at=NULL, updated_at=now()
            WHERE partition_run_id=%s
              AND attempt_no=(SELECT max(attempt_no) FROM partition_run_submissions WHERE partition_run_id=%s)
            """,
            (task_id, json.dumps([task_id]), partition_run_id, partition_run_id),
        )
    def project_unclaimed_cancellation(
        self, cursor: Any, task_id: str, partition_run_id: str,
    ) -> bool:
        """Project an initial cancellation in the transaction that frees the queue slot."""
        cursor.execute(
            """
            UPDATE partition_runs SET status = 'cancelled', completed_at = now()
            WHERE partition_run_id = %s AND attributes ->> 'task_id' = %s
              AND status IN ('pending','queued')
            """,
            (partition_run_id, task_id),
        )
        if cursor.rowcount != 1:
            return False
        cursor.execute(
            """
            UPDATE partition_run_submissions SET status = 'cancelled',
              finished_at = COALESCE(finished_at, now()), updated_at = now()
            WHERE partition_run_id = %s AND task_ids ? %s
            """,
            (partition_run_id, task_id),
        )
        if cursor.rowcount != 1:
            raise PartitionRunClaimLost("Partition submission disappeared before cancellation projection")
        cursor.execute(
            """
            UPDATE partition_run_scenes SET status = 'cancelled', updated_at = now()
            WHERE partition_run_id = %s AND status IN ('pending','queued')
            """,
            (partition_run_id,),
        )
        cursor.execute(
            """
            UPDATE partition_data_unit_grid_status SET partition_status = 'cancelled', updated_at = now()
            WHERE partition_run_id = %s AND partition_status IN ('pending','queued')
            """,
            (partition_run_id,),
        )
        return True

    def rebind_failed_dispatch_attempt_in_transaction(
        self, cursor: Any, partition_run_id: str, source_task_id: str, task_id: str,
    ) -> None:
        """Atomically exchange an exact, settled failed/cancelled scene binding."""
        cursor.execute(
            """
            UPDATE partition_runs
            SET status='queued', error_message=NULL, completed_at=NULL,
                attributes=attributes || %s::jsonb
            WHERE partition_run_id=%s AND attributes ->> 'task_id'=%s
              AND status IN ('failed','cancelled') AND merge_state='open'
              AND EXISTS (
                SELECT 1 FROM partition_job_attempts a
                WHERE a.task_id=%s AND a.batch_id=%s
                  AND a.status IN ('failed','manual_required','cancelled')
              )
              AND NOT EXISTS (
                SELECT 1 FROM partition_run_scenes s
                WHERE s.partition_run_id=%s AND s.status='completed'
              )
              AND NOT EXISTS (
                SELECT 1 FROM partition_data_unit_grid_status u
                WHERE u.partition_run_id=%s AND u.partition_status='completed'
              )
              AND NOT EXISTS (
                SELECT 1 FROM partition_output_versions o
                JOIN partition_job_attempts old_attempt ON old_attempt.task_id=o.task_id
                WHERE old_attempt.batch_id=%s AND o.status IN ('completed','superseded','staging')
              )
              AND EXISTS (
                SELECT 1 FROM partition_dispatch_queue q
                WHERE q.task_id=%s AND q.released_at IS NOT NULL
              )
            """,
            (json.dumps({"task_id": task_id, "retry_source_task_id": source_task_id}),
             partition_run_id, source_task_id, source_task_id, partition_run_id,
             partition_run_id, partition_run_id, partition_run_id, source_task_id),
        )
        if cursor.rowcount != 1:
            raise PartitionRunClaimLost("Only an unchanged and reconciled wholly failed or cancelled run can be retried")
        cursor.execute(
            """
            UPDATE partition_run_scenes SET status='queued', output_version=NULL,
              error_message=NULL, updated_at=now()
            WHERE partition_run_id=%s AND status <> 'completed'
            """,
            (partition_run_id,),
        )
        cursor.execute(
            "UPDATE partition_data_unit_grid_status SET partition_status='queued',quality_status='pending',"
            "ingest_status='pending',output_version=NULL,error_message=NULL,updated_at=now() "
            "WHERE partition_run_id=%s AND partition_status<>'completed'",
            (partition_run_id,),
        )
        cursor.execute(
            """
            UPDATE partition_run_submissions
            SET task_ids = CASE WHEN task_ids ? %s THEN task_ids ELSE task_ids || %s::jsonb END,
                status='queued', error_message=NULL, finished_at=NULL, updated_at=now()
            WHERE partition_run_id=%s AND task_ids ? %s
            """,
            (task_id, json.dumps([task_id]), partition_run_id, source_task_id),
        )
        if cursor.rowcount != 1:
            raise PartitionRunClaimLost("The original submission is no longer uniquely bound")

    def rebind_partition_task(
        self,
        source_task_id: str,
        task_id: str,
        *,
        band_unit_ids: tuple[str, ...] | None = None,
    ) -> str | None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT partition_run_id FROM partition_runs "
                    "WHERE attributes ->> 'task_id' = %s FOR UPDATE",
                    (source_task_id,),
                )
                row = cursor.fetchone()
                if row is None:
                    connection.commit()
                    return None
                partition_run_id = str(row[0])
                cursor.execute(
                    """
                    UPDATE partition_runs SET status='queued', error_message=NULL,
                      completed_at=NULL,
                      attributes=attributes || %s::jsonb
                    WHERE partition_run_id=%s
                    """,
                    (json.dumps({"task_id": task_id, "retry_source_task_id": source_task_id}), partition_run_id),
                )
                if band_unit_ids:
                    cursor.execute(
                        """
                        UPDATE partition_run_scenes SET status='queued', output_version=NULL,
                          error_message=NULL, updated_at=now()
                        WHERE partition_run_id=%s
                          AND EXISTS (
                            SELECT 1 FROM jsonb_array_elements_text(
                              COALESCE(grid_config->'band_unit_ids', '[]'::jsonb)
                            ) AS selected(band_unit_id)
                            WHERE selected.band_unit_id=ANY(%s::text[])
                          )
                        """,
                        (partition_run_id, list(band_unit_ids)),
                    )
                    cursor.execute(
                        "UPDATE partition_data_unit_grid_status SET partition_status='queued',quality_status='pending',"
                        "ingest_status='pending',output_version=NULL,error_message=NULL,updated_at=now() "
                        "WHERE partition_run_id=%s AND band_unit_id=ANY(%s::text[])",
                        (partition_run_id, list(band_unit_ids)),
                    )
                else:
                    cursor.execute(
                        """
                        UPDATE partition_run_scenes SET status='queued', output_version=NULL,
                          error_message=NULL, updated_at=now()
                        WHERE partition_run_id=%s AND status <> 'completed'
                        """,
                        (partition_run_id,),
                    )
                    cursor.execute(
                        "UPDATE partition_data_unit_grid_status SET partition_status='queued',quality_status='pending',"
                        "ingest_status='pending',output_version=NULL,error_message=NULL,updated_at=now() "
                        "WHERE partition_run_id=%s AND partition_status<>'completed'",
                        (partition_run_id,),
                    )
                cursor.execute(
                    """
                    UPDATE partition_run_submissions
                    SET task_ids = CASE WHEN task_ids ? %s THEN task_ids ELSE task_ids || %s::jsonb END,
                        status='queued', error_message=NULL, finished_at=NULL, updated_at=now()
                    WHERE partition_run_id=%s AND task_ids ? %s
                    """,
                    (task_id, json.dumps([task_id]), partition_run_id, source_task_id),
                )
            connection.commit()
        return partition_run_id

    def fail_partition_run(
        self, partition_run_id: str, error_message: str, *, expected_claim_token: str | None = None,
    ) -> None:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                claim_filter = "" if expected_claim_token is None else " AND attributes ->> 'claim_token' = %s"
                claim_params = () if expected_claim_token is None else (expected_claim_token,)
                cursor.execute(
                    f"""
                    UPDATE partition_runs SET status = 'failed', error_message = %s,
                      attributes = attributes - 'claim_token', completed_at = now()
                    WHERE partition_run_id = %s AND status IN ('pending','queued'){claim_filter}
                    """,
                    (error_message, partition_run_id, *claim_params),
                )
                if expected_claim_token is not None and cursor.rowcount != 1:
                    connection.commit()
                    return
                cursor.execute(
                    "UPDATE partition_data_unit_grid_status SET partition_status='failed',error_message=%s,"
                    "attempt_no=attempt_no+1,updated_at=now() WHERE partition_run_id=%s "
                    "AND partition_status IN ('pending','queued','running')",
                    (error_message, partition_run_id),
                )
                cursor.execute(
                    """
                    UPDATE partition_run_scenes SET status = 'failed', error_message = %s,
                      attempt_count = attempt_count + 1, updated_at = now()
                    WHERE partition_run_id = %s AND status IN ('pending','queued')
                    """,
                    (error_message, partition_run_id),
                )
                cursor.execute(
                    """
                    UPDATE partition_run_submissions SET status='failed', error_message=%s,
                      finished_at=COALESCE(finished_at, now()), updated_at=now()
                    WHERE partition_run_id=%s
                      AND attempt_no=(SELECT max(attempt_no) FROM partition_run_submissions WHERE partition_run_id=%s)
                    """,
                    (error_message, partition_run_id, partition_run_id),
                )
            connection.commit()

    def update_partition_task(
        self, task_id: str, status: str, result: dict[str, Any] | None = None, *, require_binding: bool = False,
    ) -> str | None:
        run_status = _partition_run_status(status, result)
        outcomes = {
            str(item.get("selection_id") or item.get("dataset_id")): item
            for item in (result or {}).get("datasets", [])
            if isinstance(item, dict) and item.get("dataset_id")
        }
        binding = "pr.attributes ->> 'task_id' = %s"
        lookup_params = (task_id,)
        if not require_binding:
            # Preserve the late-binding fallback for legacy attempts only.
            binding += """
                       OR pr.partition_run_id = (
                           SELECT attempt.batch_id
                           FROM partition_job_attempts attempt
                           WHERE attempt.task_id = %s
                       )
            """
            lookup_params = (task_id, task_id)
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""
                    SELECT pr.partition_run_id
                    FROM partition_runs pr
                    WHERE {binding}
                    """,
                    lookup_params,
                )
                row = cursor.fetchone()
                if row is None:
                    connection.commit()
                    return
                partition_run_id = str(row[0])
                cursor.execute(
                    "SELECT DISTINCT dataset_id FROM partition_run_scenes WHERE partition_run_id=%s",
                    (partition_run_id,),
                )
                dataset_ids = {str(item[0]) for item in cursor.fetchall() if item and item[0]}
                dataset_ids.update(
                    str(item.get("dataset_id"))
                    for item in outcomes.values()
                    if item.get("dataset_id")
                )
                dataset_states: dict[str, dict[str, Any]] = {}
                if dataset_ids:
                    # Lock each managed dataset before the partition run and before
                    # reading its current output/quality state.  Quality completion
                    # updates the same partition_datasets row inside its transaction,
                    # so serializing here lets either order project the exact same
                    # output version without losing a terminal quality result.
                    cursor.execute(
                        """
                        SELECT dataset_id, current_output_version, quality_status, current_quality_run_id
                        FROM partition_datasets
                        WHERE dataset_id = ANY(%s::text[])
                        ORDER BY dataset_id
                        FOR UPDATE
                        """,
                        (sorted(dataset_ids),),
                    )
                    for state in _all(cursor):
                        dataset_states[str(state["dataset_id"])] = state
                cursor.execute(
                    f"""
                    SELECT pr.partition_run_id
                    FROM partition_runs pr
                    WHERE {binding}
                    FOR UPDATE
                    """,
                    lookup_params,
                )
                row = cursor.fetchone()
                if row is None or str(row[0]) != partition_run_id:
                    connection.commit()
                    return None
                cursor.execute(
                    """
                    SELECT 1 FROM partition_job_attempts attempt
                    WHERE attempt.task_id = %s
                      AND attempt.attempt_no = (
                        SELECT max(newer.attempt_no) FROM partition_job_attempts newer
                        WHERE newer.batch_id = attempt.batch_id
                      )
                    """,
                    (task_id,),
                )
                if cursor.fetchone() is None:
                    # A lazily delivered callback from a superseded attempt must not
                    # overwrite the state of the record's current submission.
                    connection.commit()
                    return partition_run_id
                cursor.execute(
                    """
                    UPDATE partition_runs SET status = %s,
                      started_at = CASE WHEN %s = 'running' THEN COALESCE(started_at,now()) ELSE started_at END,
                      completed_at = CASE WHEN %s IN ('completed','partial_failure','failed','cancelled') THEN now() ELSE completed_at END,
                      error_message = %s
                    WHERE partition_run_id = %s
                      AND (
                        CASE status
                          WHEN 'pending' THEN 0
                          WHEN 'queued' THEN 1
                          WHEN 'running' THEN 2
                          ELSE 3
                        END < %s
                      )
                    """,
                    (
                        run_status,
                        run_status,
                        run_status,
                        _error_text(None if result is None else result.get("error")),
                        partition_run_id,
                        _partition_status_rank(run_status),
                    ),
                )
                if cursor.rowcount == 0:
                    connection.commit()
                    return partition_run_id
                cursor.execute(
                    """
                    UPDATE partition_run_submissions
                    SET status = %s,
                        started_at = CASE WHEN %s = 'running' THEN COALESCE(started_at, now()) ELSE started_at END,
                        finished_at = CASE WHEN %s IN ('completed','partial_failure','failed','cancelled')
                                          THEN COALESCE(finished_at, now()) ELSE finished_at END,
                        error_message = %s, updated_at = now()
                    WHERE partition_run_id = %s AND task_ids ? %s
                    """,
                    (
                        run_status,
                        run_status,
                        run_status,
                        _error_text(None if result is None else result.get("error")),
                        partition_run_id,
                        task_id,
                    ),
                )
                if outcomes:
                    for selection_key, outcome in outcomes.items():
                        dataset_id = str(outcome.get("dataset_id") or "")
                        scene_status = _partition_scene_status(str(outcome.get("status") or "failed"))
                        error = outcome.get("error") if isinstance(outcome.get("error"), dict) else {}
                        scene_outcomes = [item for item in outcome.get("scenes", ()) if isinstance(item, dict) and item.get("scene_id")]
                        if scene_outcomes:
                            for scene_outcome in scene_outcomes:
                                item_error = scene_outcome.get("error") if isinstance(scene_outcome.get("error"), dict) else {}
                                item_status = _partition_scene_status(str(scene_outcome.get("status") or "failed"))
                                cursor.execute(
                                    """
                                    UPDATE partition_run_scenes SET status = %s,
                                      output_version = CASE WHEN %s = 'completed' THEN %s ELSE NULL END,
                                      error_message = %s, attempt_count = attempt_count + 1, updated_at = now()
                                    WHERE partition_run_id = %s AND dataset_id = %s AND scene_id = %s
                                      AND (%s::text = dataset_id OR selection_id = %s)
                                    """,
                                    (
                                        item_status, item_status, outcome.get("output_version"), item_error.get("message"),
                                        partition_run_id, dataset_id, scene_outcome["scene_id"], selection_key, selection_key,
                                    ),
                                )
                        else:
                            cursor.execute(
                                """
                                UPDATE partition_run_scenes SET status = %s, output_version = %s,
                                  error_message = %s, attempt_count = attempt_count + 1, updated_at = now()
                                WHERE partition_run_id = %s AND dataset_id = %s
                                  AND (%s::text = dataset_id OR selection_id = %s)
                                """,
                                (
                                    scene_status, outcome.get("output_version"), error.get("message"),
                                    partition_run_id, dataset_id, selection_key, selection_key,
                                ),
                            )
                        if str(outcome.get("status") or "") == "completed" and outcome.get("output_version"):
                            state = dataset_states.get(dataset_id)
                            if state is None or state.get("current_output_version") == outcome["output_version"]:
                                cursor.execute(
                                    """
                                    UPDATE datasets SET current_output_version = %s, updated_at = now()
                                    WHERE dataset_id = %s
                                    """,
                                    (outcome["output_version"], dataset_id),
                                )
                else:
                    cursor.execute(
                        """
                        UPDATE partition_run_scenes SET status = %s,
                          error_message = %s,
                          attempt_count = attempt_count + %s,
                          updated_at = now()
                        WHERE partition_run_id = %s
                          AND status IN ('pending','queued','running')
                        """,
                        (
                            _partition_scene_status(run_status),
                            _error_text(None if result is None else result.get("error")),
                            1 if run_status in {"completed", "partial_failure", "failed", "cancelled"} else 0,
                            partition_run_id,
                        ),
                    )
                cursor.execute(
                    """
                    UPDATE partition_data_unit_grid_status target
                    SET partition_status=source.status,
                        output_version=source.output_version,
                        quality_status=CASE
                            WHEN source.status='completed'
                             AND source.output_version IS NOT NULL
                             AND current_state.current_output_version=source.output_version
                            THEN CASE
                                WHEN current_state.current_quality_run_id IS NOT NULL
                                 AND current_state.quality_status IN ('pass','warn','fail','error','cancelled')
                                THEN current_state.quality_status
                                ELSE 'pending'
                            END
                            WHEN source.status='completed'
                             AND source.output_version IS NOT NULL
                             AND target.output_version=source.output_version
                             AND target.quality_status IN ('pass','warn','fail','error','cancelled')
                            THEN target.quality_status
                            ELSE 'pending'
                        END,
                        error_message=CASE
                            WHEN source.status='completed'
                             AND source.output_version IS NOT NULL
                             AND current_state.current_output_version=source.output_version
                             AND current_state.current_quality_run_id IS NOT NULL
                             AND current_state.quality_status IN ('fail','error','cancelled')
                            THEN 'quality validation failed'
                            WHEN source.status='completed'
                             AND source.output_version IS NOT NULL
                             AND current_state.current_output_version=source.output_version
                             AND current_state.current_quality_run_id IS NOT NULL
                             AND current_state.quality_status IN ('pass','warn')
                            THEN NULL
                            WHEN source.status='completed'
                             AND source.output_version IS NOT NULL
                             AND target.output_version=source.output_version
                             AND target.quality_status IN ('pass','warn')
                            THEN NULL
                            WHEN source.status='completed'
                             AND source.output_version IS NOT NULL
                             AND target.output_version=source.output_version
                             AND target.quality_status IN ('fail','error','cancelled')
                            THEN COALESCE(target.error_message, 'quality validation failed')
                            ELSE source.error_message
                        END,
                        attempt_no=source.attempt_count,
                        updated_at=now()
                    FROM partition_run_scenes source
                    LEFT JOIN partition_datasets current_state
                      ON current_state.dataset_id=source.dataset_id
                    WHERE target.partition_run_id=source.partition_run_id
                      AND target.scene_id=source.scene_id
                      AND target.grid_type=source.grid_config ->> 'grid_type'
                      AND target.grid_level=(source.grid_config ->> 'requested_grid_level')::int
                      AND source.partition_run_id=%s
                    """,
                    (partition_run_id,),
                )
            connection.commit()
        return partition_run_id

    def project_deferred_terminal(self, task_id: str, status: str, result: dict[str, Any] | None) -> bool:
        """Require the latest persisted SceneRun to agree before releasing a reservation."""
        run_id = self.update_partition_task(task_id, status, result, require_binding=True)
        if run_id is None:
            return False
        rows = self._read(
            "SELECT status FROM partition_runs WHERE partition_run_id=%s AND attributes ->> 'task_id' = %s",
            (run_id, task_id),
        )
        return bool(rows and rows[0]["status"] == _partition_run_status(status, result))

    def _read(self, sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        with self._connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, params)
                return _all(cursor)

    def read_scene_assets_by_ids(self, asset_ids: list[str]) -> list[dict[str, Any]]:
        """Read authoritative data asset rows from ``scene_assets`` by asset id.

        Retry re-materialization uses this table as the source of truth so a
        fixed source URI/checksum is honored on retry instead of the stale copy
        stored in the original attempt payload.
        """
        if not asset_ids:
            return []
        return self._read(
            "SELECT * FROM scene_assets WHERE asset_id = ANY(%s::text[]) AND asset_role = 'data' "
            "ORDER BY scene_id, asset_id",
            (asset_ids,),
        )

    def read_partition_dataset_asset_uris(self, dataset_id: str, asset_ids: list[str]) -> list[dict[str, Any]]:
        """Read normalized asset URI rows from ``partition_dataset_assets``.

        Quality rules read this table, while submission and retry read
        ``scene_assets``. Comparing the two surfaces divergent definitions that
        the unified asset update endpoint keeps in sync.
        """
        if not asset_ids:
            return []
        return self._read(
            "SELECT source_asset_id, source_uri, cog_uri, checksum FROM partition_dataset_assets "
            "WHERE dataset_id = %s AND source_asset_id = ANY(%s::text[])",
            (dataset_id, asset_ids),
        )


def _scene_inputs(
    row: dict[str, Any],
    asset_rows: list[dict[str, Any]],
    band_rows: list[dict[str, Any]],
    source_batch_ids: set[str],
) -> tuple[list[SourceAssetInput], list[BandInput]]:
    if not asset_rows:
        raise ValueError(f"scene data assets are required for partition: {row['scene_id']}")
    scene_attributes = _json_object(row.get("attributes"))
    data_type = str(row["data_type"])
    assets: list[SourceAssetInput] = []
    for asset_row in asset_rows:
        attributes = _json_object(asset_row.get("attributes"))
        source_asset_id = str(asset_row["asset_id"])
        source_uri = str(asset_row.get("source_uri") or "")
        checksum = str(asset_row.get("checksum") or attributes.get("checksum") or "")
        if len(checksum) != 64:
            raise ValueError(f"scene asset checksum is required for partition: {row['scene_id']}/{source_asset_id}")
        acquisition = _iso(asset_row.get("acquisition_time") or row.get("acquisition_time") or attributes.get("time_start"))
        time_end = _iso(attributes.get("time_end") or asset_row.get("acquisition_time") or row.get("acquisition_time"))
        if not acquisition or not time_end:
            raise ValueError(f"scene asset acquisition time is required for partition: {row['scene_id']}/{source_asset_id}")
        asset_attributes = {
            **scene_attributes,
            **attributes,
            "scene_id": str(row["scene_id"]),
            "source_batch_ids": sorted(source_batch_ids),
        }
        if data_type == "carbon":
            source_format = str(asset_row.get("source_format") or _source_format(source_uri))
            assets.append(SourceAssetInput(
                source_asset_id=source_asset_id,
                source_uri=source_uri,
                source_kind="raw",
                source_format=source_format,
                checksum=checksum,
                bbox=asset_row.get("bbox") or row.get("bbox"),
                crs=asset_row.get("crs") or row.get("crs"),
                time_start=acquisition,
                time_end=time_end,
                attributes=asset_attributes,
            ))
        else:
            cog_uri = str(asset_row.get("cog_uri") or source_uri)
            assets.append(SourceAssetInput(
                source_asset_id=source_asset_id,
                cog_uri=cog_uri,
                source_kind="cog",
                source_format="cog",
                checksum=checksum,
                bbox=asset_row.get("bbox") or row.get("bbox"),
                crs=asset_row.get("crs") or row.get("crs"),
                time_start=acquisition,
                time_end=time_end,
                attributes=asset_attributes,
            ))
    bands = [
        BandInput(
            source_asset_id=str(item["asset_id"]),
            band_code=str(item["band_code"]),
            band_name=str(item.get("band_name") or item["band_code"]),
            band_type=str(item.get("band_type") or ("variable" if data_type in {"product", "carbon"} else "spectral")),
            unit=item.get("unit"),
            display_order=int(item.get("display_order") or 0),
            attributes={
                **_json_object(item.get("attributes")),
                "band_unit_id": str(item.get("band_unit_id") or ""),
            },
        )
        for item in band_rows
    ]
    if not bands:
        raise ValueError(f"scene bands are required for partition: {row['scene_id']}")
    return assets, bands


def _is_single_data_asset(asset: dict[str, Any]) -> bool:
    """True for a plain single-asset scene (the ARD COG reload case)."""
    return str(asset.get("asset_role") or "data") == "data"


def _refresh_scene_assets_in_place(cursor: Any, *, scene_id: str, assets: list[dict[str, Any]]) -> bool:
    """Point the scene's existing asset at the incoming COG revision, in place.

    Replacing the asset row (instead of inserting the payload's asset_id) keeps
    exactly one ``asset_role='data'`` row per scene, and -- because the row and its
    ``scene_bands`` survive untouched -- every ``band_unit_id`` referenced by older
    partition/quality/ingest records stays valid.

    Returns ``True`` when the revision was applied in place.  Any other shape
    (multi-asset scene, several existing data assets, or a changed band set) returns
    ``False`` so the caller falls back to the normal asset-id keyed merge.
    """
    data_assets = [asset for asset in assets if _is_single_data_asset(asset)]
    if len(data_assets) != 1:
        return False
    incoming = data_assets[0]
    cursor.execute(
        "SELECT asset_id, band_code FROM scene_assets LEFT JOIN scene_bands USING (scene_id, asset_id) "
        "WHERE scene_assets.scene_id = %s AND scene_assets.asset_role = 'data'",
        (scene_id,),
    )
    rows = cursor.fetchall() or []
    existing_asset_ids = {str(dataset_identity.row_value(row, 0, "asset_id")) for row in rows}
    if len(existing_asset_ids) != 1:
        return False
    existing_band_codes = {
        str(dataset_identity.row_value(row, 1, "band_code"))
        for row in rows
        if dataset_identity.row_value(row, 1, "band_code") is not None
    }
    incoming_band_codes = {str(band.get("band_code")) for band in incoming.get("bands") or ()}
    if existing_band_codes != incoming_band_codes:
        return False

    cursor.execute(
        """UPDATE scene_assets
              SET source_uri = %s, cog_uri = %s, source_kind = %s, source_format = %s,
                  checksum = %s, acquisition_time = %s, bbox = %s, crs = %s,
                  attributes = attributes || %s::jsonb, updated_at = now()
            WHERE scene_id = %s AND asset_id = %s""",
        (
            incoming.get("source_uri"),
            incoming.get("cog_uri"),
            incoming.get("source_kind"),
            incoming.get("source_format"),
            incoming.get("checksum"),
            incoming.get("acquisition_time"),
            json.dumps(incoming.get("bbox")),
            incoming.get("crs"),
            json.dumps(incoming.get("attributes") or {}),
            scene_id,
            next(iter(existing_asset_ids)),
        ),
    )
    return True


def _load_schema_datasets(payload: dict[str, Any], *, load_batch_id: str) -> list[dict[str, Any]]:
    raw_datasets = payload.get("datasets")
    if not isinstance(raw_datasets, list) or not raw_datasets:
        raise ValueError("datasets must be a non-empty list")
    datasets = [_normalize_load_dataset(item, payload=payload, load_batch_id=load_batch_id) for item in raw_datasets]
    dataset_ids = [item["dataset_id"] for item in datasets]
    if len(set(dataset_ids)) != len(dataset_ids):
        raise ValueError("duplicate dataset_id in load schema")
    return datasets


def _normalize_load_dataset(item: Any, *, payload: dict[str, Any], load_batch_id: str) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise ValueError("datasets entries must be objects")
    dataset_id = str(item.get("dataset_id") or "").strip()
    if not dataset_id:
        raise ValueError("datasets[].dataset_id is required")
    data_type = str(item.get("data_type") or "").strip().lower()
    if data_type not in {"optical", "radar", "product", "carbon"}:
        raise ValueError(f"unsupported dataset data_type: {data_type}")
    raw_scenes = item.get("scenes")
    if raw_scenes is None:
        raw_scenes = item.get("observations") if data_type == "carbon" else item.get("assets")
    scenes = [
        _normalize_load_scene(
            scene,
            data_type=data_type,
            product_type=item.get("product_type"),
            source_system=str(payload.get("source_system") or "loader"),
            index=index,
        )
        for index, scene in enumerate(raw_scenes or [])
    ]
    if not scenes:
        raise ValueError(f"dataset {dataset_id} requires at least one scene")
    scene_keys = [scene["scene_key"] for scene in scenes]
    if len(set(scene_keys)) != len(scene_keys):
        raise ValueError(f"duplicate scene_key in dataset {dataset_id}")
    return {
        "dataset_id": dataset_id,
        "dataset_code": str(item.get("dataset_code") or dataset_id),
        "dataset_title": str(item.get("dataset_title") or item.get("title") or dataset_id),
        "data_type": data_type,
        "product_type": item.get("product_type"),
        "status": str(item.get("status") or "active"),
        "assignment_confidence": float(item.get("assignment_confidence", 1)),
        "assignment_issue": item.get("assignment_issue"),
        "auto_ingest_allowed": bool(item.get("auto_ingest_allowed", True)),
        "attributes": {**_json_object(item.get("attributes")), "last_load_batch_id": load_batch_id},
        "scenes": scenes,
    }


def _normalize_load_scene(
    item: Any,
    *,
    data_type: str,
    product_type: Any | None,
    source_system: str,
    index: int,
) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise ValueError("scenes entries must be objects")
    raw_assets = item.get("assets")
    has_explicit_assets = isinstance(raw_assets, list) and bool(raw_assets)
    if isinstance(raw_assets, list) and raw_assets and item.get("bands") is not None:
        raise ValueError("multi-asset scenes must declare bands on each asset")
    if not isinstance(raw_assets, list) or not raw_assets:
        raw_assets = [item]
    assets = [
        _normalize_scene_asset(
            asset,
            data_type=data_type,
            product_type=product_type,
            index=asset_index,
        )
        for asset_index, asset in enumerate(raw_assets)
    ]
    primary = next((asset for asset in assets if asset["asset_role"] == "data"), assets[0])
    scene_key = str(
        item.get("scene_key")
        or item.get("observation_id")
        or (None if has_explicit_assets else item.get("asset_id") or item.get("source_asset_id") or primary["asset_id"])
        or item.get("scene_id")
        or item.get("asset_id")
        or primary["source_uri"]
    )
    provider_namespace = str(
        item.get("source_namespace") or item.get("provider") or item.get("sensor") or source_system
    ).strip().lower()
    identity_key = sha256(f"{provider_namespace}\0{scene_key}".encode("utf-8")).hexdigest()
    scene_id = str(item.get("canonical_scene_id") or f"scene-{identity_key}")
    attributes = _json_object(item.get("attributes"))
    for key in (
        "bands", "band", "variable", "source_format", "time_end",
        "resolution", "resolution_m", "spatial_resolution", "spatial_resolution_m",
        "ground_resolution", "pixel_size", "pixel_size_m", "gsd", "gsd_m",
        "resolution_native", "resolution_unit", "pixel_size_unit",
    ):
        if item.get(key) is not None:
            attributes[key] = item[key]
    primary_attributes = primary.get("attributes") if isinstance(primary.get("attributes"), dict) else {}
    if not any(key in attributes for key in ("resolution", "resolution_m", "spatial_resolution", "spatial_resolution_m", "ground_resolution", "pixel_size", "pixel_size_m", "gsd", "gsd_m")):
        for key in ("resolution", "resolution_m", "spatial_resolution", "spatial_resolution_m", "ground_resolution", "pixel_size", "pixel_size_m", "gsd", "gsd_m"):
            if primary_attributes.get(key) is not None:
                attributes[key] = primary_attributes[key]
    if "bands" not in attributes and item.get("band") is not None:
        attributes["bands"] = [item["band"]]
    if "bands" not in attributes and item.get("variable") is not None:
        attributes["bands"] = [
            {"band_code": str(item["variable"]), "band_name": str(item["variable"]), "band_type": "variable", "unit": item.get("unit")}
        ]
    resolution_metadata = resolution_metadata_from_assets([{
        **primary,
        "attributes": {**primary_attributes, **attributes},
    }])
    return {
        "scene_id": scene_id,
        "scene_key": scene_key,
        "identity_key": identity_key,
        "source_asset_id": primary["asset_id"],
        "source_uri": primary["source_uri"],
        "checksum": primary.get("checksum"),
        "acquisition_time": primary.get("acquisition_time") or item.get("acquisition_time") or item.get("acq_time") or item.get("time_start"),
        "bbox": primary.get("bbox"),
        "crs": primary.get("crs"),
        "resolution_native": resolution_metadata.get("resolution_native"),
        "resolution_unit": resolution_metadata.get("resolution_unit"),
        "resolution_m": resolution_metadata.get("resolution_m"),
        "suggested_grid_type": resolution_metadata.get("suggested_grid_type"),
        "attributes": {**attributes, "data_type": data_type},
        "assets": assets,
    }


def _normalize_scene_asset(
    item: Any,
    *,
    data_type: str,
    product_type: Any | None,
    index: int,
) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise ValueError("scene assets entries must be objects")
    source_uri = str(item.get("source_uri") or item.get("cog_uri") or "").strip()
    if not source_uri.startswith("s3://"):
        raise ValueError("scene asset source_uri must use s3://")
    asset_id = str(
        item.get("asset_id")
        or item.get("source_asset_id")
        or item.get("observation_id")
        or f"asset-{sha256(source_uri.encode('utf-8')).hexdigest()[:24]}"
    )
    source_kind = str(item.get("source_kind") or ("observation" if data_type == "carbon" else "cog"))
    source_format = str(item.get("source_format") or (_source_format(source_uri) if data_type == "carbon" else "cog"))
    asset_role = str(item.get("asset_role") or "data")
    raw_bands = item.get("bands")
    if not isinstance(raw_bands, list):
        raw_bands = []
    if not raw_bands and item.get("band") is not None:
        raw_bands = [item["band"]]
    if not raw_bands and item.get("variable") is not None:
        raw_bands = [{"band_code": item["variable"], "band_name": item["variable"], "band_type": "variable", "unit": item.get("unit")}]
    if asset_role == "data" and not raw_bands:
        raise ValueError(f"data asset requires at least one band: {asset_id}")
    bands = []
    source_band_indexes: set[int] = set()
    for band_index, raw_band in enumerate(raw_bands):
        band = raw_band if isinstance(raw_band, dict) else {"band_code": str(raw_band), "band_name": str(raw_band)}
        band_code = str(band.get("band_code") or band.get("code") or band.get("band") or "").strip()
        generated_code = not band_code
        if not band_code:
            basis = f"{data_type}\0{str(product_type or '').strip().lower()}\0{asset_id}\0{band_index}"
            band_code = f"auto-{data_type}-{sha256(basis.encode('utf-8')).hexdigest()[:12]}-{band_index + 1}"
        band_type = str(band.get("band_type") or _default_band_type(data_type)).strip()
        if band_type not in {"spectral", "polarization", "variable"}:
            raise ValueError(f"unsupported band_type: {band_type}")
        band_attributes = _json_object(band.get("attributes"))
        if data_type != "carbon":
            raw_source_band_index = band.get(
                "source_band_index", band_attributes.get("source_band_index", band_index + 1)
            )
            valid_integer = isinstance(raw_source_band_index, int) and not isinstance(raw_source_band_index, bool)
            valid_integer_string = (
                isinstance(raw_source_band_index, str)
                and raw_source_band_index.isdigit()
                and str(int(raw_source_band_index)) == raw_source_band_index
            )
            if not valid_integer and not valid_integer_string:
                raise ValueError(f"source_band_index must be a positive integer: {asset_id}/{band_code}")
            source_band_index = int(raw_source_band_index)
            if source_band_index < 1:
                raise ValueError(f"source_band_index must be a positive integer: {asset_id}/{band_code}")
            if source_band_index in source_band_indexes:
                raise ValueError(f"duplicate source_band_index in asset {asset_id}: {source_band_index}")
            source_band_indexes.add(source_band_index)
            band_attributes["source_band_index"] = source_band_index
        if generated_code:
            band_attributes = {
                **band_attributes,
                "band_code_generated": True,
                "band_code_basis": "data_type+product_type+asset_id+band_index",
            }
        bands.append({
            "band_code": band_code,
            "band_name": str(band.get("band_name") or band.get("name") or band_code),
            "band_type": band_type,
            "unit": band.get("unit"),
            "display_order": int(band.get("display_order", band_index)),
            "attributes": band_attributes,
        })
    attributes = _json_object(item.get("attributes"))
    for key in (
        "resolution", "resolution_m", "spatial_resolution", "spatial_resolution_m",
        "ground_resolution", "pixel_size", "pixel_size_m", "gsd", "gsd_m",
        "resolution_native", "resolution_unit", "pixel_size_unit",
    ):
        if item.get(key) is not None:
            attributes[key] = item[key]
    return {
        "asset_id": asset_id,
        "source_uri": source_uri,
        "cog_uri": item.get("cog_uri") or (source_uri if source_kind == "cog" else None),
        "asset_role": asset_role,
        "source_kind": source_kind,
        "source_format": source_format,
        "checksum": item.get("checksum"),
        "acquisition_time": item.get("acquisition_time") or item.get("acq_time") or item.get("time_start"),
        "bbox": item.get("bbox"),
        "crs": item.get("crs"),
        "attributes": attributes,
        "bands": bands,
    }


def _default_band_type(data_type: str) -> str:
    if data_type in {"product", "carbon"}:
        return "variable"
    if data_type == "radar":
        return "polarization"
    return "spectral"


def _band_unit_id(scene_id: str, asset_id: str, band_code: str) -> str:
    digest = sha256(f"{scene_id}\0{asset_id}\0{band_code}".encode("utf-8")).hexdigest()[:32]
    return f"band-{digest}"


def _submission_dataset_key(item: dict[str, Any]) -> str:
    return f"{item.get('dataset_id')}|{item.get('selection_id') or ''}"


def _sorted_strings(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple, set)):
        return []
    return sorted(str(item) for item in value if str(item).strip())


def _partition_submission_changes(previous: dict[str, Any] | None, current: dict[str, Any]) -> dict[str, Any]:
    """Diff one submission's parameters against the previous attempt of its record."""
    if not previous:
        return {"identical": False, "first": True, "fields": []}
    fields: list[dict[str, Any]] = []
    for key in ("source_batch_ids", "selection_source", "worker_container_limit"):
        before = _sorted_strings(previous.get(key)) if key == "source_batch_ids" else previous.get(key)
        after = _sorted_strings(current.get(key)) if key == "source_batch_ids" else current.get(key)
        if before != after:
            fields.append({"field": key, "before": before, "after": after})
    previous_datasets = {_submission_dataset_key(item): item for item in previous.get("datasets") or []}
    current_datasets = {_submission_dataset_key(item): item for item in current.get("datasets") or []}
    for key in sorted(set(previous_datasets) | set(current_datasets)):
        before_dataset = previous_datasets.get(key)
        after_dataset = current_datasets.get(key)
        if before_dataset is None or after_dataset is None:
            fields.append({"field": f"datasets.{key}", "before": before_dataset, "after": after_dataset})
            continue
        for field in ("source_batch_id", "scene_ids", "band_unit_ids"):
            before = _sorted_strings(before_dataset.get(field)) if field != "source_batch_id" else before_dataset.get(field)
            after = _sorted_strings(after_dataset.get(field)) if field != "source_batch_id" else after_dataset.get(field)
            if before != after:
                fields.append({"field": f"datasets.{key}.{field}", "before": before, "after": after})
        grid_before = before_dataset.get("grid") or {}
        grid_after = after_dataset.get("grid") or {}
        for grid_field in sorted(set(grid_before) | set(grid_after)):
            if grid_before.get(grid_field) != grid_after.get(grid_field):
                fields.append({
                    "field": f"datasets.{key}.grid.{grid_field}",
                    "before": grid_before.get(grid_field),
                    "after": grid_after.get(grid_field),
                })
    return {"identical": not fields, "first": False, "fields": fields}


def _partition_scene_idempotency_key(
    partition_run_id: str,
    scene_id: str,
    grid_config: dict[str, Any],
    source_load_batch_id: str = "",
) -> str:
    canonical = json.dumps(grid_config, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    return sha256(
        f"{partition_run_id}\0{source_load_batch_id}\0{scene_id}\0{canonical}".encode("utf-8")
    ).hexdigest()


def _partition_selection_id(selection: SceneDatasetSelection, scene_id: str) -> str:
    """Stable fallback for clients that predate explicit selection IDs."""
    partition = selection.partition.model_dump(mode="json", exclude_none=True)
    canonical = json.dumps(partition, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    source_batch_id = selection.source_batch_id or "any"
    return sha256(
        f"{source_batch_id}\0{selection.dataset_id}\0{scene_id}\0{canonical}".encode("utf-8")
    ).hexdigest()


def _partition_run_status(task_status: str, result: dict[str, Any] | None) -> str:
    candidate = str((result or {}).get("status") or task_status or "failed")
    aliases = {"succeeded": "completed", "cancel_requested": "running"}
    candidate = aliases.get(candidate, candidate)
    if candidate not in {"pending", "queued", "running", "completed", "partial_failure", "failed", "cancelled"}:
        return "failed"
    return candidate


def _partition_status_rank(status: str) -> int:
    if status == "pending":
        return 0
    if status == "queued":
        return 1
    if status == "running":
        return 2
    return 3


def _partition_scene_status(status: str) -> str:
    aliases = {"succeeded": "completed", "partial_failure": "failed", "cancel_requested": "running"}
    candidate = aliases.get(status, status)
    if candidate not in {"pending", "queued", "running", "completed", "failed", "cancelled"}:
        return "failed"
    return candidate


def _partition_batch_summary(rows: list[dict[str, Any]]) -> dict[str, int]:
    bands = {str(row["band_unit_id"]): row for row in rows if row.get("band_unit_id")}
    values = list(bands.values())
    return {
        "band_count": len(values),
        "partitioned_count": sum(row.get("partition_status") == "completed" for row in values),
        "partition_failed_count": sum(row.get("partition_status") == "failed" for row in values),
        "quality_pass_count": sum(row.get("quality_status") in {"pass", "warn"} for row in values),
        "quality_failed_count": sum(row.get("quality_status") in {"fail", "error"} for row in values),
        "ingested_count": sum(row.get("ingest_status") == "completed" for row in values),
        "ingest_failed_count": sum(row.get("ingest_status") == "failed" for row in values),
    }


def _partition_batch_timing(
    attempts: list[dict[str, Any]],
    *,
    ingest_total: int,
    ingest_completed: int,
    ingest_completed_at: Any,
) -> dict[str, Any] | None:
    """Return the current or completed partition-to-ingest timing marker."""
    marker: dict[str, Any] | None = None
    for attempt in reversed(attempts):
        if str(attempt.get("status") or "") != "succeeded":
            continue
        result = attempt.get("runner_result")
        if isinstance(result, str):
            try:
                result = json.loads(result)
            except json.JSONDecodeError:
                result = None
        marker = partition_timing_from_workers(result)
        if marker is not None:
            break
    if marker is None:
        return None
    if ingest_total > 0 and ingest_completed == ingest_total and ingest_completed_at is not None:
        return finish_partition_timing(marker, ingest_completed_at)
    return marker


def _partition_execution_timing(attempts: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return the complete partition workflow time, excluding quality and ingest waits."""
    for attempt in reversed(attempts):
        if str(attempt.get("status") or "") != "succeeded":
            continue
        records = list(_attempt_timing_records(attempt))
        workflow = next(
            (
                record
                for record in reversed(records)
                if record.get("scope") == "workflow_dataset"
                and record.get("started_at")
                and record.get("finished_at")
                and record.get("elapsed_sec") is not None
            ),
            None,
        )
        if workflow is not None:
            timing = dict(workflow)
            timing["scope"] = "partition_execution"
            timing["start_condition"] = "workflow_started"
            timing["end_condition"] = "output_committed"
            return timing
    return None


def _partition_worker_timing(attempts: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return the actual worker execution window: first start to last finish."""
    for attempt in reversed(attempts):
        if str(attempt.get("status") or "") != "succeeded":
            continue
        workers = [
            record
            for record in _attempt_timing_records(attempt)
            if str(record.get("scope") or "").endswith("_worker")
            and record.get("started_at")
            and record.get("finished_at")
        ]
        dated: list[tuple[datetime, datetime]] = []
        for record in workers:
            started = _parse_timing_datetime(record.get("started_at"))
            finished = _parse_timing_datetime(record.get("finished_at"))
            if started is not None and finished is not None and finished >= started:
                dated.append((started, finished))
        if not dated:
            continue
        started = min(item[0] for item in dated)
        finished = max(item[1] for item in dated)
        return {
            "schema_version": 1,
            "scope": "partition_workers",
            "started_at": _format_timing_datetime(started),
            "finished_at": _format_timing_datetime(finished),
            "elapsed_sec": round((finished - started).total_seconds(), 6),
            "start_condition": "first_worker_started",
            "end_condition": "last_worker_finished",
            "worker_count": len(dated),
            "attributes": {
                "worker_scopes": sorted({str(record.get("scope")) for record in workers}),
            },
        }
    return None


_PARTITION_METHOD_TIMING_SCOPES = {
    "logical": {
        "batch_driver": "logical_batch_driver",
        "driver": "logical_driver",
        "worker": "logical_worker",
    },
    "entity": {
        "batch_driver": "raster_batch_driver",
        "driver": "raster_driver",
        "worker": "raster_worker",
    },
}
_CARBON_DRIVER_SCOPE = "carbon_driver"
_CARBON_WORKER_SCOPE = "carbon_worker"


def _dedupe_timing_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop repeated timing attachments without merging distinct records."""
    unique: list[dict[str, Any]] = []
    seen: set[str] = set()
    for record in records:
        try:
            key = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
        except (TypeError, ValueError):
            key = repr(record)
        if key in seen:
            continue
        seen.add(key)
        unique.append(record)
    return unique


def _timing_elapsed_sec(record: dict[str, Any]) -> float | None:
    value = record.get("elapsed_sec")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    elapsed = float(value)
    return elapsed if elapsed >= 0.0 else None


def _timing_attribute_number(record: dict[str, Any], *names: str) -> float | int | None:
    attributes = record.get("attributes") if isinstance(record.get("attributes"), dict) else {}
    for name in names:
        value = attributes.get(name, record.get(name))
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        if float(value) >= 0.0:
            return value
    return None


def _timing_counter(record: dict[str, Any], name: str) -> int | None:
    counters = record.get("counters") if isinstance(record.get("counters"), dict) else {}
    value = counters.get(name)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    count = int(value)
    return count if count >= 0 else None


def _timing_partition_method(record: dict[str, Any]) -> str | None:
    attributes = record.get("attributes") if isinstance(record.get("attributes"), dict) else {}
    declared = str(attributes.get("partition_method") or "").strip().lower()
    if declared in _PARTITION_METHOD_TIMING_SCOPES:
        return declared
    scope = str(record.get("scope") or "")
    for method, scopes in _PARTITION_METHOD_TIMING_SCOPES.items():
        if scope in {scopes["batch_driver"], scopes["driver"], scopes["worker"]}:
            return method
    return None


def _attempt_runner_result(attempt: dict[str, Any]) -> dict[str, Any] | None:
    result = attempt.get("runner_result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except json.JSONDecodeError:
            return None
    return result if isinstance(result, dict) else None


def _dataset_scene_ids(dataset: dict[str, Any]) -> list[str]:
    """Return the scene ids declared by one runner_result dataset entry."""
    scene_ids: list[str] = []
    entries = dataset.get("scenes")
    if isinstance(entries, list):
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            scene_id = str(entry.get("scene_id") or entry.get("scene_key") or "").strip()
            if scene_id:
                scene_ids.append(scene_id)
    scene_id = str(dataset.get("scene_id") or "").strip()
    if scene_id:
        scene_ids.append(scene_id)
    return scene_ids


def _partition_scene_count(result: dict[str, Any] | None) -> int | None:
    """Count distinct dataset scenes when the runner result carries scene metadata."""
    if not isinstance(result, dict):
        return None
    datasets = result.get("datasets")
    if not isinstance(datasets, list) or not datasets:
        return None
    scenes: set[tuple[str, str]] = set()
    for index, dataset in enumerate(datasets):
        if not isinstance(dataset, dict):
            continue
        dataset_id = str(dataset.get("dataset_id") or index)
        for scene_id in _dataset_scene_ids(dataset):
            scenes.add((dataset_id, scene_id))
    return len(scenes) if scenes else None


def _timing_record_key(record: dict[str, Any]) -> str:
    try:
        return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        return repr(record)


def _entity_worker_records(value: Any) -> list[dict[str, Any]]:
    return _dedupe_timing_records([
        record
        for record in _timing_records(value)
        if str(record.get("scope") or "") == _PARTITION_METHOD_TIMING_SCOPES["entity"]["worker"]
        and _timing_partition_method(record) == "entity"
    ])


def _entity_scene_timings(
    result: dict[str, Any] | None,
    *,
    entity_workers: list[dict[str, Any]],
    task_count: int | None,
    single_scene_elapsed: float | None,
    scene_count: int | None,
) -> list[dict[str, Any]] | None:
    """Return per-scene entity compute unions only for fully mapped scene batches.

    Batch units are matched to the dataset's ``scenes`` array by the unit driver's
    ``batch_unit_index`` (global across the entity payloads passed to one batch
    run), never by list position alone.  Missing, duplicate or out-of-range
    driver indexes, failed scenes, incomplete worker evidence, or unaccounted
    entity workers make the mapping untrustworthy and omit this field.
    """
    if not isinstance(result, dict):
        return None
    unique_workers = _dedupe_timing_records(entity_workers)
    if not unique_workers or task_count != len(unique_workers):
        return None
    datasets = result.get("datasets")
    if not isinstance(datasets, list) or not datasets:
        return None

    entity_scopes = _PARTITION_METHOD_TIMING_SCOPES["entity"]
    mapped_units: dict[str, list[dict[str, Any]]] = {}
    scene_sources: dict[str, int] = {}
    mapped_workers: list[dict[str, Any]] = []
    expected_batch_unit_count: int | None = None
    unit_offset = 0
    mapped_datasets = 0

    for dataset_index, dataset in enumerate(datasets):
        if not isinstance(dataset, dict):
            return None
        timings = dataset.get("timings")
        dataset_records = list(_timing_records(timings)) if timings is not None else []
        is_entity = any(
            _timing_partition_method(record) == "entity"
            and str(record.get("scope") or "") in {
                entity_scopes["batch_driver"],
                entity_scopes["driver"],
                entity_scopes["worker"],
            }
            for record in dataset_records
        )
        if not is_entity:
            continue
        mapped_datasets += 1
        if dataset.get("status") not in (None, "completed"):
            return None
        scenes = dataset.get("scenes")
        if not isinstance(scenes, list) or not scenes:
            return None
        if not isinstance(timings, dict):
            return None
        units = timings.get("units")
        if not isinstance(units, list) or len(units) != len(scenes):
            return None

        scene_ids: list[str] = []
        for scene in scenes:
            if not isinstance(scene, dict):
                return None
            if scene.get("status") not in (None, "completed"):
                return None
            scene_id = str(scene.get("scene_id") or scene.get("scene_key") or "").strip()
            if not scene_id:
                return None
            owner = scene_sources.get(scene_id)
            if owner is not None and owner != dataset_index:
                return None
            scene_sources[scene_id] = dataset_index
            scene_ids.append(scene_id)

        unit_by_index: dict[int, dict[str, Any]] = {}
        for unit in units:
            if not isinstance(unit, dict):
                return None
            driver = unit.get("driver")
            if not isinstance(driver, dict):
                return None
            if str(driver.get("scope") or "") != entity_scopes["driver"]:
                return None
            if _timing_partition_method(driver) != "entity":
                return None
            attributes = driver.get("attributes")
            if not isinstance(attributes, dict):
                return None
            unit_index = attributes.get("batch_unit_index")
            unit_count = attributes.get("batch_unit_count")
            if isinstance(unit_index, bool) or not isinstance(unit_index, int) or unit_index < 0:
                return None
            if unit_index in unit_by_index:
                return None
            if unit_count is not None:
                if isinstance(unit_count, bool) or not isinstance(unit_count, int) or unit_count <= 0:
                    return None
                if expected_batch_unit_count is None:
                    expected_batch_unit_count = unit_count
                elif expected_batch_unit_count != unit_count:
                    return None
            unit_by_index[unit_index] = unit

        expected_indices = set(range(unit_offset, unit_offset + len(scenes)))
        if set(unit_by_index) != expected_indices:
            return None

        dataset_unit_workers: list[dict[str, Any]] = []
        for scene_position, scene_id in enumerate(scene_ids):
            unit = unit_by_index[unit_offset + scene_position]
            workers = unit.get("workers")
            if not isinstance(workers, list) or not workers:
                return None
            validated_workers: list[dict[str, Any]] = []
            for worker in workers:
                if not isinstance(worker, dict):
                    return None
                if str(worker.get("scope") or "") != entity_scopes["worker"]:
                    return None
                if _timing_partition_method(worker) != "entity":
                    return None
                validated_workers.append(worker)
            dataset_unit_workers.extend(validated_workers)
            mapped_units.setdefault(scene_id, []).extend(validated_workers)
        mapped_workers.extend(dataset_unit_workers)

        dataset_workers = _entity_worker_records(timings)
        unit_workers = _dedupe_timing_records(dataset_unit_workers)
        if sorted(_timing_record_key(record) for record in dataset_workers) != sorted(
            _timing_record_key(record) for record in unit_workers
        ):
            return None
        unit_offset += len(scenes)

    if mapped_datasets:
        if expected_batch_unit_count is not None and expected_batch_unit_count != unit_offset:
            return None
        if sorted(_timing_record_key(record) for record in _dedupe_timing_records(mapped_workers)) != sorted(
            _timing_record_key(record) for record in unique_workers
        ):
            return None
        scene_timings: list[dict[str, Any]] = []
        for scene_id, workers in mapped_units.items():
            compute_window = entity_compute_window(_dedupe_timing_records(workers))
            if compute_window is None or compute_window[2] <= 0.0:
                return None
            scene_timings.append({
                "scene_id": scene_id,
                "elapsed_sec": round(compute_window[2], 6),
            })
        return scene_timings or None

    # Compatibility result shape: scene metadata sits beside top-level timing records.
    if scene_count != 1 or single_scene_elapsed is None:
        return None
    scene_ids: set[str] = set()
    for dataset in datasets:
        if not isinstance(dataset, dict):
            return None
        if dataset.get("status") not in (None, "completed"):
            return None
        entries = dataset.get("scenes")
        if isinstance(entries, list):
            for entry in entries:
                if isinstance(entry, dict) and entry.get("status") not in (None, "completed"):
                    return None
        scene_ids.update(_dataset_scene_ids(dataset))
    if len(scene_ids) != 1:
        return None
    return [{
        "scene_id": next(iter(scene_ids)),
        "elapsed_sec": round(float(single_scene_elapsed), 6),
    }]


def _carbon_scene_compute_timings(
    result: dict[str, Any] | None,
    workers: list[dict[str, Any]],
) -> list[dict[str, Any]] | None:
    """Return per-scene carbon compute unions when scene ownership is complete."""
    if not isinstance(result, dict) or not workers:
        return None
    datasets = result.get("datasets")
    if isinstance(datasets, list):
        if not datasets:
            return None
        dataset_entries = [dataset for dataset in datasets if isinstance(dataset, dict)]
        if len(dataset_entries) != len(datasets):
            return None
    elif isinstance(result.get("scenes"), list):
        dataset_entries = [result]
    else:
        dataset_entries = []

    worker_datasets = {
        str(
            (worker.get("attributes") if isinstance(worker.get("attributes"), dict) else {}).get("dataset_id")
            or worker.get("dataset_id")
            or ""
        ).strip()
        for worker in workers
    }
    worker_datasets.discard("")
    declared_order: list[str] = []
    declared_owner: dict[str, str] = {}
    for dataset_index, dataset in enumerate(dataset_entries):
        dataset_id = str(dataset.get("dataset_id") or dataset_index)
        if worker_datasets and dataset_id not in worker_datasets:
            continue
        scenes = dataset.get("scenes")
        if scenes is None:
            continue
        if not isinstance(scenes, list):
            return None
        for scene in scenes:
            if not isinstance(scene, dict):
                return None
            if scene.get("status") not in (None, "completed"):
                return None
            scene_id = str(scene.get("scene_id") or scene.get("scene_key") or "").strip()
            if not scene_id:
                return None
            owner = declared_owner.get(scene_id)
            if owner is not None and owner != dataset_id:
                return None
            if owner is None:
                declared_order.append(scene_id)
                declared_owner[scene_id] = dataset_id

    grouped: dict[str, list[dict[str, Any]]] = {}
    worker_dataset_ids: dict[str, str] = {}
    for worker in workers:
        attributes = worker.get("attributes") if isinstance(worker.get("attributes"), dict) else {}
        scene_id = str(attributes.get("scene_id") or worker.get("scene_id") or "").strip()
        if not scene_id:
            return None
        if declared_owner and scene_id not in declared_owner:
            return None
        dataset_id = str(attributes.get("dataset_id") or worker.get("dataset_id") or "").strip()
        if dataset_id:
            previous = worker_dataset_ids.setdefault(scene_id, dataset_id)
            if previous != dataset_id:
                return None
            owner = declared_owner.get(scene_id)
            if owner is not None and owner != dataset_id:
                return None
        grouped.setdefault(scene_id, []).append(worker)

    if declared_owner:
        if set(grouped) != set(declared_order):
            return None
        order = declared_order
    else:
        order = sorted(grouped)
    scene_timings: list[dict[str, Any]] = []
    for scene_id in order:
        window = carbon_compute_window(grouped[scene_id])
        if window is None:
            return None
        started, finished, elapsed = window
        scene_timings.append({
            "scene_id": scene_id,
            "elapsed_sec": round(elapsed, 6),
            "started_at": _format_timing_datetime(started),
            "finished_at": _format_timing_datetime(finished),
        })
    return scene_timings or None


def _carbon_compute_timing_fields(
    result: dict[str, Any] | None,
    workers: list[dict[str, Any]],
    drivers: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build additive pure-compute fields only for a purely carbon logical entry."""
    if not workers or any(str(record.get("scope") or "") != _CARBON_WORKER_SCOPE for record in workers):
        return {}
    if any(str(record.get("scope") or "") != _CARBON_DRIVER_SCOPE for record in drivers):
        return {}
    carbon_workers = _dedupe_timing_records(workers)
    if not carbon_workers:
        return {}
    window = carbon_compute_window(carbon_workers)
    fields: dict[str, Any] = {
        "compute_basis": "carbon_compute_union",
        "compute_started_at": None,
        "compute_finished_at": None,
        "compute_elapsed_sec": None,
        "compute_worker_count": len(carbon_workers),
        "compute_scene_timings": _carbon_scene_compute_timings(result, carbon_workers),
    }
    if window is not None:
        started, finished, elapsed = window
        fields["compute_started_at"] = _format_timing_datetime(started)
        fields["compute_finished_at"] = _format_timing_datetime(finished)
        fields["compute_elapsed_sec"] = round(elapsed, 6)
    return fields


def _method_timing_entry(
    method: str,
    records: list[dict[str, Any]],
    *,
    batch_scope: str,
    scene_count: int | None,
    result: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    scopes = _PARTITION_METHOD_TIMING_SCOPES[method]
    method_records = [record for record in records if _timing_partition_method(record) == method]
    worker_scopes = {scopes["worker"]}
    individual_driver_scopes = {scopes["driver"]}
    if method == "logical":
        worker_scopes.add(_CARBON_WORKER_SCOPE)
        individual_driver_scopes.add(_CARBON_DRIVER_SCOPE)
    drivers = [
        record for record in method_records
        if str(record.get("scope") or "") in {scopes["batch_driver"], *individual_driver_scopes}
    ]
    workers = [
        record for record in method_records
        if str(record.get("scope") or "") in worker_scopes
    ]
    if not drivers and not workers:
        return None

    batch_drivers = [record for record in drivers if str(record.get("scope") or "") == scopes["batch_driver"]]
    selected_drivers = batch_drivers or [
        record for record in drivers
        if str(record.get("scope") or "") in individual_driver_scopes
    ]

    driver_started: list[datetime] = []
    driver_finished: list[datetime] = []
    for record in selected_drivers:
        started = _parse_timing_datetime(record.get("started_at"))
        finished = _parse_timing_datetime(record.get("finished_at"))
        if started is not None:
            driver_started.append(started)
        if finished is not None:
            driver_finished.append(finished)

    driver_elapsed_values = [_timing_elapsed_sec(record) for record in selected_drivers]
    if selected_drivers and all(value is not None for value in driver_elapsed_values):
        driver_elapsed = round(sum(float(value) for value in driver_elapsed_values), 6)
    else:
        driver_elapsed = None

    worker_started: list[datetime] = []
    worker_finished: list[datetime] = []
    for record in workers:
        started = _parse_timing_datetime(record.get("started_at"))
        finished = _parse_timing_datetime(record.get("finished_at"))
        if started is not None and finished is not None and finished >= started:
            worker_started.append(started)
            worker_finished.append(finished)
    worker_window_start = min(worker_started) if worker_started else None
    worker_window_finish = max(worker_finished) if worker_finished else None
    worker_elapsed = (
        round((worker_window_finish - worker_window_start).total_seconds(), 6)
        if worker_window_start is not None and worker_window_finish is not None
        else None
    )
    primary_started: datetime | None = None
    primary_finished: datetime | None = None
    compute_window = None
    if method == "entity":
        compute_window = entity_compute_window(workers)
        primary_elapsed = None
        if compute_window is not None and compute_window[2] > 0.0:
            primary_started, primary_finished, union_elapsed = compute_window
            if batch_scope == "single_scene":
                primary_elapsed = union_elapsed
        basis = "entity_compute_union"
        start_condition = "first_entity_compute_started"
        end_condition = "last_entity_compute_finished"
    else:
        primary_elapsed = None
        basis = "driver_compute_diagnostic"
        start_condition = None
        end_condition = None

    driver_task_counts: list[int | None] = []
    for record in selected_drivers:
        completed = _timing_counter(record, "ray_task_completed_count")
        driver_task_counts.append(
            completed if completed is not None else _timing_counter(record, "ray_task_submit_count")
        )
    if selected_drivers and all(count is not None for count in driver_task_counts):
        task_count = sum(int(count) for count in driver_task_counts)
    else:
        task_count = len(workers)
    if task_count != len(workers):
        primary_elapsed = None

    scene_timings = None
    if method == "entity":
        scene_timings = _entity_scene_timings(
            result,
            entity_workers=workers,
            task_count=task_count,
            single_scene_elapsed=primary_elapsed,
            scene_count=scene_count,
        )

    peaks = [
        value for value in (
            _timing_attribute_number(record, "in_flight_peak") for record in selected_drivers
        )
        if value is not None
    ]
    budgets = [
        value for value in (
            _timing_attribute_number(record, "in_flight_budget", "max_in_flight") for record in selected_drivers
        )
        if value is not None
    ]
    timing = {
        "schema_version": 1,
        "scope": "partition_method",
        "partition_method": method,
        "batch_scope": batch_scope,
        "scene_count": scene_count,
        "started_at": (
            _format_timing_datetime(primary_started)
            if primary_elapsed is not None and primary_started is not None
            else None
        ),
        "finished_at": (
            _format_timing_datetime(primary_finished)
            if primary_elapsed is not None and primary_finished is not None
            else None
        ),
        "driver_started_at": _format_timing_datetime(min(driver_started)) if driver_started else None,
        "driver_finished_at": _format_timing_datetime(max(driver_finished)) if driver_finished else None,
        "elapsed_sec": primary_elapsed,
        "basis": basis,
        "start_condition": start_condition,
        "end_condition": end_condition,
        "driver_elapsed_sec": driver_elapsed,
        "driver_scopes": sorted({str(record.get("scope")) for record in selected_drivers}),
        "driver_count": len(selected_drivers),
        "worker_started_at": _format_timing_datetime(worker_window_start) if worker_window_start else None,
        "worker_finished_at": _format_timing_datetime(worker_window_finish) if worker_window_finish else None,
        "worker_elapsed_sec": worker_elapsed,
        "worker_count": len(workers),
        "task_count": task_count,
        "in_flight_peak": max(peaks) if peaks else None,
        "in_flight_budget": max(budgets) if budgets else None,
    }
    if compute_window is not None and task_count == len(workers):
        # A multi-scene union is a batch metric, never a single-scene SLA sample.
        timing["batch_elapsed_sec"] = compute_window[2]
    if scene_timings is not None:
        timing["scene_timings"] = scene_timings
    if method == "logical":
        timing.update(_carbon_compute_timing_fields(result, workers, selected_drivers))
    return timing


def _partition_method_timings(attempts: list[dict[str, Any]]) -> dict[str, dict[str, Any] | None]:
    """Return separate logical/entity driver and worker timings for the active attempt."""
    for attempt in reversed(attempts):
        if str(attempt.get("status") or "") != "succeeded":
            continue
        result = _attempt_runner_result(attempt)
        records = _dedupe_timing_records(list(_timing_records(result))) if result is not None else []
        has_logical = any(_timing_partition_method(record) == "logical" for record in records)
        has_entity = any(_timing_partition_method(record) == "entity" for record in records)
        if not has_logical and not has_entity:
            continue
        mixed = has_logical and has_entity
        scene_count = _partition_scene_count(result)
        if mixed:
            batch_scope = "mixed_method_batch"
        elif scene_count is not None and scene_count > 1:
            batch_scope = "multi_scene_batch"
        elif scene_count == 1:
            batch_scope = "single_scene"
        else:
            batch_scope = "unknown_scope"
        logical = _method_timing_entry(
            "logical", records, batch_scope=batch_scope, scene_count=scene_count, result=result,
        )
        entity = _method_timing_entry(
            "entity", records, batch_scope=batch_scope, scene_count=scene_count, result=result,
        )
        if logical is None and entity is None:
            continue
        if logical and entity and entity.get("batch_elapsed_sec") is not None:
            raster = [r for r in records if r.get("scope") == "raster_worker"]
            if logical.get("compute_basis") == "carbon_compute_union":
                # Carbon pure-compute intervals replace its wall window so
                # downloads, parsing and waits never enter the mixed union.
                carbon_workers = [
                    record for record in records
                    if str(record.get("scope") or "") == _CARBON_WORKER_SCOPE
                    and _timing_partition_method(record) == "logical"
                ]
                carbon_intervals = carbon_compute_intervals(carbon_workers)
                combined = (
                    entity_compute_window(raster, extra_intervals=carbon_intervals)
                    if carbon_intervals else None
                )
            else:
                # Merge the logical worker window with raster computation, excluding idle gaps.
                start = _parse_timing_datetime(logical["worker_started_at"])
                end = _parse_timing_datetime(logical["worker_finished_at"])
                combined = (
                    entity_compute_window(raster, logical_window=(start, end))
                    if start and end and end > start and logical["worker_count"] == logical["task_count"]
                    else None
                )
            if combined:
                entity["combined_elapsed_sec"] = combined[2]
        return {"logical": logical, "entity": entity}
    return {"logical": None, "entity": None}


def _partition_compute_timing(attempts: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return Ray partition execution time without output persistence phases."""
    for attempt in reversed(attempts):
        if str(attempt.get("status") or "") != "succeeded":
            continue
        records = list(_attempt_timing_records(attempt))
        # Batch drivers cover the complete set of units.  If a legacy or
        # single-unit result has no batch driver, use its individual drivers.
        drivers = [
            record for record in records
            if str(record.get("scope") or "").endswith("_batch_driver")
        ]
        if not drivers:
            drivers = [
                record for record in records
                if str(record.get("scope") or "").endswith("_driver")
                and record.get("scope") != "ray_job_driver"
            ]
        if drivers:
            return _rename_timing(
                _combine_timing_records(drivers),
                scope="partition_compute",
                start_condition="partition_driver_started",
                end_condition="partition_driver_completed",
            )
    return None


_PARTITION_WRITE_PHASES = (
    "opengauss.record_output_chunks",
    "opengauss.verify_output_chunks",
    "opengauss.promote_logical_staging",
    "opengauss.complete_output",
)


def _partition_write_timing(attempts: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return output persistence time measured by the OpenGauss workflow phases."""
    for attempt in reversed(attempts):
        if str(attempt.get("status") or "") != "succeeded":
            continue
        records = [
            record for record in _attempt_timing_records(attempt)
            if record.get("scope") == "workflow_dataset"
        ]
        phases: dict[str, dict[str, float | int]] = {}
        for record in records:
            record_phases = record.get("phases")
            if not isinstance(record_phases, dict):
                continue
            for name in _PARTITION_WRITE_PHASES:
                phase = record_phases.get(name)
                if not isinstance(phase, dict):
                    continue
                elapsed = phase.get("elapsed_sec")
                if not isinstance(elapsed, (int, float)):
                    continue
                current = phases.setdefault(name, {"elapsed_sec": 0.0, "count": 0})
                current["elapsed_sec"] = float(current["elapsed_sec"]) + max(0.0, float(elapsed))
                current["count"] = int(current["count"]) + int(phase.get("count") or 1)
        if not phases:
            continue
        normalized_phases = {
            name: {
                "elapsed_sec": round(float(value["elapsed_sec"]), 6),
                "count": int(value["count"]),
            }
            for name, value in phases.items()
        }
        return {
            "schema_version": 1,
            "scope": "partition_write",
            "started_at": None,
            "finished_at": None,
            "elapsed_sec": round(sum(item["elapsed_sec"] for item in normalized_phases.values()), 6),
            "start_condition": "output_write_started",
            "end_condition": "output_committed",
            "phases": normalized_phases,
            "attributes": {"dataset_count": len(records)},
        }
    return None


def _attempt_timing_records(attempt: dict[str, Any]):
    result = attempt.get("runner_result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except json.JSONDecodeError:
            result = None
    yield from _timing_records(result)


def _combine_timing_records(records: list[dict[str, Any]]) -> dict[str, Any]:
    if len(records) == 1:
        return dict(records[0])
    dated = []
    for record in records:
        started = _parse_timing_datetime(record.get("started_at"))
        finished = _parse_timing_datetime(record.get("finished_at"))
        if started is not None and finished is not None and finished >= started:
            dated.append((started, finished))
    elapsed = max(
        (float(record.get("elapsed_sec")) for record in records if isinstance(record.get("elapsed_sec"), (int, float))),
        default=0.0,
    )
    combined: dict[str, Any] = {
        "schema_version": 1,
        "started_at": None,
        "finished_at": None,
        "elapsed_sec": round(elapsed, 6),
        "attributes": {"driver_count": len(records), "driver_scopes": sorted({str(record.get("scope")) for record in records})},
    }
    if dated:
        started = min(item[0] for item in dated)
        finished = max(item[1] for item in dated)
        combined["started_at"] = _format_timing_datetime(started)
        combined["finished_at"] = _format_timing_datetime(finished)
        combined["elapsed_sec"] = round((finished - started).total_seconds(), 6)
    return combined


def _rename_timing(
    timing: dict[str, Any],
    *,
    scope: str,
    start_condition: str,
    end_condition: str,
) -> dict[str, Any]:
    timing = dict(timing)
    timing["scope"] = scope
    timing["start_condition"] = start_condition
    timing["end_condition"] = end_condition
    return timing


def _parse_timing_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_timing_datetime(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _timing_records(value: Any):
    if isinstance(value, dict):
        if isinstance(value.get("scope"), str):
            yield value
        for child in value.values():
            yield from _timing_records(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from _timing_records(child)


def _partition_draft(row: dict[str, Any]) -> dict[str, Any]:
    value = dict(row)
    for key in ("source_load_batch_ids", "selection"):
        if isinstance(value.get(key), str):
            value[key] = json.loads(value[key])
    return value


def _error_text(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, dict):
        return str(value.get("message") or value.get("code") or "partition task failed")
    return str(value)


def _source_format(uri: str) -> str:
    lowered = uri.lower()
    if lowered.endswith(".sif"):
        return "sif"
    if lowered.endswith((".h5", ".hdf", ".hdf5")):
        return "hdf5"
    return "netcdf"


def _iso(value: Any) -> str:
    if value in {None, ""}:
        return ""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    return str(value)


def _json_object(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        parsed = json.loads(value)
        if isinstance(parsed, dict):
            return parsed
    raise ValueError("expected JSON object")


def _json_string_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return []
    elif isinstance(value, (list, tuple)):
        parsed = list(value)
    else:
        return []
    return [str(item) for item in parsed if str(item).strip()]


def _partition_submissions(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group the submission rows of one record, newest last, with their outputs."""
    submissions: list[dict[str, Any]] = []
    by_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        submission_id = str(row["submission_id"])
        entry = by_id.get(submission_id)
        if entry is None:
            entry = {
                "submission_id": submission_id,
                "attempt_no": int(row.get("attempt_no") or 0),
                "requested_run_id": str(row.get("requested_run_id") or ""),
                "requested_by": str(row.get("requested_by") or "system"),
                "status": str(row.get("status") or "queued"),
                "parameters": _json_object(row.get("parameters")),
                "changes": _json_object(row.get("changes")),
                "task_ids": _json_string_list(row.get("task_ids")),
                "error_message": row.get("error_message"),
                "created_at": row.get("created_at"),
                "started_at": row.get("started_at"),
                "finished_at": row.get("finished_at"),
                "outputs": [],
            }
            by_id[submission_id] = entry
            submissions.append(entry)
        if row.get("output_version"):
            entry["outputs"].append({
                "dataset_id": str(row.get("output_dataset_id") or ""),
                "output_version": str(row["output_version"]),
                "grid_type": row.get("grid_type"),
                "grid_level": row.get("requested_grid_level"),
                "status": row.get("output_status"),
                "grid_cell_count": int(row.get("grid_cell_count") or 0),
                "quality_status": row.get("quality_status"),
                "quality_completed_at": row.get("quality_completed_at"),
            })
    return submissions


def _all(cursor: Any) -> list[dict[str, Any]]:
    columns = [item.name if hasattr(item, "name") else item[0] for item in cursor.description or ()]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _one(cursor: Any) -> dict[str, Any] | None:
    row = cursor.fetchone()
    if row is None:
        return None
    columns = [item.name if hasattr(item, "name") else item[0] for item in cursor.description or ()]
    return dict(zip(columns, row))
