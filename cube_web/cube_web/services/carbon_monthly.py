from __future__ import annotations

import math
from typing import Any

import psycopg
from psycopg.rows import dict_row

from cube_split import runtime_config

_NUMBER_RE = r"^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$"
_XCO2_TOLERANCE = 1e-12


def _float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def get_carbon_monthly_aggregates(
    *,
    dataset_id: str,
    output_version: str | None = None,
    month: str | None = None,
    satellite: str | None = None,
    page: int = 1,
    page_size: int = 20,
    dsn: str | None = None,
) -> dict[str, Any]:
    """Return monthly XCO2 aggregate checks derived from partition index attributes.

    The carbon partition index carries the source record's XCO2, observation
    time, position, source index and optional weight.  Using partition indexes
    directly lets the page work before ingest has copied observations into
    ``rs_carbon_observation_fact`` as well as after ingest.
    """
    if not str(dataset_id or "").strip():
        raise ValueError("dataset_id is required")
    try:
        page = int(page)
        page_size = int(page_size)
    except (TypeError, ValueError) as exc:
        raise ValueError("page 和 page_size 必须是整数") from exc
    page = max(1, page)
    page_size = min(200, max(1, page_size))
    database_dsn = dsn or runtime_config.postgres_dsn()
    if not database_dsn:
        raise ValueError("database is not configured")

    with psycopg.connect(database_dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT dataset_id, dataset_title, data_type, product_type, batch_id, current_output_version "
                "FROM partition_datasets WHERE dataset_id=%s",
                (dataset_id,),
            )
            dataset = cur.fetchone()
            if not dataset:
                raise ValueError("碳卫星数据集不存在")
            if str(dataset.get("data_type") or "") != "carbon":
                raise ValueError("数据集不是碳卫星数据")
            cur.execute(
                "SELECT o.output_version, o.grid_type, o.requested_grid_level, o.counts, "
                "o.created_at, o.completed_at, "
                "COALESCE((SELECT string_agg(DISTINCT g.partition_run_id, ',') "
                "FROM partition_data_unit_grid_status g "
                "WHERE g.dataset_id=o.dataset_id AND g.output_version=o.output_version), '') AS partition_run_ids, "
                "COALESCE((SELECT q.status FROM partition_quality_runs q "
                "WHERE q.dataset_id=o.dataset_id AND q.output_version=o.output_version "
                "ORDER BY q.quality_sequence DESC LIMIT 1), '') AS quality_status "
                "FROM partition_output_versions o WHERE o.dataset_id=%s "
                "ORDER BY o.created_at DESC NULLS LAST, o.output_version DESC",
                (dataset_id,),
            )
            version_rows = cur.fetchall()
            versions: list[dict[str, Any]] = []
            for row in version_rows:
                run_ids = [item for item in str(row.get("partition_run_ids") or "").split(",") if item]
                versions.append(
                    {
                        "output_version": row["output_version"],
                        "batch_id": run_ids[0] if run_ids else None,
                        "partition_run_ids": run_ids,
                        "grid_type": row["grid_type"],
                        "grid_level": row["requested_grid_level"],
                        "counts": row.get("counts") or {},
                        "quality_status": row.get("quality_status") or None,
                        "created_at": row.get("created_at"),
                        "completed_at": row.get("completed_at"),
                    }
                )
            if not versions:
                raise ValueError("该碳卫星数据集还没有剖分输出")

            requested_version = str(output_version or "").strip() or str(dataset.get("current_output_version") or "").strip()
            selected = next((item for item in versions if item["output_version"] == requested_version), None)
            if selected is None:
                if requested_version:
                    raise ValueError("指定的输出版本不存在")
                selected = versions[0]
            version = selected["output_version"]

            cur.execute(
                "SELECT DISTINCT to_char(acquisition_time AT TIME ZONE 'UTC', 'YYYY-MM') AS month "
                "FROM partition_indexes WHERE dataset_id=%s AND output_version=%s "
                "AND acquisition_time IS NOT NULL AND attributes ? 'xco2' "
                "AND attributes->>'xco2' ~ %s ORDER BY month",
                (dataset_id, version, _NUMBER_RE),
            )
            months = [row["month"] for row in cur.fetchall() if row.get("month")]
            selected_month = str(month or "").strip() or (months[-1] if months else None)

            cur.execute(
                "SELECT DISTINCT NULLIF(attributes->>'satellite', '') AS satellite "
                "FROM partition_indexes WHERE dataset_id=%s AND output_version=%s "
                "AND attributes ? 'xco2' ORDER BY satellite",
                (dataset_id, version),
            )
            satellites = [row["satellite"] for row in cur.fetchall() if row.get("satellite")]
            selected_satellite = str(satellite or "").strip()
            if selected_satellite and satellites and selected_satellite not in satellites:
                selected_satellite = satellites[0]
            elif not selected_satellite and satellites:
                selected_satellite = satellites[0]

            rows: list[dict[str, Any]] = []
            agg_params: tuple[Any, ...] = ()
            if selected_month and (selected_satellite or not satellites):
                agg_params = (
                    _NUMBER_RE,
                    _NUMBER_RE,
                    dataset_id,
                    version,
                    selected_month,
                    selected_satellite,
                    selected_satellite,
                )
            base_cte = f"""
                    WITH idx AS (
                        SELECT
                            COALESCE(NULLIF(i.attributes->>'satellite', ''), '未知') AS satellite,
                            to_char(i.acquisition_time AT TIME ZONE 'UTC', 'YYYY-MM') AS month,
                            i.grid_type,
                            i.grid_level,
                            i.space_code,
                            i.st_code,
                            i.acquisition_time,
                            CASE WHEN (i.attributes->>'xco2') ~ %s
                                 THEN (i.attributes->>'xco2')::double precision END AS xco2,
                            CASE WHEN (i.attributes->>'weight') ~ %s
                                 THEN (i.attributes->>'weight')::double precision ELSE 1.0 END AS weight
                        FROM partition_indexes i
                        WHERE i.dataset_id=%s AND i.output_version=%s
                          AND i.acquisition_time IS NOT NULL
                          AND i.attributes ? 'xco2'
                          AND to_char(i.acquisition_time AT TIME ZONE 'UTC', 'YYYY-MM')=%s
                          AND (%s::text IS NULL OR COALESCE(NULLIF(i.attributes->>'satellite', ''), '未知')=%s::text)
                    ),
                    valid AS (
                        SELECT *, CASE
                            WHEN xco2 IS NOT NULL AND xco2 = xco2
                                 AND xco2 NOT IN ('Infinity'::double precision, '-Infinity'::double precision)
                            THEN xco2 END AS valid_xco2
                        FROM idx
                    ),
                    cell_agg AS (
                        SELECT
                            satellite, month, grid_type, grid_level, space_code,
                            MIN(st_code) AS st_code,
                            COUNT(*)::bigint AS index_count,
                            COUNT(*) FILTER (WHERE valid_xco2 IS NOT NULL)::bigint AS valid_count,
                            COUNT(*) FILTER (WHERE valid_xco2 IS NULL)::bigint AS missing_count,
                            COALESCE(SUM(weight) FILTER (WHERE valid_xco2 IS NOT NULL), 0)::double precision AS weight,
                            COALESCE(SUM(valid_xco2 * weight) FILTER (WHERE valid_xco2 IS NOT NULL), 0)::double precision AS weighted_sum,
                            COALESCE(SUM(valid_xco2) FILTER (WHERE valid_xco2 IS NOT NULL), 0)::double precision AS valid_sum,
                            (SUM(valid_xco2 * weight) FILTER (WHERE valid_xco2 IS NOT NULL)
                             / NULLIF(SUM(weight) FILTER (WHERE valid_xco2 IS NOT NULL), 0))::double precision AS aggregate_xco2,
                            AVG(valid_xco2) FILTER (WHERE valid_xco2 IS NOT NULL)::double precision AS reference_xco2,
                            MIN(acquisition_time) AS time_start,
                            MAX(acquisition_time) AS time_end
                        FROM valid
                        GROUP BY satellite, month, grid_type, grid_level, space_code
                    ),
                    scored AS (
                        SELECT cell_agg.*,
                               CASE
                                   WHEN aggregate_xco2 IS NULL OR reference_xco2 IS NULL THEN 0
                                   WHEN ABS(aggregate_xco2 - reference_xco2) <= {_XCO2_TOLERANCE} THEN 1
                                   ELSE -1
                               END AS consistent_flag
                        FROM cell_agg
                    )
            """
            total_cells = 0
            consistent_count = 0
            inconsistent_count = 0
            total_index = total_valid = total_missing = 0
            total_weight = 0.0
            weighted_sum = 0.0
            reference_sum = 0.0
            if agg_params:
                # 全局汇总仍统计当前批次/月份/卫星的全部格网；分页只影响下面取回的格网明细行。
                cur.execute(
                    base_cte
                    + """
                    SELECT
                        COUNT(*)::bigint AS cell_count,
                        COALESCE(SUM(index_count), 0)::bigint AS total_index,
                        COALESCE(SUM(valid_count), 0)::bigint AS total_valid,
                        COALESCE(SUM(missing_count), 0)::bigint AS total_missing,
                        COALESCE(SUM(weight), 0)::double precision AS total_weight,
                        COALESCE(SUM(weighted_sum), 0)::double precision AS weighted_sum,
                        COALESCE(SUM(valid_sum), 0)::double precision AS valid_sum,
                        COUNT(*) FILTER (WHERE consistent_flag=1)::bigint AS consistent_count,
                        COUNT(*) FILTER (WHERE consistent_flag=-1)::bigint AS inconsistent_count
                    FROM scored
                    """,
                    agg_params,
                )
                srow = cur.fetchone() or {}
                total_cells = int(srow.get("cell_count") or 0)
                total_index = int(srow.get("total_index") or 0)
                total_valid = int(srow.get("total_valid") or 0)
                total_missing = int(srow.get("total_missing") or 0)
                total_weight = float(srow.get("total_weight") or 0.0)
                weighted_sum = float(srow.get("weighted_sum") or 0.0)
                reference_sum = float(srow.get("valid_sum") or 0.0)
                consistent_count = int(srow.get("consistent_count") or 0)
                inconsistent_count = int(srow.get("inconsistent_count") or 0)

            total_pages = max(1, math.ceil(total_cells / page_size)) if total_cells else 1
            current_page = min(max(1, page), total_pages)

            if agg_params and total_cells:
                offset = (current_page - 1) * page_size
                cur.execute(
                    base_cte + " SELECT * FROM scored ORDER BY space_code LIMIT %s OFFSET %s",
                    (*agg_params, page_size, offset),
                )
                for row in cur.fetchall():
                    aggregate = _float_or_none(row.get("aggregate_xco2"))
                    reference = _float_or_none(row.get("reference_xco2"))
                    delta = None
                    consistent = None
                    if aggregate is not None and reference is not None:
                        delta = aggregate - reference
                        consistent = abs(delta) <= _XCO2_TOLERANCE
                    rows.append(
                        {
                            "satellite": row["satellite"],
                            "month": row["month"],
                            "grid_type": row["grid_type"],
                            "grid_level": row["grid_level"],
                            "space_code": row["space_code"],
                            "st_code": row.get("st_code"),
                            "index_count": int(row.get("index_count") or 0),
                            "valid_count": int(row.get("valid_count") or 0),
                            "missing_count": int(row.get("missing_count") or 0),
                            "weight": float(row.get("weight") or 0.0),
                            "aggregate_xco2": aggregate,
                            "reference_xco2": reference,
                            "delta": delta,
                            "consistent": consistent,
                            "time_start": row.get("time_start"),
                            "time_end": row.get("time_end"),
                        }
                    )

    overall_aggregate = weighted_sum / total_weight if total_weight else None
    overall_reference = reference_sum / total_valid if total_valid else None
    overall_delta = (
        overall_aggregate - overall_reference
        if overall_aggregate is not None and overall_reference is not None
        else None
    )
    summary = {
        "index_count": total_index,
        "valid_count": total_valid,
        "missing_count": total_missing,
        "weight": total_weight,
        "aggregate_xco2": overall_aggregate,
        "reference_xco2": overall_reference,
        "delta": overall_delta,
        "consistent": (abs(overall_delta) <= _XCO2_TOLERANCE) if overall_delta is not None else None,
        "cell_count": total_cells,
        "consistent_cell_count": consistent_count,
        "inconsistent_cell_count": inconsistent_count,
        "tolerance": _XCO2_TOLERANCE,
    }
    return {
        "dataset": {
            "dataset_id": dataset["dataset_id"],
            "dataset_title": dataset.get("dataset_title"),
            "product_type": dataset.get("product_type"),
            "current_output_version": dataset.get("current_output_version"),
        },
        "output_versions": versions,
        "selected": {
            "output_version": selected["output_version"],
            "batch_id": selected.get("batch_id"),
            "grid_type": selected.get("grid_type"),
            "grid_level": selected.get("grid_level"),
            "quality_status": selected.get("quality_status"),
            "month": selected_month,
            "satellite": selected_satellite,
            "grid_type_label": "六边形格网" if selected.get("grid_type") == "isea4h" else selected.get("grid_type"),
        },
        "months": months,
        "satellites": satellites,
        "rows": rows,
        "pagination": {
            "page": current_page,
            "page_size": page_size,
            "total": total_cells,
            "total_pages": total_pages,
        },
        "summary": summary,
        "weight_policy": "源记录带有 weight 时按 weight 加权，否则每条有效观测按 1.0 等权；参考值为有效观测等权均值。",
    }
