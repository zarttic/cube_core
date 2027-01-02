"""Ingest a committed normalized partition output into the legacy RS catalog."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Callable
from urllib.parse import unquote, urlparse

from psycopg.rows import dict_row

from cube_split import runtime_config
from cube_split.ingest.carbon_ingest_job import (
    CarbonObservationFact,
    ensure_carbon_tables_postgres,
    expand_carbon_facts,
    upsert_carbon_facts_postgres,
)
from cube_split.ingest.product_ingest_job import (
    ProductAssetRecord,
    ProductFactRecord,
    ensure_product_tables_postgres,
    upsert_product_assets_postgres,
    upsert_product_facts_postgres,
)
from cube_split.ingest.ray_ingest_job import (
    CubeFactRecord,
    RawAssetRecord,
    _upsert_job_status_postgres,
    cell_geometry_geojson,
    ensure_tables_postgres,
    upsert_cube_facts_postgres,
    upsert_raw_assets_postgres,
)
from cube_split.jobs.entity_partition_job import (
    _ensure_entity_tables_postgres,
    _upsert_entity_tiles_postgres,
)
from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible
from cube_split.partition.carbon_products import normalize_carbon_product_type


@dataclass(frozen=True)
class ManagedIngestResult:
    target_tables: tuple[str, ...]
    row_counts: dict[str, int]


def ingest_managed_output(
    conn: Any,
    *,
    dataset_id: str,
    output_dataset_id: str,
    output_version: str,
    ingest_job_id: str,
    scene_ids: tuple[str, ...],
    band_unit_ids: tuple[str, ...] = (),
    before_commit: Callable[[Any], None] | None = None,
    raster_preparer: Callable[..., ManagedRasterRows] | None = None,
    verify_prepared_output: Callable[[Any, dict[str, Any]], None] | None = None,
) -> ManagedIngestResult:
    """MERGE one immutable dataset output and verify its RS target rows."""
    if raster_preparer is not None and (before_commit is None or verify_prepared_output is None):
        raise ValueError("remote raster preparation requires lease and authoritative output/quality commit guards")
    snapshot = _load_snapshot(conn, dataset_id, output_dataset_id, output_version, scene_ids, band_unit_ids)
    _verify_minio_objects(snapshot)
    data_type = snapshot["dataset"]["data_type"]
    method = snapshot["output"]["partition_method"]
    prepared = None
    if raster_preparer is not None and data_type != "carbon" and not (data_type == "product" and method == "logical"):
        # No SQL write has started while the calculation runs. The actual
        # coordinator still verifies and commits, using the same lease guard.
        try:
            prepared = raster_preparer(
                snapshot, dataset_id=dataset_id, output_dataset_id=output_dataset_id,
                output_version=output_version, job_id=ingest_job_id, scene_ids=scene_ids, entity=method == "entity",
            )
        except ReadOnlyTransferNotEligible:
            # No remote reference was created; fall back to local computation.
            pass
        else:
            if not isinstance(prepared, ManagedRasterRows) or prepared.dataset_id != dataset_id:
                raise ValueError("remote raster preparation returned a different target dataset")
    started_at = _timestamp()
    params = {
        "dataset": dataset_id,
        "output_dataset_id": output_dataset_id,
        "output_version": output_version,
        "scene_ids": list(scene_ids),
        "band_unit_ids": list(band_unit_ids),
        "managed_output": True,
    }

    _ensure_managed_schema(conn, data_type)
    try:
        if prepared is not None:
            assert verify_prepared_output is not None
            verify_prepared_output(conn, snapshot)
            # Schema initialization committed above. Lock and reread the
            # actual persisted inputs in the same transaction as the receipt
            # fence and all writes; never re-run the remote preparer here.
            locked_snapshot = _load_snapshot(
                conn, dataset_id, output_dataset_id, output_version, scene_ids, band_unit_ids, lock_for_remote_write=True,
            )
            if locked_snapshot != snapshot:
                raise RuntimeError("managed raster inputs changed before authoritative write")
        _upsert_job_status_postgres(conn, ingest_job_id, "running", params, started_at=started_at)
        if data_type == "carbon":
            result = _ingest_carbon(conn, snapshot, output_version, ingest_job_id)
        elif data_type == "product" and method == "logical":
            result = _ingest_product(conn, snapshot, output_version, ingest_job_id)
        elif prepared is None:
            result = _ingest_raster(conn, snapshot, output_version, ingest_job_id, entity=method == "entity")
        else:
            result = _write_managed_raster_rows(
                conn, prepared, output_version, ingest_job_id, entity=method == "entity", init_schema=False,
            )
        _verify_targets(conn, ingest_job_id, output_version, result)
        if before_commit is not None:
            before_commit(conn)
        _upsert_job_status_postgres(
            conn,
            ingest_job_id,
            "succeeded",
            params,
            stats_json=result.row_counts,
            output_snapshot=f"output_version={output_version}",
            started_at=started_at,
            finished_at=_timestamp(),
        )
        conn.commit()
        return result
    except Exception as exc:
        conn.rollback()
        # Existing ingest scene settlement records failures under its claim
        # guard. A stale remote coordinator must not overwrite a newer job.
        if prepared is not None:
            raise
        _upsert_job_status_postgres(
            conn,
            ingest_job_id,
            "failed",
            params,
            error_msg=str(exc)[:2000],
            started_at=started_at,
            finished_at=_timestamp(),
        )
        conn.commit()
        raise


def _ensure_managed_schema(conn: Any, data_type: str) -> None:
    # Concurrent CREATE IF NOT EXISTS can race in pg_type. This existing table
    # provides a per-schema mutex compatible with normal reads and writes.
    # Each initializer commits, so reacquire before creating the carbon tables.
    lock = "LOCK TABLE partition_output_versions IN SHARE UPDATE EXCLUSIVE MODE"
    conn.execute(lock)
    ensure_tables_postgres(conn)
    if data_type == "carbon":
        conn.execute(lock)
        ensure_carbon_tables_postgres(conn)


def _load_snapshot(
    conn: Any,
    dataset_id: str,
    output_dataset_id: str,
    output_version: str,
    scene_ids: tuple[str, ...],
    band_unit_ids: tuple[str, ...] = (),
    *,
    lock_for_remote_write: bool = False,
) -> dict[str, Any]:
    dataset_lock = " FOR SHARE" if lock_for_remote_write else ""
    output_lock = " FOR UPDATE" if lock_for_remote_write else ""
    scene_lock = " FOR UPDATE OF s,sa" if lock_for_remote_write else ""
    # The parent output's FOR UPDATE conflicts with the FK key share taken
    # by newly inserted indexes/cells/tiles for this version. The individual
    # source asset, index, band, cell and optional tile rows are locked too.
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT * FROM datasets WHERE dataset_id=%s" + dataset_lock, (dataset_id,))
        dataset = cur.fetchone()
        cur.execute(
            "SELECT * FROM partition_output_versions WHERE dataset_id=%s AND output_version=%s AND status='completed'" + output_lock,
            (output_dataset_id, output_version),
        )
        output = cur.fetchone()
        if dataset is None or output is None:
            raise RuntimeError("completed managed partition output is missing")
        cur.execute(
            "SELECT s.scene_id,s.acquisition_time,sa.asset_id "
            "FROM scenes s JOIN scene_assets sa ON sa.scene_id=s.scene_id "
            "WHERE s.dataset_id=%s AND s.scene_id=ANY(%s) AND sa.asset_role='data' "
            "ORDER BY s.scene_id,sa.asset_id" + scene_lock,
            (dataset_id, list(scene_ids)),
        )
        scene_assets = cur.fetchall()
        if not scene_assets:
            raise RuntimeError("managed output has no Scene asset mapping")
        is_carbon = str(dataset.get("data_type") or "") == "carbon"
        # 只取快照消费方实际读取的列：psycopg 自动解析 JSONB attributes 会对每条索引行
        # 做昂贵的 Python 解码（7 万行实测约 8.5s）。carbon 路径只消费已知属性键，直接在
        # 服务端解出标量列，省掉每条索引的外层 JSON 解码与 footprint 再序列化；缺必需键
        # 时仍带回原始文本以保持与旧快照完全一致的校验报错。非 carbon 路径保持原 SQL。
        if is_carbon:
            attribute_columns = (
                "i.attributes->>'satellite' AS satellite,"
                "i.attributes->>'observation_id' AS observation_id,"
                "i.attributes->>'xco2' AS xco2,"
                "i.attributes->>'quality_flag' AS quality_flag,"
                "i.attributes->>'center_lon' AS center_lon,"
                "i.attributes->>'center_lat' AS center_lat,"
                "i.attributes->>'footprint_geojson' AS footprint_geojson,"
                "i.attributes->>'source_index' AS source_index,"
                "i.attributes->>'metadata_json' AS metadata_json,"
                "i.attributes->>'product_type' AS product_type,"
                "CASE WHEN (i.attributes->'satellite') IS NULL OR (i.attributes->'observation_id') IS NULL"
                " OR (i.attributes->'xco2') IS NULL OR (i.attributes->'center_lon') IS NULL"
                " OR (i.attributes->'center_lat') IS NULL"
                " THEN CAST(i.attributes AS TEXT) ELSE NULL END AS attributes,"
            )
            index_lock = " FOR SHARE OF i,a,sb" if lock_for_remote_write else ""
            tile_relation = ""
            tile_params: tuple[Any, ...] = ()
            tile_columns = ""
            grid_join = ""
            tile_ref_column = "i.tile_output_id,"
        else:
            attribute_columns = "CAST(i.attributes AS TEXT) AS attributes,"
            # 非 carbon 也不在主索引查询里逐行 JOIN partition_grid_cells：
            # space_code 在格网唯一索引中位于未约束的 normalized_topology_code 之后，且 topology_code 的 OR IS NULL
            # 条件不可 sargable，6.99 万行索引会退化成每行数万次索引元组扫描（实测约 15.6 ms/行、全量 >18 分钟）。
            # 格网几何/bbox 与缺格网校验统一由下方批量 cells 字典回填完成；远程写锁由批量格网 SELECT FOR SHARE 覆盖。
            index_lock = " FOR SHARE OF i,a,sb" if lock_for_remote_write else ""
            tile_relation = (
                "(SELECT output_id,width,height,checksum FROM partition_tiles "
                "WHERE dataset_id=%s AND output_version=%s FOR SHARE)" if lock_for_remote_write else "partition_tiles"
            )
            tile_params = (output_dataset_id, output_version) if lock_for_remote_write else ()
            tile_columns = ",t.width,t.height,t.checksum AS tile_checksum"
            tile_ref_column = ""
            grid_join = ""
        cur.execute(
            "SELECT i.output_id,i.dataset_id,i.output_version,i.source_asset_id,i.band_code,"
            "i.acquisition_time,i.time_bucket,i.grid_type,i.grid_level,i.topology_code,i.space_code,i.st_code,"
            "i.value_ref_uri," + attribute_columns + tile_ref_column +
            "a.cog_uri,a.source_uri,a.time_start,sb.band_unit_id" + tile_columns +
            " FROM partition_indexes i "
            "JOIN partition_dataset_assets a ON a.dataset_id=i.dataset_id AND a.source_asset_id=i.source_asset_id "
            "JOIN scene_bands sb ON sb.asset_id=i.source_asset_id AND sb.band_code=i.band_code "
            + grid_join +
            (f"LEFT JOIN {tile_relation} t ON t.output_id=i.tile_output_id " if not is_carbon else "") +
            "WHERE i.dataset_id=%s AND i.output_version=%s AND sb.scene_id=ANY(%s) "
            "AND (%s::text[]='{}'::text[] OR sb.band_unit_id=ANY(%s))" + index_lock,
            (*tile_params, output_dataset_id, output_version, list(scene_ids), list(band_unit_ids), list(band_unit_ids)),
        )
        indexes = cur.fetchall()
        # 排序放在客户端：数据库 end-of-sort 会为 7 万行落盘百兆级外部排序，而快照行只用于
        # 顺序确定性（候选去重与锁定前后快照对比），按主键 output_id 在进程内排序成本极低。
        indexes.sort(
            key=lambda row: (
                row.get("output_id") is None,
                row.get("output_id") if row.get("output_id") is not None else "",
            )
        )
        # 网格几何是 TOAST 列, 而同一 output_version 的格元数远小于索引行数(实测 70,909 行 : 248 格元):
        # 把它们逐行 JOIN 出来意味着上万次随机 TOAST 读(实测 6.62 s 里占 1.8 s), 一次性批量取回再回填
        # 只要 0.01 s。carbon 主查询不再 JOIN 格元/瓦片，避免逐行索引探测(实测 6,000 行主查询
        # 0.34 s -> 0.09 s)，仍由下面的逐行校验拒绝缺少格元的索引行。
        cell_lock = " FOR SHARE" if lock_for_remote_write else ""
        cur.execute(
            "SELECT grid_type, grid_level, space_code, topology_code, bbox, geometry "
            "FROM partition_grid_cells WHERE dataset_id=%s AND output_version=%s" + cell_lock,
            (output_dataset_id, output_version),
        )
        cells = {
            (row["grid_type"], row["grid_level"], row["space_code"], row["topology_code"]): (row["bbox"], row["geometry"])
            for row in cur.fetchall()
        }
        tiles: dict[Any, dict[str, Any]] = {}
        if is_carbon:
            tile_ids = {
                row["tile_output_id"] for row in indexes if row.get("tile_output_id") is not None
            }
            if lock_for_remote_write:
                # Lock the same output tile scope as the previous FOR SHARE subquery, but
                # aggregate server-side so unreferenced tiles are never transferred.
                cur.execute(
                    "SELECT count(*) FROM (SELECT 1 FROM partition_tiles "
                    "WHERE dataset_id=%s AND output_version=%s FOR SHARE) locked",
                    (output_dataset_id, output_version),
                )
                cur.fetchone()
            if tile_ids:
                cur.execute(
                    "SELECT output_id, width, height, checksum FROM partition_tiles "
                    "WHERE dataset_id=%s AND output_version=%s AND output_id=ANY(%s)",
                    (output_dataset_id, output_version, list(tile_ids)),
                )
                tiles = {row["output_id"]: row for row in cur.fetchall()}
                missing = tile_ids - tiles.keys()
                if missing:
                    raise RuntimeError(
                        f"managed output index references tile outside selected output: {sorted(missing)[0]}"
                    )
        for row in indexes:
            cell = cells.get((row["grid_type"], row["grid_level"], row["space_code"], row["topology_code"]))
            if cell is None:
                raise RuntimeError(f"managed output index has no grid cell: {row['space_code']}")
            row["cell_bbox"], row["cell_geometry"] = cell
            if is_carbon:
                tile = tiles.get(row.get("tile_output_id")) if row.get("tile_output_id") is not None else None
                row["width"] = tile["width"] if tile is not None else None
                row["height"] = tile["height"] if tile is not None else None
                row["tile_checksum"] = tile["checksum"] if tile is not None else None
    if not indexes:
        raise RuntimeError("managed output has no indexes")
    return {"dataset": dataset, "output": output, "scene_assets": scene_assets, "indexes": indexes}


def _asset_scene_map(snapshot: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {str(row["asset_id"]): row for row in snapshot["scene_assets"]}


def _bbox(row: dict[str, Any]) -> tuple[float, float, float, float]:
    value = row["cell_bbox"]
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, (list, tuple)) or len(value) != 4:
        raise RuntimeError(f"partition grid cell has invalid bbox: {row['space_code']}")
    return tuple(float(item) for item in value)


def _geometry(row: dict[str, Any]) -> dict[str, Any]:
    value = row["cell_geometry"]
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise RuntimeError(f"partition grid cell has no geometry: {row['space_code']}")
    return value


@dataclass(frozen=True)
class ManagedRasterRows:
    dataset_id: str
    sensor: str
    raw: list[RawAssetRecord]
    cube: list[CubeFactRecord]
    entity_tiles: list[dict[str, Any]]


def prepare_managed_raster_rows(
    snapshot: dict[str, Any], version: str, job_id: str, *, entity: bool,
) -> ManagedRasterRows:
    """Plan all winners and rows for one immutable output without SQL writes."""
    asset_scenes = _asset_scene_map(snapshot)
    dataset = snapshot["dataset"]
    dataset_attributes = dataset.get("attributes") or {}
    if isinstance(dataset_attributes, str):
        dataset_attributes = json.loads(dataset_attributes)
    sensor = str(dataset_attributes.get("sensor") or dataset["data_type"])
    raw: dict[tuple[str, str], RawAssetRecord] = {}
    fact_candidates: dict[tuple[str, int, str, str, str], list[tuple[dict[str, Any], dict[str, Any], str]]] = {}
    entity_rows: list[dict[str, Any]] = []
    # 几何与 bbox 只依赖格元 (grid_type, grid_level, space_code, topology_code)，而同一格元会出现在
    # 多个波段上（单景 4 波段）。按格元缓存后，逐行/逐 fact 的 json.loads 与 GeoJSON 序列化只做一次
    # （此前 _bbox 每 fact 重复 3 次、cell_geometry_geojson 每波段重复 1 次）。
    cell_bounds: dict[tuple[str, int, str, str], tuple[float, float, float, float]] = {}
    cell_geom_text: dict[tuple[str, int, str, str], str] = {}
    for row in snapshot["indexes"]:
        scene = asset_scenes.get(str(row["source_asset_id"]))
        if scene is None:
            raise RuntimeError(f"partition asset is not mapped to a selected Scene: {row['source_asset_id']}")
        scene_id = str(scene["scene_id"])
        acq = row.get("acquisition_time") or scene.get("acquisition_time") or row.get("time_start")
        if acq is None:
            raise RuntimeError(f"Scene acquisition time is missing: {scene_id}")
        acq_text = acq.isoformat() if hasattr(acq, "isoformat") else str(acq)
        source_uri = str(row.get("cog_uri") or row.get("source_uri") or "")
        band = str(row["band_code"])
        raw.setdefault((scene_id, band), RawAssetRecord(dataset["dataset_id"], sensor, scene_id, band, acq_text, source_uri, version, job_id))
        cell_key = (str(row["grid_type"]), int(row["grid_level"]), str(row["space_code"]), str(row.get("topology_code") or ""))
        bounds = cell_bounds.get(cell_key)
        if bounds is None:
            bounds = _bbox(row)
            cell_bounds[cell_key] = bounds
        value_uri = str(row["value_ref_uri"])
        key = (str(row["grid_type"]), int(row["grid_level"]), str(row["space_code"]), str(row["time_bucket"]), band)
        fact_candidates.setdefault(key, []).append((row, scene, acq_text))
        if entity:
            entity_rows.append({
                "scene_id": scene_id, "band": band, "acq_time": acq_text, "grid_type": key[0], "grid_level": key[1],
                "space_code": key[2], "space_code_prefix": key[2][:3], "st_code": str(row["st_code"]), "time_bucket": key[3],
                "entity_tile_uri": value_uri, "asset_path": value_uri, "source_asset_path": source_uri, "cover_mode": "intersect",
                "cell_min_lon": bounds[0], "cell_min_lat": bounds[1], "cell_max_lon": bounds[2], "cell_max_lat": bounds[3],
                "window_width": int(row.get("width") or 1), "window_height": int(row.get("height") or 1),
                "nodata": None, "valid_pixel_ratio": 1.0, "partition_type": "entity", "data_type": dataset["data_type"],
            })
    facts: list[CubeFactRecord] = []
    provenance_cache: dict[tuple[str, tuple[str, ...]], str] = {}
    for key, candidates in fact_candidates.items():
        winner_row, winner_scene, _ = max(candidates, key=lambda item: (item[2], str(item[1]["scene_id"])))
        cell_key = (key[0], key[1], key[2], str(winner_row.get("topology_code") or ""))
        bounds = cell_bounds.get(cell_key)
        if bounds is None:
            bounds = _bbox(winner_row)
            cell_bounds[cell_key] = bounds
        geom_text = cell_geom_text.get(cell_key)
        if geom_text is None:
            geom_text = cell_geometry_geojson(
                grid_type=key[0], grid_level=key[1], space_code=key[2],
                topology_code=winner_row.get("topology_code"), geometry=_geometry(winner_row),
            )
            cell_geom_text[cell_key] = geom_text
        candidate_scene_ids = sorted({str(item[1]["scene_id"]) for item in candidates})
        winner_scene_id = str(winner_scene["scene_id"])
        prov_key = (winner_scene_id, tuple(candidate_scene_ids))
        provenance_text = provenance_cache.get(prov_key)
        if provenance_text is None:
            provenance_text = json.dumps(
                {"winner_scene_id": winner_scene_id, "candidate_scene_ids": candidate_scene_ids, "rule": "quality_approved_output"},
                separators=(",", ":"),
            )
            provenance_cache[prov_key] = provenance_text
        facts.append(CubeFactRecord(
            key[0], key[1], key[2], key[3], key[4], str(winner_row["st_code"]), *bounds, geom_text,
            str(winner_row["value_ref_uri"]), len(candidate_scene_ids),
            provenance_text,
            "quality_approved_output", version, job_id,
        ))
    return ManagedRasterRows(dataset["dataset_id"], sensor, list(raw.values()), facts, entity_rows)


def _ingest_raster(conn: Any, snapshot: dict[str, Any], version: str, job_id: str, *, entity: bool) -> ManagedIngestResult:
    rows = prepare_managed_raster_rows(snapshot, version, job_id, entity=entity)
    return _write_managed_raster_rows(conn, rows, version, job_id, entity=entity)


def _write_managed_raster_rows(
    conn: Any, rows: ManagedRasterRows, version: str, job_id: str, *, entity: bool, init_schema: bool = True,
) -> ManagedIngestResult:
    # ensure_tables_postgres commits; never invoke it after a prepared-output
    # fence or any writes made under that fence.
    if init_schema:
        ensure_tables_postgres(conn)
    upsert_raw_assets_postgres(conn, rows.raw)
    upsert_cube_facts_postgres(conn, rows.cube)
    targets = ["rs_raw_scene_asset", "rs_cube_cell_fact"]
    counts = {"rs_raw_scene_asset": len(rows.raw), "rs_cube_cell_fact": len(rows.cube)}
    if entity:
        _ensure_entity_tables_postgres(conn)
        _upsert_entity_tiles_postgres(conn, rows.entity_tiles, rows.dataset_id, rows.sensor, version, job_id)
        targets.append("rs_entity_tile_asset")
        counts["rs_entity_tile_asset"] = len(rows.entity_tiles)
    return ManagedIngestResult(tuple(targets), counts)

def _ingest_product(conn: Any, snapshot: dict[str, Any], version: str, job_id: str) -> ManagedIngestResult:
    asset_scenes = _asset_scene_map(snapshot)
    dataset = snapshot["dataset"]
    product_name = str(dataset.get("dataset_title") or dataset["dataset_id"])
    assets: dict[str, ProductAssetRecord] = {}
    facts: dict[tuple[str, int, str, str, str], ProductFactRecord] = {}
    for row in snapshot["indexes"]:
        scene = asset_scenes.get(str(row["source_asset_id"]))
        if scene is None:
            raise RuntimeError(f"partition asset is not mapped to a selected Scene: {row['source_asset_id']}")
        acq = row.get("acquisition_time") or scene.get("acquisition_time") or row.get("time_start")
        acq_text = acq.isoformat() if hasattr(acq, "isoformat") else str(acq)
        year = int(acq_text[:4])
        source_uri = str(row.get("cog_uri") or row.get("source_uri") or "")
        scene_id = str(scene["scene_id"])
        assets.setdefault(scene_id, ProductAssetRecord(dataset["dataset_id"], product_name, scene_id, year, acq_text, source_uri, version, job_id))
        bounds = _bbox(row)
        key = (str(row["grid_type"]), int(row["grid_level"]), str(row["space_code"]), str(row["time_bucket"]), str(row["band_code"]))
        facts[key] = ProductFactRecord(dataset["dataset_id"], product_name, year, key[4], key[0], key[1], key[2], key[3], str(row["st_code"]), *bounds, str(row["value_ref_uri"]), None, version, job_id)
    ensure_product_tables_postgres(conn)
    upsert_product_assets_postgres(conn, list(assets.values()))
    upsert_product_facts_postgres(conn, list(facts.values()))
    return ManagedIngestResult(("rs_product_asset", "rs_product_cell_fact"), {"rs_product_asset": len(assets), "rs_product_cell_fact": len(facts)})


def _carbon_json_text(value: Any) -> str:
    if isinstance(value, str):
        if value and not value[0].isspace():
            return value
        if value.strip():
            return value
        if value != "":
            return json.dumps(value, ensure_ascii=False)
        return "{}"
    if value:
        return json.dumps(value, ensure_ascii=False)
    return "{}"


_CARBON_REQUIRED_ATTRS = ("center_lat", "center_lon", "observation_id", "satellite", "xco2")


def _ingest_carbon(conn: Any, snapshot: dict[str, Any], version: str, job_id: str) -> ManagedIngestResult:
    facts: dict[tuple[str, str, str, str], CarbonObservationFact] = {}
    normalized_product_types: dict[str, str] = {}
    default_product_type = snapshot["dataset"].get("product_type") or "xco2"
    for row in snapshot["indexes"]:
        raw_attrs = row.get("attributes")
        if not raw_attrs and any(name in row for name in _CARBON_REQUIRED_ATTRS):
            # 精简 carbon 快照不再带 attributes 对象，而是解出的属性列。
            attrs = None
        else:
            attrs = raw_attrs or {}
            if isinstance(attrs, str):
                attrs = json.loads(attrs)
        if isinstance(attrs, dict):
            missing = [name for name in _CARBON_REQUIRED_ATTRS if name not in attrs]
            if missing:
                raise RuntimeError(f"carbon managed output lacks observation attributes: {', '.join(missing)}")
            satellite = str(attrs["satellite"])
            observation_id = str(attrs["observation_id"])
            xco2 = float(attrs["xco2"])
            raw_quality = attrs.get("quality_flag")
            quality_flag = None if raw_quality is None else str(raw_quality)
            center_lon = float(attrs["center_lon"])
            center_lat = float(attrs["center_lat"])
            raw_source_index = attrs.get("source_index")
            footprint_geojson = _carbon_json_text(attrs.get("footprint_geojson") or {})
            metadata_json = _carbon_json_text(attrs.get("metadata_json") or {})
            raw_product_type = str(attrs.get("product_type") or default_product_type)
        else:
            # 精简 carbon 快照把已知属性键在数据库侧解成列；缺失必需键时 attributes 才带回原文。
            missing = [name for name in _CARBON_REQUIRED_ATTRS if name not in row]
            if missing:
                raise RuntimeError(f"carbon managed output lacks observation attributes: {', '.join(missing)}")
            satellite = str(row.get("satellite"))
            observation_id = str(row.get("observation_id"))
            xco2 = float(row.get("xco2"))
            raw_quality = row.get("quality_flag")
            quality_flag = None if raw_quality is None else str(raw_quality)
            center_lon = float(row.get("center_lon"))
            center_lat = float(row.get("center_lat"))
            raw_source_index = row.get("source_index")
            footprint_geojson = _carbon_json_text(row.get("footprint_geojson"))
            metadata_json = _carbon_json_text(row.get("metadata_json"))
            raw_product_type = str(row.get("product_type") or default_product_type)
        band_code = None if row.get("band_code") in (None, "") else str(row.get("band_code"))
        try:
            product_type = normalized_product_types[raw_product_type]
        except KeyError:
            product_type = normalize_carbon_product_type(raw_product_type)
            normalized_product_types[raw_product_type] = product_type
        source_index = None if raw_source_index is None else int(raw_source_index)
        # The index suffix distinguishes soundings in one cell. Facts use observation_id for that.
        time_bucket = str(row["time_bucket"])
        if source_index is not None:
            time_bucket = time_bucket.removesuffix(f"-{source_index:09d}")
        fact = CarbonObservationFact(
            satellite, product_type,
            observation_id, str(row["acquisition_time"]), time_bucket, str(row["grid_type"]),
            int(row["grid_level"]), str(row["space_code"]), str(row["st_code"]), xco2,
            quality_flag, center_lon, center_lat,
            footprint_geojson,
            str(row["value_ref_uri"]),
            source_index,
            metadata_json,
            version, job_id, band_code,
        )
        facts[(fact.satellite, fact.observation_id, fact.product_type, band_code or "")] = fact
    expanded_facts = expand_carbon_facts(list(facts.values()))
    upsert_carbon_facts_postgres(conn, expanded_facts)
    return ManagedIngestResult(("rs_carbon_observation_fact",), {"rs_carbon_observation_fact": len(expanded_facts)})


def _verify_targets(conn: Any, job_id: str, version: str, result: ManagedIngestResult) -> None:
    version_columns = {
        "rs_raw_scene_asset": "version", "rs_cube_cell_fact": "cube_version", "rs_entity_tile_asset": "tile_version",
        "rs_product_asset": "version", "rs_product_cell_fact": "cube_version", "rs_carbon_observation_fact": "cube_version",
    }
    with conn.cursor() as cur:
        for table in result.target_tables:
            geometry_clause = (
                " AND cell_geom IS NOT NULL AND ST_SRID(cell_geom)=4326 "
                "AND ST_IsClosed(ST_ExteriorRing(cell_geom))" if table == "rs_cube_cell_fact" else ""
            )
            cur.execute(
                f"""SELECT count(*) FROM {table}
                    WHERE run_id=%s AND {version_columns[table]}=%s{geometry_clause}""",
                (job_id, version),
            )
            actual = int(cur.fetchone()[0])
            if actual < result.row_counts[table] or actual == 0:
                raise RuntimeError(f"managed ingest verification failed for {table}: {actual} < {result.row_counts[table]}")


def _verify_minio_objects(snapshot: dict[str, Any]) -> None:
    """Stat every source/value object without exposing credentials in task data."""
    from minio import Minio

    settings = runtime_config.minio_settings()
    client = Minio(
        settings.endpoint,
        access_key=settings.access_key,
        secret_key=settings.secret_key,
        secure=settings.secure,
    )
    source_uris: set[str] = set()
    value_uris: set[str] = set()
    tile_checksums: dict[str, str] = {}
    for row in snapshot["indexes"]:
        for value in (row.get("cog_uri"), row.get("source_uri")):
            text = str(value or "")
            if text.startswith("s3://"):
                source_uris.add(text.split("#", 1)[0])
        ref = str(row.get("value_ref_uri") or "")
        if ref.startswith("s3://"):
            uri = ref.split("#", 1)[0]
            value_uris.add(uri)
            if row.get("tile_checksum"):
                tile_checksums[uri] = str(row["tile_checksum"])
    uris = sorted(source_uris | value_uris)

    def verify_uri(uri: str) -> None:
        parsed = urlparse(uri)
        if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
            raise RuntimeError(f"managed ingest object is not a valid MinIO URI: {uri}")
        if (
            snapshot["dataset"]["data_type"] != "carbon"
            and snapshot["output"]["partition_method"] == "entity"
            and uri in value_uris
            and parsed.netloc != settings.bucket
        ):
            raise RuntimeError(f"managed entity tile is outside configured MinIO bucket: {uri}")
        stat = client.stat_object(parsed.netloc, unquote(parsed.path.lstrip("/")))
        expected_checksum = tile_checksums.get(uri)
        if expected_checksum:
            metadata = {str(key).lower(): str(value) for key, value in (getattr(stat, "metadata", {}) or {}).items()}
            actual_checksum = metadata.get("checksum-sha256") or metadata.get("x-amz-meta-checksum-sha256")
            if actual_checksum != expected_checksum:
                raise RuntimeError(f"managed entity tile checksum mismatch: {uri}")

    if len(uris) <= 1:
        for uri in uris:
            verify_uri(uri)
        return
    with ThreadPoolExecutor(max_workers=min(8, len(uris))) as pool:
        for _ in pool.map(verify_uri, uris):
            pass


def _timestamp() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")
