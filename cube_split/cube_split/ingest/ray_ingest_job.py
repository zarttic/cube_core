from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from uuid import uuid4

from grid_core.sdk import CubeEncoderSDK, GridAddress
from shapely.geometry import Polygon, shape

from cube_split import runtime_config
from cube_split.ingest.spatial_capability import require_ingest_spatial_capability
from cube_split.jobs.ray_partition_core import _local_file_identity, _object_identity, _read_identity_sidecar, _write_identity_sidecar
from cube_split.logging_config import configure_logging
from cube_split.tile_probe import TileProbeMetric, report_tile_metrics

logger = logging.getLogger(__name__)

DEFAULT_POSTGRES_BATCH_SIZE = 1000
_MGRS_MAX_RELATIVE_AREA_ERROR = 1e-4


def _mgrs_storage_ring(geometry: dict[str, object]) -> list[tuple[float, float]]:
    """Use four corners only when doing so preserves the SDK boundary."""
    polygon = shape(geometry)
    original = [(float(lon), float(lat)) for lon, lat in polygon.exterior.coords]
    min_x, min_y, max_x, max_y = polygon.bounds
    scale = max(max_x - min_x, max_y - min_y)
    tolerance = max(scale * 1e-10, 1e-12)
    for _ in range(12):
        ring = list(polygon.simplify(tolerance, preserve_topology=True).exterior.coords)
        if len(ring) == 5:
            candidate = Polygon(ring)
            relative_error = candidate.symmetric_difference(polygon).area / max(polygon.area, 1e-30)
            if relative_error <= _MGRS_MAX_RELATIVE_AREA_ERROR:
                return [(float(lon), float(lat)) for lon, lat in ring]
            return original
        if len(ring) < 5:
            break
        tolerance *= 10.0
    return original


@dataclass(frozen=True)
class RawAssetRecord:
    dataset: str
    sensor: str
    scene_id: str
    band: str
    acq_time: str
    raw_cog_uri: str
    version: str
    run_id: str


@dataclass(frozen=True)
class CubeFactRecord:
    grid_type: str
    grid_level: int
    space_code: str
    time_bucket: str
    band: str
    st_code: str
    cell_min_lon: float
    cell_min_lat: float
    cell_max_lon: float
    cell_max_lat: float
    cell_geom_geojson: str
    value_ref_uri: str
    source_scene_count: int
    provenance_json: str
    quality_rule: str
    cube_version: str
    run_id: str
    morton_code_64: int | None = None
    hilbert_code_64: int | None = None
    morton_code_128: str | None = None
    hilbert_code_128: str | None = None


_SAFE_ENCODE_ALL_SFC: Any = None


def _get_safe_encode_sfc() -> Any:
    global _SAFE_ENCODE_ALL_SFC
    if _SAFE_ENCODE_ALL_SFC is None:
        from grid_core.app.utils.sfc_code import safe_encode_all_sfc_codes

        _SAFE_ENCODE_ALL_SFC = safe_encode_all_sfc_codes
    return _SAFE_ENCODE_ALL_SFC


def _resolve_cube_fact_sfc(row: CubeFactRecord) -> tuple[int | None, int | None, str | None, str | None]:
    if (
        row.morton_code_64 is not None
        and row.hilbert_code_64 is not None
        and row.morton_code_128 is not None
        and row.hilbert_code_128 is not None
    ):
        return row.morton_code_64, row.hilbert_code_64, row.morton_code_128, row.hilbert_code_128
    try:
        encode_fn = _get_safe_encode_sfc()
        center_lon = (float(row.cell_min_lon) + float(row.cell_max_lon)) * 0.5
        center_lat = (float(row.cell_min_lat) + float(row.cell_max_lat)) * 0.5
        return encode_fn(
            center_lon,
            center_lat,
            row.time_bucket,
            row.grid_type,
            row.grid_level,
            time_granularity="day",
        )
    except Exception:
        return None, None, None, None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest partition rows into PostgreSQL metadata + MinIO asset storage")
    parser.add_argument("--run-dir", required=True, help="Path to Ray run directory containing index_rows.jsonl")
    parser.add_argument("--job-id", required=True, help="Ingestion job id")
    parser.add_argument("--dataset", default="unknown", help="Dataset name")
    parser.add_argument("--sensor", default="unknown", help="Sensor name")
    parser.add_argument("--asset-version", default="v1", help="Raw asset version")
    parser.add_argument("--cube-version", default="v1", help="Cube fact version")
    parser.add_argument(
        "--quality-rule",
        default="best_quality_wins",
        choices=["best_quality_wins", "latest_wins"],
        help="Conflict resolution rule for same cell-time-band",
    )

    parser.add_argument(
        "--metadata-backend",
        default="postgres",
        choices=["postgres", "sqlite"],
        help="Metadata store backend",
    )
    minio = runtime_config.minio_settings()
    parser.add_argument("--postgres-dsn", default=runtime_config.postgres_dsn(), help="PostgreSQL DSN, required when metadata-backend=postgres")
    parser.add_argument("--db-path", default="data/ingest/ingest.db", help="SQLite DB path (used when metadata-backend=sqlite)")

    parser.add_argument(
        "--asset-storage-backend",
        default="minio",
        choices=["minio", "local"],
        help="Asset storage backend",
    )
    parser.add_argument("--minio-endpoint", default=minio.endpoint, help="MinIO endpoint host:port")
    parser.add_argument("--minio-access-key", default=minio.access_key, help="MinIO access key")
    parser.add_argument("--minio-secret-key", default=minio.secret_key, help="MinIO secret key")
    parser.add_argument("--minio-bucket", default=minio.bucket, help="MinIO bucket name")
    parser.add_argument("--minio-prefix", default="cube/raw", help="Object key prefix")
    parser.add_argument("--minio-secure", action="store_true", help="Use TLS for MinIO connection")
    parser.add_argument("--minio-upload-workers", type=int, default=8, help="Parallel upload workers for MinIO")
    parser.add_argument("--postgres-batch-size", type=int, default=DEFAULT_POSTGRES_BATCH_SIZE, help="Rows per PostgreSQL/OpenGauss MERGE batch")

    parser.add_argument(
        "--cog-output-root",
        default="data/cog/raw",
        help="Root directory used to materialize/stage COG assets when asset-storage-backend=local",
    )
    parser.add_argument(
        "--cog-materialize-mode",
        default="copy",
        choices=["copy", "hardlink", "symlink"],
        help="How to materialize COG assets into --cog-output-root when asset-storage-backend=local",
    )
    return parser.parse_args()


def ensure_tables(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS rs_raw_scene_asset (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          dataset TEXT NOT NULL,
          sensor TEXT NOT NULL,
          scene_id TEXT NOT NULL,
          band TEXT NOT NULL,
          acq_time TEXT NOT NULL,
          raw_cog_uri TEXT NOT NULL,
          version TEXT NOT NULL,
          run_id TEXT NOT NULL,
          ingest_time TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
          UNIQUE (scene_id, band, version)
        );

        CREATE TABLE IF NOT EXISTS rs_cube_cell_fact (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          grid_type TEXT NOT NULL,
          grid_level INTEGER NOT NULL,
          space_code TEXT NOT NULL,
          time_bucket TEXT NOT NULL,
          band TEXT NOT NULL,
          st_code TEXT NOT NULL,
          cell_min_lon REAL NOT NULL,
          cell_min_lat REAL NOT NULL,
          cell_max_lon REAL NOT NULL,
          cell_max_lat REAL NOT NULL,
          cell_geom TEXT,
          value_ref_uri TEXT NOT NULL,
          source_scene_count INTEGER NOT NULL,
          provenance_json TEXT NOT NULL,
          quality_rule TEXT NOT NULL,
          cube_version TEXT NOT NULL,
          run_id TEXT NOT NULL,
          morton_code_64 TEXT,
          hilbert_code_64 TEXT,
          morton_code_128 TEXT,
          hilbert_code_128 TEXT,
          ingest_time TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
          UNIQUE (grid_type, grid_level, space_code, time_bucket, band, cube_version)
        );

        CREATE TABLE IF NOT EXISTS rs_ingest_job (
          job_id TEXT PRIMARY KEY,
          status TEXT NOT NULL,
          params_json TEXT NOT NULL,
          stats_json TEXT NOT NULL,
          error_msg TEXT,
          retry_count INTEGER NOT NULL DEFAULT 0,
          started_at TEXT,
          finished_at TEXT,
          output_snapshot TEXT,
          created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
          updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        """
    )
    columns = {row[1] for row in conn.execute("PRAGMA table_info(rs_cube_cell_fact)").fetchall()}
    if "cell_geom" not in columns:
        conn.execute("ALTER TABLE rs_cube_cell_fact ADD COLUMN cell_geom TEXT")
    for sfc_col in ("morton_code_64", "hilbert_code_64", "morton_code_128", "hilbert_code_128"):
        if sfc_col not in columns:
            conn.execute(f"ALTER TABLE rs_cube_cell_fact ADD COLUMN {sfc_col} TEXT")
    conn.commit()


_ENSURED_TABLES_DSNS: set[str] = set()
_ENSURED_TABLES_LOCK = __import__("threading").Lock()


def _conn_schema_cache_key(conn: Any) -> str | None:
    info = getattr(conn, "info", None)
    dsn = getattr(info, "dsn", None)
    if isinstance(dsn, str) and dsn.strip():
        return dsn.strip()
    return None


def ensure_tables_postgres(conn: Any) -> None:
    cache_key = _conn_schema_cache_key(conn)
    if cache_key is not None and cache_key in _ENSURED_TABLES_DSNS:
        return
    with _ENSURED_TABLES_LOCK:
        if cache_key is not None and cache_key in _ENSURED_TABLES_DSNS:
            return
        _ensure_tables_postgres_unlocked(conn)
        if cache_key is not None:
            _ENSURED_TABLES_DSNS.add(cache_key)


def _ensure_tables_postgres_unlocked(conn: Any) -> None:
    require_ingest_spatial_capability(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS rs_raw_scene_asset (
              id BIGSERIAL PRIMARY KEY,
              dataset TEXT NOT NULL,
              sensor TEXT NOT NULL,
              scene_id TEXT NOT NULL,
              band TEXT NOT NULL,
              acq_time TIMESTAMPTZ NOT NULL,
              raw_cog_uri TEXT NOT NULL,
              version TEXT NOT NULL,
              run_id TEXT NOT NULL,
              ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              UNIQUE (scene_id, band, version)
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS rs_cube_cell_fact (
              id BIGSERIAL PRIMARY KEY,
              grid_type TEXT NOT NULL,
              grid_level INTEGER NOT NULL,
              space_code TEXT NOT NULL,
              time_bucket TEXT NOT NULL,
              band TEXT NOT NULL,
              st_code TEXT NOT NULL,
              cell_min_lon DOUBLE PRECISION NOT NULL,
              cell_min_lat DOUBLE PRECISION NOT NULL,
              cell_max_lon DOUBLE PRECISION NOT NULL,
              cell_max_lat DOUBLE PRECISION NOT NULL,
              cell_geom geometry(Polygon, 4326),
              value_ref_uri TEXT NOT NULL,
              source_scene_count INTEGER NOT NULL,
              provenance_json JSONB NOT NULL,
              quality_rule TEXT NOT NULL,
              cube_version TEXT NOT NULL,
              run_id TEXT NOT NULL,
              morton_code_64 NUMERIC(20, 0),
              hilbert_code_64 NUMERIC(20, 0),
              morton_code_128 VARCHAR(32),
              hilbert_code_128 VARCHAR(32),
              ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              UNIQUE (grid_type, grid_level, space_code, time_bucket, band, cube_version)
            );
            """
        )
        cur.execute(
            """
            ALTER TABLE rs_cube_cell_fact
            ADD COLUMN IF NOT EXISTS cell_geom geometry(Polygon, 4326);
            """
        )
        cur.execute("ALTER TABLE rs_cube_cell_fact ADD COLUMN IF NOT EXISTS morton_code_64 NUMERIC(20, 0);")
        cur.execute("ALTER TABLE rs_cube_cell_fact ADD COLUMN IF NOT EXISTS hilbert_code_64 NUMERIC(20, 0);")
        cur.execute("ALTER TABLE rs_cube_cell_fact ADD COLUMN IF NOT EXISTS morton_code_128 VARCHAR(32);")
        cur.execute("ALTER TABLE rs_cube_cell_fact ADD COLUMN IF NOT EXISTS hilbert_code_128 VARCHAR(32);")
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_rs_cube_cell_fact_hilbert_64 ON rs_cube_cell_fact (hilbert_code_64);"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_rs_cube_cell_fact_morton_64 ON rs_cube_cell_fact (morton_code_64);"
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS rs_ingest_job (
              job_id TEXT PRIMARY KEY,
              status TEXT NOT NULL,
              params_json JSONB NOT NULL,
              stats_json JSONB NOT NULL,
              error_msg TEXT,
              retry_count INTEGER NOT NULL DEFAULT 0,
              started_at TIMESTAMPTZ,
              finished_at TIMESTAMPTZ,
              output_snapshot TEXT,
              created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )
    conn.commit()


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _time_score(value: str) -> float:
    return _parse_timestamp(value).timestamp()


def _choice_score(row: dict, quality_rule: str) -> tuple[float, str]:
    if quality_rule == "latest_wins":
        return (_time_score(row["acq_time"]), row["scene_id"])
    return (float(row.get("sample_mean_band1") or float("-inf")), _time_score(row["acq_time"]), row["scene_id"])


def _build_window_ref_uri(asset_uri: str, row: dict) -> str:
    return (
        f"{asset_uri}#window="
        f"{row['window_col_off']},{row['window_row_off']},{row['window_width']},{row['window_height']}"
    )


def load_rows(rows_path: Path) -> list[dict]:
    rows: list[dict] = []
    with rows_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            text = line.strip()
            if not text:
                continue
            rows.append(json.loads(text))
    if not rows:
        raise RuntimeError(f"No rows found in: {rows_path}")
    return rows


def _acq_date_path(acq_time: str) -> str:
    dt = _parse_timestamp(acq_time)
    return dt.strftime("%Y/%m/%d")


def _materialize_one_asset(source: Path, target: Path, mode: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        return
    if mode == "copy":
        shutil.copy2(source, target)
        return
    if mode == "hardlink":
        os.link(source, target)
        return
    if mode == "symlink":
        os.symlink(source, target)
        return
    raise ValueError(f"Unsupported cog materialize mode: {mode}")


def _build_asset_key(dataset: str, sensor: str, asset_version: str, sample_row: dict, source_path: Path, prefix: str) -> str:
    date_path = _acq_date_path(sample_row["acq_time"])
    key = (
        f"{prefix.rstrip('/')}/"
        f"dataset={dataset}/"
        f"sensor={sensor}/"
        f"acq_date={date_path}/"
        f"scene_id={sample_row['scene_id']}/"
        f"version={asset_version}/"
        f"{source_path.name}"
    )
    return key


def materialize_cog_assets(
    rows: Iterable[dict],
    dataset: str,
    sensor: str,
    asset_version: str,
    cog_output_root: Path,
    materialize_mode: str,
) -> dict[str, str]:
    source_to_target: dict[str, str] = {}
    unique_assets: dict[str, dict] = {}
    for row in rows:
        unique_assets.setdefault(row["asset_path"], row)

    for source_uri, sample_row in unique_assets.items():
        source_path = Path(source_uri)
        if not source_path.exists():
            raise FileNotFoundError(f"Asset file not found: {source_path}")
        date_path = _acq_date_path(sample_row["acq_time"])
        target_path = (
            cog_output_root
            / f"dataset={dataset}"
            / f"sensor={sensor}"
            / f"acq_date={date_path}"
            / f"scene_id={sample_row['scene_id']}"
            / f"version={asset_version}"
            / source_path.name
        )
        _materialize_one_asset(source=source_path, target=target_path, mode=materialize_mode)
        source_to_target[source_uri] = str(target_path.resolve())
    return source_to_target


def upload_assets_to_minio(
    rows: Iterable[dict],
    dataset: str,
    sensor: str,
    asset_version: str,
    endpoint: str,
    access_key: str,
    secret_key: str,
    bucket: str,
    prefix: str,
    secure: bool,
    workers: int,
) -> dict[str, str]:
    try:
        from minio import Minio
        from minio.error import S3Error
    except ModuleNotFoundError as exc:
        raise RuntimeError("MinIO backend requires `minio` package") from exc

    if not endpoint or not access_key or not secret_key or not bucket:
        raise ValueError("minio endpoint/access-key/secret-key/bucket are required for minio backend")

    unique_assets: dict[str, dict] = {}
    for row in rows:
        unique_assets.setdefault(row["asset_path"], row)

    client = Minio(endpoint=endpoint, access_key=access_key, secret_key=secret_key, secure=secure)
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    source_to_uri: dict[str, str] = {}

    def upload_one(item: tuple[str, dict]) -> tuple[str, str]:
        source_uri, sample_row = item
        if str(source_uri).startswith("s3://"):
            return source_uri, str(source_uri)
        source_path = Path(source_uri)
        if not source_path.exists():
            raise FileNotFoundError(f"Asset file not found: {source_path}")
        key = _build_asset_key(dataset, sensor, asset_version, sample_row, source_path, prefix)
        local_identity = _local_file_identity(source_path)
        identity_state = _read_identity_sidecar(source_path)
        try:
            stat = client.stat_object(bucket, key)
            remote_identity = _object_identity(stat)
            if (
                stat.size == source_path.stat().st_size
                and identity_state.get("local") == local_identity
                and identity_state.get("remote") == remote_identity
            ):
                return source_uri, f"s3://{bucket}/{key}"
        except S3Error as exc:
            if exc.code != "NoSuchKey" and exc.code != "NoSuchObject":
                raise
        client.fput_object(bucket, key, str(source_path))
        stat = client.stat_object(bucket, key)
        _write_identity_sidecar(source_path, local=local_identity, remote=_object_identity(stat))
        return source_uri, f"s3://{bucket}/{key}"

    max_workers = max(1, workers)
    items = list(unique_assets.items())
    if max_workers == 1:
        for item in items:
            src, uri = upload_one(item)
            source_to_uri[src] = uri
        return source_to_uri

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for src, uri in pool.map(upload_one, items):
            source_to_uri[src] = uri
    return source_to_uri


def build_raw_asset_records(
    rows: Iterable[dict],
    dataset: str,
    sensor: str,
    asset_version: str,
    run_id: str,
    asset_uri_map: dict[str, str],
) -> list[RawAssetRecord]:
    by_asset: dict[tuple[str, str], RawAssetRecord] = {}
    for row in rows:
        key = (row["scene_id"], row["band"])
        existing = by_asset.get(key)
        if existing is None or _time_score(row["acq_time"]) > _time_score(existing.acq_time):
            by_asset[key] = RawAssetRecord(
                dataset=dataset,
                sensor=sensor,
                scene_id=row["scene_id"],
                band=row["band"],
                acq_time=row["acq_time"],
                raw_cog_uri=_asset_uri_for_path(asset_uri_map, row["asset_path"]),
                version=asset_version,
                run_id=run_id,
            )
    return list(by_asset.values())


def build_cube_fact_records(
    rows: Iterable[dict],
    cube_version: str,
    run_id: str,
    quality_rule: str,
    asset_uri_map: dict[str, str],
) -> list[CubeFactRecord]:
    sdk = CubeEncoderSDK()
    geometry_cache: dict[tuple[str, int, str, str | None], str] = {}
    sfc_cache: dict[tuple[str, int, str, str], tuple[int | None, int | None, str | None, str | None]] = {}
    grouped: dict[tuple[str, int, str, str, str], list[dict]] = {}
    for row in rows:
        key = (
            row["grid_type"],
            int(row["grid_level"]),
            row["space_code"],
            row["time_bucket"],
            row["band"],
        )
        grouped.setdefault(key, []).append(row)

    facts: list[CubeFactRecord] = []
    for key, candidates in grouped.items():
        winner = max(candidates, key=lambda row: _choice_score(row, quality_rule))
        provenance = {
            "winner_scene_id": winner["scene_id"],
            "candidate_scene_ids": sorted({row["scene_id"] for row in candidates}),
            "rule": quality_rule,
        }
        winner_asset_uri = _asset_uri_for_path(asset_uri_map, winner["asset_path"])
        geometry_key = (key[0], key[1], key[2], winner.get("topology_code"))
        cell_geom_geojson = geometry_cache.get(geometry_key)
        if cell_geom_geojson is None:
            cell_geom_geojson = cell_geometry_geojson(
                grid_type=key[0],
                grid_level=key[1],
                space_code=key[2],
                topology_code=winner.get("topology_code"),
                geometry=winner.get("cell_geom"),
                sdk=sdk,
            )
            geometry_cache[geometry_key] = cell_geom_geojson
        min_lon = float(winner["cell_min_lon"])
        min_lat = float(winner["cell_min_lat"])
        max_lon = float(winner["cell_max_lon"])
        max_lat = float(winner["cell_max_lat"])
        sfc_key = (key[0], key[1], key[2], key[3])
        sfc_val = sfc_cache.get(sfc_key)
        if sfc_val is None:
            try:
                sfc_val = _get_safe_encode_sfc()(
                    (min_lon + max_lon) * 0.5,
                    (min_lat + max_lat) * 0.5,
                    key[3],
                    key[0],
                    key[1],
                    time_granularity="day",
                )
            except Exception:
                sfc_val = (None, None, None, None)
            sfc_cache[sfc_key] = sfc_val
        m64, h64, m128, h128 = sfc_val
        facts.append(
            CubeFactRecord(
                grid_type=key[0],
                grid_level=key[1],
                space_code=key[2],
                time_bucket=key[3],
                band=key[4],
                st_code=winner["st_code"],
                cell_min_lon=min_lon,
                cell_min_lat=min_lat,
                cell_max_lon=max_lon,
                cell_max_lat=max_lat,
                cell_geom_geojson=cell_geom_geojson,
                value_ref_uri=_build_window_ref_uri(winner_asset_uri, winner),
                source_scene_count=len({row["scene_id"] for row in candidates}),
                provenance_json=json.dumps(provenance, ensure_ascii=False),
                quality_rule=quality_rule,
                cube_version=cube_version,
                run_id=run_id,
                morton_code_64=m64,
                hilbert_code_64=h64,
                morton_code_128=m128,
                hilbert_code_128=h128,
            )
        )
    return facts


def cell_geometry_geojson(
    *,
    grid_type: str,
    grid_level: int,
    space_code: str,
    topology_code: str | None = None,
    geometry: dict[str, object] | None = None,
    sdk: CubeEncoderSDK | None = None,
) -> str:
    """Return the SDK-computed WGS84 cell polygon as compact GeoJSON."""
    normalized_type = str(grid_type or "").strip().lower()
    expected_points = {"geohash": 5, "mgrs": 5, "isea4h": 7}
    if normalized_type not in expected_points:
        raise ValueError(f"cell_geom is unsupported for grid_type={grid_type!r}")

    if geometry is None:
        geometry = (sdk or CubeEncoderSDK()).code_to_geometry(
            address=GridAddress(
                grid_type=normalized_type,
                grid_level=int(grid_level),
                space_code=str(space_code),
                topology_code=topology_code,
            )
        )
    if geometry.get("type") != "Polygon":
        raise ValueError(f"cell_geom must be a Polygon for {normalized_type}:{space_code}")
    coordinates = geometry.get("coordinates")
    if not isinstance(coordinates, (list, tuple)) or len(coordinates) != 1 or not isinstance(coordinates[0], (list, tuple)):
        raise ValueError(f"cell_geom must contain one exterior ring for {normalized_type}:{space_code}")

    ring = coordinates[0]
    if normalized_type == "mgrs" and len(ring) != 5:
        ring = _mgrs_storage_ring(geometry)

    normalized_ring = [[float(point[0]), float(point[1])] for point in ring]
    valid_point_count = len(normalized_ring) == expected_points[normalized_type]
    if normalized_type == "mgrs":
        valid_point_count = len(normalized_ring) >= 4
    if not valid_point_count or normalized_ring[0] != normalized_ring[-1]:
        raise ValueError(
            f"invalid {normalized_type} cell boundary point count/closure for {space_code}: {len(normalized_ring)}"
        )
    if any(len(point) != 2 or not (-180.0 <= point[0] <= 180.0 and -90.0 <= point[1] <= 90.0) for point in normalized_ring):
        raise ValueError(f"cell_geom coordinates must be WGS84 [longitude, latitude] for {space_code}")

    return json.dumps({"type": "Polygon", "coordinates": [normalized_ring]}, ensure_ascii=False, separators=(",", ":"))


def _asset_uri_for_path(asset_uri_map: dict[str, str], asset_path: str) -> str:
    return asset_uri_map.get(str(asset_path), str(asset_path))


def _report_cube_fact_metrics(rows: list[CubeFactRecord], *, data_type: str, dataset: str, sensor: str) -> None:
    report_tile_metrics(
        TileProbeMetric(
            task_name=f"cube.partition.logical.ingest.{data_type}",
            tile_type="ingest",
            method_name="merge.rs_cube_cell_fact",
            attributes={
                "cube.stage": "ingest",
                "cube.target_table": "rs_cube_cell_fact",
                "cube.data_type": data_type,
                "cube.dataset": dataset,
                "cube.sensor": sensor,
                "cube.grid_type": row.grid_type,
                "cube.grid_level": row.grid_level,
                "cube.space_code": row.space_code,
                "cube.time_bucket": row.time_bucket,
                "cube.st_code": row.st_code,
                "cube.band": row.band,
                "cube.source_scene_count": row.source_scene_count,
                "cube.run_id": row.run_id,
                "cube.cube_version": row.cube_version,
                "cube.quality_rule": row.quality_rule,
            },
        )
        for row in rows
    )


def upsert_raw_assets(conn: sqlite3.Connection, rows: list[RawAssetRecord]) -> None:
    conn.executemany(
        """
        INSERT INTO rs_raw_scene_asset (
          dataset, sensor, scene_id, band, acq_time, raw_cog_uri, version, run_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(scene_id, band, version) DO UPDATE SET
          dataset=excluded.dataset,
          sensor=excluded.sensor,
          acq_time=excluded.acq_time,
          raw_cog_uri=excluded.raw_cog_uri,
          run_id=excluded.run_id,
          ingest_time=CURRENT_TIMESTAMP
        """,
        [
            (
                row.dataset,
                row.sensor,
                row.scene_id,
                row.band,
                row.acq_time,
                row.raw_cog_uri,
                row.version,
                row.run_id,
            )
            for row in rows
        ],
    )


def upsert_cube_facts(conn: sqlite3.Connection, rows: list[CubeFactRecord]) -> None:
    payload: list[tuple[Any, ...]] = []
    for row in rows:
        m64, h64, m128, h128 = _resolve_cube_fact_sfc(row)
        payload.append(
            (
                row.grid_type,
                row.grid_level,
                row.space_code,
                row.time_bucket,
                row.band,
                row.st_code,
                row.cell_min_lon,
                row.cell_min_lat,
                row.cell_max_lon,
                row.cell_max_lat,
                row.cell_geom_geojson,
                row.value_ref_uri,
                row.source_scene_count,
                row.provenance_json,
                row.quality_rule,
                row.cube_version,
                row.run_id,
                None if m64 is None else str(m64),
                None if h64 is None else str(h64),
                m128,
                h128,
            )
        )
    conn.executemany(
        """
        INSERT INTO rs_cube_cell_fact (
          grid_type, grid_level, space_code, time_bucket, band, st_code,
          cell_min_lon, cell_min_lat, cell_max_lon, cell_max_lat,
          cell_geom, value_ref_uri, source_scene_count, provenance_json, quality_rule, cube_version, run_id,
          morton_code_64, hilbert_code_64, morton_code_128, hilbert_code_128
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(grid_type, grid_level, space_code, time_bucket, band, cube_version) DO UPDATE SET
          st_code=excluded.st_code,
          cell_min_lon=excluded.cell_min_lon,
          cell_min_lat=excluded.cell_min_lat,
          cell_max_lon=excluded.cell_max_lon,
          cell_max_lat=excluded.cell_max_lat,
          cell_geom=excluded.cell_geom,
          value_ref_uri=excluded.value_ref_uri,
          source_scene_count=excluded.source_scene_count,
          provenance_json=excluded.provenance_json,
          quality_rule=excluded.quality_rule,
          run_id=excluded.run_id,
          morton_code_64=excluded.morton_code_64,
          hilbert_code_64=excluded.hilbert_code_64,
          morton_code_128=excluded.morton_code_128,
          hilbert_code_128=excluded.hilbert_code_128,
          ingest_time=CURRENT_TIMESTAMP
        """,
        payload,
    )


def upsert_raw_assets_postgres(conn: Any, rows: list[RawAssetRecord], batch_size: int = DEFAULT_POSTGRES_BATCH_SIZE) -> None:
    columns = (
        "dataset",
        "sensor",
        "scene_id",
        "band",
        "acq_time",
        "raw_cog_uri",
        "version",
        "run_id",
    )
    casts = ("text", "text", "text", "text", "timestamptz", "text", "text", "text")
    sql_template = """
        MERGE INTO rs_raw_scene_asset target
        USING ({source_sql}) source
        ON (
          target.scene_id = source.scene_id
          AND target.band = source.band
          AND target.version = source.version
        )
        WHEN MATCHED THEN UPDATE SET
          dataset = source.dataset,
          sensor = source.sensor,
          acq_time = source.acq_time,
          raw_cog_uri = source.raw_cog_uri,
          run_id = source.run_id,
          ingest_time = NOW()
        WHEN NOT MATCHED THEN INSERT (
          dataset, sensor, scene_id, band, acq_time, raw_cog_uri, version, run_id
        ) VALUES (
          source.dataset, source.sensor, source.scene_id, source.band, source.acq_time, source.raw_cog_uri, source.version, source.run_id
        )
    """
    values = [
        (
            row.dataset,
            row.sensor,
            row.scene_id,
            row.band,
            _parse_timestamp(row.acq_time),
            row.raw_cog_uri,
            row.version,
            row.run_id,
        )
        for row in rows
    ]
    with conn.cursor() as cur:
        temp = _copy_rows_to_temp(cur, columns=columns, casts=casts, rows=values, suffix="raw_assets")
        try:
            cur.execute(
                sql_template.format(
                    source_sql=_deduplicated_temp_source(temp, ("scene_id", "band", "version")),
                )
            )
        finally:
            _drop_temp_table(cur, temp)


def upsert_cube_facts_postgres(conn: Any, rows: list[CubeFactRecord], batch_size: int = DEFAULT_POSTGRES_BATCH_SIZE) -> None:
    columns = (
        "grid_type",
        "grid_level",
        "space_code",
        "time_bucket",
        "band",
        "st_code",
        "cell_min_lon",
        "cell_min_lat",
        "cell_max_lon",
        "cell_max_lat",
        "cell_geom_geojson",
        "value_ref_uri",
        "source_scene_count",
        "provenance_json",
        "quality_rule",
        "cube_version",
        "run_id",
        "morton_code_64",
        "hilbert_code_64",
        "morton_code_128",
        "hilbert_code_128",
    )
    casts = (
        "text",
        "int",
        "text",
        "text",
        "text",
        "text",
        "double precision",
        "double precision",
        "double precision",
        "double precision",
        "text",
        "text",
        "int",
        "jsonb",
        "text",
        "text",
        "text",
        "numeric(20,0)",
        "numeric(20,0)",
        "varchar(32)",
        "varchar(32)",
    )
    # UPDATE 分支刻意不重写 cell_geom: 同一 (grid_type, grid_level, space_code) 的网格几何是确定的,
    # 而这三列都在 ON 键里, 因此对 MATCHED 行重写几何只是重复解析 GeoJSON 并重过一遍 typmod 校验
    # (20k 行全 MATCHED 实测 min -30%、中位 -12%; 脏页数不变, 省下的是 CPU 而非 IO)。
    # 几何修正走新的 cube_version(NOT MATCHED 分支仍会解析 GeoJSON); 历史 NULL 几何由
    # _backfill_missing_cell_geom 兜底。
    sql_template = """
        MERGE INTO rs_cube_cell_fact target
        USING ({source_sql}) source
        ON (
          target.grid_type = source.grid_type
          AND target.grid_level = source.grid_level
          AND target.space_code = source.space_code
          AND target.time_bucket = source.time_bucket
          AND target.band = source.band
          AND target.cube_version = source.cube_version
        )
        WHEN MATCHED THEN UPDATE SET
          st_code = source.st_code,
          cell_min_lon = source.cell_min_lon,
          cell_min_lat = source.cell_min_lat,
          cell_max_lon = source.cell_max_lon,
          cell_max_lat = source.cell_max_lat,
          value_ref_uri = source.value_ref_uri,
          source_scene_count = source.source_scene_count,
          provenance_json = source.provenance_json,
          quality_rule = source.quality_rule,
          run_id = source.run_id,
          morton_code_64 = COALESCE(target.morton_code_64, source.morton_code_64),
          hilbert_code_64 = COALESCE(target.hilbert_code_64, source.hilbert_code_64),
          morton_code_128 = COALESCE(target.morton_code_128, source.morton_code_128),
          hilbert_code_128 = COALESCE(target.hilbert_code_128, source.hilbert_code_128),
          ingest_time = NOW()
        WHEN NOT MATCHED THEN INSERT (
          grid_type, grid_level, space_code, time_bucket, band, st_code,
          cell_min_lon, cell_min_lat, cell_max_lon, cell_max_lat,
          cell_geom, value_ref_uri, source_scene_count, provenance_json, quality_rule, cube_version, run_id,
          morton_code_64, hilbert_code_64, morton_code_128, hilbert_code_128
        ) VALUES (
          source.grid_type, source.grid_level, source.space_code, source.time_bucket, source.band, source.st_code,
          source.cell_min_lon, source.cell_min_lat, source.cell_max_lon, source.cell_max_lat,
          ST_SetSRID(ST_GeomFromGeoJSON(source.cell_geom_geojson), 4326), source.value_ref_uri,
          source.source_scene_count, source.provenance_json, source.quality_rule, source.cube_version, source.run_id,
          source.morton_code_64, source.hilbert_code_64, source.morton_code_128, source.hilbert_code_128
        )
    """
    values: list[tuple[Any, ...]] = []
    for row in rows:
        m64, h64, m128, h128 = _resolve_cube_fact_sfc(row)
        values.append(
            (
                row.grid_type,
                row.grid_level,
                row.space_code,
                row.time_bucket,
                row.band,
                row.st_code,
                row.cell_min_lon,
                row.cell_min_lat,
                row.cell_max_lon,
                row.cell_max_lat,
                row.cell_geom_geojson,
                row.value_ref_uri,
                row.source_scene_count,
                row.provenance_json,
                row.quality_rule,
                row.cube_version,
                row.run_id,
                m64,
                h64,
                m128,
                h128,
            )
        )
    with conn.cursor() as cur:
        temp = _copy_rows_to_temp(cur, columns=columns, casts=casts, rows=values, suffix="cube_facts")
        try:
            keys = ("grid_type", "grid_level", "space_code", "time_bucket", "band", "cube_version")
            cur.execute(sql_template.format(source_sql=_deduplicated_temp_source(temp, keys)))
            _backfill_missing_cell_geom(cur, temp)
        finally:
            _drop_temp_table(cur, temp)


def _postgres_values_source(columns: tuple[str, ...], casts: tuple[str, ...], row_count: int) -> str:
    if row_count <= 0:
        raise ValueError("row_count must be greater than 0")
    row_sql = "(" + ", ".join(f"%s::{cast}" for cast in casts) + ")"
    values_sql = ", ".join(row_sql for _ in range(row_count))
    return f"SELECT * FROM (VALUES {values_sql}) AS source ({', '.join(columns)})"


def _batches(values: list[tuple[Any, ...]], batch_size: int) -> Iterable[list[tuple[Any, ...]]]:
    size = max(1, int(batch_size))
    for idx in range(0, len(values), size):
        yield values[idx : idx + size]


def _flatten(values: list[tuple[Any, ...]]) -> tuple[Any, ...]:
    return tuple(item for row in values for item in row)


def _copy_rows_to_temp(
    cursor: Any,
    *,
    columns: tuple[str, ...],
    casts: tuple[str, ...],
    rows: list[tuple[Any, ...]],
    suffix: str,
) -> str:
    """Load rows into a typed temp table so the MERGE reads server-side storage."""
    temp = f"tmp_ingest_{suffix}_{uuid4().hex[:8]}"
    cursor.execute(
        f"CREATE TEMP TABLE {temp} ("
        + ", ".join(f"{column} {cast}" for column, cast in zip(columns, casts))
        + ")"
    )
    with cursor.copy("COPY " + temp + " (" + ", ".join(columns) + ") FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
    return temp


def _deduplicated_temp_source(temp: str, key_columns: tuple[str, ...]) -> str:
    """OpenGauss rejects duplicate source keys inside one MERGE; keep one row per key."""
    keys = ", ".join(key_columns)
    return f"SELECT DISTINCT ON ({keys}) * FROM {temp} ORDER BY {keys}"


_CUBE_FACT_KEY_MATCH = " AND ".join(
    f"target.{column} = source.{column}" for column in ("grid_type", "grid_level", "space_code", "time_bucket", "band", "cube_version")
)


def _backfill_missing_cell_geom(cursor: Any, temp: str) -> None:
    """为 cell_geom 缺失的历史行补几何。

    MERGE 的 UPDATE 分支刻意不重写 cell_geom(见 upsert_cube_facts_postgres 注释), 因此迁移或历史
    遗留的 `cell_geom IS NULL` 行需要在这里兜住。先做一次廉价探测, 没有 NULL 行时整段零成本;
    有 NULL 行时才按 ON 键从 temp 源表取几何回填。
    """
    cursor.execute("SELECT 1 FROM rs_cube_cell_fact WHERE cell_geom IS NULL LIMIT 1")
    if cursor.fetchone() is None:
        return
    cursor.execute(
        f"""UPDATE rs_cube_cell_fact target
            SET cell_geom = ST_SetSRID(ST_GeomFromGeoJSON(source.cell_geom_geojson), 4326)
            FROM {temp} source
            WHERE target.cell_geom IS NULL AND {_CUBE_FACT_KEY_MATCH}"""
    )


def _drop_temp_table(cursor: Any, temp: str) -> None:
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {temp}")
    except Exception:
        pass


def _postgres_batch_size(args: argparse.Namespace) -> int:
    return max(1, int(getattr(args, "postgres_batch_size", DEFAULT_POSTGRES_BATCH_SIZE) or DEFAULT_POSTGRES_BATCH_SIZE))


def _upsert_job_status(
    conn: sqlite3.Connection,
    job_id: str,
    status: str,
    params_json: dict,
    stats_json: dict | None = None,
    error_msg: str | None = None,
    output_snapshot: str | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
) -> None:
    row = conn.execute("SELECT retry_count FROM rs_ingest_job WHERE job_id = ?", (job_id,)).fetchone()
    retry_count = int(row[0]) if row else 0
    if status == "running" and row:
        retry_count += 1
    conn.execute(
        """
        INSERT INTO rs_ingest_job (
          job_id, status, params_json, stats_json, error_msg, retry_count, started_at, finished_at, output_snapshot, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(job_id) DO UPDATE SET
          status=excluded.status,
          params_json=excluded.params_json,
          stats_json=excluded.stats_json,
          error_msg=excluded.error_msg,
          retry_count=excluded.retry_count,
          started_at=excluded.started_at,
          finished_at=excluded.finished_at,
          output_snapshot=excluded.output_snapshot,
          updated_at=CURRENT_TIMESTAMP
        """,
        (
            job_id,
            status,
            json.dumps(params_json, ensure_ascii=False),
            json.dumps(stats_json or {}, ensure_ascii=False),
            error_msg,
            retry_count,
            started_at,
            finished_at,
            output_snapshot,
        ),
    )


def _upsert_job_status_postgres(
    conn: Any,
    job_id: str,
    status: str,
    params_json: dict,
    stats_json: dict | None = None,
    error_msg: str | None = None,
    output_snapshot: str | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT retry_count FROM rs_ingest_job WHERE job_id = %s", (job_id,))
        row = cur.fetchone()
        retry_count = int(row[0]) if row else 0
        if status == "running" and row:
            retry_count += 1

        cur.execute(
            """
            MERGE INTO rs_ingest_job target
            USING (
              SELECT
                %s::varchar(128) AS job_id,
                %s::text AS status,
                %s::jsonb AS params_json,
                %s::jsonb AS stats_json,
                %s::text AS error_msg,
                %s::int AS retry_count,
                %s::timestamptz AS started_at,
                %s::timestamptz AS finished_at,
                %s::text AS output_snapshot
            ) source
            ON (CAST(target.job_id AS VARCHAR(128)) = source.job_id)
            WHEN MATCHED THEN UPDATE SET
              status = source.status,
              params_json = source.params_json,
              stats_json = source.stats_json,
              error_msg = source.error_msg,
              retry_count = source.retry_count,
              started_at = source.started_at,
              finished_at = source.finished_at,
              output_snapshot = source.output_snapshot,
              updated_at = NOW()
            WHEN NOT MATCHED THEN INSERT (
              job_id, status, params_json, stats_json, error_msg, retry_count,
              started_at, finished_at, output_snapshot
            ) VALUES (
              source.job_id, source.status, source.params_json, source.stats_json, source.error_msg, source.retry_count,
              source.started_at, source.finished_at, source.output_snapshot
            )
            """,
            (
                job_id,
                status,
                json.dumps(params_json, ensure_ascii=False),
                json.dumps(stats_json or {}, ensure_ascii=False),
                error_msg,
                retry_count,
                _parse_timestamp(started_at) if started_at else None,
                _parse_timestamp(finished_at) if finished_at else None,
                output_snapshot,
            ),
        )


def _resolve_backends(args: argparse.Namespace) -> tuple[str, str]:
    metadata_backend = getattr(args, "metadata_backend", "postgres")
    asset_storage_backend = getattr(args, "asset_storage_backend", None)
    if not asset_storage_backend:
        asset_storage_backend = "local" if metadata_backend == "sqlite" else "minio"
    return metadata_backend, asset_storage_backend


def run_ingest(args: argparse.Namespace) -> dict:
    run_dir = Path(args.run_dir)
    if not run_dir.exists():
        raise FileNotFoundError(f"Run directory not found: {run_dir}")
    rows_path = run_dir / "index_rows.jsonl"
    if not rows_path.exists():
        raise FileNotFoundError(f"index_rows.jsonl not found under run dir: {run_dir}")

    metadata_backend, asset_storage_backend = _resolve_backends(args)
    postgres_batch_size = _postgres_batch_size(args)

    started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    params = {
        "run_dir": str(run_dir.resolve()),
        "dataset": args.dataset,
        "sensor": args.sensor,
        "asset_version": args.asset_version,
        "cube_version": args.cube_version,
        "quality_rule": args.quality_rule,
        "metadata_backend": metadata_backend,
        "asset_storage_backend": asset_storage_backend,
        "postgres_batch_size": postgres_batch_size,
    }

    rows = load_rows(rows_path)
    if asset_storage_backend == "minio":
        asset_uri_map = upload_assets_to_minio(
            rows=rows,
            dataset=args.dataset,
            sensor=args.sensor,
            asset_version=args.asset_version,
            endpoint=args.minio_endpoint,
            access_key=args.minio_access_key,
            secret_key=args.minio_secret_key,
            bucket=args.minio_bucket,
            prefix=args.minio_prefix,
            secure=bool(args.minio_secure),
            workers=max(1, int(args.minio_upload_workers)),
        )
    else:
        asset_uri_map = materialize_cog_assets(
            rows=rows,
            dataset=args.dataset,
            sensor=args.sensor,
            asset_version=args.asset_version,
            cog_output_root=Path(args.cog_output_root),
            materialize_mode=args.cog_materialize_mode,
        )

    raw_records = build_raw_asset_records(
        rows=rows,
        dataset=args.dataset,
        sensor=args.sensor,
        asset_version=args.asset_version,
        run_id=args.job_id,
        asset_uri_map=asset_uri_map,
    )
    cube_records = build_cube_fact_records(
        rows=rows,
        cube_version=args.cube_version,
        run_id=args.job_id,
        quality_rule=args.quality_rule,
        asset_uri_map=asset_uri_map,
    )

    stats = {
        "run_dir": str(run_dir.resolve()),
        "input_rows": len(rows),
        "materialized_cog_assets": len(asset_uri_map),
        "raw_asset_rows": len(raw_records),
        "cube_fact_rows": len(cube_records),
        "metadata_backend": metadata_backend,
        "asset_storage_backend": asset_storage_backend,
        "postgres_batch_size": postgres_batch_size,
    }

    if metadata_backend == "sqlite":
        db_path = Path(args.db_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA journal_mode = WAL")
        try:
            ensure_tables(conn)
            _upsert_job_status(
                conn,
                job_id=args.job_id,
                status="running",
                params_json=params,
                started_at=started_at,
            )
            upsert_raw_assets(conn, raw_records)
            upsert_cube_facts(conn, cube_records)
            finished_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            _upsert_job_status(
                conn,
                job_id=args.job_id,
                status="succeeded",
                params_json=params,
                stats_json=stats,
                output_snapshot=f"cube_version={args.cube_version},job_id={args.job_id}",
                started_at=started_at,
                finished_at=finished_at,
            )
            conn.commit()
            _report_cube_fact_metrics(
                cube_records,
                data_type=str(getattr(args, "data_type", "optical") or "optical"),
                dataset=str(args.dataset),
                sensor=str(args.sensor),
            )
            return stats
        except Exception as exc:
            finished_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            _upsert_job_status(
                conn,
                job_id=args.job_id,
                status="failed",
                params_json=params,
                error_msg=str(exc),
                started_at=started_at,
                finished_at=finished_at,
            )
            conn.commit()
            logger.error("ingest.failed backend=sqlite job_id=%s error=%s", args.job_id, exc)
            raise
        finally:
            conn.close()

    if not args.postgres_dsn:
        raise ValueError("--postgres-dsn is required when metadata-backend=postgres")

    try:
        import psycopg
    except ModuleNotFoundError as exc:
        raise RuntimeError("Postgres backend requires `psycopg` package") from exc

    try:
        conn_ctx = psycopg.connect(args.postgres_dsn, client_encoding="UTF8", connect_timeout=10)
    except TypeError:
        try:
            conn_ctx = psycopg.connect(args.postgres_dsn, client_encoding="UTF8")
        except TypeError:
            conn_ctx = psycopg.connect(args.postgres_dsn)

    with conn_ctx as conn:
        try:
            ensure_tables_postgres(conn)
            _upsert_job_status_postgres(
                conn,
                job_id=args.job_id,
                status="running",
                params_json=params,
                started_at=started_at,
            )
            upsert_raw_assets_postgres(conn, raw_records, batch_size=postgres_batch_size)
            upsert_cube_facts_postgres(conn, cube_records, batch_size=postgres_batch_size)
            finished_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            _upsert_job_status_postgres(
                conn,
                job_id=args.job_id,
                status="succeeded",
                params_json=params,
                stats_json=stats,
                output_snapshot=f"cube_version={args.cube_version},job_id={args.job_id}",
                started_at=started_at,
                finished_at=finished_at,
            )
            conn.commit()
            _report_cube_fact_metrics(
                cube_records,
                data_type=str(getattr(args, "data_type", "optical") or "optical"),
                dataset=str(args.dataset),
                sensor=str(args.sensor),
            )
            return stats
        except Exception as exc:
            finished_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            conn.rollback()
            _upsert_job_status_postgres(
                conn,
                job_id=args.job_id,
                status="failed",
                params_json=params,
                error_msg=str(exc),
                started_at=started_at,
                finished_at=finished_at,
            )
            conn.commit()
            logger.error("ingest.failed backend=postgres job_id=%s error=%s", args.job_id, exc)
            raise


def main() -> None:
    configure_logging(service="cube-ray-ingest")
    args = parse_args()
    start = time.perf_counter()
    stats = run_ingest(args)
    stats["elapsed_sec"] = round(time.perf_counter() - start, 3)
    logger.info("ingest.finished job_id=%s elapsed_sec=%s", args.job_id, stats["elapsed_sec"])
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
