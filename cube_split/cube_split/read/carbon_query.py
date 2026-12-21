from __future__ import annotations

import argparse
import json
from typing import Any

from grid_core.sdk import CubeEncoderSDK

from cube_split import runtime_config
from cube_split.ingest.carbon_ingest_job import (
    carbon_measurement_metadata,
    explicit_carbon_measurement_name,
    finite_carbon_measurement_values,
    parse_carbon_metadata,
    strip_carbon_measurement_suffix,
)
from cube_split.partition.carbon_products import normalize_carbon_product_type


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Query carbon satellite observations by AOI and time")
    parser.add_argument("--metadata-backend", default="postgres", choices=["postgres"], help="Metadata backend")
    parser.add_argument("--postgres-dsn", default=runtime_config.postgres_dsn(), help="PostgreSQL DSN when metadata-backend=postgres")
    parser.add_argument("--bbox", nargs=4, type=float, required=True, metavar=("MIN_LON", "MIN_LAT", "MAX_LON", "MAX_LAT"))
    parser.add_argument("--time-start", required=True, help="Start time bucket such as 20201231")
    parser.add_argument("--time-end", required=True, help="End time bucket such as 20201231")
    parser.add_argument("--quality-flags", nargs="*", default=None, help="Quality flags to include")
    parser.add_argument("--product-type", default="xco2", help="Product type")
    parser.add_argument("--measurement-name", default=None, help="Measurement/band name filter such as SIF_758nm")
    parser.add_argument("--grid-type", default="isea4h", choices=["geohash", "mgrs", "isea4h"])
    parser.add_argument("--grid-level", type=int, default=6)
    parser.add_argument("--cube-version", default="v1")
    parser.add_argument("--limit", type=int, default=10000)
    return parser.parse_args()


def _decode_json(value: Any) -> Any:
    if not value:
        return {}
    if isinstance(value, (dict, list)):
        return value
    return json.loads(value)


def _postgres_row_to_dict(row: dict[str, Any]) -> dict[str, Any]:
    item = dict(row)
    item["footprint_geojson"] = _decode_json(item.get("footprint_geojson"))
    item["metadata_json"] = _decode_json(item.get("metadata_json"))
    if item.get("acq_time") is not None:
        item["acq_time"] = item["acq_time"].isoformat().replace("+00:00", "Z")
    if item.get("ingest_time") is not None:
        item["ingest_time"] = item["ingest_time"].isoformat().replace("+00:00", "Z")
    return item


def _normalize_query_row_measurements(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Expose one row per SIF wavelength without duplicating explicit stored rows.

    Old managed ingest stored one row per sounding with
    ``band_code='sif'`` and could stamp ``measurement_name=SIF_758nm`` plus an
    ``observation_id`` suffix while keeping both wavelengths in
    ``metadata_json.measurement_values``.  Readback emits the missing band(s)
    from that full map unless an explicit stored row already covers them.
    """
    parsed_rows: list[tuple[dict[str, Any], dict[str, Any]]] = []
    covered: set[tuple[str, str, str, str, str]] = set()
    for row in rows:
        metadata = parse_carbon_metadata(row.get("metadata_json"))
        parsed_rows.append((row, metadata))
        name = explicit_carbon_measurement_name(metadata)
        if name is None:
            continue
        values = finite_carbon_measurement_values(metadata)
        base_observation_id = strip_carbon_measurement_suffix(
            str(row.get("observation_id") or ""),
            [name, *values],
        )
        covered.add(
            (
                str(row.get("satellite") or ""),
                str(row.get("product_type") or ""),
                str(row.get("cube_version") or ""),
                base_observation_id,
                name,
            )
        )

    normalized: list[dict[str, Any]] = []
    for row, metadata in parsed_rows:
        satellite = str(row.get("satellite") or "")
        product_type = str(row.get("product_type") or "")
        cube_version = str(row.get("cube_version") or "")
        observation_id = str(row.get("observation_id") or "")
        explicit_name = explicit_carbon_measurement_name(metadata)
        values = finite_carbon_measurement_values(metadata)
        if explicit_name is not None:
            item = dict(row)
            item["metadata_json"] = metadata
            normalized.append(item)
            try:
                is_sif_product = normalize_carbon_product_type(product_type) == "sif"
            except ValueError:
                is_sif_product = False
            if len(values) <= 1 or not is_sif_product:
                continue
            base_observation_id = strip_carbon_measurement_suffix(observation_id, [explicit_name, *values])
            for name, measurement_value in values.items():
                if name == explicit_name:
                    continue
                band_key = (satellite, product_type, cube_version, base_observation_id, name)
                if band_key in covered:
                    continue
                item = dict(row)
                item["observation_id"] = f"{base_observation_id}:{name}"
                item["xco2"] = measurement_value
                item["metadata_json"] = carbon_measurement_metadata(metadata, name, measurement_value)
                normalized.append(item)
                covered.add(band_key)
            continue
        if not values:
            item = dict(row)
            item["metadata_json"] = metadata
            normalized.append(item)
            continue
        base_observation_id = strip_carbon_measurement_suffix(observation_id, values)
        for name, measurement_value in values.items():
            band_key = (satellite, product_type, cube_version, base_observation_id, name)
            if band_key in covered:
                continue
            item = dict(row)
            item["observation_id"] = f"{base_observation_id}:{name}"
            item["xco2"] = measurement_value
            item["metadata_json"] = carbon_measurement_metadata(metadata, name, measurement_value)
            normalized.append(item)
            covered.add(band_key)
    normalized.sort(key=lambda item: (str(item.get("acq_time") or ""), str(item.get("observation_id") or "")))
    return normalized


def query_carbon_observations(
    *,
    postgres_dsn: str = "",
    metadata_backend: str = "postgres",
    bbox: list[float],
    time_start: str,
    time_end: str,
    quality_flags: list[str] | None = None,
    product_type: str = "xco2",
    measurement_name: str | None = None,
    grid_type: str = "isea4h",
    grid_level: int = 6,
    cube_version: str = "v1",
    limit: int = 10000,
) -> list[dict[str, Any]]:
    normalized_product_type = normalize_carbon_product_type(product_type)
    sdk = CubeEncoderSDK()
    cells = sdk.cover_compact(
        grid_type=grid_type,
        requested_grid_level=grid_level,
        cover_mode="intersect",
        bbox=bbox,
        crs="EPSG:4326",
    )
    space_codes = sorted({cell.space_code for cell in cells})
    if not space_codes:
        return []

    min_lon, min_lat, max_lon, max_lat = map(float, bbox)
    select_sql = """
        SELECT
          satellite, product_type, observation_id, acq_time, time_bucket,
          grid_type, grid_level, space_code, st_code, xco2, quality_flag,
          center_lon, center_lat, footprint_geojson, source_uri, source_index,
          metadata_json, cube_version, run_id, ingest_time
        FROM rs_carbon_observation_fact
    """
    if metadata_backend != "postgres":
        raise ValueError(f"Unsupported metadata_backend: {metadata_backend}")
    postgres_dsn = postgres_dsn or runtime_config.postgres_dsn()
    if not postgres_dsn:
        raise ValueError("postgres_dsn is required when metadata_backend=postgres")
    try:
        import psycopg
        from psycopg.rows import dict_row
    except ModuleNotFoundError as exc:
        raise RuntimeError("Postgres backend requires `psycopg` package") from exc

    where = [
        "grid_type = %s",
        "grid_level = %s",
        "time_bucket >= %s",
        "time_bucket <= %s",
        "product_type = %s",
        "cube_version = %s",
        "space_code = ANY(%s)",
    ]
    params: list[Any] = [
        grid_type,
        int(grid_level),
        str(time_start),
        str(time_end),
        normalized_product_type,
        cube_version,
        space_codes,
    ]
    if quality_flags:
        normalized_quality_flags = [str(flag) for flag in quality_flags]
        where.append("quality_flag = ANY(%s)")
        params.append(normalized_quality_flags)
    if measurement_name:
        normalized_measurement_name = str(measurement_name)
        where.append(
            "((metadata_json->>'measurement_name') = %s OR "
            "(metadata_json->'measurement_values'->>%s::text) IS NOT NULL)"
        )
        params.extend([normalized_measurement_name, normalized_measurement_name])
    where.extend(
        [
            "center_lon >= %s",
            "center_lon <= %s",
            "center_lat >= %s",
            "center_lat <= %s",
        ]
    )
    params.extend([min_lon, max_lon, min_lat, max_lat, max(1, int(limit))])
    sql = f"""
        {select_sql}
        WHERE {' AND '.join(where)}
        ORDER BY acq_time, observation_id
        LIMIT %s
    """
    with psycopg.connect(postgres_dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = [_postgres_row_to_dict(row) for row in cur.fetchall()]
    rows = _normalize_query_row_measurements(rows)
    if measurement_name:
        expected_name = str(measurement_name)
        rows = [
            row
            for row in rows
            if explicit_carbon_measurement_name(parse_carbon_metadata(row.get("metadata_json"))) == expected_name
        ]
    return rows[: max(1, int(limit))]


def summarize_xco2(rows: list[dict[str, Any]]) -> dict[str, float | int | None]:
    if not rows:
        return {"count": 0, "xco2_min": None, "xco2_max": None, "xco2_avg": None}
    values = [float(row["xco2"]) for row in rows]
    return {
        "count": len(values),
        "xco2_min": min(values),
        "xco2_max": max(values),
        "xco2_avg": sum(values) / len(values),
    }


def main() -> None:
    args = _parse_args()
    rows = query_carbon_observations(
        postgres_dsn=args.postgres_dsn,
        metadata_backend=args.metadata_backend,
        bbox=args.bbox,
        time_start=args.time_start,
        time_end=args.time_end,
        quality_flags=args.quality_flags,
        product_type=args.product_type,
        measurement_name=args.measurement_name,
        grid_type=args.grid_type,
        grid_level=args.grid_level,
        cube_version=args.cube_version,
        limit=args.limit,
    )
    print(json.dumps({"summary": summarize_xco2(rows), "rows": rows}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
