from __future__ import annotations

import argparse
import json
import math
import re
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from cube_split import runtime_config
from cube_split.partition.carbon_products import normalize_carbon_product_type
from cube_split.tile_probe import TileProbeMetric, report_tile_metrics


@dataclass(frozen=True)
class CarbonObservationFact:
    satellite: str
    product_type: str
    observation_id: str
    acq_time: str
    time_bucket: str
    grid_type: str
    grid_level: int
    space_code: str
    st_code: str
    xco2: float
    quality_flag: str | None
    center_lon: float
    center_lat: float
    footprint_geojson: str
    source_uri: str
    source_index: int | None
    metadata_json: str
    cube_version: str
    run_id: str
    band_code: str | None = None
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


def _resolve_carbon_fact_sfc(row: CarbonObservationFact) -> tuple[int | None, int | None, str | None, str | None]:
    if (
        row.morton_code_64 is not None
        and row.hilbert_code_64 is not None
        and row.morton_code_128 is not None
        and row.hilbert_code_128 is not None
    ):
        return row.morton_code_64, row.hilbert_code_64, row.morton_code_128, row.hilbert_code_128
    try:
        return _get_safe_encode_sfc()(
            row.center_lon,
            row.center_lat,
            row.acq_time or row.time_bucket,
            row.grid_type,
            row.grid_level,
            time_granularity="second",
        )
    except Exception:
        return None, None, None, None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest carbon satellite observation rows into metadata storage")
    parser.add_argument("--run-dir", default="", help="Directory containing carbon_observation_rows.jsonl")
    parser.add_argument("--rows-path", default="", help="Explicit carbon observation JSONL path")
    parser.add_argument("--job-id", required=True, help="Ingestion job id")
    parser.add_argument("--cube-version", default="v1", help="Carbon fact version")
    parser.add_argument("--metadata-backend", default="postgres", choices=["postgres"], help="Metadata backend")
    parser.add_argument("--postgres-dsn", default=runtime_config.postgres_dsn(), help="PostgreSQL DSN when metadata-backend=postgres")
    return parser.parse_args()


def ensure_carbon_tables_postgres(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS rs_carbon_observation_fact (
              id BIGSERIAL PRIMARY KEY,
              satellite TEXT NOT NULL,
              product_type TEXT NOT NULL,
              observation_id TEXT NOT NULL,
              acq_time TIMESTAMPTZ NOT NULL,
              time_bucket TEXT NOT NULL,
              grid_type TEXT NOT NULL,
              grid_level INTEGER NOT NULL,
              space_code TEXT NOT NULL,
              st_code TEXT NOT NULL,
              xco2 DOUBLE PRECISION NOT NULL,
              quality_flag TEXT,
              center_lon DOUBLE PRECISION NOT NULL,
              center_lat DOUBLE PRECISION NOT NULL,
              footprint_geojson JSONB NOT NULL,
              source_uri TEXT NOT NULL,
              source_index INTEGER,
              metadata_json JSONB NOT NULL,
              cube_version TEXT NOT NULL,
              run_id TEXT NOT NULL,
              morton_code_64 NUMERIC(20, 0),
              hilbert_code_64 NUMERIC(20, 0),
              morton_code_128 VARCHAR(32),
              hilbert_code_128 VARCHAR(32),
              ingest_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              UNIQUE (satellite, observation_id, product_type, cube_version)
            );
            """
        )
        cur.execute("ALTER TABLE rs_carbon_observation_fact ADD COLUMN IF NOT EXISTS morton_code_64 NUMERIC(20, 0);")
        cur.execute("ALTER TABLE rs_carbon_observation_fact ADD COLUMN IF NOT EXISTS hilbert_code_64 NUMERIC(20, 0);")
        cur.execute("ALTER TABLE rs_carbon_observation_fact ADD COLUMN IF NOT EXISTS morton_code_128 VARCHAR(32);")
        cur.execute("ALTER TABLE rs_carbon_observation_fact ADD COLUMN IF NOT EXISTS hilbert_code_128 VARCHAR(32);")
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_carbon_fact_grid_time
              ON rs_carbon_observation_fact (grid_type, grid_level, time_bucket, space_code);
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_carbon_fact_quality
              ON rs_carbon_observation_fact (product_type, quality_flag);
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_carbon_fact_acq_time
              ON rs_carbon_observation_fact (acq_time);
            """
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


def _resolve_rows_path(args: argparse.Namespace) -> Path:
    if getattr(args, "rows_path", ""):
        rows_path = Path(args.rows_path)
    else:
        run_dir = Path(args.run_dir)
        rows_path = run_dir / "carbon_observation_rows.jsonl"
        if not rows_path.exists():
            rows_path = run_dir / "index_rows.jsonl"
    if not rows_path.exists():
        raise FileNotFoundError(f"Carbon observation rows not found: {rows_path}")
    return rows_path


def _iter_carbon_rows(rows_path: Path) -> Iterable[dict[str, Any]]:
    with rows_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            text = line.strip()
            if text:
                yield json.loads(text)


def load_carbon_rows(rows_path: Path) -> list[dict[str, Any]]:
    rows = list(_iter_carbon_rows(rows_path))
    if not rows:
        raise RuntimeError(f"No rows found in: {rows_path}")
    return rows


def _json_text(value: Any) -> str:
    if value is None:
        return "{}"
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def parse_carbon_metadata(value: Any) -> dict[str, Any]:
    """Decode the JSON object stored in metadata_json without dropping unknown keys."""
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def explicit_carbon_measurement_name(metadata: dict[str, Any]) -> str | None:
    value = metadata.get("measurement_name")
    if value is None:
        return None
    text = str(value)
    return text if text.strip() else None


_MEASUREMENT_KEY_RE = re.compile(r"[^a-z0-9]+")


def _normalize_measurement_key(value: Any) -> str:
    return _MEASUREMENT_KEY_RE.sub("", str(value).casefold())


def strip_carbon_measurement_suffix(observation_id: str, measurement_names: Any) -> str:
    if isinstance(measurement_names, (list, tuple)) and len(measurement_names) == 1:
        name = str(measurement_names[0])
        if not name:
            return observation_id
        suffix = f":{name}"
        return observation_id[: -len(suffix)] if observation_id.endswith(suffix) else observation_id
    names = {str(name) for name in measurement_names if str(name)}
    if not names:
        return observation_id
    for name in sorted(names, key=len, reverse=True):
        suffix = f":{name}"
        if observation_id.endswith(suffix):
            return observation_id[: -len(suffix)]
    return observation_id


def _band_code_is_generic(
    band_code: str | None,
    values: dict[str, float],
    explicit_name: str | None,
) -> bool:
    if band_code is None or not str(band_code).strip():
        return False
    normalized_band_code = _normalize_measurement_key(band_code)
    if normalized_band_code != "sif":
        # 仅 ``sif`` 会落到通用展开分支；其它显式波段名无需再扫描 measurement_values。
        return False
    for name in values:
        if _normalize_measurement_key(name) == normalized_band_code:
            return False
    if explicit_name is not None and _normalize_measurement_key(explicit_name) == normalized_band_code:
        return False
    return True


def is_generic_carbon_band_code(band_code: str | None, metadata: dict[str, Any]) -> bool:
    """Legacy managed SIF bands use band_code='sif' for a single sounding row.

    A band code that exactly matches a measurement key (for example
    ``SIF_758nm``) is an explicit band and must stay exact.  The generic
    ``sif`` band code in an old managed output does not match the wavelength
    keys, even if the partitioner had stamped ``measurement_name=SIF_758nm``
    on the row, so it is still classified as a generic observation row.
    """
    values = finite_carbon_measurement_values(metadata)
    explicit_name = explicit_carbon_measurement_name(metadata)
    return _band_code_is_generic(band_code, values, explicit_name)


def carbon_measurement_metadata(
    metadata: dict[str, Any],
    name: str,
    value: float,
) -> dict[str, Any]:
    units = metadata.get("measurement_units")
    units = units if isinstance(units, dict) else {}
    unit = units.get(name)
    item_metadata = dict(metadata)
    item_metadata.update(
        {
            "measurement_name": name,
            "measurement_value": value,
            "measurement_unit": str(unit) if unit not in (None, "") else None,
        }
    )
    return item_metadata


def finite_carbon_measurement_values(metadata: dict[str, Any]) -> dict[str, float]:
    raw_values = metadata.get("measurement_values")
    if not isinstance(raw_values, dict):
        return {}
    values: dict[str, float] = {}
    for name, raw_value in raw_values.items():
        if isinstance(raw_value, bool):
            continue
        try:
            value = float(raw_value)
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(value):
            values[str(name)] = value
    return values


def _expand_carbon_measurement_values(
    observation_id: str,
    value: float,
    metadata: dict[str, Any],
    *,
    values: dict[str, float],
    explicit_name: str | None,
    generic: bool = False,
) -> list[tuple[str, float, dict[str, Any]]]:
    if not generic and explicit_name is not None:
        return [(observation_id, float(value), metadata)]
    if not values:
        return [(observation_id, float(value), metadata)]
    names = [*values]
    if explicit_name is not None:
        names.append(explicit_name)
    base_observation_id = strip_carbon_measurement_suffix(observation_id, names)
    expanded: list[tuple[str, float, dict[str, Any]]] = []
    for name, measurement_value in values.items():
        item_metadata = carbon_measurement_metadata(metadata, name, measurement_value)
        expanded.append((f"{base_observation_id}:{name}", measurement_value, item_metadata))
    return expanded


def expand_carbon_measurement(
    *,
    observation_id: str,
    value: float,
    metadata: dict[str, Any],
    generic: bool = False,
) -> list[tuple[str, float, dict[str, Any]]]:
    """Return one (observation_id, value, metadata) item per finite measurement.

    Legacy generic SIF rows carry a single sounding row whose
    ``metadata_json.measurement_values`` maps every wavelength to a value.
    Expanding them keeps the full map and units while giving each wavelength
    its own canonical suffixed observation identity, matching partition
    output.  Explicit per-band rows are returned unchanged unless the caller
    marks the row as a generic legacy band (``band_code='sif'``); the suffix
    of a legacy row (for example ``:SIF_758nm``) is stripped before the
    canonical ``:<measurement>`` identity is rebuilt.
    """
    return _expand_carbon_measurement_values(
        observation_id,
        value,
        metadata,
        values=finite_carbon_measurement_values(metadata),
        explicit_name=explicit_carbon_measurement_name(metadata),
        generic=generic,
    )


def _fact_is_generic_with_values(
    fact: CarbonObservationFact,
    values: dict[str, float],
    explicit_name: str | None,
) -> bool:
    if _band_code_is_generic(fact.band_code, values, explicit_name):
        return True
    if fact.band_code is None:
        return explicit_name is None and bool(values)
    if explicit_name is not None:
        return False
    if not values:
        return False
    normalized_band_code = _normalize_measurement_key(fact.band_code)
    for name in values:
        if _normalize_measurement_key(name) == normalized_band_code:
            return False
    return True


def _fact_is_generic_band(fact: CarbonObservationFact, metadata: dict[str, Any]) -> bool:
    return _fact_is_generic_with_values(
        fact,
        finite_carbon_measurement_values(metadata),
        explicit_carbon_measurement_name(metadata),
    )


def _explicit_measurement_coverage(
    facts: list[CarbonObservationFact],
) -> set[tuple[str, str, str, str, str]]:
    covered: set[tuple[str, str, str, str, str]] = set()
    for fact in facts:
        metadata = parse_carbon_metadata(fact.metadata_json)
        values = finite_carbon_measurement_values(metadata)
        explicit_name = explicit_carbon_measurement_name(metadata)
        if _fact_is_generic_with_values(fact, values, explicit_name):
            continue
        if explicit_name is None:
            continue
        base_observation_id = strip_carbon_measurement_suffix(fact.observation_id, [explicit_name])
        covered.add((fact.satellite, fact.product_type, fact.cube_version, base_observation_id, explicit_name))
    return covered


def _metadata_may_have_measurement_keys(value: Any) -> bool:
    """Return False only when the JSON text cannot contain measurement keys.

    Plain XCO2 rows carry no ``measurement_values``/``measurement_name`` keys;
    decoding their metadata only to discover an empty mapping is pure overhead.
    Any backslash is treated conservatively because JSON key escapes could hide
    either key, and non-string values still go through the full parser.
    """
    if not isinstance(value, str):
        return True
    if not value or value == "{}":
        return False
    if "\\" in value:
        return True
    return '"measurement_values"' in value or '"measurement_name"' in value


def expand_carbon_facts(facts: list[CarbonObservationFact]) -> list[CarbonObservationFact]:
    expanded_facts: dict[tuple[str, str, str, str], CarbonObservationFact] = {}
    parsed: list[
        tuple[CarbonObservationFact, dict[str, Any] | None, dict[str, float] | None, str | None, bool]
    ] = []
    covered: set[tuple[str, str, str, str, str]] = set()
    for fact in facts:
        if not _metadata_may_have_measurement_keys(fact.metadata_json):
            # Missing both keys means values={} and explicit_name=None, which
            # inserts the fact unchanged and contributes nothing to ``covered``
            # regardless of band_code/product_type. Keep the tuple so output
            # ordering is identical to the full metadata path.
            parsed.append((fact, None, None, None, False))
            continue
        metadata = parse_carbon_metadata(fact.metadata_json)
        values = finite_carbon_measurement_values(metadata)
        explicit_name = explicit_carbon_measurement_name(metadata)
        is_generic = _fact_is_generic_with_values(fact, values, explicit_name)
        if not is_generic and explicit_name is not None:
            base_observation_id = strip_carbon_measurement_suffix(fact.observation_id, [explicit_name])
            covered.add((fact.satellite, fact.product_type, fact.cube_version, base_observation_id, explicit_name))
        if is_generic or (
            fact.band_code is None and fact.product_type == "sif" and explicit_name is not None and len(values) > 1
        ):
            parsed.append((fact, metadata, values, explicit_name, is_generic))
        else:
            # 显式波段与普通 XCO2 行不需要在第二轮重放 metadata；避免保留数十万份
            # 解码后的 dict（手工入库 51 万行时内存显著下降）。
            parsed.append((fact, None, None, None, False))
    for fact, metadata, values, explicit_name, is_generic in parsed:
        identity = (fact.satellite, fact.observation_id, fact.product_type, fact.cube_version)
        if not is_generic:
            expanded_facts[identity] = fact
            # Manual ingest has no band_code column.  A legacy row stamped
            # measurement_name=SIF_758nm with the full wavelength map still
            # needs the missing wavelength, while explicit managed bands
            # (band_code set to the exact band) stay exact.
            if metadata is not None and values is not None and fact.band_code is None and fact.product_type == "sif" and explicit_name is not None and len(values) > 1:
                base_observation_id = strip_carbon_measurement_suffix(
                    fact.observation_id,
                    [explicit_name, *values],
                )
                for name, measurement_value in values.items():
                    if name == explicit_name:
                        continue
                    band_key = (fact.satellite, fact.product_type, fact.cube_version, base_observation_id, name)
                    if band_key in covered:
                        continue
                    item_fact = replace(
                        fact,
                        observation_id=f"{base_observation_id}:{name}",
                        xco2=measurement_value,
                        metadata_json=json.dumps(
                            carbon_measurement_metadata(metadata, name, measurement_value),
                            ensure_ascii=False,
                        ),
                    )
                    expanded_facts[
                        (item_fact.satellite, item_fact.observation_id, item_fact.product_type, item_fact.cube_version)
                    ] = item_fact
                    covered.add(band_key)
            continue
        if not values or metadata is None:
            expanded_facts[identity] = fact
            continue
        if explicit_name is None:
            base_observation_id = strip_carbon_measurement_suffix(fact.observation_id, [*values, explicit_name])
            item_base_observation_id = strip_carbon_measurement_suffix(fact.observation_id, [*values])
        else:
            base_observation_id = item_base_observation_id = strip_carbon_measurement_suffix(
                fact.observation_id, [*values, explicit_name],
            )
        for name, measurement_value in values.items():
            item_metadata = carbon_measurement_metadata(metadata, name, measurement_value)
            measurement_name = explicit_carbon_measurement_name(item_metadata)
            if measurement_name is not None and (
                fact.satellite,
                fact.product_type,
                fact.cube_version,
                base_observation_id,
                measurement_name,
            ) in covered:
                continue
            item_fact = replace(
                fact,
                observation_id=f"{item_base_observation_id}:{name}",
                xco2=measurement_value,
                metadata_json=json.dumps(item_metadata, ensure_ascii=False),
            )
            expanded_facts[
                (item_fact.satellite, item_fact.observation_id, item_fact.product_type, item_fact.cube_version)
            ] = item_fact
            if measurement_name is not None:
                covered.add((fact.satellite, fact.product_type, fact.cube_version, base_observation_id, measurement_name))
    return list(expanded_facts.values())


def _collect_carbon_facts(
    rows: Iterable[dict[str, Any]], cube_version: str, run_id: str,
) -> tuple[dict[tuple[str, str, str, str, str], CarbonObservationFact], int]:
    facts: dict[tuple[str, str, str, str, str], CarbonObservationFact] = {}
    normalized_product_types: dict[str, str] = {}
    input_rows = 0
    for row in rows:
        input_rows += 1
        raw_product_type = str(row.get("product_type") or "xco2")
        try:
            product_type = normalized_product_types[raw_product_type]
        except KeyError:
            product_type = normalize_carbon_product_type(raw_product_type)
            normalized_product_types[raw_product_type] = product_type
        band_code = None if row.get("band_code") in (None, "") else str(row.get("band_code"))
        key = (str(row["satellite"]), str(row["observation_id"]), product_type, cube_version, band_code or "")
        facts[key] = CarbonObservationFact(
            satellite=key[0],
            product_type=product_type,
            observation_id=key[1],
            acq_time=str(row["acq_time"]),
            time_bucket=str(row["time_bucket"]),
            grid_type=str(row["grid_type"]),
            grid_level=int(row["grid_level"]),
            space_code=str(row["space_code"]),
            st_code=str(row["st_code"]),
            xco2=float(row["xco2"]),
            quality_flag=(None if row.get("quality_flag") is None else str(row.get("quality_flag"))),
            center_lon=float(row["center_lon"]),
            center_lat=float(row["center_lat"]),
            footprint_geojson=_json_text(row.get("footprint_geojson")),
            source_uri=str(row.get("source_uri") or ""),
            source_index=(None if row.get("source_index") is None else int(row["source_index"])),
            metadata_json=_json_text(row.get("metadata_json")),
            cube_version=cube_version,
            run_id=run_id,
            band_code=band_code,
        )
    return facts, input_rows


def build_carbon_facts(rows: Iterable[dict[str, Any]], cube_version: str, run_id: str) -> list[CarbonObservationFact]:
    facts, _input_rows = _collect_carbon_facts(rows, cube_version, run_id)
    return expand_carbon_facts(list(facts.values()))


def _report_carbon_fact_metrics(rows: list[CarbonObservationFact]) -> None:
    report_tile_metrics(
        TileProbeMetric(
            task_name="cube.partition.carbon.ingest",
            tile_type="ingest",
            method_name="merge.rs_carbon_observation_fact",
            attributes={
                "cube.stage": "ingest",
                "cube.target_table": "rs_carbon_observation_fact",
                "cube.data_type": "carbon",
                "cube.satellite": row.satellite,
                "cube.product_type": row.product_type,
                "cube.grid_type": row.grid_type,
                "cube.grid_level": row.grid_level,
                "cube.space_code": row.space_code,
                "cube.time_bucket": row.time_bucket,
                "cube.st_code": row.st_code,
                "cube.observation_id": row.observation_id,
                "cube.source_index": row.source_index,
                "cube.run_id": row.run_id,
                "cube.cube_version": row.cube_version,
            },
        )
        for row in rows
    )


def upsert_carbon_facts_postgres(conn: Any, rows: list[CarbonObservationFact]) -> None:
    if not rows:
        return
    columns = """
        satellite TEXT NOT NULL,
        product_type TEXT NOT NULL,
        observation_id TEXT NOT NULL,
        acq_time TIMESTAMPTZ NOT NULL,
        time_bucket TEXT NOT NULL,
        grid_type TEXT NOT NULL,
        grid_level INTEGER NOT NULL,
        space_code TEXT NOT NULL,
        st_code TEXT NOT NULL,
        xco2 DOUBLE PRECISION NOT NULL,
        quality_flag TEXT,
        center_lon DOUBLE PRECISION NOT NULL,
        center_lat DOUBLE PRECISION NOT NULL,
        footprint_geojson JSONB NOT NULL,
        source_uri TEXT NOT NULL,
        source_index INTEGER,
        metadata_json JSONB NOT NULL,
        cube_version TEXT NOT NULL,
        run_id TEXT NOT NULL,
        morton_code_64 NUMERIC(20, 0),
        hilbert_code_64 NUMERIC(20, 0),
        morton_code_128 VARCHAR(32),
        hilbert_code_128 VARCHAR(32)
    """
    merge_sql = """
        MERGE INTO rs_carbon_observation_fact target
        USING tmp_carbon_observation_fact source
        ON (
          target.satellite = source.satellite
          AND target.observation_id = source.observation_id
          AND target.product_type = source.product_type
          AND target.cube_version = source.cube_version
        )
        WHEN MATCHED THEN UPDATE SET
          acq_time = source.acq_time,
          time_bucket = source.time_bucket,
          grid_type = source.grid_type,
          grid_level = source.grid_level,
          space_code = source.space_code,
          st_code = source.st_code,
          xco2 = source.xco2,
          quality_flag = source.quality_flag,
          center_lon = source.center_lon,
          center_lat = source.center_lat,
          footprint_geojson = source.footprint_geojson,
          source_uri = source.source_uri,
          source_index = source.source_index,
          metadata_json = source.metadata_json,
          run_id = source.run_id,
          morton_code_64 = source.morton_code_64,
          hilbert_code_64 = source.hilbert_code_64,
          morton_code_128 = source.morton_code_128,
          hilbert_code_128 = source.hilbert_code_128,
          ingest_time = NOW()
        WHEN NOT MATCHED THEN INSERT (
          satellite, product_type, observation_id, acq_time, time_bucket,
          grid_type, grid_level, space_code, st_code, xco2, quality_flag,
          center_lon, center_lat, footprint_geojson, source_uri, source_index,
          metadata_json, cube_version, run_id,
          morton_code_64, hilbert_code_64, morton_code_128, hilbert_code_128
        ) VALUES (
          source.satellite, source.product_type, source.observation_id, source.acq_time, source.time_bucket,
          source.grid_type, source.grid_level, source.space_code, source.st_code, source.xco2, source.quality_flag,
          source.center_lon, source.center_lat, source.footprint_geojson, source.source_uri, source.source_index,
          source.metadata_json, source.cube_version, source.run_id,
          source.morton_code_64, source.hilbert_code_64, source.morton_code_128, source.hilbert_code_128
        )
    """
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS tmp_carbon_observation_fact")
        cur.execute(f"CREATE TEMP TABLE tmp_carbon_observation_fact ({columns})")
        with cur.copy(
            """
            COPY tmp_carbon_observation_fact (
              satellite, product_type, observation_id, acq_time, time_bucket,
              grid_type, grid_level, space_code, st_code, xco2, quality_flag,
              center_lon, center_lat, footprint_geojson, source_uri, source_index,
              metadata_json, cube_version, run_id,
              morton_code_64, hilbert_code_64, morton_code_128, hilbert_code_128
            ) FROM STDIN
            """
        ) as copy:
            for row in rows:
                copy.write_row(_carbon_fact_values(row))
        cur.execute(merge_sql)


def _carbon_fact_values(row: CarbonObservationFact) -> tuple[Any, ...]:
    m64, h64, m128, h128 = _resolve_carbon_fact_sfc(row)
    return (
        row.satellite,
        row.product_type,
        row.observation_id,
        _parse_timestamp(row.acq_time),
        row.time_bucket,
        row.grid_type,
        row.grid_level,
        row.space_code,
        row.st_code,
        row.xco2,
        row.quality_flag,
        row.center_lon,
        row.center_lat,
        row.footprint_geojson,
        row.source_uri,
        row.source_index,
        row.metadata_json,
        row.cube_version,
        row.run_id,
        m64,
        h64,
        m128,
        h128,
    )

def _upsert_job_status_postgres(
    conn: Any,
    *,
    job_id: str,
    status: str,
    params_json: dict[str, Any],
    stats_json: dict[str, Any] | None = None,
    error_msg: str | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
    output_snapshot: str | None = None,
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
                %s::text AS job_id,
                %s::text AS status,
                %s::jsonb AS params_json,
                %s::jsonb AS stats_json,
                %s::text AS error_msg,
                %s::int AS retry_count,
                %s::timestamptz AS started_at,
                %s::timestamptz AS finished_at,
                %s::text AS output_snapshot
            ) source
            ON (target.job_id = source.job_id)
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

def run_carbon_ingest(args: argparse.Namespace) -> dict[str, Any]:
    rows_path = _resolve_rows_path(args)
    started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    params = {
        "rows_path": str(rows_path.resolve()),
        "cube_version": args.cube_version,
        "metadata_backend": args.metadata_backend,
    }
    facts_by_key, input_rows = _collect_carbon_facts(
        _iter_carbon_rows(rows_path), args.cube_version, args.job_id,
    )
    if input_rows == 0:
        raise RuntimeError(f"No rows found in: {rows_path}")
    facts = expand_carbon_facts(list(facts_by_key.values()))
    del facts_by_key
    stats = {
        "rows_path": str(rows_path.resolve()),
        "input_rows": input_rows,
        "carbon_fact_rows": len(facts),
        "metadata_backend": args.metadata_backend,
    }

    if args.metadata_backend != "postgres":
        raise ValueError(f"Unsupported metadata_backend: {args.metadata_backend}")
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
            ensure_carbon_tables_postgres(conn)
            _upsert_job_status_postgres(
                conn,
                job_id=args.job_id,
                status="running",
                params_json=params,
                started_at=started_at,
            )
            upsert_carbon_facts_postgres(conn, facts)
            finished_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            _upsert_job_status_postgres(
                conn,
                job_id=args.job_id,
                status="succeeded",
                params_json=params,
                stats_json=stats,
                started_at=started_at,
                finished_at=finished_at,
                output_snapshot=f"cube_version={args.cube_version},job_id={args.job_id}",
            )
            conn.commit()
            _report_carbon_fact_metrics(facts)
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
            raise


def main() -> None:
    args = parse_args()
    start = time.perf_counter()
    stats = run_carbon_ingest(args)
    stats["elapsed_sec"] = round(time.perf_counter() - start, 3)
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
