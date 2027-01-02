from __future__ import annotations

import json
import math
import re
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC
from functools import lru_cache
from threading import BoundedSemaphore
from typing import Any, Protocol
from urllib.parse import urlparse

from psycopg.rows import dict_row
from pyproj import CRS

from cube_web.services.quality_contracts import QualityResult, RuleSnapshot, TerminalQualityStatus
from cube_web.services.quality_object_reader import QualityObjectReader

DEFAULT_RULE_SET_VERSION = "2026.09.12-v10"

# Optional rules can be toggled on/off via quality config. Mandatory rules always run.
OPTIONAL_QUALITY_RULE_CODES = frozenset(
    {
        "asset_crs",
        "optical_band_contract",
        "carbon_schema",
        "carbon_coordinates",
        "carbon_xco2_range",
        "carbon_sif_range",
        "nodata_ratio",
        "pixel_anomaly",
    }
)

_NODATA_RATIO_WARN_THRESHOLD = 0.999
_PIXEL_ANOMALY_MAX_ABS = 1_000_000_000.0

RULE_NAMES = {
    "index_schema": "索引结构完整性",
    "output_count_consistency": "输出数量一致性",
    "output_reference_integrity": "输出引用完整性",
    "grid_method_agreement": "格网与剖分方式一致性",
    "cell_bbox_validity": "格网边界有效性",
    "time_bucket_consistency": "采集时间分桶一致性",
    "asset_readability": "数据单元可读性",
    "asset_crs": "数据单元坐标系",
    "window_bounds": "像素窗口边界",
    "optical_band_contract": "光学波段规范",
    "carbon_schema": "碳卫星数据结构",
    "carbon_coordinates": "碳卫星坐标有效性",
    "carbon_xco2_range": "XCO2 数值范围",
    "carbon_sif_range": "SIF 数值范围",
    "nodata_ratio": "NoData 比例检查",
    "pixel_anomaly": "像元异常检查",
}

RULE_DESCRIPTIONS = {
    "index_schema": "检查索引记录是否具备完整的格网编码和关联信息。",
    "output_count_consistency": "核对输出瓦片、索引与源数据单元数量是否一致。",
    "output_reference_integrity": "检查索引引用的瓦片或输出对象是否真实存在。",
    "grid_method_agreement": "确认格网类型、层级和剖分方式与任务配置一致。",
    "cell_bbox_validity": "验证瓦片边界是否为合法的经纬度范围并且方向正确。",
    "time_bucket_consistency": "检查索引记录的采集时间分桶是否与数据单元采集时间一致。",
    "asset_readability": "尝试读取输出数据，确认文件可打开且内容可访问。",
    "asset_crs": "检查数据单元是否声明有效且可解析的坐标参考系。",
    "window_bounds": "验证像素窗口没有超出源影像的有效行列范围。",
    "optical_band_contract": "检查光学产品波段名称、数量和展示字段是否符合规范。",
    "carbon_schema": "检查碳卫星文件是否包含规定的观测变量和维度结构。",
    "carbon_coordinates": "验证碳卫星观测经纬度是否存在且处于合法范围。",
    "carbon_xco2_range": "检查XCO2观测值是否落在物理合理范围内。",
    "carbon_sif_range": "检查 TanSat SIF 观测值是否落在产品允许范围内。",
    "nodata_ratio": "抽样检查源数据有效像元比例，NoData 比例超过阈值时告警。",
    "pixel_anomaly": "抽样检查源数据像元的非有限值和数值范围，发现异常像元时告警。",
}

OPTICAL_AUXILIARY_VARIABLE_BANDS = frozenset({
    "aerosol_qa", "bqa", "cloud_qa", "pixel_qa", "qa_pixel", "qa_radsat", "radsat_qa", "sr_aerosol", "sr_qa_aerosol",
})

# Carbon rules all read the same version-scoped index attributes. They are
# evaluated from one bounded streaming scan so enabling several optional rules
# does not repeat the full partition_indexes scan or materialize every row.
CARBON_INDEX_RULE_CODES = frozenset({
    "carbon_schema",
    "carbon_coordinates",
    "carbon_xco2_range",
    "carbon_sif_range",
})
_CARBON_INDEX_FETCH_SIZE = 500
# Carbon quality no longer inspects footprints (the rule was removed), so drop
# the bulkiest attribute from the wire/sort payload and keep per-row parsing
# bounded on 500k+ observation outputs.
_CARBON_INDEX_SQL = (
    "SELECT output_id, source_asset_id, "
    "CASE WHEN jsonb_typeof(attributes) = 'object' "
    "THEN attributes - 'footprint_geojson' ELSE attributes END AS attributes "
    "FROM partition_indexes WHERE dataset_id = %s AND output_version = %s ORDER BY output_id"
)
_CARBON_SIF_MIN = -0.5
_CARBON_SIF_MAX = 5.0
_NETCDF_FILL_ABS = 1.0e30
_CARBON_SIF_TANSAT_BOUNDS = (_CARBON_SIF_MIN, _CARBON_SIF_MAX)
_CARBON_SIF_TROPOMI_BOUNDS = (-10.0, 10.0)
_CARBON_SIF_OCO2_BOUNDS = (-20.0, 20.0)
_NO_PARSED_NUMBER = object()

# Embedded quality runs inspect COG sources concurrently, but the worker count
# is bounded both per run and across every run in this process.
_ASSET_INSPECT_PER_RUN_WORKERS = 4
_ASSET_INSPECT_GLOBAL_LIMIT = 8
_ASSET_INSPECT_WINDOW = _ASSET_INSPECT_PER_RUN_WORKERS * 2
_ASSET_INSPECT_SLOTS = BoundedSemaphore(_ASSET_INSPECT_GLOBAL_LIMIT)


@dataclass(frozen=True)
class RuleContext:
    dataset_id: str
    output_version: str
    data_type: str
    product_type: str | None
    repository: Any
    object_reader: Any


@dataclass(frozen=True)
class QualityFinding:
    error_code: str
    message: str
    source_asset_id: str | None = None
    band_code: str | None = None
    tile_id: str | None = None
    index_id: str | None = None
    output_id: str | None = None
    row_number: int | None = None
    field: str | None = None
    context: Mapping[str, Any] | None = None


class QualityRule(Protocol):
    code: str
    name: str
    applicability: Mapping[str, Any]
    mandatory: bool
    parameters: Mapping[str, Any]
    implementation_version: str

    def applies(self, *, data_type: str, product_type: str | None) -> bool: ...

    def evaluate(self, context: RuleContext) -> Iterable[QualityFinding]: ...


@dataclass(frozen=True)
class RegisteredRule:
    code: str
    name: str
    applicability: Mapping[str, Any]
    mandatory: bool
    parameters: Mapping[str, Any]
    implementation_version: str = "1.0.0"
    evaluator: Callable[[RuleContext], Iterable[QualityFinding]] = lambda _: ()

    def applies(self, *, data_type: str, product_type: str | None) -> bool:
        data_types = self.applicability.get("data_types", ())
        product_types = self.applicability.get("product_types")
        return data_type in data_types and (product_types is None or product_type in product_types)

    def evaluate(self, context: RuleContext) -> Iterable[QualityFinding]:
        return self.evaluator(context)


class RuleRegistry:
    def __init__(self, rules: Iterable[QualityRule]) -> None:
        definitions = tuple(rules)
        self._rules = {rule.code: rule for rule in definitions}
        if len(self._rules) != len(definitions):
            raise ValueError("quality rule codes must be unique")

    def get(self, code: str) -> QualityRule | None:
        return self._rules.get(code)

    def all(self) -> tuple[QualityRule, ...]:
        return tuple(self._rules.values())

    def applicable(self, *, data_type: str, product_type: str | None) -> tuple[QualityRule, ...]:
        return tuple(rule for rule in self._rules.values() if rule.applies(data_type=data_type, product_type=product_type))


def default_enabled_optional_rules() -> frozenset[str]:
    """Optional rules are enabled by default; callers may narrow the set via config."""
    return OPTIONAL_QUALITY_RULE_CODES


def normalize_enabled_optional_rules(codes: Iterable[str] | None) -> tuple[str, ...]:
    """Validate and normalize an optional-rule enablement list.

    Only known optional rule codes are accepted. Order follows the registry definition order.
    """
    if codes is None:
        selected = set(default_enabled_optional_rules())
    else:
        selected: set[str] = set()
        for raw in codes:
            code = str(raw or "").strip()
            if not code:
                continue
            if code not in OPTIONAL_QUALITY_RULE_CODES:
                raise ValueError(f"unknown or non-optional quality rule: {code}")
            selected.add(code)
    registry_order = [rule.code for rule in default_rule_registry().all() if rule.code in OPTIONAL_QUALITY_RULE_CODES]
    return tuple(code for code in registry_order if code in selected)


def is_rule_enabled(rule: QualityRule, *, enabled_optional_rules: Iterable[str] | None) -> bool:
    if rule.mandatory:
        return True
    enabled = set(enabled_optional_rules) if enabled_optional_rules is not None else set(default_enabled_optional_rules())
    return rule.code in enabled


def snapshot_rules(
    registry: RuleRegistry,
    *,
    data_type: str,
    product_type: str | None,
    enabled_optional_rules: Iterable[str] | None = None,
) -> tuple[RuleSnapshot, ...]:
    """Build the executable rule snapshot for one dataset.

    Mandatory applicable rules always appear. Optional rules appear only when enabled.
    """
    enabled = (
        set(normalize_enabled_optional_rules(enabled_optional_rules))
        if enabled_optional_rules is not None
        else set(default_enabled_optional_rules())
    )
    snapshots: list[RuleSnapshot] = []
    for rule in registry.applicable(data_type=data_type, product_type=product_type):
        if not is_rule_enabled(rule, enabled_optional_rules=enabled):
            continue
        snapshots.append(
            RuleSnapshot(
                code=rule.code,
                name=rule.name,
                description=RULE_DESCRIPTIONS.get(rule.code, ""),
                applicability=dict(rule.applicability),
                mandatory=rule.mandatory,
                parameters=dict(rule.parameters),
                implementation_version=rule.implementation_version,
            )
        )
    return tuple(snapshots)


def reduce_quality_status(results: list[QualityResult], execution_error: str | None) -> TerminalQualityStatus:
    if execution_error is not None or any(item.status == "error" for item in results):
        return "error"
    if any(item.status == "fail" for item in results):
        return "fail"
    if any(item.status == "warn" for item in results):
        return "warn"
    return "pass"


def _index_schema(context: RuleContext) -> Iterable[QualityFinding]:
    with context.repository.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM partition_indexes WHERE dataset_id = %s AND output_version = %s AND st_code IS NULL",
            (context.dataset_id, context.output_version),
        )
        missing = int(cur.fetchone()[0])
    if missing:
        yield QualityFinding("missing_st_code", f"{missing} index rows have no ST code", field="st_code")


def _rows(context: RuleContext, sql: str, params: tuple[Any, ...] | None = None) -> list[Mapping[str, Any]]:
    with context.repository.cursor() as cur:
        cur.execute(sql, params or (context.dataset_id, context.output_version))
        columns = tuple(column.name for column in cur.description)
        return [dict(zip(columns, row)) for row in cur.fetchall()]


def _output_reference_integrity(context: RuleContext) -> Iterable[QualityFinding]:
    for row in _rows(
        context,
        "SELECT i.output_id FROM partition_indexes i LEFT JOIN partition_tiles t ON t.output_id = i.tile_output_id "
        "WHERE i.dataset_id = %s AND i.output_version = %s AND i.tile_output_id IS NOT NULL AND t.output_id IS NULL",
    ):
        yield QualityFinding(
            "missing_tile_reference", "index references a missing tile", index_id=row["output_id"], output_id=row["output_id"]
        )


def _grid_method_agreement(context: RuleContext) -> Iterable[QualityFinding]:
    version_rows = _rows(
        context,
        "SELECT grid_type, requested_grid_level, partition_method FROM partition_output_versions "
        "WHERE dataset_id = %s AND output_version = %s",
    )
    if not version_rows:
        yield QualityFinding("missing_output_version", "quality target has no output version")
        return
    version = version_rows[0]
    expected_grid_type = version["grid_type"]
    expected_grid_level = int(version["requested_grid_level"])
    # Carbon outputs reference immutable raw observation files; they never turn
    # a NetCDF/HDF source into a generated entity raster.
    expected_kind = "logical_reference" if context.data_type == "carbon" else (
        "entity_file" if version["partition_method"] == "entity" else "logical_reference"
    )
    # Only fetch rows that can produce a finding; matching rows dominate large
    # outputs (for example 500k+ carbon observations) and need no Python work.
    for row in _rows(
        context,
        "SELECT output_id, grid_type, grid_level, tile_kind FROM partition_tiles "
        "WHERE dataset_id = %s AND output_version = %s "
        "AND (grid_type <> %s OR grid_level <> %s OR tile_kind <> %s)",
        (context.dataset_id, context.output_version, expected_grid_type, expected_grid_level, expected_kind),
    ):
        if row["grid_type"] != expected_grid_type or int(row["grid_level"]) != expected_grid_level:
            yield QualityFinding(
                "tile_grid_mismatch", "tile grid does not match output version", tile_id=row["output_id"], output_id=row["output_id"]
            )
        if row["tile_kind"] != expected_kind:
            yield QualityFinding(
                "tile_kind_mismatch",
                f"{version['partition_method']} output requires {expected_kind}",
                tile_id=row["output_id"],
                output_id=row["output_id"],
                field="tile_kind",
            )
    for table in ("partition_indexes", "partition_grid_cells"):
        for row in _rows(
            context,
            f"SELECT output_id, grid_type, grid_level FROM {table} "
            "WHERE dataset_id = %s AND output_version = %s AND (grid_type <> %s OR grid_level <> %s)",
            (context.dataset_id, context.output_version, expected_grid_type, expected_grid_level),
        ):
            if row["grid_type"] != expected_grid_type or int(row["grid_level"]) != expected_grid_level:
                yield QualityFinding("detail_grid_mismatch", f"{table} grid does not match output version", output_id=row["output_id"])


def _bbox_is_valid(value: Any) -> bool:
    if isinstance(value, str):
        import json

        value = json.loads(value)
    if not isinstance(value, (list, tuple)) or len(value) != 4:
        return False
    try:
        west, south, east, north = (float(item) for item in value)
    except (TypeError, ValueError):
        return False
    return -180 <= west < east <= 180 and -90 <= south < north <= 90


def _cell_bbox_validity(context: RuleContext) -> Iterable[QualityFinding]:
    for row in _rows(context, "SELECT output_id, bbox FROM partition_grid_cells WHERE dataset_id = %s AND output_version = %s"):
        if not _bbox_is_valid(row["bbox"]):
            yield QualityFinding(
                "invalid_bbox",
                "grid cell bbox must be [west, south, east, north] in WGS84 bounds",
                output_id=row["output_id"],
                field="bbox",
            )


def _time_bucket_consistency(context: RuleContext) -> Iterable[QualityFinding]:
    # Filter in SQL so the common valid case does not ship every index row to
    # the worker. Keep the Python check below as the authoritative validation.
    for row in _rows(
        context,
        "SELECT output_id, acquisition_time, time_bucket FROM partition_indexes "
        "WHERE dataset_id = %s AND output_version = %s AND ("
        "time_bucket IS NULL OR time_bucket = '' OR ("
        "acquisition_time IS NOT NULL AND ("
        "acquisition_time < '1000-01-01 00:00:00+00'::timestamptz OR "
        "LEFT(time_bucket, 8) <> to_char(acquisition_time AT TIME ZONE 'UTC', 'YYYYMMDD'))))",
    ):
        time_bucket = str(row["time_bucket"] or "")
        acquisition_time = row["acquisition_time"]
        if not time_bucket:
            yield QualityFinding(
                "missing_time_bucket",
                "index has no time bucket",
                index_id=row["output_id"],
                output_id=row["output_id"],
                field="time_bucket",
            )
        elif acquisition_time is not None and not time_bucket.startswith(acquisition_time.astimezone(UTC).strftime("%Y%m%d")):
            yield QualityFinding(
                "time_bucket_mismatch",
                "time bucket does not match acquisition date",
                index_id=row["output_id"],
                output_id=row["output_id"],
                field="time_bucket",
            )


def _asset_readability(context: RuleContext) -> Iterable[QualityFinding]:
    rows = _rows(
        context,
        "SELECT source_asset_id, cog_uri, source_uri, source_format, checksum "
        "FROM partition_dataset_assets a WHERE dataset_id = %s AND EXISTS ("
        "SELECT 1 FROM partition_indexes i WHERE i.dataset_id = a.dataset_id "
        "AND i.output_version = %s AND i.source_asset_id = a.source_asset_id)",
    )
    if (
        rows
        and context.data_type != "carbon"
        and type(context.object_reader) is QualityObjectReader
    ):
        remote_candidates = [
            {
                "uri": str(row.get("cog_uri") or row.get("source_uri") or ""),
                "source_format": str(row.get("source_format") or ""),
                "expected_checksum": str(row.get("checksum") or ""),
            }
            for row in rows
            if str(row.get("source_format") or "") == "cog"
            and _is_supported_object_uri(str(row.get("cog_uri") or row.get("source_uri") or ""))
            and re.fullmatch(r"[0-9a-f]{64}", str(row.get("checksum") or "")) is not None
        ]
        if remote_candidates:
            context.object_reader.preload_remote_inspections(
                remote_candidates,
                sample_pixels=bool(getattr(context.object_reader, "prefetch_pixel_samples", False)),
            )
    if (
        len(rows) > 1
        and context.data_type != "carbon"
        and type(context.object_reader) is QualityObjectReader
    ):
        yield from _evaluate_asset_readability_rows_concurrently(
            rows, data_type=context.data_type, object_reader=context.object_reader,
        )
        return
    yield from evaluate_asset_readability_rows(rows, data_type=context.data_type, object_reader=context.object_reader)


def evaluate_asset_readability_rows(
    rows: Iterable[Mapping[str, Any]], *, data_type: str, object_reader: Any,
) -> Iterable[QualityFinding]:
    """Compute source checks from version-scoped rows; no database access."""
    for row in rows:
        yield from _evaluate_asset_row(
            row, data_type=data_type, object_reader=object_reader, bounded=False,
        )


def _evaluate_asset_row(
    row: Mapping[str, Any], *, data_type: str, object_reader: Any, bounded: bool,
) -> tuple[QualityFinding, ...]:
    source_asset_id = row["source_asset_id"]
    source_uri = str(row.get("source_uri") or "")
    source_format = str(row.get("source_format") or "")
    object_uri = source_uri if data_type == "carbon" else str(row.get("cog_uri") or source_uri)
    findings: list[QualityFinding] = []
    source_contract_valid = True
    if data_type == "carbon":
        allowed = {
            "netcdf": (".nc", ".nc4"),
            "hdf5": (".h5", ".hdf", ".hdf5"),
            "sif": (".sif",),
        }
        if (
            source_format not in allowed
            or not _is_supported_object_uri(source_uri)
            or not source_uri.lower().endswith(allowed.get(source_format, ()))
        ):
            source_contract_valid = False
            findings.append(QualityFinding(
                "invalid_carbon_source",
                "carbon source must be an s3 NetCDF/HDF5/SIF asset matching source_format",
                source_asset_id=source_asset_id,
                field="source_uri",
            ))
    elif source_format != "cog" or not _is_supported_object_uri(object_uri):
        source_contract_valid = False
        findings.append(QualityFinding(
            "invalid_cog_uri",
            "source asset must use an s3 COG URI",
            source_asset_id=source_asset_id,
            field="cog_uri",
        ))
    checksum = str(row["checksum"] or "")
    checksum_valid = re.fullmatch(r"[0-9a-f]{64}", checksum) is not None
    if not checksum_valid:
        findings.append(QualityFinding(
            "invalid_checksum",
            "source asset checksum must be a SHA-256 hex digest",
            source_asset_id=source_asset_id,
            field="checksum",
        ))
    if not (source_contract_valid and checksum_valid):
        return tuple(findings)
    if object_reader is None:
        findings.append(QualityFinding(
            "object_reader_unavailable",
            "quality object reader is unavailable",
            source_asset_id=source_asset_id,
            field="source_uri",
        ))
        return tuple(findings)
    try:
        if bounded:
            with _ASSET_INSPECT_SLOTS:
                object_reader.inspect(object_uri, source_format, expected_checksum=checksum)
        else:
            object_reader.inspect(object_uri, source_format, expected_checksum=checksum)
    except Exception as exc:
        findings.append(QualityFinding(
            "source_object_unreadable",
            "source object does not exist or cannot be opened",
            source_asset_id=source_asset_id,
            field="source_uri",
            context={"reason": type(exc).__name__},
        ))
    return tuple(findings)


def _evaluate_asset_readability_rows_concurrently(
    rows: Iterable[Mapping[str, Any]], *, data_type: str, object_reader: QualityObjectReader,
) -> Iterable[QualityFinding]:
    """Inspect eligible COG rows in a bounded, ordered rolling window."""
    iterator = iter(rows)
    pending: deque[Future[tuple[QualityFinding, ...]]] = deque()
    exhausted = False
    with ThreadPoolExecutor(
        max_workers=_ASSET_INSPECT_PER_RUN_WORKERS,
        thread_name_prefix="cube-web-quality-inspect",
    ) as pool:
        try:
            while True:
                while not exhausted and len(pending) < _ASSET_INSPECT_WINDOW:
                    try:
                        row = next(iterator)
                    except StopIteration:
                        exhausted = True
                        break
                    pending.append(pool.submit(
                        _evaluate_asset_row,
                        row,
                        data_type=data_type,
                        object_reader=object_reader,
                        bounded=True,
                    ))
                if not pending:
                    return
                future = pending.popleft()
                try:
                    findings = future.result()
                except BaseException:
                    for remaining in pending:
                        remaining.cancel()
                    raise
                yield from findings
        finally:
            for remaining in pending:
                remaining.cancel()


def _is_supported_object_uri(value: str) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    parsed = urlparse(text)
    return parsed.scheme == "s3" and bool(parsed.netloc and parsed.path.strip("/"))


def _asset_crs(context: RuleContext) -> Iterable[QualityFinding]:
    if context.data_type == "carbon":
        return
    for row in _rows(
        context,
        "SELECT source_asset_id, cog_uri, source_format, crs, checksum FROM partition_dataset_assets a "
        "WHERE a.dataset_id = %s AND EXISTS (SELECT 1 FROM partition_indexes i WHERE i.dataset_id = a.dataset_id "
        "AND i.output_version = %s AND i.source_asset_id = a.source_asset_id)",
    ):
        value = str(row["crs"] or "").strip()
        if not value:
            yield QualityFinding("missing_crs", "source asset CRS is required", source_asset_id=row["source_asset_id"], field="crs")
            continue
        try:
            declared_crs = CRS.from_user_input(value)
        except Exception:
            yield QualityFinding(
                "invalid_crs",
                "source asset CRS is not a valid coordinate reference system",
                source_asset_id=row["source_asset_id"],
                field="crs",
            )
            continue
        if context.object_reader is None or row["source_format"] != "cog" or not row["cog_uri"]:
            continue
        try:
            inspection = context.object_reader.inspect(
                str(row["cog_uri"]),
                "cog",
                expected_checksum=str(row["checksum"]),
            )
            actual_crs = CRS.from_user_input(inspection.crs) if inspection.crs else None
        except Exception:
            # Object and raster readability belong to asset_readability.
            continue
        if actual_crs is not None and not declared_crs.equals(actual_crs):
            yield QualityFinding(
                "crs_metadata_mismatch",
                "declared CRS does not match the source raster CRS",
                source_asset_id=row["source_asset_id"],
                field="crs",
                context={"declared": declared_crs.to_string(), "actual": actual_crs.to_string()},
            )


def _band_contract(
    context: RuleContext,
    expected_type: str,
    *,
    allowed_variable_bands: frozenset[str] = frozenset(),
) -> Iterable[QualityFinding]:
    for row in _rows(
        context,
        "SELECT a.source_asset_id, b.band_code, b.band_type FROM partition_dataset_assets a "
        "LEFT JOIN partition_dataset_bands b ON b.dataset_id = a.dataset_id AND b.source_asset_id = a.source_asset_id "
        "WHERE a.dataset_id = %s AND EXISTS (SELECT 1 FROM partition_indexes i WHERE i.dataset_id = a.dataset_id "
        "AND i.output_version = %s AND i.source_asset_id = a.source_asset_id) "
        "ORDER BY a.source_asset_id, b.display_order, b.band_code",
    ):
        if not str(row["band_code"] or "").strip():
            yield QualityFinding(
                "missing_band_metadata",
                "source asset has no normalized band metadata",
                source_asset_id=row["source_asset_id"],
                band_code=None if row["band_code"] is None else str(row["band_code"]),
                field="band_code",
            )
        elif row["band_type"] != expected_type and not (
            row["band_type"] == "variable"
            and str(row["band_code"]).strip().lower() in allowed_variable_bands
        ):
            yield QualityFinding(
                "invalid_band_type",
                f"band_type must be {expected_type} for {context.data_type} data",
                source_asset_id=row["source_asset_id"],
                band_code=str(row["band_code"]),
                field="band_type",
                context={"band_code": row["band_code"], "actual": row["band_type"], "expected": expected_type},
            )


def _optical_band_contract(context: RuleContext) -> Iterable[QualityFinding]:
    return _band_contract(
        context,
        "spectral",
        allowed_variable_bands=OPTICAL_AUXILIARY_VARIABLE_BANDS,
    )


def _window_bounds(context: RuleContext) -> Iterable[QualityFinding]:
    for row in _rows(
        context,
        "SELECT i.output_id, i.window_col_off, i.window_row_off, i.window_width, i.window_height, t.width, t.height "
        "FROM partition_indexes i JOIN partition_tiles t ON t.output_id = i.tile_output_id "
        "WHERE i.dataset_id = %s AND i.output_version = %s AND i.tile_output_id IS NOT NULL "
        "AND i.window_col_off IS NOT NULL AND i.window_row_off IS NOT NULL "
        "AND i.window_width IS NOT NULL AND i.window_height IS NOT NULL "
        "AND t.width IS NOT NULL AND t.height IS NOT NULL",
    ):
        if None in (row["window_col_off"], row["window_row_off"], row["window_width"], row["window_height"], row["width"], row["height"]):
            continue
        if row["window_col_off"] + row["window_width"] > row["width"] or row["window_row_off"] + row["window_height"] > row["height"]:
            yield QualityFinding(
                "window_out_of_bounds",
                "index window exceeds tile dimensions",
                index_id=row["output_id"],
                output_id=row["output_id"],
                field="window",
            )


def _iter_source_inspections(context: RuleContext) -> Iterable[tuple[Mapping[str, Any], Any]]:
    """Sample source COG assets for optional pixel-level checks.

    Unreadable objects are deliberately skipped here: ``asset_readability``
    owns that failure and reports the authoritative error.
    """
    if context.data_type == "carbon" or context.object_reader is None:
        return
    rows = _rows(
        context,
        "SELECT a.source_asset_id, a.cog_uri, a.source_format, a.checksum "
        "FROM partition_dataset_assets a WHERE a.dataset_id = %s AND EXISTS ("
        "SELECT 1 FROM partition_indexes i WHERE i.dataset_id = a.dataset_id "
        "AND i.output_version = %s AND i.source_asset_id = a.source_asset_id) "
        "ORDER BY a.source_asset_id",
    )
    eligible = [
        (row, str(row.get("cog_uri") or ""), str(row.get("checksum") or "") or None)
        for row in rows
        if str(row.get("source_format") or "") == "cog" and str(row.get("cog_uri") or "")
    ]
    if len(eligible) > 1 and type(context.object_reader) is QualityObjectReader:
        def _inspect_one(item: tuple[Mapping[str, Any], str, str | None]):
            row, cog_uri, checksum = item
            try:
                with _ASSET_INSPECT_SLOTS:
                    inspection = context.object_reader.inspect(
                        cog_uri,
                        "cog",
                        sample_pixels=True,
                        expected_checksum=checksum,
                    )
            except Exception:
                return None
            return row, inspection

        with ThreadPoolExecutor(
            max_workers=min(_ASSET_INSPECT_PER_RUN_WORKERS, len(eligible)),
            thread_name_prefix="cube-web-quality-sample",
        ) as pool:
            for outcome in pool.map(_inspect_one, eligible):
                if outcome is not None:
                    yield outcome
        return
    for row, cog_uri, checksum in eligible:
        try:
            inspection = context.object_reader.inspect(
                cog_uri,
                "cog",
                sample_pixels=True,
                expected_checksum=checksum,
            )
        except Exception:
            continue
        yield row, inspection


def _nodata_ratio(context: RuleContext) -> Iterable[QualityFinding]:
    threshold = _NODATA_RATIO_WARN_THRESHOLD
    for row, inspection in _iter_source_inspections(context):
        sample_pixels = inspection.sample_pixels
        valid_pixels = inspection.valid_pixels
        if not sample_pixels or valid_pixels is None:
            continue
        ratio = 1.0 - float(valid_pixels) / float(sample_pixels)
        if ratio > threshold:
            yield QualityFinding(
                "nodata_ratio_exceeded",
                f"NoData 比例 {ratio:.3f} 超过阈值 {threshold:.3f}",
                source_asset_id=str(row["source_asset_id"]),
                field="nodata_ratio",
                context={
                    "nodata_ratio": round(ratio, 6),
                    "sample_pixels": int(sample_pixels),
                    "valid_pixels": int(valid_pixels),
                    "threshold": threshold,
                },
            )


def _pixel_anomaly(context: RuleContext) -> Iterable[QualityFinding]:
    limit = _PIXEL_ANOMALY_MAX_ABS
    for row, inspection in _iter_source_inspections(context):
        non_finite = int(inspection.non_finite_pixels or 0)
        low = inspection.sample_min
        high = inspection.sample_max
        out_of_range = (
            (low is not None and low < -limit)
            or (high is not None and high > limit)
        )
        if not non_finite and not out_of_range:
            continue
        yield QualityFinding(
            "pixel_value_anomaly",
            f"异常像元：非有限值 {non_finite} 个，抽样值域 [{low}, {high}]",
            source_asset_id=str(row["source_asset_id"]),
            field="pixel_value",
            context={
                "non_finite_pixels": non_finite,
                "sample_min": low,
                "sample_max": high,
                "max_abs": limit,
            },
        )


def _open_stream_cursor(repository: Any, cursor_name: str):
    """Open a bounded server-side cursor when the repository supports one."""
    try:
        return repository.cursor(name=cursor_name, row_factory=dict_row)
    except TypeError:
        pass
    try:
        return repository.cursor(row_factory=dict_row)
    except TypeError:
        return repository.cursor()


def _stream_query_rows(
    repository: Any,
    sql: str,
    params: tuple[Any, ...],
    *,
    cursor_name: str,
    fetch_size: int | None = None,
) -> Iterator[dict[str, Any]]:
    """Stream query rows in bounded batches; closing the iterator closes the cursor."""
    batch_size = max(1, int(_CARBON_INDEX_FETCH_SIZE if fetch_size is None else fetch_size))
    with _open_stream_cursor(repository, cursor_name) as cur:
        cur.execute(sql, params)
        try:
            cur.itersize = batch_size
        except (AttributeError, TypeError):
            pass
        fetchmany = getattr(cur, "fetchmany", None)
        columns: tuple[str, ...] | None = None
        if callable(fetchmany):
            while True:
                batch = fetchmany(batch_size)
                if not batch:
                    return
                for item in batch:
                    if isinstance(item, Mapping):
                        yield item if type(item) is dict else dict(item)
                        continue
                    if columns is None:
                        description = getattr(cur, "description", None) or ()
                        columns = tuple(getattr(column, "name", None) for column in description)
                    yield dict(zip(columns, item))
        fetchall = getattr(cur, "fetchall", None)
        rows = fetchall() if callable(fetchall) else list(cur)
        if rows:
            description = getattr(cur, "description", None) or ()
            columns = columns or tuple(getattr(column, "name", None) for column in description)
        for item in rows:
            if isinstance(item, Mapping):
                yield item if type(item) is dict else dict(item)
            else:
                yield dict(zip(columns or (), item))


def _decode_mapping(value: Any) -> dict[str, Any]:
    kind = type(value)
    if kind is dict:
        return value
    if kind is str or isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        if type(parsed) is dict:
            return parsed
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    if isinstance(value, Mapping):
        return dict(value)
    return {}


def _mapping_or_none(value: Any) -> Mapping[str, Any] | None:
    if type(value) is dict:
        return value
    return value if isinstance(value, Mapping) else None


def _normalize_carbon_attributes(value: Any) -> dict[str, Any]:
    attributes = dict(_decode_mapping(value))
    if "lon" not in attributes and "center_lon" in attributes:
        attributes["lon"] = attributes["center_lon"]
    if "lat" not in attributes and "center_lat" in attributes:
        attributes["lat"] = attributes["center_lat"]
    if "footprint" not in attributes and "footprint_geojson" in attributes:
        attributes["footprint"] = attributes["footprint_geojson"]
    return attributes


def _carbon_metadata(attributes: Mapping[str, Any]) -> dict[str, Any]:
    metadata = _decode_mapping(attributes.get("metadata_json"))
    if not metadata:
        metadata = _decode_mapping(attributes.get("metadata"))
    return metadata


def _carbon_measurement_values(
    attributes: Mapping[str, Any], metadata: Mapping[str, Any] | None = None,
) -> Mapping[str, Any] | None:
    metadata = metadata if metadata is not None else _carbon_metadata(attributes)
    values = metadata.get("measurement_values")
    if values is None:
        values = attributes.get("measurement_values")
    return _mapping_or_none(values)


def _finite_number(value: Any) -> float | None:
    kind = type(value)
    if kind is float:
        return value if math.isfinite(value) else None
    if kind is int:
        number = float(value)
        return number if math.isfinite(number) else None
    if value is None or kind is bool:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _is_fill_value(value: Any) -> bool:
    kind = type(value)
    if kind is float:
        return math.isfinite(value) and abs(value) >= _NETCDF_FILL_ABS
    if kind is int:
        number = float(value)
        return math.isfinite(number) and abs(number) >= _NETCDF_FILL_ABS
    if value is None or kind is bool:
        return False
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return False
        try:
            number = float(text)
        except ValueError:
            return False
    else:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return False
    return math.isfinite(number) and abs(number) >= _NETCDF_FILL_ABS


def _parse_carbon_value(value: Any) -> tuple[bool, float | None, Any]:
    """Classify one SIF/XCO2 value once.

    Returns ``(is_netcdf_fill, finite_number, parsed_float)``. Parsed floats
    are reused by the SIF range checks instead of converting the same JSON
    scalar repeatedly; non-numeric scalars carry a sentinel.
    """
    if type(value) is bool:
        return False, None, float(value)
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return False, None, _NO_PARSED_NUMBER
    if not math.isfinite(parsed):
        return False, None, parsed
    if abs(parsed) >= _NETCDF_FILL_ABS:
        return True, None, parsed
    return False, parsed, parsed


def _normalized_unit_text(value: Any) -> str:
    text = str(value or "").strip().casefold()
    text = text.replace("µ", "u").replace("μ", "u").replace("²", "2")
    return text.replace(" ", "").replace("^", "")


@lru_cache(maxsize=128)
def _unit_kind_text(text: str) -> str | None:
    text = _normalized_unit_text(text)
    if not text:
        return None
    if "sr" in text and "nm" in text:
        if text.startswith("mw"):
            return "mw_nm"
        if text.startswith("w"):
            return "w_nm"
    if "sr" in text and "um" in text:
        if text.startswith("mw"):
            return "mw_um"
        if text.startswith("w"):
            return "w_um"
    return "other"


def _unit_kind(value: Any) -> str | None:
    return _unit_kind_text(str(value or ""))


def _sif_unit_for(
    units: Mapping[str, Any],
    single_unit: Any,
    measurement_name: str,
    *,
    is_primary: bool,
) -> str | None:
    if measurement_name in units and units[measurement_name] not in (None, ""):
        return str(units[measurement_name])
    folded = str(measurement_name).strip().casefold()
    matches = [
        str(value) for key, value in units.items()
        if str(key).strip().casefold() == folded and value not in (None, "")
    ]
    if len(matches) == 1:
        return matches[0]
    if is_primary and single_unit not in (None, ""):
        return str(single_unit)
    distinct = {str(value) for value in units.values() if value not in (None, "")}
    if len(distinct) == 1:
        return next(iter(distinct))
    return None


def _compute_sif_product_kind(
    satellite: Any,
    product_type: Any,
    schema_kind: Any,
    source_format: Any,
    product: Any,
    product_name: Any,
    measurement_names: tuple[str, ...],
    unit_values: tuple[Any, ...],
) -> str:
    names_text = " ".join(measurement_names).casefold()
    text = (
        f"{satellite or ''} "
        f"{product_type or ''} "
        f"{schema_kind or ''} "
        f"{source_format or ''} "
        f"{product or ''} "
        f"{product_name or ''}"
    ).casefold()
    if (
        "tropomi" in text
        or "sentinel-5p" in text
        or "sentinel5p" in text
        or "s5p" in text
        or "743" in names_text
        or "735" in names_text
    ):
        return "tropomi"
    if (
        "oco2" in text
        or "oco-2" in text
        or "oco 2" in text
        or "740" in names_text
        or "757" in names_text
        or "daily_sif" in names_text
    ):
        return "oco2"
    if any(_unit_kind(value) == "w_um" for value in unit_values):
        return "oco2"
    if "tansat" in text or "758" in names_text:
        return "tansat"
    return "default"


@lru_cache(maxsize=256)
def _sif_product_kind_cached(
    satellite: Any,
    product_type: Any,
    schema_kind: Any,
    source_format: Any,
    product: Any,
    product_name: Any,
    measurement_names: tuple[str, ...],
    unit_values: tuple[Any, ...],
) -> str:
    return _compute_sif_product_kind(
        satellite,
        product_type,
        schema_kind,
        source_format,
        product,
        product_name,
        measurement_names,
        unit_values,
    )


def _sif_product_kind(
    attributes: Mapping[str, Any],
    metadata: Mapping[str, Any],
    measurement_names: Iterable[str],
    units: Mapping[str, Any],
) -> str:
    fields = (
        attributes.get("satellite"),
        attributes.get("product_type"),
        metadata.get("schema_kind"),
        metadata.get("source_format"),
        metadata.get("product"),
        metadata.get("product_name"),
    )
    names = tuple(map(str, measurement_names))
    unit_values = tuple(units.values())
    try:
        return _sif_product_kind_cached(*fields, names, unit_values)
    except TypeError:
        # Unhashable attribute/unit values fall back to the same computation.
        return _compute_sif_product_kind(*fields, names, unit_values)


def _sif_bounds(product_kind: str, unit_kind: str | None) -> tuple[float, float] | None:
    if unit_kind in (None, "mw_nm"):
        if product_kind == "tropomi":
            return _CARBON_SIF_TROPOMI_BOUNDS
        if product_kind == "oco2":
            return _CARBON_SIF_OCO2_BOUNDS
        return _CARBON_SIF_TANSAT_BOUNDS
    if unit_kind == "w_um":
        return _CARBON_SIF_OCO2_BOUNDS
    return None


@lru_cache(maxsize=128)
def _sif_bounds_for_unit(product_kind: str, unit: str | None) -> tuple[float, float] | None:
    return _sif_bounds(product_kind, _unit_kind_text(unit or ""))


def _sif_validation_entries(
    attributes: Mapping[str, Any], metadata: Mapping[str, Any] | None = None,
) -> list[tuple[str, Any, bool, Any]]:
    """Return every SIF value plus its single parsed number.

    Metadata maps may carry all soundings measurements (for example both
    ``SIF_758nm`` and ``SIF_771nm``) while ``xco2`` remains the legacy primary
    carrier. Both are validated; the primary is not reported twice when it is
    already represented in the metadata map. NetCDF fill sentinels are not data.
    """
    metadata = metadata if metadata is not None else _carbon_metadata(attributes)
    raw_values = _carbon_measurement_values(attributes, metadata)
    collected: list[tuple[str, Any, bool, Any]] = []
    represented: set[float] = set()
    if raw_values is not None:
        for raw_name, raw_value in raw_values.items():
            if raw_value is None:
                continue
            fill, number, parsed = _parse_carbon_value(raw_value)
            if fill:
                continue
            collected.append((str(raw_name), raw_value, False, parsed))
            if number is not None:
                represented.add(number)
    primary = attributes.get("xco2")
    if primary is not None and not (type(primary) is float and primary in represented):
        fill, primary_number, parsed = _parse_carbon_value(primary)
        if not fill and (primary_number is None or primary_number not in represented):
            label = attributes.get("measurement_name") or metadata.get("measurement_name") or "xco2"
            collected.append((str(label), primary, True, parsed))
    return collected


def _sif_validation_values(
    attributes: Mapping[str, Any], metadata: Mapping[str, Any] | None = None,
) -> list[tuple[str, Any, bool]]:
    return [
        (name, raw_value, is_primary)
        for name, raw_value, is_primary, _parsed in _sif_validation_entries(attributes, metadata)
    ]


def _carbon_schema_findings(row: Mapping[str, Any], attributes: Mapping[str, Any]) -> tuple[QualityFinding, ...]:
    # Validate the aliases directly (center_lon/center_lat) instead of copying
    # every recovered attribute map. Missing names stay sorted for stable output.
    missing: list[str] = []
    if "lat" not in attributes and "center_lat" not in attributes:
        missing.append("lat")
    if "lon" not in attributes and "center_lon" not in attributes:
        missing.append("lon")
    if "observation_id" not in attributes:
        missing.append("observation_id")
    if "xco2" not in attributes:
        missing.append("xco2")
    if not missing:
        return ()
    return (QualityFinding(
        "missing_carbon_fields",
        f"missing carbon fields: {', '.join(missing)}",
        source_asset_id=row.get("source_asset_id"),
        index_id=row.get("output_id"),
    ),)


def _carbon_coordinate_findings(row: Mapping[str, Any], attributes: Mapping[str, Any]) -> tuple[QualityFinding, ...]:
    lon = _finite_number(attributes["lon"] if "lon" in attributes else attributes.get("center_lon"))
    lat = _finite_number(attributes["lat"] if "lat" in attributes else attributes.get("center_lat"))
    if lon is not None and lat is not None and -180 <= lon <= 180 and -90 <= lat <= 90:
        return ()
    context = {"reason": "non_numeric"} if lon is None or lat is None else None
    return (QualityFinding(
        "invalid_coordinates",
        "carbon coordinates are outside WGS84 bounds",
        source_asset_id=row.get("source_asset_id"),
        index_id=row.get("output_id"),
        context=context,
    ),)


def _carbon_xco2_findings(row: Mapping[str, Any], attributes: Mapping[str, Any]) -> tuple[QualityFinding, ...]:
    raw_value = attributes.get("xco2")
    if raw_value is None:
        return ()
    fill, value, _parsed = _parse_carbon_value(raw_value)
    if fill:
        return ()
    if value is None:
        return (QualityFinding(
            "xco2_out_of_range",
            "xco2 must be between 0 and 1000 ppm",
            source_asset_id=row.get("source_asset_id"),
            index_id=row.get("output_id"),
            context={"reason": "non_numeric", "value": str(raw_value)},
        ),)
    if 0 < value < 1000:
        return ()
    return (QualityFinding(
        "xco2_out_of_range",
        "xco2 must be between 0 and 1000 ppm",
        source_asset_id=row.get("source_asset_id"),
        index_id=row.get("output_id"),
    ),)


def _carbon_sif_findings(row: Mapping[str, Any], attributes: Mapping[str, Any]) -> tuple[QualityFinding, ...]:
    metadata = _carbon_metadata(attributes)
    values = _sif_validation_entries(attributes, metadata)
    units = _mapping_or_none(metadata.get("measurement_units"))
    if units is None:
        units = _mapping_or_none(attributes.get("measurement_units")) or {}
    single_unit = metadata.get("measurement_unit") or attributes.get("measurement_unit")
    product = _sif_product_kind(attributes, metadata, [name for name, _raw, _primary, _parsed in values], units)
    findings: list[QualityFinding] = []
    for measurement_name, raw_value, is_primary, parsed in values:
        if parsed is _NO_PARSED_NUMBER:
            unit = _sif_unit_for(units, single_unit, measurement_name, is_primary=is_primary)
            field = "xco2" if is_primary else f"measurement_values.{measurement_name}"
            findings.append(QualityFinding(
                "sif_out_of_range",
                "SIF value must be numeric and between -0.5 and 5.0 mw/m^2/sr/nm",
                source_asset_id=row.get("source_asset_id"),
                index_id=row.get("output_id"),
                field=field,
                context={
                    "measurement_name": measurement_name,
                    "reason": "non_numeric",
                    "value": str(raw_value),
                },
            ))
            continue
        value = parsed
        unit = _sif_unit_for(units, single_unit, measurement_name, is_primary=is_primary)
        bounds = _sif_bounds_for_unit(product, unit)
        if math.isfinite(value) and (bounds is None or bounds[0] <= value <= bounds[1]):
            continue
        field = "xco2" if is_primary else f"measurement_values.{measurement_name}"
        context: dict[str, Any] = {
            "measurement_name": measurement_name,
            "value": value,
        }
        if bounds is not None:
            context["expected_range"] = [bounds[0], bounds[1]]
        if unit:
            context["measurement_unit"] = unit
        if not math.isfinite(value):
            context["reason"] = "non_finite"
        findings.append(QualityFinding(
            "sif_out_of_range",
            "SIF value must be between -0.5 and 5.0 mw/m^2/sr/nm",
            source_asset_id=row.get("source_asset_id"),
            index_id=row.get("output_id"),
            field=field,
            context=context,
        ))
    return tuple(findings)


_CARBON_INDEX_VALIDATORS: dict[str, Callable[[Mapping[str, Any], Mapping[str, Any]], tuple[QualityFinding, ...]]] = {
    "carbon_schema": _carbon_schema_findings,
    "carbon_coordinates": _carbon_coordinate_findings,
    "carbon_xco2_range": _carbon_xco2_findings,
    "carbon_sif_range": _carbon_sif_findings,
}


def _iter_carbon_index_rows(context: RuleContext) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    stream = _stream_query_rows(
        context.repository,
        _CARBON_INDEX_SQL,
        (context.dataset_id, context.output_version),
        cursor_name="quality_carbon_indexes",
    )
    try:
        for row in stream:
            # Validators resolve the center_lon/center_lat aliases directly;
            # avoid copying every attribute map on large carbon outputs.
            yield row, _decode_mapping(row.get("attributes"))
    finally:
        close = getattr(stream, "close", None)
        if close is not None:
            close()


def evaluate_carbon_index_rules(
    context: RuleContext, rule_codes: Iterable[str],
) -> Iterator[tuple[str, QualityFinding]]:
    """Evaluate selected carbon index rules from one bounded streaming scan.

    Each selected rule keeps its own findings. Disabled rules are not evaluated,
    and closing the returned iterator closes the underlying cursor immediately.
    """
    selected: list[str] = []
    for code in rule_codes:
        if code in _CARBON_INDEX_VALIDATORS and code not in selected:
            selected.append(code)
    if not selected:
        return
    validators = [(code, _CARBON_INDEX_VALIDATORS[code]) for code in selected]
    rows = _iter_carbon_index_rows(context)
    saw_rows = False
    try:
        for row, attributes in rows:
            saw_rows = True
            for code, validate in validators:
                for finding in validate(row, attributes):
                    yield code, finding
        if not saw_rows and "carbon_schema" in selected:
            yield "carbon_schema", QualityFinding(
                "missing_carbon_indexes", "carbon output has no observation indexes",
            )
    finally:
        close = getattr(rows, "close", None)
        if close is not None:
            close()


def _evaluate_single_carbon_rule(context: RuleContext, code: str) -> Iterator[QualityFinding]:
    findings = evaluate_carbon_index_rules(context, (code,))
    try:
        for _rule_code, finding in findings:
            yield finding
    finally:
        close = getattr(findings, "close", None)
        if close is not None:
            close()


def _carbon_schema(context: RuleContext) -> Iterable[QualityFinding]:
    yield from _evaluate_single_carbon_rule(context, "carbon_schema")


def _carbon_coordinates(context: RuleContext) -> Iterable[QualityFinding]:
    yield from _evaluate_single_carbon_rule(context, "carbon_coordinates")


def _carbon_xco2_range(context: RuleContext) -> Iterable[QualityFinding]:
    yield from _evaluate_single_carbon_rule(context, "carbon_xco2_range")


def _carbon_sif_range(context: RuleContext) -> Iterable[QualityFinding]:
    yield from _evaluate_single_carbon_rule(context, "carbon_sif_range")


def _output_count_consistency(context: RuleContext) -> Iterable[QualityFinding]:
    with context.repository.cursor() as cur:
        cur.execute(
            "SELECT tile_count, index_count, grid_cell_count FROM partition_output_versions WHERE dataset_id = %s AND output_version = %s",
            (context.dataset_id, context.output_version),
        )
        expected = cur.fetchone()
        cur.execute(
            "SELECT (SELECT count(*) FROM partition_tiles WHERE dataset_id = %s AND output_version = %s), "
            "(SELECT count(*) FROM partition_indexes WHERE dataset_id = %s AND output_version = %s), "
            "(SELECT count(*) FROM partition_grid_cells WHERE dataset_id = %s AND output_version = %s)",
            (
                context.dataset_id,
                context.output_version,
                context.dataset_id,
                context.output_version,
                context.dataset_id,
                context.output_version,
            ),
        )
        actual = cur.fetchone()
    if expected is None or tuple(map(int, expected)) != tuple(map(int, actual)):
        yield QualityFinding("output_count_mismatch", "output version counts do not match normalized detail rows")


def default_rule_registry() -> RuleRegistry:
    shared = (
        "index_schema",
        "output_count_consistency",
        "output_reference_integrity",
        "grid_method_agreement",
        "cell_bbox_validity",
        "time_bucket_consistency",
        "asset_readability",
        "window_bounds",
    )
    evaluators = {
        "index_schema": _index_schema,
        "output_count_consistency": _output_count_consistency,
        "output_reference_integrity": _output_reference_integrity,
        "grid_method_agreement": _grid_method_agreement,
        "cell_bbox_validity": _cell_bbox_validity,
        "time_bucket_consistency": _time_bucket_consistency,
        "asset_readability": _asset_readability,
        "asset_crs": _asset_crs,
        "window_bounds": _window_bounds,
        "optical_band_contract": _optical_band_contract,
        "carbon_schema": _carbon_schema,
        "carbon_coordinates": _carbon_coordinates,
        "carbon_xco2_range": _carbon_xco2_range,
        "carbon_sif_range": _carbon_sif_range,
        "nodata_ratio": _nodata_ratio,
        "pixel_anomaly": _pixel_anomaly,
    }
    rules = [
        RegisteredRule(
            code=code,
            name=RULE_NAMES[code],
            applicability={"data_types": ["optical", "radar", "product", "carbon"]},
            mandatory=True,
            parameters={},
        )
        for code in shared
    ]
    rules = [
        RegisteredRule(
            code=rule.code,
            name=rule.name,
            applicability=rule.applicability,
            mandatory=rule.mandatory,
            parameters=rule.parameters,
            evaluator=evaluators[rule.code],
        )
        for rule in rules
    ]
    rules.append(
        RegisteredRule(
            "asset_crs",
            RULE_NAMES["asset_crs"],
            {"data_types": ["optical", "radar", "product"]},
            False,
            {"parser": "pyproj"},
            evaluator=evaluators["asset_crs"],
        )
    )
    for code, data_type, band_type in (
        ("optical_band_contract", "optical", "spectral"),
    ):
        parameters: dict[str, Any] = {"expected_band_type": band_type}
        implementation_version = "1.0.0"
        if code == "optical_band_contract":
            parameters["allowed_variable_bands"] = sorted(OPTICAL_AUXILIARY_VARIABLE_BANDS)
            implementation_version = "1.1.0"
        rules.append(
            RegisteredRule(
                code,
                RULE_NAMES[code],
                {"data_types": [data_type]},
                False,
                parameters,
                implementation_version=implementation_version,
                evaluator=evaluators[code],
            )
        )
    rules.extend(
        RegisteredRule(
            code,
            RULE_NAMES[code],
            applicability,
            False,
            parameters,
            implementation_version=implementation_version,
            evaluator=evaluators[code],
        )
        for code, applicability, parameters, implementation_version in (
            ("carbon_schema", {"data_types": ["carbon"]}, {}, "1.0.0"),
            ("carbon_coordinates", {"data_types": ["carbon"]}, {}, "1.0.0"),
            ("carbon_xco2_range", {"data_types": ["carbon"], "product_types": ["xco2", "tansat"]}, {}, "1.0.0"),
            (
                "carbon_sif_range",
                {"data_types": ["carbon"], "product_types": ["sif"]},
                {
                    "min": _CARBON_SIF_MIN,
                    "max": _CARBON_SIF_MAX,
                    "value_sources": ["metadata_json.measurement_values", "xco2"],
                },
                "1.1.0",
            ),
        )
    )
    for code, parameters in (
        ("nodata_ratio", {"max_nodata_ratio": _NODATA_RATIO_WARN_THRESHOLD}),
        ("pixel_anomaly", {"max_abs_value": _PIXEL_ANOMALY_MAX_ABS}),
    ):
        rules.append(
            RegisteredRule(
                code=code,
                name=RULE_NAMES[code],
                applicability={"data_types": ["optical", "radar", "product"]},
                mandatory=False,
                parameters=parameters,
                evaluator=evaluators[code],
            )
        )
    return RuleRegistry(rules)
