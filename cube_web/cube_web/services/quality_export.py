from __future__ import annotations

import csv
import html
import io
import json
import re
import zipfile
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from cube_web.services.quality_contracts import ExportFormat, QualityError, QualityErrorFilter, QualityResult, QualityRun, RuleSnapshot
from cube_web.services.quality_repository import (
    count_quality_errors,
    count_quality_results,
    get_quality_output_summary,
    get_quality_run,
    iter_quality_errors,
    iter_quality_results,
    list_quality_scene_bands,
    require_open_gauss_domain_store,
)
from cube_web.services.quality_rules import RULE_DESCRIPTIONS, RULE_NAMES

XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

CSV_BASE_COLUMNS = (
    "quality_error_id",
    "quality_run_id",
    "rule_code",
    "scene_id",
    "scene_name",
    "source_asset_id",
    "band_code",
    "band_name",
    "tile_id",
    "index_id",
    "output_id",
    "row_number",
    "field",
    "error_code",
    "message",
    "context",
    "created_at",
)
CSV_EXTRA_COLUMNS = (
    "rule_name",
    "error_label",
    "dataset_code",
    "dataset_title",
    "batch_id",
    "grid_type",
    "grid_level",
)
CSV_COLUMNS = (*CSV_BASE_COLUMNS, *CSV_EXTRA_COLUMNS)

RESULT_CSV_BASE_COLUMNS = (
    "quality_run_id",
    "rule_code",
    "status",
    "finding_count",
    "error_count",
    "warning_count",
    "metrics",
    "execution_error",
    "started_at",
    "completed_at",
)
RESULT_CSV_EXTRA_COLUMNS = (
    "rule_name",
    "rule_description",
    "mandatory",
    "duration_ms",
    "dataset_code",
    "dataset_title",
    "batch_id",
    "grid_type",
    "grid_level",
    "checked_grid_count",
    "quality_elapsed_sec",
    "grid_throughput_per_sec",
    "throughput_pass",
)
RESULT_CSV_COLUMNS = (*RESULT_CSV_BASE_COLUMNS, *RESULT_CSV_EXTRA_COLUMNS)

QUALITY_CSV_GROUP_COLUMN = "结果分组"
QUALITY_SUMMARY_GROUP = "质检性能汇总"
QUALITY_PERFORMANCE_GROUP = "质检性能"
QUALITY_SUCCESS_GROUP = "成功内容"
QUALITY_FAILED_GROUP = "失败内容"

# Compact 27-column CSV schema ordered left-to-right: core conclusions ->
# performance metrics -> rule & issue details -> spatial summary -> audit trail.
QUALITY_CSV_COLUMNS = (
    "结果分组",
    "数据集名称",
    "数据类型",
    "格网配置",
    "景/波段",
    "质检项",
    "是否必检",
    "结果状态",
    "发现/错/警",
    "检查格网数",
    "瓦片/索引数",
    "规则耗时(ms)",
    "净耗时/墙钟(s)",
    "耗时占比(%)",
    "质检吞吐(格网/s)",
    "效率判定(>=2格网/s)",
    "规则说明与参数",
    "错误类型",
    "错误信息",
    "问题定位",
    "空间与时间范围",
    "覆盖格网样例",
    "开始时间",
    "完成时间",
    "批次名称/ID",
    "质检运行ID",
    "输出版本与触发",
)

# Keep the original 36 XLSX columns intact so existing workbook exports stay
# backward compatible (including tests asserting `"通过" not in success_xml`).
QUALITY_XLSX_COLUMNS = (
    "批次ID",
    "批次名称",
    "质检运行ID",
    "数据集ID",
    "数据集编码",
    "数据集名称",
    "数据类型",
    "产品类型",
    "输出版本",
    "格网类型",
    "格网层级",
    "景ID",
    "景名称",
    "源资产ID",
    "波段单元ID",
    "波段编码",
    "波段名称",
    "质检项",
    "结果状态",
    "发现数",
    "错误数",
    "警告数",
    "指标",
    "执行错误",
    "质检错误ID",
    "瓦片ID",
    "索引ID",
    "输出ID",
    "行号",
    "字段",
    "错误编码",
    "错误信息",
    "错误上下文",
    "开始时间",
    "完成时间",
    "记录时间",
)

QUALITY_EXTRA_COLUMNS = (
    # 批次与规则元信息
    "数据类型名称",
    "格网类型名称",
    "剖分方式",
    "触发方式",
    "发起人",
    "规则集版本",
    "批次质检结论",
    "规则通过率(%)",
    "质检项名称",
    "质检项说明",
    "是否必检",
    "规则参数",
    "状态说明",
    "错误类型说明",
    # 质检性能指标列
    "检查格网数",
    "输出瓦片数",
    "输出索引数",
    "涉及景数",
    "涉及波段数",
    "规则耗时(ms)",
    "净耗时(s)",
    "下载等待(s)",
    "墙钟耗时(s)",
    "耗时占比(%)",
    "质检吞吐(格网/s)",
    "效率指标(>=2格网/s)",
    # 数据与空间概要列
    "空间覆盖范围(BBox)",
    "时间分桶范围",
    "格网编码样例",
    "输出总大小(MB)",
)

QUALITY_EXPORT_COLUMNS = (*QUALITY_XLSX_COLUMNS, *QUALITY_EXTRA_COLUMNS)

_DATA_TYPE_LABELS = {
    "optical": "光学遥感",
    "radar": "雷达遥感",
    "carbon": "碳卫星",
    "product": "信息产品",
}
_GRID_TYPE_LABELS = {
    "geohash": "经纬度格网(Geohash)",
    "mgrs": "平面格网(MGRS)",
    "isea4h": "六边形格网(ISEA4H)",
}
_PARTITION_METHOD_LABELS = {
    "logical": "逻辑剖分",
    "entity": "实体剖分",
}
_TRIGGER_LABELS = {
    "automatic": "自动触发",
    "manual": "手动触发",
}
_STATUS_LABELS = {
    "pass": "合格",
    "warn": "警告",
    "fail": "不合格",
    "error": "执行异常",
    "pending": "待执行",
    "running": "执行中",
    "cancelled": "已取消",
}
_ERROR_LABELS = {
    "missing_st_code": "缺少时空编码",
    "missing_tile_reference": "缺少瓦片引用",
    "missing_output_version": "缺少输出版本",
    "tile_grid_mismatch": "瓦片格网信息不一致",
    "tile_kind_mismatch": "瓦片类型不一致",
    "detail_grid_mismatch": "明细格网信息不一致",
    "invalid_bbox": "格网边界无效",
    "missing_time_bucket": "缺少采集时间分桶",
    "time_bucket_mismatch": "采集时间分桶不一致",
    "invalid_carbon_source": "碳卫星源数据地址无效",
    "invalid_cog_uri": "COG 数据地址无效",
    "invalid_checksum": "校验和格式无效",
    "object_reader_unavailable": "数据读取服务不可用",
    "source_object_unreadable": "源数据无法读取",
    "missing_crs": "缺少坐标系",
    "invalid_crs": "坐标系无效",
    "crs_metadata_mismatch": "声明坐标系与文件不一致",
    "missing_band_metadata": "缺少波段元数据",
    "invalid_band_type": "波段类型无效",
    "window_out_of_bounds": "像素窗口超出范围",
    "missing_carbon_indexes": "缺少碳卫星观测索引",
    "missing_carbon_fields": "缺少碳卫星字段",
    "invalid_coordinates": "观测坐标无效",
    "xco2_out_of_range": "XCO2 数值超出范围",
    "sif_out_of_range": "SIF 数值超出范围",
    "missing_quality_flag": "缺少质量标识",
    "output_count_mismatch": "输出数量不一致",
    "nodata_ratio_exceeded": "NoData 比例超限",
    "pixel_value_anomaly": "存在异常像元",
}

_SUCCESS_RESULT_STATUSES = frozenset(("pass", "warn"))
_EFFICIENCY_THRESHOLD_GRIDS_PER_SEC = 2.0


def _data_type_label(data_type: str | None) -> str:
    if not data_type:
        return ""
    return _DATA_TYPE_LABELS.get(data_type, data_type)


def _grid_type_label(grid_type: str | None) -> str:
    if not grid_type:
        return ""
    return _GRID_TYPE_LABELS.get(grid_type, grid_type)


def _partition_method_label(method: str | None) -> str:
    if not method:
        return ""
    return _PARTITION_METHOD_LABELS.get(method, method)


def _trigger_label(trigger: str | None) -> str:
    if not trigger:
        return ""
    return _TRIGGER_LABELS.get(trigger, trigger)


def _status_label(status: str | None) -> str:
    if not status:
        return ""
    return _STATUS_LABELS.get(status, status)


def _error_label(error_code: str | None) -> str:
    if not error_code:
        return ""
    return _ERROR_LABELS.get(error_code, error_code)


def _safe_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed == parsed else None


def _safe_int(value: Any, default: int = 0) -> int:
    if value is None or isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _duration_sec(started_at: datetime | None, completed_at: datetime | None) -> float | None:
    if started_at is None or completed_at is None:
        return None
    started = started_at if started_at.tzinfo is not None else started_at.replace(tzinfo=UTC)
    completed = completed_at if completed_at.tzinfo is not None else completed_at.replace(tzinfo=UTC)
    elapsed = (completed - started).total_seconds()
    return round(elapsed, 6) if elapsed >= 0 else None


def _duration_ms(started_at: datetime | None, completed_at: datetime | None) -> float | None:
    elapsed = _duration_sec(started_at, completed_at)
    return round(elapsed * 1000.0, 3) if elapsed is not None else None


def _rule_metadata(run: QualityRun | None, rule_code: str | None) -> dict[str, Any]:
    if not rule_code:
        return {
            "name": "",
            "description": "",
            "mandatory": None,
            "parameters": None,
            "implementation_version": None,
        }
    snapshot: RuleSnapshot | None = None
    if run is not None:
        for item in run.rule_snapshot:
            if item.code == rule_code:
                snapshot = item
                break
    if snapshot is not None:
        return {
            "name": snapshot.name or RULE_NAMES.get(rule_code, rule_code),
            "description": snapshot.description or RULE_DESCRIPTIONS.get(rule_code, ""),
            "mandatory": snapshot.mandatory,
            "parameters": snapshot.parameters,
            "implementation_version": snapshot.implementation_version,
        }
    return {
        "name": RULE_NAMES.get(rule_code, rule_code),
        "description": RULE_DESCRIPTIONS.get(rule_code, ""),
        "mandatory": None,
        "parameters": None,
        "implementation_version": None,
    }


def _mandatory_label(mandatory: bool | None) -> str:
    if mandatory is None:
        return ""
    return "是" if mandatory else "否"


def _throughput_label(grid_count: int, throughput: float | None) -> str:
    if grid_count <= 0:
        return "无格网"
    if throughput is None:
        return "无法计算"
    return "达标" if throughput >= _EFFICIENCY_THRESHOLD_GRIDS_PER_SEC else "未达标"


def _format_bbox(bbox: Any) -> str:
    if not isinstance(bbox, (list, tuple)) or len(bbox) < 4:
        return ""
    try:
        vals = [round(float(bbox[idx]), 6) for idx in range(4)]
    except (TypeError, ValueError):
        return ""
    return json.dumps(vals, separators=(",", ":"))


def _format_time_bucket_range(min_bucket: Any, max_bucket: Any) -> str:
    lo = str(min_bucket).strip() if min_bucket is not None else ""
    hi = str(max_bucket).strip() if max_bucket is not None else ""
    if lo and hi:
        return lo if lo == hi else f"{lo} ~ {hi}"
    return lo or hi


def _format_sample_codes(codes: Any) -> str:
    if not isinstance(codes, (list, tuple)):
        return ""
    return ", ".join(str(item) for item in codes[:10] if item is not None)


def _output_size_mb(total_byte_size: Any) -> float:
    byte_size = max(0, _safe_int(total_byte_size, 0))
    return round(byte_size / (1024.0 * 1024.0), 4) if byte_size > 0 else 0.0


def _scene_and_band_counts(
    scene_bands: Iterable[Mapping[str, Any]],
    output_summary: Mapping[str, Any] | None = None,
) -> tuple[int, int]:
    items = list(scene_bands)
    scene_ids = {item.get("scene_id") for item in items if item.get("scene_id")}
    band_keys = {(item.get("source_asset_id"), item.get("band_code")) for item in items if item.get("band_code")}
    summary = output_summary or {}
    scene_count = len(scene_ids)
    band_count = len(band_keys) if band_keys else max(0, _safe_int(summary.get("band_count"), 0))
    return scene_count, band_count


def _rule_timing(result: QualityResult, grid_count: int) -> dict[str, Any]:
    wall_sec = _duration_sec(result.started_at, result.completed_at)
    duration_ms = round(wall_sec * 1000.0, 3) if wall_sec is not None else None
    download_wait_sec = _safe_float(result.metrics.get("download_wait_sec")) if isinstance(result.metrics, Mapping) else None
    net_sec: float | None = None
    if wall_sec is not None:
        if download_wait_sec is not None:
            if 0.0 <= download_wait_sec <= wall_sec:
                net_sec = round(wall_sec - download_wait_sec, 6)
            else:
                net_sec = None
        else:
            net_sec = wall_sec
    throughput = (
        round(grid_count / net_sec, 6)
        if grid_count > 0 and net_sec is not None and net_sec > 0.0
        else None
    )
    return {
        "duration_ms": duration_ms,
        "wall_sec": wall_sec,
        "download_wait_sec": round(download_wait_sec, 6) if download_wait_sec is not None else None,
        "net_sec": net_sec,
        "throughput": throughput,
    }


def _csv_escape_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return value
    if isinstance(value, (dict, list, tuple)):
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    elif isinstance(value, datetime):
        text = value.isoformat()
    else:
        text = value
    if isinstance(text, str) and text.startswith(("=", "+", "-", "@")):
        return "'" + text
    return text


def quality_export_filename(
    run: QualityRun,
    export_format: ExportFormat,
    filtered: bool,
    resource: Literal["errors", "results", "quality"] = "errors",
) -> str:
    dataset_code = re.sub(r"[^A-Za-z0-9._-]", "_", run.dataset_code).strip("._") or "dataset"
    quality_time = (run.completed_at or run.started_at or run.created_at).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    filtered_suffix = "_filtered" if filtered else ""
    return f"{dataset_code}_{quality_time}_{run.quality_run_id}_{resource}{filtered_suffix}.{export_format}"


def csv_chunks(rows: Iterator[QualityError], run: QualityRun | None = None) -> Iterator[bytes]:
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=CSV_COLUMNS)
    writer.writeheader()
    yield buffer.getvalue().encode("utf-8-sig")
    buffer.seek(0)
    buffer.truncate(0)
    for row in rows:
        payload = row.model_dump(mode="json")
        rule_meta = _rule_metadata(run, row.rule_code)
        payload["context"] = json.dumps(payload["context"], ensure_ascii=False, separators=(",", ":"))
        payload["rule_name"] = rule_meta["name"]
        payload["error_label"] = _error_label(row.error_code)
        payload["dataset_code"] = run.dataset_code if run is not None else ""
        payload["dataset_title"] = (run.dataset_title or run.dataset_code) if run is not None else ""
        payload["batch_id"] = run.batch_id if run is not None else ""
        payload["grid_type"] = run.grid_type if run is not None else ""
        payload["grid_level"] = run.grid_level if run is not None and run.grid_level is not None else ""
        for key in CSV_COLUMNS:
            payload[key] = _csv_escape_value(payload.get(key))
        writer.writerow(payload)
        yield buffer.getvalue().encode("utf-8")
        buffer.seek(0)
        buffer.truncate(0)


def json_chunks(rows: Iterator[QualityError]) -> Iterator[bytes]:
    yield b"["
    first = True
    for row in rows:
        if not first:
            yield b","
        first = False
        yield json.dumps(row.model_dump(mode="json"), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    yield b"]"


def csv_result_chunks(
    rows: Iterator[QualityResult],
    run: QualityRun | None = None,
    output_summary: Mapping[str, Any] | None = None,
) -> Iterator[bytes]:
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=RESULT_CSV_COLUMNS)
    writer.writeheader()
    yield buffer.getvalue().encode("utf-8-sig")
    buffer.seek(0)
    buffer.truncate(0)
    summary = output_summary or {}
    grid_count = max(
        0,
        _safe_int(
            summary.get("grid_cell_count") or (run.metrics.get("checked_grid_count") if run is not None else 0),
            0,
        ),
    )
    run_elapsed_sec = run.metrics.get("quality_elapsed_sec") if run is not None else None
    run_throughput = _safe_float(run.metrics.get("grid_throughput_per_sec")) if run is not None else None
    for row in rows:
        payload = row.model_dump(mode="json")
        rule_meta = _rule_metadata(run, row.rule_code)
        timing = _rule_timing(row, grid_count)
        payload["metrics"] = json.dumps(payload["metrics"], ensure_ascii=False, separators=(",", ":"))
        payload["rule_name"] = rule_meta["name"]
        payload["rule_description"] = rule_meta["description"]
        payload["mandatory"] = _mandatory_label(rule_meta["mandatory"])
        payload["duration_ms"] = timing["duration_ms"]
        payload["dataset_code"] = run.dataset_code if run is not None else ""
        payload["dataset_title"] = (run.dataset_title or run.dataset_code) if run is not None else ""
        payload["batch_id"] = run.batch_id if run is not None else ""
        payload["grid_type"] = run.grid_type if run is not None else ""
        payload["grid_level"] = run.grid_level if run is not None and run.grid_level is not None else ""
        payload["checked_grid_count"] = grid_count if run is not None or summary else ""
        payload["quality_elapsed_sec"] = run_elapsed_sec if run_elapsed_sec is not None else ""
        payload["grid_throughput_per_sec"] = run_throughput if run_throughput is not None else ""
        payload["throughput_pass"] = _throughput_label(grid_count, run_throughput) if run is not None else ""
        for key in RESULT_CSV_COLUMNS:
            payload[key] = _csv_escape_value(payload.get(key))
        writer.writerow(payload)
        yield buffer.getvalue().encode("utf-8")
        buffer.seek(0)
        buffer.truncate(0)


def json_result_chunks(rows: Iterator[QualityResult]) -> Iterator[bytes]:
    yield b"["
    first = True
    for row in rows:
        if not first:
            yield b","
        first = False
        yield json.dumps(row.model_dump(mode="json"), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    yield b"]"


def _csv_compact_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple)):
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    elif isinstance(value, datetime):
        text = _format_compact_time(value)
    else:
        text = str(value)
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    if text != "-" and text.startswith(("=", "+", "-", "@")):
        return "'" + text
    return text


def _format_compact_time(value: datetime | None) -> str:
    if value is None:
        return ""
    aware = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return aware.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%SZ")


def _format_compact_data_type(run: QualityRun) -> str:
    if not run.data_type:
        return str(run.product_type or "")
    label = _data_type_label(run.data_type)
    base = f"{label}({run.data_type})" if label and label != run.data_type else run.data_type
    return f"{base} / {run.product_type}" if run.product_type else base


def _format_compact_grid_config(run: QualityRun, partition_method_label: str) -> str:
    parts: list[str] = []
    grid_label = _grid_type_label(run.grid_type)
    if grid_label:
        if run.grid_level is not None:
            parts.append(f"{grid_label} L{run.grid_level}")
        else:
            parts.append(grid_label)
    elif run.grid_level is not None:
        parts.append(f"L{run.grid_level}")
    if partition_method_label:
        parts.append(partition_method_label)
    return " / ".join(parts)


def _format_compact_bbox(bbox: Any) -> str:
    if not isinstance(bbox, (list, tuple)) or len(bbox) < 4:
        return ""
    try:
        vals = [f"{float(bbox[idx]):.4f}" for idx in range(4)]
    except (TypeError, ValueError):
        return ""
    return f"[{','.join(vals)}]"


def _format_spatial_time_range(bbox: Any, min_bucket: Any, max_bucket: Any) -> str:
    parts: list[str] = []
    bbox_text = _format_compact_bbox(bbox)
    if bbox_text:
        parts.append(f"BBox:{bbox_text}")
    bucket_text = _format_time_bucket_range(min_bucket, max_bucket)
    if bucket_text:
        parts.append(f"时间:{bucket_text}")
    return " | ".join(parts)


def _format_sec_compact(value: float | None) -> str:
    if value is None:
        return ""
    if 0.0 < abs(value) < 0.001:
        return f"{value:.4f}s"
    return f"{value:.3f}s"


def _format_wait_sec_compact(value: float | None) -> str:
    if value is None:
        return ""
    if value == 0.0:
        return "0.0s"
    return _format_sec_compact(value)


def _format_duration_ms_compact(value: float | None) -> str:
    return "" if value is None else f"{value:.2f}"


def _format_throughput_compact(value: float | None) -> str:
    return "" if value is None else f"{value:.2f}"


def _format_share_pct_compact(value: float | None) -> str:
    return "" if value is None else f"{value:.2f}%"


def _format_pass_rate_compact(value: float | None) -> str:
    if value is None:
        return ""
    if value == round(value, 1):
        return f"{value:.1f}%"
    return f"{value:.2f}%"


def _format_mandatory_compact(mandatory: bool | None) -> str:
    if mandatory is None:
        return ""
    return "必检" if mandatory else "可选"


def _format_status_compact(status: str | None) -> str:
    if not status:
        return ""
    label = _status_label(status)
    return f"{label}({status})" if label and label != status else status


def _format_rule_label(rule_code: str | None, rule_name: str | None) -> str:
    if not rule_code:
        return ""
    if rule_name and rule_name != rule_code:
        return f"{rule_name}({rule_code})"
    return rule_code


def _format_rule_desc_and_params(description: str | None, parameters: Any) -> str:
    base = (description or "").strip()
    has_params = bool(parameters) and isinstance(parameters, (dict, list, tuple))
    if not has_params:
        return base
    param_text = json.dumps(parameters, ensure_ascii=False, separators=(",", ":"))
    return f"{base} | 参数:{param_text}" if base else f"参数:{param_text}"


def _format_scene_band_label(context: Mapping[str, Any] | None) -> str:
    if not context:
        return ""
    scene = str(context.get("scene_name") or context.get("scene_id") or "").strip()
    band = str(context.get("band_code") or context.get("band_name") or "").strip()
    return " / ".join(part for part in (scene, band) if part)


def _format_error_type_compact(error: QualityError | None) -> str:
    if error is None or not error.error_code:
        return ""
    label = _error_label(error.error_code)
    return f"{label}({error.error_code})" if label and label != error.error_code else error.error_code


def _format_issue_location(error: QualityError | None) -> str:
    if error is None:
        return ""
    parts: list[str] = []
    if error.field:
        parts.append(f"字段:{error.field}")
    if error.row_number is not None:
        parts.append(f"行:{error.row_number}")
    if error.tile_id:
        parts.append(f"瓦片:{error.tile_id}")
    if error.index_id:
        parts.append(f"索引:{error.index_id}")
    if error.output_id:
        parts.append(f"输出:{error.output_id}")
    if error.context:
        parts.append(f"上下文:{json.dumps(error.context, ensure_ascii=False, separators=(',', ':'))}")
    return " | ".join(parts)


def _format_tile_index_summary(tile_count: int, index_count: int, total_byte_size: Any) -> str:
    text = f"瓦片{tile_count} / 索引{index_count}"
    mb = _output_size_mb(total_byte_size)
    if mb > 0.0:
        mb_text = f"{mb:.2f}" if mb >= 0.01 else f"{mb:.4f}"
        text = f"{text} · {mb_text}MB"
    return text


def _format_batch_label(run: QualityRun) -> str:
    if run.batch_name and run.batch_name != run.batch_id:
        return f"{run.batch_name} ({run.batch_id})"
    return run.batch_id or run.batch_name or ""


def _format_output_trigger(run: QualityRun) -> str:
    parts = [str(run.output_version or "").strip(), _trigger_label(run.trigger), str(run.requested_by or "").strip()]
    return " | ".join(part for part in parts if part)


def _rule_throughput_label(grid_count: int, throughput: float | None) -> str:
    if grid_count <= 0 or throughput is None:
        return "-"
    return "达标" if throughput >= _EFFICIENCY_THRESHOLD_GRIDS_PER_SEC else "未达标"


_CSV_STREAM_FLUSH_ROWS = 256


def rows_to_csv_chunks(
    success_rows: Iterable[Mapping[str, Any]],
    failed_rows: Iterable[Mapping[str, Any]],
    *,
    summary_rows: Iterable[Mapping[str, Any]] | None = None,
    performance_rows: Iterable[Mapping[str, Any]] | None = None,
) -> Iterator[bytes]:
    """Stream the compact 27-column quality export CSV with grouped rows."""
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=QUALITY_CSV_COLUMNS)
    writer.writeheader()
    yield buffer.getvalue().encode("utf-8-sig")
    buffer.seek(0)
    buffer.truncate(0)
    groups: list[tuple[str, Iterable[Mapping[str, Any]]]] = []
    if summary_rows is not None:
        groups.append((QUALITY_SUMMARY_GROUP, summary_rows))
    elif performance_rows is not None:
        groups.append((QUALITY_PERFORMANCE_GROUP, performance_rows))
    groups.append((QUALITY_SUCCESS_GROUP, success_rows))
    groups.append((QUALITY_FAILED_GROUP, failed_rows))
    pending = 0
    for group, rows in groups:
        for row in rows:
            payload = {column: _csv_compact_value(row.get(column)) for column in QUALITY_CSV_COLUMNS}
            payload[QUALITY_CSV_GROUP_COLUMN] = group
            writer.writerow(payload)
            pending += 1
            if pending >= _CSV_STREAM_FLUSH_ROWS:
                yield buffer.getvalue().encode("utf-8")
                buffer.seek(0)
                buffer.truncate(0)
                pending = 0
    if pending:
        yield buffer.getvalue().encode("utf-8")


def _xlsx_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple)):
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    elif isinstance(value, datetime):
        text = value.isoformat()
    else:
        text = str(value)
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    if text.startswith(("=", "+", "-", "@")):
        return "'" + text
    return text


def _xlsx_column_name(number: int) -> str:
    name = ""
    while number:
        number, remainder = divmod(number - 1, 26)
        name = chr(65 + remainder) + name
    return name


def _xlsx_cell(column: int, row_number: int, value: Any, *, style: int = 0) -> str:
    reference = f"{_xlsx_column_name(column)}{row_number}"
    text = html.escape(_xlsx_value(value), quote=True)
    return f'<c r="{reference}" s="{style}" t="inlineStr"><is><t xml:space="preserve">{text}</t></is></c>'


def _xlsx_sheet(columns: tuple[str, ...], rows: list[Mapping[str, Any]]) -> str:
    last_row = max(1, len(rows) + 1)
    dimension = f"A1:{_xlsx_column_name(len(columns))}{last_row}"
    xml_rows = [
        '<row r="1">'
        + "".join(_xlsx_cell(column_number, 1, column, style=1) for column_number, column in enumerate(columns, 1))
        + "</row>"
    ]
    for row_number, row in enumerate(rows, 2):
        xml_rows.append(
            f'<row r="{row_number}">'
            + "".join(_xlsx_cell(column_number, row_number, row.get(column)) for column_number, column in enumerate(columns, 1))
            + "</row>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>'
        f'<dimension ref="{dimension}"/>'
        f'<cols><col min="1" max="{len(columns)}" width="18" customWidth="1"/></cols>'
        f'<sheetData>{"".join(xml_rows)}</sheetData>'
        '</worksheet>'
    )


def _xlsx_styles() -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<numFmts count="0"/>'
        '<fonts count="2"><font><sz val="11"/><name val="Calibri"/></font><font><b/><sz val="11"/><name val="Calibri"/></font></fonts>'
        '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="solid"><fgColor rgb="FFD9EAF7"/><bgColor indexed="64"/></patternFill></fill></fills>'
        '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/><xf numFmtId="0" fontId="1" fillId="1" borderId="0" applyFont="1" applyFill="1"/></cellXfs>'
        '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
        '</styleSheet>'
    )


def _xlsx_workbook(success_rows: list[Mapping[str, Any]], failed_rows: list[Mapping[str, Any]]) -> bytes:
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        '</Types>'
    )
    package_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        '</Relationships>'
    )
    workbook = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<fileVersion appName="xl"/><bookViews><workbookView/></bookViews>'
        '<sheets><sheet name="成功内容" sheetId="1" r:id="rId1"/><sheet name="失败内容" sheetId="2" r:id="rId2"/></sheets>'
        '</workbook>'
    )
    workbook_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>'
        '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '</Relationships>'
    )
    output = io.BytesIO()
    with zipfile.ZipFile(output, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", content_types)
        archive.writestr("_rels/.rels", package_rels)
        archive.writestr("xl/workbook.xml", workbook)
        archive.writestr("xl/_rels/workbook.xml.rels", workbook_rels)
        archive.writestr("xl/styles.xml", _xlsx_styles())
        archive.writestr("xl/worksheets/sheet1.xml", _xlsx_sheet(QUALITY_XLSX_COLUMNS, success_rows))
        archive.writestr("xl/worksheets/sheet2.xml", _xlsx_sheet(QUALITY_XLSX_COLUMNS, failed_rows))
    return output.getvalue()


def _scene_context(scene_band: Mapping[str, Any] | None) -> dict[str, Any]:
    if scene_band is None:
        return {}
    return {
        "scene_id": scene_band.get("scene_id"),
        "scene_name": scene_band.get("scene_name"),
        "source_asset_id": scene_band.get("source_asset_id"),
        "band_unit_id": scene_band.get("band_unit_id"),
        "band_code": scene_band.get("band_code"),
        "band_name": scene_band.get("band_name"),
    }


def _error_scene_context(error: QualityError, scene_band: Mapping[str, Any] | None = None) -> dict[str, Any]:
    return {
        "scene_id": error.scene_id or (None if scene_band is None else scene_band.get("scene_id")),
        "scene_name": error.scene_name or (None if scene_band is None else scene_band.get("scene_name")),
        "source_asset_id": error.source_asset_id or (None if scene_band is None else scene_band.get("source_asset_id")),
        "band_unit_id": None if scene_band is None else scene_band.get("band_unit_id"),
        "band_code": error.band_code or (None if scene_band is None else scene_band.get("band_code")),
        "band_name": error.band_name or (None if scene_band is None else scene_band.get("band_name")),
    }


def _common_export_context(
    run: QualityRun,
    output_summary: Mapping[str, Any] | None,
    *,
    scene_count: int = 0,
    band_count: int = 0,
    pass_rate: float | None = None,
) -> dict[str, Any]:
    summary = output_summary or {}
    grid_count = max(
        0,
        _safe_int(summary.get("grid_cell_count") or run.metrics.get("checked_grid_count"), 0),
    )
    run_net_elapsed = _safe_float(run.metrics.get("quality_elapsed_sec"))
    run_download_wait = _safe_float(run.metrics.get("download_wait_sec"))
    run_wall_elapsed = _safe_float(run.metrics.get("wall_elapsed_sec"))
    if run_wall_elapsed is None:
        run_wall_elapsed = _duration_sec(run.started_at, run.completed_at)
    run_throughput = _safe_float(run.metrics.get("grid_throughput_per_sec"))
    return {
        "grid_count": grid_count,
        "tile_count": max(0, _safe_int(summary.get("tile_count"), 0)),
        "index_count": max(0, _safe_int(summary.get("index_count"), 0)),
        "scene_count": scene_count,
        "band_count": band_count,
        "bbox_text": _format_bbox(summary.get("bbox")),
        "time_bucket_range": _format_time_bucket_range(summary.get("min_time_bucket"), summary.get("max_time_bucket")),
        "sample_space_codes": _format_sample_codes(summary.get("sample_space_codes")),
        "output_size_mb": _output_size_mb(summary.get("total_byte_size")),
        "partition_method": _partition_method_label(summary.get("partition_method")),
        "run_net_elapsed": run_net_elapsed,
        "run_download_wait": run_download_wait,
        "run_wall_elapsed": run_wall_elapsed,
        "run_throughput": run_throughput,
        "pass_rate": pass_rate,
    }


def _compute_pass_rate(results: list[QualityResult]) -> tuple[int, float | None]:
    if not results:
        return 0, None
    pass_count = sum(1 for item in results if item.status == "pass")
    return pass_count, round(pass_count / len(results) * 100.0, 2)


def _quality_export_row(
    run: QualityRun,
    *,
    result: QualityResult | None = None,
    error: QualityError | None = None,
    scene_band: Mapping[str, Any] | None = None,
    status: str | None = None,
    common: Mapping[str, Any] | None = None,
    total_rule_duration_ms: float = 0.0,
) -> dict[str, Any]:
    context = _error_scene_context(error, scene_band) if error is not None else _scene_context(scene_band)
    rule_code = result.rule_code if result is not None else (error.rule_code if error is not None else "批次汇总")
    effective_status = result.status if result is not None else (status or "fail")
    rule_meta = _rule_metadata(run, rule_code if rule_code != "批次汇总" else None)
    meta = common or _common_export_context(run, None)
    grid_count = int(meta.get("grid_count") or 0)

    if result is not None:
        timing = _rule_timing(result, grid_count)
        duration_ms = timing["duration_ms"]
        net_sec = timing["net_sec"]
        download_wait_sec = timing["download_wait_sec"]
        wall_sec = timing["wall_sec"]
        duration_share = (
            round(duration_ms / total_rule_duration_ms * 100.0, 2)
            if duration_ms is not None and total_rule_duration_ms > 0.0
            else None
        )
        throughput = timing["throughput"]
    else:
        duration_ms = None
        net_sec = meta.get("run_net_elapsed")
        download_wait_sec = meta.get("run_download_wait")
        wall_sec = meta.get("run_wall_elapsed")
        duration_share = None
        throughput = meta.get("run_throughput")

    return {
        "批次ID": run.batch_id,
        "批次名称": run.batch_name or run.batch_id,
        "质检运行ID": run.quality_run_id,
        "数据集ID": run.dataset_id,
        "数据集编码": run.dataset_code,
        "数据集名称": run.dataset_title or run.dataset_code,
        "数据类型": run.data_type,
        "产品类型": run.product_type,
        "输出版本": run.output_version,
        "格网类型": run.grid_type,
        "格网层级": run.grid_level,
        "景ID": context.get("scene_id"),
        "景名称": context.get("scene_name"),
        "源资产ID": context.get("source_asset_id"),
        "波段单元ID": context.get("band_unit_id"),
        "波段编码": context.get("band_code"),
        "波段名称": context.get("band_name"),
        "质检项": rule_code,
        "结果状态": effective_status,
        "发现数": result.finding_count if result is not None else None,
        "错误数": result.error_count if result is not None else None,
        "警告数": result.warning_count if result is not None else None,
        "指标": result.metrics if result is not None else run.metrics,
        "执行错误": result.execution_error if result is not None else run.execution_error,
        "质检错误ID": error.quality_error_id if error is not None else None,
        "瓦片ID": error.tile_id if error is not None else None,
        "索引ID": error.index_id if error is not None else None,
        "输出ID": error.output_id if error is not None else None,
        "行号": error.row_number if error is not None else None,
        "字段": error.field if error is not None else None,
        "错误编码": error.error_code if error is not None else None,
        "错误信息": error.message if error is not None else None,
        "错误上下文": error.context if error is not None else None,
        "开始时间": result.started_at if result is not None else run.started_at,
        "完成时间": result.completed_at if result is not None else run.completed_at,
        "记录时间": error.created_at if error is not None else run.created_at,
        # 批次与规则元信息
        "数据类型名称": _data_type_label(run.data_type),
        "格网类型名称": _grid_type_label(run.grid_type),
        "剖分方式": meta.get("partition_method"),
        "触发方式": _trigger_label(run.trigger),
        "发起人": run.requested_by,
        "规则集版本": run.rule_set_version,
        "批次质检结论": _status_label(run.status),
        "规则通过率(%)": meta.get("pass_rate"),
        "质检项名称": "批次汇总" if rule_code == "批次汇总" else rule_meta["name"],
        "质检项说明": rule_meta["description"],
        "是否必检": _mandatory_label(rule_meta["mandatory"]),
        "规则参数": rule_meta["parameters"],
        "状态说明": _status_label(effective_status),
        "错误类型说明": _error_label(error.error_code) if error is not None else "",
        # 质检性能指标列
        "检查格网数": grid_count,
        "输出瓦片数": meta.get("tile_count"),
        "输出索引数": meta.get("index_count"),
        "涉及景数": meta.get("scene_count"),
        "涉及波段数": meta.get("band_count"),
        "规则耗时(ms)": duration_ms,
        "净耗时(s)": net_sec,
        "下载等待(s)": download_wait_sec,
        "墙钟耗时(s)": wall_sec,
        "耗时占比(%)": duration_share,
        "质检吞吐(格网/s)": throughput,
        "效率指标(>=2格网/s)": _throughput_label(grid_count, throughput),
        # 数据与空间概要列
        "空间覆盖范围(BBox)": meta.get("bbox_text"),
        "时间分桶范围": meta.get("time_bucket_range"),
        "格网编码样例": meta.get("sample_space_codes"),
        "输出总大小(MB)": meta.get("output_size_mb"),
    }


def _quality_performance_rows(
    run: QualityRun,
    results: Iterable[QualityResult],
    scene_bands: Iterable[Mapping[str, Any]],
    output_summary: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    result_items = list(results)
    scene_band_items = list(scene_bands)
    scene_count, band_count = _scene_and_band_counts(scene_band_items, output_summary)
    pass_count, pass_rate = _compute_pass_rate(result_items)
    common = _common_export_context(
        run,
        output_summary,
        scene_count=scene_count,
        band_count=band_count,
        pass_rate=pass_rate,
    )
    grid_count = int(common["grid_count"])

    timings: list[tuple[QualityResult, dict[str, Any]]] = [
        (result, _rule_timing(result, grid_count)) for result in result_items
    ]
    total_rule_duration_ms = sum(
        t["duration_ms"] for _, t in timings if t["duration_ms"] is not None
    )
    has_rule_duration = any(t["duration_ms"] is not None for _, t in timings)
    summary_dict = dict(output_summary or {})

    run_metrics_payload = {
        **run.metrics,
        "rule_count": len(result_items),
        "rule_pass_count": pass_count,
        "rule_pass_rate_pct": pass_rate,
        "total_rule_duration_ms": round(total_rule_duration_ms, 3) if has_rule_duration else None,
        "ready_tile_count": summary_dict.get("ready_tile_count", 0),
        "failed_tile_count": summary_dict.get("failed_tile_count", 0),
        "published_tile_count": summary_dict.get("published_tile_count", 0),
        "tile_kinds": summary_dict.get("tile_kinds", []),
    }
    total_findings = sum(item.finding_count for item in result_items) if result_items else run.error_count + run.warning_count

    run_row = {
        "批次ID": run.batch_id,
        "批次名称": run.batch_name or run.batch_id,
        "质检运行ID": run.quality_run_id,
        "数据集ID": run.dataset_id,
        "数据集编码": run.dataset_code,
        "数据集名称": run.dataset_title or run.dataset_code,
        "数据类型": run.data_type,
        "产品类型": run.product_type,
        "输出版本": run.output_version,
        "格网类型": run.grid_type,
        "格网层级": run.grid_level,
        "景ID": None,
        "景名称": None,
        "源资产ID": None,
        "波段单元ID": None,
        "波段编码": None,
        "波段名称": None,
        "质检项": "批次性能汇总",
        "结果状态": run.status,
        "发现数": total_findings,
        "错误数": run.error_count,
        "警告数": run.warning_count,
        "指标": run_metrics_payload,
        "执行错误": run.execution_error,
        "质检错误ID": None,
        "瓦片ID": None,
        "索引ID": None,
        "输出ID": None,
        "行号": None,
        "字段": None,
        "错误编码": None,
        "错误信息": None,
        "错误上下文": None,
        "开始时间": run.started_at,
        "完成时间": run.completed_at,
        "记录时间": run.created_at,
        "数据类型名称": _data_type_label(run.data_type),
        "格网类型名称": _grid_type_label(run.grid_type),
        "剖分方式": common["partition_method"],
        "触发方式": _trigger_label(run.trigger),
        "发起人": run.requested_by,
        "规则集版本": run.rule_set_version,
        "批次质检结论": _status_label(run.status),
        "规则通过率(%)": pass_rate,
        "质检项名称": "批次总体质检性能",
        "质检项说明": "当前质检运行总体耗时、吞吐率、输出规模与空间覆盖汇总",
        "是否必检": "",
        "规则参数": None,
        "状态说明": _status_label(run.status),
        "错误类型说明": "",
        "检查格网数": grid_count,
        "输出瓦片数": common["tile_count"],
        "输出索引数": common["index_count"],
        "涉及景数": scene_count,
        "涉及波段数": band_count,
        "规则耗时(ms)": round(total_rule_duration_ms, 3) if has_rule_duration else None,
        "净耗时(s)": common["run_net_elapsed"],
        "下载等待(s)": common["run_download_wait"],
        "墙钟耗时(s)": common["run_wall_elapsed"],
        "耗时占比(%)": 100.0 if has_rule_duration and total_rule_duration_ms > 0.0 else None,
        "质检吞吐(格网/s)": common["run_throughput"],
        "效率指标(>=2格网/s)": _throughput_label(grid_count, common["run_throughput"]),
        "空间覆盖范围(BBox)": common["bbox_text"],
        "时间分桶范围": common["time_bucket_range"],
        "格网编码样例": common["sample_space_codes"],
        "输出总大小(MB)": common["output_size_mb"],
    }

    timings.sort(
        key=lambda pair: (
            pair[1]["duration_ms"] is None,
            -(pair[1]["duration_ms"] or 0.0),
            pair[0].rule_code,
        )
    )
    rule_rows = [
        _quality_export_row(
            run,
            result=result,
            common=common,
            total_rule_duration_ms=total_rule_duration_ms,
        )
        for result, _ in timings
    ]
    return [run_row, *rule_rows]


def _quality_export_rows(
    run: QualityRun,
    results: Iterable[QualityResult],
    errors: Iterable[QualityError],
    scene_bands: Iterable[Mapping[str, Any]],
    output_summary: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    result_items = list(results)
    error_items = list(errors)
    scene_band_items = list(scene_bands)
    scene_count, band_count = _scene_and_band_counts(scene_band_items, output_summary)
    _, pass_rate = _compute_pass_rate(result_items)
    common = _common_export_context(
        run,
        output_summary,
        scene_count=scene_count,
        band_count=band_count,
        pass_rate=pass_rate,
    )
    total_rule_duration_ms = sum(
        ms
        for ms in (_duration_ms(item.started_at, item.completed_at) for item in result_items)
        if ms is not None
    )

    contexts: list[Mapping[str, Any] | None] = scene_band_items or [None]
    errors_by_rule: dict[str, list[QualityError]] = {}
    scene_bands_by_key = {
        (item.get("scene_id"), item.get("source_asset_id"), item.get("band_code")): item
        for item in scene_band_items
    }

    def scene_band_for_error(error: QualityError) -> Mapping[str, Any] | None:
        return scene_bands_by_key.get((error.scene_id, error.source_asset_id, error.band_code))

    for error in error_items:
        errors_by_rule.setdefault(error.rule_code, []).append(error)

    success_rows: list[dict[str, Any]] = []
    failed_rows: list[dict[str, Any]] = []
    matched_error_ids: set[UUID] = set()
    for result in result_items:
        if result.status in _SUCCESS_RESULT_STATUSES:
            success_rows.extend(
                _quality_export_row(
                    run,
                    result=result,
                    scene_band=context,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                )
                for context in contexts
            )
            continue
        matching_errors = errors_by_rule.get(result.rule_code, [])
        if matching_errors:
            for error in matching_errors:
                failed_rows.append(
                    _quality_export_row(
                        run,
                        result=result,
                        error=error,
                        scene_band=scene_band_for_error(error),
                        common=common,
                        total_rule_duration_ms=total_rule_duration_ms,
                    )
                )
                matched_error_ids.add(error.quality_error_id)
        else:
            failed_rows.extend(
                _quality_export_row(
                    run,
                    result=result,
                    scene_band=context,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                )
                for context in contexts
            )

    for error in error_items:
        if error.quality_error_id not in matched_error_ids:
            failed_rows.append(
                _quality_export_row(
                    run,
                    error=error,
                    scene_band=scene_band_for_error(error),
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                )
            )

    if not result_items:
        target = success_rows if run.status in _SUCCESS_RESULT_STATUSES else failed_rows
        if not error_items or run.execution_error:
            target.extend(
                _quality_export_row(
                    run,
                    status=run.status,
                    scene_band=context,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                )
                for context in contexts
            )
    elif run.status not in _SUCCESS_RESULT_STATUSES and not failed_rows:
        failed_rows.append(
            _quality_export_row(
                run,
                status=run.status,
                common=common,
                total_rule_duration_ms=total_rule_duration_ms,
            )
        )
    return success_rows, failed_rows


def quality_workbook_bytes(
    run: QualityRun,
    results: Iterable[QualityResult],
    errors: Iterable[QualityError],
    scene_bands: Iterable[Mapping[str, Any]],
    output_summary: Mapping[str, Any] | None = None,
) -> bytes:
    success_rows, failed_rows = _quality_export_rows(run, results, errors, scene_bands, output_summary=output_summary)
    return _xlsx_workbook(success_rows, failed_rows)


def stream_quality_errors(
    quality_run_id: UUID,
    filters: QualityErrorFilter,
    export_format: ExportFormat,
) -> tuple[Iterator[bytes], int, str, Literal["text/csv; charset=utf-8", "application/json"]]:
    store = require_open_gauss_domain_store()
    with store.transaction() as tx:
        run = get_quality_run(tx, quality_run_id=quality_run_id)
        total = count_quality_errors(tx, quality_run_id=quality_run_id, filters=filters)
    media_type: Literal["text/csv; charset=utf-8", "application/json"] = "text/csv; charset=utf-8" if export_format == "csv" else "application/json"

    def stream() -> Iterator[bytes]:
        with store.transaction() as tx:
            if export_format == "csv":
                yield from csv_chunks(iter_quality_errors(tx, quality_run_id=quality_run_id, filters=filters), run=run)
            else:
                yield from json_chunks(iter_quality_errors(tx, quality_run_id=quality_run_id, filters=filters))

    return stream(), total, quality_export_filename(run, export_format, filters.active()), media_type


def stream_quality_results(
    quality_run_id: UUID,
    export_format: ExportFormat,
) -> tuple[Iterator[bytes], int, str, Literal["text/csv; charset=utf-8", "application/json"]]:
    store = require_open_gauss_domain_store()
    with store.transaction() as tx:
        run = get_quality_run(tx, quality_run_id=quality_run_id)
        total = count_quality_results(tx, quality_run_id=quality_run_id)
        output_summary = get_quality_output_summary(tx, dataset_id=run.dataset_id, output_version=run.output_version) if export_format == "csv" else None
    media_type: Literal["text/csv; charset=utf-8", "application/json"] = "text/csv; charset=utf-8" if export_format == "csv" else "application/json"

    def stream() -> Iterator[bytes]:
        with store.transaction() as tx:
            if export_format == "csv":
                yield from csv_result_chunks(
                    iter_quality_results(tx, quality_run_id=quality_run_id),
                    run=run,
                    output_summary=output_summary,
                )
            else:
                yield from json_result_chunks(iter_quality_results(tx, quality_run_id=quality_run_id))

    return stream(), total, quality_export_filename(run, export_format, False, resource="results"), media_type


def _compact_rule_row(
    run: QualityRun,
    *,
    common: Mapping[str, Any],
    total_rule_duration_ms: float,
    result: QualityResult | None = None,
    error: QualityError | None = None,
    scene_band: Mapping[str, Any] | None = None,
    status: str | None = None,
    is_failure: bool = False,
) -> dict[str, Any]:
    context = _error_scene_context(error, scene_band) if error is not None else _scene_context(scene_band)
    rule_code = result.rule_code if result is not None else (error.rule_code if error is not None else "批次汇总")
    effective_status = result.status if result is not None else (status or "fail")
    rule_meta = _rule_metadata(run, rule_code if rule_code != "批次汇总" else None)
    grid_count = int(common.get("grid_count") or 0)

    if result is not None:
        timing = _rule_timing(result, grid_count)
        duration_ms = timing["duration_ms"]
        net_sec = timing["net_sec"]
        duration_share = (
            round(duration_ms / total_rule_duration_ms * 100.0, 2)
            if duration_ms is not None and total_rule_duration_ms > 0.0
            else None
        )
        throughput = timing["throughput"]
        findings_text = f"{result.finding_count} / {result.error_count} / {result.warning_count}"
        started_at = result.started_at
        completed_at = result.completed_at
    else:
        duration_ms = None
        net_sec = None
        duration_share = None
        throughput = None
        if error is not None:
            findings_text = "1 / 1 / 0"
        else:
            findings_text = f"{run.error_count + run.warning_count} / {run.error_count} / {run.warning_count}"
        started_at = run.started_at
        completed_at = run.completed_at

    error_type = ""
    error_message = ""
    issue_location = ""
    if is_failure:
        if error is not None:
            error_type = _format_error_type_compact(error)
            error_message = error.message
            issue_location = _format_issue_location(error)
        elif result is not None and result.execution_error:
            error_type = "执行异常(execution_error)"
            error_message = result.execution_error
        elif run.execution_error:
            error_type = "执行异常(execution_error)"
            error_message = run.execution_error

    return {
        "数据集名称": run.dataset_title or run.dataset_code,
        "数据类型": _format_compact_data_type(run),
        "格网配置": _format_compact_grid_config(run, str(common.get("partition_method") or "")),
        "景/波段": _format_scene_band_label(context),
        "质检项": "批次汇总" if rule_code == "批次汇总" else _format_rule_label(rule_code, rule_meta["name"]),
        "是否必检": _format_mandatory_compact(rule_meta["mandatory"]),
        "结果状态": _format_status_compact(effective_status),
        "发现/错/警": findings_text,
        "检查格网数": grid_count,
        "瓦片/索引数": "",
        "规则耗时(ms)": _format_duration_ms_compact(duration_ms),
        "净耗时/墙钟(s)": _format_sec_compact(net_sec),
        "耗时占比(%)": _format_share_pct_compact(duration_share),
        "质检吞吐(格网/s)": _format_throughput_compact(throughput),
        "效率判定(>=2格网/s)": _rule_throughput_label(grid_count, throughput),
        "规则说明与参数": _format_rule_desc_and_params(rule_meta["description"], rule_meta["parameters"]),
        "错误类型": error_type,
        "错误信息": error_message,
        "问题定位": issue_location,
        "空间与时间范围": "",
        "覆盖格网样例": "",
        "开始时间": _format_compact_time(started_at),
        "完成时间": _format_compact_time(completed_at),
        "批次名称/ID": _format_batch_label(run),
        "质检运行ID": str(run.quality_run_id),
        "输出版本与触发": _format_output_trigger(run),
    }


def _count_errors_by_rule(tx: Any, quality_run_id: UUID) -> dict[str, int] | None:
    """Return per-rule error counts in a single grouped query, or None if unsupported."""
    cursor_fn = getattr(tx, "cursor", None)
    if not callable(cursor_fn):
        return None
    try:
        from psycopg.rows import dict_row

        with cursor_fn(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT rule_code, count(*) AS cnt "
                "FROM partition_quality_errors "
                "WHERE quality_run_id = %s "
                "GROUP BY rule_code",
                (quality_run_id,),
            )
            counts: dict[str, int] = {}
            for row in cur.fetchall():
                if isinstance(row, Mapping):
                    counts[str(row["rule_code"])] = int(row["cnt"])
                else:
                    counts[str(row[0])] = int(row[1])
            return counts
    except Exception:
        return None


def _compact_csv_plan(
    run: QualityRun,
    results: Iterable[QualityResult],
    scene_bands: Iterable[Mapping[str, Any]],
    output_summary: Mapping[str, Any] | None = None,
) -> tuple[
    dict[str, Any],
    list[dict[str, Any]],
    list[tuple[int, QualityResult]],
    dict[str, Any],
    float,
    list[Mapping[str, Any] | None],
    dict[tuple[Any, Any, Any], Mapping[str, Any]],
]:
    result_items = list(results)
    scene_band_items = list(scene_bands)
    scene_count, band_count = _scene_and_band_counts(scene_band_items, output_summary)
    pass_count, pass_rate = _compute_pass_rate(result_items)
    common = _common_export_context(
        run,
        output_summary,
        scene_count=scene_count,
        band_count=band_count,
        pass_rate=pass_rate,
    )
    summary_dict = dict(output_summary or {})
    grid_count = int(common["grid_count"])

    timings_by_rule: dict[int, dict[str, Any]] = {
        idx: _rule_timing(result, grid_count) for idx, result in enumerate(result_items)
    }
    total_rule_duration_ms = sum(
        timing["duration_ms"] for timing in timings_by_rule.values() if timing["duration_ms"] is not None
    )
    has_rule_duration = any(timing["duration_ms"] is not None for timing in timings_by_rule.values())

    warn_count = sum(1 for item in result_items if item.status == "warn")
    fail_count = sum(1 for item in result_items if item.status == "fail")
    err_count = sum(1 for item in result_items if item.status == "error")
    total_findings = sum(item.finding_count for item in result_items) if result_items else run.error_count + run.warning_count

    run_status_text = _format_status_compact(run.status)
    if pass_rate is not None:
        run_status_text = f"{run_status_text} · 通过率{_format_pass_rate_compact(pass_rate)}"

    net_elapsed = common["run_net_elapsed"]
    wall_elapsed = common["run_wall_elapsed"]
    wait_elapsed = common["run_download_wait"]
    if net_elapsed is not None and wall_elapsed is not None:
        elapsed_text = f"净{_format_sec_compact(net_elapsed)} / 墙钟{_format_sec_compact(wall_elapsed)}"
        if wait_elapsed is not None:
            elapsed_text = f"{elapsed_text} (等待{_format_wait_sec_compact(wait_elapsed)})"
    elif wall_elapsed is not None:
        elapsed_text = f"墙钟{_format_sec_compact(wall_elapsed)}"
    elif net_elapsed is not None:
        elapsed_text = f"净{_format_sec_compact(net_elapsed)}"
    else:
        elapsed_text = ""

    summary_row = {
        "数据集名称": run.dataset_title or run.dataset_code,
        "数据类型": _format_compact_data_type(run),
        "格网配置": _format_compact_grid_config(run, str(common["partition_method"])),
        "景/波段": f"{scene_count}景 / {band_count}波段",
        "质检项": "批次总体质检性能",
        "是否必检": f"规则集 {run.rule_set_version}" if run.rule_set_version else "",
        "结果状态": run_status_text,
        "发现/错/警": f"{total_findings} / {run.error_count} / {run.warning_count}",
        "检查格网数": grid_count,
        "瓦片/索引数": _format_tile_index_summary(common["tile_count"], common["index_count"], summary_dict.get("total_byte_size")),
        "规则耗时(ms)": _format_duration_ms_compact(total_rule_duration_ms) if has_rule_duration else "",
        "净耗时/墙钟(s)": elapsed_text,
        "耗时占比(%)": "100.0%" if has_rule_duration and total_rule_duration_ms > 0.0 else "",
        "质检吞吐(格网/s)": _format_throughput_compact(common["run_throughput"]),
        "效率判定(>=2格网/s)": _throughput_label(grid_count, common["run_throughput"]),
        "规则说明与参数": f"共执行{len(result_items)}项规则（合格{pass_count}/警告{warn_count}/失败{fail_count}/异常{err_count}）",
        "错误类型": "执行异常(execution_error)" if run.execution_error else "",
        "错误信息": run.execution_error or "",
        "问题定位": "",
        "空间与时间范围": _format_spatial_time_range(
            summary_dict.get("bbox"),
            summary_dict.get("min_time_bucket"),
            summary_dict.get("max_time_bucket"),
        ),
        "覆盖格网样例": common["sample_space_codes"],
        "开始时间": _format_compact_time(run.started_at),
        "完成时间": _format_compact_time(run.completed_at),
        "批次名称/ID": _format_batch_label(run),
        "质检运行ID": str(run.quality_run_id),
        "输出版本与触发": _format_output_trigger(run),
    }

    indexed_results = sorted(
        enumerate(result_items),
        key=lambda pair: (
            timings_by_rule[pair[0]]["duration_ms"] is None,
            -(timings_by_rule[pair[0]]["duration_ms"] or 0.0),
            pair[1].rule_code,
        ),
    )

    contexts: list[Mapping[str, Any] | None] = scene_band_items or [None]
    scene_bands_by_key = {
        (item.get("scene_id"), item.get("source_asset_id"), item.get("band_code")): item
        for item in scene_band_items
    }
    success_rows: list[dict[str, Any]] = []
    for _, result in indexed_results:
        if result.status in _SUCCESS_RESULT_STATUSES:
            success_rows.extend(
                _compact_rule_row(
                    run,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                    result=result,
                    scene_band=context,
                    is_failure=False,
                )
                for context in contexts
            )
    return summary_row, success_rows, indexed_results, common, total_rule_duration_ms, contexts, scene_bands_by_key


def _quality_compact_csv_rows(
    run: QualityRun,
    results: Iterable[QualityResult],
    errors: Iterable[QualityError],
    scene_bands: Iterable[Mapping[str, Any]],
    output_summary: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Build compact 3-group CSV rows: (summary_rows[1], success_rows, failed_rows)."""
    error_items = list(errors)
    (
        summary_row,
        success_rows,
        indexed_results,
        common,
        total_rule_duration_ms,
        contexts,
        scene_bands_by_key,
    ) = _compact_csv_plan(run, results, scene_bands, output_summary=output_summary)

    errors_by_rule: dict[str, list[QualityError]] = {}

    def scene_band_for_error(error: QualityError) -> Mapping[str, Any] | None:
        return scene_bands_by_key.get((error.scene_id, error.source_asset_id, error.band_code))

    for error in error_items:
        errors_by_rule.setdefault(error.rule_code, []).append(error)

    failed_rows: list[dict[str, Any]] = []
    matched_error_ids: set[UUID] = set()

    for _, result in indexed_results:
        if result.status in _SUCCESS_RESULT_STATUSES:
            continue
        matching_errors = errors_by_rule.get(result.rule_code, [])
        if matching_errors:
            for error in matching_errors:
                failed_rows.append(
                    _compact_rule_row(
                        run,
                        common=common,
                        total_rule_duration_ms=total_rule_duration_ms,
                        result=result,
                        error=error,
                        scene_band=scene_band_for_error(error),
                        is_failure=True,
                    )
                )
                matched_error_ids.add(error.quality_error_id)
        else:
            failed_rows.extend(
                _compact_rule_row(
                    run,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                    result=result,
                    scene_band=context,
                    is_failure=True,
                )
                for context in contexts
            )

    for error in error_items:
        if error.quality_error_id not in matched_error_ids:
            failed_rows.append(
                _compact_rule_row(
                    run,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                    error=error,
                    scene_band=scene_band_for_error(error),
                    is_failure=True,
                )
            )

    if not indexed_results:
        target = success_rows if run.status in _SUCCESS_RESULT_STATUSES else failed_rows
        if not error_items or run.execution_error:
            target.extend(
                _compact_rule_row(
                    run,
                    common=common,
                    total_rule_duration_ms=total_rule_duration_ms,
                    scene_band=context,
                    status=run.status,
                    is_failure=run.status not in _SUCCESS_RESULT_STATUSES,
                )
                for context in contexts
            )
    elif run.status not in _SUCCESS_RESULT_STATUSES and not failed_rows:
        failed_rows.append(
            _compact_rule_row(
                run,
                common=common,
                total_rule_duration_ms=total_rule_duration_ms,
                status=run.status,
                is_failure=True,
            )
        )
    return [summary_row], success_rows, failed_rows


def stream_quality_export(
    quality_run_id: UUID,
    export_format: Literal["csv", "xlsx"],
) -> tuple[Iterator[bytes], int, str, str]:
    """Stream the whole quality run (summary + success + failed content) as CSV or XLSX."""
    store = require_open_gauss_domain_store()
    if export_format == "csv":
        with store.transaction() as tx:
            run = get_quality_run(tx, quality_run_id=quality_run_id)
            results = tuple(iter_quality_results(tx, quality_run_id=quality_run_id))
            scene_bands = tuple(list_quality_scene_bands(tx, dataset_id=run.dataset_id, output_version=run.output_version))
            output_summary = get_quality_output_summary(tx, dataset_id=run.dataset_id, output_version=run.output_version)
            error_counts_by_rule = _count_errors_by_rule(tx, quality_run_id)
            fallback_errors = (
                tuple(iter_quality_errors(tx, quality_run_id=quality_run_id, filters=QualityErrorFilter()))
                if error_counts_by_rule is None
                else None
            )
        if fallback_errors is not None:
            summary_rows, success_rows, failed_rows = _quality_compact_csv_rows(
                run, results, fallback_errors, scene_bands, output_summary=output_summary
            )
            total = len(summary_rows) + len(success_rows) + len(failed_rows)
            return (
                rows_to_csv_chunks(success_rows, failed_rows, summary_rows=summary_rows),
                total,
                quality_export_filename(run, "csv", False, resource="quality"),
                "text/csv; charset=utf-8",
            )

        (
            summary_row,
            success_rows,
            indexed_results,
            common,
            total_rule_duration_ms,
            contexts,
            scene_bands_by_key,
        ) = _compact_csv_plan(run, results, scene_bands, output_summary=output_summary)
        counts_map = error_counts_by_rule or {}
        total_errors = sum(counts_map.values())
        failed_rule_codes: set[str] = set()
        failed_count = 0
        for _, result in indexed_results:
            if result.status in _SUCCESS_RESULT_STATUSES:
                continue
            failed_rule_codes.add(result.rule_code)
            rule_err_count = counts_map.get(result.rule_code, 0)
            failed_count += rule_err_count if rule_err_count > 0 else len(contexts)
        unmatched_error_count = sum(
            cnt for rule_code, cnt in counts_map.items() if rule_code not in failed_rule_codes
        )
        failed_count += unmatched_error_count
        if not indexed_results:
            if total_errors == 0 or run.execution_error:
                if run.status in _SUCCESS_RESULT_STATUSES:
                    success_rows.extend(
                        _compact_rule_row(
                            run,
                            common=common,
                            total_rule_duration_ms=total_rule_duration_ms,
                            scene_band=context,
                            status=run.status,
                            is_failure=False,
                        )
                        for context in contexts
                    )
                else:
                    failed_count += len(contexts)
        elif run.status not in _SUCCESS_RESULT_STATUSES and failed_count == 0:
            failed_count += 1
        total = 1 + len(success_rows) + failed_count

        def csv_stream() -> Iterator[bytes]:
            def iter_failed_rows() -> Iterator[dict[str, Any]]:
                with store.transaction() as stream_tx:
                    emitted_any_failed = False
                    for _, result in indexed_results:
                        if result.status in _SUCCESS_RESULT_STATUSES:
                            continue
                        if counts_map.get(result.rule_code, 0) > 0:
                            for error in iter_quality_errors(
                                stream_tx,
                                quality_run_id=quality_run_id,
                                filters=QualityErrorFilter(rule_code=result.rule_code),
                            ):
                                emitted_any_failed = True
                                yield _compact_rule_row(
                                    run,
                                    common=common,
                                    total_rule_duration_ms=total_rule_duration_ms,
                                    result=result,
                                    error=error,
                                    scene_band=scene_bands_by_key.get(
                                        (error.scene_id, error.source_asset_id, error.band_code)
                                    ),
                                    is_failure=True,
                                )
                        else:
                            for context in contexts:
                                emitted_any_failed = True
                                yield _compact_rule_row(
                                    run,
                                    common=common,
                                    total_rule_duration_ms=total_rule_duration_ms,
                                    result=result,
                                    scene_band=context,
                                    is_failure=True,
                                )
                    if unmatched_error_count > 0:
                        for error in iter_quality_errors(
                            stream_tx,
                            quality_run_id=quality_run_id,
                            filters=QualityErrorFilter(),
                        ):
                            if error.rule_code in failed_rule_codes:
                                continue
                            emitted_any_failed = True
                            yield _compact_rule_row(
                                run,
                                common=common,
                                total_rule_duration_ms=total_rule_duration_ms,
                                error=error,
                                scene_band=scene_bands_by_key.get(
                                    (error.scene_id, error.source_asset_id, error.band_code)
                                ),
                                is_failure=True,
                            )
                    if not indexed_results:
                        if run.status not in _SUCCESS_RESULT_STATUSES and (total_errors == 0 or run.execution_error):
                            for context in contexts:
                                emitted_any_failed = True
                                yield _compact_rule_row(
                                    run,
                                    common=common,
                                    total_rule_duration_ms=total_rule_duration_ms,
                                    scene_band=context,
                                    status=run.status,
                                    is_failure=True,
                                )
                    elif run.status not in _SUCCESS_RESULT_STATUSES and not emitted_any_failed:
                        yield _compact_rule_row(
                            run,
                            common=common,
                            total_rule_duration_ms=total_rule_duration_ms,
                            status=run.status,
                            is_failure=True,
                        )

            yield from rows_to_csv_chunks(
                success_rows,
                iter_failed_rows(),
                summary_rows=[summary_row],
            )

        return (
            csv_stream(),
            total,
            quality_export_filename(run, "csv", False, resource="quality"),
            "text/csv; charset=utf-8",
        )

    with store.transaction() as tx:
        run = get_quality_run(tx, quality_run_id=quality_run_id)
        results = tuple(iter_quality_results(tx, quality_run_id=quality_run_id))
        errors = tuple(iter_quality_errors(tx, quality_run_id=quality_run_id, filters=QualityErrorFilter()))
        scene_bands = tuple(list_quality_scene_bands(tx, dataset_id=run.dataset_id, output_version=run.output_version))
        output_summary = get_quality_output_summary(tx, dataset_id=run.dataset_id, output_version=run.output_version)
    success_rows, failed_rows = _quality_export_rows(run, results, errors, scene_bands, output_summary=output_summary)
    total = len(success_rows) + len(failed_rows)
    workbook = _xlsx_workbook(success_rows, failed_rows)
    return (
        iter((workbook,)),
        total,
        quality_export_filename(run, "xlsx", False, resource="quality"),
        XLSX_MEDIA_TYPE,
    )
