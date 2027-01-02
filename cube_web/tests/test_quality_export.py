import csv
import io
import json
import zipfile
from datetime import UTC, datetime
from uuid import uuid4
from xml.etree import ElementTree

from cube_web.services.quality_contracts import QualityError, QualityResult, QualityRun, RuleSnapshot
from cube_web.services.quality_export import (
    QUALITY_CSV_COLUMNS,
    _quality_compact_csv_rows,
    _quality_export_rows,
    _quality_performance_rows,
    csv_chunks,
    csv_result_chunks,
    json_chunks,
    json_result_chunks,
    quality_export_filename,
    quality_workbook_bytes,
    rows_to_csv_chunks,
)


def _run() -> QualityRun:
    return QualityRun(
        quality_run_id=uuid4(), dataset_id="dataset-a", dataset_code="Data Set/A", dataset_title="Dataset A", batch_id="batch-a", batch_name="Batch A", data_type="optical", product_type=None, partition_status="completed", output_version="output-a", quality_sequence=1,
        trigger_event_id=None, trigger="manual", requested_by="alice", rule_set_version="2026.07.14-v1", rule_snapshot=(),
        status="warn", results_complete=True, error_count=1, warning_count=1, execution_error=None,
        started_at=None, completed_at=datetime(2026, 7, 15, 1, 2, 3, tzinfo=UTC), created_at=datetime(2026, 7, 15, tzinfo=UTC), is_current=True,
    )


def _error() -> QualityError:
    return QualityError(
        quality_error_id=uuid4(), quality_run_id=_run().quality_run_id, rule_code="bounds", source_asset_id=None, tile_id=None,
        index_id=None, output_id=None, row_number=1, field="bbox", error_code="outside_extent", message="=unsafe, 中文",
        context={"reason": "边界"}, created_at=datetime(2026, 7, 15, tzinfo=UTC),
    )


def _result() -> QualityResult:
    run = _run()
    return QualityResult(
        quality_run_id=run.quality_run_id,
        rule_code="index_schema",
        status="pass",
        finding_count=0,
        error_count=0,
        warning_count=0,
        metrics={"checked": 10, "note": "中文"},
        execution_error=None,
        started_at=datetime(2026, 7, 15, 1, 2, 0, tzinfo=UTC),
        completed_at=datetime(2026, 7, 15, 1, 2, 3, tzinfo=UTC),
    )


def test_filename_uses_safe_dataset_code_and_filtered_suffix() -> None:
    run = _run()
    assert quality_export_filename(run, "csv", False).endswith(f"_{run.quality_run_id}_errors.csv")
    assert "Data_Set_A_20260715T010203Z" in quality_export_filename(run, "json", True)
    assert quality_export_filename(run, "json", True).endswith("_errors_filtered.json")
    assert quality_export_filename(run, "csv", False, resource="results").endswith(f"_{run.quality_run_id}_results.csv")


def test_csv_is_formula_safe_and_json_preserves_context() -> None:
    error = _error()
    csv_payload = b"".join(csv_chunks(iter((error,)))).decode("utf-8-sig")
    parsed = next(csv.DictReader(io.StringIO(csv_payload)))
    assert parsed["message"] == "'=unsafe, 中文"
    assert json.loads(parsed["context"]) == {"reason": "边界"}

    json_payload = b"".join(json_chunks(iter((error,)))).decode("utf-8")
    assert json.loads(json_payload)[0]["context"] == {"reason": "边界"}


def test_result_exports_include_successful_rule_rows_and_metrics() -> None:
    result = _result()
    csv_payload = b"".join(csv_result_chunks(iter((result,)))).decode("utf-8-sig")
    parsed = next(csv.DictReader(io.StringIO(csv_payload)))
    assert parsed["rule_code"] == "index_schema"
    assert json.loads(parsed["metrics"]) == {"checked": 10, "note": "中文"}

    json_payload = b"".join(json_result_chunks(iter((result,)))).decode("utf-8")
    assert json.loads(json_payload)[0]["status"] == "pass"


def test_combined_export_csv_groups_success_and_failure_rows() -> None:
    payload = b"".join(rows_to_csv_chunks([{"质检项": "index_schema", "结果状态": "pass"}], [{"质检项": "bounds", "结果状态": "fail", "错误信息": "=unsafe"}]))
    assert payload.startswith(b"\xef\xbb\xbf")
    parsed = list(csv.DictReader(io.StringIO(payload.decode("utf-8-sig"))))
    assert [row["结果分组"] for row in parsed] == ["成功内容", "失败内容"]
    assert parsed[0]["质检项"] == "index_schema"
    assert parsed[1]["质检项"] == "bounds"
    assert parsed[1]["错误信息"] == "'=unsafe"


def test_quality_workbook_puts_success_before_failure_and_keeps_context() -> None:
    run = _run()
    passed = QualityResult(
        quality_run_id=run.quality_run_id,
        rule_code="index_schema",
        status="pass",
        finding_count=0,
        error_count=0,
        warning_count=0,
        metrics={"checked": 10},
        execution_error=None,
        started_at=datetime(2026, 7, 15, 1, 2, 0, tzinfo=UTC),
        completed_at=datetime(2026, 7, 15, 1, 2, 3, tzinfo=UTC),
    )
    failed = QualityResult(
        quality_run_id=run.quality_run_id,
        rule_code="bounds",
        status="fail",
        finding_count=1,
        error_count=1,
        warning_count=0,
        metrics={},
        execution_error=None,
        started_at=datetime(2026, 7, 15, 1, 2, 0, tzinfo=UTC),
        completed_at=datetime(2026, 7, 15, 1, 2, 3, tzinfo=UTC),
    )
    error = QualityError(
        quality_error_id=uuid4(),
        quality_run_id=run.quality_run_id,
        rule_code="bounds",
        source_asset_id="asset-1",
        band_code="B1",
        band_name="Blue",
        scene_id="scene-1",
        scene_name="scene-one",
        tile_id=None,
        index_id=None,
        output_id=None,
        row_number=1,
        field="bbox",
        error_code="outside_extent",
        message="outside",
        context={"reason": "边界"},
        created_at=datetime(2026, 7, 15, tzinfo=UTC),
    )
    payload = quality_workbook_bytes(
        run,
        [passed, failed],
        [error],
        [{"scene_id": "scene-1", "scene_name": "scene-one", "source_asset_id": "asset-1", "band_unit_id": "band-unit-1", "band_code": "B1", "band_name": "Blue"}],
    )

    with zipfile.ZipFile(io.BytesIO(payload)) as workbook:
        root = ElementTree.fromstring(workbook.read("xl/workbook.xml"))
        namespace = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
        assert [sheet.attrib["name"] for sheet in root.findall("main:sheets/main:sheet", namespace)] == ["成功内容", "失败内容"]
        success_root = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
        failed_root = ElementTree.fromstring(workbook.read("xl/worksheets/sheet2.xml"))
        success_xml = ElementTree.tostring(success_root, encoding="unicode")
        failed_xml = ElementTree.tostring(failed_root, encoding="unicode")
        assert len(success_root.findall("main:sheetData/main:row", namespace)) == 2
        assert len(failed_root.findall("main:sheetData/main:row", namespace)) == 2

    assert "通过" not in success_xml
    assert "pass" in success_xml
    assert "batch-a" in success_xml
    assert "Batch A" in success_xml
    assert "Dataset A" in success_xml
    assert "scene-one" in success_xml
    assert "band-unit-1" in success_xml
    assert "bounds" in failed_xml
    assert "bbox" in failed_xml
    assert "outside_extent" in failed_xml
    assert "边界" in failed_xml
    assert "band-unit-1" in failed_xml

    empty_success_payload = quality_workbook_bytes(run.model_copy(update={"status": "fail"}), [], [error], [])
    with zipfile.ZipFile(io.BytesIO(empty_success_payload)) as workbook:
        empty_success_root = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
        failed_only_root = ElementTree.fromstring(workbook.read("xl/worksheets/sheet2.xml"))
    assert len(empty_success_root.findall("main:sheetData/main:row", namespace)) == 1
    assert len(failed_only_root.findall("main:sheetData/main:row", namespace)) == 2
    assert "batch-a" in failed_xml


def test_quality_performance_group_and_enriched_csv_exports() -> None:
    snapshot = (
        RuleSnapshot(
            code="index_schema",
            name="索引结构完整性（快照）",
            description="快照描述",
            applicability={"data_types": ["optical"]},
            mandatory=True,
            parameters={"strict": True},
            implementation_version="1.2.0",
        ),
        RuleSnapshot(
            code="asset_readability",
            name="数据单元可读性",
            description="读取检查",
            applicability={"data_types": ["optical"]},
            mandatory=True,
            parameters={},
            implementation_version="1.0.0",
        ),
    )
    run = _run().model_copy(
        update={
            "grid_type": "geohash",
            "grid_level": 5,
            "rule_snapshot": snapshot,
            "started_at": datetime(2026, 7, 15, 1, 2, 0, tzinfo=UTC),
            "completed_at": datetime(2026, 7, 15, 1, 2, 4, tzinfo=UTC),
            "metrics": {
                "checked_grid_count": 20,
                "download_wait_sec": 1.0,
                "wall_elapsed_sec": 4.0,
                "quality_elapsed_sec": 3.0,
                "grid_throughput_per_sec": 6.666667,
            },
        }
    )
    fast_result = QualityResult(
        quality_run_id=run.quality_run_id,
        rule_code="index_schema",
        status="pass",
        finding_count=0,
        error_count=0,
        warning_count=0,
        metrics={"download_wait_sec": 0.2},
        execution_error=None,
        started_at=datetime(2026, 7, 15, 1, 2, 0, tzinfo=UTC),
        completed_at=datetime(2026, 7, 15, 1, 2, 1, tzinfo=UTC),
    )
    slow_result = QualityResult(
        quality_run_id=run.quality_run_id,
        rule_code="asset_readability",
        status="fail",
        finding_count=1,
        error_count=1,
        warning_count=0,
        metrics={"download_wait_sec": 0.5},
        execution_error=None,
        started_at=datetime(2026, 7, 15, 1, 2, 1, tzinfo=UTC),
        completed_at=datetime(2026, 7, 15, 1, 2, 4, tzinfo=UTC),
    )
    error = QualityError(
        quality_error_id=uuid4(),
        quality_run_id=run.quality_run_id,
        rule_code="asset_readability",
        source_asset_id="asset-1",
        band_code="B1",
        band_name="Blue",
        scene_id="scene-1",
        scene_name="scene-one",
        tile_id="tile-1",
        index_id=None,
        output_id=None,
        row_number=1,
        field="source_uri",
        error_code="source_object_unreadable",
        message="cannot open",
        context={"reason": "missing"},
        created_at=datetime(2026, 7, 15, 1, 2, 4, tzinfo=UTC),
    )
    scene_bands = [{"scene_id": "scene-1", "scene_name": "scene-one", "source_asset_id": "asset-1", "band_unit_id": "bu-1", "band_code": "B1", "band_name": "Blue"}]
    output_summary = {
        "partition_method": "logical",
        "requested_grid_level": 5,
        "output_status": "completed",
        "grid_cell_count": 20,
        "sample_space_codes": ["wx4g0", "wx4g1"],
        "bbox": [116.0, 39.0, 117.0, 40.0],
        "tile_count": 20,
        "ready_tile_count": 20,
        "failed_tile_count": 0,
        "published_tile_count": 10,
        "total_byte_size": 2 * 1024 * 1024,
        "tile_kinds": ["logical_reference"],
        "min_time_bucket": "20260701",
        "max_time_bucket": "20260715",
        "index_count": 20,
        "band_count": 1,
        "asset_count": 1,
    }

    summary_rows, success_rows, failed_rows = _quality_compact_csv_rows(
        run, [fast_result, slow_result], [error], scene_bands, output_summary=output_summary
    )
    payload = b"".join(rows_to_csv_chunks(success_rows, failed_rows, summary_rows=summary_rows))
    assert payload.startswith(b"\xef\xbb\xbf")
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig")))
    assert tuple(reader.fieldnames or ()) == QUALITY_CSV_COLUMNS
    assert len(QUALITY_CSV_COLUMNS) == 27
    parsed = list(reader)
    assert [row["结果分组"] for row in parsed] == ["质检性能汇总", "成功内容", "失败内容"]

    summary_row = parsed[0]
    assert summary_row["质检项"] == "批次总体质检性能"
    assert summary_row["数据类型"] == "光学遥感(optical)"
    assert summary_row["格网配置"] == "经纬度格网(Geohash) L5 / 逻辑剖分"
    assert summary_row["景/波段"] == "1景 / 1波段"
    assert summary_row["是否必检"] == "规则集 2026.07.14-v1"
    assert summary_row["结果状态"] == "警告(warn) · 通过率50.0%"
    assert summary_row["发现/错/警"] == "1 / 1 / 1"
    assert summary_row["检查格网数"] == "20"
    assert summary_row["瓦片/索引数"] == "瓦片20 / 索引20 · 2.00MB"
    assert summary_row["规则耗时(ms)"] == "4000.00"
    assert summary_row["净耗时/墙钟(s)"] == "净3.000s / 墙钟4.000s (等待1.000s)"
    assert summary_row["耗时占比(%)"] == "100.0%"
    assert summary_row["质检吞吐(格网/s)"] == "6.67"
    assert summary_row["效率判定(>=2格网/s)"] == "达标"
    assert summary_row["规则说明与参数"] == "共执行2项规则（合格1/警告0/失败1/异常0）"
    assert summary_row["空间与时间范围"] == "BBox:[116.0000,39.0000,117.0000,40.0000] | 时间:20260701 ~ 20260715"
    assert summary_row["覆盖格网样例"] == "wx4g0, wx4g1"
    assert summary_row["开始时间"] == "2026-07-15 01:02:00Z"
    assert summary_row["完成时间"] == "2026-07-15 01:02:04Z"
    assert summary_row["批次名称/ID"] == "Batch A (batch-a)"
    assert summary_row["质检运行ID"] == str(run.quality_run_id)
    assert summary_row["输出版本与触发"] == "output-a | 手动触发 | alice"

    # Success rule row: no duplicate performance row above, spatial columns left blank
    ok_row = parsed[1]
    assert ok_row["质检项"] == "索引结构完整性（快照）(index_schema)"
    assert ok_row["是否必检"] == "必检"
    assert ok_row["结果状态"] == "合格(pass)"
    assert ok_row["景/波段"] == "scene-one / B1"
    assert ok_row["规则耗时(ms)"] == "1000.00"
    assert ok_row["净耗时/墙钟(s)"] == "0.800s"
    assert ok_row["耗时占比(%)"] == "25.00%"
    assert ok_row["规则说明与参数"] == '快照描述 | 参数:{"strict":true}'
    assert ok_row["错误类型"] == ""
    assert ok_row["空间与时间范围"] == ""
    assert ok_row["覆盖格网样例"] == ""

    # Failed rule row: compact error type and issue location
    fail_row = parsed[2]
    assert fail_row["质检项"] == "数据单元可读性(asset_readability)"
    assert fail_row["结果状态"] == "不合格(fail)"
    assert fail_row["规则耗时(ms)"] == "3000.00"
    assert fail_row["净耗时/墙钟(s)"] == "2.500s"
    assert fail_row["耗时占比(%)"] == "75.00%"
    assert fail_row["错误类型"] == "源数据无法读取(source_object_unreadable)"
    assert fail_row["错误信息"] == "cannot open"
    assert fail_row["问题定位"] == '字段:source_uri | 行:1 | 瓦片:tile-1 | 上下文:{"reason":"missing"}'

    # Existing legacy helper still produces sorted per-rule performance rows
    perf_rows = _quality_performance_rows(run, [fast_result, slow_result], scene_bands, output_summary=output_summary)
    assert [perf_rows[1]["质检项"], perf_rows[2]["质检项"]] == ["asset_readability", "index_schema"]
    assert perf_rows[1]["耗时占比(%)"] == 75.0
    assert perf_rows[2]["耗时占比(%)"] == 25.0
    legacy_success, legacy_failed = _quality_export_rows(run, [fast_result, slow_result], [error], scene_bands, output_summary=output_summary)
    assert legacy_success[0]["结果状态"] == "pass"
    assert legacy_success[0]["状态说明"] == "合格"
    assert legacy_failed[0]["结果状态"] == "fail"
    assert legacy_failed[0]["错误类型说明"] == "源数据无法读取"

    # Enriched /results/export and /errors/export CSV streams
    res_csv = b"".join(csv_result_chunks(iter((fast_result, slow_result)), run=run, output_summary=output_summary)).decode("utf-8-sig")
    res_rows = list(csv.DictReader(io.StringIO(res_csv)))
    assert res_rows[0]["rule_name"] == "索引结构完整性（快照）"
    assert res_rows[0]["rule_description"] == "快照描述"
    assert res_rows[0]["mandatory"] == "是"
    assert res_rows[0]["duration_ms"] == "1000.0"
    assert res_rows[0]["checked_grid_count"] == "20"
    assert res_rows[0]["throughput_pass"] == "达标"

    err_csv = b"".join(csv_chunks(iter((error,)), run=run)).decode("utf-8-sig")
    err_rows = list(csv.DictReader(io.StringIO(err_csv)))
    assert err_rows[0]["rule_name"] == "数据单元可读性"
    assert err_rows[0]["error_label"] == "源数据无法读取"
    assert err_rows[0]["dataset_code"] == "Data Set/A"
    assert err_rows[0]["grid_type"] == "geohash"
    assert err_rows[0]["grid_level"] == "5"
