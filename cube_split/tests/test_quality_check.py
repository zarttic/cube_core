from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import numpy as np
import rasterio
from rasterio.transform import from_origin

from cube_split.quality.carbon_quality import run_quality_check as run_carbon_quality_check
from cube_split.quality.optical_quality import run_quality_check
from cube_split.quality.radar_quality import run_quality_check as run_radar_quality_check


def _write_tif(path: Path, *, crs: str = "EPSG:4326") -> None:
    data = np.arange(100, dtype=np.int16).reshape(1, 10, 10)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=10,
        height=10,
        count=1,
        dtype=data.dtype,
        crs=crs,
        transform=from_origin(116.0, 40.0, 0.01, 0.01),
    ) as ds:
        ds.write(data)


def _write_zero_tif(path: Path, *, crs: str = "EPSG:4326") -> None:
    data = np.zeros((1, 10, 10), dtype=np.uint16)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=10,
        height=10,
        count=1,
        dtype=data.dtype,
        crs=crs,
        transform=from_origin(116.0, 40.0, 0.01, 0.01),
        nodata=0,
    ) as ds:
        ds.write(data)


def test_quality_check_passes_valid_partition_rows(tmp_path: Path):
    asset = tmp_path / "asset_cog.tif"
    _write_tif(asset)
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    row = {
        "scene_id": "scene-1",
        "band": "sr_band2",
        "asset_path": str(asset),
        "acq_time": "2020-07-01T00:00:00Z",
        "grid_type": "s2",
        "grid_level": 5,
        "space_code": "35f4",
        "st_code": "s2:5:35f4:20200701",
        "time_bucket": "20200701",
        "cell_min_lon": 116.0,
        "cell_min_lat": 39.9,
        "cell_max_lon": 116.1,
        "cell_max_lat": 40.0,
        "window_col_off": 1,
        "window_row_off": 2,
        "window_width": 4,
        "window_height": 5,
    }
    (run_dir / "index_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "PASS"
    assert report["summary"]["index_rows"] == 1
    assert report["summary"]["asset_count"] == 1
    assert report["summary"]["failed_checks"] == 0
    report_path = run_dir / "quality_report.json"
    assert report["report_path"] == str(report_path.resolve())
    assert json.loads(report_path.read_text(encoding="utf-8"))["summary"]["index_rows"] == 1


def test_radar_quality_check_uses_raster_index_rules(tmp_path: Path):
    asset = tmp_path / "radar_cog.tif"
    _write_tif(asset)
    run_dir = tmp_path / "radar-run"
    run_dir.mkdir()
    row = {
        "scene_id": "radar-scene-1",
        "band": "vv",
        "asset_path": str(asset),
        "acq_time": "2020-07-01T00:00:00Z",
        "grid_type": "s2",
        "grid_level": 5,
        "space_code": "35f4",
        "st_code": "s2:5:35f4:20200701",
        "time_bucket": "20200701",
        "cell_min_lon": 116.0,
        "cell_min_lat": 39.9,
        "cell_max_lon": 116.1,
        "cell_max_lat": 40.0,
        "window_col_off": 1,
        "window_row_off": 2,
        "window_width": 4,
        "window_height": 5,
    }
    (run_dir / "index_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_radar_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "PASS"
    assert report["data_type"] == "radar"
    assert report["summary"]["index_rows"] == 1


def test_quality_check_allows_entity_tiles_for_same_scene_band(tmp_path: Path):
    asset_a = tmp_path / "tile_a.tif"
    asset_b = tmp_path / "tile_b.tif"
    _write_tif(asset_a)
    _write_tif(asset_b, crs="EPSG:3857")
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    base_row = {
        "partition_type": "entity",
        "scene_id": "scene-1",
        "band": "sr_band2",
        "acq_time": "2020-07-01T00:00:00Z",
        "grid_type": "isea4h",
        "grid_level": 5,
        "time_bucket": "20200701",
        "cell_min_lon": 116.0,
        "cell_min_lat": 39.9,
        "cell_max_lon": 116.1,
        "cell_max_lat": 40.0,
        "window_col_off": 0,
        "window_row_off": 0,
        "window_width": 10,
        "window_height": 10,
    }
    rows = [
        {
            **base_row,
            "asset_path": str(asset_a),
            "space_code": "85283473fffffff",
            "st_code": "hx:5:85283473fffffff:20200701",
        },
        {
            **base_row,
            "asset_path": str(asset_b),
            "space_code": "85283477fffffff",
            "st_code": "hx:5:85283477fffffff:20200701",
        },
    ]
    (run_dir / "index_rows.jsonl").write_text(
        "\n".join(json.dumps(row) for row in rows) + "\n",
        encoding="utf-8",
    )

    report = run_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    duplicate_check = next(check for check in report["checks"] if check["name"] == "logical_duplicates")
    assert duplicate_check["status"] == "PASS"
    assert report["summary"]["index_rows"] == 2


def test_quality_check_fails_invalid_window_and_crs(tmp_path: Path):
    asset = tmp_path / "asset_cog.tif"
    _write_tif(asset, crs="EPSG:3857")
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    row = {
        "scene_id": "scene-1",
        "band": "sr_band2",
        "asset_path": str(asset),
        "acq_time": "2020-07-01T00:00:00Z",
        "grid_type": "s2",
        "grid_level": 5,
        "space_code": "35f4",
        "st_code": "s2:5:35f4:20200701",
        "time_bucket": "20200701",
        "cell_min_lon": 116.0,
        "cell_min_lat": 39.9,
        "cell_max_lon": 116.1,
        "cell_max_lat": 40.0,
        "window_col_off": 8,
        "window_row_off": 8,
        "window_width": 4,
        "window_height": 5,
    }
    (run_dir / "index_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "FAIL"
    failed_names = {check["name"] for check in report["checks"] if check["status"] == "FAIL"}
    assert "cog_crs" in failed_names
    assert "window_bounds" in failed_names


def test_quality_check_marks_zero_masked_samples_as_warn_not_fail(tmp_path: Path):
    asset = tmp_path / "zero_asset_cog.tif"
    _write_zero_tif(asset)
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    row = {
        "scene_id": "scene-zero",
        "band": "sr_band2",
        "asset_path": str(asset),
        "acq_time": "2020-07-01T00:00:00Z",
        "grid_type": "s2",
        "grid_level": 5,
        "space_code": "35f4",
        "st_code": "s2:5:35f4:20200701",
        "time_bucket": "20200701",
        "cell_min_lon": 116.0,
        "cell_min_lat": 39.9,
        "cell_max_lon": 116.1,
        "cell_max_lat": 40.0,
        "window_col_off": 0,
        "window_row_off": 0,
        "window_width": 5,
        "window_height": 5,
    }
    (run_dir / "index_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "WARN"
    asset_readability = next(check for check in report["checks"] if check["name"] == "asset_readability")
    pixel_sample = next(check for check in report["checks"] if check["name"] == "pixel_sample")
    assert asset_readability["status"] == "PASS"
    assert pixel_sample["status"] == "WARN"
    assert pixel_sample["metrics"]["zero_asset_count"] == 1


def test_carbon_quality_check_passes_valid_observation_rows(tmp_path: Path):
    run_dir = tmp_path / "carbon_run"
    run_dir.mkdir()
    row = {
        "data_type": "carbon",
        "satellite": "OCO2",
        "product_type": "xco2",
        "observation_id": "2020123100010671",
        "acq_time": "2020-12-31T00:01:06.700Z",
        "time_bucket": "20201231",
        "grid_type": "isea4h",
        "grid_level": 5,
        "space_code": "R5-12345",
        "st_code": "isea4h:5:R5-12345:20201231",
        "xco2": 417.384,
        "quality_flag": "1",
        "center_lon": -167.413,
        "center_lat": 41.1686,
        "footprint_geojson": {"type": "Point", "coordinates": [-167.413, 41.1686]},
        "source_uri": "s3://cube/carbon/raw/oco2.nc4",
    }
    (run_dir / "carbon_observation_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "PASS"
    assert report["data_type"] == "carbon"
    assert report["summary"]["observation_rows"] == 1
    assert report["summary"]["quality_counts"] == {"1": 1}
    assert report["summary"]["avg_xco2"] == 417.384
    report_path = run_dir / "quality_report.json"
    assert report["report_path"] == str(report_path.resolve())
    assert json.loads(report_path.read_text(encoding="utf-8"))["data_type"] == "carbon"


def test_carbon_quality_check_fails_invalid_schema_coordinates_and_xco2(tmp_path: Path):
    run_dir = tmp_path / "carbon_run"
    run_dir.mkdir()
    row = {
        "data_type": "carbon",
        "satellite": "OCO2",
        "product_type": "xco2",
        "observation_id": "bad-observation",
        "acq_time": "2020-12-31T00:01:06.700Z",
        "time_bucket": "20201230",
        "grid_type": "isea4h",
        "grid_level": 5,
        "space_code": "R5-12345",
        "st_code": "isea4h:5:R5-12345:20201231",
        "xco2": 999.0,
        "quality_flag": "7",
        "center_lon": 181.0,
        "center_lat": 91.0,
    }
    (run_dir / "carbon_observation_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "FAIL"
    failed_names = {check["name"] for check in report["checks"] if check["status"] == "FAIL"}
    warn_names = {check["name"] for check in report["checks"] if check["status"] == "WARN"}
    assert {"time_bucket", "carbon_coordinates", "xco2_range"} <= failed_names
    assert "carbon_quality_flag" in warn_names


def test_carbon_quality_check_uses_sif_range_for_tansat_rows(tmp_path: Path):
    run_dir = tmp_path / "sif_run"
    run_dir.mkdir()
    rows = []
    for name, value in (("SIF_758nm", 1.25), ("SIF_771nm", 0.25)):
        rows.append(
            {
                "data_type": "carbon",
                "satellite": "TanSat",
                "product_type": "sif",
                "observation_id": f"20170209-00000000:{name}",
                "acq_time": "2017-02-09T00:00:00Z",
                "time_bucket": "20170209",
                "grid_type": "isea4h",
                "grid_level": 1,
                "space_code": "R1-12345",
                "st_code": "isea4h:1:R1-12345:20170209",
                "xco2": value,
                "quality_flag": None,
                "center_lon": 116.4,
                "center_lat": 39.9,
                "measurement_name": name,
            }
        )
    (run_dir / "carbon_observation_rows.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    assert report["status"] == "PASS"
    assert {check["name"] for check in report["checks"] if check["status"] == "PASS"} >= {"sif_range"}
    assert report["summary"]["min_sif"] == 0.25
    assert report["summary"]["max_sif"] == 1.25


def _sif_quality_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "data_type": "carbon",
        "satellite": "TanSat",
        "product_type": "sif",
        "observation_id": "20170209-00000000",
        "acq_time": "2017-02-09T00:00:00Z",
        "time_bucket": "20170209",
        "grid_type": "isea4h",
        "grid_level": 1,
        "space_code": "R1-12345",
        "st_code": "isea4h:1:R1-12345:20170209",
        "xco2": 1.25,
        "quality_flag": None,
        "center_lon": 116.4,
        "center_lat": 39.9,
        "measurement_name": "SIF_758nm",
    }
    row.update(overrides)
    return row


def test_carbon_quality_check_validates_all_sif_measurement_values_in_metadata(tmp_path: Path):
    run_dir = tmp_path / "sif_metadata_run"
    run_dir.mkdir()
    row = _sif_quality_row(
        metadata_json=json.dumps({"measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 7.5}}),
    )
    (run_dir / "carbon_observation_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    sif_check = next(check for check in report["checks"] if check["name"] == "sif_range")
    assert report["status"] == "FAIL"
    assert sif_check["status"] == "FAIL"
    assert sif_check["metrics"]["invalid_count"] == 1
    assert sif_check["metrics"]["invalid_rows"][0]["measurement_name"] == "SIF_771nm"
    assert sif_check["metrics"]["invalid_rows"][0]["sif"] == 7.5


def test_carbon_quality_check_ignores_null_secondary_and_missing_flag(tmp_path: Path):
    run_dir = tmp_path / "sif_null_run"
    run_dir.mkdir()
    row = _sif_quality_row(
        metadata_json=json.dumps({"measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": None}}),
    )
    row.pop("quality_flag")
    (run_dir / "carbon_observation_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    assert report["status"] == "PASS"
    assert statuses["carbon_schema"] == "PASS"
    assert statuses["sif_range"] == "PASS"
    assert statuses["carbon_quality_flag"] == "PASS"
    assert report["summary"]["min_sif"] == 1.25
    assert report["summary"]["max_sif"] == 1.25


def test_carbon_quality_check_still_validates_legacy_sif_primary(tmp_path: Path):
    run_dir = tmp_path / "sif_legacy_run"
    run_dir.mkdir()
    row = _sif_quality_row(xco2=6.0)
    row.pop("measurement_name")
    (run_dir / "carbon_observation_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    sif_check = next(check for check in report["checks"] if check["name"] == "sif_range")
    assert report["status"] == "FAIL"
    assert sif_check["metrics"]["invalid_rows"][0]["measurement_name"] == "xco2"
    assert sif_check["metrics"]["invalid_rows"][0]["sif"] == 6.0


def test_carbon_quality_check_oco2_flags_and_units(tmp_path: Path):
    run_dir = tmp_path / "oco2_run"
    run_dir.mkdir()
    rows = []
    for index, flag in enumerate(("-1", "2")):
        row = _sif_quality_row(
            satellite="OCO-2",
            observation_id=f"oco2-{index}",
            quality_flag=flag,
            xco2=8.0,
            measurement_name="SIF_740nm",
            metadata_json=json.dumps({
                "measurement_values": {"SIF_740nm": 8.0, "Daily_SIF_740nm": -6.0},
                "measurement_units": {"SIF_740nm": "W/m^2/sr/\u00b5m"},
            }),
        )
        rows.append(json.dumps(row))
    (run_dir / "carbon_observation_rows.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    assert report["status"] == "PASS"
    assert statuses["carbon_quality_flag"] == "PASS"
    assert statuses["sif_range"] == "PASS"
    assert report["summary"]["quality_counts"] == {"-1": 1, "2": 1}


def test_carbon_quality_check_tropomi_fill_and_source_qa_flags(tmp_path: Path):
    run_dir = tmp_path / "tropomi_run"
    run_dir.mkdir()
    rows = [
        _sif_quality_row(
            satellite="Sentinel-5P/TROPOMI",
            observation_id="tropomi-1",
            quality_flag="0.85",
            xco2=-2.1,
            measurement_name="SIF_735",
            metadata_json=json.dumps({
                "measurement_values": {"SIF_743": 9.96921e36, "SIF_735": -2.1},
                "measurement_units": {"SIF_743": "mW/m2/sr/nm", "SIF_735": "mW/m2/sr/nm"},
            }),
        ),
        _sif_quality_row(
            satellite="TROPOMI",
            observation_id="tropomi-2",
            quality_flag=9.96921e36,
            xco2=3.5,
            measurement_name="SIF_743",
            metadata_json=json.dumps({
                "measurement_values": {"SIF_743": 3.5, "SIF_735": 9.96921e36},
                "measurement_units": {"SIF_743": "mW/m2/sr/nm", "SIF_735": "mW/m2/sr/nm"},
            }),
        ),
    ]
    (run_dir / "carbon_observation_rows.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
    )

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    assert report["status"] == "PASS"
    assert statuses["carbon_quality_flag"] == "PASS"
    assert statuses["sif_range"] == "PASS"
    assert report["summary"]["quality_counts"] == {"": 1, "0.85": 1}
    assert report["summary"]["min_sif"] == -2.1
    assert report["summary"]["max_sif"] == 3.5


def _carbon_xco2_quality_row(
    observation_id: str,
    *,
    satellite: str = "GOSAT2",
    quality_flag: str | None = "0",
    **overrides: object,
) -> dict[str, object]:
    row: dict[str, object] = {
        "data_type": "carbon",
        "satellite": satellite,
        "product_type": "xco2",
        "observation_id": observation_id,
        "acq_time": "2019-02-05T01:02:31.000Z",
        "time_bucket": "20190205",
        "grid_type": "isea4h",
        "grid_level": 1,
        "space_code": "R1-12345",
        "st_code": "isea4h:1:R1-12345:20190205",
        "xco2": 400.0,
        "quality_flag": quality_flag,
        "center_lon": 116.4,
        "center_lat": 39.9,
        "footprint_geojson": {"type": "Point", "coordinates": [116.4, 39.9]},
        "metadata_json": json.dumps({"source_format": "nc", "schema_kind": "generic_xco2_netcdf"}),
    }
    row.update(overrides)
    return row


def test_carbon_quality_check_gosat2_continuous_quality_flags(tmp_path: Path):
    run_dir = tmp_path / "gosat2_run"
    run_dir.mkdir()
    flags = ("0", "0.2", "0.4", "0.6", "0.8", "1")
    rows = [
        _carbon_xco2_quality_row(f"gosat2-{index}", quality_flag=flag)
        for index, flag in enumerate(flags)
    ]
    (run_dir / "carbon_observation_rows.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
    )

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    assert report["status"] == "PASS"
    assert statuses["carbon_quality_flag"] == "PASS"
    assert statuses["xco2_range"] == "PASS"
    assert report["summary"]["quality_counts"] == {
        "0": 1, "0.2": 1, "0.4": 1, "0.6": 1, "0.8": 1, "1": 1,
    }


def test_carbon_quality_check_gosat2_flag_domain_is_scoped(tmp_path: Path):
    run_dir = tmp_path / "gosat2_scope_run"
    run_dir.mkdir()
    rows = [
        _carbon_xco2_quality_row("gosat-continuous", satellite="GOSAT", quality_flag="0.2"),
        _carbon_xco2_quality_row("gosat-conflict", satellite="GOSAT", quality_flag="0.4", metadata_json=json.dumps({"platform": "GOSAT2"})),
        _carbon_xco2_quality_row("gosat2-out-of-range", satellite="GOSAT-2", quality_flag="1.2"),
        _carbon_xco2_quality_row("gosat2-negative", satellite="GOSAT2", quality_flag="-0.5"),
    ]
    (run_dir / "carbon_observation_rows.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
    )

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    check = next(check for check in report["checks"] if check["name"] == "carbon_quality_flag")
    assert report["status"] == "WARN"
    assert statuses["carbon_quality_flag"] == "WARN"
    assert check["metrics"]["non_standard_count"] == 4
    assert check["metrics"]["quality_counts"] == {"-0.5": 1, "0.2": 1, "0.4": 1, "1.2": 1}


def test_carbon_quality_check_gosat2_raw_precision_and_missing_values(tmp_path: Path):
    run_dir = tmp_path / "gosat2_precision_run"
    run_dir.mkdir()
    rows = [
        _carbon_xco2_quality_row("gosat2-neg1", quality_flag=-1),
        _carbon_xco2_quality_row("gosat2-two", quality_flag=2),
        _carbon_xco2_quality_row("gosat2-over", quality_flag=1.000001),
        _carbon_xco2_quality_row("gosat2-zero", quality_flag=0),
        _carbon_xco2_quality_row("gosat2-one", quality_flag=1),
        _carbon_xco2_quality_row("gosat2-missing-127", quality_flag=-127),
        _carbon_xco2_quality_row("gosat2-missing-none", quality_flag=None),
    ]
    (run_dir / "carbon_observation_rows.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
    )

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    check = next(check for check in report["checks"] if check["name"] == "carbon_quality_flag")
    assert report["status"] == "WARN"
    assert check["status"] == "WARN"
    assert check["metrics"]["non_standard_count"] == 3
    assert check["metrics"]["quality_counts"] == {"": 2, "-1": 1, "0": 1, "1": 2, "2": 1}


def test_carbon_quality_check_non_gosat_flag_rules_unchanged(tmp_path: Path):
    run_dir = tmp_path / "nongosat_run"
    run_dir.mkdir()
    rows = [
        _carbon_xco2_quality_row("gosat-neg1", satellite="GOSAT", quality_flag=-1),
        _carbon_xco2_quality_row("gosat-two", satellite="GOSAT", quality_flag=2),
        _carbon_xco2_quality_row("gosat-continuous", satellite="GOSAT", quality_flag=0.2),
    ]
    (run_dir / "carbon_observation_rows.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
    )

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    check = next(check for check in report["checks"] if check["name"] == "carbon_quality_flag")
    assert report["status"] == "WARN"
    assert check["status"] == "WARN"
    assert check["metrics"]["non_standard_count"] == 1
    assert check["metrics"]["quality_counts"] == {"-1": 1, "0.2": 1, "2": 1}


def test_carbon_quality_check_gosat2_metadata_platform_identifier(tmp_path: Path):
    run_dir = tmp_path / "gosat2_metadata_run"
    run_dir.mkdir()
    row = _carbon_xco2_quality_row(
        "gosat2-meta",
        satellite="",
        quality_flag="0.4",
        metadata_json=json.dumps({"platform": "GOSAT2", "source_format": "nc"}),
    )
    (run_dir / "carbon_observation_rows.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    assert report["status"] == "PASS"
    assert statuses["carbon_quality_flag"] == "PASS"
    assert report["summary"]["quality_counts"] == {"0.4": 1}


def test_carbon_quality_check_streams_many_null_flag_sif_rows(tmp_path: Path):
    run_dir = tmp_path / "sif_many_run"
    run_dir.mkdir()
    rows = []
    for index in range(1500):
        row = _sif_quality_row(
            observation_id=f"20170209-{index:08d}",
            xco2=1.25 if index % 2 == 0 else 0.25,
            quality_flag=None,
            metadata_json=json.dumps({"measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25}}),
        )
        rows.append(json.dumps(row))
    (run_dir / "carbon_observation_rows.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")

    report = run_carbon_quality_check(Namespace(run_dir=str(run_dir), target_crs="EPSG:4326"))

    statuses = {check["name"]: check["status"] for check in report["checks"]}
    assert report["status"] == "PASS"
    assert report["summary"]["observation_rows"] == 1500
    assert report["summary"]["quality_counts"] == {"": 1500}
    assert report["summary"]["min_sif"] == 0.25
    assert report["summary"]["max_sif"] == 1.25
    assert report["summary"]["avg_sif"] == 0.75
    assert statuses["carbon_schema"] == "PASS"
    assert statuses["carbon_quality_flag"] == "PASS"
    assert statuses["sif_range"] == "PASS"
