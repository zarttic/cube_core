from __future__ import annotations

import errno
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from rasterio.windows import Window

from cube_split.jobs.ray_partition_core import (
    AssetRecord,
    _bbox_intersection,
    _cover_codes,
    _dataset_bounds_wgs84,
    _process_local_task_group,
    _safe_window_from_bounds,
    _wgs84_to_dataset_bounds,
    build_grid_tasks_driver,
    build_manifest,
    cache_source_cog,
    create_unique_run_dir,
)
from cube_split.partition.optical_products import get_optical_product_adapter, supported_optical_product_families


def _write_tif(path: Path) -> None:
    transform = from_origin(116.0, 40.0, 0.01, 0.01)
    data = np.ones((1, 8, 8), dtype=np.uint8)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=8,
        height=8,
        count=1,
        dtype=data.dtype,
        crs="EPSG:4326",
        transform=transform,
    ) as ds:
        ds.write(data)


def _write_projected_tif(path: Path) -> None:
    transform = from_origin(500000.0, 4100000.0, 10.0, 10.0)
    data = np.arange(64, dtype=np.uint8).reshape((1, 8, 8))
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=8,
        height=8,
        count=1,
        dtype=data.dtype,
        crs="EPSG:32650",
        transform=transform,
    ) as ds:
        ds.write(data)


def _write_geotiff(path: Path, crs: str, transform, width: int = 8, height: int = 8) -> None:
    data = np.arange(width * height, dtype=np.uint8).reshape((1, height, width))
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=width,
        height=height,
        count=1,
        dtype=data.dtype,
        crs=crs,
        transform=transform,
    ) as ds:
        ds.write(data)


def test_process_local_task_group_restores_remote_source_uri(monkeypatch):
    local_path = "/tmp/cube_split_source_cache/worker/source.tif"
    source_uri = "s3://cube/cube/source/optical/source.tif"
    monkeypatch.setattr(
        "cube_split.jobs.ray_partition_core.process_partition",
        lambda rows, _granularity, include_sample_mean=True: iter([{"asset_path": next(rows).asset_path}]),
    )

    rows = _process_local_task_group(
        [{"asset_path": local_path, "source_asset_path": source_uri}],
        "day",
    )

    assert rows == [{"asset_path": source_uri, "source_asset_path": source_uri}]


class RecordingMinio:
    def __init__(self) -> None:
        self.downloads: list[tuple[str, str, str]] = []
        self.uploads: list[tuple[object, ...]] = []
        self.etag = "etag-1"
        self.fail_with_enospc = False

    def stat_object(self, bucket: str, key: str) -> SimpleNamespace:
        return SimpleNamespace(etag=self.etag, size=len(b"loader-owned-cog"))

    def fget_object(self, bucket: str, key: str, target: str) -> None:
        self.downloads.append((bucket, key, target))
        if self.fail_with_enospc:
            self.fail_with_enospc = False
            raise OSError(errno.ENOSPC, "no space left on device")
        Path(target).write_bytes(b"loader-owned-cog")

    def fput_object(self, *args: object) -> None:
        self.uploads.append(args)


def test_cache_source_cog_downloads_atomically_without_source_upload(tmp_path: Path) -> None:
    client = RecordingMinio()

    cached = cache_source_cog("s3://cube/loader/dataset/a.tif", tmp_path, client, "cube")

    assert cached.read_bytes() == b"loader-owned-cog"
    assert client.downloads == [("cube", "loader/dataset/a.tif", str(cached.with_suffix(".tif.part")))]
    assert client.uploads == []
    assert cached.suffix == ".tif"
    assert len(cached.parent.name) == 64


def test_cache_source_cog_reads_an_accessible_source_bucket_different_from_output(tmp_path: Path) -> None:
    client = RecordingMinio()

    cached = cache_source_cog("s3://user-1/cog/a.tif", tmp_path, client, "cube")

    assert cached.read_bytes() == b"loader-owned-cog"
    assert client.downloads == [("user-1", "cog/a.tif", str(cached.with_suffix(".tif.part")))]


def test_cache_source_cog_reuses_only_a_matching_remote_identity(tmp_path: Path) -> None:
    client = RecordingMinio()
    cache_dir = tmp_path / "cube_split_source_cache"

    first = cache_source_cog("s3://cube/loader/dataset/a.tif", cache_dir, client, "cube")
    second = cache_source_cog("s3://cube/loader/dataset/a.tif", cache_dir, client, "cube")
    assert first == second
    assert len(client.downloads) == 1

    client.etag = "etag-2"
    cache_source_cog("s3://cube/loader/dataset/a.tif", cache_dir, client, "cube")
    assert len(client.downloads) == 2


def test_cache_source_cog_enospc_cleanup_is_scoped_to_worker_cache(tmp_path: Path) -> None:
    client = RecordingMinio()
    cache_dir = tmp_path / "cube_split_source_cache"
    unrelated = tmp_path / "unrelated.txt"
    unrelated.write_text("keep", encoding="utf-8")
    client.fail_with_enospc = True

    cached = cache_source_cog("s3://cube/loader/dataset/a.tif", cache_dir, client, "cube")

    assert cached.read_bytes() == b"loader-owned-cog"
    assert unrelated.read_text(encoding="utf-8") == "keep"
    assert len(client.downloads) == 2


def test_cache_source_cog_rejects_unscoped_enospc_cleanup(tmp_path: Path) -> None:
    client = RecordingMinio()
    cache_dir = tmp_path / "unsafe-cache"
    unrelated = tmp_path / "unrelated.txt"
    unrelated.write_text("keep", encoding="utf-8")
    client.fail_with_enospc = True

    with pytest.raises(RuntimeError, match="unscoped source cache"):
        cache_source_cog("s3://cube/loader/dataset/a.tif", cache_dir, client, "cube")

    assert unrelated.read_text(encoding="utf-8") == "keep"


def test_build_manifest_supports_landsat_collection_filenames(tmp_path: Path):
    source = tmp_path / "LC09_L2SP_123033_20240424_20240425_02_T1_SR_B4.TIF"
    _write_tif(source)

    records = build_manifest(tmp_path)

    assert len(records) == 1
    assert records[0].scene_id == "LC09_L2SP_123033_20240424_20240425_02_T1"
    assert records[0].band == "sr_b4"
    assert records[0].acq_time == "2024-04-24T00:00:00Z"
    assert records[0].product_family == "landsat"
    assert records[0].sensor == "landsat9_oli_tirs"


def test_build_grid_tasks_driver_uses_sdk_geohash_cells_with_asset_bbox():
    tasks = build_grid_tasks_driver(
        [
            AssetRecord(
                scene_id="scene-a",
                band="b1",
                path="s3://cube/loader/scene-a.tif",
                acq_time="2026-03-09T00:00:00Z",
                bbox=[116.38, 39.90, 116.40, 39.91],
            )
        ],
        grid_type="geohash",
        grid_level=5,
        cover_mode="intersect",
        max_cells_per_asset=20000,
    )

    assert tasks
    assert all(task["grid_level"] == 5 and task["topology_code"] is None for task in tasks)
    assert all(task["cell_geom"]["type"] == "Polygon" for task in tasks)
    assert all(task["cell_geom"]["coordinates"][0][0] == task["cell_geom"]["coordinates"][0][-1] for task in tasks)


def test_build_grid_tasks_uses_standard_mgrs_identity():
    tasks = build_grid_tasks_driver(
        [
            AssetRecord(
                scene_id="scene-a",
                band="b1",
                path="s3://cube/loader/scene-a.tif",
                acq_time="2026-03-09T00:00:00Z",
                bbox=[116.38, 39.90, 116.40, 39.91],
            )
        ],
        grid_type="mgrs",
        grid_level=2,
        cover_mode="minimal",
        max_cells_per_asset=0,
    )

    assert tasks
    assert all(task["space_code"] and task["topology_code"] is None for task in tasks)


def test_build_manifest_supports_sentinel2_optical_filenames(tmp_path: Path):
    source = tmp_path / "T50TMK_20240424T030539_B08_10m.tif"
    _write_tif(source)

    records = build_manifest(tmp_path)

    assert len(records) == 1
    assert records[0].scene_id == "S2_T50TMK_20240424T030539"
    assert records[0].band == "b08_10m"
    assert records[0].acq_time == "2024-04-24T03:05:39Z"
    assert records[0].product_family == "sentinel2"
    assert records[0].sensor == "sentinel2_msi"


def test_build_manifest_supports_sentinel1_radar_dat_filenames(tmp_path: Path):
    source = tmp_path / "20180615_VV.dat"
    source.write_bytes(b"")

    records = build_manifest(tmp_path, data_type="radar")

    assert len(records) == 1
    assert records[0].scene_id == "S1_20180615"
    assert records[0].band == "vv"
    assert records[0].acq_time == "2018-06-15T00:00:00Z"
    assert records[0].product_family == "sentinel1"
    assert records[0].sensor == "sentinel1_sar"


def test_build_manifest_supports_landsat_l1tp_filenames(tmp_path: Path):
    source = tmp_path / "LO81200292021293BJC00_B1.TIF"
    _write_tif(source)

    records = build_manifest(tmp_path)

    assert len(records) == 1
    assert records[0].scene_id == "LO81200292021293BJC00"
    assert records[0].band == "b1"
    assert records[0].acq_time == "2021-10-20T00:00:00Z"
    assert records[0].product_family == "landsat"
    assert records[0].sensor == "landsat8_oli_tirs"


def test_build_manifest_l1tp_band_qa(tmp_path: Path):
    source = tmp_path / "LO81200292021293BJC00_BQA.TIF"
    _write_tif(source)

    records = build_manifest(tmp_path)

    assert len(records) == 1
    assert records[0].scene_id == "LO81200292021293BJC00"
    assert records[0].band == "bqa"


def test_build_manifest_l1tp_various_sensor_prefixes(tmp_path: Path):
    for prefix, expected_sensor in [
        ("LC8", "landsat8_oli_tirs"),
        ("LC9", "landsat9_oli_tirs"),
        ("LE7", "landsat7_etm"),
        ("LO9", "landsat9_oli_tirs"),
        ("LT5", "landsat5_tm"),
    ]:
        source = tmp_path / f"{prefix}1190292020200BJC00_B1.TIF"
        _write_tif(source)

    records = build_manifest(tmp_path, product_family="landsat_l1tp")

    assert len(records) == 5
    # files are sorted alphabetically by path
    assert records[0].sensor == "landsat8_oli_tirs"  # LC8
    assert records[1].sensor == "landsat9_oli_tirs"  # LC9
    assert records[2].sensor == "landsat7_etm"  # LE7
    assert records[3].sensor == "landsat9_oli_tirs"  # LO9
    assert records[4].sensor == "landsat5_tm"  # LT5


def test_supported_optical_product_families_are_registered():
    assert supported_optical_product_families() == ("landsat", "sentinel2", "other")
    assert get_optical_product_adapter("sentinel_optical").family == "sentinel2"


def test_build_manifest_can_use_explicit_product_family(tmp_path: Path):
    source = tmp_path / "T50TMK_20240424T030539_B08_10m.tif"
    _write_tif(source)

    records = build_manifest(tmp_path, product_family="sentinel2")

    assert len(records) == 1
    assert records[0].scene_id == "S2_T50TMK_20240424T030539"
    assert records[0].product_family == "sentinel2"


def test_build_manifest_rejects_unknown_product_family(tmp_path: Path):
    source = tmp_path / "T50TMK_20240424T030539_B08_10m.tif"
    _write_tif(source)

    with pytest.raises(ValueError, match="Unsupported optical product_family"):
        build_manifest(tmp_path, product_family="unknown-family")


def test_build_manifest_keeps_generic_tif_fallback_for_auto_detection(tmp_path: Path):
    source = tmp_path / "demo_scene_blue.tif"
    _write_tif(source)

    records = build_manifest(tmp_path)

    assert len(records) == 1
    assert records[0].scene_id == "demo_scene_blue"
    assert records[0].band == "demo_scene_blue"
    assert records[0].acq_time == "1970-01-01T00:00:00Z"
    assert records[0].product_family == "generic_tif"


def test_build_manifest_recurses_and_parses_shandong_mosaic_filenames(tmp_path: Path):
    nested = tmp_path / "Shandong_mosaic_2020Q3_sr_band4_cut"
    nested.mkdir()
    source = nested / "Shandong_mosaic_2020Q3_sr_band4_cut.tif"
    _write_tif(source)

    records = build_manifest(tmp_path)

    assert len(records) == 1
    assert records[0].scene_id == "Shandong_mosaic_2020Q3"
    assert records[0].band == "sr_band4"
    assert records[0].acq_time == "2020-07-01T00:00:00Z"
    assert records[0].product_family == "other"
    assert records[0].sensor == "optical_mosaic"


def test_build_manifest_supports_unified_manifest_jsonl(tmp_path: Path):
    source = tmp_path / "Shandong_mosaic_2020Q3_sr_band4_cut.tif"
    _write_tif(source)
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text(
        (
            '{"data_type":"optical","scene_id":"Shandong_mosaic_2020Q3","band":"sr_band4",'
            '"acq_time":"2020-07-01T00:00:00Z","source_uri":"Shandong_mosaic_2020Q3_sr_band4_cut.tif",'
            '"sensor":"optical_mosaic","product_family":"other","resolution":30,'
            '"corners":[[117.0,36.0],[117.2,36.0],[117.2,35.8],[117.0,35.8]]}\n'
        ),
        encoding="utf-8",
    )

    records = build_manifest(tmp_path, manifest_path=manifest)

    assert len(records) == 1
    assert records[0].scene_id == "Shandong_mosaic_2020Q3"
    assert records[0].band == "sr_band4"
    assert records[0].path == str(source.resolve())
    assert records[0].acq_time == "2020-07-01T00:00:00Z"
    assert records[0].product_family == "other"
    assert records[0].sensor == "optical_mosaic"
    assert records[0].bbox == [117.0, 35.8, 117.2, 36.0]
    assert records[0].corners == [[117.0, 36.0], [117.2, 36.0], [117.2, 35.8], [117.0, 35.8]]
    assert records[0].resolution == 30


def test_create_unique_run_dir_avoids_same_second_collisions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("cube_split.jobs.ray_partition_core.time.strftime", lambda fmt: "run_20260630_150000")

    first = create_unique_run_dir(tmp_path)
    second = create_unique_run_dir(tmp_path)

    assert first.name == "run_20260630_150000"
    assert second.name == "run_20260630_150000_01"
    assert first.exists()
    assert second.exists()


def test_build_manifest_manifest_jsonl_requires_required_fields(tmp_path: Path):
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text('{"scene_id":"s1"}\n', encoding="utf-8")

    with pytest.raises(ValueError, match="required fields are source_uri, scene_id, acq_time"):
        build_manifest(tmp_path, manifest_path=manifest)


def test_build_manifest_supports_batch_manifest_json_with_assets(tmp_path: Path):
    source = tmp_path / "Shandong_mosaic_2020Q3_sr_band4_cut.tif"
    _write_tif(source)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        (
            '{"batch_id":"optical_batch_xx","data_type":"optical","assets":['
            '{"scene_id":"Shandong_mosaic_2020Q3","band":"sr_band4","acq_time":"2020-07-01T00:00:00Z",'
            '"source_uri":"Shandong_mosaic_2020Q3_sr_band4_cut.tif","sensor":"optical_mosaic",'
            '"product_family":"other","resolution":30,'
            '"corners":[[117.0,36.0],[117.2,36.0],[117.2,35.8],[117.0,35.8]]}'
            "]}"
        ),
        encoding="utf-8",
    )

    records = build_manifest(tmp_path, manifest_path=manifest)
    assert len(records) == 1
    assert records[0].scene_id == "Shandong_mosaic_2020Q3"
    assert records[0].bbox == [117.0, 35.8, 117.2, 36.0]
    assert records[0].resolution == 30


def test_build_manifest_manifest_requires_four_corners(tmp_path: Path):
    source = tmp_path / "Shandong_mosaic_2020Q3_sr_band4_cut.tif"
    _write_tif(source)
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text(
        (
            '{"scene_id":"Shandong_mosaic_2020Q3","band":"sr_band4","acq_time":"2020-07-01T00:00:00Z",'
            '"source_uri":"Shandong_mosaic_2020Q3_sr_band4_cut.tif","sensor":"optical_mosaic",'
            '"product_family":"other","resolution":30,"corners":[[117.0,36.0],[117.2,36.0]]}\n'
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="corners"):
        build_manifest(tmp_path, manifest_path=manifest)


def test_dataset_bounds_wgs84_densifies_curved_projected_edges(tmp_path: Path) -> None:
    source = tmp_path / "utm31n.tif"
    _write_geotiff(source, "EPSG:32631", from_origin(300000.0, 5700000.0, 50000.0, 25000.0))

    with rasterio.open(source) as ds:
        min_lon, min_lat, max_lon, max_lat = _dataset_bounds_wgs84(ds)

    assert min_lon == pytest.approx(0.123708231712, abs=1e-5)
    assert max_lon == pytest.approx(5.876291768288, abs=1e-5)
    assert min_lat == pytest.approx(49.619417191888, abs=1e-5)
    # Four corners stop at 51.415883589; the northern edge itself reaches 51.451182206.
    assert max_lat == pytest.approx(51.451182205668, abs=1e-4)
    assert max_lat > 51.44


def test_wgs84_to_dataset_bounds_densifies_curved_projected_edges(tmp_path: Path) -> None:
    source = tmp_path / "utm31n.tif"
    _write_geotiff(source, "EPSG:32631", from_origin(300000.0, 5700000.0, 50000.0, 25000.0))

    with rasterio.open(source) as ds:
        left, bottom, right, top = _wgs84_to_dataset_bounds(ds, 0.0, 40.0, 30.0, 60.0)

    assert left == pytest.approx(243900.352029723, abs=0.01)
    assert right == pytest.approx(2817145.263637497, abs=0.01)
    assert top == pytest.approx(6961294.066385999, abs=0.01)
    # Four corners stop at 4432069.056899; the southern edge bends to 4427757.218738.
    assert bottom == pytest.approx(4427757.218738374, abs=0.01)
    assert bottom < 4430000.0


def test_projected_world_extent_does_not_wrap_at_the_first_corner(tmp_path: Path) -> None:
    source = tmp_path / "world.tif"
    _write_geotiff(source, "EPSG:3857", from_origin(-20037508, 10000000, 5009377, 2500000))
    with rasterio.open(source) as ds:
        west, south, east, north = _dataset_bounds_wgs84(ds)
    assert west < -179.99 and east > 179.99
    assert south < -66 and north > 66


def test_projected_pole_includes_all_longitudes(tmp_path: Path) -> None:
    source = tmp_path / "pole.tif"
    _write_geotiff(source, "EPSG:3413", from_origin(-300000, 300000, 75000, 75000))
    with rasterio.open(source) as ds:
        west, south, east, north = _dataset_bounds_wgs84(ds)
    assert (west, east, north) == pytest.approx((-180, 180, 90))
    assert 85 < south < 90


def test_dataset_bounds_wgs84_unwraps_projected_antimeridian_crossing(tmp_path: Path) -> None:
    source = tmp_path / "dateline.tif"
    _write_geotiff(source, "EPSG:3857", from_origin(19900000.0, 1000000.0, 50000.0, 125000.0))

    with rasterio.open(source) as ds:
        min_lon, min_lat, max_lon, max_lat = _dataset_bounds_wgs84(ds)

    assert min_lon == pytest.approx(178.764741539785, abs=1e-5)
    assert max_lon == pytest.approx(182.358002676263, abs=1e-5)
    assert max_lon > 180.0
    assert max_lon - min_lon < 10.0
    assert min_lat == pytest.approx(0.0, abs=1e-7)
    assert max_lat == pytest.approx(8.946573850543, abs=1e-5)


def test_bounds_round_trip_across_antimeridian_keeps_local_extent(tmp_path: Path) -> None:
    source = tmp_path / "utm01n.tif"
    _write_geotiff(source, "EPSG:32601", from_origin(100000.0, 6000000.0, 50000.0, 25000.0))

    with rasterio.open(source) as ds:
        min_lon, min_lat, max_lon, max_lat = _dataset_bounds_wgs84(ds)
        left, bottom, right, top = _wgs84_to_dataset_bounds(ds, min_lon, min_lat, max_lon, max_lat)

    assert max_lon > 180.0 > min_lon
    assert max_lon - min_lon < 10.0
    assert left <= 100000.0 + 1e-6
    assert right >= 500000.0 - 1e-6
    assert bottom <= 5800000.0 + 1e-6
    assert top >= 6000000.0 - 1e-6
    assert right - left < 1000000.0


def test_wgs84_to_dataset_bounds_accepts_reversed_longitude_crossing(tmp_path: Path) -> None:
    source = tmp_path / "utm01n.tif"
    _write_geotiff(source, "EPSG:32601", from_origin(100000.0, 6000000.0, 50000.0, 25000.0))

    with rasterio.open(source) as ds:
        continuous = _wgs84_to_dataset_bounds(ds, 178.0, 50.0, 182.0, 52.0)
        reversed_lons = _wgs84_to_dataset_bounds(ds, 178.0, 50.0, -178.0, 52.0)

    assert continuous == pytest.approx(reversed_lons)
    assert continuous[0] < continuous[2]


def test_bbox_intersection_handles_antimeridian_crossing() -> None:
    crossing = (178.76, 0.0, 182.36, 9.0)

    assert _bbox_intersection(crossing, (179.0, 1.0, 179.5, 2.0)) == pytest.approx((179.0, 1.0, 179.5, 2.0))
    assert _bbox_intersection(crossing, (-180.0, 1.0, -179.0, 2.0)) == pytest.approx((-180.0, 1.0, -179.0, 2.0))
    assert _bbox_intersection(crossing, (0.0, 1.0, 1.0, 2.0)) is None


class _RecordingCoverSDK:
    def __init__(self) -> None:
        self.bboxes: list[list[float]] = []
        self.code_to_bbox_calls = 0

    def cover_compact(self, **kwargs: object) -> list[SimpleNamespace]:
        request_bbox = [float(value) for value in kwargs["bbox"]]
        self.bboxes.append(request_bbox)
        return [
            SimpleNamespace(
                grid_type=kwargs["grid_type"],
                grid_level=kwargs["requested_grid_level"],
                space_code=f"cell-{len(self.bboxes)}",
                topology_code=None,
                bbox=[request_bbox[0], request_bbox[1], request_bbox[2], request_bbox[3]],
            )
        ]

    def code_to_bbox(self, address: object) -> list[float]:
        self.code_to_bbox_calls += 1
        return [0.0, 0.0, 1.0, 1.0]


def test_cover_codes_splits_antimeridian_bbox() -> None:
    sdk = _RecordingCoverSDK()

    covered = _cover_codes(sdk, "geohash", 5, "intersect", 178.7, 0.0, 182.3, 9.0, {})

    assert len(sdk.bboxes) == 2
    assert sdk.bboxes[0] == pytest.approx([178.7, 0.0, 180.0, 9.0])
    assert sdk.bboxes[1] == pytest.approx([-180.0, 0.0, -177.7, 9.0])
    assert len(covered) == 2
    assert sdk.code_to_bbox_calls == 0
    assert [bbox for _, bbox in covered] == sdk.bboxes


def _write_unit_grid_tif(path: Path) -> None:
    _write_geotiff(path, "EPSG:4326", from_origin(0.0, 8.0, 1.0, 1.0))


def _window_tuple(win: Window | None) -> tuple[int, int, int, int] | None:
    if win is None:
        return None
    return int(win.col_off), int(win.row_off), int(win.width), int(win.height)


def test_safe_window_from_bounds_clips_negative_offset_by_start_and_end(tmp_path: Path) -> None:
    source = tmp_path / "grid.tif"
    _write_unit_grid_tif(source)

    with rasterio.open(source) as ds:
        assert _window_tuple(_safe_window_from_bounds(ds, -2.0, 2.0, 3.0, 6.0)) == (0, 2, 3, 4)
        assert _window_tuple(_safe_window_from_bounds(ds, -2.0, -3.0, 4.0, 10.0)) == (0, 0, 4, 8)


@pytest.mark.parametrize(
    "bounds",
    [
        (-5.0, 2.0, -1.0, 6.0),
        (9.0, 2.0, 12.0, 6.0),
        (-2.0, -10.0, 2.0, -1.0),
        (-2.0, 9.0, 2.0, 12.0),
        (8.0, 2.0, 10.0, 6.0),
        (-2.0, 8.0, 2.0, 10.0),
        (-2.0, -2.0, 2.0, 0.0),
    ],
)
def test_safe_window_from_bounds_returns_none_when_completely_outside(
    tmp_path: Path,
    bounds: tuple[float, float, float, float],
) -> None:
    source = tmp_path / "grid.tif"
    _write_unit_grid_tif(source)

    with rasterio.open(source) as ds:
        assert _safe_window_from_bounds(ds, *bounds) is None


def test_safe_window_from_bounds_handles_subpixel_bounds(tmp_path: Path) -> None:
    source = tmp_path / "grid.tif"
    _write_unit_grid_tif(source)

    with rasterio.open(source) as ds:
        # Less than half a pixel snaps to an empty window.
        assert _safe_window_from_bounds(ds, 2.2, 4.2, 2.5, 4.5) is None
        # A subpixel sliver crossing the left edge still selects the touched pixel.
        assert _window_tuple(_safe_window_from_bounds(ds, -0.4, 2.2, 0.6, 5.8)) == (0, 2, 1, 4)
        # A subpixel window inside one pixel snaps to that pixel.
        assert _window_tuple(_safe_window_from_bounds(ds, 0.1, 0.1, 0.9, 0.9)) == (0, 7, 1, 1)
