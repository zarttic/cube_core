"""Entity tile masks: source validity and grid geometry must both survive."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest
import rasterio
from rasterio.enums import MaskFlags
from rasterio.features import geometry_mask
from rasterio.io import MemoryFile
from rasterio.mask import geometry_window
from rasterio.transform import from_bounds
from rasterio.windows import Window, intersection

import cube_split.jobs.ray_entity_dataset_job as runner_module

TRANSFORM = from_bounds(0.0, 0.0, 1.2, 0.9, 120, 90)
GEOMETRY = {
    "type": "Polygon",
    "coordinates": [[[0.12, 0.1], [0.78, 0.18], [0.35, 0.82], [0.12, 0.1]]],
}
NODATA_PIXELS = (slice(40, 50), slice(30, 40))
SOURCE_MASK_RECT = (40, 60, 30, 40)
VALID_ZERO_ROW_COL = (60, 35)


def _build_source(
    path: Path,
    *,
    nodata: int | None,
    mask_rect: tuple[int, int, int, int] | None,
    tiled: bool = False,
    block_size: int | None = None,
) -> np.ndarray:
    pixels = (np.arange(90 * 120, dtype="uint16").reshape(90, 120) % 5).astype("uint16")
    pixels[NODATA_PIXELS] = 65535
    row, col = VALID_ZERO_ROW_COL
    pixels[row, col] = 0
    profile: dict[str, object] = {
        "driver": "GTiff",
        "width": 120,
        "height": 90,
        "count": 1,
        "dtype": "uint16",
        "crs": "EPSG:4326",
        "transform": TRANSFORM,
    }
    if tiled:
        size = block_size or 32
        profile.update(tiled=True, blockxsize=size, blockysize=size)
    if nodata is not None:
        profile["nodata"] = nodata
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK="YES"):
        with rasterio.open(path, "w", **profile) as destination:
            destination.write(pixels, 1)
            if mask_rect is not None:
                mask = np.full((90, 120), 255, dtype="uint8")
                row_start, row_stop, col_start, col_stop = mask_rect
                mask[row_start:row_stop, col_start:col_stop] = 0
                destination.write_mask(mask)
    assert not Path(str(path) + ".msk").exists()
    return pixels


def _assert_tile_matches(
    tile: rasterio.io.DatasetReader,
    *,
    expected_data: np.ndarray,
    expected_valid: np.ndarray,
    expected_transform: rasterio.Affine,
) -> None:
    assert (tile.width, tile.height) == (expected_valid.shape[1], expected_valid.shape[0])
    assert np.allclose(tile.transform, expected_transform)
    assert np.array_equal(tile.read(1), expected_data)
    assert np.array_equal(tile.read_masks(1), np.where(expected_valid, 255, 0).astype("uint8"))
    flags = tile.mask_flag_enums[0]
    assert MaskFlags.per_dataset in flags
    assert MaskFlags.all_valid not in flags
    assert MaskFlags.alpha not in flags


@pytest.mark.parametrize("path_kind", ["small_memory", "streamed_file"])
@pytest.mark.parametrize(
    ("case", "nodata", "mask_rect"),
    [
        ("no_nodata", None, None),
        ("nodata_sentinel", 65535, None),
        ("nodata_zero", 0, None),
        ("source_mask", None, SOURCE_MASK_RECT),
        ("source_mask_with_nodata", 65535, SOURCE_MASK_RECT),
    ],
)
def test_entity_tile_merges_source_and_geometry_masks(
    tmp_path: Path,
    path_kind: str,
    case: str,
    nodata: int | None,
    mask_rect: tuple[int, int, int, int] | None,
) -> None:
    """Both tile paths must preserve valid zeros and mask invalid/outside pixels."""
    source_path = tmp_path / f"{case}.tif"
    _build_source(source_path, nodata=nodata, mask_rect=mask_rect)

    with rasterio.open(source_path) as source:
        dest_window = intersection(
            geometry_window(source, [GEOMETRY]).round_offsets().round_lengths(),
            Window(0, 0, source.width, source.height),
        ).round_offsets().round_lengths()
        inside_full = geometry_mask(
            [GEOMETRY],
            out_shape=(source.height, source.width),
            transform=source.transform,
            invert=True,
        )
        source_valid_full = source.read_masks(1) != 0
        raw_full = source.read(1)
        expected_transform = source.window_transform(dest_window)

        col_off = int(dest_window.col_off)
        row_off = int(dest_window.row_off)
        width = int(dest_window.width)
        height = int(dest_window.height)
        window_slice = (slice(row_off, row_off + height), slice(col_off, col_off + width))
        inside = inside_full[window_slice]
        source_valid = source_valid_full[window_slice]
        raw = raw_full[window_slice]
        expected_valid = inside & source_valid
        fill = nodata if nodata is not None else 0
        expected_data = np.where(expected_valid, raw, fill).astype("uint16")

        assert inside.any() and (~inside).any()
        assert expected_valid.any() and (~expected_valid).any()
        if nodata != 0:
            assert (inside & source_valid & (raw == 0)).any()
        if nodata == 0:
            assert (inside & (raw == 0) & ~source_valid).any()
        if mask_rect is not None:
            row_start, row_stop, col_start, col_stop = mask_rect
            rect_in_window = (
                slice(row_start - row_off, row_stop - row_off),
                slice(col_start - col_off, col_stop - col_off),
            )
            assert inside[rect_in_window].all()
            assert not expected_valid[rect_in_window].any()
            assert (raw[rect_in_window] != 0).any()

        if path_kind == "small_memory":
            payload = runner_module._encode_entity_tile(
                source=source,
                geometry=GEOMETRY,
                dest_window=dest_window,
                source_band_index=1,
                profile=source.profile,
                block_pixels=100_000,
            )
            assert isinstance(payload, bytes)
            with MemoryFile(payload) as memory:
                with memory.open() as tile:
                    _assert_tile_matches(
                        tile,
                        expected_data=expected_data,
                        expected_valid=expected_valid,
                        expected_transform=expected_transform,
                    )
                    assert all(not str(name).endswith(".msk") for name in tile.files)
        else:
            tile_path = runner_module._stream_entity_tile(
                source=source,
                geometry=GEOMETRY,
                dest_window=dest_window,
                source_band_index=1,
                profile=source.profile,
                path=tmp_path / f"{case}-tile.tif",
                block_pixels=37,
            )
            with rasterio.open(tile_path) as tile:
                _assert_tile_matches(
                    tile,
                    expected_data=expected_data,
                    expected_valid=expected_valid,
                    expected_transform=expected_transform,
                )
                assert all(not str(name).endswith(".msk") for name in tile.files)
            assert not Path(str(tile_path) + ".msk").exists()
            assert not list(tmp_path.glob("*.msk"))


@pytest.mark.parametrize("path_kind", ["small_memory", "streamed_file"])
def test_entity_tile_blocks_align_and_preserve_lossless_zstd(tmp_path: Path, path_kind: str) -> None:
    """Tiled source blocks must not be split, and segment timing must stay lossless."""
    from cube_split.partition_timing import TimingRecorder

    source_path = tmp_path / "tiled.tif"
    _build_source(
        source_path,
        nodata=65535,
        mask_rect=SOURCE_MASK_RECT,
        tiled=True,
        block_size=32,
    )
    dest_window = Window(7, 9, 100, 70)
    block_pixels = 4_000

    with rasterio.open(source_path) as source:
        blocks = runner_module._entity_tile_blocks(source, dest_window, 1, block_pixels)
        assert len(blocks) == 3
        covered: set[tuple[int, int]] = set()
        for block in blocks:
            assert block.col_off == 0
            assert block.width == 100
            assert block.width * block.height <= block_pixels
            for row in range(int(block.row_off), int(block.row_off + block.height)):
                for col in range(int(block.col_off), int(block.col_off + block.width)):
                    assert (row, col) not in covered
                    covered.add((row, col))
            absolute_row_start = int(dest_window.row_off) + int(block.row_off)
            if int(block.row_off) != 0:
                assert absolute_row_start % 32 == 0
        assert len(covered) == int(dest_window.height) * int(dest_window.width)
        assert covered == {
            (row, col)
            for row in range(int(dest_window.height))
            for col in range(int(dest_window.width))
        }

        inside_full = geometry_mask(
            [GEOMETRY],
            out_shape=(source.height, source.width),
            transform=source.transform,
            invert=True,
        )
        raw_full = source.read(1)
        source_valid_full = source.read_masks(1) != 0
        col_off, row_off = int(dest_window.col_off), int(dest_window.row_off)
        width, height = int(dest_window.width), int(dest_window.height)
        window_slice = (slice(row_off, row_off + height), slice(col_off, col_off + width))
        expected_valid = inside_full[window_slice] & source_valid_full[window_slice]
        expected_data = np.where(expected_valid, raw_full[window_slice], 65535).astype("uint16")
        expected_transform = source.window_transform(dest_window)

        timing = TimingRecorder("test")
        if path_kind == "small_memory":
            payload = runner_module._encode_entity_tile(
                source=source,
                geometry=GEOMETRY,
                dest_window=dest_window,
                source_band_index=1,
                profile=source.profile,
                block_pixels=block_pixels,
                timing=timing,
            )
            with MemoryFile(payload) as memory:
                with memory.open() as tile:
                    _assert_tile_matches(
                        tile,
                        expected_data=expected_data,
                        expected_valid=expected_valid,
                        expected_transform=expected_transform,
                    )
                    assert tile.profile["dtype"] == "uint16"
                    assert tile.nodata == 65535
                    assert str(tile.profile["compress"]).lower() == "zstd"
        else:
            tile_path = runner_module._stream_entity_tile(
                source=source,
                geometry=GEOMETRY,
                dest_window=dest_window,
                source_band_index=1,
                profile=source.profile,
                path=tmp_path / "tiled-tile.tif",
                block_pixels=block_pixels,
                timing=timing,
            )
            with rasterio.open(tile_path) as tile:
                _assert_tile_matches(
                    tile,
                    expected_data=expected_data,
                    expected_valid=expected_valid,
                    expected_transform=expected_transform,
                )
                assert tile.profile["dtype"] == "uint16"
                assert tile.nodata == 65535
                assert str(tile.profile["compress"]).lower() == "zstd"

    stats = timing.finish()
    assert stats["counters"]["entity.tile_block_count"] == len(blocks)
    for phase in (
        "entity.tile_read",
        "entity.tile_geometry",
        "entity.tile_mask",
        "entity.tile_data_write",
        "entity.tile_mask_write",
        "entity.tile_open",
        "entity.tile_close",
    ):
        assert phase in stats["phases"]
    assert stats["phases"]["entity.tile_geometry"]["count"] == 1
    assert stats["phases"]["entity.tile_read"]["count"] == len(blocks)
    assert stats["phases"]["entity.tile_close"]["count"] == 1
    if path_kind == "small_memory":
        assert "entity.tile_memory_read" in stats["phases"]


def test_entity_tile_geometry_mask_budget_falls_back_to_block_masks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Oversized tiles must not allocate a full-tile geometry mask."""
    from cube_split.partition_timing import TimingRecorder

    monkeypatch.setattr(runner_module, "_ENTITY_GEOMETRY_MASK_PIXEL_BUDGET", 100)
    source_path = tmp_path / "tiled-budget.tif"
    _build_source(source_path, nodata=65535, mask_rect=None, tiled=True, block_size=32)
    dest_window = Window(7, 9, 100, 70)
    block_pixels = 4_000
    geometry = {
        "type": "Polygon",
        "coordinates": [[[0.2, 0.2], [0.8, 0.2], [0.8, 0.8], [0.2, 0.8], [0.2, 0.2]]],
    }

    with rasterio.open(source_path) as source:
        blocks = runner_module._entity_tile_blocks(source, dest_window, 1, block_pixels)
        assert len(blocks) > 1
        inside_full = geometry_mask(
            [geometry],
            out_shape=(source.height, source.width),
            transform=source.transform,
            invert=True,
        )
        raw_full = source.read(1)
        source_valid_full = source.read_masks(1) != 0
        col_off, row_off = int(dest_window.col_off), int(dest_window.row_off)
        width, height = int(dest_window.width), int(dest_window.height)
        window_slice = (slice(row_off, row_off + height), slice(col_off, col_off + width))
        expected_valid = inside_full[window_slice] & source_valid_full[window_slice]
        expected_data = np.where(expected_valid, raw_full[window_slice], 65535).astype("uint16")
        timing = TimingRecorder("test")
        tile_path = runner_module._stream_entity_tile(
            source=source,
            geometry=geometry,
            dest_window=dest_window,
            source_band_index=1,
            profile=source.profile,
            path=tmp_path / "tiled-budget-tile.tif",
            block_pixels=block_pixels,
            timing=timing,
        )
        with rasterio.open(tile_path) as tile:
            _assert_tile_matches(
                tile,
                expected_data=expected_data,
                expected_valid=expected_valid,
                expected_transform=source.window_transform(dest_window),
            )

    stats = timing.finish()
    assert stats["counters"]["entity.tile_geometry_block_fallback_count"] == 1
    assert stats["phases"]["entity.tile_geometry"]["count"] == len(blocks)
    assert stats["counters"]["entity.tile_block_count"] == len(blocks)


def test_entity_tile_float_nodata_keeps_read_masks_semantics(tmp_path: Path) -> None:
    """Non-integral and floating nodata must be resolved by GDAL read_masks."""
    from types import SimpleNamespace

    assert runner_module._entity_direct_nodata_value(
        SimpleNamespace(dtypes=("uint16",)), 1, 65535
    ) == 65535
    assert runner_module._entity_direct_nodata_value(
        SimpleNamespace(dtypes=("uint16",)), 1, 65535.0
    ) == 65535
    assert runner_module._entity_direct_nodata_value(
        SimpleNamespace(dtypes=("uint16",)), 1, 65535.5
    ) is None
    assert runner_module._entity_direct_nodata_value(
        SimpleNamespace(dtypes=("uint16",)), 1, 70000
    ) is None
    assert runner_module._entity_direct_nodata_value(
        SimpleNamespace(dtypes=("float32",)), 1, 0.0
    ) is None

    source_path = tmp_path / "float-nodata.tif"
    pixels = (np.arange(90 * 120, dtype="float32").reshape(90, 120) % 7).astype("float32")
    nodata = -9999.25
    pixels[40:50, 30:40] = nodata
    profile = {
        "driver": "GTiff",
        "width": 120,
        "height": 90,
        "count": 1,
        "dtype": "float32",
        "crs": "EPSG:4326",
        "transform": TRANSFORM,
        "nodata": nodata,
    }
    with rasterio.open(source_path, "w", **profile) as destination:
        destination.write(pixels, 1)

    dest_window = Window(7, 9, 100, 70)
    with rasterio.open(source_path) as source:
        assert set(source.mask_flag_enums[0]) == {MaskFlags.nodata}
        assert runner_module._entity_direct_nodata_value(source, 1, source.nodata) is None
        inside_full = geometry_mask(
            [GEOMETRY],
            out_shape=(source.height, source.width),
            transform=source.transform,
            invert=True,
        )
        raw_full = source.read(1)
        source_valid_full = source.read_masks(1) != 0
        col_off, row_off = int(dest_window.col_off), int(dest_window.row_off)
        width, height = int(dest_window.width), int(dest_window.height)
        window_slice = (slice(row_off, row_off + height), slice(col_off, col_off + width))
        expected_valid = inside_full[window_slice] & source_valid_full[window_slice]
        expected_data = np.where(expected_valid, raw_full[window_slice], nodata).astype("float32")
        payload = runner_module._encode_entity_tile(
            source=source,
            geometry=GEOMETRY,
            dest_window=dest_window,
            source_band_index=1,
            profile=source.profile,
            block_pixels=4_000,
        )
        with MemoryFile(payload) as memory:
            with memory.open() as tile:
                _assert_tile_matches(
                    tile,
                    expected_data=expected_data,
                    expected_valid=expected_valid,
                    expected_transform=source.window_transform(dest_window),
                )
                assert tile.profile["dtype"] == "float32"
