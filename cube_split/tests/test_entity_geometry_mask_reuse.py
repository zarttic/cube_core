"""Focused tests for cross-band geometry_mask reuse and hoisted upload pool in entity partitioning."""

from __future__ import annotations

from hashlib import sha256 as hash_sha256
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_bounds

from cube_split.jobs import ray_entity_dataset_job as entity_module


class _MissingMinioObject(Exception):
    def __init__(self, key: str) -> None:
        super().__init__(key)
        self.code = "NoSuchKey"


class _StubEncoderSDK:
    def generate_st_code(self, *, address, timestamp, time_granularity: str):
        return SimpleNamespace(
            st_code=f"{address.space_code}-{timestamp.strftime('%Y%m%d')}-{time_granularity}"
        )


def _write_multiband_source(path: Path, band_count: int) -> None:
    transform = from_bounds(0.0, 0.0, 1.0, 1.0, 8, 8)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=8,
        width=8,
        count=band_count,
        dtype="uint16",
        crs="EPSG:4326",
        transform=transform,
        nodata=0,
    ) as dataset:
        for index in range(1, band_count + 1):
            dataset.write(np.full((8, 8), index * 10, dtype=np.uint16), index)


@pytest.mark.parametrize("stream", [False, True])
def test_entity_worker_reuses_geometry_mask_across_bands(monkeypatch, tmp_path, stream: bool) -> None:
    import rasterio.features as rasterio_features

    source_path = tmp_path / f"multiband-{stream}.tif"
    band_count = 3
    _write_multiband_source(source_path, band_count)
    source_bytes = source_path.read_bytes()
    digest = hash_sha256(source_bytes).hexdigest()
    size = len(source_bytes)

    geometry = {
        "type": "Polygon",
        "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]],
    }
    cells = [
        {
            "grid_type": "isea4h",
            "grid_level": 6,
            "space_code": f"cell-{index:02d}",
            "topology_code": None,
            "bbox": [0.0, 0.0, 1.0, 1.0],
            "center": [0.5, 0.5],
            "geometry": geometry,
        }
        for index in range(2)
    ]
    bands = [
        {
            "source_asset_id": "asset-mb",
            "band_code": f"B{index + 1:02d}",
            "attributes": {"band_unit_id": f"unit-{index + 1}", "source_band_index": index + 1},
        }
        for index in range(band_count)
    ]
    payload = {
        "dataset": {
            "dataset_id": "dataset-mb",
            "data_type": "optical",
            "assets": [
                {
                    "source_asset_id": "asset-mb",
                    "cog_uri": "s3://cube/source/multiband.tif",
                    "checksum": digest,
                    "bbox": [0.0, 0.0, 1.0, 1.0],
                    "time_start": "2026-07-21T07:15:25+08:00",
                }
            ],
            "bands": bands,
        },
        "task_id": "task-mb",
        "output_version": "version-1",
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": None,
        "ray_address": "ray-address",
        "entity_cover_cells": cells,
        "entity_upload_workers": 2,
        "entity_minio_parallel_uploads": 1,
    }

    monkeypatch.setenv("CUBE_ENTITY_READ_BLOCK_PIXELS", "16" if stream else "100000")
    monkeypatch.setenv("CUBE_ENTITY_TILE_TMP_DIR", str(tmp_path / "entity_tiles"))
    monkeypatch.setenv("CUBE_SOURCE_CACHE_DIR", str(tmp_path / "cache"))

    stored: dict[str, bytes] = {}

    class _StubMinio:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def stat_object(self, _bucket, key):
            raise _MissingMinioObject(key)

        def put_object(self, bucket, key, data, _length, **_kwargs):
            stored[f"s3://{bucket}/{key}"] = data.getvalue()

        def fput_object(self, bucket, key, path, **_kwargs):
            stored[f"s3://{bucket}/{key}"] = Path(path).read_bytes()

    def fake_cache_source_cog(_uri, _cache_dir, _client, _bucket, *, metrics=None):
        if metrics is not None:
            metrics["cache_hit"] = True
            metrics["download_elapsed_sec"] = 0.0
        return source_path

    mask_calls = 0
    original_geometry_mask = rasterio_features.geometry_mask

    def counting_geometry_mask(*args, **kwargs):
        nonlocal mask_calls
        mask_calls += 1
        return original_geometry_mask(*args, **kwargs)

    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", lambda: _StubEncoderSDK())
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(
            endpoint="localhost:9000",
            access_key="key",
            secret_key="secret",
            bucket="cube",
            secure=False,
        ),
    )
    monkeypatch.setattr("minio.Minio", _StubMinio)
    monkeypatch.setattr("cube_split.jobs.ray_partition_core.cache_source_cog", fake_cache_source_cog)
    monkeypatch.setattr(entity_module, "_sha256_file_cached", lambda _path: (digest, size, False))
    monkeypatch.setattr(rasterio_features, "geometry_mask", counting_geometry_mask)

    result = entity_module._execute_raster_dataset(payload)

    # 2 cells x 3 bands = 6 tiles, but geometry_mask must only be rasterized once per cell.
    assert len(result["tiles"]) == len(cells) * band_count
    assert len(stored) == len(cells) * band_count
    assert mask_calls == len(cells)

    for tile in result["tiles"]:
        raw = stored[tile["tile_uri"]]
        band_number = int(tile["band_code"][1:])
        with rasterio.MemoryFile(raw) as memory:
            with memory.open() as dataset:
                data = dataset.read(1)
                assert data.shape == (8, 8)
                assert int(data.max()) == band_number * 10
                assert int(data.min()) == band_number * 10
