"""Entity planning, unique ownership, balance and bounded Ray scheduling."""

from __future__ import annotations

import os
import re
import sys
import time
from datetime import UTC, datetime
from hashlib import sha256 as hash_sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

import cube_split.jobs.ray_entity_dataset_job as entity_module
from cube_split.jobs.cancellation import PartitionCancelledError
from cube_split.jobs.ray_entity_dataset_job import (
    _entity_block_windows,
    _entity_cover_cells,
    _entity_minio_parallel_uploads,
    _entity_ray_parallelism,
    _entity_task_options,
    _group_entity_payloads,
    _normalize_wgs84_bbox,
    _parse_utc_timestamp,
    _plan_entity_tasks,
    _sha256_file,
    _sha256_file_cached,
    _source_band_index,
    _time_bucket,
    _wait_for_ray_result,
    run_dataset_on_ray,
    run_entity_dataset_jobs,
)
from cube_split.partition_timing import entity_compute_window


class _FakeRay:
    def __init__(self) -> None:
        self.cancelled: list[tuple[object, bool]] = []

    def cancel(self, ref, *, force: bool) -> None:
        self.cancelled.append((ref, force))

    def wait(self, *_args, **_kwargs):
        return [], []

    def get(self, ref):
        return {"ref": ref}


@pytest.fixture
def entity_env(monkeypatch):
    values: dict[str, str] = {}

    def env_text(name: str, default: str = "") -> str:
        return values.get(name, default)

    monkeypatch.setattr(entity_module.runtime_config, "env_text", env_text)
    return values


def test_time_bucket_uses_utc_date() -> None:
    assert _time_bucket("2026-07-21T07:15:25+08:00", "day") == "20260720"


def test_time_bucket_boundaries_treat_naive_as_utc() -> None:
    assert _time_bucket("2026-07-21T00:15:25+08:00", "hour") == "2026072016"
    assert _time_bucket("2026-07-21T23:30:00-05:00", "day") == "20260722"
    assert _time_bucket("2026-07-31T23:59:59-01:00", "month") == "202608"
    assert _time_bucket("2026-07-21T23:59:59", "second") == "20260721235959"
    assert _time_bucket("2026-07-21T23:30:00Z", "day") == "20260721"
    assert _time_bucket("2026-07-21T23:30:00", "day") == "20260721"
    assert _parse_utc_timestamp("2026-07-21T07:15:25+08:00") == datetime(2026, 7, 20, 23, 15, 25, tzinfo=UTC)
    parsed = _parse_utc_timestamp("2026-07-21T07:15:25")
    assert parsed.tzinfo is UTC
    assert parsed == datetime(2026, 7, 21, 7, 15, 25, tzinfo=UTC)


def test_entity_naive_time_does_not_depend_on_machine_timezone() -> None:
    assert _time_bucket("2026-07-21T01:30:00", "day") == "20260721"
    if not hasattr(time, "tzset"):
        return
    previous = os.environ.get("TZ")
    os.environ["TZ"] = "Pacific/Kiritimati"
    time.tzset()
    try:
        assert _time_bucket("2026-07-21T01:30:00", "day") == "20260721"
        assert _parse_utc_timestamp("2026-07-21T01:30:00").hour == 1
    finally:
        if previous is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous
        time.tzset()


def test_normalize_wgs84_bbox_clamps_raster_edges() -> None:
    assert _normalize_wgs84_bbox([-180.0044, -90.0022, 180.0044, 90.0022]) == [-180.0, -90.0, 180.0, 90.0]


def test_sha256_file_streams_content_and_reports_size(tmp_path) -> None:
    from hashlib import sha256

    payload = b"cube-source" * 200_000
    path = tmp_path / "source.tif"
    path.write_bytes(payload)

    digest, size = _sha256_file(path)

    assert digest == sha256(payload).hexdigest()
    assert size == len(payload)


def test_sha256_file_cache_reuses_unchanged_file(tmp_path) -> None:
    path = tmp_path / "source.tif"
    path.write_bytes(b"source-content")

    first = _sha256_file_cached(path)
    second = _sha256_file_cached(path)

    assert first[2] is False
    assert second == (first[0], first[1], True)


def test_source_band_index_prefers_loader_metadata_and_validates_bounds() -> None:
    assert _source_band_index({"display_order": 0, "attributes": {"source_band_index": 3}}, 4) == 3
    assert _source_band_index({"display_order": 1, "attributes": {}}, 4) == 2
    with pytest.raises(ValueError, match="outside raster band count"):
        _source_band_index({"display_order": 4, "attributes": {}}, 4)


def test_entity_ray_parallelism_env_override(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_ENTITY_RAY_PARALLELISM", raising=False)
    assert _entity_ray_parallelism() == 16
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "25")
    assert _entity_ray_parallelism() == 25
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "0")
    assert _entity_ray_parallelism() == 1
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "not-a-number")
    assert _entity_ray_parallelism() == 16


def test_entity_minio_parallel_uploads_env_override(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_ENTITY_MINIO_PARALLEL_UPLOADS", raising=False)
    assert _entity_minio_parallel_uploads() == 3
    monkeypatch.setenv("CUBE_ENTITY_MINIO_PARALLEL_UPLOADS", "1")
    assert _entity_minio_parallel_uploads() == 1
    monkeypatch.setenv("CUBE_ENTITY_MINIO_PARALLEL_UPLOADS", "99")
    assert _entity_minio_parallel_uploads() == 8


def _grid_cells(count: int, *, width: float = 1.0) -> list[dict[str, object]]:
    cells = []
    for index in range(count):
        west = index * width
        cells.append({
            "grid_type": "isea4h", "grid_level": 6, "space_code": f"cell-{index:03d}",
            "bbox": [west, 20.0, west + width, 21.0], "center": [west + width / 2.0, 20.5],
        })
    return cells


@pytest.mark.parametrize("parallelism", [5, 6, 7])
def test_plan_entity_tasks_supports_non_square_parallelism(parallelism) -> None:
    cells = _grid_cells(14)
    asset_bbox = [0.0, 20.0, 14.0, 21.0]

    tasks = _plan_entity_tasks(cells, asset_bbox=asset_bbox, parallelism=parallelism)

    assert len(tasks) == parallelism
    assigned = [cell["space_code"] for task in tasks for cell in task["cells"]]
    assert sorted(assigned) == sorted(cell["space_code"] for cell in cells)
    assert len(assigned) == len(set(assigned))
    assert max(task["cell_count"] for task in tasks) - min(task["cell_count"] for task in tasks) <= 1
    for task in tasks:
        for cell in task["cells"]:
            bbox = cell["bbox"]
            planning_bbox = task["planning_bbox"]
            assert planning_bbox[0] <= bbox[0] and planning_bbox[1] <= bbox[1]
            assert planning_bbox[2] >= bbox[2] and planning_bbox[3] >= bbox[3]


def test_plan_entity_tasks_resolves_parallelism_at_execution_time(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "25")

    tasks = _plan_entity_tasks(_grid_cells(30), asset_bbox=[0.0, 20.0, 30.0, 21.0])

    assert len(tasks) == 25


def test_entity_cover_is_cached_and_cells_are_filtered_by_shard(monkeypatch) -> None:
    calls = 0

    class FakeSDK:
        def cover(self, **_kwargs):
            nonlocal calls
            calls += 1
            from grid_core.app.models.grid_cell import GridCell

            return [
                GridCell(grid_type="isea4h", grid_level=6, space_code="1", bbox=[100.0, 20.0, 101.0, 21.0], center=[100.5, 20.5]),
                GridCell(grid_type="isea4h", grid_level=6, space_code="2", bbox=[102.0, 22.0, 103.0, 23.0], center=[102.5, 22.5]),
            ]

    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", FakeSDK)
    with entity_module._ENTITY_COVER_CACHE_LOCK:
        entity_module._ENTITY_COVER_CACHE.clear()
    from cube_split.partition_timing import TimingRecorder

    timing = TimingRecorder("test")
    first = _entity_cover_cells(
        grid_type="isea4h", requested_grid_level=6, cover_mode="intersect", asset_bbox=[100.0, 20.0, 103.0, 23.0], timing=timing,
    )
    second = _entity_cover_cells(
        grid_type="isea4h", requested_grid_level=6, cover_mode="intersect", asset_bbox=[100.0, 20.0, 103.0, 23.0], timing=timing,
    )

    assert calls == 1
    assert first == second
    assert [cell["space_code"] for cell in first] == ["1", "2"]


def test_plan_entity_tasks_deduplicates_cells_and_assigns_single_owner() -> None:
    cells = [
        {"grid_type": "isea4h", "grid_level": 6, "space_code": "shared", "bbox": [4.0, 0.0, 6.0, 6.0], "center": [5.0, 3.0]},
        {"grid_type": "isea4h", "grid_level": 6, "space_code": "shared", "bbox": [4.0, 0.0, 6.0, 6.0], "center": [5.0, 3.0]},
        {"grid_type": "isea4h", "grid_level": 6, "space_code": "edge", "bbox": [9.0, 0.0, 10.5, 6.0], "center": [9.75, 3.0]},
    ]

    tasks = _plan_entity_tasks(cells, asset_bbox=[0.0, 0.0, 11.0, 6.0], parallelism=2)
    flattened = [cell["space_code"] for task in tasks for cell in task["cells"]]

    assert sorted(flattened) == ["edge", "shared"]
    assert len(flattened) == len(set(flattened))


def test_plan_entity_tasks_balances_by_intersecting_pixel_estimate() -> None:
    asset_bbox = [0.0, 0.0, 20.0, 1.0]
    widths = [1.0, 1.0, 1.0, 4.0, 4.0, 4.0]
    cells = []
    west = 0.0
    for index, width in enumerate(widths):
        cells.append({
            "grid_type": "isea4h", "grid_level": 6, "space_code": str(index),
            "bbox": [west, 0.0, west + width, 1.0], "center": [west + width / 2.0, 0.5],
        })
        west += width

    tasks = _plan_entity_tasks(cells, asset_bbox=asset_bbox, parallelism=2)

    assert len(tasks) == 2
    assigned = [cell["space_code"] for task in tasks for cell in task["cells"]]
    assert sorted(assigned) == sorted(cell["space_code"] for cell in cells)
    assert len(assigned) == len(set(assigned))
    weights = sorted(task["estimated_pixels"] for task in tasks)
    assert weights[0] == pytest.approx(7.0)
    assert weights[1] == pytest.approx(8.0)


def test_plan_entity_tasks_uses_actual_pixel_counts_and_asset_dimensions() -> None:
    asset_bbox = [0.0, 0.0, 2.0, 2.0]
    explicit = [
        {"space_code": "a", "bbox": [0.0, 0.0, 1.0, 1.0], "center": [0.5, 0.5], "actual_pixels": 100.0},
        {"space_code": "b", "bbox": [1.0, 0.0, 2.0, 1.0], "center": [1.5, 0.5], "pixel_count": 25.0},
    ]
    explicit_tasks = _plan_entity_tasks(explicit, asset_bbox=asset_bbox, parallelism=2)
    assert sorted(task["estimated_pixels"] for task in explicit_tasks) == [25.0, 100.0]

    scaled = [
        {"space_code": "c", "bbox": [0.0, 0.0, 1.0, 1.0], "center": [0.5, 0.5]},
    ]
    scaled_tasks = _plan_entity_tasks(
        scaled, asset_bbox=asset_bbox, parallelism=1, asset={"width": 200, "height": 100},
    )
    assert scaled_tasks[0]["estimated_pixels"] == pytest.approx(5000.0)


def test_entity_payloads_group_same_source_bands_and_keep_unit_order(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_BANDS_PER_TASK", "2")
    asset = {
        "source_asset_id": "asset-1",
        "cog_uri": "s3://cube/source/scene.tif",
        "checksum": "a" * 64,
        "bbox": [100.0, 20.0, 101.0, 21.0],
        "time_start": "2026-01-01T00:00:00Z",
        "time_end": "2026-01-01T00:00:00Z",
    }

    def payload(band_code: str) -> dict[str, object]:
        return {
            "dataset": {
                "dataset_id": "dataset-1",
                "assets": [asset],
                "bands": [{"source_asset_id": "asset-1", "band_code": band_code}],
            },
            "task_id": "task-1",
            "output_version": "version-1",
            "grid_type": "isea4h",
            "requested_grid_level": 6,
            "cover_mode": "intersect",
            "max_cells_per_asset": 0,
            "time_granularity": "day",
            "max_observations": None,
            "ray_address": "ray-address",
        }

    groups = _group_entity_payloads([payload("B01"), payload("B02")])

    assert len(groups) == 1
    assert groups[0]["payload_indexes"] == [0, 1]
    assert [band["band_code"] for band in groups[0]["payload"]["dataset"]["bands"]] == ["B01", "B02"]
    assert groups[0]["payload"]["batch_group_unit_count"] == 2

    monkeypatch.setenv("CUBE_ENTITY_BANDS_PER_TASK", "1")
    duplicate_groups = _group_entity_payloads([payload("B01"), payload("B01"), payload("B02")])

    assert all(group["payload"]["dataset"]["bands"] for group in duplicate_groups)
    assert [group["payload_indexes"] for group in duplicate_groups] == [[0, 1], [2]]
    assert [
        [band["band_code"] for band in group["payload"]["dataset"]["bands"]]
        for group in duplicate_groups
    ] == [["B01"], ["B02"]]
    assert sorted(
        unit_index for group in duplicate_groups for unit_index in group["payload_indexes"]
    ) == [0, 1, 2]


def test_entity_task_options_pin_the_large_worker_group(entity_env) -> None:
    from cube_split.jobs.ray_logical_partition_job import _ray_partition_task_options

    entity_env["CUBE_ENTITY_NODE_RESOURCE"] = "cube_partition_worker_large"

    assert _entity_task_options(1) == {
        "num_cpus": 1,
        "resources": {"cube_partition_worker_large": 0.001, "cube_partition_worker": 1},
    }
    assert _ray_partition_task_options(1)["resources"] == {"cube_partition_worker": 1}

    entity_env["RAY_ACTOR_NODE_RESOURCE"] = "node:10.3.100.180"
    assert _entity_task_options(1)["resources"] == {
        "cube_partition_worker_large": 0.001,
        "cube_partition_worker": 1,
    }


def test_ray_wait_cancels_active_remote_task() -> None:
    ray = _FakeRay()

    with pytest.raises(PartitionCancelledError, match="Partition task cancelled"):
        _wait_for_ray_result(ray, "ray-ref", lambda: True)

    assert ray.cancelled == [("ray-ref", True)]


def test_entity_block_windows_cover_the_window_without_overlap() -> None:
    from rasterio.windows import Window

    window = Window(col_off=10, row_off=20, width=7, height=5)
    blocks = _entity_block_windows(window, 6)

    assert sum(int(block.width) * int(block.height) for block in blocks) == 7 * 5
    assert (int(blocks[0].col_off), int(blocks[0].row_off)) == (0, 0)
    covered = set()
    for block in blocks:
        for row in range(int(block.row_off), int(block.row_off + block.height)):
            for col in range(int(block.col_off), int(block.col_off + block.width)):
                assert (row, col) not in covered
                covered.add((row, col))
    assert len(covered) == 7 * 5


def test_streamed_entity_tile_matches_a_single_mask_read(tmp_path) -> None:
    import numpy as np
    import rasterio
    from rasterio.mask import geometry_window
    from rasterio.mask import mask as mask_read
    from rasterio.transform import from_bounds
    from rasterio.windows import Window, intersection

    source_path = tmp_path / "source.tif"
    transform = from_bounds(0.0, 0.0, 1.2, 0.9, 120, 90)
    pixels = (np.arange(120 * 90, dtype="uint16").reshape(90, 120) % 977)
    with rasterio.open(source_path, "w", driver="GTiff", width=120, height=90, count=1, dtype="uint16",
                       crs="EPSG:4326", transform=transform, nodata=0) as destination:
        destination.write(pixels, 1)
    geometry = {
        "type": "Polygon",
        "coordinates": [[[0.1, 0.1], [0.7, 0.12], [0.62, 0.8], [0.08, 0.6], [0.1, 0.1]]],
    }

    with rasterio.open(source_path) as source:
        expected, expected_transform = mask_read(source, [geometry], crop=True, indexes=[1])
        dest_window = intersection(
            geometry_window(source, [geometry]).round_offsets().round_lengths(),
            Window(0, 0, source.width, source.height),
        ).round_offsets().round_lengths()

    for block_pixels in (100_000, 37):
        with rasterio.open(source_path) as source:
            tile_path = entity_module._stream_entity_tile(
                source=source,
                geometry=geometry,
                dest_window=dest_window,
                source_band_index=1,
                profile=source.profile,
                path=tmp_path / f"tile-{block_pixels}.tif",
                block_pixels=block_pixels,
            )
        with rasterio.open(tile_path) as tile:
            assert (tile.width, tile.height) == (expected.shape[2], expected.shape[1])
            assert np.allclose(tile.transform, expected_transform)
            assert np.array_equal(tile.read(1), expected[0])


class _FakeObjectRef:
    def __init__(self, value):
        self.value = value


class _FakeRemote:
    def __init__(self, ray_obj):
        self._ray = ray_obj
        self.options_log: list[dict[str, object]] = []

    def options(self, **kwargs):
        self.options_log.append(kwargs)
        return self

    def remote(self, value):
        self._ray.active += 1
        self._ray.max_active = max(self._ray.max_active, self._ray.active)
        ref = _FakeObjectRef(value)
        self._ray.submitted.append((ref, value))
        return ref


class _FakeNodeAffinityStrategy:
    def __init__(self, *, node_id: str, soft: bool = False, _spill_on_unavailable: bool = False) -> None:
        self.node_id = node_id
        self.soft = soft
        self._spill_on_unavailable = _spill_on_unavailable


class _FakeSchedulerRay:
    def __init__(
        self,
        *,
        ready_order: str = "reverse",
        fail_get: bool = False,
        empty_wait: bool = False,
        nodes: list[dict] | None = None,
        cluster_resources: dict | None = None,
    ) -> None:
        self.ready_order = ready_order
        self.fail_get = fail_get
        self.empty_wait = empty_wait
        self.active = 0
        self.max_active = 0
        self.submitted: list[tuple[_FakeObjectRef, dict]] = []
        self.cancelled: list[_FakeObjectRef] = []
        self.wait_calls: list[tuple[list, int, object]] = []
        self.remote_handle = _FakeRemote(self)
        self._nodes = nodes
        self._cluster_resources = cluster_resources
        self.util = SimpleNamespace(
            scheduling_strategies=SimpleNamespace(
                NodeAffinitySchedulingStrategy=_FakeNodeAffinityStrategy,
            )
        )

    def remote(self, _function):
        return self.remote_handle

    def is_initialized(self) -> bool:
        return True

    def nodes(self):
        return self._nodes

    def cluster_resources(self):
        return self._cluster_resources

    def wait(self, refs, *, num_returns=1, timeout=None):
        refs = list(refs)
        self.wait_calls.append((refs, num_returns, timeout))
        if self.empty_wait:
            return [], refs
        chosen = refs[-1] if self.ready_order == "reverse" else refs[0]
        self.active -= 1
        return [chosen], [ref for ref in refs if ref is not chosen]

    def get(self, ref):
        if self.fail_get:
            raise RuntimeError("worker boom")
        value = ref.value
        cells = value.get("entity_cover_cells") or []
        return {
            "grid_cells": [{
                "output_id": f"cell:{cell.get('space_code')}",
                "grid_type": "isea4h", "grid_level": 6,
                "space_code": cell.get("space_code"), "topology_code": None,
            } for cell in cells],
            "tiles": [], "indexes": [],
            "timings": {"worker": {"scope": "raster_worker"}},
        }

    def cancel(self, ref, *, force: bool) -> None:
        self.cancelled.append(ref)


class _InitAwareSchedulerRay(_FakeSchedulerRay):
    """Model Ray Job drivers: capacity APIs only work after ray.init()."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self._initialized = False
        self.events: list[str] = []
        self.init_calls: list[dict[str, object]] = []

    def is_initialized(self) -> bool:
        return self._initialized

    def init(self, **kwargs) -> None:
        self.events.append("init")
        self.init_calls.append(kwargs)
        self._initialized = True

    def nodes(self):
        if not self._initialized:
            raise RuntimeError("Ray has not been started yet")
        self.events.append("nodes")
        return self._nodes

    def cluster_resources(self):
        if not self._initialized:
            raise RuntimeError("Ray has not been started yet")
        self.events.append("cluster_resources")
        return self._cluster_resources


def _scheduler_cells(prefix: str, count: int, *, west_start: float = 0.0) -> list[dict[str, object]]:
    cells = []
    for index in range(count):
        west = west_start + index * 0.5
        cells.append({
            "grid_type": "isea4h", "grid_level": 6,
            "space_code": f"{prefix}:{index:02d}",
            "bbox": [west, 20.0, west + 0.5, 20.5],
            "center": [west + 0.25, 20.25],
        })
    return cells


def _scheduler_payload(dataset_id: str, asset_bbox: list[float]) -> dict[str, object]:
    return {
        "dataset": {
            "dataset_id": dataset_id,
            "data_type": "optical",
            "assets": [{
                "source_asset_id": f"asset-{dataset_id}",
                "cog_uri": "s3://cube/source/scene.tif",
                "checksum": "a" * 64,
                "bbox": asset_bbox,
                "time_start": "2026-01-01T00:00:00Z",
            }],
            "bands": [{"source_asset_id": f"asset-{dataset_id}", "band_code": "B01"}],
        },
        "task_id": "task-1",
        "output_version": "version-1",
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": None,
        "ray_address": "ray-address",
    }


def _install_scheduler_ray(monkeypatch, ray_obj: _FakeSchedulerRay) -> None:
    monkeypatch.setitem(sys.modules, "ray", ray_obj)

    def fake_cover(*, asset_bbox, **_kwargs):
        west = asset_bbox[0]
        prefix = "a" if west < 2.0 else "b"
        if west < 2.0:
            return _scheduler_cells("a", 3, west_start=0.0)
        return _scheduler_cells("b", 3, west_start=2.0)

    monkeypatch.setattr(entity_module, "_entity_cover_cells", fake_cover)


def _multi_asset_payload(dataset_id: str, asset_count: int = 3) -> dict[str, object]:
    assets = []
    bands = []
    for index in range(asset_count):
        west = float(index) * 4.0
        asset_id = f"asset-{dataset_id}-{index}"
        assets.append({
            "source_asset_id": asset_id,
            "cog_uri": f"s3://cube/source/{asset_id}.tif",
            "checksum": "a" * 64,
            "bbox": [west, 20.0, west + 4.0, 21.0],
            "time_start": "2026-01-01T00:00:00Z",
        })
        bands.append({"source_asset_id": asset_id, "band_code": "B01"})
    return {
        "dataset": {
            "dataset_id": dataset_id,
            "data_type": "optical",
            "assets": assets,
            "bands": bands,
        },
        "task_id": "task-1",
        "output_version": "version-1",
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": None,
        "ray_address": "ray-address",
    }


def _pixel_asset_payload(dataset_id: str, *, width: int, height: int) -> dict[str, object]:
    payload = _multi_asset_payload(dataset_id, asset_count=1)
    payload["dataset"]["assets"][0]["attributes"] = {"width": width, "height": height}
    return payload


def _band_unit_payloads(dataset_id: str, band_count: int) -> list[dict]:
    asset_id = f"asset-{dataset_id}"
    asset = {
        "source_asset_id": asset_id,
        "cog_uri": f"s3://cube/source/{asset_id}.tif",
        "checksum": "a" * 64,
        "bbox": [0.0, 20.0, 4.0, 21.0],
        "time_start": "2026-01-01T00:00:00Z",
    }
    payloads: list[dict] = []
    for index in range(band_count):
        payloads.append({
            "dataset": {
                "dataset_id": dataset_id,
                "data_type": "optical",
                "assets": [dict(asset)],
                "bands": [{
                    "source_asset_id": asset_id,
                    "band_code": f"B{index + 1:02d}",
                }],
            },
            "task_id": "task-1",
            "output_version": "version-1",
            "grid_type": "isea4h",
            "requested_grid_level": 6,
            "cover_mode": "intersect",
            "max_cells_per_asset": 0,
            "time_granularity": "day",
            "max_observations": None,
            "ray_address": "ray-address",
        })
    return payloads


def _install_multi_asset_cover(monkeypatch) -> None:
    def fake_cover(*, asset_bbox, **_kwargs):
        index = int(round(float(asset_bbox[0]) / 4.0))
        return _scheduler_cells(f"m{index}", 8, west_start=float(asset_bbox[0]))

    monkeypatch.setattr(entity_module, "_entity_cover_cells", fake_cover)


def _cluster_nodes(cpu_per_node: float = 4.0, count: int = 3, **extra_resources: float) -> list[dict]:
    resources = {"CPU": cpu_per_node, **extra_resources}
    return [{"Alive": True, "Resources": dict(resources)} for _ in range(count)]


@pytest.mark.parametrize("parallelism", [1, 3, 4])
def test_entity_scheduler_uses_per_asset_granularity_and_cluster_budget(monkeypatch, parallelism) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", str(parallelism))
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)
    payload = _multi_asset_payload("multi", asset_count=3)

    outcomes = run_entity_dataset_jobs([payload], None)

    per_asset: dict[str, int] = {}
    for _ref, value in ray_obj.submitted:
        asset_id = value["dataset"]["assets"][0]["source_asset_id"]
        per_asset[asset_id] = per_asset.get(asset_id, 0) + 1
    assert sorted(per_asset.values()) == [parallelism, parallelism, parallelism]
    assert len(ray_obj.submitted) == 3 * parallelism
    expected_peak = min(3 * parallelism, 12)
    assert ray_obj.max_active == expected_peak
    result = outcomes[0]["result"]
    assert result["ray_parallelism"] == parallelism
    for timing in (result["timings"]["driver"], result["timings"]["batch_driver"]):
        attributes = timing["attributes"]
        assert attributes["ray_parallelism"] == parallelism
        assert attributes["max_in_flight"] == 12
        assert attributes["in_flight_budget"] == 12
        assert attributes["in_flight_peak"] == expected_peak


def test_entity_scheduler_single_asset_keeps_batch_budget(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)

    outcomes = run_entity_dataset_jobs([_multi_asset_payload("single", asset_count=1)], None)

    assert len(ray_obj.submitted) == 4
    assert ray_obj.max_active == 4
    timing = outcomes[0]["result"]["timings"]["driver"]
    assert timing["attributes"]["in_flight_budget"] == 12
    assert timing["attributes"]["in_flight_peak"] == 4


def _preferred_cidr_nodes() -> list[dict]:
    return [
        {
            "Alive": True, "NodeManagerAddress": "10.50.1.11", "NodeID": "node-a",
            "Resources": {"CPU": 3.0, "cube_partition_worker": 1.0},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.60.2.12", "NodeID": "node-b",
            "Resources": {"CPU": 1.0, "cube_partition_worker": 1.0},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.50.1.13", "NodeID": "no-resource",
            "Resources": {"CPU": 8.0},
        },
        {
            "Alive": False, "NodeManagerAddress": "10.50.1.14", "NodeID": "dead-near",
            "Resources": {"CPU": 8.0, "cube_partition_worker": 1.0},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.70.9.21", "NodeID": "far",
            "Resources": {"CPU": 8.0, "cube_partition_worker": 1.0},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.50.1.15", "NodeID": "",
            "Resources": {"CPU": 8.0, "cube_partition_worker": 1.0},
        },
    ]


@pytest.mark.parametrize("preferred", [None, "192.0.2.0/24", "not-a-cidr"])
def test_entity_scheduler_preferred_cidrs_disabled_or_unmatched_keep_original_scheduling(
    monkeypatch, preferred
) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("CUBE_WEB_RAY_WORKER_RESOURCE", raising=False)
    if preferred is None:
        monkeypatch.delenv("CUBE_ENTITY_PREFERRED_NODE_CIDRS", raising=False)
    else:
        monkeypatch.setenv("CUBE_ENTITY_PREFERRED_NODE_CIDRS", preferred)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_preferred_cidr_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)

    outcomes = run_entity_dataset_jobs([_multi_asset_payload("no-affinity", asset_count=1)], None)

    assert len(ray_obj.submitted) == 4
    assert ray_obj.max_active == 4
    assert all("scheduling_strategy" not in log for log in ray_obj.remote_handle.options_log)
    assert all(log.get("num_cpus") == 1 for log in ray_obj.remote_handle.options_log)
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["in_flight_peak"] == 4


def test_entity_scheduler_preferred_nodes_filter_resources_and_rotate_by_cpu(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_PREFERRED_NODE_CIDRS", "10.50.1.0/24, 10.60.2.0/24")
    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "cube_partition_worker")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("CUBE_WEB_RAY_WORKER_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_preferred_cidr_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)

    outcomes = run_entity_dataset_jobs([_multi_asset_payload("preferred", asset_count=1)], None)

    logs = ray_obj.remote_handle.options_log
    assert len(logs) == 4
    node_ids = [log["scheduling_strategy"].node_id for log in logs]
    assert node_ids.count("node-a") == 3
    assert node_ids.count("node-b") == 1
    assert set(node_ids) == {"node-a", "node-b"}
    assert all(log["scheduling_strategy"].soft is True for log in logs)
    for log in logs:
        assert log["num_cpus"] == 1
        assert set(log["resources"]) == {"cube_partition_worker"}
        assert log["resources"]["cube_partition_worker"] == pytest.approx(0.001)
    assert len(ray_obj.submitted) == 4
    assert ray_obj.max_active == 4
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["in_flight_peak"] == 4


def test_entity_scheduler_preferred_nodes_require_worker_container_resource(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_PREFERRED_NODE_CIDRS", "10.60.0.0/16")
    monkeypatch.setenv("CUBE_WEB_RAY_WORKER_RESOURCE", "cube_worker_slot")
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    nodes = [
        {
            "Alive": True, "NodeManagerAddress": "10.60.1.1", "NodeID": "enough-a",
            "Resources": {"CPU": 4.0, "cube_worker_slot": 1.0},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.60.1.2", "NodeID": "insufficient",
            "Resources": {"CPU": 4.0, "cube_worker_slot": 0.5},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.60.1.3", "NodeID": "missing",
            "Resources": {"CPU": 4.0},
        },
        {
            "Alive": True, "NodeManagerAddress": "10.60.1.4", "NodeID": "enough-b",
            "Resources": {"CPU": 4.0, "cube_worker_slot": 1.0},
        },
    ]
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=nodes)
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)
    payload = _multi_asset_payload("preferred-limit", asset_count=1)
    payload["worker_container_limit"] = 4

    outcomes = run_entity_dataset_jobs([payload], None)

    logs = ray_obj.remote_handle.options_log
    assert len(logs) == 4
    node_ids = [log["scheduling_strategy"].node_id for log in logs]
    assert set(node_ids) <= {"enough-a", "enough-b"}
    assert node_ids.count("enough-a") == 2
    assert node_ids.count("enough-b") == 2
    assert all(log["scheduling_strategy"].soft is True for log in logs)
    for log in logs:
        assert log["resources"]["cube_worker_slot"] == pytest.approx(1.0)
    assert len(ray_obj.submitted) == 4
    assert ray_obj.max_active == 4
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["in_flight_peak"] == 4


def test_entity_adaptive_subdivision_env_switch(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raising=False)
    assert entity_module._entity_adaptive_subdivision_enabled() is True
    for raw in ("0", "false", "OFF", "no"):
        monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raw)
        assert entity_module._entity_adaptive_subdivision_enabled() is False
    for raw in ("1", "true", "on"):
        monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raw)
        assert entity_module._entity_adaptive_subdivision_enabled() is True


def test_entity_adaptive_planning_parallelism_uses_budget_capacity_and_limits() -> None:
    assert entity_module._entity_adaptive_planning_parallelism(
        ray_parallelism=1, max_in_flight=12, stream_count=4, cpu_capacity=12.0, enabled=True,
    ) == 3
    assert entity_module._entity_adaptive_planning_parallelism(
        ray_parallelism=1, max_in_flight=12, stream_count=1, cpu_capacity=12.0, enabled=True,
    ) == 12
    assert entity_module._entity_adaptive_planning_parallelism(
        ray_parallelism=1, max_in_flight=12, stream_count=1, cpu_capacity=6.0, enabled=True,
    ) == 6
    assert entity_module._entity_adaptive_planning_parallelism(
        ray_parallelism=4, max_in_flight=3, stream_count=1, cpu_capacity=12.0, enabled=True,
    ) == 4
    assert entity_module._entity_adaptive_planning_parallelism(
        ray_parallelism=1, max_in_flight=12, stream_count=1, cpu_capacity=12.0, enabled=False,
    ) == 1


def test_plan_entity_tasks_adaptive_isolates_heavy_cells_merges_small_and_dedups() -> None:
    cells = [
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "heavy",
            "bbox": [0.0, 20.0, 2.0, 21.0], "center": [1.0, 20.5], "actual_pixels": 4_000_000.0,
        },
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "heavy",
            "bbox": [0.0, 20.0, 2.0, 21.0], "center": [1.0, 20.5], "actual_pixels": 4_000_000.0,
        },
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "medium",
            "bbox": [2.0, 20.0, 3.0, 21.0], "center": [2.5, 20.5], "actual_pixels": 1_200_000.0,
        },
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "small-a",
            "bbox": [3.0, 20.0, 3.5, 21.0], "center": [3.25, 20.5], "actual_pixels": 40_000.0,
        },
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "small-b",
            "bbox": [3.5, 20.0, 4.0, 21.0], "center": [3.75, 20.5], "actual_pixels": 30_000.0,
        },
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "small-c",
            "bbox": [4.0, 20.0, 4.5, 21.0], "center": [4.25, 20.5], "actual_pixels": 50_000.0,
        },
    ]

    tasks = _plan_entity_tasks(cells, asset_bbox=[0.0, 20.0, 5.0, 21.0], parallelism=3, adaptive=True)

    assert [task["estimated_pixels"] for task in tasks] == pytest.approx(
        [4_000_000.0, 1_200_000.0, 120_000.0]
    )
    assert [task["cell_count"] for task in tasks] == [1, 1, 3]
    assert tasks[0]["cells"][0]["space_code"] == "heavy"
    flattened = [cell["space_code"] for task in tasks for cell in task["cells"]]
    assert sorted(flattened) == ["heavy", "medium", "small-a", "small-b", "small-c"]
    assert len(flattened) == len(set(flattened))
    for task in tasks:
        for cell in task["cells"]:
            bbox = cell["bbox"]
            planning_bbox = task["planning_bbox"]
            assert planning_bbox[0] <= bbox[0] and planning_bbox[1] <= bbox[1]
            assert planning_bbox[2] >= bbox[2] and planning_bbox[3] >= bbox[3]


def test_plan_entity_tasks_adaptive_avoids_small_dataset_over_split() -> None:
    cells = [
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "a",
            "bbox": [0.0, 20.0, 1.0, 21.0], "center": [0.5, 20.5], "actual_pixels": 40_000.0,
        },
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": "b",
            "bbox": [1.0, 20.0, 2.0, 21.0], "center": [1.5, 20.5], "actual_pixels": 30_000.0,
        },
    ]

    tasks = _plan_entity_tasks(cells, asset_bbox=[0.0, 20.0, 2.0, 21.0], parallelism=4, adaptive=True)

    assert len(tasks) == 1
    assert tasks[0]["cell_count"] == 2
    assert tasks[0]["estimated_pixels"] == pytest.approx(70_000.0)


@pytest.mark.parametrize(
    ("nodes", "capacity", "expected_tasks", "expected_asset_parallelism"),
    [
        (_cluster_nodes(cpu_per_node=2.0, count=2), 4.0, 4, 4),
        (_cluster_nodes(cpu_per_node=4.0, count=3), 12.0, 8, 12),
    ],
)
def test_entity_scheduler_adaptive_subdivision_tracks_capacity_and_covers_cells(
    monkeypatch, nodes, capacity, expected_tasks, expected_asset_parallelism
) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.delenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=nodes)
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)

    outcomes = run_entity_dataset_jobs([_pixel_asset_payload("adaptive", width=4000, height=4000)], None)

    assert len(ray_obj.submitted) == expected_tasks
    assert ray_obj.max_active == expected_tasks
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["ray_cpu_capacity"] == capacity
    assert attributes["in_flight_budget"] == int(capacity)
    assert attributes["asset_parallelism"] == expected_asset_parallelism
    assert attributes["entity_planning_stream_count"] == 1
    assert attributes["entity_adaptive_subdivision"] is True
    submitted_cells = [
        cell["space_code"]
        for _ref, value in ray_obj.submitted
        for cell in value.get("entity_cover_cells") or []
    ]
    expected_cells = [cell["space_code"] for cell in _scheduler_cells("m0", 8, west_start=0.0)]
    assert sorted(submitted_cells) == sorted(expected_cells)
    assert len(submitted_cells) == len(set(submitted_cells))


@pytest.mark.parametrize(
    ("worker_container_limit", "env_limit", "expected_budget"),
    [(None, "3", 3), (2, None, 2)],
)
def test_entity_scheduler_adaptive_subdivision_respects_explicit_limits(
    monkeypatch, worker_container_limit, env_limit, expected_budget
) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.delenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    if env_limit is not None:
        monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", env_limit)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes(cpu_per_node=4.0, count=3))
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)
    payload = _pixel_asset_payload("adaptive-limit", width=4000, height=4000)
    if worker_container_limit is not None:
        payload["worker_container_limit"] = worker_container_limit

    outcomes = run_entity_dataset_jobs([payload], None)

    assert len(ray_obj.submitted) == expected_budget
    assert ray_obj.max_active == expected_budget
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["in_flight_budget"] == expected_budget
    assert attributes["asset_parallelism"] == expected_budget
    submitted_cells = [
        cell["space_code"]
        for _ref, value in ray_obj.submitted
        for cell in value.get("entity_cover_cells") or []
    ]
    assert sorted(submitted_cells) == sorted(
        cell["space_code"] for cell in _scheduler_cells("m0", 8, west_start=0.0)
    )
    assert len(submitted_cells) == len(set(submitted_cells))


def test_entity_scheduler_adaptive_subdivision_can_be_disabled(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes(cpu_per_node=4.0, count=3))
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)

    outcomes = run_entity_dataset_jobs([_pixel_asset_payload("adaptive-off", width=4000, height=4000)], None)

    assert len(ray_obj.submitted) == 1
    assert ray_obj.max_active == 1
    assert len(ray_obj.submitted[0][1]["entity_cover_cells"]) == 8
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["entity_adaptive_subdivision"] is False
    assert attributes["asset_parallelism"] == 1


def test_entity_scheduler_adaptive_subdivision_avoids_small_dataset_over_split(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.delenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes(cpu_per_node=4.0, count=3))
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)

    outcomes = run_entity_dataset_jobs([_pixel_asset_payload("adaptive-small", width=100, height=100)], None)

    assert len(ray_obj.submitted) == 1
    assert len(ray_obj.submitted[0][1]["entity_cover_cells"]) == 8
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["entity_adaptive_subdivision"] is True


def test_entity_scheduler_adaptive_subdivision_fills_budget_across_band_groups(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.delenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_BANDS_PER_TASK", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes(cpu_per_node=4.0, count=3))
    _install_scheduler_ray(monkeypatch, ray_obj)
    payloads = _band_unit_payloads("bands-adaptive", 4)
    for payload in payloads:
        payload["dataset"]["assets"][0]["attributes"] = {"width": 4000, "height": 4000}

    outcomes = run_entity_dataset_jobs(payloads, None)

    assert len(ray_obj.submitted) == 12
    assert ray_obj.max_active == 12
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["entity_planning_stream_count"] == 4
    assert attributes["asset_parallelism"] == 3
    assert attributes["in_flight_peak"] == 12
    submitted_pairs = [
        (str(value["dataset"]["bands"][0]["band_code"]), str(cell["space_code"]))
        for _ref, value in ray_obj.submitted
        for cell in value.get("entity_cover_cells") or []
    ]
    assert len(submitted_pairs) == 12
    assert len(set(submitted_pairs)) == 12


def test_entity_scheduler_queries_capacity_after_ray_init_and_parallelizes_band_tasks(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.delenv("CUBE_ENTITY_BANDS_PER_TASK", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "cube_partition_worker")
    nodes = [
        {"Alive": True, "State": "ALIVE", "Resources": {"CPU": 4.0, "cube_partition_worker": 1.0}},
        {"Alive": True, "State": "ALIVE", "Resources": {"CPU": 4.0, "cube_partition_worker": 1.0}},
        {"Alive": True, "State": "ALIVE", "Resources": {"CPU": 4.0, "cube_partition_worker": 1.0}},
        {"Alive": True, "State": "ALIVE", "Resources": {"CPU": 2.0}},
    ]
    ray_obj = _InitAwareSchedulerRay(ready_order="forward", nodes=nodes)
    _install_scheduler_ray(monkeypatch, ray_obj)

    outcomes = run_entity_dataset_jobs(_band_unit_payloads("bands", 4), None)

    assert ray_obj.init_calls
    assert ray_obj.init_calls[0]["address"] == "ray-address"
    assert ray_obj.events[:2] == ["init", "nodes"]
    assert len(ray_obj.submitted) == 4
    assert ray_obj.max_active == 4
    attributes = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attributes["ray_cpu_capacity"] == 12.0
    assert attributes["max_in_flight"] == 12
    assert attributes["in_flight_budget"] == 12
    assert attributes["in_flight_peak"] == 4
    assert attributes["entity_unit_count"] == 4
    assert attributes["entity_group_count"] == 4
    assert attributes["ray_parallelism"] == 1


def test_entity_cpu_capacity_requires_initialized_ray_and_ignores_inactive_nodes(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _InitAwareSchedulerRay(
        nodes=[
            {"Alive": True, "State": "ALIVE", "Resources": {"CPU": 4.0}},
            {"Alive": False, "State": "ALIVE", "Resources": {"CPU": 8.0}},
            {"Alive": True, "State": "DEAD", "Resources": {"CPU": 8.0}},
        ],
        cluster_resources={"CPU": 32.0},
    )

    assert entity_module._ray_entity_cpu_capacity(ray_obj) is None
    ray_obj.init(address="ray-address")
    assert entity_module._ray_entity_cpu_capacity(ray_obj) == 4.0


def test_entity_scheduler_falls_back_to_parallelism_without_capacity(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "3")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_NODE_RESOURCE", raising=False)
    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    ray_obj = _InitAwareSchedulerRay(ready_order="forward", nodes=[], cluster_resources=None)
    _install_scheduler_ray(monkeypatch, ray_obj)

    outcomes = run_entity_dataset_jobs([_scheduler_payload("fallback", [0.0, 20.0, 2.0, 21.0])], None)

    assert ray_obj.events[:2] == ["init", "nodes"]
    assert len(ray_obj.submitted) == 3
    assert ray_obj.max_active == 3
    attributes = outcomes[0]["result"]["timings"]["driver"]["attributes"]
    assert attributes["ray_cpu_capacity"] is None
    assert attributes["in_flight_budget"] == 3
    assert attributes["in_flight_peak"] == 3


@pytest.mark.parametrize(
    ("worker_container_limit", "env_limit", "expected_budget"),
    [(2, None, 2), (None, "5", 5), (2, "5", 2), (None, None, 12)],
)
def test_entity_scheduler_post_init_capacity_respects_limits(
    monkeypatch, worker_container_limit, env_limit, expected_budget
) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    if env_limit is not None:
        monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", env_limit)
    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "cube_partition_worker")
    ray_obj = _InitAwareSchedulerRay(
        ready_order="forward",
        nodes=_cluster_nodes(cube_per_node=4.0, count=3, cube_partition_worker=1.0),
    )
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)
    payload = _multi_asset_payload("limited", asset_count=3)
    if worker_container_limit is not None:
        payload["worker_container_limit"] = worker_container_limit

    outcomes = run_entity_dataset_jobs([payload], None)

    assert ray_obj.events[:2] == ["init", "nodes"]
    assert len(ray_obj.submitted) == 12
    assert ray_obj.max_active == expected_budget
    attributes = outcomes[0]["result"]["timings"]["driver"]["attributes"]
    assert attributes["ray_cpu_capacity"] == 12.0
    assert attributes["max_in_flight"] == expected_budget
    assert attributes["in_flight_budget"] == expected_budget
    assert attributes["in_flight_peak"] == expected_budget


def test_entity_cpu_capacity_respects_node_resource_and_cluster_fallback(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "cube_partition_worker_large")
    nodes = [
        {"Alive": True, "Resources": {"CPU": 4.0, "cube_partition_worker_large": 1.0}},
        {"Alive": True, "Resources": {"CPU": 4.0}},
        {"Alive": True, "Resources": {"CPU": 4.0, "cube_partition_worker_large": 1.0}},
    ]
    ray_obj = _FakeSchedulerRay(nodes=nodes)
    assert entity_module._ray_entity_cpu_capacity(ray_obj) == 8.0
    assert entity_module._entity_max_in_flight(None, ray=ray_obj, parallelism=4) == 8

    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "")
    monkeypatch.setenv("RAY_ACTOR_NODE_RESOURCE", "cube_partition_worker_large")
    assert entity_module._ray_entity_cpu_capacity(ray_obj) == 8.0

    monkeypatch.delenv("RAY_ACTOR_NODE_RESOURCE", raising=False)
    assert entity_module._ray_entity_cpu_capacity(ray_obj) == 12.0

    cluster_only = _FakeSchedulerRay(nodes=[], cluster_resources={"CPU": 10.0})
    assert entity_module._ray_entity_cpu_capacity(cluster_only) == 10.0
    assert entity_module._entity_max_in_flight(None, ray=cluster_only, parallelism=4) == 10

    no_capacity_ray = _FakeSchedulerRay()
    assert entity_module._ray_entity_cpu_capacity(no_capacity_ray) is None
    assert entity_module._entity_max_in_flight(None, ray=no_capacity_ray, parallelism=4) == 4


@pytest.mark.parametrize(('probe', 'initial_window'), [('0', 1), ('1', 2)])
def test_entity_scheduler_refreshes_while_waiting_and_dispatches_to_added_slots(monkeypatch, probe, initial_window) -> None:
    monkeypatch.setenv('CUBE_ENTITY_AUTOSCALE_PROBE', probe)
    from cube_split.jobs.ray_capacity import RayCapacity, RayCapacityPoll

    now = [0.0]
    monkeypatch.setenv("CUBE_ENTITY_CAPACITY_REFRESH_SECONDS", "1")
    monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", "3")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setattr(
        entity_module, "RayCapacityPoll",
        lambda read, **kwargs: RayCapacityPoll(read, clock=lambda: now[0], **kwargs),
    )
    monkeypatch.setattr(
        entity_module, "read_ray_capacity",
        lambda _ray, _options: RayCapacity(8, 8, 8, 8, 0) if now[0] else RayCapacity(1, 0, 1, 0, 1),
    )

    class GrowingRay(_FakeSchedulerRay):
        def wait(self, refs, *, num_returns=1, timeout=None):
            if not now[0]:
                assert self.active == initial_window
                now[0] = 1.0
                return [], list(refs)
            return super().wait(refs, num_returns=num_returns, timeout=timeout)

    ray = GrowingRay()
    monkeypatch.setitem(sys.modules, "ray", ray)
    _install_multi_asset_cover(monkeypatch)
    outcomes = run_entity_dataset_jobs([_multi_asset_payload("growing", asset_count=1)], None)
    attrs = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert ray.max_active == 3
    assert attrs["ray_eligible_slots_total"] == 8
    assert attrs["ray_capacity_refreshes"] == 2
    assert attrs["in_flight_peak"] == 3


def test_entity_dynamic_locality_spills_and_drops_hints_when_slots_are_used(monkeypatch):
    from cube_split.jobs.ray_capacity import RayCapacity, RayCapacityNode

    monkeypatch.setenv("CUBE_ENTITY_CAPACITY_REFRESH_SECONDS", "1")
    monkeypatch.setenv("CUBE_ENTITY_ELASTIC_LOCALITY", "1")
    monkeypatch.setenv("CUBE_ENTITY_PREFERRED_NODE_CIDRS", "192.0.2.0/24")
    monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", "3")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setattr(
        entity_module, "read_ray_capacity",
        lambda _ray, _options: RayCapacity(3, 2, 3, 2, 0, (
            RayCapacityNode("near", "192.0.2.1", 1, 1),
            RayCapacityNode("new", "198.51.100.1", 1, 1),
            RayCapacityNode("busy", "198.51.100.2", 1, 0),
        )),
    )
    ray = _FakeSchedulerRay()
    monkeypatch.setitem(sys.modules, "ray", ray)
    _install_multi_asset_cover(monkeypatch)
    outcomes = run_entity_dataset_jobs([_multi_asset_payload("dynamic-locality", asset_count=1)], None)
    hints = [options.get("scheduling_strategy") for options in ray.remote_handle.options_log]
    assert [hint.node_id if hint else None for hint in hints[:3]] == ["near", "new", None]
    assert all(hint.soft and hint._spill_on_unavailable for hint in hints if hint)
    attrs = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert attrs["in_flight_peak"] == 3


def test_dynamic_locality_uses_installed_ray_spill_flag_and_fails_open_to_default():
    from ray.util import scheduling_strategies

    node = "ab" * 28
    current = SimpleNamespace(util=SimpleNamespace(scheduling_strategies=scheduling_strategies))
    dynamic = entity_module._entity_node_affinity_strategy(current, node, spill_if_busy=True)
    legacy = entity_module._entity_node_affinity_strategy(current, node)
    assert dynamic.soft and dynamic._spill_on_unavailable
    assert legacy.soft and not legacy._spill_on_unavailable

    class EarlierRayStrategy:
        def __init__(self, *, node_id, soft):
            self.node_id = node_id
            self.soft = soft

    old = SimpleNamespace(util=SimpleNamespace(
        scheduling_strategies=SimpleNamespace(NodeAffinitySchedulingStrategy=EarlierRayStrategy)
    ))
    assert entity_module._entity_node_affinity_strategy(old, node, spill_if_busy=True) is None
    assert entity_module._entity_node_affinity_strategy(old, node).soft


def test_entity_scheduler_obeys_hard_cap_and_explicit_limits(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    huge = _FakeSchedulerRay(nodes=_cluster_nodes(cpu_per_node=1000.0, count=2))
    assert entity_module._entity_max_in_flight(None, ray=huge, parallelism=4) == entity_module.DEFAULT_ENTITY_MAX_IN_FLIGHT_CAP
    assert entity_module._entity_max_in_flight(None, ray=huge, parallelism=4) == 64
    assert entity_module._entity_max_in_flight(2, ray=huge, parallelism=4) == 2

    monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", "5")
    cluster = _FakeSchedulerRay(nodes=_cluster_nodes())
    assert entity_module._entity_max_in_flight(None, ray=cluster, parallelism=4) == 5
    assert entity_module._entity_max_in_flight(2, ray=cluster, parallelism=4) == 2


@pytest.mark.parametrize(
    ("worker_container_limit", "env_limit", "expected_budget"),
    [(2, None, 2), (None, "5", 5), (2, "5", 2), (20, None, 12)],
)
def test_entity_scheduler_strict_global_in_flight_limits(
    monkeypatch, worker_container_limit, env_limit, expected_budget
) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    if env_limit is not None:
        monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", env_limit)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)
    payload = _multi_asset_payload("limited", asset_count=3)
    if worker_container_limit is not None:
        payload["worker_container_limit"] = worker_container_limit

    outcomes = run_entity_dataset_jobs([payload], None)

    assert len(ray_obj.submitted) == 12
    assert ray_obj.max_active == expected_budget
    attributes = outcomes[0]["result"]["timings"]["driver"]["attributes"]
    assert attributes["in_flight_budget"] == expected_budget
    assert attributes["in_flight_peak"] == expected_budget


def test_entity_scheduler_cancels_all_tasks_at_cluster_budget(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    ray_obj = _FakeSchedulerRay(empty_wait=True, nodes=_cluster_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_multi_asset_cover(monkeypatch)
    payload = _multi_asset_payload("cancel", asset_count=3)

    with pytest.raises(PartitionCancelledError, match="Partition task cancelled"):
        run_entity_dataset_jobs([payload], None, lambda: bool(ray_obj.wait_calls))

    assert len(ray_obj.submitted) == 12
    assert len(ray_obj.cancelled) == 12


def test_entity_scheduler_checks_cancellation_before_planning(monkeypatch) -> None:
    payload = _scheduler_payload("dataset", [0.0, 20.0, 2.0, 21.0])
    ray_obj = _FakeSchedulerRay()
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    planning_calls: list[object] = []

    def fake_cover(*, asset_bbox, **_kwargs):
        planning_calls.append(asset_bbox)
        return _scheduler_cells("a", 3)

    monkeypatch.setattr(entity_module, "_entity_cover_cells", fake_cover)

    with pytest.raises(PartitionCancelledError, match="Partition task cancelled"):
        run_entity_dataset_jobs([payload], None, lambda: True)

    assert planning_calls == []
    assert ray_obj.submitted == []
    assert ray_obj.cancelled == []


def test_entity_scheduler_plans_next_group_only_after_in_flight_slot_frees(monkeypatch) -> None:
    payloads = [
        _scheduler_payload("first", [0.0, 20.0, 2.0, 21.0]),
        _scheduler_payload("second", [2.0, 20.0, 4.0, 21.0]),
    ]
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "1")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    planning_calls: list[float] = []
    snapshot: list[int] = []

    class _LazyRay(_FakeSchedulerRay):
        def get(self, ref):
            snapshot.append(len(planning_calls))
            return super().get(ref)

    ray_obj = _LazyRay(ready_order="forward")
    monkeypatch.setitem(sys.modules, "ray", ray_obj)

    def fake_cover(*, asset_bbox, **_kwargs):
        planning_calls.append(asset_bbox[0])
        if asset_bbox[0] < 2.0:
            return _scheduler_cells("a", 3, west_start=0.0)
        return _scheduler_cells("b", 3, west_start=2.0)

    monkeypatch.setattr(entity_module, "_entity_cover_cells", fake_cover)

    outcomes = run_entity_dataset_jobs(payloads, None)

    assert snapshot == [1, 2]
    assert [outcome["result"]["dataset_id"] for outcome in outcomes] == ["first", "second"]


def test_entity_scheduler_bounds_in_flight_and_merges_out_of_order(monkeypatch) -> None:
    payloads = [
        _scheduler_payload("first", [0.0, 20.0, 2.0, 21.0]),
        _scheduler_payload("second", [2.0, 20.0, 4.0, 21.0]),
    ]
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "3")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)

    forward_ray = _FakeSchedulerRay(ready_order="forward")
    _install_scheduler_ray(monkeypatch, forward_ray)
    forward = run_entity_dataset_jobs(payloads, None)

    reverse_ray = _FakeSchedulerRay(ready_order="reverse")
    _install_scheduler_ray(monkeypatch, reverse_ray)
    reverse = run_entity_dataset_jobs(payloads, None)

    assert forward_ray.max_active <= 3
    assert reverse_ray.max_active <= 3
    assert forward_ray.max_active >= 2
    submitted_codes = [
        cell["space_code"]
        for _ref, value in reverse_ray.submitted
        for cell in value.get("entity_cover_cells") or []
    ]
    all_cells = _scheduler_cells("a", 3, west_start=0.0) + _scheduler_cells("b", 3, west_start=2.0)
    assert sorted(submitted_codes) == sorted(cell["space_code"] for cell in all_cells)
    assert len(submitted_codes) == len(set(submitted_codes))
    assert [outcome["result"]["dataset_id"] for outcome in forward] == ["first", "second"]
    assert [outcome["result"]["grid_cells"] for outcome in forward] == [outcome["result"]["grid_cells"] for outcome in reverse]
    assert {row["space_code"] for row in forward[0]["result"]["grid_cells"]} == {"a:00", "a:01", "a:02"}
    assert {row["space_code"] for row in forward[1]["result"]["grid_cells"]} == {"b:00", "b:01", "b:02"}


def test_entity_scheduler_polls_timeout_and_cancels_incremental(monkeypatch) -> None:
    payload = _scheduler_payload("dataset", [0.0, 20.0, 2.0, 21.0])
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "2")
    ray_obj = _FakeSchedulerRay(empty_wait=True)
    _install_scheduler_ray(monkeypatch, ray_obj)

    with pytest.raises(PartitionCancelledError, match="Partition task cancelled"):
        run_entity_dataset_jobs([payload], None, lambda: bool(ray_obj.wait_calls))

    assert ray_obj.wait_calls
    assert ray_obj.wait_calls[0][2] is not None and ray_obj.wait_calls[0][2] > 0
    assert ray_obj.cancelled
    assert len(ray_obj.cancelled) == len(ray_obj.submitted)


def test_entity_scheduler_cancels_in_flight_task_when_later_asset_planning_fails(monkeypatch) -> None:
    payload = _scheduler_payload("dataset", [0.0, 20.0, 2.0, 21.0])
    payload["dataset"]["assets"].append({
        "source_asset_id": "asset-broken",
        "cog_uri": "s3://cube/source/broken.tif",
        "checksum": "b" * 64,
        "time_start": "2026-01-01T00:00:00Z",
    })
    payload["dataset"]["bands"].append({"source_asset_id": "asset-broken", "band_code": "B02"})
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "2")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward")
    _install_scheduler_ray(monkeypatch, ray_obj)
    monkeypatch.setattr(
        entity_module,
        "_entity_cover_cells",
        lambda *, asset_bbox, **_kwargs: _scheduler_cells("a", 1, west_start=0.0),
    )

    outcomes = run_entity_dataset_jobs([payload], None)

    assert len(outcomes) == 1 and "bbox" in outcomes[0]["error"]
    assert len(ray_obj.submitted) == 1
    assert len(ray_obj.cancelled) == 1


def test_entity_scheduler_cancels_remaining_tasks_of_failed_group(monkeypatch) -> None:
    payload = _scheduler_payload("dataset", [0.0, 20.0, 2.0, 21.0])
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "2")
    ray_obj = _FakeSchedulerRay(ready_order="reverse", fail_get=True)
    _install_scheduler_ray(monkeypatch, ray_obj)

    outcomes = run_entity_dataset_jobs([payload], None)

    assert outcomes == [{"error": "worker boom"}]
    assert len(ray_obj.submitted) == 2
    assert len(ray_obj.cancelled) == 1


def test_entity_scheduler_cancels_pending_refs_when_wait_raises(monkeypatch) -> None:
    payload = _scheduler_payload("dataset", [0.0, 20.0, 2.0, 21.0])
    payload["worker_container_limit"] = 2
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "2")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)

    class _RaisingWaitRay(_FakeSchedulerRay):
        def wait(self, refs, *, num_returns=1, timeout=None):
            raise RuntimeError("ray wait failed")

    ray_obj = _RaisingWaitRay()
    _install_scheduler_ray(monkeypatch, ray_obj)

    with pytest.raises(RuntimeError, match="ray wait failed"):
        run_entity_dataset_jobs([payload], None)

    assert len(ray_obj.cancelled) == len(ray_obj.submitted)


class _MissingMinioObject(Exception):
    code = "NoSuchKey"


class _EntityWorkerSDK:
    def __init__(self) -> None:
        self.st_calls: list[tuple[object, datetime, str]] = []

    def generate_st_code(self, *, address, timestamp, time_granularity):
        self.st_calls.append((address, timestamp, time_granularity))
        time_code = timestamp.astimezone(UTC).strftime("%Y%m%d%H%M%S")
        return SimpleNamespace(
            st_code=f"st:{address.grid_type}:{address.grid_level}:{address.space_code}:{time_code}"
        )


def _write_entity_source(path, band_count: int) -> None:
    import numpy as np
    import rasterio
    from rasterio.transform import from_bounds

    pixels = np.arange(8 * 8 * band_count, dtype="uint16").reshape(band_count, 8, 8) % 512
    with rasterio.open(
        path, "w", driver="GTiff", width=8, height=8, count=band_count, dtype="uint16",
        crs="EPSG:4326", transform=from_bounds(0.0, 0.0, 1.0, 1.0, 8, 8), nodata=0,
    ) as destination:
        destination.write(pixels)


def _run_entity_worker(
    monkeypatch,
    tmp_path,
    *,
    band_count: int = 1,
    time_start: str = "2026-07-21T07:15:25+08:00",
    cell_levels: tuple[int, ...] = (5,),
    requested_level: int = 6,
):
    source_path = tmp_path / f"source-{band_count}-{len(cell_levels)}.tif"
    _write_entity_source(source_path, band_count)
    digest, size = _sha256_file(source_path)
    geometry = {
        "type": "Polygon",
        "coordinates": [[[0.1, 0.1], [0.9, 0.1], [0.9, 0.9], [0.1, 0.9], [0.1, 0.1]]],
    }
    cells = [
        {
            "grid_type": "isea4h", "grid_level": level, "space_code": f"cell-{index:02d}",
            "topology_code": None, "bbox": [0.0, 0.0, 1.0, 1.0],
            "center": [0.5, 0.5], "geometry": geometry,
        }
        for index, level in enumerate(cell_levels)
    ]
    bands = [
        {
            "source_asset_id": "asset-w", "band_code": f"B{index + 1:02d}",
            "attributes": {"band_unit_id": f"unit-{index + 1}", "source_band_index": index + 1},
        }
        for index in range(band_count)
    ]
    payload = {
        "dataset": {
            "dataset_id": "dataset-worker",
            "data_type": "optical",
            "assets": [{
                "source_asset_id": "asset-w", "cog_uri": "s3://cube/source/source.tif",
                "checksum": digest, "bbox": [0.0, 0.0, 1.0, 1.0], "time_start": time_start,
            }],
            "bands": bands,
        },
        "task_id": "task-1",
        "output_version": "version-1",
        "grid_type": "isea4h",
        "requested_grid_level": requested_level,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": None,
        "ray_address": "ray-address",
        "entity_cover_cells": cells,
        "entity_upload_workers": 1,
        "entity_minio_parallel_uploads": 1,
    }
    sdk = _EntityWorkerSDK()
    encoded_bands: list[int] = []
    parsed_values: list[datetime] = []
    minio_clients: list[object] = []

    class _RecordingMinio:
        def __init__(self, *_args, **_kwargs) -> None:
            self.puts: list[tuple[str, str, bytes, dict]] = []
            minio_clients.append(self)

        def stat_object(self, bucket, key):
            raise _MissingMinioObject(key)

        def put_object(self, bucket, key, data, length, **kwargs):
            self.puts.append((bucket, key, data.getvalue(), kwargs))

    def fake_cache_source_cog(_uri, _cache_dir, _client, _bucket, *, metrics=None):
        if metrics is not None:
            metrics["cache_hit"] = True
            metrics["download_elapsed_sec"] = 0.0
        return source_path

    def fake_encode(**kwargs):
        encoded_bands.append(int(kwargs["source_band_index"]))
        return f"tile-band-{kwargs['source_band_index']}".encode()

    original_parse = entity_module._parse_utc_timestamp

    def spy_parse(value: str) -> datetime:
        parsed = original_parse(value)
        parsed_values.append(parsed)
        return parsed

    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", lambda: sdk)
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(
            endpoint="localhost:9000", access_key="key", secret_key="secret", bucket="cube", secure=False,
        ),
    )
    monkeypatch.setattr("minio.Minio", _RecordingMinio)
    monkeypatch.setattr("cube_split.jobs.ray_partition_core.cache_source_cog", fake_cache_source_cog)
    monkeypatch.setattr(entity_module, "_sha256_file_cached", lambda _path: (digest, size, False))
    monkeypatch.setattr(entity_module, "_encode_entity_tile", fake_encode)
    monkeypatch.setattr(entity_module, "_parse_utc_timestamp", spy_parse)

    result = entity_module._execute_raster_dataset(payload)
    return result, sdk, encoded_bands, parsed_values, minio_clients[0].puts


@pytest.mark.parametrize("band_count", [1, 2])
def test_entity_worker_single_and_multi_band_reuse_time_and_real_st_level(
    monkeypatch, tmp_path, band_count
) -> None:
    result, sdk, encoded_bands, parsed_values, puts = _run_entity_worker(
        monkeypatch,
        tmp_path,
        band_count=band_count,
        time_start="2026-07-21T07:15:25+08:00",
        cell_levels=(5, 7),
        requested_level=6,
    )

    expected_timestamp = datetime(2026, 7, 20, 23, 15, 25, tzinfo=UTC)
    assert parsed_values == [expected_timestamp]
    assert [(call[0].space_code, call[0].grid_level) for call in sdk.st_calls] == [
        ("cell-00", 5), ("cell-01", 7),
    ]
    for _address, timestamp, granularity in sdk.st_calls:
        assert timestamp is parsed_values[0]
        assert timestamp.tzinfo is UTC
        assert granularity == "day"
    assert sorted(encoded_bands) == [
        band_index for band_index in range(1, band_count + 1) for _ in range(2)
    ]
    assert len(puts) == 2 * band_count
    assert len(result["tiles"]) == 2 * band_count
    assert len(result["indexes"]) == 2 * band_count
    for row in result["tiles"]:
        assert row["tile_kind"] == "entity_file"
        assert row["time_bucket"] == "20260720"
    for row in result["indexes"]:
        assert row["acquisition_time"] == "2026-07-21T07:15:25+08:00"
        assert row["time_bucket"] == "20260720"
        assert row["st_code"] == f"st:isea4h:{row['grid_level']}:{row['space_code']}:20260720231525"
        assert row["tile_output_id"] is not None
    assert {row["grid_level"] for row in result["indexes"]} == {5, 7}
    assert result["timings"]["worker"]["scope"] == "raster_worker"
    assert result["timings"]["worker"]["attributes"]["partition_method"] == "entity"


def test_entity_worker_naive_acquisition_time_is_utc_not_machine_local(monkeypatch, tmp_path) -> None:
    result, sdk, _encoded_bands, parsed_values, _puts = _run_entity_worker(
        monkeypatch,
        tmp_path,
        band_count=1,
        time_start="2026-07-21T01:30:00",
        cell_levels=(6,),
    )

    assert parsed_values == [datetime(2026, 7, 21, 1, 30, tzinfo=UTC)]
    assert sdk.st_calls[0][1] == datetime(2026, 7, 21, 1, 30, tzinfo=UTC)
    assert sdk.st_calls[0][1].tzinfo is UTC
    assert result["tiles"][0]["time_bucket"] == "20260721"
    index = result["indexes"][0]
    assert index["acquisition_time"] == "2026-07-21T01:30:00"
    assert index["time_bucket"] == "20260721"

def _run_timed_entity_worker(monkeypatch, tmp_path, *, stream: bool):
    source_path = tmp_path / f"timed-source-{stream}.tif"
    _write_entity_source(source_path, 2)
    source_bytes = source_path.read_bytes()
    digest = hash_sha256(source_bytes).hexdigest()
    size = len(source_bytes)
    geometry = {
        "type": "Polygon",
        "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]],
    }
    cells = [
        {
            "grid_type": "isea4h", "grid_level": 6, "space_code": f"cell-{index:02d}",
            "topology_code": None, "bbox": [0.0, 0.0, 1.0, 1.0],
            "center": [0.5, 0.5], "geometry": geometry,
        }
        for index in range(2)
    ]
    bands = [
        {
            "source_asset_id": "asset-w", "band_code": f"B{index + 1:02d}",
            "attributes": {"band_unit_id": f"unit-{index + 1}", "source_band_index": index + 1},
        }
        for index in range(2)
    ]
    payload = {
        "dataset": {
            "dataset_id": "dataset-timed",
            "data_type": "optical",
            "assets": [{
                "source_asset_id": "asset-w", "cog_uri": "s3://cube/source/source.tif",
                "checksum": digest, "bbox": [0.0, 0.0, 1.0, 1.0],
                "time_start": "2026-07-21T07:15:25+08:00",
            }],
            "bands": bands,
        },
        "task_id": "task-timed",
        "output_version": "version-1",
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": None,
        "ray_address": "ray-address",
        "entity_cover_cells": cells,
        "entity_upload_workers": 1,
        "entity_minio_parallel_uploads": 1,
    }
    monkeypatch.setenv("CUBE_ENTITY_READ_BLOCK_PIXELS", "4" if stream else "100000")
    monkeypatch.setenv("CUBE_ENTITY_TILE_TMP_DIR", str(tmp_path / "entity_tiles"))
    monkeypatch.setenv("CUBE_SOURCE_CACHE_DIR", str(tmp_path / "cache"))

    stored: dict[str, bytes] = {}
    excluded_events: list[tuple[str, datetime]] = []
    included_events: list[tuple[str, datetime]] = []
    excluded_sleep = 0.004
    included_sleep = 0.005

    def sleep_event(target, label: str, seconds: float) -> None:
        started = datetime.now(UTC)
        time.sleep(seconds)
        finished = datetime.now(UTC)
        target.append((label, started + (finished - started) / 2))

    class _TimedMinio:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def stat_object(self, _bucket, key):
            sleep_event(excluded_events, "stat", excluded_sleep)
            raise _MissingMinioObject(key)

        def put_object(self, bucket, key, data, _length, **_kwargs):
            sleep_event(excluded_events, "upload", excluded_sleep)
            stored[f"s3://{bucket}/{key}"] = data.getvalue()

        def fput_object(self, bucket, key, path, **_kwargs):
            sleep_event(excluded_events, "upload", excluded_sleep)
            stored[f"s3://{bucket}/{key}"] = Path(path).read_bytes()

    def fake_cache_source_cog(_uri, _cache_dir, _client, _bucket, *, metrics=None):
        if metrics is not None:
            metrics["cache_hit"] = True
            metrics["download_elapsed_sec"] = 0.0
        sleep_event(excluded_events, "source_cache", excluded_sleep)
        return source_path

    def fake_sha256_file_cached(_path):
        sleep_event(excluded_events, "source_checksum", excluded_sleep)
        return digest, size, False

    original_sha256_file = entity_module._sha256_file

    def slow_sha256_file(path):
        sleep_event(excluded_events, "tile_checksum", excluded_sleep)
        return original_sha256_file(path)

    original_sha256 = entity_module.sha256

    def slow_sha256(data=b""):
        if isinstance(data, (bytes, bytearray)) and bytes(data[:4]) in (b"II*\x00", b"MM\x00*"):
            sleep_event(excluded_events, "tile_checksum", excluded_sleep)
        return original_sha256(data)

    original_write_tile = entity_module._write_entity_tile_band

    def slow_write_tile(*args, **kwargs):
        sleep_event(included_events, "tile_compute", included_sleep)
        return original_write_tile(*args, **kwargs)

    sdk = _EntityWorkerSDK()
    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", lambda: sdk)
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(
            endpoint="localhost:9000", access_key="key", secret_key="secret", bucket="cube", secure=False,
        ),
    )
    monkeypatch.setattr("minio.Minio", _TimedMinio)
    monkeypatch.setattr("cube_split.jobs.ray_partition_core.cache_source_cog", fake_cache_source_cog)
    monkeypatch.setattr(entity_module, "_sha256_file_cached", fake_sha256_file_cached)
    monkeypatch.setattr(entity_module, "_sha256_file", slow_sha256_file)
    monkeypatch.setattr(entity_module, "sha256", slow_sha256)
    monkeypatch.setattr(entity_module, "_write_entity_tile_band", slow_write_tile)

    result = entity_module._execute_raster_dataset(payload)
    return result, stored, excluded_events, included_events


@pytest.mark.parametrize("stream", [False, True])
def test_entity_worker_records_only_local_compute_intervals(monkeypatch, tmp_path, stream) -> None:
    import rasterio

    result, stored, excluded_events, included_events = _run_timed_entity_worker(
        monkeypatch, tmp_path, stream=stream,
    )
    worker = result["timings"]["worker"]
    assert worker["scope"] == "raster_worker"
    assert worker["attributes"]["partition_method"] == "entity"
    intervals = worker["attributes"]["entity_compute_intervals"]
    assert isinstance(intervals, list) and intervals

    worker_start = datetime.fromisoformat(worker["started_at"].replace("Z", "+00:00"))
    worker_finish = datetime.fromisoformat(worker["finished_at"].replace("Z", "+00:00"))
    parsed: list[tuple[datetime, datetime]] = []
    for start_text, end_text in intervals:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", start_text)
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", end_text)
        start = datetime.fromisoformat(start_text.replace("Z", "+00:00"))
        end = datetime.fromisoformat(end_text.replace("Z", "+00:00"))
        assert start.utcoffset() is not None and start.utcoffset().total_seconds() == 0.0
        assert end.utcoffset() is not None and end.utcoffset().total_seconds() == 0.0
        assert start < end
        assert worker_start <= start and end <= worker_finish
        parsed.append((start, end))

    assert [label for label, _ in included_events] == ["tile_compute"] * 4
    covered_by: list[int] = []
    for label, midpoint in included_events:
        matches = [index for index, (start, end) in enumerate(parsed) if start <= midpoint <= end]
        assert matches, f"included {label} was not covered"
        covered_by.append(matches[0])
    assert len(set(covered_by)) == 4
    assert {"source_cache", "source_checksum", "tile_checksum", "stat", "upload"} <= {
        label for label, _ in excluded_events
    }
    for label, midpoint in excluded_events:
        assert not any(start <= midpoint <= end for start, end in parsed), f"excluded {label} was covered"

    window = entity_compute_window([worker])
    assert window is not None
    window_start, window_finish, union_seconds = window
    assert window_start == min(start for start, _ in parsed)
    assert window_finish == max(end for _, end in parsed)
    assert union_seconds > 0.0
    assert union_seconds < (window_finish - window_start).total_seconds()

    phases = worker["phases"]
    for phase in (
        "entity.tile_open", "entity.tile_read", "entity.tile_geometry",
        "entity.tile_mask", "entity.tile_data_write", "entity.tile_close",
    ):
        assert phases[phase]["count"] >= 1
    assert worker["elapsed_sec"] >= 0.0

    assert len(result["tiles"]) == 4
    assert len(result["indexes"]) == 4
    assert len(result["grid_cells"]) == 2
    assert len(stored) == 4
    for tile in result["tiles"]:
        assert tile["tile_kind"] == "entity_file"
        payload = stored[tile["tile_uri"]]
        assert len(payload) == tile["byte_size"]
        assert hash_sha256(payload).hexdigest() == tile["checksum"]
        with rasterio.MemoryFile(payload) as memory:
            with memory.open() as dataset:
                assert (dataset.width, dataset.height) == (tile["width"], tile["height"])
                assert dataset.count == 1


def test_entity_batch_timing_records_once_with_budget_peak_and_completed_tasks(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "3")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    monkeypatch.delenv("CUBE_ENTITY_BANDS_PER_TASK", raising=False)

    class _HugeWorkerTimingRay(_FakeSchedulerRay):
        def get(self, ref):
            result = super().get(ref)
            result["timings"]["worker"] = {
                "scope": "raster_worker",
                "started_at": "2026-07-21T00:00:00Z",
                "finished_at": "2026-07-21T00:10:00Z",
                "elapsed_sec": 600.0,
                "phases": {},
                "counters": {},
                "attributes": {"partition_method": "entity"},
            }
            return result

    ray_obj = _HugeWorkerTimingRay(ready_order="forward", nodes=_cluster_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_scheduler_ray(monkeypatch, ray_obj)

    outcomes = run_entity_dataset_jobs(_band_unit_payloads("bands", 4), None)

    batch_records = [
        outcome["result"]["timings"]["batch_driver"]
        for outcome in outcomes
        if "batch_driver" in outcome.get("result", {}).get("timings", {})
    ]
    assert len(batch_records) == 1
    batch = batch_records[0]
    assert batch["scope"] == "raster_batch_driver"
    assert batch["attributes"]["partition_method"] == "entity"
    assert batch["attributes"]["in_flight_budget"] == 12
    assert batch["attributes"]["in_flight_peak"] == 12
    assert batch["attributes"]["planning_elapsed_sec"] >= 0.0
    assert batch["attributes"]["execution_elapsed_sec"] >= 0.0
    assert batch["counters"]["ray_task_submit_count"] == 12
    assert batch["counters"]["ray_task_completed_count"] == 12
    assert batch["elapsed_sec"] >= 0.0
    assert batch["elapsed_sec"] < 600.0
    assert batch["attributes"]["execution_elapsed_sec"] < 600.0
    for outcome in outcomes:
        assert outcome["result"]["timings"]["driver"]["attributes"]["partition_method"] == "entity"


def test_entity_batch_completed_task_count_deduplicates_grouped_band_units(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "2")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_BANDS_PER_TASK", "4")
    monkeypatch.delenv("CUBE_ENTITY_MAX_IN_FLIGHT", raising=False)
    ray_obj = _FakeSchedulerRay(ready_order="forward", nodes=_cluster_nodes())
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    _install_scheduler_ray(monkeypatch, ray_obj)

    outcomes = run_entity_dataset_jobs(_band_unit_payloads("bands", 4), None)

    batch_records = [
        outcome["result"]["timings"]["batch_driver"]
        for outcome in outcomes
        if "batch_driver" in outcome.get("result", {}).get("timings", {})
    ]
    assert len(batch_records) == 1
    batch = batch_records[0]
    assert batch["attributes"]["entity_unit_count"] == 4
    assert batch["attributes"]["entity_group_count"] == 1
    assert len(ray_obj.submitted) == 2
    assert batch["counters"]["ray_task_submit_count"] == 2
    assert batch["counters"]["ray_task_completed_count"] == 2
    assert batch["attributes"]["in_flight_budget"] == 12
    assert batch["attributes"]["in_flight_peak"] == 2


def test_entity_batch_rejects_non_entity_payloads() -> None:
    payload = _scheduler_payload("logical", [0.0, 20.0, 2.0, 21.0])
    payload["grid_type"] = "geohash"

    with pytest.raises(ValueError, match="isea4h"):
        run_entity_dataset_jobs([payload], None)


def test_run_dataset_on_ray_keeps_non_entity_single_task_boundary(monkeypatch) -> None:
    class _Remote:
        def __init__(self) -> None:
            self.payload = None
            self.options_value = None

        def options(self, **kwargs):
            self.options_value = kwargs
            return self

        def remote(self, value):
            self.payload = value
            return "ref"

    class _Ray:
        def __init__(self) -> None:
            self.handle = _Remote()

        def remote(self, _function):
            return self.handle

        def is_initialized(self) -> bool:
            return True

        def get(self, ref):
            assert ref == "ref"
            return {
                "dataset_id": "legacy",
                "timings": {
                    "worker": {"scope": "raster_worker", "attributes": {"partition_method": "logical"}},
                },
            }

    ray_obj = _Ray()
    monkeypatch.setitem(sys.modules, "ray", ray_obj)
    result = run_dataset_on_ray(
        {"grid_type": "geohash", "ray_address": "ray-address", "worker_container_limit": 0}, None,
    )

    assert ray_obj.handle.payload["grid_type"] == "geohash"
    assert result["timings"]["driver"]["scope"] == "raster_driver"
    assert result["timings"]["driver"]["attributes"]["partition_method"] == "logical"
    assert result["timings"]["workers"][0]["scope"] == "raster_worker"


def test_granted_entity_driver_emits_only_one_extra_real_pending_reference(monkeypatch):
    from cube_split.jobs.ray_capacity import RayCapacity

    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "4")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "shape_worker")
    monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", "16")
    monkeypatch.setenv("CUBE_ENTITY_NODE_RESOURCE", "large_worker")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setenv("CUBE_ENTITY_CAPACITY_REFRESH_SECONDS", "0")
    monkeypatch.setattr(entity_module, "read_ray_capacity", lambda _ray, _options: RayCapacity(1, 1, 1, 1, 0))
    ray = _FakeSchedulerRay()
    monkeypatch.setitem(sys.modules, "ray", ray)
    _install_multi_asset_cover(monkeypatch)
    outcomes = run_entity_dataset_jobs([_multi_asset_payload("granted", asset_count=1)], None)
    assert all(opt["num_cpus"] == 1 and opt["resources"] == {"shape_worker": 1, "large_worker": 0.001} for opt in ray.remote_handle.options_log)
    assert len(ray.submitted) == 4
    assert ray.max_active == 2  # one eligible slot + one real queued task
    result = outcomes[0]["result"]["timings"]["batch_driver"]["attributes"]
    assert result["in_flight_peak"] == 2


def test_granted_entity_keeps_failed_async_cancel_refs_charged(monkeypatch):
    from cube_split.jobs.ray_capacity import RayCapacity

    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "4")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "shape_worker")
    monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", "16")
    monkeypatch.setenv("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "0")
    monkeypatch.setenv("CUBE_ENTITY_RAY_PARALLELISM", "4")
    monkeypatch.setattr(entity_module, "read_ray_capacity", lambda _ray, _options: RayCapacity(5, 5, 5, 5, 0))

    class DelayCancelRay(_FakeSchedulerRay):
        first_failure = False

        def get(self, ref):
            if not self.first_failure:
                self.first_failure = True
                raise ValueError("first group failed")
            return super().get(ref)

        def cancel(self, ref, *, force):
            self.cancelled.append(ref)
            raise TimeoutError("cancel RPC has not taken effect")

    ray = DelayCancelRay()
    monkeypatch.setitem(sys.modules, "ray", ray)
    _install_multi_asset_cover(monkeypatch)
    outcomes = run_entity_dataset_jobs([
        _multi_asset_payload("fail-group", asset_count=1),
        _multi_asset_payload("good-group", asset_count=1),
    ], None)
    assert "error" in outcomes[0] and "result" in outcomes[1]
    assert len(ray.cancelled) > 0 and len(set(ray.cancelled)) == len(ray.cancelled)
    assert ray.max_active == 4
    assert ray.active == 0  # only .wait, not a failed cancel, downloaded a terminal reference
