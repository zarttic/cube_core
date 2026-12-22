"""Worker-focused regression tests for the carbon dataset partition payload."""

from __future__ import annotations

import json
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

import cube_web.services.partition_dataset_runner as runner_module
from cube_split.partition.carbon import CarbonSatelliteObservation


def _observations(count: int, *, prefix: str = "snd") -> list[CarbonSatelliteObservation]:
    points = [
        (116.391, 39.907),
        (116.391, 39.907),
        (117.500, 40.800),
        (118.900, 41.200),
        (116.391, 39.907),
        (117.500, 40.800),
    ]
    observations: list[CarbonSatelliteObservation] = []
    for index in range(count):
        lon, lat = points[index % len(points)]
        observations.append(
            CarbonSatelliteObservation(
                satellite="OCO2",
                observation_id=f"{prefix}-{index}",
                acq_time="2026-04-24T03:04:05Z",
                lon=lon,
                lat=lat,
                xco2=420.0 + index,
                quality_flag="0",
                metadata={
                    "measurement_values": {"xco2": 420.0 + index, "sif": 0.25 + index},
                    "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"},
                    "orbit": 42,
                },
            )
        )
    return observations


def _payload(
    *,
    assets: list[dict[str, object]],
    bands: list[dict[str, object]],
    grid_type: str = "isea4h",
    grid_level: int = 6,
    product_type: str = "xco2",
    max_observations: int | None = None,
    carbon_slice: object | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "dataset": {
            "dataset_id": "carbon-dataset",
            "data_type": "carbon",
            "product_type": product_type,
            "assets": assets,
            "bands": bands,
        },
        "task_id": "task-carbon",
        "output_version": "v1",
        "grid_type": grid_type,
        "requested_grid_level": grid_level,
        "cover_mode": "intersect",
        "max_cells_per_asset": 0,
        "time_granularity": "day",
        "max_observations": max_observations,
        "worker_container_limit": 0,
        "ray_address": "10.0.0.1:6379",
    }
    if carbon_slice is not None:
        payload["_carbon_slice"] = carbon_slice
    return payload


def _asset(source_asset_id: str, source_uri: str, *, checksum: str = "a" * 64) -> dict[str, object]:
    return {
        "source_asset_id": source_asset_id,
        "source_uri": source_uri,
        "source_format": "netcdf",
        "checksum": checksum,
    }


def _install_worker_stubs(
    monkeypatch: pytest.MonkeyPatch,
    observations_by_uri: dict[str, list[CarbonSatelliteObservation]],
    *,
    checksums_by_name: dict[str, str] | None = None,
    preserve_slice_source_index: bool = True,
) -> SimpleNamespace:
    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=lambda *args, **kwargs: object()))
    monkeypatch.setattr(
        runner_module.runtime_config,
        "minio_settings",
        lambda **_: SimpleNamespace(
            endpoint="minio:9000", access_key="key", secret_key="secret", bucket="cube", secure=False,
        ),
    )
    import cube_split.jobs.ray_partition_core as ray_core

    downloads: list[tuple[str, str]] = []

    def fake_cache_source(uri, cache_dir, _client, bucket, metrics=None):
        downloads.append((str(uri), str(cache_dir)))
        if metrics is not None:
            metrics["cache_hit"] = False
            metrics["download_elapsed_sec"] = 0.0
        return Path("/tmp/fake-carbon") / Path(str(uri)).name

    monkeypatch.setattr(ray_core, "cache_source_cog", fake_cache_source)
    checksums: list[str] = []

    def fake_checksum(path: Path):
        checksums.append(str(path))
        name = path.name
        checksum = (checksums_by_name or {}).get(name, "a" * 64)
        return checksum, 128, False

    monkeypatch.setattr(runner_module, "_sha256_file_cached", fake_checksum)
    import cube_split.partition.carbon as carbon_module

    events: list[tuple[str, object]] = []

    def fake_load_full(_path, max_observations=None, product_type="xco2", source_uri=None):
        events.append(("full", source_uri))
        observations = list(observations_by_uri[str(source_uri)])
        return observations if max_observations is None else observations[:max_observations]

    def fake_load_slice(_path, start_index, stop_index, *, product_type, source_uri=None):
        events.append(("slice", (start_index, stop_index, product_type, source_uri)))
        observations = list(observations_by_uri[str(source_uri)])[start_index:stop_index]
        if not preserve_slice_source_index:
            return [replace(observation, source_uri=str(source_uri)) for observation in observations]
        return [
            replace(
                observation,
                source_index=start_index + index if observation.source_index is None else observation.source_index,
                source_uri=str(source_uri),
            )
            for index, observation in enumerate(observations)
        ]

    monkeypatch.setattr(carbon_module, "load_observations_from_file", fake_load_full)
    monkeypatch.setattr(carbon_module, "load_carbon_observation_slice", fake_load_slice, raising=False)
    return SimpleNamespace(downloads=downloads, checksums=checksums, events=events)


class _CountingSDK:
    inner_class = None

    def __init__(self) -> None:
        self.inner = type(self).inner_class()
        self.locate_calls = 0
        self.locate_space_codes_calls = 0
        self.generate_st_code_calls = 0
        self.generate_st_codes_calls = 0
        self.geometry_calls = 0

    def locate(self, **kwargs):
        self.locate_calls += 1
        return self.inner.locate(**kwargs)

    def locate_space_codes(self, grid_type, requested_grid_level, points):
        self.locate_space_codes_calls += 1
        return self.inner.locate_space_codes(grid_type, requested_grid_level, points)

    def code_to_geometry(self, **kwargs):
        self.geometry_calls += 1
        return self.inner.code_to_geometry(**kwargs)

    def generate_st_code(self, **kwargs):
        self.generate_st_code_calls += 1
        return self.inner.generate_st_code(**kwargs)

    def generate_st_codes(self, grid_type, grid_level, space_codes, timestamps, time_granularity="minute"):
        self.generate_st_codes_calls += 1
        return self.inner.generate_st_codes(
            grid_type, grid_level, space_codes, timestamps, time_granularity
        )


def _counting_sdk(monkeypatch: pytest.MonkeyPatch) -> list[_CountingSDK]:
    import grid_core.sdk as sdk_module

    created: list[_CountingSDK] = []

    class TrackingSDK(_CountingSDK):
        inner_class = sdk_module.CubeEncoderSDK

        def __init__(self) -> None:
            super().__init__()
            created.append(self)

    monkeypatch.setattr(sdk_module, "CubeEncoderSDK", TrackingSDK)
    return created


def _expected_cell_id(
    cell: dict[str, object],
    *,
    dataset_id: str = "carbon-dataset",
    output_version: str = "v1",
    grid_type: str = "isea4h",
) -> str:
    from cube_web.services.partition_contracts import make_grid_cell_output_id

    return make_grid_cell_output_id(
        dataset_id=dataset_id,
        output_version=output_version,
        grid_type=grid_type,
        grid_level=int(cell["grid_level"]),
        space_code=str(cell["space_code"]),
        topology_code=cell.get("topology_code"),
    )


def _merged_cells(parts: list[dict[str, object]]) -> list[dict[str, object]]:
    cells: dict[str, dict[str, object]] = {}
    for part in parts:
        for cell in part["grid_cells"]:
            cells.setdefault(cell["output_id"], cell)
    return list(cells.values())


@pytest.mark.parametrize(("grid_type", "grid_level"), [("isea4h", 6), ("geohash", 5), ("mgrs", 3)])
def test_carbon_worker_slices_merge_to_full_output(
    monkeypatch: pytest.MonkeyPatch, grid_type: str, grid_level: int,
) -> None:
    observations = _observations(6)
    source_uri = "s3://bucket/oco2.nc4"
    stubs = _install_worker_stubs(monkeypatch, {source_uri: observations})
    payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[
            {"source_asset_id": "asset-1", "band_code": "xco2"},
            {"source_asset_id": "asset-1", "band_code": "sif"},
        ],
        grid_type=grid_type,
        grid_level=grid_level,
    )

    full = runner_module._execute_carbon_dataset_payload(payload)
    parts = [
        runner_module._execute_carbon_dataset_payload({**payload, "_carbon_slice": bounds})
        for bounds in ((0, 2), (2, 5), (5, 6))
    ]

    assert [tile for part in parts for tile in part["tiles"]] == full["tiles"]
    assert [index for part in parts for index in part["indexes"]] == full["indexes"]
    assert _merged_cells(parts) == full["grid_cells"]
    assert len(full["tiles"]) == len(observations) * 2
    assert all(
        cell["output_id"] == _expected_cell_id(cell, grid_type=grid_type)
        for cell in full["grid_cells"]
    )
    assert [index["attributes"]["source_index"] for index in full["indexes"][::2]] == list(range(len(observations)))
    for index, entry in enumerate(full["indexes"]):
        assert entry["time_bucket"] == full["tiles"][index]["time_bucket"].rsplit("-", 1)[0] + f"-{index // 2:09d}"
        metadata = json.loads(entry["attributes"]["metadata_json"])
        assert metadata["measurement_name"] == entry["band_code"]

    slice_events = [event for event in stubs.events if event[0] == "slice"]
    assert len(slice_events) == 3
    assert all(event[1][2] == "xco2" and event[1][3] == source_uri for event in slice_events)


def test_carbon_worker_multi_asset_bands_share_canonical_grid_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    from cube_split.partition.carbon import CarbonSatelliteObservation
    from grid_core.sdk import CubeEncoderSDK

    first_uri = "s3://bucket/one.nc4"
    second_uri = "s3://bucket/two.nc4"
    first_observations = _observations(3, prefix="first")
    second_observations = [
        *_observations(1, prefix="second"),
        CarbonSatelliteObservation(
            satellite="OCO2",
            observation_id="second-extra",
            acq_time="2026-04-24T03:04:05Z",
            lon=118.9,
            lat=41.2,
            xco2=418.5,
            metadata={
                "measurement_values": {"xco2": 418.5, "sif": 0.5},
                "measurement_units": {"xco2": "ppm", "sif": "W/m2/sr/um"},
            },
        ),
    ]
    _install_worker_stubs(
        monkeypatch,
        {first_uri: first_observations, second_uri: second_observations},
    )
    payload = _payload(
        assets=[
            _asset("asset-1", first_uri),
            _asset("asset-2", second_uri),
        ],
        bands=[
            {"source_asset_id": "asset-1", "band_code": "xco2"},
            {"source_asset_id": "asset-1", "band_code": "sif"},
            {"source_asset_id": "asset-2", "band_code": "xco2"},
            {"source_asset_id": "asset-2", "band_code": "sif"},
        ],
    )

    result = runner_module._execute_carbon_dataset_payload(payload)

    cells = result["grid_cells"]
    assert len(cells) == 3
    assert len({cell["output_id"] for cell in cells}) == 3
    assert all(cell["output_id"] == _expected_cell_id(cell) for cell in cells)
    cell_keys = {
        (cell["grid_type"], int(cell["grid_level"]), cell["space_code"], cell["topology_code"])
        for cell in cells
    }
    assert {
        (row["grid_type"], int(row["grid_level"]), row["space_code"], row["topology_code"])
        for row in [*result["tiles"], *result["indexes"]]
    } == cell_keys
    assert len(result["tiles"]) == 10
    assert len(result["indexes"]) == 10
    sdk = CubeEncoderSDK()
    shared_space = sdk.locate("isea4h", 6, [116.391, 39.907]).space_code
    second_space = sdk.locate("isea4h", 6, [117.5, 40.8]).space_code
    third_space = sdk.locate("isea4h", 6, [118.9, 41.2]).space_code
    assert {cell["space_code"] for cell in cells} == {shared_space, second_space, third_space}
    assert sum(row["space_code"] == shared_space for row in result["tiles"]) == 6
    assert sum(row["space_code"] == shared_space for row in result["indexes"]) == 6
    assert sum(row["space_code"] == second_space for row in result["tiles"]) == 2
    assert sum(row["space_code"] == third_space for row in result["tiles"]) == 2


def test_carbon_apply_grid_cell_counts_rejects_conflicting_duplicate_cells() -> None:
    cell = {
        "output_id": "cell-a",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "space-a",
        "topology_code": None,
        "bbox": [100.0, 20.0, 101.0, 21.0],
        "geometry": {"type": "Polygon", "coordinates": []},
    }
    tile = {
        "output_id": "tile-a",
        "source_asset_id": "asset-1",
        "band_code": "xco2",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "space-a",
        "topology_code": None,
        "time_bucket": "20260424-000000000",
    }
    index = {
        "output_id": "index-a",
        "source_asset_id": "asset-1",
        "band_code": "xco2",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "space-a",
        "topology_code": None,
        "time_bucket": "20260424-000000000",
    }

    deduped = runner_module._carbon_apply_grid_cell_counts(
        [tile], [index], [cell, dict(cell, topology_code="")],
    )
    assert len(deduped) == 1
    assert deduped[0]["tile_count"] == 1
    assert deduped[0]["index_count"] == 1

    with pytest.raises(ValueError, match="conflicting carbon grid cell output_id"):
        runner_module._carbon_apply_grid_cell_counts(
            [tile], [index], [cell, dict(cell, output_id="cell-b")],
        )
    with pytest.raises(ValueError, match="conflicting carbon grid cell metadata"):
        runner_module._carbon_apply_grid_cell_counts(
            [tile], [index], [cell, dict(cell, bbox=[0.0, 0.0, 1.0, 1.0])],
        )


def test_carbon_worker_slice_respects_shared_observation_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    observations = _observations(6)
    source_uri = "s3://bucket/limited.nc4"
    stubs = _install_worker_stubs(monkeypatch, {source_uri: observations})
    base_payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}, {"source_asset_id": "asset-1", "band_code": "sif"}],
        max_observations=4,
    )

    full = runner_module._execute_carbon_dataset_payload(base_payload)
    parts = [
        runner_module._execute_carbon_dataset_payload({**base_payload, "_carbon_slice": bounds})
        for bounds in ((0, 2), (2, 4), (4, 6))
    ]
    assert [tile for part in parts for tile in part["tiles"]] == full["tiles"]
    assert [index for part in parts for index in part["indexes"]] == full["indexes"]
    assert len(full["tiles"]) == 8
    assert parts[2]["tiles"] == []
    assert parts[2]["indexes"] == []
    assert parts[2]["grid_cells"] == []

    partial = runner_module._execute_carbon_dataset_payload({**base_payload, "_carbon_slice": (3, 6)})
    assert [index["attributes"]["source_index"] for index in partial["indexes"][::2]] == [3]
    assert len(partial["tiles"]) == 2

    fallback_obs = _observations(3)
    _install_worker_stubs(monkeypatch, {source_uri: fallback_obs}, preserve_slice_source_index=False)
    fallback = runner_module._execute_carbon_dataset_payload(
        {**_payload(assets=[_asset("asset-1", source_uri)], bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}]),
         "_carbon_slice": (1, 3)}
    )
    assert [index["attributes"]["source_index"] for index in fallback["indexes"]] == [1, 2]
    assert len(stubs.downloads) >= 1


def test_carbon_worker_rejects_invalid_slice_payloads(monkeypatch: pytest.MonkeyPatch) -> None:
    source_uri = "s3://bucket/oco2.nc4"
    stubs = _install_worker_stubs(monkeypatch, {source_uri: _observations(3)})
    single_asset_payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}],
    )
    for bad_slice in ((-1, 2), (3, 2), ("a", 2), (True, 2), (0, 1, 2)):
        with pytest.raises(ValueError, match="_carbon_slice"):
            runner_module._execute_carbon_dataset_payload({**single_asset_payload, "_carbon_slice": bad_slice})

    multi_asset_payload = _payload(
        assets=[_asset("asset-1", source_uri), _asset("asset-2", "s3://bucket/other.nc4")],
        bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}],
    )
    with pytest.raises(ValueError, match="single-asset"):
        runner_module._execute_carbon_dataset_payload({**multi_asset_payload, "_carbon_slice": (0, 1)})
    assert stubs.downloads == []


def test_carbon_worker_rejects_duplicate_conflicting_grid_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    source_uri = "s3://bucket/duplicate.nc4"
    observations = _observations(1)
    _install_worker_stubs(monkeypatch, {source_uri: observations})
    payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}],
    )

    result = runner_module._execute_carbon_dataset_payload(payload)
    cell = result["grid_cells"][0]

    with pytest.raises(ValueError, match="conflicting carbon grid cell output_id"):
        runner_module._carbon_apply_grid_cell_counts(
            [],
            [],
            [cell, dict(cell, output_id="different-cell-id")],
        )
    with pytest.raises(ValueError, match="conflicting carbon grid cell metadata"):
        runner_module._carbon_apply_grid_cell_counts(
            [],
            [],
            [cell, dict(cell, geometry={"type": "Polygon", "coordinates": [[[0, 0]]]})],
        )


def test_carbon_worker_batches_location_st_encode_and_download_across_bands(monkeypatch: pytest.MonkeyPatch) -> None:
    observations = _observations(4)
    source_uri = "s3://bucket/oco2.nc4"
    stubs = _install_worker_stubs(monkeypatch, {source_uri: observations})
    created = _counting_sdk(monkeypatch)
    payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[
            {"source_asset_id": "asset-1", "band_code": "xco2"},
            {"source_asset_id": "asset-1", "band_code": "sif"},
        ],
    )

    result = runner_module._execute_carbon_dataset_payload(payload)

    assert len(created) == 1
    sdk = created[0]
    assert sdk.locate_space_codes_calls == 1
    assert sdk.locate_calls == 0
    assert sdk.generate_st_codes_calls == 1
    assert sdk.generate_st_code_calls == 0
    assert sdk.geometry_calls == 3
    assert len(stubs.downloads) == 1
    assert len(stubs.checksums) == 1

    assert len(result["tiles"]) == len(observations) * 2
    assert len(result["indexes"]) == len(observations) * 2
    assert len(result["grid_cells"]) == 3
    assert all(cell["output_id"] == _expected_cell_id(cell) for cell in result["grid_cells"])
    for observation_index in range(len(observations)):
        first = result["indexes"][observation_index * 2]
        second = result["indexes"][observation_index * 2 + 1]
        assert first["band_code"] == "xco2"
        assert second["band_code"] == "sif"
        assert first["st_code"] == second["st_code"]
        assert first["time_bucket"] == second["time_bucket"]
        assert first["space_code"] == second["space_code"]
        assert first["attributes"]["source_index"] == second["attributes"]["source_index"] == observation_index
        assert first["output_id"] != second["output_id"]
        assert json.loads(first["attributes"]["metadata_json"])["measurement_name"] == "xco2"
        assert json.loads(second["attributes"]["metadata_json"])["measurement_name"] == "sif"


def test_carbon_worker_single_asset_canonical_grid_cell_ids_are_stable(monkeypatch: pytest.MonkeyPatch) -> None:
    source_uri = "s3://bucket/single.nc4"
    _install_worker_stubs(monkeypatch, {source_uri: _observations(3, prefix="single")})
    payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[
            {"source_asset_id": "asset-1", "band_code": "xco2"},
            {"source_asset_id": "asset-1", "band_code": "sif"},
        ],
    )

    full = runner_module._execute_carbon_dataset_payload(payload)
    slices = [
        runner_module._execute_carbon_dataset_payload({**payload, "_carbon_slice": bounds})
        for bounds in ((0, 1), (1, 3))
    ]

    assert len(full["grid_cells"]) == 2
    assert all(cell["output_id"] == _expected_cell_id(cell) for cell in full["grid_cells"])
    slice_cells = [cell for part in slices for cell in part["grid_cells"]]
    assert len(slice_cells) == 3
    assert {cell["output_id"] for cell in slice_cells} == {
        cell["output_id"] for cell in full["grid_cells"]
    }
    assert len({cell["output_id"] for cell in slice_cells}) == 2


def test_carbon_worker_checksum_failure_still_raises_before_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    source_uri = "s3://bucket/bad.nc4"
    stubs = _install_worker_stubs(
        monkeypatch,
        {source_uri: _observations(2)},
        checksums_by_name={"bad.nc4": "a" * 64},
    )
    payload = _payload(
        assets=[_asset("asset-1", source_uri, checksum="b" * 64)],
        bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}],
    )
    with pytest.raises(ValueError, match="checksum"):
        runner_module._execute_carbon_dataset_payload({**payload, "_carbon_slice": (0, 1)})
    assert len(stubs.checksums) == 1
    assert stubs.events == []


def test_carbon_worker_compute_interval_starts_after_load_and_preserves_wall_timing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import cube_split.partition_timing as timing_module
    from datetime import datetime

    clock = [0.0]
    monkeypatch.setattr(timing_module, "perf_counter", lambda: clock[0])
    observations = _observations(2)
    source_uri = "s3://bucket/timed.nc4"
    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=lambda *args, **kwargs: object()))
    monkeypatch.setattr(
        runner_module.runtime_config,
        "minio_settings",
        lambda **_: SimpleNamespace(
            endpoint="minio:9000", access_key="key", secret_key="secret", bucket="cube", secure=False,
        ),
    )
    asset = {**_asset("asset-1", source_uri), "attributes": {"scene_id": "scene-timed"}}
    payload = _payload(
        assets=[asset],
        bands=[
            {"source_asset_id": "asset-1", "band_code": "xco2"},
            {"source_asset_id": "asset-1", "band_code": "sif"},
        ],
    )

    def fake_verified(*, asset, client, timing):
        clock[0] += 7.0  # download/checksum are outside pure partition compute
        return Path("/tmp/fake-timed.nc4"), str(asset["source_uri"]), asset["checksum"], 128

    def fake_load(*_args, **_kwargs):
        clock[0] += 11.0  # parsing is outside pure partition compute
        return list(observations)

    original_locate = runner_module._locate_carbon_addresses
    original_st_codes = runner_module._generate_carbon_st_codes

    def timed_locate(*args, **kwargs):
        result = original_locate(*args, **kwargs)
        clock[0] += 1.0
        return result

    def timed_st_codes(*args, **kwargs):
        result = original_st_codes(*args, **kwargs)
        clock[0] += 2.0
        return result

    monkeypatch.setattr(runner_module, "_carbon_verified_local_source", fake_verified)
    monkeypatch.setattr(runner_module, "_load_carbon_asset_observations", fake_load)
    monkeypatch.setattr(runner_module, "_locate_carbon_addresses", timed_locate)
    monkeypatch.setattr(runner_module, "_generate_carbon_st_codes", timed_st_codes)
    import grid_core.sdk as sdk_module

    real_sdk = sdk_module.CubeEncoderSDK

    class TimedSDK(real_sdk):
        def code_to_geometry(self, **kwargs):
            clock[0] += 0.5
            return super().code_to_geometry(**kwargs)

    monkeypatch.setattr(sdk_module, "CubeEncoderSDK", TimedSDK)

    result = runner_module._execute_carbon_dataset_payload(payload)

    record = result["timings"]["worker"]
    assert record["scope"] == "carbon_worker"
    assert record["attributes"]["partition_method"] == "logical"
    assert record["attributes"]["scene_id"] == "scene-timed"
    assert record["attributes"]["asset_id"] == "asset-1"
    assert record["attributes"]["bands"] == ["xco2", "sif"]
    assert record["attributes"]["slice"] is None
    assert record["phases"]["carbon.observation_load"]["elapsed_sec"] == pytest.approx(11.0)
    # Wall time still covers download + parse + compute.
    assert record["elapsed_sec"] == pytest.approx(21.5)
    intervals = record["attributes"]["carbon_compute_intervals"]
    assert len(intervals) == 1
    started = datetime.fromisoformat(record["started_at"].replace("Z", "+00:00"))
    interval_start = datetime.fromisoformat(intervals[0][0].replace("Z", "+00:00"))
    interval_end = datetime.fromisoformat(intervals[0][1].replace("Z", "+00:00"))
    finished = datetime.fromisoformat(record["finished_at"].replace("Z", "+00:00"))
    assert (interval_start - started).total_seconds() == pytest.approx(18.0)
    assert (interval_end - interval_start).total_seconds() == pytest.approx(3.5)
    assert interval_end == finished


def test_carbon_worker_empty_slice_has_no_compute_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    observations = _observations(2)
    source_uri = "s3://bucket/empty-slice.nc4"
    _install_worker_stubs(monkeypatch, {source_uri: observations})
    payload = _payload(
        assets=[_asset("asset-1", source_uri)],
        bands=[{"source_asset_id": "asset-1", "band_code": "xco2"}],
        carbon_slice=(5, 6),
    )

    result = runner_module._execute_carbon_dataset_payload(payload)

    record = result["timings"]["worker"]
    assert result["tiles"] == []
    assert record["attributes"]["carbon_compute_intervals"] == []
    from cube_split.partition_timing import carbon_compute_window

    assert carbon_compute_window([record]) is None
