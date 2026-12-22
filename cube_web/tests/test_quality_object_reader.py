import hashlib
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import rasterio
from cube_split.jobs import ray_partition_core
from netCDF4 import Dataset
from rasterio.transform import from_origin

import cube_web.services.quality_object_reader as quality_object_reader_module
from cube_split.jobs import ray_partition_core
from cube_split.partition import carbon
from cube_web.jobs.postprocess_source_identity import DirectSourceReader
from cube_web.services.quality_object_reader import AssetInspection, QualityObjectReader


def _write_raster(path: Path, values: np.ndarray) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=values.shape[1],
        height=values.shape[0],
        count=1,
        dtype=values.dtype,
        crs="EPSG:4326",
        transform=from_origin(116, 40, 0.01, 0.01),
    ) as dataset:
        dataset.write(values, 1)


def test_reader_opens_local_raster_and_returns_fixed_shape_pixel_statistics(tmp_path: Path) -> None:
    source = tmp_path / "source.tif"
    values = np.zeros((256, 256), dtype=np.uint16)
    values[64:192, 64:192] = 10
    _write_raster(source, values)

    result = QualityObjectReader().inspect(str(source), "cog", sample_pixels=True)

    assert result.crs == "EPSG:4326"
    assert result.sample_pixels == 128 * 128
    assert result.valid_pixels == 128 * 128
    assert 0 < result.nonzero_pixels < result.valid_pixels


def test_reader_samples_requested_band_from_multiband_raster(tmp_path: Path) -> None:
    source = tmp_path / "multiband.tif"
    with rasterio.open(
        source,
        "w",
        driver="GTiff",
        width=16,
        height=16,
        count=2,
        dtype="uint16",
        crs="EPSG:4326",
        transform=from_origin(116, 40, 0.01, 0.01),
    ) as dataset:
        dataset.write(np.zeros((16, 16), dtype=np.uint16), 1)
        dataset.write(np.full((16, 16), 10, dtype=np.uint16), 2)

    result = QualityObjectReader().inspect(
        str(source),
        "cog",
        sample_pixels=True,
        sample_band_index=2,
    )

    assert result.nonzero_pixels == result.valid_pixels == 16 * 16


def test_reader_rejects_requested_band_outside_raster(tmp_path: Path) -> None:
    source = tmp_path / "singleband.tif"
    _write_raster(source, np.ones((16, 16), dtype=np.uint16))

    with pytest.raises(ValueError, match="band index is out of range"):
        QualityObjectReader().inspect(str(source), "cog", sample_band_index=2)


def test_reader_rejects_missing_local_object(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        QualityObjectReader().inspect(str(tmp_path / "missing.tif"), "cog")


def test_reader_opens_local_netcdf_without_loading_observation_arrays(tmp_path: Path) -> None:
    source = tmp_path / "source.nc"
    with Dataset(source, mode="w") as dataset:
        dataset.createDimension("observation", 2)
        variable = dataset.createVariable("xco2", "f4", ("observation",))
        variable[:] = [410.0, 411.0]

    result = QualityObjectReader().inspect(str(source), "netcdf")

    assert result.sample_pixels is None


def test_reader_opens_local_sif_container_without_loading_observation_arrays(tmp_path: Path) -> None:
    source = tmp_path / "source.sif"
    with Dataset(source, mode="w") as dataset:
        dataset.createDimension("observation", 1)
        variable = dataset.createVariable("xco2", "f4", ("observation",))
        variable[:] = [411.0]

    result = QualityObjectReader().inspect(str(source), "sif")

    assert result == AssetInspection()


def test_reader_rejects_checksum_mismatch_before_opening(tmp_path: Path) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.ones((16, 16), dtype=np.uint16))

    with pytest.raises(ValueError, match="checksum mismatch"):
        QualityObjectReader().inspect(str(source), "cog", expected_checksum="0" * 64)


def test_reader_hashes_unchanged_file_only_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.ones((16, 16), dtype=np.uint16))
    checksum = hashlib.sha256(source.read_bytes()).hexdigest()
    reader = QualityObjectReader()
    calls = 0
    original = reader._sha256_file

    def counted(path: Path) -> str:
        nonlocal calls
        calls += 1
        return original(path)

    monkeypatch.setattr(reader, "_sha256_file", counted)

    reader.inspect(str(source), "cog", expected_checksum=checksum)
    reader.inspect(str(source), "cog", sample_pixels=True, expected_checksum=checksum)

    assert calls == 1


def test_checksum_cache_rehashes_atomic_replacement_with_preserved_size_and_mtime(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"original")
    original_stat = source.stat()
    checksum = hashlib.sha256(source.read_bytes()).hexdigest()
    reader = QualityObjectReader()
    reader._verify_checksum(source, checksum)

    replacement = tmp_path / "replacement.bin"
    replacement.write_bytes(b"replaced")
    os.utime(replacement, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
    os.replace(replacement, source)

    with pytest.raises(ValueError, match="checksum mismatch"):
        reader._verify_checksum(source, checksum)


def test_hdf5_runtime_error_falls_back_to_gdal_subdatasets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "generic.h5"
    source.write_bytes(b"generic-hdf5-placeholder")

    def fail_netcdf(*_args, **_kwargs):
        raise RuntimeError("not a NetCDF-convention HDF5 file")

    class GenericHdf:
        count = 0
        subdatasets = ("HDF5:generic.h5://dataset",)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    monkeypatch.setattr("netCDF4.Dataset", fail_netcdf)
    monkeypatch.setattr(
        "cube_web.services.quality_object_reader.rasterio.open",
        lambda *_args, **_kwargs: GenericHdf(),
    )

    result = QualityObjectReader().inspect(str(source), "hdf5")

    assert result == AssetInspection()


def test_reader_serializes_netcdf_container_reads_across_threads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.nc"
    with Dataset(source, mode="w") as dataset:
        dataset.createDimension("observation", 1)
        dataset.createVariable("xco2", "f4", ("observation",))[:] = [411.0]

    real_dataset = Dataset
    state = {"active": 0, "max_active": 0}
    guard = threading.Lock()

    class CountingDataset:
        def __init__(self, path, mode="r"):
            with guard:
                state["active"] += 1
                state["max_active"] = max(state["max_active"], state["active"])
            time.sleep(0.03)
            self._dataset = real_dataset(path, mode)

        def __enter__(self):
            return self._dataset

        def __exit__(self, *_args):
            self._dataset.close()
            with guard:
                state["active"] -= 1
            return False

    monkeypatch.setattr("netCDF4.Dataset", CountingDataset)
    reader = QualityObjectReader()

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _index: reader.inspect(str(source), "netcdf"), range(4)))

    assert results == [AssetInspection()] * 4
    assert state["max_active"] == 1


def test_reader_serializes_hdf_fallback_with_netcdf_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    netcdf_source = tmp_path / "source.nc"
    with Dataset(netcdf_source, mode="w") as dataset:
        dataset.createDimension("observation", 1)
        dataset.createVariable("xco2", "f4", ("observation",))[:] = [411.0]
    hdf_source = tmp_path / "generic.h5"
    hdf_source.write_bytes(b"generic-hdf5-placeholder")

    real_dataset = Dataset
    state = {"active": 0, "max_active": 0}
    guard = threading.Lock()

    def enter_section() -> None:
        with guard:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])

    def leave_section() -> None:
        with guard:
            state["active"] -= 1

    class CountingDataset:
        def __init__(self, path, mode="r"):
            if Path(path).suffix == ".h5":
                raise RuntimeError("not a NetCDF-convention HDF5 file")
            enter_section()
            time.sleep(0.05)
            self._dataset = real_dataset(path, mode)

        def __enter__(self):
            return self._dataset

        def __exit__(self, *_args):
            self._dataset.close()
            leave_section()
            return False

    class GenericHdf:
        count = 0
        subdatasets = ("HDF5:generic.h5://dataset",)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            leave_section()
            return None

    def open_hdf(*_args, **_kwargs):
        enter_section()
        time.sleep(0.05)
        return GenericHdf()

    monkeypatch.setattr("netCDF4.Dataset", CountingDataset)
    monkeypatch.setattr("cube_web.services.quality_object_reader.rasterio.open", open_hdf)
    reader = QualityObjectReader()
    barrier = threading.Barrier(2)

    def inspect(path: Path, source_format: str) -> AssetInspection:
        barrier.wait(timeout=5)
        return reader.inspect(str(path), source_format)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(inspect, netcdf_source, "netcdf"),
            pool.submit(inspect, hdf_source, "hdf5"),
        ]
        results = [future.result(timeout=10) for future in futures]

    assert results == [AssetInspection(), AssetInspection()]
    assert state["max_active"] == 1


def test_quality_reader_and_carbon_loader_share_netcdf_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.nc"
    with Dataset(source, mode="w") as dataset:
        dataset.createDimension("observation", 1)
        dataset.createVariable("latitude", "f4", ("observation",))[:] = [40.0]

    real_dataset = Dataset
    state = {"active": 0, "max_active": 0}
    guard = threading.Lock()

    class CountingDataset:
        def __init__(self, path, mode="r"):
            with guard:
                state["active"] += 1
                state["max_active"] = max(state["max_active"], state["active"])
            time.sleep(0.05)
            self._dataset = real_dataset(path, mode)

        def __enter__(self):
            return self._dataset

        def __exit__(self, *_args):
            self._dataset.close()
            with guard:
                state["active"] -= 1
            return False

    monkeypatch.setattr("netCDF4.Dataset", CountingDataset)
    reader = QualityObjectReader()
    barrier = threading.Barrier(2)

    def inspect_quality() -> AssetInspection:
        barrier.wait(timeout=5)
        return reader.inspect(str(source), "netcdf")

    def count_carbon_observations() -> int | None:
        barrier.wait(timeout=5)
        return carbon.carbon_observation_count(source, product_type="xco2")

    with ThreadPoolExecutor(max_workers=2) as pool:
        quality_future = pool.submit(inspect_quality)
        carbon_future = pool.submit(count_carbon_observations)
        quality_result = quality_future.result(timeout=10)
        carbon_result = carbon_future.result(timeout=10)

    assert quality_result == AssetInspection()
    assert carbon_result == 1
    assert state["max_active"] == 1


def _write_multiband_raster(path: Path, bands: list[np.ndarray]) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=bands[0].shape[1],
        height=bands[0].shape[0],
        count=len(bands),
        dtype=bands[0].dtype,
        crs="EPSG:4326",
        transform=from_origin(116, 40, 0.01, 0.01),
    ) as dataset:
        for index, values in enumerate(bands, start=1):
            dataset.write(values, index)


def test_reader_reuses_cog_metadata_for_same_identity_and_sample_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "multiband.tif"
    _write_multiband_raster(
        source,
        [np.zeros((16, 16), dtype=np.uint16), np.full((16, 16), 10, dtype=np.uint16)],
    )
    reader = QualityObjectReader()
    calls = 0
    original = QualityObjectReader._inspect_raster

    def counted(path, *, sample_pixels, sample_band_index=1):
        nonlocal calls
        calls += 1
        return original(path, sample_pixels=sample_pixels, sample_band_index=sample_band_index)

    monkeypatch.setattr(reader, "_inspect_raster", counted)

    first = reader.inspect(str(source), "cog", sample_pixels=True, sample_band_index=2)
    second = reader.inspect(str(source), "cog", sample_pixels=True, sample_band_index=2)
    other_band = reader.inspect(str(source), "cog", sample_pixels=True, sample_band_index=1)
    without_samples = reader.inspect(str(source), "cog", sample_pixels=False)

    assert first == second
    assert first.nonzero_pixels == first.valid_pixels == 16 * 16
    assert other_band.nonzero_pixels == 0
    assert without_samples == AssetInspection(crs="EPSG:4326")
    assert calls == 3


def test_reader_invalidates_cog_metadata_after_atomic_replacement_with_preserved_mtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.zeros((16, 16), dtype=np.uint16))
    original_stat = source.stat()
    reader = QualityObjectReader()
    calls = 0
    original = QualityObjectReader._inspect_raster

    def counted(path, *, sample_pixels, sample_band_index=1):
        nonlocal calls
        calls += 1
        return original(path, sample_pixels=sample_pixels, sample_band_index=sample_band_index)

    monkeypatch.setattr(reader, "_inspect_raster", counted)

    before = reader.inspect(str(source), "cog", sample_pixels=True)
    replacement = tmp_path / "replacement.tif"
    _write_raster(replacement, np.ones((16, 16), dtype=np.uint16))
    os.utime(replacement, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
    os.replace(replacement, source)
    after = reader.inspect(str(source), "cog", sample_pixels=True)

    assert before.nonzero_pixels == 0
    assert after.nonzero_pixels == after.valid_pixels == 16 * 16
    assert calls == 2


def test_reader_fails_closed_when_file_changes_during_checksum_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"original")
    checksum = hashlib.sha256(b"original").hexdigest()
    reader = QualityObjectReader()
    original = QualityObjectReader._sha256_file
    mutated = False

    def mutating_sha256(path: Path) -> str:
        nonlocal mutated
        digest = original(path)
        if not mutated:
            mutated = True
            path.write_bytes(b"changed")
        return digest

    monkeypatch.setattr(reader, "_sha256_file", mutating_sha256)

    with pytest.raises(RuntimeError, match="changed during inspection"):
        reader._verify_checksum(source, checksum)
    assert reader._verified_checksums == {}

    new_checksum = hashlib.sha256(b"changed").hexdigest()
    reader._verify_checksum(source, new_checksum)
    assert reader._verified_checksums


def test_reader_fails_closed_when_file_changes_during_raster_inspection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.zeros((16, 16), dtype=np.uint16))
    reader = QualityObjectReader()
    original = QualityObjectReader._inspect_raster

    def mutating_inspect(path, *, sample_pixels, sample_band_index=1):
        inspection = original(path, sample_pixels=sample_pixels, sample_band_index=sample_band_index)
        _write_raster(path, np.ones((16, 16), dtype=np.uint16))
        return inspection

    monkeypatch.setattr(reader, "_inspect_raster", mutating_inspect)
    with pytest.raises(RuntimeError, match="changed during inspection"):
        reader.inspect(str(source), "cog", sample_pixels=True)
    assert reader._raster_metadata == {}

    monkeypatch.setattr(reader, "_inspect_raster", original)
    result = reader.inspect(str(source), "cog", sample_pixels=True)
    assert result.nonzero_pixels == result.valid_pixels == 16 * 16


def test_concurrent_inspect_reuses_metadata_and_hashes_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.full((16, 16), 7, dtype=np.uint16))
    checksum = hashlib.sha256(source.read_bytes()).hexdigest()
    reader = QualityObjectReader()
    hash_calls = 0
    raster_calls = 0
    original_hash = QualityObjectReader._sha256_file
    original_raster = QualityObjectReader._inspect_raster

    def counted_hash(path: Path) -> str:
        nonlocal hash_calls
        hash_calls += 1
        return original_hash(path)

    def counted_raster(path, *, sample_pixels, sample_band_index=1):
        nonlocal raster_calls
        raster_calls += 1
        return original_raster(path, sample_pixels=sample_pixels, sample_band_index=sample_band_index)

    monkeypatch.setattr(reader, "_sha256_file", counted_hash)
    monkeypatch.setattr(reader, "_inspect_raster", counted_raster)

    workers = 6
    barrier = threading.Barrier(workers)

    def run() -> AssetInspection:
        barrier.wait()
        return reader.inspect(
            str(source),
            "cog",
            sample_pixels=True,
            sample_band_index=1,
            expected_checksum=checksum,
        )

    with ThreadPoolExecutor(max_workers=workers) as executor:
        results = list(executor.map(lambda _: run(), range(workers)))

    assert results == [AssetInspection(
        crs="EPSG:4326",
        sample_pixels=16 * 16,
        valid_pixels=16 * 16,
        nonzero_pixels=16 * 16,
    )] * workers
    assert hash_calls == 1
    assert raster_calls == 1


def test_new_reader_instance_does_not_reuse_another_readers_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.ones((16, 16), dtype=np.uint16))
    checksum = hashlib.sha256(source.read_bytes()).hexdigest()
    hash_calls = 0
    raster_calls = 0
    original_hash = QualityObjectReader._sha256_file
    original_raster = QualityObjectReader._inspect_raster

    def counted_hash(path: Path) -> str:
        nonlocal hash_calls
        hash_calls += 1
        return original_hash(path)

    def counted_raster(path, *, sample_pixels, sample_band_index=1):
        nonlocal raster_calls
        raster_calls += 1
        return original_raster(path, sample_pixels=sample_pixels, sample_band_index=sample_band_index)

    monkeypatch.setattr(QualityObjectReader, "_sha256_file", staticmethod(counted_hash))
    monkeypatch.setattr(QualityObjectReader, "_inspect_raster", staticmethod(counted_raster))

    first = QualityObjectReader().inspect(str(source), "cog", sample_pixels=True, expected_checksum=checksum)
    second = QualityObjectReader().inspect(str(source), "cog", sample_pixels=True, expected_checksum=checksum)

    assert first == second
    assert hash_calls == 2
    assert raster_calls == 2


def test_reader_download_wait_counts_cold_cache_download_once_and_keeps_checksum(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.full((16, 16), 7, dtype=np.uint16))
    payload = source.read_bytes()
    checksum = hashlib.sha256(payload).hexdigest()

    class Client:
        def __init__(self) -> None:
            self.downloads = 0

        def stat_object(self, _bucket: str, _key: str) -> SimpleNamespace:
            return SimpleNamespace(etag="etag-1", size=len(payload))

        def fget_object(self, _bucket: str, _key: str, target: str) -> None:
            self.downloads += 1
            time.sleep(0.05)
            Path(target).write_bytes(payload)

    client = Client()
    cache_dir = tmp_path / "cube_split_source_cache"
    monkeypatch.setattr(ray_partition_core, "_minio_client", lambda _options: client)
    reader = QualityObjectReader(source_cache_dir=str(cache_dir))
    uri = "s3://source/objects/source.tif"

    local_reader = QualityObjectReader()
    local_reader.inspect(str(source), "cog", sample_pixels=True)
    assert local_reader.download_wait_seconds() == 0.0

    first = reader.inspect(uri, "cog", sample_pixels=True, expected_checksum=checksum)
    waited = reader.download_wait_seconds()
    assert client.downloads == 1
    assert waited >= 0.03
    assert first.valid_pixels == first.nonzero_pixels == 16 * 16

    second = reader.inspect(uri, "cog", sample_pixels=True, expected_checksum=checksum)
    assert second == first
    assert client.downloads == 1
    assert reader.download_wait_seconds() == waited

    with pytest.raises(ValueError, match="checksum mismatch"):
        reader.inspect(uri, "cog", expected_checksum="0" * 64)
    assert reader.download_wait_seconds() == waited


def test_reader_download_wait_uses_interval_union_not_sum(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.ones((16, 16), dtype=np.uint16))
    monkeypatch.setattr(quality_object_reader_module.time, "perf_counter", lambda: 100.0)
    intervals = {
        "s3://bucket/one.tif": (0.0, 10.0),
        "s3://bucket/two.tif": (2.0, 12.0),
    }

    def fake_resolve(uri: str, options: dict) -> str:
        observer = options[ray_partition_core._DOWNLOAD_INTERVAL_OBSERVER_OPTION]
        observer(*intervals[uri])
        return str(source)

    monkeypatch.setattr(quality_object_reader_module, "resolve_asset_source_path", fake_resolve)
    reader = QualityObjectReader()

    reader.inspect("s3://bucket/one.tif", "cog")
    reader.inspect("s3://bucket/two.tif", "cog")

    assert reader.download_wait_seconds() == pytest.approx(12.0)


def test_reader_download_wait_excludes_overlapping_non_download_inspect_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_a = tmp_path / "a.tif"
    source_b = tmp_path / "b.tif"
    _write_raster(source_a, np.ones((16, 16), dtype=np.uint16))
    _write_raster(source_b, np.ones((16, 16), dtype=np.uint16))
    now = {"value": 0.0}
    monkeypatch.setattr(quality_object_reader_module.time, "perf_counter", lambda: now["value"])

    a_in_resolve = threading.Event()
    release_a = threading.Event()
    b_in_work = threading.Event()
    release_b = threading.Event()

    def fake_resolve(uri: str, options: dict) -> str:
        if uri == "s3://bucket/a.tif":
            observer = options[ray_partition_core._DOWNLOAD_INTERVAL_OBSERVER_OPTION]
            observer(0.0, 10.0)
            a_in_resolve.set()
            assert release_a.wait(5)
            now["value"] = 10.0
            return str(source_a)
        return str(source_b)

    def fake_inspect_raster(path: Path, *, sample_pixels: bool, sample_band_index: int = 1) -> AssetInspection:
        if path.name == "b.tif":
            b_in_work.set()
            assert release_b.wait(5)
        return AssetInspection()

    monkeypatch.setattr(quality_object_reader_module, "resolve_asset_source_path", fake_resolve)
    monkeypatch.setattr(QualityObjectReader, "_inspect_raster", staticmethod(fake_inspect_raster))
    reader = QualityObjectReader()
    errors: list[BaseException] = []

    def run(uri: str) -> None:
        try:
            reader.inspect(uri, "cog")
        except BaseException as exc:
            errors.append(exc)

    thread_a = threading.Thread(target=run, args=("s3://bucket/a.tif",))
    thread_b: threading.Thread | None = None
    thread_a.start()
    try:
        assert a_in_resolve.wait(5)
        now["value"] = 2.0
        thread_b = threading.Thread(target=run, args=(str(source_b),))
        thread_b.start()
        assert b_in_work.wait(5)
        now["value"] = 8.0
        release_b.set()
        thread_b.join(timeout=5)
        assert not thread_b.is_alive()
        release_a.set()
        thread_a.join(timeout=5)
        assert not thread_a.is_alive()
    finally:
        release_b.set()
        release_a.set()
        thread_a.join(timeout=5)
        if thread_b is not None:
            thread_b.join(timeout=5)

    assert not errors
    assert reader.download_wait_seconds() == pytest.approx(4.0)


def test_direct_source_reader_inherits_inspection_without_stale_cache(tmp_path: Path) -> None:
    source = tmp_path / "source.tif"
    _write_raster(source, np.zeros((16, 16), dtype=np.uint16))
    empty_bytes = source.read_bytes()
    _write_raster(source, np.ones((16, 16), dtype=np.uint16))
    filled_bytes = source.read_bytes()

    class Identity:
        bucket = "source"

        def object_key(self, uri: str) -> str:
            return uri.removeprefix("s3://source/")

    class Response:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def stream(self, _size: int):
            yield self._payload

        def close(self) -> None:
            return None

        def release_conn(self) -> None:
            return None

    class Client:
        payload = empty_bytes

        def get_object(self, bucket: str, key: str):
            assert bucket == "source"
            assert key == "isolated/object.tif"
            return Response(self.payload)

    client = Client()
    reader = DirectSourceReader(Identity(), client)
    uri = "s3://source/isolated/object.tif"

    before = reader.inspect(uri, "cog", sample_pixels=True)
    client.payload = filled_bytes
    after = reader.inspect(uri, "cog", sample_pixels=True)

    assert before.nonzero_pixels == 0
    assert after.nonzero_pixels == after.valid_pixels == 16 * 16
    assert reader.transport_failed is False
