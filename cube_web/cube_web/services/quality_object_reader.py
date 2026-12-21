from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Hashable

import numpy as np
import rasterio
from cube_split.jobs.ray_partition_core import resolve_asset_source_path

# (resolved path, device, inode, size, mtime_ns, ctime_ns)
_FileIdentity = tuple[str, int, int, int, int, int]
_RasterKey = tuple[_FileIdentity, bool, int]
_ChecksumKey = tuple[_FileIdentity, str]


@dataclass(frozen=True)
class AssetInspection:
    crs: str | None = None
    sample_pixels: int | None = None
    valid_pixels: int | None = None
    nonzero_pixels: int | None = None


def _file_identity(path: Path) -> _FileIdentity:
    stat = path.stat()
    return (
        str(path.resolve()),
        stat.st_dev,
        stat.st_ino,
        stat.st_size,
        stat.st_mtime_ns,
        stat.st_ctime_ns,
    )


class QualityObjectReader:
    """Resolve source objects with the shared worker cache and inspect them locally.

    Inspection metadata is reused only for the exact file identity (resolved
    path plus stat signature), checksum and sampling options that produced it.
    Caches live on the reader instance and are synchronized for concurrent
    calls; nothing is persisted across runs. If a file changes while it is
    being checked, the check fails closed instead of returning metadata for a
    different file state.
    """

    def __init__(
        self, *, source_cache_dir: str = "/tmp/cube_split_source_cache/quality",
        source_options: dict | None = None,
    ) -> None:
        self._resolve_options = {**(source_options or {}), "source_cache_dir": source_cache_dir}
        self._lock = threading.Lock()
        self._key_locks: dict[Hashable, threading.Lock] = {}
        self._verified_checksums: dict[_ChecksumKey, str] = {}
        self._raster_metadata: dict[_RasterKey, AssetInspection] = {}

    def inspect(
        self,
        uri: str,
        source_format: str,
        *,
        sample_pixels: bool = False,
        sample_band_index: int = 1,
        expected_checksum: str | None = None,
    ) -> AssetInspection:
        local_path = Path(resolve_asset_source_path(uri, self._resolve_options))
        if not local_path.is_file():
            raise FileNotFoundError(local_path)
        identity = _file_identity(local_path)
        if expected_checksum is not None:
            self._verify_checksum(local_path, expected_checksum, identity=identity)
        if source_format == "cog":
            return self._inspect_cog(
                local_path,
                identity=identity,
                sample_pixels=sample_pixels,
                sample_band_index=sample_band_index,
            )
        if source_format in {"netcdf", "hdf5", "sif"}:
            self._inspect_scientific_container(local_path, source_format)
            self._ensure_unchanged(local_path, identity)
            return AssetInspection()
        raise ValueError(f"unsupported source format: {source_format}")

    def _inspect_cog(
        self,
        path: Path,
        *,
        identity: _FileIdentity,
        sample_pixels: bool,
        sample_band_index: int,
    ) -> AssetInspection:
        key: _RasterKey = (identity, bool(sample_pixels), int(sample_band_index))
        with self._key_lock(("raster", key)):
            cached = self._cached_raster(key)
            if cached is not None:
                self._ensure_unchanged(path, identity)
                return cached
            self._ensure_unchanged(path, identity)
            inspection = self._inspect_raster(
                path,
                sample_pixels=sample_pixels,
                sample_band_index=sample_band_index,
            )
            self._ensure_unchanged(path, identity)
            with self._lock:
                self._raster_metadata[key] = inspection
            return inspection

    def _key_lock(self, key: Hashable) -> threading.Lock:
        with self._lock:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    def _cached_raster(self, key: _RasterKey) -> AssetInspection | None:
        with self._lock:
            return self._raster_metadata.get(key)

    def _verify_checksum(
        self, path: Path, expected_checksum: str, *, identity: _FileIdentity | None = None,
    ) -> None:
        if identity is None:
            identity = _file_identity(path)
        cache_key: _ChecksumKey = (identity, expected_checksum)
        with self._key_lock(("checksum", cache_key)):
            with self._lock:
                digest = self._verified_checksums.get(cache_key)
            if digest is not None:
                self._ensure_unchanged(path, identity)
                return
            self._ensure_unchanged(path, identity)
            digest = self._sha256_file(path)
            self._ensure_unchanged(path, identity)
            if digest != expected_checksum:
                raise ValueError("source object checksum mismatch")
            with self._lock:
                self._verified_checksums[cache_key] = digest

    @staticmethod
    def _ensure_unchanged(path: Path, identity: _FileIdentity) -> None:
        if _file_identity(path) != identity:
            raise RuntimeError("source object changed during inspection")

    @staticmethod
    def _sha256_file(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    @staticmethod
    def _inspect_raster(
        path: Path,
        *,
        sample_pixels: bool,
        sample_band_index: int = 1,
    ) -> AssetInspection:
        with rasterio.open(path) as dataset:
            if dataset.width <= 0 or dataset.height <= 0 or dataset.count <= 0:
                raise ValueError("raster has no readable pixels")
            if sample_band_index < 1 or sample_band_index > dataset.count:
                raise ValueError(f"raster band index is out of range: {sample_band_index}")
            crs = dataset.crs.to_string() if dataset.crs else None
            if not sample_pixels:
                return AssetInspection(crs=crs)
            height = min(dataset.height, 128)
            width = min(dataset.width, 128)
            sample = dataset.read(sample_band_index, masked=True, out_shape=(1, height, width))
            valid_mask = ~np.ma.getmaskarray(sample)
            return AssetInspection(
                crs=crs,
                sample_pixels=int(sample.size),
                valid_pixels=int(valid_mask.sum()),
                nonzero_pixels=int(((np.ma.getdata(sample) != 0) & valid_mask).sum()),
            )

    @staticmethod
    def _inspect_scientific_container(path: Path, source_format: str) -> None:
        from netCDF4 import Dataset

        try:
            with Dataset(path, mode="r") as dataset:
                # Enumerating root metadata forces the container header to be
                # parsed without loading large observation arrays.
                tuple(dataset.dimensions)
                tuple(dataset.variables)
                return
        except (OSError, RuntimeError):
            if source_format not in {"hdf5", "sif"}:
                raise
        # Some valid HDF5 products do not use the NetCDF data model but are
        # still exposed by GDAL through raster bands or subdatasets.
        with rasterio.open(path) as dataset:
            if dataset.count <= 0 and not dataset.subdatasets:
                raise ValueError("HDF5 container has no readable datasets")


def quality_object_reader() -> QualityObjectReader:
    return QualityObjectReader()
