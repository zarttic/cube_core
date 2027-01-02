from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.request
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Hashable

import numpy as np
import rasterio
from cube_split.jobs.ray_partition_core import (
    _DOWNLOAD_INTERVAL_OBSERVER_OPTION,
    resolve_asset_source_path,
)
from cube_split.netcdf_lock import NETCDF_READ_LOCK

logger = logging.getLogger(__name__)

# (resolved path, device, inode, size, mtime_ns, ctime_ns)
_FileIdentity = tuple[str, int, int, int, int, int]
_RasterKey = tuple[_FileIdentity, bool, int]
_ChecksumKey = tuple[_FileIdentity, str]

_PROCESS_CACHE_MAX_ENTRIES = 4096
_PROCESS_CACHE_LOCK = threading.Lock()
_PROCESS_VERIFIED_CHECKSUMS: OrderedDict[_ChecksumKey, str] = OrderedDict()
_PROCESS_RASTER_METADATA: OrderedDict[_RasterKey, "AssetInspection"] = OrderedDict()


def _process_cache_get(cache: OrderedDict, key: Hashable):
    with _PROCESS_CACHE_LOCK:
        value = cache.get(key)
        if value is not None:
            cache.move_to_end(key)
        return value


def _process_cache_put(cache: OrderedDict, key: Hashable, value) -> None:
    with _PROCESS_CACHE_LOCK:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _PROCESS_CACHE_MAX_ENTRIES:
            cache.popitem(last=False)


@dataclass(frozen=True)
class AssetInspection:
    crs: str | None = None
    sample_pixels: int | None = None
    valid_pixels: int | None = None
    nonzero_pixels: int | None = None
    finite_pixels: int | None = None
    non_finite_pixels: int | None = None
    sample_min: float | None = None
    sample_max: float | None = None


def _merged_intervals(intervals: list[tuple[float, float]]) -> list[tuple[float, float]]:
    merged: list[tuple[float, float]] = []
    for start, end in sorted(intervals):
        if end <= start:
            continue
        if merged and start <= merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1] = (merged[-1][0], end)
        else:
            merged.append((start, end))
    return merged


def _uncovered_duration(
    downloads: list[tuple[float, float]],
    work: list[tuple[float, float]],
) -> float:
    """Measure the union of download intervals not covered by inspect work."""
    total = 0.0
    work_index = 0
    for start, end in downloads:
        cursor = start
        while work_index < len(work) and work[work_index][1] <= cursor:
            work_index += 1
        index = work_index
        while index < len(work) and work[index][0] < end:
            work_start, work_end = work[index]
            if work_start > cursor:
                total += work_start - cursor
            if work_end >= end:
                cursor = end
                break
            cursor = max(cursor, work_end)
            index += 1
        if cursor < end:
            total += end - cursor
        work_index = index
    return total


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
        self, *, source_cache_dir: str | None = None,
        source_options: dict | None = None,
        use_process_cache: bool = False,
        prefetch_pixel_samples: bool = False,
    ) -> None:
        if source_cache_dir is None:
            from cube_split import runtime_config

            base_cache_dir = runtime_config.env_text("CUBE_SOURCE_CACHE_DIR") or "/tmp/cube_split_source_cache"
            source_cache_dir = str(Path(base_cache_dir) / "quality")
        self._use_process_cache = bool(use_process_cache)
        self.prefetch_pixel_samples = bool(prefetch_pixel_samples)
        self._resolve_options = {**(source_options or {}), "source_cache_dir": source_cache_dir}
        self._lock = threading.Lock()
        self._key_locks: dict[Hashable, threading.Lock] = {}
        self._verified_checksums: dict[_ChecksumKey, str] = {}
        self._raster_metadata: dict[_RasterKey, AssetInspection] = {}
        self._remote_inspections: dict[tuple[str, str, str | None], AssetInspection | Exception] = {}
        self._download_wait_lock = threading.Lock()
        self._download_intervals: list[tuple[float, float]] = []
        self._inspect_work_intervals: list[tuple[float, float]] = []

    def preload_remote_inspections(
        self,
        assets: Sequence[dict[str, Any]],
        *,
        sample_pixels: bool = False,
        timeout_seconds: float = 25.0,
    ) -> int:
        """Batch-inspect COG assets on MinIO-local Ray workers via persistent driver.

        Opt-in via CUBE_QUALITY_REMOTE_INSPECT=1. Transparently falls back to local
        inspection on any transport or driver failure.
        """
        if not assets or type(self) is not QualityObjectReader:
            return 0
        from cube_split import runtime_config

        if not runtime_config.bool_option(
            runtime_config.env_text("CUBE_QUALITY_REMOTE_INSPECT", "0"),
            default=False,
        ):
            return 0
        driver_url = str(runtime_config.env_text("CUBE_WEB_RAY_PERSISTENT_DRIVER_URL", "") or "").strip().rstrip("/")
        if not driver_url:
            return 0
        token = _resolve_persistent_driver_token()
        if not token:
            return 0

        deduped: dict[tuple[str, str, str | None], dict[str, Any]] = {}
        for item in assets:
            uri = str(item.get("uri") or "").strip()
            source_format = str(item.get("source_format") or "").strip()
            checksum = str(item.get("expected_checksum") or "").strip() or None
            if not uri or source_format != "cog":
                continue
            key = (uri, source_format, checksum)
            with self._lock:
                if key in self._remote_inspections:
                    continue
            deduped[key] = {
                "uri": uri,
                "source_format": source_format,
                "expected_checksum": checksum,
                "sample_pixels": bool(sample_pixels),
            }
        if not deduped:
            return 0

        body = json.dumps(
            {"assets": list(deduped.values())},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        request = urllib.request.Request(
            f"{driver_url}/v1/driver/quality/inspect",
            data=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
                if response.status != 200:
                    return 0
                payload = json.loads(response.read().decode("utf-8"))
        except Exception as exc:
            logger.warning("quality.remote_inspect_fallback error_type=%s", type(exc).__name__)
            return 0

        results = payload.get("results")
        if not isinstance(results, list):
            return 0
        loaded = 0
        with self._lock:
            for entry in results:
                if not isinstance(entry, dict):
                    continue
                uri = str(entry.get("uri") or "")
                source_format = str(entry.get("source_format") or "cog")
                checksum = entry.get("expected_checksum")
                key = (uri, source_format, checksum if checksum else None)
                if key not in deduped:
                    continue
                if entry.get("ok") is True and isinstance(entry.get("inspection"), dict):
                    ins = entry["inspection"]
                    self._remote_inspections[key] = AssetInspection(
                        crs=ins.get("crs"),
                        sample_pixels=ins.get("sample_pixels"),
                        valid_pixels=ins.get("valid_pixels"),
                        nonzero_pixels=ins.get("nonzero_pixels"),
                        finite_pixels=ins.get("finite_pixels"),
                        non_finite_pixels=ins.get("non_finite_pixels"),
                        sample_min=ins.get("sample_min"),
                        sample_max=ins.get("sample_max"),
                    )
                    loaded += 1
                elif entry.get("ok") is False:
                    err_type = str(entry.get("error_type") or "RuntimeError")
                    err_msg = str(entry.get("error") or "remote quality inspection failed")
                    self._remote_inspections[key] = RuntimeError(f"{err_type}: {err_msg}")
                    loaded += 1
        return loaded

    def inspect(
        self,
        uri: str,
        source_format: str,
        *,
        sample_pixels: bool = False,
        sample_band_index: int = 1,
        expected_checksum: str | None = None,
    ) -> AssetInspection:
        if sample_band_index == 1:
            remote_key = (str(uri or "").strip(), str(source_format or "").strip(), expected_checksum or None)
            with self._lock:
                remote_entry = self._remote_inspections.get(remote_key)
            if remote_entry is not None:
                if isinstance(remote_entry, Exception):
                    raise remote_entry
                if not sample_pixels:
                    return AssetInspection(crs=remote_entry.crs)
                if remote_entry.sample_pixels is not None:
                    return remote_entry

        download_intervals: list[tuple[float, float]] = []

        def observe_download(started: float, ended: float) -> None:
            download_intervals.append((started, ended))

        resolve_options = {
            **self._resolve_options,
            _DOWNLOAD_INTERVAL_OBSERVER_OPTION: observe_download,
        }
        work_started: float | None = None
        try:
            local_path = Path(resolve_asset_source_path(uri, resolve_options))
            work_started = time.perf_counter()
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
        finally:
            work_ended = time.perf_counter() if work_started is not None else None
            self._record_inspect_timings(download_intervals, work_started, work_ended)

    def _record_inspect_timings(
        self,
        download_intervals: list[tuple[float, float]],
        work_started: float | None,
        work_ended: float | None,
    ) -> None:
        with self._download_wait_lock:
            self._download_intervals.extend(download_intervals)
            if (
                work_started is not None
                and work_ended is not None
                and work_ended > work_started
            ):
                self._inspect_work_intervals.append((work_started, work_ended))

    def download_wait_seconds(self) -> float:
        """Cumulative cold source download time not overlapped by inspect work."""
        with self._download_wait_lock:
            downloads = _merged_intervals(self._download_intervals)
            work = _merged_intervals(self._inspect_work_intervals)
        return _uncovered_duration(downloads, work)

    def _inspect_cog(
        self,
        path: Path,
        *,
        identity: _FileIdentity,
        sample_pixels: bool,
        sample_band_index: int,
    ) -> AssetInspection:
        key: _RasterKey = (identity, bool(sample_pixels), int(sample_band_index))
        use_process_cache = (
            self._use_process_cache
            and type(self) is QualityObjectReader
            and "_inspect_raster" not in self.__dict__
            and type(self)._inspect_raster is QualityObjectReader._inspect_raster
        )
        with self._key_lock(("raster", key)):
            cached = self._cached_raster(key)
            if cached is None and use_process_cache:
                cached = _process_cache_get(_PROCESS_RASTER_METADATA, key)
            if cached is None and not sample_pixels and (use_process_cache or self.prefetch_pixel_samples):
                sampled_key: _RasterKey = (identity, True, int(sample_band_index))
                sampled_cached = self._cached_raster(sampled_key)
                if sampled_cached is None and use_process_cache:
                    sampled_cached = _process_cache_get(_PROCESS_RASTER_METADATA, sampled_key)
                if sampled_cached is not None:
                    cached = AssetInspection(crs=sampled_cached.crs)
            if cached is not None:
                self._ensure_unchanged(path, identity)
                return cached
            self._ensure_unchanged(path, identity)
            prefetched_full: AssetInspection | None = None
            if not sample_pixels and self.prefetch_pixel_samples:
                try:
                    prefetched_full = self._inspect_raster(
                        path,
                        sample_pixels=True,
                        sample_band_index=sample_band_index,
                    )
                except Exception:
                    prefetched_full = None
            if prefetched_full is not None:
                inspection = AssetInspection(crs=prefetched_full.crs)
            else:
                inspection = self._inspect_raster(
                    path,
                    sample_pixels=sample_pixels,
                    sample_band_index=sample_band_index,
                )
            self._ensure_unchanged(path, identity)
            with self._lock:
                self._raster_metadata[key] = inspection
                if prefetched_full is not None:
                    self._raster_metadata[(identity, True, int(sample_band_index))] = prefetched_full
            if use_process_cache:
                _process_cache_put(_PROCESS_RASTER_METADATA, key, inspection)
                if prefetched_full is not None:
                    _process_cache_put(
                        _PROCESS_RASTER_METADATA,
                        (identity, True, int(sample_band_index)),
                        prefetched_full,
                    )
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
        use_process_cache = (
            self._use_process_cache
            and type(self) is QualityObjectReader
            and "_sha256_file" not in self.__dict__
            and type(self)._sha256_file is QualityObjectReader._sha256_file
        )
        with self._key_lock(("checksum", cache_key)):
            with self._lock:
                digest = self._verified_checksums.get(cache_key)
            if digest is None and use_process_cache:
                digest = _process_cache_get(_PROCESS_VERIFIED_CHECKSUMS, cache_key)
            if digest is not None:
                self._ensure_unchanged(path, identity)
                return
            self._ensure_unchanged(path, identity)
            digest = None
            if use_process_cache:
                try:
                    from cube_split.jobs.ray_partition_core import cached_source_checksum
                    sidecar = cached_source_checksum(path)
                    if sidecar is not None and sidecar[0]:
                        digest = sidecar[0]
                except Exception:
                    digest = None
            if digest is None:
                digest = self._sha256_file(path)
            self._ensure_unchanged(path, identity)
            if digest != expected_checksum:
                raise ValueError("source object checksum mismatch")
            with self._lock:
                self._verified_checksums[cache_key] = digest
            if use_process_cache:
                _process_cache_put(_PROCESS_VERIFIED_CHECKSUMS, cache_key, digest)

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
        os.environ.setdefault("GDAL_CACHEMAX", "128")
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
            use_window_grid = (
                dataset.width * dataset.height > 4_000_000
                and dataset.width >= 512
                and dataset.height >= 512
                and not dataset.overviews(sample_band_index)
            )
            if use_window_grid:
                from rasterio.windows import Window
                grid = 4
                win = 16
                row_step = max(win, (dataset.height - win) // max(1, grid - 1))
                col_step = max(win, (dataset.width - win) // max(1, grid - 1))
                chunks = []
                for gi in range(grid):
                    r0 = min(gi * row_step, dataset.height - win)
                    for gj in range(grid):
                        c0 = min(gj * col_step, dataset.width - win)
                        chunks.append(
                            dataset.read(
                                sample_band_index,
                                masked=True,
                                window=Window(c0, r0, win, win),
                            )
                        )
                sample = np.ma.stack(chunks, axis=0)
            else:
                sample = dataset.read(sample_band_index, masked=True, out_shape=(1, height, width))
            valid_mask = ~np.ma.getmaskarray(sample)
            finite_pixels = None
            non_finite_pixels = None
            sample_min = None
            sample_max = None
            try:
                valid_values = np.asarray(np.ma.getdata(sample)[valid_mask], dtype=np.float64)
                finite_mask = np.isfinite(valid_values)
                finite = valid_values[finite_mask]
                finite_pixels = int(finite.size)
                non_finite_pixels = int(valid_values.size - finite.size)
                if finite.size:
                    sample_min = float(finite.min())
                    sample_max = float(finite.max())
            except (TypeError, ValueError):
                pass
            return AssetInspection(
                crs=crs,
                sample_pixels=int(sample.size),
                valid_pixels=int(valid_mask.sum()),
                nonzero_pixels=int(((np.ma.getdata(sample) != 0) & valid_mask).sum()),
                finite_pixels=finite_pixels,
                non_finite_pixels=non_finite_pixels,
                sample_min=sample_min,
                sample_max=sample_max,
            )

    @staticmethod
    def _inspect_scientific_container(path: Path, source_format: str) -> None:
        # NetCDF4 and GDAL's HDF5 support share non-thread-safe HDF5 C state;
        # keep open/read/close and the GDAL fallback under one process-wide lock.
        with NETCDF_READ_LOCK:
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
            os.environ.setdefault("GDAL_CACHEMAX", "128")
            with rasterio.open(path) as dataset:
                if dataset.count <= 0 and not dataset.subdatasets:
                    raise ValueError("HDF5 container has no readable datasets")


def _resolve_persistent_driver_token() -> str:
    for key in (
        "CUBE_RAY_PERSISTENT_DRIVER_TOKEN",
        "CUBE_GROUP_RAY_BEARER_TOKEN",
        "CUBE_WEB_POSTPROCESS_RAY_BEARER_TOKEN",
    ):
        value = os.environ.get(key, "").strip()
        if value:
            return value
    token_path = os.environ.get("RAY_AUTH_TOKEN_PATH", "").strip()
    if token_path:
        try:
            return Path(token_path).read_text(encoding="ascii").strip()
        except OSError:
            return ""
    return ""


def quality_object_reader() -> QualityObjectReader:
    from cube_split import runtime_config
    enabled = runtime_config.bool_option(
        runtime_config.env_text("CUBE_QUALITY_PROCESS_CACHE", "0"),
        default=False,
    )
    return QualityObjectReader(use_process_cache=enabled)
