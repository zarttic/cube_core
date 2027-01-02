#!/usr/bin/env python3
from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import math
import os
import shutil
import threading
import time
from collections import OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterator, Optional
from urllib.parse import unquote, urlparse
from uuid import uuid4

import rasterio
from grid_core.sdk import CubeEncoderSDK, GridAddress
from pyproj import Transformer
from rasterio.windows import Window

from cube_split.partition.optical_products import parse_optical_asset
from cube_split.partition.product_products import parse_product_asset
from cube_split.partition.radar_products import RADAR_ASSET_EXTENSIONS, parse_radar_asset
from cube_split.runtime_config import (
    bool_option,
    minio_service_env,
    minio_settings,
)

SUPPORTED_GRID_TYPES = frozenset({"geohash", "mgrs", "isea4h"})


@dataclass
class AssetRecord:
    scene_id: str
    band: str
    path: str
    acq_time: str
    product_family: str = "unknown"
    sensor: str = "unknown"
    bbox: list[float] | None = None
    corners: list[list[float]] | None = None
    resolution: float | None = None


def _is_s3_uri(value: str) -> bool:
    return str(value or "").strip().lower().startswith("s3://")


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme.lower() != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError(f"Invalid s3 URI: {uri}")
    return parsed.netloc, parsed.path.lstrip("/")


def _bool_option(value: Any, default: bool = False) -> bool:
    return bool_option(value, default)


def _minio_service_env() -> dict[str, str]:
    return minio_service_env()


def _minio_options(options: dict[str, Any] | None = None) -> dict[str, Any]:
    cfg = minio_settings(options)
    return {
        "endpoint": cfg.endpoint,
        "access_key": cfg.access_key,
        "secret_key": cfg.secret_key,
        "secure": cfg.secure,
    }


_MINIO_CLIENT_CACHE: OrderedDict[tuple[int, str, str, str, bool], tuple[Any, Any]] = OrderedDict()
_MINIO_CLIENT_CACHE_LOCK = threading.Lock()
_MINIO_CLIENT_CACHE_MAX_SIZE = 16


def _ensure_gdal_cachemax(default_mb: str = "128") -> None:
    """Keep GDAL's block cache bounded inside containerized workers."""
    os.environ.setdefault("GDAL_CACHEMAX", default_mb)


_ensure_gdal_cachemax()


def _minio_client(options: dict[str, Any] | None = None):
    try:
        from minio import Minio
    except ModuleNotFoundError as exc:
        raise RuntimeError("MinIO source assets require `minio` package") from exc

    cfg = _minio_options(options)
    if not cfg["endpoint"] or not cfg["access_key"] or not cfg["secret_key"]:
        raise ValueError("MinIO endpoint/access-key/secret-key are required")
    key = (
        id(Minio),
        cfg["endpoint"],
        cfg["access_key"],
        cfg["secret_key"],
        bool(cfg["secure"]),
    )
    with _MINIO_CLIENT_CACHE_LOCK:
        cached = _MINIO_CLIENT_CACHE.get(key)
        if cached is not None and cached[0] is Minio:
            _MINIO_CLIENT_CACHE.move_to_end(key)
            return cached[1]
        client = Minio(
            endpoint=cfg["endpoint"],
            access_key=cfg["access_key"],
            secret_key=cfg["secret_key"],
            secure=bool(cfg["secure"]),
        )
        _MINIO_CLIENT_CACHE[key] = (Minio, client)
        _MINIO_CLIENT_CACHE.move_to_end(key)
        while len(_MINIO_CLIENT_CACHE) > _MINIO_CLIENT_CACHE_MAX_SIZE:
            _MINIO_CLIENT_CACHE.popitem(last=False)
        return client


def _clear_source_cache(cache_dir: Path) -> None:
    """Clear only a worker-owned source cache after an ENOSPC failure."""
    resolved = cache_dir.expanduser().resolve()
    if "cube_split_source_cache" not in resolved.parts or resolved in {Path("/"), Path("/tmp")}:
        raise RuntimeError(f"refusing to clear an unscoped source cache directory: {resolved}")
    shutil.rmtree(resolved, ignore_errors=True)


_SOURCE_CACHE_LOCAL_LOCKS: OrderedDict[str, threading.Lock] = OrderedDict()
_SOURCE_CACHE_LOCAL_LOCKS_GUARD = threading.Lock()
_SOURCE_CACHE_LOCAL_LOCKS_MAX_SIZE = 2048
_DOWNLOAD_INTERVAL_OBSERVER_OPTION = "_source_download_interval_observer"
DEFAULT_SOURCE_CACHE_MAX_BYTES = 8 * 1024 * 1024 * 1024
_SOURCE_CACHE_MTIME_TOUCH_INTERVAL_SECONDS = 60.0


def _source_cache_max_bytes() -> int:
    raw = os.environ.get("CUBE_SOURCE_CACHE_MAX_BYTES", "")
    text = str(raw).strip()
    if not text:
        return DEFAULT_SOURCE_CACHE_MAX_BYTES
    try:
        value = int(text)
    except ValueError:
        return DEFAULT_SOURCE_CACHE_MAX_BYTES
    return max(0, value)


def _source_cache_local_lock(path: Path) -> threading.Lock:
    """Serialize same-process callers before taking the cross-process flock."""
    key = str(path)
    with _SOURCE_CACHE_LOCAL_LOCKS_GUARD:
        lock = _SOURCE_CACHE_LOCAL_LOCKS.get(key)
        if lock is not None:
            _SOURCE_CACHE_LOCAL_LOCKS.move_to_end(key)
            return lock
        if len(_SOURCE_CACHE_LOCAL_LOCKS) > _SOURCE_CACHE_LOCAL_LOCKS_MAX_SIZE:
            prune_target = _SOURCE_CACHE_LOCAL_LOCKS_MAX_SIZE // 2
            for existing_key, existing_lock in list(_SOURCE_CACHE_LOCAL_LOCKS.items()):
                if len(_SOURCE_CACHE_LOCAL_LOCKS) <= prune_target:
                    break
                if not existing_lock.locked():
                    del _SOURCE_CACHE_LOCAL_LOCKS[existing_key]
        lock = threading.Lock()
        _SOURCE_CACHE_LOCAL_LOCKS[key] = lock
        return lock


def _evict_source_cache_if_needed(
    cache_dir: Path,
    *,
    max_bytes: int | None = None,
    protected_paths: set[Path] | None = None,
) -> int:
    """Evict oldest unlocked cached files down to 75% of max_bytes when over cap."""
    cap = _source_cache_max_bytes() if max_bytes is None else max(0, int(max_bytes))
    if cap <= 0:
        return 0
    try:
        resolved = cache_dir.expanduser().resolve()
    except OSError:
        return 0
    if "cube_split_source_cache" not in resolved.parts or resolved in {Path("/"), Path("/tmp")}:
        return 0
    low_watermark = int(cap * 0.75)
    protected: set[Path] = set()
    for p in protected_paths or ():
        try:
            protected.add(p.expanduser().resolve())
        except OSError:
            pass
    candidates: list[tuple[int, int, Path]] = []
    total_bytes = 0
    try:
        for root, _dirs, files in os.walk(resolved):
            root_path = Path(root)
            for name in files:
                if name.endswith((".lock", ".part", ".tmp")):
                    continue
                entry = root_path / name
                try:
                    if entry.is_symlink():
                        continue
                    st = entry.stat()
                except OSError:
                    continue
                total_bytes += int(st.st_size)
                if not name.endswith(".identity"):
                    candidates.append((int(st.st_mtime_ns), int(st.st_size), entry))
    except OSError:
        return 0
    if total_bytes <= cap:
        return 0
    candidates.sort(key=lambda item: (item[0], str(item[2])))
    cache_lock_path = cache_dir.parent / f".{cache_dir.name}.cache.lock"
    evicted = 0
    for _mtime_ns, file_size, candidate in candidates:
        if total_bytes <= low_watermark:
            break
        try:
            resolved_candidate = candidate.resolve()
        except OSError:
            continue
        if resolved_candidate in protected:
            continue
        lock_path = _cache_lock_path_for_target(candidate)
        local_lock = _source_cache_local_lock(lock_path)
        if not local_lock.acquire(blocking=False):
            continue
        try:
            try:
                lock_path.parent.mkdir(parents=True, exist_ok=True)
                lock_fh = lock_path.open("a+")
            except OSError:
                continue
            try:
                try:
                    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    continue
                try:
                    try:
                        cache_lock_fh = cache_lock_path.open("a+")
                    except OSError:
                        continue
                    try:
                        try:
                            fcntl.flock(cache_lock_fh.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                        except OSError:
                            continue
                        try:
                            sidecar = _identity_sidecar_path(candidate)
                            sidecar_size = 0
                            try:
                                sidecar_size = int(sidecar.stat().st_size)
                            except OSError:
                                pass
                            try:
                                current_stat = candidate.stat()
                                if int(current_stat.st_mtime_ns) > _mtime_ns:
                                    continue
                                actual_size = int(current_stat.st_size)
                            except OSError:
                                actual_size = file_size
                            try:
                                candidate.unlink(missing_ok=True)
                                evicted += 1
                                total_bytes = max(0, total_bytes - actual_size)
                            except OSError:
                                continue
                            try:
                                sidecar.unlink(missing_ok=True)
                                total_bytes = max(0, total_bytes - sidecar_size)
                            except OSError:
                                pass
                            try:
                                candidate.parent.rmdir()
                            except OSError:
                                pass
                        finally:
                            try:
                                fcntl.flock(cache_lock_fh.fileno(), fcntl.LOCK_UN)
                            except OSError:
                                pass
                    finally:
                        cache_lock_fh.close()
                finally:
                    try:
                        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass
            finally:
                lock_fh.close()
        finally:
            local_lock.release()
    return evicted


DEFAULT_SOURCE_CACHE_RANGE_THRESHOLD_BYTES = 8 * 1024 * 1024
DEFAULT_SOURCE_CACHE_RANGE_WORKERS = 4
_SOURCE_CACHE_RANGE_READ_BYTES = 1024 * 1024


def _source_cache_range_threshold() -> int:
    raw = os.environ.get("CUBE_SOURCE_CACHE_RANGE_THRESHOLD_BYTES", "")
    try:
        value = int(raw) if raw else DEFAULT_SOURCE_CACHE_RANGE_THRESHOLD_BYTES
    except ValueError:
        value = DEFAULT_SOURCE_CACHE_RANGE_THRESHOLD_BYTES
    return max(1, value)


def _source_cache_range_workers() -> int:
    raw = os.environ.get("CUBE_SOURCE_CACHE_RANGE_WORKERS", "")
    try:
        value = int(raw) if raw else DEFAULT_SOURCE_CACHE_RANGE_WORKERS
    except ValueError:
        value = DEFAULT_SOURCE_CACHE_RANGE_WORKERS
    return max(2, min(4, value))


def _download_source_with_ranges(
    minio_client: Any,
    bucket: str,
    key: str,
    temporary: Path,
    *,
    size: int,
    etag: str,
) -> None:
    """Download one large immutable object with parallel If-Match Range GETs."""
    if_match = f'"{etag}"'
    worker_count = max(1, min(_source_cache_range_workers(), int(size)))
    base, remainder = divmod(int(size), worker_count)
    parts: list[tuple[int, int]] = []
    offset = 0
    for index in range(worker_count):
        length = base + (1 if index < remainder else 0)
        if length > 0:
            parts.append((offset, length))
            offset += length
    if not parts:
        raise OSError(errno.EIO, "range download has no byte ranges")

    def fetch_part(part: tuple[int, int]) -> None:
        offset, length = part
        response = None
        try:
            response = minio_client.get_object(
                bucket,
                key,
                offset=offset,
                length=length,
                request_headers={"If-Match": if_match},
            )
            status = getattr(response, "status", None)
            if status is not None:
                try:
                    status_code = int(status)
                except (TypeError, ValueError):
                    status_code = -1
                if status_code != 206:
                    raise OSError(errno.EIO, f"unexpected range GET status: {status}")
            with temporary.open("r+b") as stream:
                stream.seek(offset)
                remaining = length
                while remaining > 0:
                    chunk = response.read(min(_SOURCE_CACHE_RANGE_READ_BYTES, remaining))
                    if not chunk:
                        raise OSError(errno.EIO, "range GET returned a short body")
                    view = memoryview(chunk)
                    while view:
                        written = stream.write(view)
                        if written is None or written <= 0:
                            raise OSError(errno.EIO, "range download short write")
                        view = view[written:]
                    remaining -= len(chunk)
        finally:
            if response is not None:
                try:
                    response.close()
                except Exception:
                    pass
                release = getattr(response, "release_conn", None)
                if callable(release):
                    try:
                        release()
                    except Exception:
                        pass

    try:
        with temporary.open("wb") as stream:
            stream.truncate(int(size))
        with ThreadPoolExecutor(max_workers=len(parts), thread_name_prefix="source-cache-range") as pool:
            futures = [pool.submit(fetch_part, part) for part in parts]
            for future in futures:
                future.result()
        if temporary.stat().st_size != int(size):
            raise OSError(errno.EIO, "range download size mismatch")
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _download_source_object(
    minio_client: Any,
    bucket: str,
    key: str,
    temporary: Path,
    *,
    size: int,
    etag: str,
) -> None:
    if (
        int(size) > 0
        and int(size) >= _source_cache_range_threshold()
        and etag
        and callable(getattr(minio_client, "get_object", None))
    ):
        _download_source_with_ranges(
            minio_client,
            bucket,
            key,
            temporary,
            size=int(size),
            etag=etag,
        )
        return
    minio_client.fget_object(bucket, key, str(temporary))


def cache_source_cog(
    cog_uri: str,
    cache_dir: Path,
    minio_client: Any,
    bucket: str,
    *,
    metrics: dict[str, Any] | None = None,
    download_interval_observer: Callable[[float, float], None] | None = None,
) -> Path:
    """Cache one loader-owned COG locally without altering its content."""
    parsed = urlparse(cog_uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise ValueError(f"invalid source COG URI: {cog_uri}")
    source_bucket = parsed.netloc
    key = unquote(parsed.path).lstrip("/")
    cache_dir.mkdir(parents=True, exist_ok=True)
    uri_digest = hashlib.sha256(cog_uri.encode("utf-8")).hexdigest()
    target = cache_dir / uri_digest / Path(key).name
    target.parent.mkdir(parents=True, exist_ok=True)
    # Keep both target and root coordination inodes outside cache_dir: ENOSPC
    # cleanup removes cache_dir, and deleting lock files would let a waiter
    # recreate a new inode and download the same immutable object twice.
    lock_path = _cache_lock_path_for_target(target)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    cache_lock_path = cache_dir.parent / f".{cache_dir.name}.cache.lock"
    cache_started = time.perf_counter()
    cache_hit = False
    download_elapsed = 0.0
    with _source_cache_local_lock(lock_path), lock_path.open("a+") as lock, cache_lock_path.open("a+") as cache_lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        # Acquire the shared root lock only after the target lock.  This keeps
        # the lock order deadlock-free when an ENOSPC retry upgrades to an
        # exclusive purge lock while another target is finishing a download.
        fcntl.flock(cache_lock.fileno(), fcntl.LOCK_SH)
        try:
            remote_stat = minio_client.stat_object(source_bucket, key)
            remote_identity = _object_identity(remote_stat)
            try:
                remote_size = int(getattr(remote_stat, "size", 0) or 0)
            except (TypeError, ValueError):
                remote_size = 0
            remote_etag = str(getattr(remote_stat, "etag", "") or "").strip().strip('"')
            identity = _read_identity_sidecar(target) if target.exists() else {}
            local_ref = str(identity.get("local") or "")
            cache_hit = False
            if target.exists() and remote_identity and identity.get("remote") == remote_identity:
                try:
                    current_stat = _local_stat_identity(target)
                except OSError:
                    current_stat = ""
                # The cache file is immutable between atomic replaces; a
                # matching stat fingerprint proves the bytes described by the
                # sidecar without rereading the whole source.
                if current_stat and identity.get("stat") == current_stat:
                    cache_hit = True
                elif local_ref:
                    # Legacy sidecar (or metadata-only change): content was not
                    # fingerprinted yet, so verify it once and store the cheap
                    # stat identity for all later hits.
                    try:
                        cache_hit = _local_file_identity(target) == local_ref
                    except OSError:
                        cache_hit = False
                    if cache_hit:
                        _write_identity_sidecar(
                            target,
                            remote=remote_identity,
                            local=local_ref,
                            stat=current_stat,
                        )
            if cache_hit:
                # Throttled LRU touch: update sidecar stat fingerprint in
                # lockstep so subsequent stat-based hits stay valid.
                try:
                    target_stat = target.stat()
                    if time.time() - target_stat.st_mtime > _SOURCE_CACHE_MTIME_TOUCH_INTERVAL_SECONDS:
                        os.utime(target, None)
                        _write_identity_sidecar(
                            target,
                            remote=remote_identity,
                            local=local_ref,
                            stat=_local_stat_identity(target),
                        )
                except OSError:
                    pass
            if not cache_hit:
                target.unlink(missing_ok=True)
                _identity_sidecar_path(target).unlink(missing_ok=True)
                temporary = target.with_suffix(f"{target.suffix}.part")
                download_started = time.perf_counter()

                def _download_once() -> None:
                    transfer_started = time.perf_counter()
                    try:
                        _download_source_object(
                            minio_client,
                            source_bucket,
                            key,
                            temporary,
                            size=remote_size,
                            etag=remote_etag,
                        )
                    finally:
                        if download_interval_observer is not None:
                            download_interval_observer(transfer_started, time.perf_counter())

                try:
                    _download_once()
                except OSError as exc:
                    if exc.errno != errno.ENOSPC:
                        raise
                    # Worker-local loader cache is disposable; reclaim a stale cache once.
                    temporary.unlink(missing_ok=True)
                    fcntl.flock(cache_lock.fileno(), fcntl.LOCK_UN)
                    fcntl.flock(cache_lock.fileno(), fcntl.LOCK_EX)
                    _clear_source_cache(cache_dir)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    _download_once()
                download_elapsed = time.perf_counter() - download_started
                temporary.replace(target)
                # Hash lazily: preview/quality caches never need a content
                # digest, while entity/carbon checksum callers compute and
                # persist it once through cached_source_checksum().
                _write_identity_sidecar(
                    target,
                    remote=remote_identity,
                    stat=_local_stat_identity(target),
                )
        finally:
            # Release the target lock before the root lock so a purge cannot
            # unlink a lock file that is still held by a completed operation.
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            fcntl.flock(cache_lock.fileno(), fcntl.LOCK_UN)
    if not cache_hit:
        _evict_source_cache_if_needed(
            cache_dir,
            protected_paths={target, _identity_sidecar_path(target)},
        )
    if metrics is not None:
        metrics.update({
            "cache_hit": cache_hit,
            "cache_elapsed_sec": round(time.perf_counter() - cache_started, 6),
            "download_elapsed_sec": round(download_elapsed, 6),
        })
    return target


def _object_identity(stat: Any) -> str:
    etag = str(getattr(stat, "etag", "") or "").strip().strip('"')
    if etag:
        return f"etag:{etag}"
    # Last-modified and size-only identities cannot prove that the remote bytes
    # are unchanged.  Disable cache reuse when MinIO cannot provide an ETag.
    return ""


def _identity_sidecar_path(target: Path) -> Path:
    return target.with_name(f"{target.name}.identity")


def _read_identity_sidecar(target: Path) -> dict[str, str]:
    sidecar = _identity_sidecar_path(target)
    if not sidecar.exists():
        return {}
    text = sidecar.read_text(encoding="utf-8").strip()
    if not text:
        return {}
    if "=" not in text:
        return {"remote": text}
    values: dict[str, str] = {}
    for line in text.splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if key and value:
            values[key] = value
    return values


def _write_identity_sidecar(target: Path, **identity: str) -> None:
    sidecar = _identity_sidecar_path(target)
    lines = [f"{key}={value}" for key, value in sorted(identity.items()) if value]
    temporary = sidecar.with_name(f"{sidecar.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        temporary.write_text("\n".join(lines), encoding="utf-8")
        temporary.replace(sidecar)
    finally:
        temporary.unlink(missing_ok=True)


def _local_file_identity(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"sha256:{digest.hexdigest()}"


def _stat_identity_from_stat(stat: os.stat_result) -> str:
    return f"stat:{stat.st_dev}:{stat.st_ino}:{stat.st_size}:{stat.st_mtime_ns}:{stat.st_ctime_ns}"


def _local_stat_identity(path: Path) -> str:
    """Cheap identity for an immutable cache file between atomic replaces."""
    return _stat_identity_from_stat(path.stat())


def _cache_lock_path_for_target(target: Path) -> Path:
    """Match the lock path shared with ``cache_source_cog`` for one target."""
    cache_dir = target.parent.parent
    return cache_dir.parent / f".{cache_dir.name}.locks" / f"{target.parent.name}.lock"


def _compute_cached_source_checksum(path: Path) -> tuple[str, int, bool] | None:
    """Verify or compute the digest of one cache target while holding its lock."""
    try:
        identity = _read_identity_sidecar(path)
        if not identity:
            return None
        stat = path.stat()
        stat_identity = _stat_identity_from_stat(stat)
    except OSError:
        return None
    remote = str(identity.get("remote") or "")
    local_ref = str(identity.get("local") or "")
    if local_ref.startswith("sha256:"):
        if identity.get("stat") == stat_identity:
            return local_ref[len("sha256:"):], int(stat.st_size), True
        try:
            observed = _local_file_identity(path)
            current = path.stat()
        except OSError:
            return None
        if observed != local_ref:
            return None
        current_identity = _stat_identity_from_stat(current)
        if current_identity != stat_identity:
            return None
        _write_identity_sidecar(path, remote=remote, local=local_ref, stat=current_identity)
        return local_ref[len("sha256:"):], int(current.st_size), False
    stat_ref = str(identity.get("stat") or "")
    if stat_ref and stat_ref != stat_identity:
        # The target changed outside the cache lock; never bless those bytes.
        return None
    try:
        observed = _local_file_identity(path)
        after = path.stat()
    except OSError:
        return None
    if _stat_identity_from_stat(after) != stat_identity:
        return None
    _write_identity_sidecar(path, remote=remote, local=observed, stat=stat_identity)
    return observed[len("sha256:"):], int(stat.st_size), False


def cached_source_checksum(path: Path) -> tuple[str, int, bool] | None:
    """Return (sha256, size, reused) for a cache file, computing lazily once.

    ``reused`` is true only when the sidecar already held a verified digest for
    the unchanged stat fingerprint; a freshly computed digest is persisted
    under the same per-target lock as ``cache_source_cog`` so sibling worker
    processes reuse it without hashing the immutable source again.
    """
    if not _identity_sidecar_path(path).exists():
        return None
    try:
        identity = _read_identity_sidecar(path)
        stat = path.stat()
    except OSError:
        return None
    local_ref = str(identity.get("local") or "")
    if local_ref.startswith("sha256:") and identity.get("stat") == _stat_identity_from_stat(stat):
        return local_ref[len("sha256:"):], int(stat.st_size), True
    lock_path = _cache_lock_path_for_target(path)
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with _source_cache_local_lock(lock_path), lock_path.open("a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                return _compute_cached_source_checksum(path)
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    except OSError:
        return _compute_cached_source_checksum(path)


def cached_source_sha256(path: Path) -> tuple[str, int] | None:
    """Return (sha256, size) for a cached source file, computing lazily once."""
    record = cached_source_checksum(path)
    if record is None:
        return None
    return record[0], record[1]


def create_unique_run_dir(output_dir: Path, *, prefix: str = "run") -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    base = time.strftime(f"{prefix}_%Y%m%d_%H%M%S")
    for suffix in ("", *(f"_{idx:02d}" for idx in range(1, 100))):
        run_dir = output_dir / f"{base}{suffix}"
        try:
            run_dir.mkdir(parents=False, exist_ok=False)
            return run_dir
        except FileExistsError:
            continue
    fallback = output_dir / f"{base}_{uuid4().hex[:8]}"
    fallback.mkdir(parents=False, exist_ok=False)
    return fallback


def resolve_asset_source_path(source_uri: str, options: dict[str, Any] | None = None) -> str:
    text = str(source_uri or "").strip()
    if not text:
        raise ValueError("source_uri is required")
    if not _is_s3_uri(text):
        return text
    cache_root = Path(
        str(
            (options or {}).get("source_cache_dir")
            or os.environ.get("CUBE_SOURCE_CACHE_DIR")
            or "/tmp/cube_split_source_cache"
        )
    )
    bucket = str(minio_settings(options).bucket)
    if not bucket:
        raise ValueError("MinIO bucket is required for loader COG cache")
    observer = (options or {}).get(_DOWNLOAD_INTERVAL_OBSERVER_OPTION)
    if callable(observer):
        cached = cache_source_cog(
            text,
            cache_root,
            _minio_client(options),
            bucket,
            download_interval_observer=observer,
        )
    else:
        cached = cache_source_cog(text, cache_root, _minio_client(options), bucket)
    return str(cached.resolve())


def _load_manifest_records(manifest_path: Path, default_data_type: str) -> list[AssetRecord]:
    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifest file not found: {manifest_path}")
    suffix = manifest_path.suffix.lower()
    if suffix == ".jsonl":
        rows = [json.loads(line) for line in manifest_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    elif suffix == ".json":
        loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
        if isinstance(loaded, list):
            rows = loaded
        elif isinstance(loaded, dict):
            rows = loaded.get("assets")
            if not isinstance(rows, list):
                raise ValueError("manifest.json object must contain an `assets` array")
        else:
            raise ValueError("manifest.json must contain a JSON array or object")
    else:
        raise ValueError("manifest file must be .jsonl or .json")

    records: list[AssetRecord] = []
    base_dir = manifest_path.parent
    for idx, row in enumerate(rows, start=1):
        if not isinstance(row, dict):
            raise ValueError(f"Invalid manifest row #{idx}: expected object")
        source_uri = str(row.get("source_uri") or "").strip()
        scene_id = str(row.get("scene_id") or "").strip()
        acq_time = str(row.get("acq_time") or "").strip()
        sensor = str(row.get("sensor") or "").strip()
        product_family = str(row.get("product_family") or row.get("product_type") or "").strip()
        resolution = _manifest_resolution(row)
        bands_raw = row.get("bands")
        bands: list[str] = []
        if isinstance(bands_raw, list):
            bands = [str(item).strip().lower() for item in bands_raw if str(item).strip()]
        if not bands:
            fallback_band = str(row.get("band") or row.get("variable") or row.get("polarization") or "").strip().lower()
            if fallback_band:
                bands = [fallback_band]
        corners = row.get("corners")
        if not source_uri or not scene_id or not acq_time or not bands or not sensor or not product_family or resolution is None:
            raise ValueError(
                f"Invalid manifest row #{idx}: required fields are source_uri, scene_id, acq_time, sensor, product_family, resolution, and one of bands/band/variable/polarization"
            )
        if not isinstance(corners, list) or len(corners) != 4:
            raise ValueError(f"Invalid manifest row #{idx}: `corners` must be a list of 4 [lon, lat] points")
        parsed_corners: list[list[float]] = []
        for point in corners:
            if not isinstance(point, (list, tuple)) or len(point) != 2:
                raise ValueError(f"Invalid manifest row #{idx}: each corner must be [lon, lat]")
            lon = float(point[0])
            lat = float(point[1])
            if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0):
                raise ValueError(f"Invalid manifest row #{idx}: corner coordinate out of range")
            parsed_corners.append([lon, lat])
        lons = [p[0] for p in parsed_corners]
        lats = [p[1] for p in parsed_corners]
        bbox = [min(lons), min(lats), max(lons), max(lats)]
        datetime.fromisoformat(acq_time.replace("Z", "+00:00"))
        if _is_s3_uri(source_uri):
            path_text = source_uri
        else:
            path = Path(source_uri)
            if not path.is_absolute():
                path = (base_dir / path).resolve()
            path_text = str(path)
        data_type = str(row.get("data_type") or default_data_type).strip().lower()
        if data_type not in {"optical", "product", "radar"}:
            raise ValueError(f"Invalid manifest row #{idx}: unsupported data_type={data_type!r}")
        for band in bands:
            records.append(
                AssetRecord(
                    scene_id=scene_id,
                    band=band,
                    path=path_text,
                    acq_time=acq_time,
                    product_family=product_family.lower(),
                    sensor=sensor.lower(),
                    bbox=bbox,
                    corners=parsed_corners,
                    resolution=resolution,
                )
            )
    return records


def build_manifest(
    input_dir: Path,
    product_family: str = "auto",
    data_type: str = "optical",
    manifest_path: Path | None = None,
) -> list[AssetRecord]:
    if manifest_path is not None:
        return _load_manifest_records(manifest_path, default_data_type=data_type)
    records: list[AssetRecord] = []
    asset_suffixes = RADAR_ASSET_EXTENSIONS if data_type == "radar" else {".tif", ".tiff"}
    asset_paths = sorted(path for path in input_dir.rglob("*") if path.is_file() and path.suffix.lower() in asset_suffixes)
    for asset_path in asset_paths:
        if data_type == "product":
            metadata = parse_product_asset(asset_path)
        elif data_type == "radar":
            metadata = parse_radar_asset(asset_path)
        else:
            metadata = parse_optical_asset(asset_path, product_family=product_family)
        records.append(
            AssetRecord(
                scene_id=metadata.scene_id,
                band=metadata.band,
                path=str(asset_path.resolve()),
                acq_time=metadata.acq_time.isoformat().replace("+00:00", "Z"),
                product_family=metadata.product_family,
                sensor=metadata.sensor,
            )
        )
    return records


def _manifest_resolution(row: dict[str, Any]) -> float | None:
    value = row.get("resolution")
    if value is None or value == "":
        return None
    try:
        resolution = float(str(value).lower().replace("m", "").strip())
    except ValueError:
        return None
    if resolution > 0:
        return resolution
    return None


def _prepare_actor_source_groups(
    task_groups: list[list[dict]],
    *,
    cache_dir: Path,
    source_options: dict[str, Any],
) -> list[list[dict]]:
    bucket = str(source_options.get("bucket") or "")
    if not bucket:
        raise ValueError("MinIO bucket is required for loader COG cache")
    client = _minio_client(source_options)
    local_paths: dict[str, str] = {}
    prepared_groups: list[list[dict]] = []
    for group in task_groups:
        if not group:
            continue
        source_uri = str(group[0]["asset_path"])
        local_path = local_paths.get(source_uri)
        if local_path is None:
            local_path = str(cache_source_cog(source_uri, cache_dir, client, bucket))
            local_paths[source_uri] = local_path
        prepared_groups.append([{**row, "asset_path": local_path, "source_asset_path": source_uri} for row in group])
    return prepared_groups


# PROJ counts interior points, excluding the two corners on each edge.
_DENSIFY_POINTS = 19


def _canonical_lon_bounds(min_lon: float, max_lon: float) -> tuple[float, float]:
    start = float(min_lon)
    end = float(max_lon)
    if end < start:
        end += 360.0
    if end - start >= 360.0 - 1e-9:
        return -180.0, 180.0
    shift = math.floor((start + 180.0) / 360.0) * 360.0
    return start - shift, end - shift


def _longitude_intersection(
    a_min: float,
    a_max: float,
    b_min: float,
    b_max: float,
) -> tuple[float, float] | None:
    a_start, a_end = _canonical_lon_bounds(a_min, a_max)
    b_start, b_end = _canonical_lon_bounds(b_min, b_max)
    best: tuple[float, float] | None = None
    for shift in (-360.0, 0.0, 360.0):
        low = max(a_start, b_start + shift)
        high = min(a_end, b_end + shift)
        if high - low > 1e-12 and (best is None or high - low > best[1] - best[0]):
            best = (low, high)
    if best is None:
        return None
    return _canonical_lon_bounds(best[0], best[1])


def _wgs84_lon_segments(min_lon: float, max_lon: float) -> list[tuple[float, float]]:
    start, end = _canonical_lon_bounds(min_lon, max_lon)
    if end <= 180.0:
        return [(start, end)]
    return [(start, 180.0), (-180.0, end - 360.0)]


def _dataset_bounds_wgs84(ds: rasterio.DatasetReader) -> tuple[float, float, float, float]:
    b = ds.bounds
    if ds.crs and str(ds.crs).upper() != "EPSG:4326":
        transformer = Transformer.from_crs(ds.crs, "EPSG:4326", always_xy=True)
        west, south, east, north = transformer.transform_bounds(
            b.left, b.bottom, b.right, b.top, densify_pts=_DENSIFY_POINTS, errcheck=True
        )
        west, east = _canonical_lon_bounds(west, east)
        return west, south, east, north
    return b.left, b.bottom, b.right, b.top


def _bbox_intersection(
    a: list[float] | tuple[float, float, float, float],
    b: list[float] | tuple[float, float, float, float],
) -> tuple[float, float, float, float] | None:
    min_lat = max(float(a[1]), float(b[1]))
    max_lat = min(float(a[3]), float(b[3]))
    if min_lat >= max_lat:
        return None
    lon_bounds = _longitude_intersection(float(a[0]), float(a[2]), float(b[0]), float(b[2]))
    if lon_bounds is None:
        return None
    min_lon, max_lon = lon_bounds
    return min_lon, min_lat, max_lon, max_lat


def _group_tasks_for_local_processing(
    tasks: list[dict],
    split_by_space_prefix: bool = False,
) -> list[list[dict]]:
    grouped: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for task in tasks:
        asset_path = str(task["asset_path"])
        prefix = str(task.get("space_code_prefix") or "") if split_by_space_prefix else ""
        grouped[(asset_path, prefix)].append(task)
    return [
        sorted(rows, key=lambda row: row["space_code"])
        for _, rows in sorted(grouped.items(), key=lambda item: item[0])
    ]


def _prepare_task_rows_for_partitioning(
    tasks: list[dict],
    partition_prefix_len: int,
    time_granularity: str,
) -> list[dict]:
    prefix_len = max(1, int(partition_prefix_len))
    time_format = {
        "year": "%Y",
        "month": "%Y%m",
        "day": "%Y%m%d",
        "hour": "%Y%m%d%H",
        "minute": "%Y%m%d%H%M",
        "second": "%Y%m%d%H%M%S",
    }[time_granularity]

    task_rows: list[dict] = []
    for task in tasks:
        row = dict(task)
        row["space_code_prefix"] = row["space_code"][:prefix_len]
        row["time_bucket"] = datetime.fromisoformat(row["acq_time"].replace("Z", "+00:00")).astimezone(UTC).strftime(time_format)
        task_rows.append(row)
    return task_rows


def _st_time_granularity(time_granularity: str) -> str:
    # Product rows retain annual business buckets, while the frozen SDK has no
    # yearly ST code. Encode the acquisition day in the ST address instead.
    return "day" if time_granularity == "year" else time_granularity


def _cover_codes(
    sdk: CubeEncoderSDK,
    grid_type: str,
    grid_level: int,
    cover_mode: str,
    min_lon: float,
    min_lat: float,
    max_lon: float,
    max_lat: float,
    bbox_cache: dict[str, list[float]],
) -> list[tuple[GridAddress, list[float]]]:
    covered: list[tuple[GridAddress, list[float]]] = []
    seen: set[str] = set()
    for segment_min_lon, segment_max_lon in _wgs84_lon_segments(min_lon, max_lon):
        cells = sdk.cover_compact(
            grid_type=grid_type,
            requested_grid_level=grid_level,
            cover_mode=cover_mode,
            bbox=[segment_min_lon, min_lat, segment_max_lon, max_lat],
            crs="EPSG:4326",
        )
        for cell in cells:
            cache_key = cell.topology_code or f"{cell.grid_type}:{cell.grid_level}:{cell.space_code}"
            if cache_key in seen:
                continue
            seen.add(cache_key)
            covered.append((cell, cell.bbox))
    return covered


def build_grid_tasks_driver(
    assets: list[AssetRecord],
    grid_type: str,
    grid_level: int,
    cover_mode: str,
    max_cells_per_asset: int,
) -> list[dict]:
    grid_type = str(grid_type or "").strip().lower()
    if grid_type not in SUPPORTED_GRID_TYPES:
        raise ValueError(f"Unsupported production grid_type: {grid_type}")

    sdk = CubeEncoderSDK()
    bbox_cache: dict[str, list[float]] = {}
    geometry_cache: dict[str, dict[str, object]] = {}
    scene_cover_cache: dict[tuple[str, float, float, float, float], list[tuple[GridAddress, list[float]]]] = {}
    tasks: list[dict] = []

    for asset in assets:
        if asset.bbox is not None:
            min_lon, min_lat, max_lon, max_lat = map(float, asset.bbox)
        else:
            with rasterio.open(resolve_asset_source_path(asset.path)) as ds:
                min_lon, min_lat, max_lon, max_lat = _dataset_bounds_wgs84(ds)

        scene_cover_key = (asset.scene_id, float(min_lon), float(min_lat), float(max_lon), float(max_lat))
        cells = scene_cover_cache.get(scene_cover_key)
        if cells is None:
            cells = _cover_codes(
                sdk=sdk,
                grid_type=grid_type,
                grid_level=grid_level,
                cover_mode=cover_mode,
                min_lon=min_lon,
                min_lat=min_lat,
                max_lon=max_lon,
                max_lat=max_lat,
                bbox_cache=bbox_cache,
            )
            scene_cover_cache[scene_cover_key] = cells

        for cell, cb in cells:
            cache_key = cell.topology_code or f"{cell.grid_type}:{cell.grid_level}:{cell.space_code}"
            cell_geom = geometry_cache.get(cache_key)
            if cell_geom is None:
                cell_geom = sdk.code_to_geometry(address=cell)
                geometry_cache[cache_key] = cell_geom
            tasks.append(
                {
                    "scene_id": asset.scene_id,
                    "band": asset.band,
                    "asset_path": asset.path,
                    "acq_time": asset.acq_time,
                    "grid_type": grid_type,
                    "grid_level": int(cell.grid_level),
                    "space_code": cell.space_code,
                    "topology_code": cell.topology_code,
                    "cell_min_lon": float(cb[0]),
                    "cell_min_lat": float(cb[1]),
                    "cell_max_lon": float(cb[2]),
                    "cell_max_lat": float(cb[3]),
                    "cell_geom": cell_geom,
                    "cover_mode": cover_mode,
                    "resolution": asset.resolution,
                }
            )
    return tasks


def _wgs84_to_dataset_bounds(
    ds: rasterio.DatasetReader,
    min_lon: float,
    min_lat: float,
    max_lon: float,
    max_lat: float,
    transformer: Transformer | None = None,
) -> tuple[float, float, float, float]:
    start_lon = float(min_lon)
    end_lon = float(max_lon)
    if end_lon < start_lon:
        end_lon += 360.0
    if transformer is None:
        if ds.crs and str(ds.crs).upper() != "EPSG:4326":
            transformer = Transformer.from_crs("EPSG:4326", ds.crs, always_xy=True)
        else:
            return start_lon, float(min_lat), end_lon, float(max_lat)

    bounds = [
        transformer.transform_bounds(west, min_lat, east, max_lat, densify_pts=_DENSIFY_POINTS, errcheck=True)
        for west, east in _wgs84_lon_segments(start_lon, end_lon)
    ]
    if len(bounds) == 1:
        return bounds[0]
    first, second = bounds
    return (min(first[0], second[0]), min(first[1], second[1]),
            max(first[2], second[2]), max(first[3], second[3]))


def _safe_window_from_bounds(ds: rasterio.DatasetReader, left: float, bottom: float, right: float, top: float) -> Optional[Window]:
    if not (left < right and bottom < top):
        return None

    win = rasterio.windows.from_bounds(left=left, bottom=bottom, right=right, top=top, transform=ds.transform)
    col_start = max(0.0, float(win.col_off))
    row_start = max(0.0, float(win.row_off))
    col_stop = min(float(ds.width), float(win.col_off) + float(win.width))
    row_stop = min(float(ds.height), float(win.row_off) + float(win.height))
    if not (col_start < col_stop and row_start < row_stop):
        return None

    rounded = Window(
        col_off=col_start,
        row_off=row_start,
        width=col_stop - col_start,
        height=row_stop - row_start,
    ).round_offsets().round_lengths()

    col_off = max(0, int(rounded.col_off))
    row_off = max(0, int(rounded.row_off))
    col_end = min(ds.width, int(rounded.col_off) + int(rounded.width))
    row_end = min(ds.height, int(rounded.row_off) + int(rounded.height))
    width = col_end - col_off
    height = row_end - row_off

    if width <= 0 or height <= 0:
        return None
    return Window(col_off=col_off, row_off=row_off, width=width, height=height)


def process_partition(rows: Iterator[Any], time_granularity: str, include_sample_mean: bool = True) -> Iterator[dict]:
    sdk = CubeEncoderSDK()
    st_cache: dict[str, str] = {}

    open_path: str | None = None
    open_ds: rasterio.DatasetReader | None = None
    ds_bounds_wgs84: tuple[float, float, float, float] | None = None
    ds_wgs84_to_native: Transformer | None = None

    try:
        for row in rows:
            if open_path != row.asset_path:
                if open_ds is not None:
                    open_ds.close()
                _ensure_gdal_cachemax()
                local_asset_path = resolve_asset_source_path(row.asset_path)
                open_ds = rasterio.open(local_asset_path)
                open_path = row.asset_path
                ds_bounds_wgs84 = None
                ds_wgs84_to_native = None

            assert open_ds is not None

            acq_dt = datetime.fromisoformat(row.acq_time.replace("Z", "+00:00"))
            st_key = "%s|%d|%s|%s|%s|%s" % (
                row.grid_type,
                row.grid_level,
                row.space_code,
                getattr(row, "topology_code", None),
                row.acq_time,
                time_granularity,
            )
            if st_key in st_cache:
                st_code = st_cache[st_key]
            else:
                address = GridAddress(
                    grid_type=row.grid_type,
                    grid_level=int(row.grid_level),
                    space_code=row.space_code,
                    topology_code=getattr(row, "topology_code", None),
                )
                st_code = sdk.generate_st_code(
                    address=address,
                    timestamp=acq_dt,
                    time_granularity=_st_time_granularity(time_granularity),
                ).st_code
                st_cache[st_key] = st_code

            if ds_bounds_wgs84 is None:
                ds_bounds_wgs84 = _dataset_bounds_wgs84(open_ds)
                ds_wgs84_to_native = (
                    Transformer.from_crs("EPSG:4326", open_ds.crs, always_xy=True)
                    if open_ds.crs and str(open_ds.crs).upper() != "EPSG:4326"
                    else None
                )

            inter = _bbox_intersection(
                ds_bounds_wgs84,
                (row.cell_min_lon, row.cell_min_lat, row.cell_max_lon, row.cell_max_lat),
            )
            if inter is None:
                continue
            min_lon, min_lat, max_lon, max_lat = inter

            left, bottom, right, top = _wgs84_to_dataset_bounds(
                open_ds,
                min_lon,
                min_lat,
                max_lon,
                max_lat,
                transformer=ds_wgs84_to_native,
            )
            win = _safe_window_from_bounds(open_ds, left, bottom, right, top)
            if win is None:
                continue

            sample_mean = None
            if include_sample_mean:
                band1 = open_ds.read(1, window=win, masked=True)
                if band1.size > 0 and band1.count() > 0:
                    sample_mean = float(band1.mean())

            yield {
                "scene_id": row.scene_id,
                "band": row.band,
                "asset_path": row.asset_path,
                "acq_time": row.acq_time,
                "grid_type": row.grid_type,
                "grid_level": int(row.grid_level),
                "space_code": row.space_code,
                "topology_code": getattr(row, "topology_code", None),
                "space_code_prefix": row.space_code_prefix,
                "st_code": st_code,
                "time_bucket": row.time_bucket,
                "cover_mode": row.cover_mode,
                "cell_min_lon": float(row.cell_min_lon),
                "cell_min_lat": float(row.cell_min_lat),
                "cell_max_lon": float(row.cell_max_lon),
                "cell_max_lat": float(row.cell_max_lat),
                "cell_geom": getattr(row, "cell_geom", None),
                "window_col_off": int(win.col_off),
                "window_row_off": int(win.row_off),
                "window_width": int(win.width),
                "window_height": int(win.height),
                "intersect_min_lon": float(min_lon),
                "intersect_min_lat": float(min_lat),
                "intersect_max_lon": float(max_lon),
                "intersect_max_lat": float(max_lat),
                "sample_mean_band1": sample_mean,
            }
    finally:
        if open_ds is not None:
            open_ds.close()


def _process_local_task_group(rows: list[dict], time_granularity: str, include_sample_mean: bool = True) -> list[dict]:
    if not rows:
        return []
    source_paths = {
        str(row["asset_path"]): str(row["source_asset_path"])
        for row in rows
        if row.get("source_asset_path")
    }
    task_rows = [SimpleNamespace(**row) for row in rows]
    results = list(process_partition(iter(task_rows), time_granularity, include_sample_mean=include_sample_mean))
    for result in results:
        source_path = source_paths.get(str(result.get("asset_path") or ""))
        if source_path:
            result["asset_path"] = source_path
            result["source_asset_path"] = source_path
    return results
