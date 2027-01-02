"""Ray planning, execution and bounded scheduling for entity datasets.

The module owns the reusable entity planning (cover reuse, weighted balanced
task partition, unique cell ownership), the Ray worker that writes entity tiles
and the bounded batch scheduler.  It depends only on ``cube_split`` and the
encoder SDK; the web layer imports it rather than the other way around.
"""

from __future__ import annotations

import ipaddress
import json
import logging
import math
import os
from collections import OrderedDict
from contextlib import nullcontext
from datetime import UTC, datetime
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from threading import Lock
from time import perf_counter
from typing import Any, Callable, Iterable, Sequence
from urllib.parse import urlparse

from cube_split import runtime_config
from cube_split.jobs.cancellation import PartitionCancelledError
from cube_split.jobs.dispatch_limits import dispatch_slot_grant, dispatch_slot_limit
from cube_split.jobs.ray_capacity import RayCapacityPoll, read_ray_capacity
from cube_split.jobs.ray_entity_locality import preferred_target
from cube_split.logging_config import ray_logging_level
from cube_split.partition_timing import TimingRecorder

logger = logging.getLogger(__name__)

DEFAULT_ENTITY_RAY_PARALLELISM = 16
DEFAULT_ENTITY_MAX_IN_FLIGHT_CAP = 64
ENTITY_PLANNING_OVERLAP_DEGREES = 0.02
DEFAULT_ENTITY_READ_BLOCK_PIXELS = 4_000_000
DEFAULT_ENTITY_WAIT_TIMEOUT_SECONDS = 1.0
DEFAULT_ENTITY_MIN_TASK_PIXELS = 262_144
DEFAULT_ENTITY_COVER_CACHE_MAX_SIZE = 256
DEFAULT_SOURCE_CHECKSUM_CACHE_MAX_SIZE = 2048
DEFAULT_RAY_WORKER_MAX_CALLS = 100
_REMOTE_FN_CACHE_MAX_SIZE = 32

_ENTITY_COVER_CACHE: OrderedDict[tuple[str, int, str, tuple[float, ...]], list[dict[str, Any]]] = OrderedDict()
_ENTITY_COVER_CACHE_LOCK = Lock()
_RAY_INIT_LOCK = Lock()
_SOURCE_CHECKSUM_CACHE: OrderedDict[tuple[str, int, int, int, int], tuple[str, int]] = OrderedDict()
_SOURCE_CHECKSUM_INFLIGHT: dict[tuple[str, int, int, int, int], Lock] = {}
_SOURCE_CHECKSUM_CACHE_LOCK = Lock()
_REMOTE_FN_CACHE: OrderedDict[tuple[int, Any, int], tuple[Any, Any, Any]] = OrderedDict()
_REMOTE_FN_CACHE_LOCK = Lock()


def _bounded_cache_max_size(env_name: str, default: int) -> int:
    raw = runtime_config.env_text(env_name, str(default))
    text = str(raw or "").strip()
    if not text:
        return default
    try:
        return max(0, int(text))
    except ValueError:
        return default


def _ray_worker_max_calls() -> int:
    """Worker task limit before Ray recycles the process (0 disables recycling)."""
    return _bounded_cache_max_size("CUBE_RAY_WORKER_MAX_CALLS", DEFAULT_RAY_WORKER_MAX_CALLS)


def _cached_remote(ray_module: Any, fn: Any, *, max_calls: int | None = None) -> Any:
    """Reuse ray.remote handles across jobs while staying compatible with test fakes."""
    resolved_max_calls = _ray_worker_max_calls() if max_calls is None else max(0, int(max_calls))
    remote_attr = ray_module.remote
    remote_func = getattr(remote_attr, "__func__", remote_attr)
    key = (id(ray_module), fn, resolved_max_calls)
    with _REMOTE_FN_CACHE_LOCK:
        cached = _REMOTE_FN_CACHE.get(key)
        if cached is not None and cached[0] is ray_module and cached[1] is remote_func:
            _REMOTE_FN_CACHE.move_to_end(key)
            return cached[2]
        if resolved_max_calls > 0:
            try:
                remote_handle = remote_attr(max_calls=resolved_max_calls)(fn)
            except TypeError:
                remote_handle = remote_attr(fn)
        else:
            remote_handle = remote_attr(fn)
        _REMOTE_FN_CACHE[key] = (ray_module, remote_func, remote_handle)
        _REMOTE_FN_CACHE.move_to_end(key)
        while len(_REMOTE_FN_CACHE) > _REMOTE_FN_CACHE_MAX_SIZE:
            _REMOTE_FN_CACHE.popitem(last=False)
        return remote_handle


def _entity_ray_parallelism(default: int = DEFAULT_ENTITY_RAY_PARALLELISM) -> int:
    """Entity planning fan-out; CUBE_ENTITY_RAY_PARALLELISM overrides the default."""
    raw = runtime_config.env_text("CUBE_ENTITY_RAY_PARALLELISM")
    if raw:
        try:
            return max(1, int(raw))
        except ValueError:
            pass
    return max(1, int(default))


ENTITY_RAY_PARALLELISM = _entity_ray_parallelism()


def _entity_adaptive_subdivision_enabled() -> bool:
    """Allow entity planning to subdivide work when few streams use the budget."""
    raw = runtime_config.env_text("CUBE_ENTITY_ADAPTIVE_SUBDIVISION", "1")
    return str(raw or "").strip().lower() not in {"0", "false", "off", "no"}


def _entity_node_resource() -> str | None:
    """Label that pins isea4h entity tasks to the large-memory worker group."""
    return runtime_config.env_text("CUBE_ENTITY_NODE_RESOURCE") or None


def _entity_effective_node_resource() -> str | None:
    value = runtime_config.env_text("CUBE_ENTITY_NODE_RESOURCE") or runtime_config.env_text("RAY_ACTOR_NODE_RESOURCE")
    value = str(value or "").strip()
    return value or None


def _entity_task_options(worker_container_limit: int | None, *, include_num_cpus: bool = True) -> dict[str, Any]:
    """Task options for entity work, pinned to the entity worker group when configured."""
    from cube_split.jobs.ray_logical_partition_job import _ray_partition_task_options

    return _ray_partition_task_options(
        worker_container_limit,
        include_num_cpus=include_num_cpus,
        node_resource=_entity_node_resource(),
    )


def _entity_preferred_node_cidrs() -> list[ipaddress.IPv4Network | ipaddress.IPv6Network]:
    """Parse optional deployment-configured preferred worker CIDRs."""
    raw = runtime_config.env_text("CUBE_ENTITY_PREFERRED_NODE_CIDRS", "")
    networks: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for entry in str(raw or "").split(","):
        text = entry.strip()
        if not text:
            continue
        try:
            networks.append(ipaddress.ip_network(text, strict=False))
        except ValueError:
            logger.warning("ignoring invalid CUBE_ENTITY_PREFERRED_NODE_CIDRS entry %r", text)
    return networks


class _EntityPreferredNodeSelector:
    """Smooth weighted round-robin over preferred Ray nodes by CPU weight."""

    def __init__(self, nodes: Sequence[tuple[str, float]]) -> None:
        self._node_ids = [node_id for node_id, _cpu in nodes]
        self._weights = [max(0.0, float(cpu)) for _node_id, cpu in nodes]
        self._current = [0.0 for _ in self._weights]
        self._total = sum(self._weights)

    def next_node_id(self) -> str:
        for index, weight in enumerate(self._weights):
            self._current[index] += weight
        best = max(
            range(len(self._node_ids)),
            key=lambda index: (self._current[index], -index),
        )
        self._current[best] -= self._total
        return self._node_ids[best]


def _entity_preferred_node_selector(
    ray: Any,
    task_options: dict[str, Any],
) -> _EntityPreferredNodeSelector | None:
    """Select matching alive preferred nodes, respecting existing resources."""
    networks = _entity_preferred_node_cidrs()
    if not networks:
        return None
    nodes_getter = getattr(ray, "nodes", None)
    if not callable(nodes_getter):
        return None
    try:
        nodes = nodes_getter()
    except Exception:
        return None
    if not isinstance(nodes, (list, tuple)):
        return None
    try:
        required_cpu = max(0.0, float(task_options.get("num_cpus", 0) or 0))
    except (TypeError, ValueError):
        required_cpu = 0.0
    required_resources: dict[str, float] = {}
    raw_resources = task_options.get("resources")
    if isinstance(raw_resources, dict):
        for name, value in raw_resources.items():
            try:
                amount = float(value)
            except (TypeError, ValueError):
                continue
            if amount > 0.0:
                required_resources[str(name)] = amount
    effective_resource = _entity_effective_node_resource()
    if effective_resource and effective_resource not in required_resources:
        required_resources[effective_resource] = 0.0
    matched: list[tuple[str, float]] = []
    for node in nodes:
        if not isinstance(node, dict) or node.get("Alive") is not True:
            continue
        raw_address = str(node.get("NodeManagerAddress") or "").strip()
        if not raw_address:
            continue
        try:
            address = ipaddress.ip_address(raw_address.split("%", 1)[0])
        except ValueError:
            continue
        if not any(address.version == network.version and address in network for network in networks):
            continue
        node_id = str(node.get("NodeID") or "").strip()
        if not node_id:
            continue
        resources = node.get("Resources") if isinstance(node.get("Resources"), dict) else {}
        try:
            cpu = max(0.0, float(resources.get("CPU", 0) or 0))
        except (TypeError, ValueError):
            continue
        if cpu <= 0.0 or (required_cpu > 0.0 and cpu < required_cpu):
            continue
        matches_resources = True
        for name, amount in required_resources.items():
            try:
                available = max(0.0, float(resources.get(name, 0) or 0))
            except (TypeError, ValueError):
                available = 0.0
            if amount > 0.0:
                if available < amount:
                    matches_resources = False
                    break
            elif available <= 0.0:
                matches_resources = False
                break
        if not matches_resources:
            continue
        matched.append((node_id, cpu))
    if not matched:
        return None
    return _EntityPreferredNodeSelector(matched)


def _entity_node_affinity_strategy(ray: Any, node_id: str, *, spill_if_busy: bool = False) -> Any | None:
    """Build a soft Ray node affinity strategy for one entity task."""
    strategy_cls = getattr(
        getattr(getattr(ray, "util", None), "scheduling_strategies", None),
        "NodeAffinitySchedulingStrategy",
        None,
    )
    if strategy_cls is None:
        try:
            from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
        except Exception:
            return None
        strategy_cls = NodeAffinitySchedulingStrategy
    try:
        if spill_if_busy:
            return strategy_cls(node_id=node_id, soft=True, _spill_on_unavailable=True)
        return strategy_cls(node_id=node_id, soft=True)
    except Exception:
        return None


def _entity_wait_timeout() -> float:
    try:
        value = float(runtime_config.env_text("CUBE_ENTITY_WAIT_TIMEOUT_SECONDS", str(DEFAULT_ENTITY_WAIT_TIMEOUT_SECONDS)))
    except (TypeError, ValueError):
        return DEFAULT_ENTITY_WAIT_TIMEOUT_SECONDS
    return max(0.05, value)


def _capacity_refresh_seconds(name: str, default: float) -> float:
    try:
        value = float(runtime_config.env_text(name, str(default)))
    except (TypeError, ValueError):
        return default
    return value if math.isfinite(value) and value >= 0 else default


def _ray_entity_cpu_capacity(ray: Any | None) -> float | None:
    """Return usable Ray CPU capacity, honouring the entity node resource label."""
    if ray is None:
        return None
    required = _entity_effective_node_resource()
    nodes_getter = getattr(ray, "nodes", None)
    if callable(nodes_getter):
        try:
            nodes = nodes_getter()
        except Exception:
            nodes = None
        if isinstance(nodes, (list, tuple)) and nodes:
            alive: list[dict[str, Any]] = []
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                if node.get("Alive") is False:
                    continue
                state = node.get("State")
                if isinstance(state, str) and state.upper() not in {"ALIVE", "ACTIVE"}:
                    continue
                alive.append(node)
            if required:
                matching = [
                    node for node in alive
                    if float((node.get("Resources") or {}).get(required, 0) or 0) > 0.0
                ]
                if matching:
                    alive = matching
            total = 0.0
            for node in alive:
                try:
                    total += max(0.0, float((node.get("Resources") or {}).get("CPU", 0) or 0))
                except (TypeError, ValueError):
                    continue
            if total > 0.0:
                return total
    for method_name in ("cluster_resources", "available_resources"):
        getter = getattr(ray, method_name, None)
        if not callable(getter):
            continue
        try:
            resources = getter()
        except Exception:
            continue
        if not isinstance(resources, dict):
            continue
        try:
            cpu = float(resources.get("CPU", 0) or 0)
        except (TypeError, ValueError):
            cpu = 0.0
        if cpu > 0.0:
            return cpu
    return None


def _entity_max_in_flight(
    worker_container_limit: int | None,
    *,
    parallelism: int | None = None,
    ray: Any | None = None,
    cpu_capacity: float | None = None,
) -> int:
    """Resolve the global in-flight task budget (driver-side, per batch).

    Defaults to the Ray CPU capacity matching the active node resources, with
    a hard ceiling.  The per-asset planning granularity is tracked separately
    (``_entity_ray_parallelism``); it is not the batch concurrency limit.
    Explicit ``worker_container_limit`` and ``CUBE_ENTITY_MAX_IN_FLIGHT`` are
    strict upper bounds and never increase the budget above them.
    """
    if cpu_capacity is None and ray is not None:
        cpu_capacity = _ray_entity_cpu_capacity(ray)
    if cpu_capacity is not None and cpu_capacity > 0.0:
        default_budget = max(1, int(math.floor(cpu_capacity)))
    else:
        fallback = parallelism if parallelism is not None else _entity_ray_parallelism()
        default_budget = max(1, int(fallback))
    budget = max(1, min(default_budget, DEFAULT_ENTITY_MAX_IN_FLIGHT_CAP))
    raw = runtime_config.env_text("CUBE_ENTITY_MAX_IN_FLIGHT", "")
    if raw:
        try:
            configured = int(raw)
        except ValueError:
            configured = 0
        if configured > 0:
            budget = min(budget, configured)
    limit = _requested_worker_container_limit({"worker_container_limit": worker_container_limit})
    if limit is not None:
        budget = min(budget, limit)
    return dispatch_slot_limit(max(1, budget))


def _entity_planning_stream_count(groups: list[dict[str, Any]]) -> int:
    """Count independent asset/band planning streams across entity groups."""
    streams = 0
    for group in groups:
        payload = group.get("payload") if isinstance(group, dict) else None
        dataset = payload.get("dataset") if isinstance(payload, dict) else None
        assets = dataset.get("assets") if isinstance(dataset, dict) else None
        if isinstance(assets, (list, tuple)):
            streams += len(assets)
    return max(1, streams)


def _entity_adaptive_planning_parallelism(
    *,
    ray_parallelism: int,
    max_in_flight: int,
    stream_count: int,
    cpu_capacity: float | None = None,
    enabled: bool = True,
) -> int:
    """Raise per-stream spatial fan-out when independent streams underuse the budget."""
    base = max(1, int(ray_parallelism))
    if not enabled:
        return base
    budget = max(1, int(max_in_flight))
    if cpu_capacity is not None and cpu_capacity > 0.0:
        budget = min(budget, max(1, int(math.floor(cpu_capacity))))
    streams = max(1, int(stream_count))
    if streams >= budget:
        return base
    share = int(math.ceil(budget / streams))
    return max(base, min(budget, share))


def _entity_read_block_pixels() -> int:
    """Pixel budget for a single entity read block (default ≈ 8 MB per int16 band)."""
    try:
        value = int(runtime_config.env_text("CUBE_ENTITY_READ_BLOCK_PIXELS", str(DEFAULT_ENTITY_READ_BLOCK_PIXELS)))
    except ValueError:
        return DEFAULT_ENTITY_READ_BLOCK_PIXELS
    return max(1, value)


def _entity_tile_tmp_dir() -> Path:
    """Where streamed entity tiles are staged before upload."""
    configured = runtime_config.env_text("CUBE_ENTITY_TILE_TMP_DIR")
    if configured:
        return Path(configured)
    cache_dir = runtime_config.env_text("CUBE_SOURCE_CACHE_DIR", "/tmp/cube_split_source_cache")
    return Path(cache_dir or "/tmp/cube_split_source_cache") / "entity_tiles"


def _entity_source_cache_dir() -> Path:
    """Where loader-owned source COGs are cached for this worker."""
    cache_dir = runtime_config.env_text("CUBE_SOURCE_CACHE_DIR", "/tmp/cube_split_source_cache")
    return Path(cache_dir or "/tmp/cube_split_source_cache") / "loader"


def _requested_worker_container_limit(payload: dict[str, Any]) -> int | None:
    """Return an explicit per-task Worker limit; zero keeps legacy defaults."""
    try:
        value = int(payload.get("worker_container_limit") or 0)
    except (TypeError, ValueError):
        value = 0
    return value if value > 0 else None


def _sha256_file(path: Path) -> tuple[str, int]:
    digest = sha256()
    size = 0
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _sha256_file_cached(path: Path) -> tuple[str, int, bool]:
    """Reuse a checksum for an unchanged worker-local source cache file."""
    from cube_split.jobs.ray_partition_core import cached_source_checksum

    cached = cached_source_checksum(path)
    if cached is not None:
        return cached
    stat = path.stat()
    key = (
        str(path),
        int(stat.st_size),
        int(stat.st_mtime_ns),
        int(stat.st_ino),
        int(stat.st_ctime_ns),
    )
    while True:
        with _SOURCE_CHECKSUM_CACHE_LOCK:
            cached = _SOURCE_CHECKSUM_CACHE.get(key)
            if cached is not None:
                _SOURCE_CHECKSUM_CACHE.move_to_end(key)
                return cached[0], cached[1], True
            inflight = _SOURCE_CHECKSUM_INFLIGHT.get(key)
            if inflight is None:
                inflight = Lock()
                inflight.acquire()
                _SOURCE_CHECKSUM_INFLIGHT[key] = inflight
                owner = True
            else:
                owner = False
        if owner:
            break
        with inflight:
            pass
    try:
        digest, size = _sha256_file(path)
        max_size = _bounded_cache_max_size(
            "CUBE_SOURCE_CHECKSUM_CACHE_MAX_SIZE", DEFAULT_SOURCE_CHECKSUM_CACHE_MAX_SIZE
        )
        if max_size > 0:
            with _SOURCE_CHECKSUM_CACHE_LOCK:
                _SOURCE_CHECKSUM_CACHE[key] = (digest, size)
                _SOURCE_CHECKSUM_CACHE.move_to_end(key)
                while len(_SOURCE_CHECKSUM_CACHE) > max_size:
                    _SOURCE_CHECKSUM_CACHE.popitem(last=False)
        return digest, size, False
    finally:
        with _SOURCE_CHECKSUM_CACHE_LOCK:
            _SOURCE_CHECKSUM_INFLIGHT.pop(key, None)
        inflight.release()


def _ray_init_runtime_env(runtime_env: dict[str, Any] | None) -> dict[str, Any] | None:
    """Ray Jobs already apply their runtime environment to the driver and children."""
    if os.environ.get("CUBE_WEB_RAY_JOB_DRIVER") == "1":
        return None
    return runtime_env


def _normalize_wgs84_bbox(bbox: list[float] | tuple[float, ...]) -> list[float]:
    """Clamp raster-derived WGS84 bounds to the legal geographic range."""
    if len(bbox) != 4:
        raise ValueError("WGS84 bbox must contain four coordinates")
    west, south, east, north = (float(value) for value in bbox)
    west = max(-180.0, min(180.0, west))
    east = max(-180.0, min(180.0, east))
    south = max(-90.0, min(90.0, south))
    north = max(-90.0, min(90.0, north))
    if south > north:
        south, north = north, south
    return [west, south, east, north]


_TIME_BUCKET_FORMATS = {
    "second": "%Y%m%d%H%M%S",
    "minute": "%Y%m%d%H%M",
    "hour": "%Y%m%d%H",
    "day": "%Y%m%d",
    "month": "%Y%m",
}


def _parse_utc_timestamp(value: str) -> datetime:
    """Parse an ISO acquisition time as aware UTC; naive values are UTC."""
    text = str(value).strip()
    if text.endswith(("Z", "z")):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _time_bucket_from_timestamp(timestamp: datetime, granularity: str) -> str:
    """Format one already parsed acquisition timestamp as its UTC bucket."""
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC).strftime(_TIME_BUCKET_FORMATS[granularity])


def _time_bucket(value: str, granularity: str) -> str:
    return _time_bucket_from_timestamp(_parse_utc_timestamp(value), granularity)


def _source_band_index(band: dict[str, Any], source_band_count: int) -> int:
    """Resolve the one-based source raster band represented by a normalized band unit."""
    attributes = band.get("attributes") or {}
    value = attributes.get("source_band_index", int(band.get("display_order", 0)) + 1)
    index = int(value)
    if index < 1 or index > source_band_count:
        raise ValueError(f"source band index {index} is outside raster band count {source_band_count}")
    return index


def _output_id(
    *,
    dataset_id: str,
    output_version: str,
    source_asset_id: str,
    band_code: str,
    grid_type: str,
    grid_level: int,
    space_code: str,
    topology_code: str | None,
    time_bucket: str,
    window_identity: str,
) -> str:
    """Match cube_web's OutputIdentity hash without importing cube_web."""
    identity = {
        "dataset_id": dataset_id,
        "output_version": output_version,
        "source_asset_id": source_asset_id,
        "band_code": band_code,
        "grid_type": grid_type,
        "grid_level": int(grid_level),
        "space_code": space_code,
        "topology_code": topology_code,
        "time_bucket": time_bucket,
        "window_identity": window_identity,
    }
    return sha256(json.dumps(identity, separators=(",", ":"), ensure_ascii=False).encode("utf-8")).hexdigest()


def _geometry_bbox(geometry: dict[str, Any] | None) -> list[float] | None:
    """Return a WGS84 bbox for a GeoJSON geometry."""
    if not geometry:
        return None
    coordinates = geometry.get("coordinates")
    values: list[tuple[float, float]] = []

    def visit(value: Any) -> None:
        if isinstance(value, (list, tuple)) and len(value) >= 2 and all(isinstance(item, (int, float)) for item in value[:2]):
            values.append((float(value[0]), float(value[1])))
            return
        if isinstance(value, (list, tuple)):
            for item in value:
                visit(item)

    visit(coordinates)
    if not values:
        return None
    longitudes, latitudes = zip(*values)
    return [min(longitudes), min(latitudes), max(longitudes), max(latitudes)]


def _entity_block_windows(window: Any, max_pixels: int) -> list[Any]:
    """Split one window into blocks of at most ``max_pixels`` pixels."""
    from rasterio.windows import Window

    width, height = int(window.width), int(window.height)
    if width <= 0 or height <= 0:
        return []
    cols_per_block = max(1, min(width, max_pixels))
    rows_per_block = max(1, min(height, max(1, max_pixels // cols_per_block)))
    blocks: list[Any] = []
    for row_offset in range(0, height, rows_per_block):
        rows = min(rows_per_block, height - row_offset)
        for col_offset in range(0, width, cols_per_block):
            cols = min(cols_per_block, width - col_offset)
            blocks.append(Window(col_offset, row_offset, cols, rows))
    return blocks


def _entity_tile_profile(source: Any, dest_window: Any, profile: dict[str, Any]) -> dict[str, Any]:
    dest_profile = profile.copy()
    # Lossless ZSTD level 1 is substantially faster to close than the source
    # COG's default deflate level while staying a standard GeoTIFF codec.
    for option in ("compress", "zlevel", "zstd_level", "predictor"):
        dest_profile.pop(option, None)
    dest_profile.update(
        driver="GTiff",
        count=1,
        width=int(dest_window.width),
        height=int(dest_window.height),
        transform=source.window_transform(dest_window),
        compress="ZSTD",
        zstd_level=1,
    )
    return dest_profile


def _entity_tile_blocks(
    source: Any,
    dest_window: Any,
    source_band_index: int,
    block_pixels: int,
) -> list[Any]:
    """Split the tile into bounded blocks without splitting source tile rows."""
    from rasterio.windows import Window

    width, height = int(dest_window.width), int(dest_window.height)
    if width <= 0 or height <= 0:
        return []
    col_off = int(dest_window.col_off)
    row_off = int(dest_window.row_off)
    non_integer_window = (
        float(dest_window.col_off) != col_off
        or float(dest_window.row_off) != row_off
        or float(dest_window.width) != width
        or float(dest_window.height) != height
    )
    try:
        block_rows = int(source.block_shapes[source_band_index - 1][0])
    except (AttributeError, IndexError, TypeError, ValueError):
        block_rows = 0
    # Splitting inside a source tile row decodes the same source blocks again
    # for each adjacent block. Align splits to source tile boundaries whenever
    # one full source tile row fits the read budget.
    if (
        non_integer_window
        or block_rows <= 1
        or width > block_pixels
        or block_rows * width > block_pixels
    ):
        return _entity_block_windows(dest_window, block_pixels)
    max_rows = max(1, block_pixels // width)
    blocks: list[Any] = []
    row = row_off
    row_end = row_off + height
    while row < row_end:
        remainder = (block_rows - (row % block_rows)) % block_rows
        if remainder:
            rows = min(remainder, row_end - row)
        else:
            rows = min((max_rows // block_rows) * block_rows, row_end - row)
        blocks.append(Window(0, row - row_off, width, rows))
        row += rows
    return blocks


def _record_entity_phase(timing: TimingRecorder | None, name: str, started: float) -> None:
    if timing is not None:
        timing.add_phase(name, perf_counter() - started)


_ENTITY_GEOMETRY_MASK_PIXEL_BUDGET = 16_000_000


def _entity_direct_nodata_value(source: Any, source_band_index: int, nodata: Any) -> int | None:
    """Return an exact integer nodata value safe for direct array comparison.

    Floating-point dtypes, non-integral nodata and values outside the band
    integer range keep GDAL's ``read_masks`` semantics instead.
    """
    import numpy as np

    try:
        dtype = np.dtype(source.dtypes[source_band_index - 1])
    except (AttributeError, IndexError, TypeError, ValueError):
        return None
    if not np.issubdtype(dtype, np.integer):
        return None
    if isinstance(nodata, (bool, np.bool_)):
        return None
    if isinstance(nodata, (int, np.integer)):
        value = int(nodata)
    elif isinstance(nodata, (float, np.floating)):
        if not math.isfinite(float(nodata)) or float(nodata) != math.trunc(float(nodata)):
            return None
        value = int(nodata)
    else:
        return None
    bounds = np.iinfo(dtype)
    if value < int(bounds.min) or value > int(bounds.max):
        return None
    return value


def _write_entity_tile_band(
    destination: Any,
    *,
    source: Any,
    geometry: dict[str, Any],
    dest_window: Any,
    source_band_index: int,
    block_pixels: int,
    timing: TimingRecorder | None = None,
) -> None:
    """Write one entity band with its combined source and geometry mask."""
    import numpy as np
    from rasterio.enums import MaskFlags
    from rasterio.features import geometry_mask
    from rasterio.windows import Window

    fill = source.nodata if source.nodata is not None else 0
    all_valid_flags = {MaskFlags.all_valid}
    nodata_flags = {MaskFlags.nodata}
    width, height = int(dest_window.width), int(dest_window.height)
    use_full_geometry_mask = width * height <= _ENTITY_GEOMETRY_MASK_PIXEL_BUDGET
    geometry_inside = None
    if use_full_geometry_mask:
        geometry_started = perf_counter()
        geometry_inside = geometry_mask(
            [geometry],
            out_shape=(height, width),
            transform=source.window_transform(dest_window),
            invert=True,
        )
        _record_entity_phase(timing, "entity.tile_geometry", geometry_started)
    elif timing is not None:
        timing.add_counter("entity.tile_geometry_block_fallback_count")
    for block in _entity_tile_blocks(source, dest_window, source_band_index, block_pixels):
        source_window = Window(
            dest_window.col_off + block.col_off,
            dest_window.row_off + block.row_off,
            block.width,
            block.height,
        )
        started = perf_counter()
        data = source.read(indexes=[source_band_index], window=source_window)
        _record_entity_phase(timing, "entity.tile_read", started)
        started = perf_counter()
        if geometry_inside is not None:
            row_start = int(block.row_off)
            col_start = int(block.col_off)
            inside = geometry_inside[
                row_start:row_start + int(block.height),
                col_start:col_start + int(block.width),
            ].copy()
        else:
            geometry_started = perf_counter()
            inside = geometry_mask(
                [geometry],
                out_shape=(int(block.height), int(block.width)),
                transform=source.window_transform(source_window),
                invert=True,
            )
            _record_entity_phase(timing, "entity.tile_geometry", geometry_started)
        flags = set(source.mask_flag_enums[source_band_index - 1])
        direct_nodata = None
        if flags == nodata_flags and source.nodata is not None:
            direct_nodata = _entity_direct_nodata_value(source, source_band_index, source.nodata)
        if flags == all_valid_flags:
            # No source mask or nodata: the geometry mask is the whole mask.
            source_mask = inside.astype(np.uint8)
            source_mask *= 255
            np.logical_not(inside, out=inside)
            data[0][inside] = fill
            if timing is not None:
                timing.add_counter("entity.tile_source_mask_skipped_count")
        elif direct_nodata is not None:
            # Derive an exact integer nodata mask from the decoded block
            # instead of asking GDAL for a mask band, avoiding a second decode.
            source_valid = data[0] != direct_nodata
            np.logical_and(inside, source_valid, out=inside)
            source_mask = inside.astype(np.uint8)
            source_mask *= 255
            np.logical_not(inside, out=inside)
            data[0][inside] = fill
        else:
            source_mask = source.read_masks(source_band_index, window=source_window)
            np.logical_and(inside, source_mask, out=inside)
            source_mask.fill(0)
            np.copyto(source_mask, np.uint8(255), where=inside)
            np.logical_not(inside, out=inside)
            data[0][inside] = fill
        _record_entity_phase(timing, "entity.tile_mask", started)
        started = perf_counter()
        destination.write(data, window=block)
        _record_entity_phase(timing, "entity.tile_data_write", started)
        started = perf_counter()
        destination.write_mask(source_mask, window=block)
        _record_entity_phase(timing, "entity.tile_mask_write", started)
        if timing is not None:
            timing.add_counter("entity.tile_block_count")


def _stream_entity_tile(
    *,
    source: Any,
    geometry: dict[str, Any],
    dest_window: Any,
    source_band_index: int,
    profile: dict[str, Any],
    path: Path,
    block_pixels: int,
    timing: TimingRecorder | None = None,
) -> Path:
    """Write one entity tile band through bounded read blocks."""
    import rasterio

    dest_profile = _entity_tile_profile(source, dest_window, profile)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with (timing.compute_interval() if timing is not None else nullcontext()):
            with rasterio.Env(GDAL_TIFF_INTERNAL_MASK="YES"):
                open_started = perf_counter()
                destination = rasterio.open(path, "w", **dest_profile)
                _record_entity_phase(timing, "entity.tile_open", open_started)
                try:
                    _write_entity_tile_band(
                        destination,
                        source=source,
                        geometry=geometry,
                        dest_window=dest_window,
                        source_band_index=source_band_index,
                        block_pixels=block_pixels,
                        timing=timing,
                    )
                finally:
                    close_started = perf_counter()
                    destination.close()
                    _record_entity_phase(timing, "entity.tile_close", close_started)
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return path


def _encode_entity_tile(
    *,
    source: Any,
    geometry: dict[str, Any],
    dest_window: Any,
    source_band_index: int,
    profile: dict[str, Any],
    block_pixels: int,
    timing: TimingRecorder | None = None,
) -> bytes:
    """Encode one small entity tile band as a single-file in-memory GeoTIFF."""
    import rasterio
    from rasterio.io import MemoryFile

    dest_profile = _entity_tile_profile(source, dest_window, profile)
    try:
        with (timing.compute_interval() if timing is not None else nullcontext()):
            with rasterio.Env(GDAL_TIFF_INTERNAL_MASK="YES"):
                with MemoryFile() as memory:
                    open_started = perf_counter()
                    destination = memory.open(**dest_profile)
                    _record_entity_phase(timing, "entity.tile_open", open_started)
                    try:
                        _write_entity_tile_band(
                            destination,
                            source=source,
                            geometry=geometry,
                            dest_window=dest_window,
                            source_band_index=source_band_index,
                            block_pixels=block_pixels,
                            timing=timing,
                        )
                    finally:
                        close_started = perf_counter()
                        destination.close()
                        _record_entity_phase(timing, "entity.tile_close", close_started)
                    read_started = perf_counter()
                    payload = memory.read()
                    _record_entity_phase(timing, "entity.tile_memory_read", read_started)
                    return payload
    except OSError as exc:
        raise RuntimeError(f"entity tile encode failed: {exc}") from None


def _bbox_intersection_area(
    left: Sequence[float],
    right: Sequence[float],
) -> float:
    left_norm = _normalize_wgs84_bbox(left)
    right_norm = _normalize_wgs84_bbox(right)
    width = max(0.0, min(left_norm[2], right_norm[2]) - max(left_norm[0], right_norm[0]))
    height = max(0.0, min(left_norm[3], right_norm[3]) - max(left_norm[1], right_norm[1]))
    return width * height


def _cell_bbox(cell: dict[str, Any]) -> list[float] | None:
    bbox = cell.get("bbox")
    if isinstance(bbox, (list, tuple)) and len(bbox) >= 4:
        try:
            return _normalize_wgs84_bbox([float(item) for item in bbox[:4]])
        except (TypeError, ValueError):
            pass
    geometry = cell.get("geometry")
    if isinstance(geometry, dict):
        derived = _geometry_bbox(geometry)
        if derived is not None:
            return _normalize_wgs84_bbox(derived)
    return None


def _cell_owner_point(cell: dict[str, Any], asset_bbox: Sequence[float] | None = None) -> tuple[float, float]:
    bbox = _cell_bbox(cell)
    center = cell.get("center")
    if isinstance(center, (list, tuple)) and len(center) >= 2:
        try:
            point = (float(center[0]), float(center[1]))
        except (TypeError, ValueError):
            point = None
    else:
        point = None
    if point is None:
        if bbox is None:
            if asset_bbox is not None:
                normalized = _normalize_wgs84_bbox(asset_bbox)
                return ((normalized[0] + normalized[2]) / 2.0, (normalized[1] + normalized[3]) / 2.0)
            return (0.0, 0.0)
        point = ((bbox[0] + bbox[2]) / 2.0, (bbox[1] + bbox[3]) / 2.0)
    if asset_bbox is not None:
        normalized = _normalize_wgs84_bbox(asset_bbox)
        point = (
            min(max(point[0], normalized[0]), normalized[2]),
            min(max(point[1], normalized[1]), normalized[3]),
        )
    return point


def _cell_identity(cell: dict[str, Any]) -> tuple[Any, ...] | None:
    if "space_code" in cell:
        try:
            grid_level = int(cell.get("grid_level") or 0)
        except (TypeError, ValueError):
            grid_level = 0
        return (
            str(cell.get("grid_type") or ""),
            grid_level,
            str(cell.get("space_code")),
            cell.get("topology_code"),
        )
    bbox = _cell_bbox(cell)
    if bbox is not None:
        return ("bbox", round(bbox[0], 9), round(bbox[1], 9), round(bbox[2], 9), round(bbox[3], 9))
    return None


def _entity_has_pixel_weight_scale(
    cells: Sequence[dict[str, Any]],
    asset: dict[str, Any] | None = None,
) -> bool:
    """Return whether cell weights are backed by source pixel metadata."""
    pixel_keys = (
        "actual_pixels", "intersecting_pixels", "intersecting_pixel_count",
        "pixel_count", "pixel_area",
    )
    for cell in cells:
        metadata = cell.get("metadata") if isinstance(cell.get("metadata"), dict) else {}
        for key in pixel_keys:
            for value in (cell.get(key), metadata.get(key)):
                if value is None:
                    continue
                try:
                    if float(value) > 0.0:
                        return True
                except (TypeError, ValueError):
                    continue
    asset_info = asset or {}
    attributes = asset_info.get("attributes") if isinstance(asset_info.get("attributes"), dict) else {}
    for source in (asset_info, attributes):
        for key in ("pixel_count", "total_pixels"):
            try:
                value = source.get(key)
                if value is not None and float(value) > 0.0:
                    return True
            except (TypeError, ValueError):
                pass
    try:
        width = float(asset_info.get("width", attributes.get("width")))
        height = float(asset_info.get("height", attributes.get("height")))
    except (TypeError, ValueError):
        return False
    return width > 0.0 and height > 0.0


def _entity_cell_pixel_weight(
    cell: dict[str, Any],
    asset_bbox: Sequence[float],
    asset: dict[str, Any] | None = None,
) -> float:
    """Estimate how many source pixels one cover cell contributes to a task.

    An explicit per-cell count (``actual_pixels`` / ``pixel_count`` or the same
    key in ``metadata``) wins; otherwise the cell/asset bbox intersection area
    is scaled by the asset's declared pixel size when available.
    """
    metadata = cell.get("metadata") if isinstance(cell.get("metadata"), dict) else {}
    for key in ("actual_pixels", "intersecting_pixels", "intersecting_pixel_count", "pixel_count", "pixel_area"):
        value = cell.get(key)
        if value is None:
            value = metadata.get(key)
        if value is not None:
            try:
                numeric = float(value)
            except (TypeError, ValueError):
                continue
            if numeric > 0.0:
                return numeric
    bbox = _cell_bbox(cell)
    if bbox is None:
        return 1.0
    area = _bbox_intersection_area(bbox, asset_bbox)
    if area <= 0.0:
        # A cell that only touches the asset edge still needs a deterministic
        # positive weight so it is partitioned instead of dropped.
        cell_area = max(0.0, (bbox[2] - bbox[0]) * (bbox[3] - bbox[1]))
        area = cell_area * 1e-9 if cell_area > 0.0 else 0.0
    asset_info = asset or {}
    attributes = asset_info.get("attributes") if isinstance(asset_info.get("attributes"), dict) else {}
    asset_pixels = None
    for key in ("pixel_count", "total_pixels"):
        for source in (asset_info, attributes):
            if source.get(key) is not None:
                try:
                    asset_pixels = float(source[key])
                except (TypeError, ValueError):
                    pass
                if asset_pixels and asset_pixels > 0:
                    break
        if asset_pixels and asset_pixels > 0:
            break
    if asset_pixels is None:
        width = asset_info.get("width", attributes.get("width"))
        height = asset_info.get("height", attributes.get("height"))
        if width is not None and height is not None:
            try:
                asset_pixels = float(width) * float(height)
            except (TypeError, ValueError):
                asset_pixels = None
    if asset_pixels is not None and asset_pixels > 0:
        normalized_asset = _normalize_wgs84_bbox(asset_bbox)
        asset_area = max(1e-18, (normalized_asset[2] - normalized_asset[0]) * (normalized_asset[3] - normalized_asset[1]))
        return max(0.0, area * asset_pixels / asset_area)
    return max(0.0, area)


def _split_cell_axis(group: list[dict[str, Any]]) -> str:
    lons = [entry["anchor"][0] for entry in group]
    lats = [entry["anchor"][1] for entry in group]
    span_x = max(lons) - min(lons)
    span_y = max(lats) - min(lats)
    mid_lat = max(-89.9, min(89.9, (max(lats) + min(lats)) / 2.0))
    physical_x = span_x * max(0.05, math.cos(math.radians(mid_lat)))
    return "x" if physical_x >= span_y else "y"


def _partition_entries(entries: list[dict[str, Any]], bins: int) -> list[list[dict[str, Any]]]:
    """Split entries into ``bins`` spatial groups proportionally by pixel weight."""
    if bins <= 1 or len(entries) <= 1:
        return [list(entries)]
    if len(entries) <= bins:
        return [[entry] for entry in entries]
    axis = _split_cell_axis(entries)
    ordered = sorted(
        entries,
        key=lambda entry: (
            entry["anchor"][0] if axis == "x" else entry["anchor"][1],
            entry["index"],
        ),
    )
    left_bins = bins // 2
    right_bins = bins - left_bins
    first_candidate = max(1, left_bins)
    last_candidate = min(len(ordered) - 1, len(ordered) - max(1, right_bins))
    total_weight = sum(entry["weight"] for entry in ordered)
    target_fraction = left_bins / bins
    prefix = 0.0
    best_split: int | None = None
    best_key: tuple[float, float, float] | None = None
    for candidate in range(1, len(ordered)):
        prefix += ordered[candidate - 1]["weight"]
        if candidate < first_candidate or candidate > last_candidate:
            continue
        cell_fraction = candidate / len(ordered)
        if total_weight > 0.0:
            weight_fraction = prefix / total_weight
        else:
            weight_fraction = cell_fraction
        key = (
            abs(weight_fraction - target_fraction),
            abs(cell_fraction - target_fraction),
            abs(candidate - len(ordered) * target_fraction),
        )
        if best_key is None or key < best_key:
            best_key = key
            best_split = candidate
    split = best_split if best_split is not None else max(first_candidate, min(last_candidate, len(ordered) // 2))
    return (
        _partition_entries(ordered[:split], left_bins)
        + _partition_entries(ordered[split:], right_bins)
    )


def _expand_planning_bbox(bbox: Sequence[float], overlap: float) -> list[float]:
    west, south, east, north = _normalize_wgs84_bbox(bbox)
    return [
        max(-180.0, west - overlap),
        max(-90.0, south - overlap),
        min(180.0, east + overlap),
        min(90.0, north + overlap),
    ]


def _adaptive_entity_entry_groups(
    entries: list[dict[str, Any]],
    target: int,
    *,
    has_pixel_scale: bool,
    min_task_pixels: int,
) -> list[list[dict[str, Any]]]:
    """Isolate estimated-heavy cells first and merge remaining small cells."""
    if target <= 1 or len(entries) <= 1:
        return [list(entries)]
    floor_weight = float(max(1, int(min_task_pixels)))
    total_weight = sum(max(0.0, float(entry["weight"])) for entry in entries)
    if has_pixel_scale:
        meaningful = max(1, int(math.floor(total_weight / floor_weight)))
        target = min(target, meaningful)
    if target <= 1:
        return [list(entries)]
    remaining = sorted(
        entries,
        key=lambda entry: (-max(0.0, float(entry["weight"])), int(entry["index"])),
    )
    groups: list[list[dict[str, Any]]] = []
    remaining_target = target
    remaining_weight = sum(max(0.0, float(entry["weight"])) for entry in remaining)
    while remaining and remaining_target > 1 and remaining_weight > 0.0:
        mean_weight = remaining_weight / remaining_target
        candidate = remaining[0]
        weight = max(0.0, float(candidate["weight"]))
        if weight >= mean_weight and (not has_pixel_scale or weight >= floor_weight):
            groups.append([candidate])
            remaining.pop(0)
            remaining_target -= 1
            remaining_weight -= weight
            continue
        break
    if remaining:
        bins = min(remaining_target, len(remaining))
        if has_pixel_scale and bins > 1:
            remaining_weight = sum(max(0.0, float(entry["weight"])) for entry in remaining)
            meaningful = max(1, int(math.floor(remaining_weight / floor_weight)))
            bins = min(bins, meaningful)
        bins = max(1, bins)
        if bins <= 1 or len(remaining) <= 1:
            groups.append(list(remaining))
        else:
            groups.extend(_partition_entries(remaining, bins))
    return groups


def _plan_entity_tasks(
    cells: list[dict[str, Any]],
    *,
    asset_bbox: Sequence[float],
    parallelism: int | None = None,
    asset: dict[str, Any] | None = None,
    overlap_degrees: float = ENTITY_PLANNING_OVERLAP_DEGREES,
    adaptive: bool = False,
    min_task_pixels: int = DEFAULT_ENTITY_MIN_TASK_PIXELS,
) -> list[dict[str, Any]]:
    """Partition cover cells into balanced, uniquely owned entity tasks."""
    normalized_bbox = _normalize_wgs84_bbox(asset_bbox)
    unique_cells: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    for cell in cells or []:
        identity = _cell_identity(cell)
        if identity is not None:
            if identity in seen:
                continue
            seen.add(identity)
        unique_cells.append(cell)
    if not unique_cells:
        return []
    entries: list[dict[str, Any]] = []
    for index, cell in enumerate(unique_cells):
        bbox = _cell_bbox(cell)
        anchor = _cell_owner_point(cell, normalized_bbox)
        weight = _entity_cell_pixel_weight(cell, normalized_bbox, asset)
        entries.append({
            "index": index,
            "cell": cell,
            "bbox": bbox,
            "anchor": anchor,
            "weight": weight,
        })
    target = min(max(1, int(parallelism if parallelism is not None else _entity_ray_parallelism())), len(entries))
    if adaptive:
        groups = _adaptive_entity_entry_groups(
            entries,
            target,
            has_pixel_scale=_entity_has_pixel_weight_scale(unique_cells, asset),
            min_task_pixels=min_task_pixels,
        )
    else:
        groups = _partition_entries(entries, target)

    tasks: list[dict[str, Any]] = []
    for group in groups:
        group = sorted(group, key=lambda entry: entry["index"])
        boxes = [entry["bbox"] for entry in group if entry["bbox"] is not None]
        if boxes:
            union_bbox = [
                min(box[0] for box in boxes),
                min(box[1] for box in boxes),
                max(box[2] for box in boxes),
                max(box[3] for box in boxes),
            ]
        else:
            union_bbox = list(normalized_bbox)
        tasks.append({
            "cells": [entry["cell"] for entry in group],
            "planning_bbox": _expand_planning_bbox(union_bbox, overlap_degrees),
            "estimated_pixels": sum(entry["weight"] for entry in group),
            "cell_count": len(group),
            "_first_index": min(entry["index"] for entry in group),
        })
    if adaptive:
        # Submit heavier independent cells first; merged small-cell tasks trail.
        tasks.sort(key=lambda task: (-float(task["estimated_pixels"]), task["_first_index"]))
    else:
        tasks.sort(key=lambda task: task["_first_index"])
    for task in tasks:
        task.pop("_first_index", None)
    return tasks


def _entity_cover_cells(
    *,
    grid_type: str,
    requested_grid_level: int,
    cover_mode: str,
    asset_bbox: list[float] | tuple[float, float, float, float],
    timing: TimingRecorder,
) -> list[dict[str, Any]]:
    """Compute one asset cover on the driver and reuse it across spatial tasks."""
    from grid_core.app.core.enums import BoundaryType
    from grid_core.sdk import CubeEncoderSDK

    normalized_bbox = tuple(_normalize_wgs84_bbox(asset_bbox))
    key = (grid_type, int(requested_grid_level), cover_mode, normalized_bbox)
    with _ENTITY_COVER_CACHE_LOCK:
        cached = _ENTITY_COVER_CACHE.get(key)
        if cached is not None:
            _ENTITY_COVER_CACHE.move_to_end(key)
            timing.add_counter("grid_cover_cache_hit_count")
            return cached
        sdk = CubeEncoderSDK()
        with timing.phase("grid.cover", compute=True):
            covered = sdk.cover(
                grid_type=grid_type,
                requested_grid_level=int(requested_grid_level),
                cover_mode=cover_mode,
                boundary_type=BoundaryType.BBOX,
                bbox=list(normalized_bbox),
                crs="EPSG:4326",
            )
        serialized = [cell.model_dump(mode="json") for cell in covered]
        max_size = _bounded_cache_max_size(
            "CUBE_ENTITY_COVER_CACHE_MAX_SIZE", DEFAULT_ENTITY_COVER_CACHE_MAX_SIZE
        )
        if max_size > 0:
            _ENTITY_COVER_CACHE[key] = serialized
            _ENTITY_COVER_CACHE.move_to_end(key)
            while len(_ENTITY_COVER_CACHE) > max_size:
                _ENTITY_COVER_CACHE.popitem(last=False)
        timing.add_counter("grid_cover_cache_miss_count")
        return serialized


def _wait_for_ray_result(ray: Any, ref: Any, cancellation_check: Callable[[], bool] | None) -> dict[str, Any]:
    """Wait for one Ray task while allowing the web task to cancel it."""
    if cancellation_check is None:
        return ray.get(ref)
    while True:
        if cancellation_check():
            try:
                ray.cancel(ref, force=True)
            except Exception:
                # A disconnected driver must still prevent the completed result from committing.
                pass
            raise PartitionCancelledError("Partition task cancelled")
        ready, _ = ray.wait([ref], num_returns=1, timeout=_entity_wait_timeout())
        if ready:
            return ray.get(ready[0])


def _persist_entity_tile(
    client: Any,
    settings: dict[str, Any],
    minio_parallel_uploads: int,
    item: tuple[bytes, str, str],
) -> tuple[str, float, float]:
    tile_bytes, checksum, object_key = item
    stat_started = perf_counter()
    try:
        existing = client.stat_object(settings["bucket"], object_key)
    except Exception as exc:
        if getattr(exc, "code", None) not in {"NoSuchKey", "NoSuchObject", "ResourceNotFound"}:
            raise
        existing = None
    stat_elapsed = perf_counter() - stat_started
    upload_elapsed = 0.0
    if existing is None:
        upload_started = perf_counter()
        client.put_object(
            settings["bucket"], object_key, BytesIO(tile_bytes), len(tile_bytes), content_type="image/tiff",
            metadata={"checksum-sha256": checksum},
            num_parallel_uploads=minio_parallel_uploads,
        )
        upload_elapsed = perf_counter() - upload_started
    else:
        metadata = {str(name).lower(): str(item) for name, item in (getattr(existing, "metadata", {}) or {}).items()}
        existing_checksum = metadata.get("checksum-sha256") or metadata.get("x-amz-meta-checksum-sha256")
        if getattr(existing, "size", None) != len(tile_bytes) or existing_checksum != checksum:
            raise ValueError(f"immutable entity tile collision for {object_key}")
    return f"s3://{settings['bucket']}/{object_key}", stat_elapsed, upload_elapsed


def _persist_entity_tile_path(
    client: Any,
    settings: dict[str, Any],
    minio_parallel_uploads: int,
    item: tuple[Path, str, str],
) -> tuple[str, float, float]:
    """Stream one staged tile file to MinIO without loading it into memory."""
    tile_path, checksum, object_key = item
    stat_started = perf_counter()
    try:
        existing = client.stat_object(settings["bucket"], object_key)
    except Exception as exc:
        if getattr(exc, "code", None) not in {"NoSuchKey", "NoSuchObject", "ResourceNotFound"}:
            raise
        existing = None
    stat_elapsed = perf_counter() - stat_started
    byte_size = tile_path.stat().st_size
    upload_elapsed = 0.0
    if existing is None:
        upload_started = perf_counter()
        client.fput_object(
            settings["bucket"], object_key, str(tile_path), content_type="image/tiff",
            metadata={"checksum-sha256": checksum},
            num_parallel_uploads=minio_parallel_uploads,
        )
        upload_elapsed = perf_counter() - upload_started
    else:
        metadata = {str(name).lower(): str(value) for name, value in (getattr(existing, "metadata", {}) or {}).items()}
        existing_checksum = metadata.get("checksum-sha256") or metadata.get("x-amz-meta-checksum-sha256")
        if getattr(existing, "size", None) != byte_size or existing_checksum != checksum:
            raise ValueError(f"immutable entity tile collision for {object_key}")
    return f"s3://{settings['bucket']}/{object_key}", stat_elapsed, upload_elapsed


def _execute_raster_dataset(value: dict[str, Any]) -> dict[str, Any]:
    """Ray worker body for one entity task payload or the single-task fallback.

    Entity batches always carry ``grid_type == "isea4h"`` payloads; the
    non-entity ``logical-window`` branch is the explicit compatibility boundary
    retained for non-entity raster payloads submitted via ``run_dataset_on_ray``.
    """
    import socket
    from concurrent.futures import ThreadPoolExecutor

    os.environ.setdefault("GDAL_CACHEMAX", "128")
    import rasterio
    from grid_core.app.core.enums import BoundaryType
    from grid_core.app.models.grid_address import GridAddress
    from grid_core.app.models.grid_cell import GridCell
    from grid_core.sdk import CubeEncoderSDK
    from minio import Minio
    from rasterio.errors import WindowError
    from rasterio.mask import geometry_window
    from rasterio.warp import transform_bounds, transform_geom
    from rasterio.windows import Window, from_bounds, intersection

    from cube_split import runtime_config as worker_runtime_config
    from cube_split.jobs.ray_partition_core import cache_source_cog

    minio_settings = worker_runtime_config.minio_settings()
    settings = {
        "endpoint": minio_settings.endpoint,
        "access_key": minio_settings.access_key,
        "secret_key": minio_settings.secret_key,
        "bucket": minio_settings.bucket,
        "secure": minio_settings.secure,
    }
    client = Minio(
        settings["endpoint"], access_key=settings["access_key"], secret_key=settings["secret_key"], secure=settings["secure"]
    )
    try:
        minio_parallel_uploads = int(
            value.get("entity_minio_parallel_uploads")
            or worker_runtime_config.env_text("CUBE_ENTITY_MINIO_PARALLEL_UPLOADS", "3")
        )
    except (TypeError, ValueError):
        minio_parallel_uploads = 3
    minio_parallel_uploads = max(1, min(minio_parallel_uploads, 8))

    def persist_entity_tile(item: tuple[bytes, str, str]) -> tuple[str, float, float]:
        return _persist_entity_tile(client, settings, minio_parallel_uploads, item)

    def persist_entity_tile_path(item: tuple[Path, str, str]) -> tuple[str, float, float]:
        return _persist_entity_tile_path(client, settings, minio_parallel_uploads, item)

    dataset = value["dataset"]
    grid_type = value["grid_type"]
    requested_grid_level = int(value["requested_grid_level"])
    entity = grid_type == "isea4h"
    timing = TimingRecorder("raster_worker", capture_compute_intervals=True)
    timing.set_attribute("partition_method", "entity" if entity else "logical")
    timing.set_attribute("worker_hostname", socket.gethostname())
    timing.set_attribute("grid_type", grid_type)
    timing.set_attribute("requested_grid_level", requested_grid_level)
    timing.set_attribute("entity_output", entity)
    sdk = CubeEncoderSDK()
    cells: dict[tuple[str, int, str | None], dict[str, Any]] = {}
    tiles: list[dict[str, Any]] = []
    indexes: list[dict[str, Any]] = []
    for asset in dataset["assets"]:
        acquisition_time = asset["time_start"]
        timestamp = _parse_utc_timestamp(acquisition_time)
        bucket = _time_bucket_from_timestamp(timestamp, value["time_granularity"])
        source_uri = str(asset["cog_uri"])
        parsed = urlparse(source_uri)
        if parsed.scheme != "s3" or not parsed.netloc:
            raise ValueError("normalized source COG must use an accessible MinIO bucket")
        cache_metrics: dict[str, Any] = {}
        with timing.phase("source.cache"):
            local_path = cache_source_cog(
                source_uri,
                _entity_source_cache_dir(),
                client,
                parsed.netloc,
                metrics=cache_metrics,
            )
        timing.add_phase("source.download", float(cache_metrics.get("download_elapsed_sec") or 0.0))
        timing.add_counter("source_cache_hit_count" if cache_metrics.get("cache_hit") else "source_cache_miss_count")
        with timing.phase("source.checksum"):
            actual_source_checksum, _, checksum_cache_hit = _sha256_file_cached(local_path)
        timing.add_counter("source_checksum_cache_hit_count" if checksum_cache_hit else "source_checksum_cache_miss_count")
        if actual_source_checksum != asset["checksum"]:
            raise ValueError("source COG checksum does not match the strict loader contract")
        with timing.phase("source.raster_open", compute=True):
            source = rasterio.open(local_path)
        with source:
            bounds = source.bounds
            if source.crs and str(source.crs).upper() != "EPSG:4326":
                with timing.compute_interval():
                    source_bbox = _normalize_wgs84_bbox(transform_bounds(
                        source.crs, "EPSG:4326", bounds.left, bounds.bottom, bounds.right, bounds.top,
                    ))
            else:
                source_bbox = _normalize_wgs84_bbox([
                    bounds.left, bounds.bottom, bounds.right, bounds.top,
                ])
            planning_bbox = asset.get("planning_bbox")
            planned_bbox = _normalize_wgs84_bbox(planning_bbox) if planning_bbox is not None else None
            precomputed_cells = value.get("entity_cover_cells") if entity else None
            if precomputed_cells is not None:
                covered = [GridCell.model_validate(item) for item in precomputed_cells]
                timing.add_counter("grid_cover_reused_count")
            else:
                if planned_bbox is not None:
                    source_bbox = [
                        max(source_bbox[0], planned_bbox[0]),
                        max(source_bbox[1], planned_bbox[1]),
                        min(source_bbox[2], planned_bbox[2]),
                        min(source_bbox[3], planned_bbox[3]),
                    ]
                    if source_bbox[0] >= source_bbox[2] or source_bbox[1] >= source_bbox[3]:
                        continue
                try:
                    with timing.phase("grid.cover", compute=True):
                        covered = sdk.cover(
                            grid_type=grid_type,
                            requested_grid_level=requested_grid_level,
                            cover_mode=value["cover_mode"],
                            boundary_type=BoundaryType.BBOX,
                            bbox=source_bbox,
                            crs="EPSG:4326",
                        )
                except Exception as exc:
                    # Some SDK exception classes cannot be deserialized by Ray.
                    raise RuntimeError(f"grid cover failed: {exc}") from None
            asset_bands = [
                (band, _source_band_index(band, source.count))
                for band in dataset["bands"]
                if band["source_asset_id"] == asset["source_asset_id"]
            ]
            for cell in covered:
                timing.add_counter("grid_cell_count")
                if source.crs and str(source.crs).upper() != "EPSG:4326":
                    with timing.compute_interval():
                        cell_bounds = transform_bounds("EPSG:4326", source.crs, *cell.bbox)
                else:
                    cell_bounds = tuple(cell.bbox)
                try:
                    with timing.phase("grid.window_calculation", compute=True):
                        window = intersection(
                            from_bounds(*cell_bounds, transform=source.transform).round_offsets().round_lengths(),
                            Window(0, 0, source.width, source.height),
                        ).round_offsets().round_lengths()
                except WindowError:
                    continue
                if window.width <= 0 or window.height <= 0:
                    continue
                cell_key = (cell.space_code, int(cell.grid_level), cell.topology_code)
                cell_identity_fields = {
                    "dataset_id": dataset["dataset_id"], "output_version": value["output_version"],
                    "source_asset_id": asset["source_asset_id"], "band_code": "_cell", "grid_type": grid_type,
                    "grid_level": int(cell.grid_level), "space_code": cell.space_code,
                    "topology_code": cell.topology_code, "time_bucket": "_", "window_identity": "cell",
                }
                address = GridAddress(
                    grid_type=grid_type,
                    grid_level=int(cell.grid_level),
                    space_code=cell.space_code,
                    topology_code=cell.topology_code,
                )
                with timing.phase("grid.geometry", compute=True):
                    cell_geometry = cell.geometry or sdk.code_to_geometry(address=address)
                cells.setdefault(
                    cell_key,
                    {
                        "output_id": _output_id(**cell_identity_fields), "grid_type": grid_type,
                        "grid_level": int(cell.grid_level), "space_code": cell.space_code,
                        "topology_code": cell.topology_code, "bbox": cell.bbox, "geometry": cell_geometry,
                    },
                )
                band_records: list[tuple[dict[str, Any], int, dict[str, Any], dict[str, Any]]] = []
                # ST depends on the cell's real grid_level (cover cells can differ
                # from requested_grid_level) and the timestamp parsed once per asset.
                st_code = sdk.generate_st_code(
                    address=address,
                    timestamp=timestamp,
                    time_granularity=value["time_granularity"],
                ).st_code
                for band, source_band_index in asset_bands:
                    output_id = _output_id(
                        dataset_id=dataset["dataset_id"], output_version=value["output_version"],
                        source_asset_id=asset["source_asset_id"], band_code=band["band_code"],
                        grid_type=grid_type, grid_level=int(cell.grid_level), space_code=cell.space_code,
                        topology_code=cell.topology_code, time_bucket=bucket,
                        window_identity="entity" if entity else "logical-window",
                    )
                    tile_uri = source_uri
                    tile: dict[str, Any] = {
                        "output_id": output_id, "source_asset_id": asset["source_asset_id"], "band_code": band["band_code"],
                        "grid_type": grid_type, "grid_level": int(cell.grid_level), "space_code": cell.space_code,
                        "topology_code": cell.topology_code, "time_bucket": bucket,
                        "tile_kind": "entity_file" if entity else "logical_reference", "bbox": cell.bbox,
                    }
                    index: dict[str, Any] = {
                        "output_id": output_id + "-index", "tile_output_id": output_id if entity else None,
                        "source_asset_id": asset["source_asset_id"], "band_code": band["band_code"],
                        "acquisition_time": acquisition_time, "grid_type": grid_type,
                        "grid_level": int(cell.grid_level), "space_code": cell.space_code,
                        "topology_code": cell.topology_code, "time_bucket": bucket, "value_ref_uri": source_uri,
                        "attributes": {
                            "band_unit_id": (band.get("attributes") or {}).get("band_unit_id"),
                            "source_band_index": source_band_index,
                        },
                    }
                    index["st_code"] = st_code
                    band_records.append((band, source_band_index, tile, index))

                if entity:
                    # Entity batch tasks always take this branch.
                    geometry = cell_geometry
                    if source.crs and str(source.crs).upper() != "EPSG:4326":
                        with timing.compute_interval():
                            geometry = transform_geom("EPSG:4326", source.crs, geometry)
                    with timing.phase("entity.tile_window", compute=True):
                        dest_window = intersection(
                            geometry_window(source, [geometry]).round_offsets().round_lengths(),
                            Window(0, 0, source.width, source.height),
                        ).round_offsets().round_lengths()
                    block_pixels = _entity_read_block_pixels()
                    width, height = int(dest_window.width), int(dest_window.height)
                    stream_tile = width * height > block_pixels
                    timing.add_counter("entity_tile_pixel_count", width * height)
                    if stream_tile:
                        timing.add_counter("entity_tile_stream_count")
                    pending_tile_uploads: list[tuple[dict[str, Any], dict[str, Any], bytes | Path, str, str, int, int]] = []
                    staged_paths: list[Path] = []
                    try:
                        for band, source_band_index, tile, index in band_records:
                            object_key = f"partition/{dataset['dataset_id']}/versions/{value['output_version']}/tiles/{tile['output_id']}.tif"
                            payload: bytes | Path
                            if stream_tile:
                                with timing.phase("entity.tile_stream"):
                                    payload = _stream_entity_tile(
                                        source=source,
                                        geometry=geometry,
                                        dest_window=dest_window,
                                        source_band_index=source_band_index,
                                        profile=source.profile,
                                        path=_entity_tile_tmp_dir() / f"{tile['output_id']}.tif",
                                        block_pixels=block_pixels,
                                        timing=timing,
                                    )
                                staged_paths.append(payload)
                                with timing.phase("entity.tile_checksum"):
                                    checksum, _byte_size = _sha256_file(payload)
                            else:
                                with timing.phase("entity.tile_write"):
                                    payload = _encode_entity_tile(
                                        source=source,
                                        geometry=geometry,
                                        dest_window=dest_window,
                                        source_band_index=source_band_index,
                                        profile=source.profile,
                                        block_pixels=block_pixels,
                                        timing=timing,
                                    )
                                with timing.phase("entity.tile_checksum"):
                                    checksum = sha256(payload).hexdigest()
                            pending_tile_uploads.append(
                                (tile, index, payload, checksum, object_key, width, height)
                            )
                        upload_workers = min(
                            max(1, int(value.get("entity_upload_workers") or 1)),
                            len(pending_tile_uploads),
                        )
                        upload_items = [
                            (payload, checksum, object_key)
                            for _tile, _index, payload, checksum, object_key, _width, _height in pending_tile_uploads
                        ]
                        persist = persist_entity_tile_path if stream_tile else persist_entity_tile
                        if upload_workers == 1:
                            persisted = [persist(item) for item in upload_items]
                        else:
                            with ThreadPoolExecutor(max_workers=upload_workers, thread_name_prefix="cube-entity-tile") as pool:
                                futures = [pool.submit(persist, item) for item in upload_items]
                                persisted = [future.result() for future in futures]
                        for item, result in zip(pending_tile_uploads, persisted, strict=True):
                            tile, index, payload, checksum, object_key, width, height = item
                            tile_uri, stat_elapsed, upload_elapsed = result
                            timing.add_phase("minio.tile_stat", stat_elapsed)
                            if upload_elapsed:
                                timing.add_phase("minio.tile_upload", upload_elapsed)
                            byte_size = len(payload) if isinstance(payload, bytes) else int(Path(payload).stat().st_size)
                            tile.update({"tile_uri": tile_uri, "checksum": checksum, "byte_size": byte_size, "width": width, "height": height})
                            index.update({"value_ref_uri": tile_uri, "window_col_off": None, "window_row_off": None, "window_width": None, "window_height": None})
                    finally:
                        for staged_path in staged_paths:
                            try:
                                Path(staged_path).unlink(missing_ok=True)
                            except OSError:
                                logger.warning("unable to remove streamed entity tile %s", staged_path)
                else:
                    # Explicit compatibility boundary: only non-entity payloads
                    # routed through run_dataset_on_ray reach this logical reference path.
                    for band, _source_band_index_value, tile, index in band_records:
                        tile["tile_uri"] = source_uri
                        index.update({
                            "window_col_off": int(window.col_off), "window_row_off": int(window.row_off),
                            "window_width": int(window.width), "window_height": int(window.height),
                        })
                for _band, _source_band_index_value, tile, index in band_records:
                    tiles.append(tile)
                    indexes.append(index)
                    timing.add_counter("tile_count")
                    timing.add_counter("index_count")
    return {
        "dataset_id": dataset["dataset_id"], "task_id": value["task_id"], "output_version": value["output_version"],
        "grid_type": grid_type, "requested_grid_level": requested_grid_level,
        "partition_method": "entity" if entity else "logical",
        "execution_engine": "ray",
        "object_prefix": f"partition/{dataset['dataset_id']}/versions/{value['output_version']}/",
        "tiles": tiles, "indexes": indexes, "grid_cells": list(cells.values()),
        "timings": {"worker": timing.finish()},
    }


def _entity_payload_group_key(payload: dict[str, Any]) -> tuple[Any, ...]:
    """Return the execution identity shared by compatible entity band units."""
    dataset = payload.get("dataset") or {}
    asset_ids = tuple(sorted(str(asset.get("source_asset_id")) for asset in dataset.get("assets") or []))
    return (
        str(dataset.get("dataset_id") or ""),
        str(payload.get("task_id") or ""),
        str(payload.get("output_version") or ""),
        str(payload.get("grid_type") or ""),
        int(payload.get("requested_grid_level") or 0),
        str(payload.get("cover_mode") or ""),
        int(payload.get("max_cells_per_asset") or 0),
        str(payload.get("time_granularity") or ""),
        payload.get("max_observations"),
        str(payload.get("ray_address") or ""),
        asset_ids,
    )


def _entity_bands_per_task(default: int = 1) -> int:
    """Limit same-source bands per task so grouping does not erase parallelism."""
    try:
        value = int(runtime_config.env_text("CUBE_ENTITY_BANDS_PER_TASK", str(default)))
    except (TypeError, ValueError):
        value = default
    return max(1, min(value, 32))


def _entity_upload_workers(default: int = 4) -> int:
    """Return the bounded per-task MinIO I/O concurrency."""
    try:
        value = int(runtime_config.env_text("CUBE_ENTITY_UPLOAD_WORKERS", str(default)))
    except (TypeError, ValueError):
        value = default
    return max(1, min(value, 16))


def _entity_minio_parallel_uploads(default: int = 3) -> int:
    """Return the bounded multipart connection count for each MinIO put."""
    try:
        value = int(runtime_config.env_text("CUBE_ENTITY_MINIO_PARALLEL_UPLOADS", str(default)))
    except (TypeError, ValueError):
        value = default
    return max(1, min(value, 8))


def _group_entity_payloads(payloads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Combine same-source band payloads while retaining original unit indexes."""
    groups: list[dict[str, Any]] = []
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for unit_index, payload in enumerate(payloads):
        key = _entity_payload_group_key(payload)
        group = by_key.get(key)
        if group is None:
            group = {
                "payload": dict(payload),
                "payload_indexes": [],
                "assets": {},
                "bands": [],
                "unit_band_counts": [],
            }
            by_key[key] = group
            groups.append(group)
        group["payload_indexes"].append(unit_index)
        dataset = payload.get("dataset") or {}
        for asset in dataset.get("assets") or []:
            group["assets"].setdefault(str(asset["source_asset_id"]), asset)
        group["unit_band_counts"].append(len(dataset.get("bands") or []))
        seen_bands = {
            (str(item.get("source_asset_id")), str(item.get("band_code")))
            for item in group["bands"]
        }
        for band in dataset.get("bands") or []:
            band_key = (str(band.get("source_asset_id")), str(band.get("band_code")))
            if band_key not in seen_bands:
                group["bands"].append(band)
                seen_bands.add(band_key)

    band_limit = _entity_bands_per_task()
    split_groups: list[dict[str, Any]] = []
    for group in groups:
        payload_indexes = list(group["payload_indexes"])
        bands = list(group["bands"])
        if any(count != 1 for count in group["unit_band_counts"]):
            chunks = [(payload_indexes, bands)]
        else:
            # Slice unique bands, then attach every unit whose band falls in
            # that slice.  Slicing payload_indexes in lockstep with the already
            # de-duplicated band list produced empty chunks for duplicate
            # same-asset band units.
            unit_band_keys = {
                unit_index: {
                    (str(band.get("source_asset_id")), str(band.get("band_code")))
                    for band in (payloads[unit_index].get("dataset") or {}).get("bands") or []
                }
                for unit_index in payload_indexes
            }
            chunks = []
            for start in range(0, len(bands), band_limit):
                chunk_bands = bands[start:start + band_limit]
                chunk_band_keys = {
                    (str(band.get("source_asset_id")), str(band.get("band_code")))
                    for band in chunk_bands
                }
                chunk_indexes = [
                    unit_index for unit_index in payload_indexes
                    if unit_band_keys.get(unit_index, set()) & chunk_band_keys
                ]
                if chunk_indexes:
                    chunks.append((chunk_indexes, chunk_bands))
        for chunk_indexes, chunk_bands in chunks:
            chunk = dict(group)
            payload = dict(group["payload"])
            dataset = dict(payload["dataset"])
            selected_asset_ids = {str(band["source_asset_id"]) for band in chunk_bands}
            dataset["assets"] = [
                asset for asset_id, asset in group["assets"].items()
                if asset_id in selected_asset_ids
            ]
            dataset["bands"] = chunk_bands
            payload["dataset"] = dataset
            payload["batch_group_unit_count"] = len(chunk_indexes)
            chunk["payload"] = payload
            chunk["payload_indexes"] = chunk_indexes
            chunk["bands"] = chunk_bands
            split_groups.append(chunk)
    return split_groups


def _entity_band_keys(payload: dict[str, Any]) -> set[tuple[str, str]]:
    dataset = payload.get("dataset") or {}
    return {
        (str(band.get("source_asset_id")), str(band.get("band_code")))
        for band in dataset.get("bands") or []
    }


def _entity_row_key(kind: str, row: dict[str, Any]) -> str:
    key = str(row.get("output_id") or "")
    if not key and kind == "grid_cells":
        key = ":".join(
            str(row.get(item) or "")
            for item in ("grid_type", "grid_level", "space_code", "topology_code")
        )
    return key


def _merge_extra_result_value(target: dict[str, Any], key: str, value: Any) -> None:
    if key not in target:
        target[key] = value
        return
    existing = target[key]
    if isinstance(existing, list) and isinstance(value, list):
        combined = list(existing)
        for item in value:
            if item not in combined:
                combined.append(item)
        target[key] = combined
    elif isinstance(existing, dict) and isinstance(value, dict):
        merged = dict(existing)
        merged.update(value)
        target[key] = merged


def _cancel_ray_refs(ray: Any, refs: Iterable[Any]) -> None:
    for ref in list(refs):
        try:
            ray.cancel(ref, force=True)
        except Exception:
            pass


def _cancel_pending(ray: Any, pending: dict[Any, dict[str, Any]]) -> None:
    if not pending:
        return
    _cancel_ray_refs(ray, list(pending))
    pending.clear()


def _cancel_failed_group_pending(
    ray: Any,
    pending: dict[Any, dict[str, Any]],
    group_errors: list[str | None],
    *,
    keep_until_terminal: bool = False,
) -> None:
    for reference, meta in list(pending.items()):
        if group_errors[meta["group_index"]] is not None and not meta.get("cancel_requested"):
            _cancel_ray_refs(ray, [reference])
            if keep_until_terminal:
                # ray.cancel is asynchronous and may itself fail. Keep charging
                # this reference until ray.wait observes its terminal state.
                meta["cancel_requested"] = True
            else:
                pending.pop(reference, None)


def _iter_entity_tasks(
    groups: list[dict[str, Any]],
    *,
    ray_parallelism: int,
    group_errors: list[str | None],
    unit_timings: list[TimingRecorder],
    cancellation_check: Callable[[], bool] | None,
    adaptive_subdivision: bool = False,
):
    """Yield entity task payloads lazily: one asset plan at a time."""
    def check_cancelled() -> None:
        if cancellation_check is not None and cancellation_check():
            raise PartitionCancelledError("Partition task cancelled")

    task_index = 0
    for group_index, group in enumerate(groups):
        if group_errors[group_index] is not None:
            continue
        payload = group["payload"]
        unit_index = group["payload_indexes"][0]
        driver_timing = unit_timings[unit_index]
        try:
            for asset in list((payload.get("dataset") or {}).get("assets") or []):
                if group_errors[group_index] is not None:
                    break
                check_cancelled()
                asset_bbox = asset.get("bbox")
                if not isinstance(asset_bbox, (list, tuple)) or len(asset_bbox) != 4:
                    raise ValueError("entity source asset bbox is required for parallel planning")
                cover_cells = _entity_cover_cells(
                    grid_type=payload["grid_type"],
                    requested_grid_level=int(payload["requested_grid_level"]),
                    cover_mode=str(payload["cover_mode"]),
                    asset_bbox=asset_bbox,
                    timing=driver_timing,
                )
                check_cancelled()
                driver_timing.add_counter("grid_cover_cell_count", len(cover_cells))
                tasks = _plan_entity_tasks(
                    cover_cells,
                    asset_bbox=asset_bbox,
                    parallelism=ray_parallelism,
                    asset=asset,
                    adaptive=adaptive_subdivision,
                )
                check_cancelled()
                if not tasks:
                    driver_timing.add_counter("entity_empty_shard_count")
                for task in tasks:
                    if group_errors[group_index] is not None:
                        break
                    check_cancelled()
                    task_asset = {**asset, "planning_bbox": task["planning_bbox"]}
                    task_dataset = {**payload["dataset"], "assets": [task_asset]}
                    task_payload = {
                        **payload,
                        "dataset": task_dataset,
                        "batch_group_index": group_index,
                        "entity_cover_cells": task["cells"],
                        "entity_upload_workers": _entity_upload_workers(),
                        "entity_minio_parallel_uploads": _entity_minio_parallel_uploads(),
                    }
                    meta = {
                        "group_index": group_index,
                        "unit_index": unit_index,
                        "task_index": task_index,
                        "cell_count": int(task["cell_count"]),
                        "estimated_pixels": float(task["estimated_pixels"]),
                    }
                    task_index += 1
                    driver_timing.add_counter("entity_cell_task_count", int(task["cell_count"]))
                    driver_timing.add_counter("entity_estimated_pixel_count", int(round(float(task["estimated_pixels"]))))
                    yield task_payload, meta
        except PartitionCancelledError:
            raise
        except Exception as exc:
            group_errors[group_index] = str(exc)


def run_entity_dataset_jobs(
    payloads: list[dict[str, Any]],
    runtime_env: dict[str, Any] | None = None,
    cancellation_check: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    """Plan and execute entity units lazily through one bounded, cancellable Ray queue."""
    if not payloads:
        return []
    non_entity_grid_types = sorted({
        str(payload.get("grid_type") or "")
        for payload in payloads
        if str(payload.get("grid_type") or "") != "isea4h"
    })
    if non_entity_grid_types:
        raise ValueError(
            "entity batch execution requires isea4h payloads; "
            f"use run_dataset_on_ray for {', '.join(item or '<missing>' for item in non_entity_grid_types)}"
        )
    import ray

    batch_timing = TimingRecorder("raster_batch_driver")
    batch_timing.set_attribute("partition_method", "entity")
    batch_timing.set_attribute("ray_address", payloads[0]["ray_address"])
    groups = _group_entity_payloads(payloads)
    batch_timing.set_attribute("entity_unit_count", len(payloads))
    batch_timing.set_attribute("entity_group_count", len(groups))
    batch_timing.set_attribute("entity_bands_per_task", _entity_bands_per_task())
    batch_timing.set_attribute("entity_upload_workers", _entity_upload_workers())
    batch_timing.set_attribute("entity_minio_parallel_uploads", _entity_minio_parallel_uploads())
    worker_container_limit = _requested_worker_container_limit(payloads[0])
    # The explicit per-asset planning granularity stays independent from the
    # batch-wide budget; adaptive subdivision may raise it when few asset/band
    # streams leave the recognized CPU capacity and in-flight budget idle.
    ray_parallelism = _entity_ray_parallelism()
    batch_timing.set_attribute("ray_parallelism", ray_parallelism)

    with _RAY_INIT_LOCK:
        if not ray.is_initialized():
            with batch_timing.phase("ray.init"):
                ray.init(
                    address=payloads[0]["ray_address"],
                    ignore_reinit_error=True,
                    include_dashboard=False,
                    logging_level=ray_logging_level(),
                    runtime_env=_ray_init_runtime_env(runtime_env),
                )
        else:
            batch_timing.add_counter("ray_init_reused")

    # Ray capacity is only queryable once ray.init() has attached this driver to
    # the cluster; querying before init leaves the budget on the parallelism
    # fallback and can serialize otherwise independent tasks.
    options = _entity_task_options(payloads[0].get("worker_container_limit"))
    managed_grant = dispatch_slot_grant()
    capacity_interval = _capacity_refresh_seconds("CUBE_ENTITY_CAPACITY_REFRESH_SECONDS", 0)
    if managed_grant is not None and not capacity_interval:
        capacity_interval = 5.0
    capacity_poll = None
    capacity_ceiling = DEFAULT_ENTITY_MAX_IN_FLIGHT_CAP
    if capacity_interval:
        capacity_ceiling = _entity_max_in_flight(
            worker_container_limit, cpu_capacity=float(DEFAULT_ENTITY_MAX_IN_FLIGHT_CAP)
        )
        capacity_poll = RayCapacityPoll(
            lambda: read_ray_capacity(ray, options),
            interval=max(1.0, capacity_interval),
            # A driver capped at the current slot count cannot signal demand
            # to KubeRay. Keep at most one extra real task inside all limits.
            allow_pending_probe=managed_grant is not None or runtime_config.env_text(
                "CUBE_ENTITY_AUTOSCALE_PROBE", "0"
            ) == "1",
            unavailable_timeout=max(
                1.0, _capacity_refresh_seconds("CUBE_ENTITY_CAPACITY_UNAVAILABLE_SECONDS", 300)
            ),
        )
        max_in_flight = capacity_poll.budget(capacity_ceiling, pending=False)
        cpu_capacity = capacity_poll.snapshot.total_cpu if capacity_poll.snapshot is not None else None
    else:
        cpu_capacity = _ray_entity_cpu_capacity(ray)
        max_in_flight = _entity_max_in_flight(
            worker_container_limit,
            parallelism=ray_parallelism,
            ray=ray,
            cpu_capacity=cpu_capacity,
        )
    adaptive_enabled = _entity_adaptive_subdivision_enabled()
    stream_count = _entity_planning_stream_count(groups)
    asset_parallelism = _entity_adaptive_planning_parallelism(
        ray_parallelism=ray_parallelism,
        max_in_flight=max_in_flight,
        stream_count=stream_count,
        cpu_capacity=cpu_capacity,
        enabled=adaptive_enabled,
    )
    batch_timing.set_attribute("max_in_flight", max_in_flight)
    batch_timing.set_attribute("in_flight_budget", max_in_flight)
    batch_timing.set_attribute("ray_cpu_capacity", cpu_capacity)
    batch_timing.set_attribute("asset_parallelism", asset_parallelism)
    batch_timing.set_attribute("entity_planning_stream_count", stream_count)
    batch_timing.set_attribute("entity_adaptive_subdivision", adaptive_enabled)
    unit_timings = [TimingRecorder("raster_driver") for _ in payloads]
    for index, (timing, payload) in enumerate(zip(unit_timings, payloads, strict=True)):
        timing.set_attribute("partition_method", "entity")
        timing.set_attribute("ray_address", payload["ray_address"])
        timing.set_attribute("grid_type", payload.get("grid_type"))
        timing.set_attribute("ray_parallelism", ray_parallelism)
        timing.set_attribute("asset_parallelism", asset_parallelism)
        timing.set_attribute("entity_planning_stream_count", stream_count)
        timing.set_attribute("entity_adaptive_subdivision", adaptive_enabled)
        timing.set_attribute("batch_unit_index", index)
        timing.set_attribute("batch_unit_count", len(payloads))

    execute_fn = _cached_remote(ray, _execute_raster_dataset)
    dynamic_locality = capacity_poll is not None and runtime_config.bool_option(
        runtime_config.env_text("CUBE_ENTITY_ELASTIC_LOCALITY", "0"), default=False
    )
    locality_networks = _entity_preferred_node_cidrs() if dynamic_locality else []
    preferred_nodes = None if dynamic_locality else _entity_preferred_node_selector(ray, options)
    unit_to_group: dict[int, int] = {
        unit_index: group_index
        for group_index, group in enumerate(groups)
        for unit_index in group["payload_indexes"]
    }
    group_errors: list[str | None] = [None] * len(groups)
    group_worker_timings: list[dict[int, dict[str, Any]]] = [{} for _ in groups]
    group_merged: list[dict[str, dict[str, dict[str, Any]]]] = [
        {"tiles": {}, "indexes": {}, "grid_cells": {}} for _ in groups
    ]
    group_row_order: list[dict[str, dict[str, tuple[int, int]]]] = [
        {"tiles": {}, "indexes": {}, "grid_cells": {}} for _ in groups
    ]
    group_extra_parts: list[dict[str, dict[int, Any]]] = [{} for _ in groups]
    standard_keys = {
        "dataset_id", "task_id", "output_version", "grid_type", "requested_grid_level",
        "partition_method", "execution_engine", "object_prefix", "tiles", "indexes",
        "grid_cells", "timings",
    }

    def merge_ready_result(group_index: int, meta: dict[str, Any], result: Any) -> None:
        if not isinstance(result, dict):
            raise ValueError("entity task result must be a dict")
        merged = group_merged[group_index]
        orders = group_row_order[group_index]
        task_index = int(meta["task_index"])
        for kind in ("tiles", "indexes", "grid_cells"):
            for row_index, row in enumerate(result.get(kind) or []):
                key = _entity_row_key(kind, row)
                existing = merged[kind].get(key)
                order_key = (task_index, row_index)
                if existing is not None:
                    if existing != row:
                        raise ValueError(f"conflicting {kind} output_id across entity tasks: {key}")
                    if order_key < orders[kind][key]:
                        orders[kind][key] = order_key
                    continue
                merged[kind][key] = row
                orders[kind][key] = order_key
        result_timings = result.get("timings") if isinstance(result.get("timings"), dict) else {}
        if isinstance(result_timings.get("worker"), dict):
            group_worker_timings[group_index][task_index] = result_timings["worker"]
        for key, value in result.items():
            if key not in standard_keys:
                group_extra_parts[group_index].setdefault(key, {})[task_index] = value

    task_iterator = _iter_entity_tasks(
        groups,
        ray_parallelism=asset_parallelism,
        adaptive_subdivision=adaptive_enabled,
        group_errors=group_errors,
        unit_timings=unit_timings,
        cancellation_check=cancellation_check,
    )
    pending: dict[Any, dict[str, Any]] = {}
    affinity_hints: dict[Any, str] = {}
    exhausted = False
    peak_in_flight = 0
    planning_elapsed = 0.0
    # Bound lookahead to the initial dispatch window. Prioritize large
    # tiles across bands, preserving task_index for deterministic merging.
    if adaptive_enabled and asset_parallelism > 1 and len(groups) > 1:
        from itertools import chain, islice

        planning_started = perf_counter()
        first_wave = sorted(
            islice(task_iterator, max_in_flight),
            key=lambda item: item[1]["estimated_pixels"],
            reverse=True,
        )
        task_iterator = chain(first_wave, task_iterator)
        planning_elapsed += perf_counter() - planning_started
    execution_started: float | None = None
    wait_timeout = _entity_wait_timeout()
    if capacity_poll is not None:
        wait_timeout = min(wait_timeout, max(1.0, capacity_interval))
    active_budget = max_in_flight
    try:
        while not exhausted or pending:
            if cancellation_check is not None and cancellation_check():
                _cancel_pending(ray, pending)
                raise PartitionCancelledError("Partition task cancelled")
            _cancel_failed_group_pending(ray, pending, group_errors, keep_until_terminal=managed_grant is not None)
            if capacity_poll is not None and not exhausted:
                active_budget = capacity_poll.budget(capacity_ceiling, pending=bool(pending))
                max_in_flight = max(max_in_flight, active_budget)
            while not exhausted and len(pending) < active_budget:
                if cancellation_check is not None and cancellation_check():
                    _cancel_pending(ray, pending)
                    raise PartitionCancelledError("Partition task cancelled")
                planning_started = perf_counter()
                try:
                    task_payload, meta = next(task_iterator)
                except StopIteration:
                    planning_elapsed += max(0.0, perf_counter() - planning_started)
                    exhausted = True
                    break
                planning_elapsed += max(0.0, perf_counter() - planning_started)
                _cancel_failed_group_pending(ray, pending, group_errors, keep_until_terminal=managed_grant is not None)
                if cancellation_check is not None and cancellation_check():
                    _cancel_pending(ray, pending)
                    raise PartitionCancelledError("Partition task cancelled")
                if group_errors[meta["group_index"]] is not None:
                    continue
                if execution_started is None:
                    execution_started = perf_counter()
                task_options = options
                target_node: str | None = None
                route: str | None = None
                if dynamic_locality and capacity_poll is not None:
                    # Retain hints only for live references. A hint is not a
                    # placement guarantee: Ray may choose a different node.
                    for stale_ref in affinity_hints.keys() - pending.keys():
                        affinity_hints.pop(stale_ref)
                    target = preferred_target(capacity_poll.snapshot, locality_networks, affinity_hints.values())
                    if target is not None:
                        target_node, route = target
                elif preferred_nodes is not None:
                    target_node = preferred_nodes.next_node_id()
                if target_node is not None:
                    strategy = _entity_node_affinity_strategy(ray, target_node, spill_if_busy=dynamic_locality)
                    if strategy is not None:
                        task_options = {**options, "scheduling_strategy": strategy}
                    else:
                        target_node = None
                if dynamic_locality:
                    counter = f"ray_locality_hint_{route}" if target_node is not None else "ray_locality_default"
                    batch_timing.add_counter(counter)
                with batch_timing.phase("ray.task_submit"):
                    reference = execute_fn.options(**task_options).remote(task_payload)
                pending[reference] = meta
                if dynamic_locality and target_node is not None:
                    affinity_hints[reference] = target_node
                peak_in_flight = max(peak_in_flight, len(pending))
                batch_timing.add_counter("ray_task_submit_count")
            _cancel_failed_group_pending(ray, pending, group_errors, keep_until_terminal=managed_grant is not None)
            if not pending:
                if exhausted:
                    break
                continue
            ready: list[Any] = []
            while not ready:
                if cancellation_check is not None and cancellation_check():
                    _cancel_pending(ray, pending)
                    raise PartitionCancelledError("Partition task cancelled")
                with batch_timing.phase("ray.wait"):
                    ready, _ = ray.wait(list(pending), num_returns=1, timeout=wait_timeout)
                batch_timing.add_counter("ray_wait_batch_count")
                if ready or capacity_poll is not None:
                    break
            if capacity_poll is not None and not ready and exhausted:
                # No more tasks to submit, but even the last pending reference
                # needs the no-eligible-worker timeout and a current snapshot.
                capacity_poll.budget(capacity_ceiling)
            batch_timing.add_counter("ray_ready_ref_count", len(ready))
            for reference in ready:
                if reference not in pending:
                    continue
                meta = pending.pop(reference)
                affinity_hints.pop(reference, None)
                group_index = meta["group_index"]
                if meta.get("cancel_requested"):
                    continue
                try:
                    with batch_timing.phase("ray.result_get"):
                        result = ray.get(reference)
                    merge_ready_result(group_index, meta, result)
                    if capacity_poll is not None:
                        capacity_poll.record_progress()
                    batch_timing.add_counter("ray_task_completed_count")
                except PartitionCancelledError:
                    raise
                except Exception as exc:
                    group_errors[group_index] = str(exc)
                    _cancel_failed_group_pending(
                        ray, pending, group_errors, keep_until_terminal=managed_grant is not None,
                    )
    except BaseException:
        _cancel_pending(ray, pending)
        raise

    execution_finished = perf_counter()
    if capacity_poll is not None:
        batch_timing.set_attribute("max_in_flight", max_in_flight)
        batch_timing.set_attribute("in_flight_budget", max_in_flight)
        batch_timing.set_attribute("ray_capacity_refreshes", capacity_poll.refreshes)
        batch_timing.set_attribute("ray_capacity_errors", capacity_poll.errors)
        batch_timing.set_attribute("ray_capacity_ceiling", capacity_ceiling)
        snapshot = capacity_poll.snapshot
        batch_timing.set_attribute("ray_eligible_cpu_total", snapshot.total_cpu if snapshot else None)
        batch_timing.set_attribute("ray_eligible_cpu_available", snapshot.available_cpu if snapshot else None)
        batch_timing.set_attribute("ray_eligible_slots_total", snapshot.total_slots if snapshot else None)
        batch_timing.set_attribute("ray_eligible_slots_available", snapshot.available_slots if snapshot else None)
        batch_timing.set_attribute("ray_cluster_pending_task_bundles", snapshot.pending_task_bundles if snapshot else None)
    batch_timing.set_attribute("planning_elapsed_sec", round(planning_elapsed, 6))
    batch_timing.set_attribute(
        "execution_elapsed_sec",
        round(max(0.0, execution_finished - execution_started), 6) if execution_started is not None else 0.0,
    )
    batch_timing.set_attribute("in_flight_peak", peak_in_flight)
    for timing in unit_timings:
        timing.set_attribute("max_in_flight", max_in_flight)
        timing.set_attribute("in_flight_budget", max_in_flight)
        timing.set_attribute("in_flight_peak", peak_in_flight)
        timing.set_attribute("ray_cpu_capacity", cpu_capacity)
    batch_record = batch_timing.finish()
    ordered_rows: list[dict[str, dict[str, dict[str, Any]]]] = []
    merged_extra: list[dict[str, Any]] = []
    ordered_worker_timings: list[list[dict[str, Any]]] = []
    for group_index in range(len(groups)):
        merged = group_merged[group_index]
        orders = group_row_order[group_index]
        ordered_rows.append({
            kind: {
                key: merged[kind][key]
                for key in sorted(merged[kind], key=lambda item_key: orders[kind][item_key])
            }
            for kind in ("tiles", "indexes", "grid_cells")
        })
        extra: dict[str, Any] = {}
        for key, parts in group_extra_parts[group_index].items():
            for task_index in sorted(parts):
                _merge_extra_result_value(extra, key, parts[task_index])
        merged_extra.append(extra)
        timings_map = group_worker_timings[group_index]
        ordered_worker_timings.append([timings_map[index] for index in sorted(timings_map)])

    first_success_unit = next(
        (
            unit_index for unit_index in range(len(payloads))
            if group_errors[unit_to_group[unit_index]] is None
        ),
        None,
    )
    outcomes: list[dict[str, Any]] = []
    for unit_index, payload in enumerate(payloads):
        group_index = unit_to_group[unit_index]
        group = groups[group_index]
        if group_errors[group_index] is not None:
            outcomes.append({"error": group_errors[group_index]})
            continue
        unit_rows: dict[str, dict[str, Any]] = {"tiles": {}, "indexes": {}, "grid_cells": {}}
        band_keys = _entity_band_keys(payload)
        for kind in ("tiles", "indexes"):
            for output_id, row in ordered_rows[group_index][kind].items():
                row_key = (str(row.get("source_asset_id")), str(row.get("band_code")))
                if row_key in band_keys:
                    unit_rows[kind][output_id] = row
        first_unit_index = group["payload_indexes"][0]
        if unit_index == first_unit_index:
            unit_rows["grid_cells"] = dict(ordered_rows[group_index]["grid_cells"])
        result = {
            "dataset_id": payload["dataset"]["dataset_id"],
            "task_id": payload["task_id"],
            "output_version": payload["output_version"],
            "grid_type": payload["grid_type"],
            "requested_grid_level": int(payload["requested_grid_level"]),
            "partition_method": "entity",
            "execution_engine": "ray",
            "ray_parallelism": ray_parallelism,
            "object_prefix": f"partition/{payload['dataset']['dataset_id']}/versions/{payload['output_version']}/",
            **{kind: list(rows.values()) for kind, rows in unit_rows.items()},
            "timings": {
                "driver": unit_timings[unit_index].finish(),
                "workers": ordered_worker_timings[group_index] if unit_index == first_unit_index else [],
            },
        }
        if unit_index == first_unit_index:
            result.update(merged_extra[group_index])
        if unit_index == first_success_unit:
            # Record the batch driver wall clock once per batch, never per unit/group.
            result["timings"]["batch_driver"] = batch_record
        outcomes.append({"result": result})
    return outcomes


def run_dataset_on_ray(
    payload: dict[str, Any],
    runtime_env: dict[str, Any] | None = None,
    cancellation_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Execute one normalized raster/entity dataset on a configured Ray worker."""
    import ray

    assets = list((payload.get("dataset") or {}).get("assets") or [])
    if payload.get("grid_type") == "isea4h" and assets:
        outcome = run_entity_dataset_jobs([payload], runtime_env, cancellation_check)[0]
        if "error" in outcome:
            raise RuntimeError(str(outcome["error"]))
        return outcome["result"]

    partition_method = "entity" if payload.get("grid_type") == "isea4h" else "logical"
    driver_timing = TimingRecorder("raster_driver")
    driver_timing.set_attribute("partition_method", partition_method)
    driver_timing.set_attribute("ray_address", payload["ray_address"])
    driver_timing.set_attribute("grid_type", payload.get("grid_type"))
    with _RAY_INIT_LOCK:
        if not ray.is_initialized():
            with driver_timing.phase("ray.init"):
                ray.init(
                    address=payload["ray_address"],
                    ignore_reinit_error=True,
                    include_dashboard=False,
                    logging_level=ray_logging_level(),
                    runtime_env=_ray_init_runtime_env(runtime_env),
                )
        else:
            driver_timing.add_counter("ray_init_reused")
    # Non-isea4h payloads keep the single-task raster compatibility path; the
    # residual logical-window branch in _execute_raster_dataset is only reached
    # through this explicit boundary.
    execute = _cached_remote(ray, _execute_raster_dataset)
    with driver_timing.phase("ray.task_submit"):
        reference = execute.options(**_entity_task_options(
            payload.get("worker_container_limit"), include_num_cpus=False,
        )).remote(payload)
    with driver_timing.phase("ray.wait_get"):
        result = _wait_for_ray_result(ray, reference, cancellation_check)
    with driver_timing.phase("driver.result_merge"):
        existing_timings = result.get("timings") if isinstance(result.get("timings"), dict) else {}
    result["timings"] = {
        "driver": driver_timing.finish(),
        "workers": [existing_timings["worker"]] if isinstance(existing_timings.get("worker"), dict) else [],
    }
    return result
