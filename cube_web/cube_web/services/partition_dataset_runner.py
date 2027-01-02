"""Ray execution adapter for the normalized production dataset contract."""

from __future__ import annotations

import json
import logging
import math
import threading
from collections import OrderedDict, deque
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

from cube_split import runtime_config
from cube_split.jobs.ray_entity_dataset_job import (
    _geometry_bbox,
    _ray_init_runtime_env,
    _sha256_file_cached,
)
from cube_split.logging_config import ray_logging_level
from cube_split.partition_timing import TimingRecorder

from cube_web.services.partition_contracts import (
    OutputIdentity,
    make_grid_cell_output_id,
    make_output_id,
    normalize_grid_topology_code,
)

logger = logging.getLogger(__name__)

DEFAULT_CARBON_MAX_IN_FLIGHT = 4
DEFAULT_CARBON_MAX_IN_FLIGHT_CAP = 64
DEFAULT_CARBON_MAX_RETRIES = 1
DEFAULT_RAY_WORKER_MAX_CALLS = 100
_REMOTE_CACHE_MAX_SIZE = 32
_REMOTE_CACHE: OrderedDict[tuple[int, int, Any, int], tuple[Any, Any, Any]] = OrderedDict()
_REMOTE_CACHE_LOCK = threading.Lock()


def _ray_worker_max_calls() -> int:
    raw = str(runtime_config.env_text("CUBE_RAY_WORKER_MAX_CALLS", str(DEFAULT_RAY_WORKER_MAX_CALLS)) or "").strip()
    if not raw:
        return DEFAULT_RAY_WORKER_MAX_CALLS
    try:
        return max(0, int(raw))
    except ValueError:
        return DEFAULT_RAY_WORKER_MAX_CALLS


def _cached_remote(ray_module: Any, fn: Any, *, max_calls: int | None = None) -> Any:
    effective_max_calls = _ray_worker_max_calls() if max_calls is None else max(0, int(max_calls))
    remote_attr = ray_module.remote
    remote_id_target = getattr(remote_attr, "__func__", remote_attr)
    key = (id(ray_module), id(remote_id_target), fn, effective_max_calls)
    with _REMOTE_CACHE_LOCK:
        entry = _REMOTE_CACHE.get(key)
        if entry is not None and entry[0] is ray_module and entry[1] is remote_id_target:
            _REMOTE_CACHE.move_to_end(key)
            return entry[2]
    if effective_max_calls > 0:
        try:
            remote_fn = remote_attr(max_calls=effective_max_calls)(fn)
        except TypeError:
            remote_fn = remote_attr(fn)
    else:
        remote_fn = remote_attr(fn)
    with _REMOTE_CACHE_LOCK:
        existing = _REMOTE_CACHE.get(key)
        if existing is not None and existing[0] is ray_module and existing[1] is remote_id_target:
            _REMOTE_CACHE.move_to_end(key)
            return existing[2]
        _REMOTE_CACHE[key] = (ray_module, remote_id_target, remote_fn)
        _REMOTE_CACHE.move_to_end(key)
        while len(_REMOTE_CACHE) > _REMOTE_CACHE_MAX_SIZE:
            _REMOTE_CACHE.popitem(last=False)
    return remote_fn


class SourceObjectMissingError(ValueError):
    """Raised before Ray work starts when a loader-owned source object is missing or empty.

    Logical partition plans derive grid coverage from declared asset bbox metadata and
    only open source objects lazily, so a missing source would otherwise produce index
    rows referencing objects that do not exist until quality catches them later.
    """


def _record_asset_cell(
    cells: set[tuple[str, int, str | None]],
    cell: tuple[str, int, str | None],
    max_cells_per_asset: int,
) -> None:
    """Record one located raw observation cell."""
    cells.add(cell)


def _consume_observation_budget(remaining: int | None, consumed: int) -> int | None:
    if remaining is None:
        return None
    return max(0, remaining - consumed)


def _carbon_index_attributes(row: dict[str, Any], *, source_index: int) -> dict[str, Any]:
    return {
        "satellite": row["satellite"],
        "observation_id": row["observation_id"],
        "xco2": row["xco2"],
        "quality_flag": row["quality_flag"],
        "center_lon": row["center_lon"],
        "center_lat": row["center_lat"],
        "footprint_geojson": row["footprint_geojson"],
        "source_index": source_index,
        "metadata_json": row["metadata_json"],
        "product_type": row["product_type"],
    }


def _normalized_carbon_product_type(product_type: str) -> str:
    return str(product_type or "").strip().lower().replace("-", "_")


def _is_generic_sif_band(product_type: str, band_code: str) -> bool:
    """Generic SIF keeps one legacy sounding row per band for fact-level expansion."""
    is_sif = _normalized_carbon_product_type(product_type) in {"sif", "tansat_sif", "tansat_sif_l2"}
    return is_sif and str(band_code) == "sif"


def _finite_measurement_values(observation: Any) -> dict[str, float] | None:
    metadata = getattr(observation, "metadata", None)
    if not isinstance(metadata, dict):
        return None
    raw_values = metadata.get("measurement_values")
    if not isinstance(raw_values, dict) or not raw_values:
        return None
    values: dict[str, float] = {}
    for name, raw_value in raw_values.items():
        if isinstance(raw_value, bool):
            continue
        try:
            value = float(raw_value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value):
            values[str(name)] = value
    return values


def _carbon_positive_int_env(name: str) -> int | None:
    raw = runtime_config.env_text(name, "")
    if not str(raw or "").strip():
        return None
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def _carbon_max_retries() -> int:
    raw = runtime_config.env_text("CUBE_CARBON_MAX_RETRIES", str(DEFAULT_CARBON_MAX_RETRIES))
    try:
        return max(0, int(str(raw).strip()))
    except (TypeError, ValueError):
        return DEFAULT_CARBON_MAX_RETRIES


def _carbon_ray_cpu_capacity(ray: Any | None) -> float | None:
    if ray is None:
        return None
    for method_name in ("cluster_resources", "available_resources"):
        getter = getattr(ray, method_name, None)
        if not callable(getter):
            continue
        try:
            resources = getter()
        except Exception:  # noqa: BLE001 - capacity probing is best effort
            continue
        if not isinstance(resources, dict):
            continue
        try:
            cpu = float(resources.get("CPU", 0) or 0)
        except (TypeError, ValueError):
            continue
        if cpu > 0.0:
            return cpu
    return None


def _carbon_max_in_flight(worker_container_limit: int | None, *, ray: Any | None = None) -> int:
    """Resolve the bounded in-flight queue width from env, Worker limit and cluster CPU."""
    from cube_split.jobs.dispatch_limits import dispatch_slot_grant, dispatch_slot_limit

    try:
        explicit_limit = int(worker_container_limit or 0)
    except (TypeError, ValueError):
        explicit_limit = 0
    env_limit = _carbon_positive_int_env("CUBE_CARBON_MAX_IN_FLIGHT")
    if env_limit is None:
        env_limit = _carbon_positive_int_env("CUBE_LOGICAL_MAX_IN_FLIGHT")
    if explicit_limit > 0:
        budget = explicit_limit
        if env_limit is not None:
            budget = min(budget, env_limit)
    elif env_limit is not None:
        budget = env_limit
    else:
        budget = DEFAULT_CARBON_MAX_IN_FLIGHT
    budget = max(1, min(budget, DEFAULT_CARBON_MAX_IN_FLIGHT_CAP))
    if dispatch_slot_grant() is not None:
        # A durable dispatch grant is the hard Worker cap. Keep issuing up to
        # that demand while KubeRay scales out instead of stalling on the
        # instantaneous cluster CPU snapshot.
        return dispatch_slot_limit(max(1, budget))
    cpu_capacity = _carbon_ray_cpu_capacity(ray)
    if cpu_capacity is not None and cpu_capacity > 0.0:
        budget = min(budget, max(1, int(math.floor(cpu_capacity))))
    return dispatch_slot_limit(max(1, budget))


def _is_retryable_carbon_error(exc: BaseException) -> bool:
    """Retry transient infrastructure failures; never retry deterministic input errors."""
    from cube_split.jobs.cancellation import PartitionCancelledError

    non_retryable = (
        PartitionCancelledError,
        SourceObjectMissingError,
        ValueError,
        KeyError,
        TypeError,
        PermissionError,
        FileNotFoundError,
        ImportError,
        NotImplementedError,
    )
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, non_retryable):
            return False
        cause = getattr(current, "__cause__", None) or getattr(current, "__context__", None)
        if cause is None:
            cause = getattr(current, "cause", None)
        current = cause if isinstance(cause, BaseException) else None
    return True


def _carbon_slice_bounds(value: dict[str, Any], dataset: dict[str, Any]) -> tuple[int, int] | None:
    """Parse the optional top-level ``_carbon_slice=(start, stop)`` worker range."""
    raw = value.get("_carbon_slice")
    if raw is None:
        return None
    if len(dataset.get("assets") or []) != 1:
        raise ValueError("_carbon_slice requires a single-asset carbon payload")
    if isinstance(raw, dict):
        start = raw.get("start_index", raw.get("start"))
        stop = raw.get("stop_index", raw.get("stop"))
    elif isinstance(raw, (list, tuple)) and len(raw) == 2:
        start, stop = raw
    else:
        raise ValueError("_carbon_slice must be a (start, stop) pair")
    if isinstance(start, bool) or isinstance(stop, bool):
        raise ValueError("_carbon_slice bounds must be integers")
    try:
        start_index = int(start)
        stop_index = int(stop)
    except (TypeError, ValueError):
        raise ValueError("_carbon_slice bounds must be integers") from None
    if start_index < 0 or stop_index < start_index:
        raise ValueError("_carbon_slice must satisfy 0 <= start <= stop")
    return start_index, stop_index


def _carbon_verified_local_source(
    *,
    asset: dict[str, Any],
    client: Any,
    timing: TimingRecorder,
) -> tuple[Path, str, str, int]:
    """Download and checksum one loader-owned carbon source with existing cache semantics."""
    from cube_split.jobs.ray_partition_core import cache_source_cog

    source_uri = str(asset["source_uri"])
    parsed = urlparse(source_uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError("normalized carbon source must use an accessible MinIO bucket")
    source_format = str(asset["source_format"])
    suffix = Path(parsed.path).suffix.lower()
    allowed_suffixes = {
        "netcdf": {".nc", ".nc4"},
        "hdf5": {".h5", ".hdf", ".hdf5"},
        "sif": {".sif"},
    }
    if suffix not in allowed_suffixes.get(source_format, set()):
        raise ValueError(f"carbon source suffix {suffix!r} does not match source_format={source_format!r}")
    cache_metrics: dict[str, Any] = {}
    with timing.phase("source.cache"):
        local_path = cache_source_cog(
            source_uri,
            Path("/tmp/cube_split_source_cache") / "loader",
            client,
            parsed.netloc,
            metrics=cache_metrics,
        )
    timing.add_phase("source.download", float(cache_metrics.get("download_elapsed_sec") or 0.0))
    timing.add_counter("source_cache_hit_count" if cache_metrics.get("cache_hit") else "source_cache_miss_count")
    with timing.phase("source.checksum"):
        actual_source_checksum, source_size, checksum_cache_hit = _sha256_file_cached(local_path)
    timing.add_counter("source_checksum_cache_hit_count" if checksum_cache_hit else "source_checksum_cache_miss_count")
    if actual_source_checksum != asset["checksum"]:
        raise ValueError("carbon source checksum does not match the strict loader contract")
    return local_path, source_uri, actual_source_checksum, source_size


def _load_carbon_asset_observations(
    local_path: Path,
    *,
    product_type: str,
    source_uri: str,
    remaining_observations: int | None,
    carbon_slice: tuple[int, int] | None,
) -> list[Any]:
    """Load an asset fully or only its half-open raw-row slice within the row budget."""
    if carbon_slice is not None:
        from cube_split.partition.carbon import load_carbon_observation_slice

        start_index, stop_index = carbon_slice
        if remaining_observations is not None:
            stop_index = min(stop_index, remaining_observations)
        if start_index >= stop_index:
            return []
        return load_carbon_observation_slice(
            local_path,
            start_index,
            stop_index,
            product_type=product_type,
            source_uri=source_uri,
        )
    from cube_split.partition.carbon import load_observations_from_file

    return load_observations_from_file(
        local_path,
        max_observations=remaining_observations,
        product_type=product_type,
        source_uri=source_uri,
    )


def _locate_carbon_addresses(
    sdk: Any,
    *,
    grid_type: str,
    grid_level: int,
    observations: list[Any],
) -> list[Any]:
    """Batch-locate every observation address with one SDK call."""
    points = [[observation.lon, observation.lat] for observation in observations]
    return sdk.locate_space_codes(grid_type, grid_level, points)


def _carbon_generic_sif_row(
    observation: Any,
    config: Any,
    *,
    product_type: str,
    address: Any,
    time_bucket: str,
    st_code: str,
    selected_value: float,
) -> dict[str, Any]:
    """Build the generic legacy SIF row without serializing metadata twice."""
    from cube_split.partition.carbon import _footprint_geojson

    return {
        "data_type": "carbon",
        "satellite": observation.satellite,
        "product_type": product_type,
        "observation_id": observation.observation_id,
        "acq_time": observation.acq_time,
        "time_bucket": time_bucket,
        "grid_type": config.grid_type,
        "grid_level": int(address.grid_level),
        "space_code": address.space_code,
        "st_code": st_code,
        "xco2": selected_value,
        "quality_flag": observation.quality_flag,
        "center_lon": float(observation.lon),
        "center_lat": float(observation.lat),
        "footprint_geojson": _footprint_geojson(observation),
        "source_uri": observation.source_uri,
        "source_index": observation.source_index,
        "metadata_json": json.dumps(dict(observation.metadata), ensure_ascii=False),
    }


def _generate_carbon_st_codes(
    sdk: Any,
    *,
    grid_type: str,
    grid_level: int,
    time_granularity: str,
    addresses: list[Any],
    timestamps: list[Any],
) -> list[str]:
    """Batch-encode ST codes once per observation and reuse them across bands."""
    return sdk.generate_st_codes(
        grid_type=grid_type,
        grid_level=grid_level,
        space_codes=[address.space_code for address in addresses],
        timestamps=timestamps,
        time_granularity=time_granularity,
    )


def _execute_carbon_dataset_payload(value: dict[str, Any]) -> dict[str, Any]:
    """Partition one loader-owned carbon dataset inside a Ray worker."""
    import socket

    from cube_split import runtime_config as worker_runtime_config
    from cube_split.partition.carbon import (
        CarbonPartitionConfig,
        _partition_observation_row,
        _parse_time,
        _select_measurement,
        _time_bucket_from_datetime,
        normalize_carbon_product_type,
    )
    from grid_core.sdk import CubeEncoderSDK
    from minio import Minio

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

    dataset = value["dataset"]
    grid_type = value["grid_type"]
    requested_grid_level = int(value["requested_grid_level"])
    product_type = str(dataset.get("product_type") or "xco2")
    carbon_slice = _carbon_slice_bounds(value, dataset)
    slice_start = 0 if carbon_slice is None else carbon_slice[0]
    timing = TimingRecorder(
        "carbon_worker",
        capture_compute_intervals=True,
        compute_interval_attribute="carbon_compute_intervals",
    )
    timing_assets = [asset for asset in dataset.get("assets") or [] if isinstance(asset, dict)]
    timing_scene_ids = {
        str((asset.get("attributes") or {}).get("scene_id") or "").strip()
        for asset in timing_assets
    }
    timing_scene_ids.discard("")
    timing_asset_ids = [
        str(asset["source_asset_id"]) for asset in timing_assets if asset.get("source_asset_id")
    ]
    timing.set_attribute("partition_method", "logical")
    timing.set_attribute("dataset_id", dataset.get("dataset_id"))
    timing.set_attribute("task_id", value.get("task_id"))
    timing.set_attribute("output_version", value.get("output_version"))
    timing.set_attribute("worker_hostname", socket.gethostname())
    timing.set_attribute("grid_type", grid_type)
    timing.set_attribute("requested_grid_level", requested_grid_level)
    timing.set_attribute("scene_id", next(iter(timing_scene_ids)) if len(timing_scene_ids) == 1 else None)
    timing.set_attribute("asset_id", timing_asset_ids[0] if len(timing_asset_ids) == 1 else None)
    timing.set_attribute("slice", list(carbon_slice) if carbon_slice is not None else None)
    timing.set_attribute("bands", [str(band.get("band_code")) for band in dataset.get("bands") or []])
    config = CarbonPartitionConfig(
        grid_type=grid_type,
        grid_level=requested_grid_level,
        time_granularity=value["time_granularity"],
        product_type=product_type,
    )
    sdk = CubeEncoderSDK()
    cells: dict[tuple[str, int, str | None], dict[str, Any]] = {}
    geometry_cache: dict[tuple[str, int, str | None], tuple[dict[str, Any], list[float] | None]] = {}
    tiles: list[dict[str, Any]] = []
    indexes: list[dict[str, Any]] = []

    remaining_observations = value.get("max_observations")
    for asset in dataset["assets"]:
        if remaining_observations == 0:
            break
        local_path, source_uri, actual_source_checksum, source_size = _carbon_verified_local_source(
            asset=asset,
            client=client,
            timing=timing,
        )
        with timing.phase("carbon.observation_load"):
            observations = _load_carbon_asset_observations(
                local_path,
                product_type=product_type,
                source_uri=source_uri,
                remaining_observations=remaining_observations,
                carbon_slice=carbon_slice,
            )
        remaining_observations = _consume_observation_budget(remaining_observations, len(observations))
        timing.add_counter("observation_count", len(observations))
        bands = [band for band in dataset["bands"] if band["source_asset_id"] == asset["source_asset_id"]]
        asset_cell_keys: set[tuple[str, int, str | None]] = set()
        if not observations:
            continue

        # Pure partition compute starts only after observations are read and ends
        # before result transfer/write; download, parse and waits stay outside.
        with timing.compute_interval():
            with timing.phase("grid.locate"):
                addresses = _locate_carbon_addresses(
                    sdk,
                    grid_type=grid_type,
                    grid_level=requested_grid_level,
                    observations=observations,
                )
            with timing.phase("carbon.partition_observation"):
                timestamps = [_parse_time(observation.acq_time) for observation in observations]
                st_codes = _generate_carbon_st_codes(
                    sdk,
                    grid_type=grid_type,
                    grid_level=requested_grid_level,
                    time_granularity=config.time_granularity,
                    addresses=addresses,
                    timestamps=timestamps,
                )
            normalized_product_type = normalize_carbon_product_type(config.product_type)
            generic_sif = any(_is_generic_sif_band(product_type, str(band["band_code"])) for band in bands)
            new_cells: list[tuple[tuple[str, int, str | None], Any]] = []
            seen_cell_keys: set[tuple[str, int, str | None]] = set()
            for address in addresses:
                cell_key = (
                    address.space_code,
                    int(address.grid_level),
                    normalize_grid_topology_code(address.topology_code),
                )
                if cell_key in geometry_cache or cell_key in seen_cell_keys:
                    continue
                seen_cell_keys.add(cell_key)
                new_cells.append((cell_key, address))
            if new_cells:
                with timing.phase("grid.geometry"):
                    for cell_key, address in new_cells:
                        geometry = sdk.code_to_geometry(address=address)
                        geometry_cache[cell_key] = (geometry, _geometry_bbox(geometry))
            timing.add_counter("grid_cell_count", len(observations))
            with timing.phase("carbon.measurement_partition"):
                for ordinal, (observation, address, timestamp, st_code) in enumerate(
                    zip(observations, addresses, timestamps, st_codes, strict=True)
                ):
                    cell_key = (
                        address.space_code,
                        int(address.grid_level),
                        normalize_grid_topology_code(address.topology_code),
                    )
                    _record_asset_cell(asset_cell_keys, cell_key, int(value["max_cells_per_asset"]))
                    geometry_bbox = geometry_cache[cell_key]
                    if cell_key in cells:
                        timing.add_counter("grid_geometry_reuse_count")
                    else:
                        cells[cell_key] = {
                            "output_id": make_grid_cell_output_id(
                                dataset_id=dataset["dataset_id"],
                                output_version=value["output_version"],
                                grid_type=grid_type,
                                grid_level=int(address.grid_level),
                                space_code=address.space_code,
                                topology_code=address.topology_code,
                            ),
                            "grid_type": grid_type, "grid_level": int(address.grid_level),
                            "space_code": address.space_code, "topology_code": address.topology_code,
                            "bbox": geometry_bbox[1], "geometry": geometry_bbox[0],
                        }
                    _, bbox = geometry_bbox
                    generic_selected_value = 0.0
                    if generic_sif:
                        base_selection = _select_measurement(observation, None)
                        if base_selection is None:
                            raise ValueError("carbon observation has no finite value for measurement None")
                        generic_selected_value = base_selection[1]
                    measurement_values = _finite_measurement_values(observation)
                    source_index = slice_start + ordinal if observation.source_index is None else int(observation.source_index)
                    time_bucket = _time_bucket_from_datetime(timestamp, config.time_granularity)
                    # Multiple observations can share a cell and time period.  The stable suffix preserves each raw observation.
                    observation_bucket = f"{time_bucket}-{source_index:09d}"
                    for band in bands:
                        band_code = str(band["band_code"])
                        if _is_generic_sif_band(product_type, band_code):
                            # Generic SIF keeps one legacy sounding row with the full
                            # measurement map; fact ingest expands each measurement.
                            row = _carbon_generic_sif_row(
                                observation,
                                config,
                                product_type=normalized_product_type,
                                address=address,
                                time_bucket=time_bucket,
                                st_code=st_code,
                                selected_value=generic_selected_value,
                            )
                        else:
                            if measurement_values is not None and band_code not in measurement_values:
                                raise ValueError(
                                    f"carbon observation does not contain requested measurement {band_code!r}; "
                                    f"available={sorted(measurement_values)}"
                                )
                            selected = _select_measurement(observation, band_code)
                            if selected is None:
                                raise ValueError(
                                    f"carbon observation has no finite value for measurement {band_code!r}"
                                )
                            selected_name, selected_value, selected_unit = selected
                            row = _partition_observation_row(
                                observation,
                                config,
                                product_type=normalized_product_type,
                                address=address,
                                timestamp=timestamp,
                                st_code=st_code,
                                selected_name=selected_name,
                                selected_value=selected_value,
                                selected_unit=selected_unit,
                            )
                        identity = OutputIdentity(
                            dataset_id=dataset["dataset_id"], output_version=value["output_version"], source_asset_id=asset["source_asset_id"],
                            band_code=band_code, grid_type=grid_type, grid_level=int(address.grid_level), space_code=address.space_code,
                            topology_code=address.topology_code, time_bucket=observation_bucket,
                            window_identity=f"observation:{observation.observation_id}:{source_index}",
                        )
                        output_id = make_output_id(identity)
                        tiles.append(
                            {
                                "output_id": output_id, "source_asset_id": asset["source_asset_id"], "band_code": band_code,
                                "grid_type": grid_type, "grid_level": int(address.grid_level), "space_code": address.space_code,
                                "topology_code": address.topology_code, "time_bucket": observation_bucket,
                                # A raw observation source is never a generated entity tile.
                                "tile_uri": source_uri, "tile_kind": "logical_reference",
                                "bbox": bbox, "byte_size": source_size, "checksum": actual_source_checksum,
                            }
                        )
                        indexes.append(
                            {
                                "output_id": f"{output_id}-index", "tile_output_id": None,
                                "source_asset_id": asset["source_asset_id"], "band_code": band_code,
                                "acquisition_time": row["acq_time"], "grid_type": grid_type, "grid_level": int(address.grid_level),
                                "space_code": address.space_code, "topology_code": address.topology_code, "time_bucket": observation_bucket,
                                "st_code": row["st_code"], "value_ref_uri": source_uri,
                                "window_col_off": None, "window_row_off": None, "window_width": None, "window_height": None,
                                "attributes": _carbon_index_attributes(row, source_index=source_index),
                            }
                        )
    result = {
        "dataset_id": dataset["dataset_id"], "task_id": value["task_id"], "output_version": value["output_version"],
        "grid_type": grid_type, "requested_grid_level": requested_grid_level,
        "partition_method": "logical",
        "execution_engine": "ray",
        "object_prefix": f"partition/{dataset['dataset_id']}/versions/{value['output_version']}/",
        "tiles": tiles, "indexes": indexes, "grid_cells": list(cells.values()),
        "timings": {"worker": timing.finish()},
    }
    if value.get("_carbon_direct") is True:
        # Direct carbon mode must never hand inline tiles/indexes back to the
        # driver: persist them as immutable chunks and return only descriptors.
        from cube_split.jobs.carbon_chunk_writer import write_carbon_chunks

        bands_result = write_carbon_chunks(value, result)
        if not isinstance(bands_result, dict):
            raise TypeError("carbon chunk writer must return a band mapping")
        return {
            "carbon_direct": True,
            "bands": bands_result,
            "timings": result["timings"],
        }
    return result


DEFAULT_CARBON_SHARD_ROWS = 5_000
MIN_CARBON_SHARD_ROWS = 1_000
_CARBON_RESULT_STANDARD_KEYS = frozenset({
    "dataset_id", "task_id", "output_version", "grid_type", "requested_grid_level",
    "partition_method", "execution_engine", "object_prefix", "tiles", "indexes",
    "grid_cells", "timings",
})


def _carbon_plan_asset_payload(value: dict[str, Any]) -> dict[str, Any]:
    """Download/verify one carbon source and count raw rows before planning slices."""
    from cube_split import runtime_config as worker_runtime_config
    from cube_split.partition.carbon import carbon_observation_count
    from minio import Minio

    dataset = value["dataset"]
    assets = dataset.get("assets") or []
    if len(assets) != 1:
        raise ValueError("carbon slicing requires a single-asset payload")
    minio_settings = worker_runtime_config.minio_settings()
    client = Minio(
        minio_settings.endpoint,
        access_key=minio_settings.access_key,
        secret_key=minio_settings.secret_key,
        secure=minio_settings.secure,
    )
    timing = TimingRecorder("carbon_planner")
    timing.set_attribute("grid_type", value.get("grid_type"))
    local_path, _source_uri, _checksum, _size = _carbon_verified_local_source(
        asset=assets[0], client=client, timing=timing,
    )
    product_type = str(dataset.get("product_type") or "xco2")
    count = carbon_observation_count(local_path, product_type=product_type)
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("carbon observation count must be an integer or None")
        if count < 0:
            raise ValueError("carbon observation count must be non-negative")
    return {"count": count}


def _carbon_plan_count_from_result(result: Any) -> int | None:
    value = result.get("count") if isinstance(result, dict) and "count" in result else result
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("carbon planning result count must be an integer or None")
    if value < 0:
        raise ValueError("carbon planning result count must be non-negative")
    return value


def _carbon_slice_ranges(total_observations: int, max_in_flight: int) -> list[tuple[int, int]]:
    """Split raw observations into adaptive shards capped around 5000 rows."""
    if total_observations <= 0:
        return [(0, 0)]
    target_parallel = max(1, int(max_in_flight or 1))
    adaptive = math.ceil(total_observations / target_parallel)
    chunk_size = min(DEFAULT_CARBON_SHARD_ROWS, max(MIN_CARBON_SHARD_ROWS, adaptive))
    return [
        (start, min(start + chunk_size, total_observations))
        for start in range(0, total_observations, chunk_size)
    ]


def _carbon_hashable(value: Any) -> Any:
    try:
        hash(value)
    except TypeError:
        return json.dumps(value, sort_keys=True, default=str)
    return value


def _carbon_payload_eligible_for_sharding(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return False
    if payload.get("max_observations") is not None:
        return False
    dataset = payload.get("dataset")
    if not isinstance(dataset, dict) or "dataset_id" not in dataset:
        return False
    for key in ("task_id", "output_version", "grid_type", "requested_grid_level", "time_granularity", "max_cells_per_asset"):
        if key not in payload:
            return False
    try:
        int(payload["requested_grid_level"])
        int(payload["max_cells_per_asset"])
    except (TypeError, ValueError):
        return False
    assets = dataset.get("assets")
    if not isinstance(assets, list) or not assets:
        return False
    seen_assets: set[str] = set()
    for asset in assets:
        if not isinstance(asset, dict):
            return False
        source_asset_id = asset.get("source_asset_id")
        if not isinstance(source_asset_id, str) or not source_asset_id or source_asset_id in seen_assets:
            return False
        seen_assets.add(source_asset_id)
    bands = dataset.get("bands") or []
    if not isinstance(bands, list):
        return False
    for band in bands:
        if not isinstance(band, dict) or "source_asset_id" not in band or "band_code" not in band:
            return False
    return True


def _carbon_direct_requested(payload: Any) -> bool:
    """True only for the explicit formal-store carbon direct marker."""
    return isinstance(payload, dict) and payload.get("_carbon_direct") is True


def _carbon_direct_payload_error(payload: dict[str, Any]) -> str | None:
    """Validate the static direct-carbon contract before any Ray work starts."""
    dataset = payload.get("dataset")
    if not isinstance(dataset, dict):
        return "carbon direct payload is not a shardable carbon unit"
    if dataset.get("data_type") != "carbon":
        return "carbon direct payload requires data_type=carbon"
    if payload.get("max_observations") is not None:
        return "carbon direct does not allow max_observations limits"
    if not _carbon_payload_eligible_for_sharding(payload):
        return "carbon direct payload is not a shardable carbon unit"
    for key in ("task_id", "output_version"):
        if not isinstance(payload.get(key), str) or not payload[key]:
            return f"carbon direct payload requires a non-empty {key}"
    if payload.get("_carbon_slice") is not None:
        return "carbon direct payload must not be pre-sliced"
    assets = dataset.get("assets")
    if not isinstance(assets, list) or len(assets) != 1:
        return "carbon direct requires exactly one source asset"
    asset = assets[0]
    if not isinstance(asset, dict) or not asset.get("source_asset_id"):
        return "carbon direct source asset is invalid"
    try:
        max_cells = int(payload.get("max_cells_per_asset") or 0)
    except (TypeError, ValueError):
        return "carbon direct max_cells_per_asset is invalid"
    if max_cells != 0:
        return "carbon direct does not allow max_cells_per_asset limits"
    bands = dataset.get("bands")
    if not isinstance(bands, list) or not bands:
        return "carbon direct requires at least one band"
    asset_id = asset.get("source_asset_id")
    seen: set[str] = set()
    for band in bands:
        if not isinstance(band, dict):
            return "carbon direct band is invalid"
        if band.get("source_asset_id") != asset_id:
            return "carbon direct bands must reference the single source asset"
        code = band.get("band_code")
        if not isinstance(code, str) or not code or code in seen:
            return "carbon direct bands must have unique non-empty band_code values"
        seen.add(code)
    return None


def _carbon_group_key(payload: dict[str, Any], dataset: dict[str, Any], asset: dict[str, Any]) -> tuple[Any, ...]:
    try:
        requested_level: Any = int(payload["requested_grid_level"])
    except (TypeError, ValueError):
        requested_level = _carbon_hashable(payload.get("requested_grid_level"))
    try:
        max_cells: Any = int(payload["max_cells_per_asset"])
    except (TypeError, ValueError):
        max_cells = _carbon_hashable(payload.get("max_cells_per_asset"))
    try:
        worker_limit: Any = int(payload.get("worker_container_limit") or 0)
    except (TypeError, ValueError):
        worker_limit = _carbon_hashable(payload.get("worker_container_limit"))
    return (
        str(dataset.get("dataset_id")),
        str(payload.get("task_id")),
        str(payload.get("output_version")),
        str(payload.get("grid_type")),
        requested_level,
        str(payload.get("cover_mode") or ""),
        max_cells,
        str(payload.get("time_granularity") or ""),
        _carbon_hashable(payload.get("max_observations")),
        worker_limit,
        _normalized_carbon_product_type(str(dataset.get("product_type") or "xco2")),
        str(asset.get("source_asset_id")),
        str(asset.get("source_uri")),
        str(asset.get("source_format")),
        str(asset.get("checksum")),
        str(payload.get("ray_address") or ""),
        _carbon_direct_requested(payload),
    )


def _merge_carbon_group_bands(
    contributors: list[dict[str, Any]],
    eligible: list[bool],
) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()
    for contributor in contributors:
        payload_index = int(contributor["payload_index"])
        if not eligible[payload_index]:
            continue
        for band in contributor["bands"]:
            code = str(band["band_code"])
            if code in seen:
                continue
            seen.add(code)
            merged.append(dict(band))
    return merged


def _build_carbon_group_payload(
    group: dict[str, Any],
    payloads: list[dict[str, Any]],
    eligible: list[bool],
    bands: list[dict[str, Any]],
    carbon_slice: tuple[int, int] | None,
) -> dict[str, Any]:
    first = next(
        contributor for contributor in group["contributors"]
        if eligible[int(contributor["payload_index"])]
    )
    base_payload = payloads[int(first["payload_index"])]
    base_dataset = base_payload["dataset"]
    asset = base_dataset["assets"][int(first["asset_position"])]
    dataset = dict(base_dataset)
    dataset["assets"] = [dict(asset)]
    dataset["bands"] = [dict(band) for band in bands]
    payload = dict(base_payload)
    payload["dataset"] = dataset
    if carbon_slice is None:
        payload.pop("_carbon_slice", None)
    else:
        payload["_carbon_slice"] = carbon_slice
    return payload


def _drain_carbon_queue(
    ray: Any,
    remote_function: Any,
    tasks: list[dict[str, Any]],
    *,
    max_in_flight: int,
    max_retries: int,
    cancellation_check: Callable[[], bool] | None,
    driver_timing: TimingRecorder,
    on_success: Callable[[dict[str, Any], Any], None],
    on_exhausted: Callable[[dict[str, Any], BaseException], list[dict[str, Any]] | None],
) -> int:
    """Drain one bounded, cancellable Ray queue with retries and replacement tasks."""
    from cube_split.jobs.cancellation import PartitionCancelledError, cancel_ray_refs
    from cube_split.jobs.ray_logical_partition_job import _ray_partition_task_options

    queued: deque[tuple[dict[str, Any], int]] = deque((task, 1) for task in tasks)
    pending: dict[Any, dict[str, Any]] = {}
    peak_in_flight = 0

    def check_cancelled() -> None:
        if cancellation_check and cancellation_check():
            if pending:
                cancel_ray_refs(ray, list(pending))
                pending.clear()
            raise PartitionCancelledError("Partition task cancelled")

    def handle_exhausted(task: dict[str, Any], exc: BaseException) -> None:
        replacements = on_exhausted(task, exc)
        if not replacements:
            return
        for replacement in reversed(list(replacements)):
            queued.appendleft((replacement, 1))

    def submit(task: dict[str, Any], attempt: int) -> None:
        nonlocal peak_in_flight
        payload = task["payload"]
        try:
            with driver_timing.phase("ray.task_submit"):
                options = _ray_partition_task_options(
                    payload.get("worker_container_limit"), include_num_cpus=False,
                )
                reference = remote_function.options(**options).remote(payload)
        except PartitionCancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - synchronous test doubles may raise here
            if _is_retryable_carbon_error(exc) and attempt < 1 + max_retries:
                check_cancelled()
                driver_timing.add_counter("ray_task_retry_count")
                queued.appendleft((task, attempt + 1))
            else:
                handle_exhausted(task, exc)
            return
        pending[reference] = {"task": task, "attempt": attempt}
        peak_in_flight = max(peak_in_flight, len(pending))
        driver_timing.add_counter("ray_task_submit_count")

    try:
        check_cancelled()
        while queued or pending:
            check_cancelled()
            while queued and len(pending) < max_in_flight:
                task, attempt = queued.popleft()
                check_cancelled()
                submit(task, attempt)
            if not pending:
                continue
            wait_for_ready = getattr(ray, "wait", None)
            with driver_timing.phase("ray.wait"):
                if callable(wait_for_ready):
                    ready, _ = wait_for_ready(list(pending), num_returns=1, timeout=1.0)
                    ready = list(ready)
                else:
                    ready = list(pending)
            driver_timing.add_counter("ray_wait_batch_count")
            driver_timing.add_counter("ray_ready_ref_count", len(ready))
            check_cancelled()
            for reference in ready:
                state = pending.pop(reference, None)
                if state is None:
                    continue
                task = state["task"]
                attempt = int(state["attempt"])
                try:
                    with driver_timing.phase("ray.result_get"):
                        result = ray.get(reference)
                except Exception as exc:  # noqa: BLE001
                    if _is_retryable_carbon_error(exc) and attempt < 1 + max_retries:
                        check_cancelled()
                        driver_timing.add_counter("ray_task_retry_count")
                        queued.appendleft((task, attempt + 1))
                    else:
                        handle_exhausted(task, exc)
                    continue
                if not isinstance(result, dict) and task.get("kind") != "plan":
                    handle_exhausted(
                        task,
                        TypeError(f"carbon worker returned {type(result).__name__}, expected dict"),
                    )
                    continue
                on_success(task, result)
                driver_timing.add_counter("ray_task_completed_count")
    except BaseException:
        if pending:
            cancel_ray_refs(ray, list(pending))
            pending.clear()
        raise
    check_cancelled()
    return peak_in_flight


def _extract_carbon_worker_timings(result: dict[str, Any]) -> list[dict[str, Any]]:
    existing = result.get("timings") if isinstance(result.get("timings"), dict) else {}
    if isinstance(existing.get("worker"), dict):
        return [existing["worker"]]
    if isinstance(existing.get("workers"), list):
        return [item for item in existing["workers"] if isinstance(item, dict)]
    return []


def _carbon_row_matches(row: Any, asset_id: Any, allowed_bands: set[str]) -> bool:
    if not isinstance(row, dict):
        return False
    if str(row.get("band_code")) not in allowed_bands:
        return False
    if "source_asset_id" in row and row.get("source_asset_id") != asset_id:
        return False
    return True


def _carbon_cell_identity(row: dict[str, Any]) -> tuple[Any, ...]:
    try:
        level: Any = int(row.get("grid_level") or 0)
    except (TypeError, ValueError):
        level = row.get("grid_level")
    return (
        row.get("grid_type"),
        level,
        row.get("space_code"),
        normalize_grid_topology_code(row.get("topology_code")),
    )


def _carbon_cell_static(row: dict[str, Any]) -> dict[str, Any]:
    static = {
        key: value for key, value in row.items()
        if key not in ("output_id", "tile_count", "index_count")
    }
    static["grid_level"] = _carbon_cell_identity(row)[1]
    static["topology_code"] = _carbon_cell_identity(row)[3]
    return static


def _merge_carbon_grid_cell(
    existing: dict[str, Any] | None,
    incoming: dict[str, Any],
    *,
    key: tuple[Any, ...],
    context: str,
) -> dict[str, Any]:
    """Deduplicate one canonical grid cell and reject conflicting duplicates."""
    if existing is None:
        return dict(incoming)
    if str(existing.get("output_id") or "") != str(incoming.get("output_id") or ""):
        raise ValueError(f"conflicting carbon grid cell output_id {context}: {key}")
    if _carbon_cell_static(existing) != _carbon_cell_static(incoming):
        raise ValueError(f"conflicting carbon grid cell metadata {context}: {key}")
    return existing


def _carbon_apply_grid_cell_counts(
    tiles: list[Any],
    indexes: list[Any],
    grid_cells: list[Any],
) -> list[dict[str, Any]]:
    """Set each grid cell's actual tile/index counts for one output unit.

    Counts are accumulated from the final deduplicated rows, so raw observations
    sharing a cell across shards are summed exactly once while multi-band reuse
    cannot copy the merged worker total into every band payload.
    """
    tile_counts: dict[tuple[Any, ...], int] = {}
    index_counts: dict[tuple[Any, ...], int] = {}
    seen_tile_ids: set[Any] = set()
    for row in tiles:
        if not isinstance(row, dict):
            continue
        output_id = row.get("output_id")
        if output_id:
            if output_id in seen_tile_ids:
                continue
            seen_tile_ids.add(output_id)
        key = _carbon_cell_identity(row)
        tile_counts[key] = tile_counts.get(key, 0) + 1
    seen_index_ids: set[Any] = set()
    for row in indexes:
        if not isinstance(row, dict):
            continue
        output_id = row.get("output_id")
        if output_id:
            if output_id in seen_index_ids:
                continue
            seen_index_ids.add(output_id)
        key = _carbon_cell_identity(row)
        index_counts[key] = index_counts.get(key, 0) + 1
    updated: list[dict[str, Any]] = []
    seen_cells: dict[tuple[Any, ...], dict[str, Any]] = {}
    for cell in grid_cells:
        if not isinstance(cell, dict):
            raise TypeError("carbon grid_cells row must be a dict")
        key = _carbon_cell_identity(cell)
        _merge_carbon_grid_cell(
            seen_cells.get(key), cell, key=key, context="across slices",
        )
        if key in seen_cells:
            continue
        copy = dict(cell)
        copy["tile_count"] = tile_counts.get(key, 0)
        copy["index_count"] = index_counts.get(key, 0)
        seen_cells[key] = copy
        updated.append(copy)
    return updated


def _carbon_direct_nonnegative_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"carbon direct {label} must be an integer")
    if value < 0:
        raise ValueError(f"carbon direct {label} must be non-negative")
    return value


def _validate_carbon_direct_descriptor(
    descriptor: Any,
    *,
    expected_chunk_id: str,
    dataset_id: Any,
    output_version: Any,
    band_code: str,
) -> dict[str, Any]:
    if not isinstance(descriptor, dict):
        raise TypeError(f"carbon direct descriptor for band {band_code} must be a dict")
    chunk_id = descriptor.get("chunk_id")
    if not isinstance(chunk_id, str) or chunk_id != expected_chunk_id:
        raise ValueError(
            f"carbon direct chunk_id mismatch for band {band_code}: "
            f"{chunk_id!r} != {expected_chunk_id!r}"
        )
    if descriptor.get("carbon_direct") is not True:
        raise ValueError(f"carbon direct descriptor must set carbon_direct=True: {chunk_id}")
    grid_cell_count = descriptor.get("grid_cell_count")
    if isinstance(grid_cell_count, bool) or not isinstance(grid_cell_count, int) or grid_cell_count != 0:
        raise ValueError(f"carbon direct descriptor must have grid_cell_count=0: {chunk_id}")
    object_uri = descriptor.get("object_uri")
    if not isinstance(object_uri, str) or not object_uri.startswith("s3://"):
        raise ValueError(f"carbon direct descriptor object_uri must be an s3 URI: {chunk_id}")
    from urllib.parse import unquote

    parsed = urlparse(object_uri)
    key = unquote(parsed.path).lstrip("/")
    expected_key = (
        f"partition/{dataset_id}/versions/{output_version}/logical-chunks/"
        f"{chunk_id}.jsonl.gz"
    )
    if (
        parsed.scheme != "s3"
        or not parsed.netloc
        or key != expected_key
        or any(part in {"", ".", ".."} for part in key.split("/"))
    ):
        raise ValueError(f"carbon direct descriptor is outside its immutable output prefix: {chunk_id}")
    checksum = descriptor.get("checksum")
    if (
        not isinstance(checksum, str)
        or len(checksum) != 64
        or any(char not in "0123456789abcdefABCDEF" for char in checksum)
    ):
        raise ValueError(f"carbon direct descriptor checksum is invalid: {chunk_id}")
    _carbon_direct_nonnegative_int(descriptor.get("byte_size"), "byte_size")
    _carbon_direct_nonnegative_int(descriptor.get("tile_count"), "tile_count")
    _carbon_direct_nonnegative_int(descriptor.get("index_count"), "index_count")
    inserted = descriptor.get("inserted_counts")
    if not isinstance(inserted, dict):
        raise TypeError(f"carbon direct descriptor inserted_counts must be a dict: {chunk_id}")
    if set(inserted) != {"grid_cells", "tiles", "indexes"}:
        raise ValueError(f"carbon direct descriptor inserted_counts has an invalid shape: {chunk_id}")
    for kind in ("grid_cells", "tiles", "indexes"):
        _carbon_direct_nonnegative_int(inserted.get(kind), f"inserted_counts[{kind}]")
    if inserted["grid_cells"] != 0:
        raise ValueError(f"carbon direct descriptor inserted grid_cells must be 0: {chunk_id}")
    return descriptor


def _validate_carbon_direct_grid_cells(
    grid_cells: Any,
    *,
    descriptor: dict[str, Any],
    band_code: str,
    grid_type: Any,
    requested_grid_level: int,
) -> list[dict[str, Any]]:
    if not isinstance(grid_cells, list):
        raise TypeError(f"carbon direct grid_cells for band {band_code} must be a list")
    seen: set[tuple[Any, ...]] = set()
    seen_ids: set[str] = set()
    tile_total = 0
    index_total = 0
    for cell in grid_cells:
        if not isinstance(cell, dict):
            raise TypeError(f"carbon direct grid cell for band {band_code} must be a dict")
        output_id = cell.get("output_id")
        if not isinstance(output_id, str) or not output_id:
            raise ValueError(f"carbon direct grid cell for band {band_code} is missing output_id")
        if output_id in seen_ids:
            raise ValueError(f"carbon direct grid cell output_id is duplicated for band {band_code}")
        seen_ids.add(output_id)
        if cell.get("grid_type") != grid_type:
            raise ValueError(f"carbon direct grid cell grid_type mismatch for band {band_code}")
        raw_level = cell.get("grid_level")
        if isinstance(raw_level, bool) or not isinstance(raw_level, int):
            raise TypeError(f"carbon direct grid cell grid_level must be an integer for band {band_code}")
        if raw_level != int(requested_grid_level):
            raise ValueError(f"carbon direct grid cell grid_level mismatch for band {band_code}")
        space_code = cell.get("space_code")
        if not isinstance(space_code, str) or not space_code:
            raise ValueError(f"carbon direct grid cell is missing space_code for band {band_code}")
        topology_code = cell.get("topology_code")
        if topology_code is not None and not isinstance(topology_code, str):
            raise TypeError(f"carbon direct grid cell topology_code must be a string or None: {band_code}")
        tile_count = _carbon_direct_nonnegative_int(cell.get("tile_count"), "grid cell tile_count")
        index_count = _carbon_direct_nonnegative_int(cell.get("index_count"), "grid cell index_count")
        cell_key = (
            grid_type, raw_level, space_code,
            normalize_grid_topology_code(topology_code),
        )
        if cell_key in seen:
            raise ValueError(f"carbon direct grid_cells contains a duplicate cell for band {band_code}")
        seen.add(cell_key)
        tile_total += tile_count
        index_total += index_count
    if tile_total != int(descriptor.get("tile_count") or 0):
        raise ValueError(
            f"carbon direct grid cell tile total does not match chunk descriptor: "
            f"{tile_total} != {descriptor.get('tile_count')}"
        )
    if index_total != int(descriptor.get("index_count") or 0):
        raise ValueError(
            f"carbon direct grid cell index total does not match chunk descriptor: "
            f"{index_total} != {descriptor.get('index_count')}"
        )
    return grid_cells


def _normalize_carbon_direct_task_result(
    task: dict[str, Any],
    result: Any,
    planned_ids: dict[tuple[int, int, int, str], str],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Validate one direct-carbon worker result against its per-band prior plan."""
    if not isinstance(result, dict):
        raise TypeError(f"carbon direct worker returned {type(result).__name__}, expected dict")
    if result.get("tiles") or result.get("indexes"):
        raise ValueError("carbon direct worker must not return inline tiles/indexes")
    if result.get("grid_cells"):
        raise ValueError("carbon direct worker must not return top-level inline grid_cells")
    if set(result) != {"carbon_direct", "bands", "timings"}:
        raise ValueError("carbon direct worker result must be a compact envelope")
    if result.get("carbon_direct") is not True:
        raise ValueError("carbon direct worker result must set carbon_direct=True")
    bands = result.get("bands")
    timings_raw = result.get("timings")
    if not isinstance(timings_raw, dict):
        raise TypeError("carbon direct worker timings must be a dict")
    worker_timings = _extract_carbon_worker_timings({"timings": timings_raw})
    if not isinstance(bands, dict):
        raise TypeError("carbon direct worker bands must be a mapping")
    task_bands = tuple(str(code) for code in task.get("bands") or ())
    if not task_bands:
        raise ValueError("carbon direct task has no planned bands")
    if set(bands) != set(task_bands) or len(bands) != len(task_bands):
        raise ValueError(
            "carbon direct worker bands do not match the task plan: "
            f"expected={sorted(set(task_bands))} actual={sorted(map(str, bands))}"
        )
    task_payload = task.get("payload")
    if not isinstance(task_payload, dict) or not isinstance(task_payload.get("dataset"), dict):
        raise TypeError("carbon direct task payload is missing its dataset")
    dataset = task_payload["dataset"]
    dataset_id = dataset.get("dataset_id")
    output_version = task_payload.get("output_version")
    grid_type = task_payload.get("grid_type")
    slice_bounds = task.get("slice")
    if not isinstance(slice_bounds, (list, tuple)) or len(slice_bounds) != 2:
        raise ValueError("carbon direct task is missing its slice bounds")
    start, stop = int(slice_bounds[0]), int(slice_bounds[1])
    group_index = int(task["group_index"])
    requested_grid_level = int(task_payload["requested_grid_level"])
    validated: dict[str, dict[str, Any]] = {}
    for band_code in task_bands:
        entry = bands.get(band_code)
        if not isinstance(entry, dict):
            raise TypeError(f"carbon direct band result must be a dict: {band_code}")
        if set(entry) != {"chunk", "grid_cells"}:
            raise ValueError(f"carbon direct band result has an invalid shape: {band_code}")
        expected_id = planned_ids.get((group_index, start, stop, band_code))
        if not expected_id:
            raise ValueError(f"carbon direct band has no prior chunk plan: {band_code}")
        descriptor = _validate_carbon_direct_descriptor(
            entry["chunk"],
            expected_chunk_id=expected_id,
            dataset_id=dataset_id,
            output_version=output_version,
            band_code=band_code,
        )
        grid_cells = _validate_carbon_direct_grid_cells(
            entry["grid_cells"],
            descriptor=descriptor,
            band_code=band_code,
            grid_type=grid_type,
            requested_grid_level=requested_grid_level,
        )
        validated[band_code] = {"chunk": descriptor, "grid_cells": grid_cells}
    return validated, worker_timings


def _run_carbon_dataset_jobs(
    payloads: list[dict[str, Any]],
    runtime_env: dict[str, Any] | None,
    cancellation_check: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    """Plan merged-band carbon shards and execute them through one bounded Ray queue."""
    if not payloads:
        return []
    import ray

    driver_timing = TimingRecorder("carbon_driver")
    driver_timing.set_attribute("ray_address", payloads[0]["ray_address"])
    driver_timing.set_attribute("grid_type", payloads[0].get("grid_type"))
    driver_timing.set_attribute("partition_method", "logical")
    driver_timing.set_attribute("payload_count", len(payloads))
    if not ray.is_initialized():
        with driver_timing.phase("ray.init"):
            ray.init(
                address=payloads[0]["ray_address"],
                ignore_reinit_error=True,
                include_dashboard=False,
                logging_level=ray_logging_level(),
                runtime_env=_ray_init_runtime_env(runtime_env),
            )
    else:
        driver_timing.add_counter("ray_init_reused")
    execute = _cached_remote(ray, _execute_carbon_dataset_payload)
    max_retries = _carbon_max_retries()
    limit = _carbon_max_in_flight(payloads[0].get("worker_container_limit"), ray=ray)
    driver_timing.set_attribute("max_in_flight", limit)
    driver_timing.set_attribute("in_flight_budget", limit)
    driver_timing.set_attribute("worker_container_limit", payloads[0].get("worker_container_limit"))

    groups: list[dict[str, Any]] = []
    group_indexes: dict[tuple[Any, ...], int] = {}
    payload_entries: list[list[dict[str, Any]] | None] = [None] * len(payloads)
    upfront_eligible = [False] * len(payloads)
    direct_payload_errors: dict[int, str] = {}
    for payload_index, payload in enumerate(payloads):
        direct = _carbon_direct_requested(payload)
        if direct:
            direct_error = _carbon_direct_payload_error(payload)
            if direct_error is not None:
                direct_payload_errors[payload_index] = direct_error
                continue
        elif not _carbon_payload_eligible_for_sharding(payload):
            continue
        upfront_eligible[payload_index] = True
        dataset = payload["dataset"]
        bands = dataset.get("bands") or []
        entries: list[dict[str, Any]] = []
        for asset_position, asset in enumerate(dataset["assets"]):
            asset_id = asset["source_asset_id"]
            bands_for_asset = [
                band for band in bands
                if band.get("source_asset_id") == asset_id
            ]
            key = _carbon_group_key(payload, dataset, asset)
            group_index = group_indexes.get(key)
            if group_index is None:
                group_index = len(groups)
                group_indexes[key] = group_index
                groups.append({"key": key, "contributors": [], "direct": direct})
            groups[group_index]["contributors"].append({
                "payload_index": payload_index,
                "asset_position": asset_position,
                "bands": list(bands_for_asset),
            })
            entries.append({
                "asset_position": asset_position,
                "asset_id": asset_id,
                "group_index": group_index,
                "bands": list(bands_for_asset),
            })
        payload_entries[payload_index] = entries

    plan_counts: dict[int, int | None] = {}
    plan_failed: set[int] = set()
    plan_errors: dict[int, str] = {}
    plan_peak = 0
    plan_tasks: list[dict[str, Any]] = []
    for group_index, group in enumerate(groups):
        merged_bands = _merge_carbon_group_bands(group["contributors"], upfront_eligible)
        plan_payload = _build_carbon_group_payload(
            group, payloads, upfront_eligible, merged_bands, None,
        )
        plan_tasks.append({
            "kind": "plan",
            "group_index": group_index,
            "payload": plan_payload,
            "seq": group_index,
        })

    if plan_tasks:
        plan_remote = _cached_remote(ray, _carbon_plan_asset_payload)

        def on_plan_success(task: dict[str, Any], result: Any) -> None:
            try:
                plan_counts[int(task["group_index"])] = _carbon_plan_count_from_result(result)
            except Exception as exc:
                plan_failed.add(int(task["group_index"]))
                plan_errors[int(task["group_index"])] = str(exc)

        def on_plan_exhausted(task: dict[str, Any], exc: BaseException) -> None:
            plan_failed.add(int(task["group_index"]))
            plan_errors[int(task["group_index"])] = str(exc)
            return None

        plan_peak = _drain_carbon_queue(
            ray,
            plan_remote,
            plan_tasks,
            max_in_flight=limit,
            max_retries=max_retries,
            cancellation_check=cancellation_check,
            driver_timing=driver_timing,
            on_success=on_plan_success,
            on_exhausted=on_plan_exhausted,
        )

    eligible = [False] * len(payloads)
    direct_plan_errors: dict[int, str] = {}
    for payload_index, entries in enumerate(payload_entries):
        if not entries:
            continue
        direct = _carbon_direct_requested(payloads[payload_index])
        usable = True
        reason = ""
        for entry in entries:
            group_index = int(entry["group_index"])
            if group_index in plan_failed:
                usable = False
                detail = plan_errors.get(group_index) or "planning task failed"
                reason = f"carbon direct planning failed: {detail}"
                break
            count = plan_counts.get(group_index)
            if count is None:
                usable = False
                reason = "carbon direct planning returned no observation count"
                break
            if direct and count <= 0:
                usable = False
                reason = "carbon direct source is empty"
                break
        eligible[payload_index] = usable
        if not usable and direct:
            direct_plan_errors[payload_index] = reason or "carbon direct planning is unavailable"

    payload_error_records: dict[int, tuple[Any, str]] = {}
    direct_results: dict[int, dict[str, Any]] = {}

    def record_payload_error(payload_index: int, order_key: Any, message: str) -> None:
        existing = payload_error_records.get(payload_index)
        if existing is None or order_key < existing[0]:
            payload_error_records[payload_index] = (order_key, message)

    for payload_index, message in direct_payload_errors.items():
        record_payload_error(payload_index, ("direct", payload_index), message)
    for payload_index, message in direct_plan_errors.items():
        record_payload_error(payload_index, ("direct", payload_index), message)

    group_successes: list[list[dict[str, Any]]] = [[] for _ in groups]
    group_info: dict[int, dict[str, Any]] = {}
    payload_group_band_sets: dict[tuple[int, int], set[str]] = {}
    payload_group_band_orders: dict[tuple[int, int], list[str]] = {}
    direct_planned_ids: dict[tuple[int, int, int, str], str] = {}
    payload_planned_chunk_ids: dict[int, list[str]] = {
        payload_index: [] for payload_index in range(len(payloads))
    }
    execution_tasks: list[dict[str, Any]] = []
    task_seq = 0
    for group_index, group in enumerate(groups):
        contributors = [
            contributor for contributor in group["contributors"]
            if eligible[int(contributor["payload_index"])]
        ]
        if not contributors:
            continue
        count = plan_counts.get(group_index)
        if count is None:
            continue
        direct_group = bool(group.get("direct"))
        if direct_group and int(count) <= 0:
            continue
        merged_bands = _merge_carbon_group_bands(group["contributors"], eligible)
        band_by_code = {str(band["band_code"]): band for band in merged_bands}
        contributor_indexes = [int(contributor["payload_index"]) for contributor in contributors]
        for contributor in contributors:
            payload_index = int(contributor["payload_index"])
            ordered_codes: list[str] = []
            for band in contributor["bands"]:
                code = str(band["band_code"])
                if code not in ordered_codes:
                    ordered_codes.append(code)
            payload_group_band_orders[(payload_index, group_index)] = ordered_codes
            payload_group_band_sets[(payload_index, group_index)] = set(ordered_codes)
        group_info[group_index] = {
            "contributors": contributor_indexes,
            "bands": merged_bands,
            "band_by_code": band_by_code,
            "direct": direct_group,
        }
        merged_codes = tuple(str(band["band_code"]) for band in merged_bands)
        slice_ranges = _carbon_slice_ranges(int(count), limit)
        group_tasks: list[dict[str, Any]] = []
        if direct_group:
            try:
                if not merged_codes:
                    raise ValueError("carbon direct group has no bands")
                from cube_split.jobs.carbon_chunk_writer import carbon_chunk_id

                planned_group_ids: dict[tuple[int, int, str], str] = {}
                planned_seen: set[str] = set()
                for start, stop in slice_ranges:
                    task_payload = _build_carbon_group_payload(
                        group,
                        payloads,
                        eligible,
                        merged_bands,
                        (start, stop),
                    )
                    for band_code in merged_codes:
                        chunk_id = carbon_chunk_id(task_payload, band_code)
                        if not isinstance(chunk_id, str) or not chunk_id.strip():
                            raise ValueError(
                                f"carbon_chunk_id returned an invalid id for band {band_code}"
                            )
                        planned_key = (start, stop, band_code)
                        if planned_key in planned_group_ids or chunk_id in planned_seen:
                            raise ValueError(f"duplicate carbon direct chunk plan id: {chunk_id}")
                        planned_group_ids[planned_key] = chunk_id
                        planned_seen.add(chunk_id)
                    sequence = task_seq
                    task_seq += 1
                    group_tasks.append({
                        "kind": "slice_direct",
                        "group_index": group_index,
                        "payload": task_payload,
                        "bands": merged_codes,
                        "slice": (start, stop),
                        "split_rank": 0,
                        "order_key": (start, stop, 0, sequence),
                        "seq": sequence,
                    })
                for contributor in contributors:
                    payload_index = int(contributor["payload_index"])
                    ordered_codes = payload_group_band_orders.get((payload_index, group_index), [])
                    for start, stop in slice_ranges:
                        for band_code in ordered_codes:
                            chunk_id = planned_group_ids.get((start, stop, band_code))
                            if chunk_id is None:
                                raise ValueError(
                                    f"carbon direct band has no prior plan: {band_code}"
                                )
                            payload_planned_chunk_ids[payload_index].append(chunk_id)
                    planned_for_payload = payload_planned_chunk_ids[payload_index]
                    if len(set(planned_for_payload)) != len(planned_for_payload):
                        raise ValueError("carbon direct payload plan contains duplicate chunk ids")
                for (start, stop, band_code), chunk_id in planned_group_ids.items():
                    direct_planned_ids[(group_index, start, stop, band_code)] = chunk_id
            except Exception as exc:
                for payload_index in contributor_indexes:
                    record_payload_error(
                        payload_index,
                        ("direct", payload_index),
                        f"carbon direct chunk plan failed: {exc}",
                    )
                group_tasks = []
                continue
        else:
            for start, stop in slice_ranges:
                task_payload = _build_carbon_group_payload(
                    group,
                    payloads,
                    eligible,
                    merged_bands,
                    (start, stop),
                )
                sequence = task_seq
                task_seq += 1
                group_tasks.append({
                    "kind": "slice",
                    "group_index": group_index,
                    "payload": task_payload,
                    "bands": merged_codes,
                    "slice": (start, stop),
                    "split_rank": 0,
                    "order_key": (start, stop, 0, sequence),
                    "seq": sequence,
                })
        execution_tasks.extend(group_tasks)

    for payload_index, payload in enumerate(payloads):
        if eligible[payload_index]:
            continue
        if _carbon_direct_requested(payload):
            if payload_index not in payload_error_records:
                record_payload_error(
                    payload_index,
                    ("direct", payload_index),
                    "carbon direct plan is unavailable",
                )
            continue
        execution_tasks.append({
            "kind": "direct",
            "payload_index": payload_index,
            "payload": payload,
            "order_key": ("direct", payload_index),
            "seq": task_seq,
        })
        task_seq += 1

    def task_dependents(group_index: int, bands: tuple[str, ...]) -> list[int]:
        info = group_info[group_index]
        if not bands:
            return [
                payload_index for payload_index in info["contributors"]
                if not payload_group_band_sets.get((payload_index, group_index))
            ]
        band = bands[0]
        return [
            payload_index for payload_index in info["contributors"]
            if band in payload_group_band_sets.get((payload_index, group_index), set())
        ]

    def make_split_task(
        base_task: dict[str, Any],
        group_index: int,
        band_codes: tuple[str, ...],
        split_rank: int,
        sequence: int,
    ) -> dict[str, Any]:
        info = group_info[group_index]
        bands = [info["band_by_code"][code] for code in band_codes]
        base_dataset = base_task["payload"]["dataset"]
        payload = dict(base_task["payload"])
        dataset = dict(base_dataset)
        dataset["bands"] = [dict(band) for band in bands]
        payload["dataset"] = dataset
        payload["_carbon_slice"] = base_task["slice"]
        return {
            "kind": "slice_direct" if base_task.get("kind") == "slice_direct" else "slice",
            "group_index": group_index,
            "payload": payload,
            "bands": band_codes,
            "slice": base_task["slice"],
            "split_rank": split_rank,
            "order_key": (base_task["slice"][0], base_task["slice"][1], split_rank, sequence),
            "seq": sequence,
        }

    def on_exec_success(task: dict[str, Any], result: dict[str, Any]) -> None:
        if task["kind"] == "direct":
            direct_results[int(task["payload_index"])] = result
        elif task["kind"] == "slice_direct":
            try:
                bands_map, worker_timings = _normalize_carbon_direct_task_result(
                    task,
                    result,
                    direct_planned_ids,
                )
            except Exception as exc:
                group_index = int(task["group_index"])
                info = group_info.get(group_index)
                if info is not None:
                    for payload_index in info["contributors"]:
                        record_payload_error(
                            int(payload_index),
                            task["order_key"],
                            str(exc),
                        )
                return
            group_successes[int(task["group_index"])].append({
                "task": task,
                "result": result,
                "bands": bands_map,
                "worker_timings": worker_timings,
                "order_key": task["order_key"],
            })
        else:
            group_successes[int(task["group_index"])].append({
                "task": task,
                "result": result,
                "order_key": task["order_key"],
            })

    def on_exec_exhausted(task: dict[str, Any], exc: BaseException) -> list[dict[str, Any]] | None:
        if task["kind"] == "direct":
            record_payload_error(int(task["payload_index"]), task["order_key"], str(exc))
            return None
        group_index = int(task["group_index"])
        info = group_info.get(group_index)
        if info is None:
            return None
        bands = tuple(task["bands"])
        if len(bands) > 1:
            nonlocal task_seq
            replacements: list[dict[str, Any]] = []
            for rank, code in enumerate(bands, start=1):
                sequence = task_seq
                task_seq += 1
                replacements.append(
                    make_split_task(task, group_index, (code,), rank, sequence)
                )
            if any(
                not payload_group_band_sets.get((payload_index, group_index))
                for payload_index in info["contributors"]
            ):
                sequence = task_seq
                task_seq += 1
                replacements.append(
                    make_split_task(task, group_index, (), 0, sequence)
                )
            return replacements
        for payload_index in task_dependents(group_index, bands):
            record_payload_error(payload_index, task["order_key"], str(exc))
        return None

    execution_peak = _drain_carbon_queue(
        ray,
        execute,
        execution_tasks,
        max_in_flight=limit,
        max_retries=max_retries,
        cancellation_check=cancellation_check,
        driver_timing=driver_timing,
        on_success=on_exec_success,
        on_exhausted=on_exec_exhausted,
    )
    driver_timing.set_attribute("in_flight_peak", max(plan_peak, execution_peak))
    driver_record = driver_timing.finish()

    def assemble_direct_payload(
        payload_index: int,
        payload: dict[str, Any],
        entries: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if len(entries) != 1:
            raise RuntimeError("carbon direct payload must have exactly one source group")
        entry = entries[0]
        group_index = int(entry["group_index"])
        asset_id = entry["asset_id"]
        info = group_info.get(group_index)
        if info is None or not info.get("direct"):
            raise RuntimeError("carbon direct group is not available")
        ordered_bands = list(payload_group_band_orders.get((payload_index, group_index), []))
        allowed_bands = set(ordered_bands)
        expected_ids = list(payload_planned_chunk_ids.get(payload_index) or [])
        if not allowed_bands or not expected_ids:
            raise RuntimeError("carbon direct payload has no planned chunks")
        if len(set(expected_ids)) != len(expected_ids):
            raise RuntimeError("carbon direct payload plan contains duplicate chunk ids")
        expected_set = set(expected_ids)
        descriptors_by_id: dict[str, dict[str, Any]] = {}
        cells_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
        worker_timings: list[dict[str, Any]] = []
        relevant_records = 0
        records = sorted(group_successes[group_index], key=lambda item: item["order_key"])
        for record in records:
            task = record["task"]
            task_bands = tuple(str(code) for code in task.get("bands") or ())
            if not any(code in allowed_bands for code in task_bands):
                continue
            bands_map = record.get("bands")
            if not isinstance(bands_map, dict):
                raise RuntimeError("carbon direct task result is missing validated band rows")
            slice_bounds = task.get("slice")
            if not isinstance(slice_bounds, (list, tuple)) or len(slice_bounds) != 2:
                raise RuntimeError("carbon direct task is missing slice bounds")
            start, stop = int(slice_bounds[0]), int(slice_bounds[1])
            for band_code in task_bands:
                if band_code not in allowed_bands:
                    continue
                band_entry = bands_map.get(band_code)
                if not isinstance(band_entry, dict):
                    raise RuntimeError(f"carbon direct band result is missing: {band_code}")
                descriptor = band_entry.get("chunk")
                cells = band_entry.get("grid_cells")
                if not isinstance(descriptor, dict) or not isinstance(cells, list):
                    raise RuntimeError(f"carbon direct band result is invalid: {band_code}")
                chunk_id = str(descriptor.get("chunk_id") or "")
                if chunk_id not in expected_set:
                    raise RuntimeError(f"carbon direct chunk is outside the payload plan: {chunk_id}")
                if chunk_id in descriptors_by_id:
                    raise RuntimeError(f"duplicate carbon direct chunk result: {chunk_id}")
                if direct_planned_ids.get((group_index, start, stop, band_code)) != chunk_id:
                    raise RuntimeError(f"carbon direct chunk id does not match its plan: {chunk_id}")
                descriptors_by_id[chunk_id] = descriptor
                for cell in cells:
                    cell_key = _carbon_cell_identity(cell)
                    tile_count = int(cell["tile_count"])
                    index_count = int(cell["index_count"])
                    existing = cells_by_key.get(cell_key)
                    if existing is None:
                        merged_cell = dict(cell)
                        merged_cell["tile_count"] = tile_count
                        merged_cell["index_count"] = index_count
                        cells_by_key[cell_key] = merged_cell
                        continue
                    _merge_carbon_grid_cell(
                        existing, cell, key=cell_key, context="in carbon direct result",
                    )
                    existing["tile_count"] = int(existing["tile_count"]) + tile_count
                    existing["index_count"] = int(existing["index_count"]) + index_count
            for timing in record.get("worker_timings") or []:
                if not isinstance(timing, dict):
                    continue
                item = dict(timing)
                item.setdefault("asset_id", asset_id)
                item.setdefault("slice", [start, stop])
                item.setdefault("bands", list(task_bands))
                worker_timings.append(item)
            relevant_records += 1
        if not relevant_records:
            raise RuntimeError("carbon direct tasks produced no result")
        actual_set = set(descriptors_by_id)
        if actual_set != expected_set:
            missing = sorted(expected_set - actual_set)
            extra = sorted(actual_set - expected_set)
            raise RuntimeError(
                f"carbon direct chunk plan mismatch: missing={missing[:5]} extra={extra[:5]}"
            )
        descriptors = [descriptors_by_id[chunk_id] for chunk_id in expected_ids]
        grid_cells = list(cells_by_key.values())
        total_tiles = sum(int(descriptor.get("tile_count") or 0) for descriptor in descriptors)
        total_indexes = sum(int(descriptor.get("index_count") or 0) for descriptor in descriptors)
        if sum(int(cell["tile_count"]) for cell in grid_cells) != total_tiles:
            raise RuntimeError("carbon direct grid cell tile total does not match chunk descriptors")
        if sum(int(cell["index_count"]) for cell in grid_cells) != total_indexes:
            raise RuntimeError("carbon direct grid cell index total does not match chunk descriptors")
        dataset = payload["dataset"]
        dataset_id = dataset.get("dataset_id")
        output_version = payload.get("output_version")
        result = {
            "dataset_id": dataset_id,
            "task_id": payload.get("task_id"),
            "output_version": output_version,
            "grid_type": payload.get("grid_type"),
            "requested_grid_level": int(payload["requested_grid_level"]),
            "partition_method": "logical",
            "execution_engine": "ray",
            "object_prefix": f"partition/{dataset_id}/versions/{output_version}/",
            "tiles": [],
            "indexes": [],
            "grid_cells": grid_cells,
            "chunks": descriptors,
            "planned_chunk_ids": expected_ids,
        }
        return result, worker_timings

    def assemble_payload(
        payload_index: int,
        payload: dict[str, Any],
        entries: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        tiles: list[dict[str, Any]] = []
        indexes: list[dict[str, Any]] = []
        grid_cells: list[dict[str, Any]] = []
        seen_tiles: dict[Any, dict[str, Any]] = {}
        seen_indexes: dict[Any, dict[str, Any]] = {}
        seen_cells: dict[tuple[Any, ...], dict[str, Any]] = {}
        worker_timings: list[dict[str, Any]] = []
        sample: dict[str, Any] | None = None

        def add_output_row(
            seen: dict[Any, dict[str, Any]],
            target: list[dict[str, Any]],
            row: Any,
            kind: str,
        ) -> None:
            if not isinstance(row, dict):
                raise TypeError(f"carbon {kind} row must be a dict")
            key = row.get("output_id")
            if not key:
                key = (kind, json.dumps(row, sort_keys=True, default=str))
            existing = seen.get(key)
            if existing is not None:
                if existing != row:
                    raise ValueError(f"conflicting carbon {kind} output_id across slices: {key}")
                return
            seen[key] = row
            target.append(row)

        for entry in entries:
            group_index = int(entry["group_index"])
            asset_id = entry["asset_id"]
            allowed_bands = payload_group_band_sets.get((payload_index, group_index), set())
            ordered_bands = payload_group_band_orders.get((payload_index, group_index), [])
            band_rank = {code: index for index, code in enumerate(ordered_bands)}
            records = sorted(
                group_successes[group_index],
                key=lambda item: item["order_key"],
            )
            if not records:
                raise RuntimeError("carbon slice tasks produced no result")
            buckets: list[tuple[tuple[int, int], list[dict[str, Any]]]] = []
            for record in records:
                slice_key = record["task"]["slice"]
                if buckets and buckets[-1][0] == slice_key:
                    buckets[-1][1].append(record)
                else:
                    buckets.append((slice_key, [record]))
            for _slice_key, bucket in buckets:
                for record in bucket:
                    if sample is None:
                        sample = record["result"]
                    worker_timings.extend(_extract_carbon_worker_timings(record["result"]))
                if len(bucket) == 1:
                    result = bucket[0]["result"]
                    for row in result.get("tiles") or []:
                        if not _carbon_row_matches(row, asset_id, allowed_bands):
                            continue
                        add_output_row(seen_tiles, tiles, row, "tiles")
                    for row in result.get("indexes") or []:
                        if not _carbon_row_matches(row, asset_id, allowed_bands):
                            continue
                        add_output_row(seen_indexes, indexes, row, "indexes")
                else:
                    combined: list[tuple[Any, ...]] = []
                    for record_index, record in enumerate(bucket):
                        result = record["result"]
                        for kind_index, kind in enumerate(("tiles", "indexes")):
                            for row_index, row in enumerate(result.get(kind) or []):
                                if not _carbon_row_matches(row, asset_id, allowed_bands):
                                    continue
                                combined.append((
                                    row_index,
                                    band_rank.get(str(row.get("band_code")), len(band_rank)),
                                    record_index,
                                    kind_index,
                                    kind,
                                    row,
                                ))
                    combined.sort(key=lambda item: item[:4])
                    for _row_index, _band, _record_index, _kind_index, kind, row in combined:
                        if kind == "tiles":
                            add_output_row(seen_tiles, tiles, row, "tiles")
                        else:
                            add_output_row(seen_indexes, indexes, row, "indexes")
                for record in bucket:
                    for cell in record["result"].get("grid_cells") or []:
                        if not isinstance(cell, dict):
                            raise TypeError("carbon grid_cells row must be a dict")
                        cell_key = _carbon_cell_identity(cell)
                        existing = seen_cells.get(cell_key)
                        _merge_carbon_grid_cell(
                            existing, cell, key=cell_key, context="across slices",
                        )
                        if existing is not None:
                            continue
                        seen_cells[cell_key] = cell
                        grid_cells.append(cell)

        if not isinstance(sample, dict):
            raise RuntimeError("carbon slice tasks produced no result")
        grid_cells = _carbon_apply_grid_cell_counts(tiles, indexes, grid_cells)
        dataset = payload["dataset"]
        dataset_id = dataset.get("dataset_id")
        output_version = payload.get("output_version")
        grid_type = payload.get("grid_type")
        result = {
            key: value for key, value in sample.items()
            if key not in _CARBON_RESULT_STANDARD_KEYS
        }
        result.update({
            "dataset_id": dataset_id,
            "task_id": payload.get("task_id"),
            "output_version": output_version,
            "grid_type": grid_type,
            "requested_grid_level": int(payload["requested_grid_level"]),
            "partition_method": "logical",
            "execution_engine": (
                sample.get("execution_engine")
                if isinstance(sample.get("execution_engine"), str)
                else "ray"
            ),
            "object_prefix": (
                sample.get("object_prefix")
                if isinstance(sample.get("object_prefix"), str)
                else f"partition/{dataset_id}/versions/{output_version}/"
            ),
            "tiles": tiles,
            "indexes": indexes,
            "grid_cells": grid_cells,
        })
        return result, worker_timings

    outcomes: list[dict[str, Any]] = []
    for payload_index, payload in enumerate(payloads):
        error_record = payload_error_records.get(payload_index)
        if error_record is not None:
            outcomes.append({"error": error_record[1]})
            continue
        if _carbon_direct_requested(payload):
            entries = payload_entries[payload_index] or []
            try:
                result, worker_timings = assemble_direct_payload(payload_index, payload, entries)
            except Exception as exc:
                outcomes.append({"error": str(exc)})
                continue
            result["timings"] = {"driver": driver_record, "workers": worker_timings}
            outcomes.append({"result": result})
            continue
        if not eligible[payload_index]:
            result = direct_results.get(payload_index)
            if result is None:
                outcomes.append({"error": "carbon batch task produced no result"})
                continue
            final_result = dict(result)
            final_result["partition_method"] = "logical"
            if final_result.get("grid_cells"):
                final_result["grid_cells"] = _carbon_apply_grid_cell_counts(
                    final_result.get("tiles") or [],
                    final_result.get("indexes") or [],
                    final_result["grid_cells"],
                )
            final_result["timings"] = {
                "driver": driver_record,
                "workers": _extract_carbon_worker_timings(result),
            }
            outcomes.append({"result": final_result})
            continue
        entries = payload_entries[payload_index] or []
        try:
            result, worker_timings = assemble_payload(payload_index, payload, entries)
        except Exception as exc:
            outcomes.append({"error": str(exc)})
            continue
        result["timings"] = {"driver": driver_record, "workers": worker_timings}
        outcomes.append({"result": result})
    return outcomes


def _run_carbon_dataset_on_ray(
    payload: dict[str, Any],
    runtime_env: dict[str, Any] | None,
    cancellation_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Run one carbon dataset from loader-owned NetCDF/HDF sources on Ray."""
    outcome = _run_carbon_dataset_jobs([payload], runtime_env, cancellation_check)[0]
    if "error" in outcome:
        raise RuntimeError(str(outcome["error"]))
    return outcome["result"]


def _run_dataset_on_ray(
    payload: dict[str, Any],
    runtime_env: dict[str, Any] | None,
    cancellation_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Execute one normalized dataset through the cube_split entity/raster runner."""
    from cube_split.jobs.ray_entity_dataset_job import run_dataset_on_ray

    return run_dataset_on_ray(payload, runtime_env, cancellation_check)


class NormalizedPartitionDatasetRunner:
    """Production runner used by normalized partition runs."""

    @staticmethod
    def _verify_assets_exist(payloads: list[dict[str, Any]]) -> None:
        """Preflight every loader-owned source object so missing sources fail fast."""
        from urllib.parse import unquote

        from minio import Minio

        settings = runtime_config.minio_settings()
        if not all((settings.endpoint, settings.access_key, settings.secret_key)):
            return
        from cube_web.services.minio_client import get_minio_client

        client = get_minio_client(
            settings.endpoint,
            settings.access_key,
            settings.secret_key,
            settings.secure,
            minio_cls=Minio,
        )
        failures: list[str] = []
        checked_objects: set[tuple[str, str]] = set()
        for payload in payloads:
            for asset in payload.get("dataset", {}).get("assets") or []:
                uri = str(asset.get("cog_uri") or asset.get("source_uri") or "")
                parsed = urlparse(uri)
                if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
                    failures.append(f"invalid_uri:{uri}")
                    continue
                key = unquote(parsed.path).lstrip("/")
                object_identity = (parsed.netloc, key)
                if object_identity in checked_objects:
                    continue
                checked_objects.add(object_identity)
                try:
                    stat = client.stat_object(parsed.netloc, key)
                except Exception as exc:
                    code = str(getattr(exc, "code", "") or "")
                    if code in {"NoSuchKey", "NoSuchObject", "ResourceNotFound"}:
                        failures.append(f"source_missing:{uri}")
                    else:
                        raise
                else:
                    if int(getattr(stat, "size", 0) or 0) <= 0:
                        failures.append(f"source_empty:{uri}")
        if failures:
            raise SourceObjectMissingError("source preflight failed: " + ", ".join(failures))

    def _ray_execution_context(self) -> tuple[str, dict[str, Any]]:
        from cube_split.jobs.ray_logical_partition_job import _ray_runtime_env_from_env

        ray_address = runtime_config.require_ray_address()
        if ray_address.startswith("ray://"):
            # Ray Client workers load their protected node-local runtime settings.
            return ray_address, {"env_vars": {}}
        minio = runtime_config.minio_settings()
        ray_runtime_env = _ray_runtime_env_from_env() or {"env_vars": {}}
        env_vars = dict(ray_runtime_env.get("env_vars") or {})
        env_vars.update({
            "CUBE_WEB_POSTGRES_DSN": runtime_config.require_postgres_dsn(),
            "CUBE_WEB_MINIO_ENDPOINT": minio.endpoint,
            "CUBE_WEB_MINIO_ACCESS_KEY": minio.access_key,
            "CUBE_WEB_MINIO_SECRET_KEY": minio.secret_key,
            "CUBE_WEB_MINIO_BUCKET": minio.bucket,
            "CUBE_WEB_MINIO_SECURE": "1" if minio.secure else "0",
        })
        worker_resource = runtime_config.env_text("CUBE_WEB_RAY_WORKER_RESOURCE")
        if worker_resource:
            env_vars["CUBE_WEB_RAY_WORKER_RESOURCE"] = worker_resource
        ray_runtime_env["env_vars"] = env_vars
        return ray_address, ray_runtime_env

    @staticmethod
    def _payload(
        *, dataset: Any, task_id: str, output_version: str, grid_type: str,
        requested_grid_level: int, cover_mode: str, max_cells_per_asset: int,
        time_granularity: str, max_observations: int | None, worker_container_limit: int = 0,
        ray_address: str, _carbon_direct: bool = False,
    ) -> dict[str, Any]:
        payload = {
            "dataset": dataset.model_dump(mode="json"), "task_id": task_id, "output_version": output_version,
            "grid_type": grid_type, "requested_grid_level": requested_grid_level, "cover_mode": cover_mode,
            "time_granularity": time_granularity, "max_cells_per_asset": max_cells_per_asset,
            "max_observations": max_observations, "worker_container_limit": worker_container_limit,
            "ray_address": ray_address,
        }
        if _carbon_direct:
            payload["_carbon_direct"] = True
        return payload

    @staticmethod
    def _run_payload(
        payload: dict[str, Any], runtime_env: dict[str, Any] | None,
        cancellation_check: Callable[[], bool] | None,
    ) -> dict[str, Any]:
        if payload["dataset"].get("data_type") == "carbon":
            return _run_carbon_dataset_on_ray(payload, runtime_env, cancellation_check)
        if payload["grid_type"] in {"geohash", "mgrs"}:
            from cube_split.jobs.ray_logical_chunk_job import run_logical_chunk_job

            return run_logical_chunk_job(payload, runtime_env, cancellation_check)
        return _run_dataset_on_ray(payload, runtime_env, cancellation_check)

    def run_datasets(
        self, *, runs: list[dict[str, Any]], cancellation_check: Callable[[], bool] | None = None,
    ) -> list[dict[str, Any]]:
        """Submit all logical scene units through one Ray queue for a batch."""
        if not runs:
            return []
        ray_address, runtime_env = self._ray_execution_context()
        payload_fields = {
            "dataset", "task_id", "output_version", "grid_type", "requested_grid_level",
            "cover_mode", "max_cells_per_asset", "time_granularity", "max_observations",
            "worker_container_limit", "_carbon_direct",
        }
        payloads = [
            self._payload(ray_address=ray_address, **{key: value for key, value in run.items() if key in payload_fields})
            for run in runs
        ]
        preflight_records: list[dict[str, Any]] = []
        for payload in payloads:
            preflight_timing = TimingRecorder("source_preflight")
            preflight_timing.set_attribute("dataset_id", payload["dataset"].get("dataset_id"))
            with preflight_timing.phase("minio.stat"):
                self._verify_assets_exist([payload])
            preflight_records.append(preflight_timing.finish())
        logger.info(
            "partition.run_started datasets=%s grid_types=%s",
            len(payloads),
            ",".join(sorted({str(payload.get("grid_type") or "") for payload in payloads})) or "-",
        )
        outcomes: list[dict[str, Any] | None] = [None] * len(payloads)
        logical_positions = [
            index for index, payload in enumerate(payloads)
            if payload["dataset"].get("data_type") != "carbon" and payload["grid_type"] in {"geohash", "mgrs"}
        ]
        if logical_positions:
            from cube_split.jobs.ray_logical_chunk_job import run_logical_chunk_jobs

            logical_outcomes = run_logical_chunk_jobs(
                [payloads[index] for index in logical_positions], runtime_env, cancellation_check,
            )
            for index, outcome in zip(logical_positions, logical_outcomes, strict=True):
                outcomes[index] = outcome
        entity_positions = [
            index for index, payload in enumerate(payloads)
            if outcomes[index] is None
            and payload["dataset"].get("data_type") != "carbon"
            and payload["grid_type"] == "isea4h"
        ]
        if entity_positions:
            from cube_split.jobs.ray_entity_dataset_job import run_entity_dataset_jobs

            entity_outcomes = run_entity_dataset_jobs(
                [payloads[index] for index in entity_positions], runtime_env, cancellation_check,
            )
            for index, outcome in zip(entity_positions, entity_outcomes, strict=True):
                outcomes[index] = outcome
        carbon_positions = [
            index for index, payload in enumerate(payloads)
            if outcomes[index] is None and payload["dataset"].get("data_type") == "carbon"
        ]
        if carbon_positions:
            carbon_outcomes = _run_carbon_dataset_jobs(
                [payloads[index] for index in carbon_positions], runtime_env, cancellation_check,
            )
            for index, outcome in zip(carbon_positions, carbon_outcomes, strict=True):
                outcomes[index] = outcome
        for index, payload in enumerate(payloads):
            if outcomes[index] is not None:
                continue
            try:
                outcomes[index] = {"result": self._run_payload(payload, runtime_env, cancellation_check)}
            except Exception as exc:
                logger.warning(
                    "partition.dataset_failed dataset_id=%s error_type=%s",
                    payload["dataset"].get("dataset_id"),
                    type(exc).__name__,
                )
                outcomes[index] = {"error": str(exc)}
        completed_outcomes = [outcome for outcome in outcomes if outcome is not None]
        error_count = sum(1 for outcome in outcomes if isinstance(outcome, dict) and outcome.get("error"))
        logger.info("partition.run_finished datasets=%s errors=%s", len(payloads), error_count)
        for index, outcome in enumerate(outcomes):
            if outcome is None:
                continue
            result = outcome.get("result") if isinstance(outcome, dict) else None
            if not isinstance(outcome, dict):
                continue
            if isinstance(result, dict):
                timings = dict(result.get("timings") or {})
                timings["source_preflight"] = preflight_records[index]
                result["timings"] = timings
            else:
                timings = dict(outcome.get("timings") or {})
                timings["source_preflight"] = preflight_records[index]
                outcome["timings"] = timings
        return completed_outcomes

    def run_dataset(
        self,
        *,
        dataset: Any,
        task_id: str,
        output_version: str,
        grid_type: str,
        requested_grid_level: int,
        cover_mode: str,
        max_cells_per_asset: int = 0,
        time_granularity: str = "day",
        max_observations: int | None = None,
        worker_container_limit: int = 0,
        cancellation_check: Callable[[], bool] | None = None,
        _carbon_direct: bool = False,
    ) -> dict[str, Any]:
        ray_address, runtime_env = self._ray_execution_context()
        payload = self._payload(
            dataset=dataset,
            task_id=task_id,
            output_version=output_version,
            grid_type=grid_type,
            requested_grid_level=requested_grid_level,
            cover_mode=cover_mode,
            max_cells_per_asset=max_cells_per_asset,
            time_granularity=time_granularity,
            max_observations=max_observations,
            worker_container_limit=worker_container_limit,
            ray_address=ray_address,
            _carbon_direct=_carbon_direct,
        )
        preflight_timing = TimingRecorder("source_preflight")
        with preflight_timing.phase("minio.stat"):
            self._verify_assets_exist([payload])
        result = self._run_payload(payload, runtime_env, cancellation_check)
        timings = dict(result.get("timings") or {})
        timings["source_preflight"] = preflight_timing.finish()
        result["timings"] = timings
        return result


