"""Ray execution adapter for the normalized production dataset contract."""

from __future__ import annotations

import json
import logging
import math
from collections import deque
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

from cube_web.services.partition_contracts import OutputIdentity, make_output_id

logger = logging.getLogger(__name__)

DEFAULT_CARBON_MAX_IN_FLIGHT = 4
DEFAULT_CARBON_MAX_IN_FLIGHT_CAP = 64
DEFAULT_CARBON_MAX_RETRIES = 1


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
    from cube_split.jobs.dispatch_limits import dispatch_slot_limit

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


def _execute_carbon_dataset_payload(value: dict[str, Any]) -> dict[str, Any]:
    """Partition one loader-owned carbon dataset inside a Ray worker."""
    import socket

    from cube_split import runtime_config as worker_runtime_config
    from cube_split.jobs.ray_partition_core import cache_source_cog
    from cube_split.partition.carbon import CarbonPartitionConfig, load_observations_from_file, partition_observation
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
    entity = grid_type == "isea4h"
    product_type = str(dataset.get("product_type") or "xco2")
    timing = TimingRecorder("carbon_worker")
    timing.set_attribute("worker_hostname", socket.gethostname())
    timing.set_attribute("grid_type", grid_type)
    timing.set_attribute("requested_grid_level", requested_grid_level)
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
        with timing.phase("carbon.observation_load"):
            observations = load_observations_from_file(
                local_path,
                max_observations=remaining_observations,
                product_type=product_type,
                source_uri=source_uri,
            )
        remaining_observations = _consume_observation_budget(remaining_observations, len(observations))
        timing.add_counter("observation_count", len(observations))
        bands = [band for band in dataset["bands"] if band["source_asset_id"] == asset["source_asset_id"]]
        asset_cell_keys: set[tuple[str, int, str | None]] = set()
        for ordinal, observation in enumerate(observations):
            with timing.phase("grid.locate"):
                address = sdk.locate(
                    grid_type=grid_type,
                    requested_grid_level=requested_grid_level,
                    point=[observation.lon, observation.lat],
                )
            cell_key = (address.space_code, int(address.grid_level), address.topology_code)
            _record_asset_cell(asset_cell_keys, cell_key, int(value["max_cells_per_asset"]))
            timing.add_counter("grid_cell_count")
            if cell_key in cells:
                geometry_bbox = geometry_cache[cell_key]
                timing.add_counter("grid_geometry_reuse_count")
            else:
                geometry = getattr(address, "geometry", None)
                if not isinstance(geometry, dict):
                    with timing.phase("grid.geometry"):
                        geometry = sdk.code_to_geometry(address=address)
                geometry_bbox = (geometry, _geometry_bbox(geometry))
                geometry_cache[cell_key] = geometry_bbox
                cell_identity = OutputIdentity(
                    dataset_id=dataset["dataset_id"], output_version=value["output_version"], source_asset_id=asset["source_asset_id"],
                    band_code="_cell", grid_type=grid_type, grid_level=int(address.grid_level), space_code=address.space_code,
                    topology_code=address.topology_code, time_bucket="_", window_identity="cell",
                )
                cells[cell_key] = {
                    "output_id": make_output_id(cell_identity), "grid_type": grid_type, "grid_level": int(address.grid_level),
                    "space_code": address.space_code, "topology_code": address.topology_code,
                    "bbox": geometry_bbox[1], "geometry": geometry_bbox[0],
                }
            geometry, bbox = geometry_bbox
            with timing.phase("carbon.partition_observation"):
                base_row = partition_observation(observation, config, sdk=sdk, address=address)
            measurement_values = _finite_measurement_values(observation)
            source_index = ordinal if observation.source_index is None else int(observation.source_index)
            # Multiple observations can share a cell and time period.  The stable suffix preserves each raw observation.
            observation_bucket = f"{base_row['time_bucket']}-{source_index:09d}"
            for band in bands:
                band_code = str(band["band_code"])
                if _is_generic_sif_band(product_type, band_code):
                    with timing.phase("carbon.measurement_partition"):
                        # Generic SIF keeps one legacy sounding row with the full
                        # measurement map; fact ingest expands each measurement.
                        generic_row = dict(base_row)
                        generic_row["observation_id"] = observation.observation_id
                        generic_row["metadata_json"] = json.dumps(dict(observation.metadata), ensure_ascii=False)
                        row = generic_row
                else:
                    if measurement_values is not None and band_code not in measurement_values:
                        raise ValueError(
                            f"carbon observation does not contain requested measurement {band_code!r}; "
                            f"available={sorted(measurement_values)}"
                        )
                    with timing.phase("carbon.measurement_partition"):
                        row = partition_observation(
                            observation,
                            config,
                            sdk=sdk,
                            measurement_name=band_code,
                            address=address,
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
    return {
        "dataset_id": dataset["dataset_id"], "task_id": value["task_id"], "output_version": value["output_version"],
        "grid_type": grid_type, "requested_grid_level": requested_grid_level,
        "partition_method": "entity" if entity else "logical",
        "execution_engine": "ray",
        "object_prefix": f"partition/{dataset['dataset_id']}/versions/{value['output_version']}/",
        "tiles": tiles, "indexes": indexes, "grid_cells": list(cells.values()),
        "timings": {"worker": timing.finish()},
    }


def _run_carbon_dataset_jobs(
    payloads: list[dict[str, Any]],
    runtime_env: dict[str, Any] | None,
    cancellation_check: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    """Submit carbon dataset units through one bounded, cancellable Ray queue."""
    if not payloads:
        return []
    import ray

    from cube_split.jobs.cancellation import PartitionCancelledError, cancel_ray_refs
    from cube_split.jobs.ray_logical_partition_job import _ray_partition_task_options

    driver_timing = TimingRecorder("carbon_driver")
    driver_timing.set_attribute("ray_address", payloads[0]["ray_address"])
    driver_timing.set_attribute("grid_type", payloads[0].get("grid_type"))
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
    execute = ray.remote(_execute_carbon_dataset_payload)
    max_retries = _carbon_max_retries()
    limit = _carbon_max_in_flight(payloads[0].get("worker_container_limit"), ray=ray)
    driver_timing.set_attribute("max_in_flight", limit)
    driver_timing.set_attribute("in_flight_budget", limit)
    driver_timing.set_attribute("worker_container_limit", payloads[0].get("worker_container_limit"))

    queued: deque[tuple[int, int]] = deque((index, 1) for index in range(len(payloads)))
    pending: dict[Any, dict[str, Any]] = {}
    errors: list[str | None] = [None] * len(payloads)
    results: list[dict[str, Any] | None] = [None] * len(payloads)
    peak_in_flight = 0

    def check_cancelled() -> None:
        if cancellation_check and cancellation_check():
            cancel_ray_refs(ray, list(pending))
            pending.clear()
            raise PartitionCancelledError("Partition task cancelled")

    def fail(index: int, exc: BaseException) -> None:
        if errors[index] is None:
            errors[index] = str(exc)

    def submit(index: int, attempt: int) -> None:
        nonlocal peak_in_flight
        payload = payloads[index]
        try:
            with driver_timing.phase("ray.task_submit"):
                reference = execute.options(**_ray_partition_task_options(
                    payload.get("worker_container_limit"), include_num_cpus=False,
                )).remote(payload)
        except PartitionCancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - synchronous test doubles may raise here
            if _is_retryable_carbon_error(exc) and attempt < 1 + max_retries:
                check_cancelled()
                driver_timing.add_counter("ray_task_retry_count")
                queued.appendleft((index, attempt + 1))
            else:
                fail(index, exc)
            return
        pending[reference] = {"index": index, "attempt": attempt}
        peak_in_flight = max(peak_in_flight, len(pending))
        driver_timing.add_counter("ray_task_submit_count")

    try:
        while queued or pending:
            check_cancelled()
            while queued and len(pending) < limit:
                index, attempt = queued.popleft()
                if errors[index] is not None:
                    continue
                check_cancelled()
                submit(index, attempt)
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
                index = int(state["index"])
                if errors[index] is not None:
                    continue
                try:
                    with driver_timing.phase("ray.result_get"):
                        result = ray.get(reference)
                except Exception as exc:  # noqa: BLE001
                    if _is_retryable_carbon_error(exc) and int(state["attempt"]) < 1 + max_retries:
                        check_cancelled()
                        driver_timing.add_counter("ray_task_retry_count")
                        queued.appendleft((index, int(state["attempt"]) + 1))
                    else:
                        fail(index, exc)
                    continue
                if not isinstance(result, dict):
                    fail(index, TypeError(f"carbon worker returned {type(result).__name__}, expected dict"))
                    continue
                results[index] = result
                driver_timing.add_counter("ray_task_completed_count")
    except BaseException:
        if pending:
            cancel_ray_refs(ray, list(pending))
            pending.clear()
        raise
    check_cancelled()
    driver_timing.set_attribute("in_flight_peak", peak_in_flight)
    driver_record = driver_timing.finish()
    outcomes: list[dict[str, Any]] = []
    for index in range(len(payloads)):
        if errors[index] is not None:
            outcomes.append({"error": errors[index]})
            continue
        result = results[index]
        if result is None:
            outcomes.append({"error": "carbon batch task produced no result"})
            continue
        existing_timings = result.get("timings") if isinstance(result.get("timings"), dict) else {}
        worker_timings: list[dict[str, Any]] = []
        if isinstance(existing_timings.get("worker"), dict):
            worker_timings.append(existing_timings["worker"])
        elif isinstance(existing_timings.get("workers"), list):
            worker_timings.extend(item for item in existing_timings["workers"] if isinstance(item, dict))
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
        client = Minio(settings.endpoint, access_key=settings.access_key, secret_key=settings.secret_key, secure=settings.secure)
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
        ray_address: str,
    ) -> dict[str, Any]:
        return {
            "dataset": dataset.model_dump(mode="json"), "task_id": task_id, "output_version": output_version,
            "grid_type": grid_type, "requested_grid_level": requested_grid_level, "cover_mode": cover_mode,
            "time_granularity": time_granularity, "max_cells_per_asset": max_cells_per_asset,
            "max_observations": max_observations, "worker_container_limit": worker_container_limit,
            "ray_address": ray_address,
        }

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
            "worker_container_limit",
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
        )
        preflight_timing = TimingRecorder("source_preflight")
        with preflight_timing.phase("minio.stat"):
            self._verify_assets_exist([payload])
        result = self._run_payload(payload, runtime_env, cancellation_check)
        timings = dict(result.get("timings") or {})
        timings["source_preflight"] = preflight_timing.finish()
        result["timings"] = timings
        return result


