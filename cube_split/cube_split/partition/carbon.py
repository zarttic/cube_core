from __future__ import annotations

import csv
import hashlib
import json
import logging
import math
import os
import re
import shutil
import subprocess
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from itertools import repeat
from pathlib import Path
from typing import Any, Callable

from grid_core.app.core.enums import GridType
from grid_core.app.models.request import validate_requested_grid_level
from grid_core.sdk import CubeEncoderSDK

try:
    import numpy as _np
except ModuleNotFoundError:  # pragma: no cover - h5dump-only environments
    _np = None

from cube_split import runtime_config
from cube_split.jobs.cancellation import PartitionCancelledError, cancel_ray_refs
from cube_split.logging_config import apply_ray_logging_defaults, ray_logging_level
from cube_split.netcdf_lock import NETCDF_READ_LOCK
from cube_split.partition.base import PartitionResult
from cube_split.partition.carbon_products import (
    get_carbon_product_adapter,
    normalize_carbon_product_type,
    supported_carbon_product_types,
)

logger = logging.getLogger(__name__)

UTC = timezone.utc
_AUTO_PARTITION_CHUNK_SIZE = 0
_MIN_AUTO_PARTITION_CHUNK_SIZE = 1_000
_MAX_AUTO_PARTITION_CHUNK_SIZE = 5_000
_AUTO_CHUNKS_PER_WORKER = 8
_SIF_DEFAULT_UNIT = "mw/m^2/sr/nm"
_SIF_VARIABLE_RE = re.compile(r"^SIF_(\d+)nm$", re.IGNORECASE)
_OCO2_SIF_MEASUREMENT_RE = re.compile(r"^(?:(?:Daily_)?SIF_\d+nm)$", re.IGNORECASE)
_OCO2_SIF_UNCERTAINTY_RE = re.compile(r"^SIF_Uncertainty_\d+nm$", re.IGNORECASE)
_TROPOMI_SIF_MEASUREMENT_RE = re.compile(r"^SIF_(?:Corr_)?(\d+)(?:nm)?$", re.IGNORECASE)
_TROPOMI_SIF_ERROR_RE = re.compile(r"^SIF_ERROR_(\d+)(?:nm)?$", re.IGNORECASE)
_TROPOMI_QA_RE = re.compile(r"^QA_value_(\d+)$", re.IGNORECASE)


@dataclass(frozen=True)
class CarbonPartitionConfig:
    grid_type: str = "isea4h"
    grid_level: int = 6
    time_granularity: str = "day"
    product_type: str = "xco2"
    max_observations: int | None = None
    selected_source_indexes: tuple[int, ...] | None = None
    partition_chunk_size: int = _AUTO_PARTITION_CHUNK_SIZE
    partition_backend: str = "process"
    ray_address: str = ""
    source_uris: tuple[str, ...] | None = None
    cancellation_check: Any | None = None

    def __post_init__(self) -> None:
        validate_requested_grid_level(GridType(self.grid_type), int(self.grid_level))


@dataclass(frozen=True)
class CarbonSatelliteObservation:
    satellite: str
    observation_id: str
    acq_time: str
    lon: float
    lat: float
    xco2: float
    quality_flag: str | None = None
    footprint: list[list[float]] | None = None
    source_uri: str = ""
    source_index: int | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CarbonObservationSourceSlice:
    source_uri: str
    start_index: int
    stop_index: int


@dataclass(frozen=True)
class CarbonObservationSourceSliceGroup:
    """Source slices combined into one Ray task when automatic chunking spans files."""

    slices: tuple[CarbonObservationSourceSlice, ...]


CarbonPartitionChunk = list[CarbonSatelliteObservation] | CarbonObservationSourceSlice | CarbonObservationSourceSliceGroup


def _parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _time_bucket(value: str, granularity: str) -> str:
    return _time_bucket_from_datetime(_parse_time(value), granularity)


def _time_bucket_from_datetime(value: datetime, granularity: str) -> str:
    formats = {
        "month": "%Y%m",
        "day": "%Y%m%d",
        "hour": "%Y%m%d%H",
        "minute": "%Y%m%d%H%M",
        "second": "%Y%m%d%H%M%S",
    }
    if granularity not in formats:
        raise ValueError(f"Unsupported time_granularity: {granularity}")
    return value.strftime(formats[granularity])


def _footprint_geojson(observation: CarbonSatelliteObservation) -> dict[str, Any]:
    if observation.footprint:
        coords = observation.footprint
        if coords[0] != coords[-1]:
            coords = [*coords, coords[0]]
        return {"type": "Polygon", "coordinates": [coords]}
    return {"type": "Point", "coordinates": [observation.lon, observation.lat]}


def _measurement_values(observation: CarbonSatelliteObservation) -> dict[str, float]:
    raw_values = observation.metadata.get("measurement_values")
    if not isinstance(raw_values, dict):
        return {}
    values: dict[str, float] = {}
    for name, raw_value in raw_values.items():
        try:
            value = float(raw_value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value):
            values[str(name)] = value
    return values


def _normalize_measurement_name(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(value).casefold())


def _measurement_sort_key(value: str) -> tuple[int, str, str, str]:
    normalized = _normalize_measurement_name(value)
    if "758" in normalized:
        return (0 if "sif" in normalized else 1, "", normalized, value)
    if normalized.startswith("sif"):
        return (2, "", normalized, value)
    return (3, "", normalized, value)


def _default_measurement_name(values: dict[str, float]) -> str:
    """Choose a deterministic default while preserving all measurements in metadata.

    SIF observations carry multiple wavelengths; ``SIF_758nm`` is the legacy
    carbon-value carrier when present, independent of dictionary insertion order.
    """
    return min(values, key=_measurement_sort_key)


def _select_measurement(
    observation: CarbonSatelliteObservation,
    measurement_name: str | None = None,
) -> tuple[str | None, float, str | None] | None:
    values = _measurement_values(observation)
    if not values:
        requested = str(measurement_name).strip() if measurement_name is not None else ""
        if requested and _normalize_measurement_name(requested) != "xco2":
            raise ValueError(
                f"carbon observation does not contain requested measurement {measurement_name!r}; "
                "available=[]"
            )
        value = float(observation.xco2)
        return (None, value, None) if math.isfinite(value) else None

    selected_name: str | None = None
    requested = str(measurement_name).strip() if measurement_name is not None else ""
    if requested:
        normalized_requested = _normalize_measurement_name(requested)
        matches = [name for name in values if _normalize_measurement_name(name) == normalized_requested]
        if not matches:
            raise ValueError(
                f"carbon observation does not contain requested measurement {measurement_name!r}; "
                f"available={sorted(values)}"
            )
        if len(matches) > 1:
            raise ValueError(
                f"carbon observation measurement {measurement_name!r} is ambiguous; "
                f"matches={sorted(matches)}"
            )
        selected_name = matches[0]
    else:
        selected_name = _default_measurement_name(values)

    return selected_name, values[selected_name], _measurement_unit(observation, selected_name)


def _measurement_unit(
    observation: CarbonSatelliteObservation,
    selected_name: str,
) -> str | None:
    units = observation.metadata.get("measurement_units")
    unit = None
    if isinstance(units, dict):
        raw_unit = units.get(selected_name)
        if raw_unit is not None and str(raw_unit).strip():
            unit = str(raw_unit)
        else:
            normalized_selected = _normalize_measurement_name(selected_name)
            unit_matches = [
                name
                for name in units
                if _normalize_measurement_name(name) == normalized_selected and units[name] not in {None, ""}
            ]
            if len(unit_matches) == 1:
                unit = str(units[unit_matches[0]])
    return unit


def _measurement_names(observation: CarbonSatelliteObservation) -> tuple[str | None, ...]:
    values = _measurement_values(observation)
    if not values:
        return (None,)
    return tuple(sorted(values, key=_measurement_sort_key))


def _partition_observation_row(
    observation: CarbonSatelliteObservation,
    config: CarbonPartitionConfig,
    *,
    product_type: str,
    address: Any,
    timestamp: datetime,
    st_code: str,
    selected_name: str | None,
    selected_value: float,
    selected_unit: str | None,
) -> dict[str, Any]:
    metadata = dict(observation.metadata)
    if selected_name is not None:
        metadata.update(
            {
                "measurement_name": selected_name,
                "measurement_value": selected_value,
                "measurement_unit": selected_unit,
            }
        )
    observation_id = observation.observation_id
    if selected_name is not None and not observation_id.endswith(f":{selected_name}"):
        observation_id = f"{observation_id}:{selected_name}"
    return {
        "data_type": "carbon",
        "satellite": observation.satellite,
        "product_type": product_type,
        "observation_id": observation_id,
        "acq_time": observation.acq_time,
        "time_bucket": _time_bucket_from_datetime(timestamp, config.time_granularity),
        "grid_type": config.grid_type,
        "grid_level": int(address.grid_level),
        "space_code": address.space_code,
        "st_code": st_code,
        # The legacy fact table uses ``xco2`` as its numeric carbon-value
        # carrier. ``product_type`` and the measurement metadata preserve SIF
        # semantics until that table is generalized.
        "xco2": selected_value,
        "quality_flag": observation.quality_flag,
        "center_lon": float(observation.lon),
        "center_lat": float(observation.lat),
        "footprint_geojson": _footprint_geojson(observation),
        "source_uri": observation.source_uri,
        "source_index": observation.source_index,
        "metadata_json": json.dumps(metadata, ensure_ascii=False),
    }


def partition_observation(
    observation: CarbonSatelliteObservation,
    config: CarbonPartitionConfig,
    sdk: CubeEncoderSDK | None = None,
    measurement_name: str | None = None,
    *,
    address: Any | None = None,
) -> dict[str, Any]:
    encoder = sdk or CubeEncoderSDK()
    product_type = normalize_carbon_product_type(config.product_type)
    selected = _select_measurement(observation, measurement_name)
    if selected is None:
        raise ValueError(f"carbon observation has no finite value for measurement {measurement_name!r}")
    selected_name, selected_value, selected_unit = selected
    if address is None:
        address = encoder.locate_space_code(
            grid_type=config.grid_type,
            requested_grid_level=config.grid_level,
            point=[observation.lon, observation.lat],
        )
    timestamp = _parse_time(observation.acq_time)
    st_code = encoder.generate_st_code(
        address=address,
        timestamp=timestamp,
        time_granularity=config.time_granularity,
    ).st_code
    return _partition_observation_row(
        observation,
        config,
        product_type=product_type,
        address=address,
        timestamp=timestamp,
        st_code=st_code,
        selected_name=selected_name,
        selected_value=selected_value,
        selected_unit=selected_unit,
    )


def _metadata_from_raw(value: Any) -> dict[str, Any]:
    if value is None or value == "":
        return {}
    if isinstance(value, str):
        parsed = json.loads(value)
        if not isinstance(parsed, dict):
            raise ValueError("carbon observation metadata must decode to an object")
        return parsed
    if isinstance(value, dict):
        return value
    raise ValueError("carbon observation metadata must be an object or JSON object string")


def _satellite_from_text(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    key = re.sub(r"[^a-z0-9]+", "", text.casefold())
    if "oco3" in key:
        return "OCO3"
    if "oco2" in key:
        return "OCO2"
    if "tansat" in key:
        return "TanSat"
    if "gosat2" in key:
        return "GOSAT2"
    if "gosat" in key:
        return "GOSAT"
    if "tropomi" in key or "troposif" in key or "s5p" in key:
        return "TROPOMI"
    return None


def _normalize_satellite_name(value: Any) -> str:
    text = str(value or "").strip()
    matched = _satellite_from_text(text)
    return matched or text


def _source_identity_token(source: str | Path) -> str:
    """Hash a stable source identifier, never a cache directory path."""
    text = str(source or "").strip()
    if not text:
        return hashlib.sha256(b"unknown").hexdigest()[:12]
    # Cache paths may move between workers; their original object basename is
    # stable. An original URI (forwarded by runners) is more discriminating
    # and is used verbatim when available.
    canonical = text if "://" in text else Path(text).name
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]


def _generated_observation_id(source: str | Path, source_index: int) -> str:
    return f"{_source_identity_token(source)}-{source_index:08d}"


def _observation_from_mapping(raw: dict[str, Any], source_uri: str, fallback_index: int) -> CarbonSatelliteObservation:
    footprint = raw.get("footprint")
    if isinstance(footprint, str) and footprint:
        footprint = json.loads(footprint)
    quality_flag = raw.get("quality_flag")
    if quality_flag is not None:
        quality_flag = str(quality_flag).strip()
        if not quality_flag:
            quality_flag = None
    return CarbonSatelliteObservation(
        satellite=_normalize_satellite_name(raw["satellite"]),
        observation_id=str(raw.get("observation_id") or raw.get("sounding_id") or fallback_index),
        acq_time=str(raw["acq_time"]),
        lon=float(raw["lon"]),
        lat=float(raw["lat"]),
        xco2=float(raw["xco2"]),
        quality_flag=quality_flag,
        footprint=footprint,
        source_uri=str(raw.get("source_uri") or source_uri),
        source_index=(int(raw["source_index"]) if raw.get("source_index") not in {None, ""} else fallback_index),
        metadata=_metadata_from_raw(raw.get("metadata")),
    )


def load_observations(path: Path) -> list[CarbonSatelliteObservation]:
    return load_observations_from_file(path)


def load_observations_from_file(
    path: Path,
    max_observations: int | None = None,
    product_type: str = "xco2",
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    adapter = get_carbon_product_adapter(product_type)
    if not adapter.supports_file(path):
        raise ValueError(f"Unsupported carbon {adapter.product_type} input file: {path}")
    if source_uri is not None:
        return adapter.load_observations(path, max_observations=max_observations, source_uri=source_uri)
    return adapter.load_observations(path, max_observations=max_observations)


def _load_xco2_observations_from_file(
    path: Path,
    max_observations: int | None = None,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    raw_source = source_uri or str(path)
    observations: list[CarbonSatelliteObservation] = []
    if path.suffix.lower() == ".jsonl":
        with path.open("r", encoding="utf-8") as fh:
            for idx, line in enumerate(fh):
                if max_observations is not None and len(observations) >= max_observations:
                    break
                text = line.strip()
                if not text:
                    continue
                observations.append(_observation_from_mapping(json.loads(text), raw_source, idx))
        return observations
    if path.suffix.lower() == ".csv":
        with path.open("r", encoding="utf-8", newline="") as fh:
            for idx, row in enumerate(csv.DictReader(fh)):
                if max_observations is not None and len(observations) >= max_observations:
                    break
                observations.append(_observation_from_mapping(dict(row), raw_source, idx))
        return observations
    if path.suffix.lower() in {".nc", ".nc4", ".h5", ".hdf", ".hdf5"}:
        return load_oco2_lite_observations(
            path,
            max_observations=max_observations,
            source_uri=source_uri,
        )
    raise ValueError(f"Unsupported carbon observation input file: {path}")


def _load_tansat_observations_from_file(
    path: Path,
    max_observations: int | None = None,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    observations = _load_xco2_observations_from_file(
        path,
        max_observations=max_observations,
        source_uri=source_uri,
    )
    unsupported = sorted(
        {
            observation.satellite
            for observation in observations
            if _normalize_satellite_name(observation.satellite).casefold() != "tansat"
        }
    )
    if unsupported:
        raise ValueError(f"TanSat product requires TanSat observations, found: {', '.join(unsupported)}")
    return observations


def _is_valid_measurement(*values: float) -> bool:
    return all(math.isfinite(value) and value > -999000 for value in values)


def _format_oco_sounding_time(sounding_id: str) -> str:
    text = sounding_id.strip()
    if len(text) < 14:
        raise ValueError(f"Invalid OCO sounding_id: {sounding_id}")
    dt = datetime.strptime(text[:14], "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    if len(text) >= 15 and text[14].isdigit():
        dt = dt.replace(microsecond=int(text[14]) * 100000)
    return dt.isoformat().replace("+00:00", "Z")


def _netcdf4_dataset_class():
    try:
        from netCDF4 import Dataset  # type: ignore
    except ModuleNotFoundError:
        return None
    return Dataset


def _dataset_variable(ds: Any, *candidates: str) -> Any | None:
    for name in candidates:
        if name in ds.variables:
            return ds.variables[name]
    return None


def _dataset_has_oco2_lite_schema(ds: Any) -> bool:
    return all(
        name in ds.variables
        for name in (
            "sounding_id",
            "latitude",
            "longitude",
            "time",
            "xco2",
            "xco2_quality_flag",
            "vertex_latitude",
            "vertex_longitude",
        )
    )


def _variable_attr(var: Any, *names: str) -> Any:
    if var is None:
        return None
    for name in names:
        try:
            value = getattr(var, name)
        except Exception:
            continue
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        return value
    return None


def _variable_units(var: Any) -> str:
    value = _variable_attr(var, "units", "unit")
    return str(_raw_scalar(value)).strip() if value is not None else ""


def _attribute_values(value: Any) -> tuple[float, ...]:
    if value is None:
        return ()
    try:
        if hasattr(value, "tolist"):
            value = value.tolist()
    except Exception:
        return ()
    if isinstance(value, (list, tuple)):
        result: list[float] = []
        for item in value:
            result.extend(_attribute_values(item))
        return tuple(result)
    raw = _raw_scalar(value)
    try:
        number = float(raw)
    except (TypeError, ValueError, OverflowError):
        return ()
    return (number,) if math.isfinite(number) else ()


def _masked_scalar(value: Any) -> bool:
    if value is None:
        return True
    if value.__class__.__name__ == "MaskedConstant":
        return True
    mask = getattr(value, "mask", None)
    if mask is None:
        return False
    if isinstance(mask, bool):
        return mask
    if hasattr(mask, "all"):
        try:
            return bool(mask.all())
        except Exception:
            return True
    try:
        return bool(mask)
    except Exception:
        return False


def _raw_scalar(value: Any) -> Any:
    if hasattr(value, "item"):
        try:
            value = value.item()
        except Exception:
            pass
    return value


def _scalar_text(value: Any) -> str:
    if _masked_scalar(value):
        return ""
    raw = value
    if hasattr(raw, "tolist"):
        try:
            raw = raw.tolist()
        except Exception:
            pass
    if isinstance(raw, (list, tuple)):
        return "".join(_scalar_text(item) for item in raw).strip("\x00 \t\r\n")
    raw = _raw_scalar(raw)
    if raw is None:
        return ""
    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw).decode("utf-8", errors="ignore").strip("\x00 \t\r\n")
    return str(raw).strip("\x00 \t\r\n")


def _scalar_number(value: Any) -> float:
    raw = _raw_scalar(value)
    return float(raw)


def _finite_number(
    value: Any,
    var: Any = None,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float | None:
    if _masked_scalar(value):
        return None
    raw = _raw_scalar(value)
    try:
        number = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number):
        return None
    if var is not None:
        missing_values = _attribute_values(_variable_attr(var, "missing_value", "_FillValue"))
        if any(number == missing for missing in missing_values):
            return None
        valid_min = _variable_attr(var, "valid_min")
        valid_max = _variable_attr(var, "valid_max")
        if valid_min is not None:
            try:
                if number < float(_raw_scalar(valid_min)):
                    return None
            except (TypeError, ValueError):
                pass
        if valid_max is not None:
            try:
                if number > float(_raw_scalar(valid_max)):
                    return None
            except (TypeError, ValueError):
                pass
        scale_attr = _variable_attr(var, "scale_factor")
        offset_attr = _variable_attr(var, "add_offset")
        if scale_attr is not None or offset_attr is not None:
            scaled_already = True
            get_auto = getattr(var, "get_auto_maskandscale", None)
            if callable(get_auto):
                try:
                    scaled_already = bool(get_auto())
                except Exception:
                    scaled_already = True
            else:
                scaled_already = False
            if not scaled_already:
                try:
                    if scale_attr is not None:
                        number *= float(_raw_scalar(scale_attr))
                    if offset_attr is not None:
                        number += float(_raw_scalar(offset_attr))
                except (TypeError, ValueError, OverflowError):
                    return None
                if not math.isfinite(number):
                    return None
    if minimum is not None and number < minimum:
        return None
    if maximum is not None and number > maximum:
        return None
    return number


def _finite_float(value: Any, minimum: float | None = None, maximum: float | None = None) -> float | None:
    return _finite_number(value, minimum=minimum, maximum=maximum)

@dataclass(frozen=True)
class _NumericVariableSpec:
    missing_values: tuple[float, ...]
    valid_min: float | None
    valid_max: float | None
    apply_scale_factor: bool
    scale_factor: float
    apply_add_offset: bool
    add_offset: float
    scale_error: bool


def _attribute_scalar_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(_raw_scalar(value))
    except (TypeError, ValueError):
        return None


def _numeric_variable_spec(var: Any) -> _NumericVariableSpec:
    missing_values = _attribute_values(_variable_attr(var, "missing_value", "_FillValue"))
    valid_min = _attribute_scalar_number(_variable_attr(var, "valid_min"))
    valid_max = _attribute_scalar_number(_variable_attr(var, "valid_max"))
    scale_attr = _variable_attr(var, "scale_factor")
    offset_attr = _variable_attr(var, "add_offset")
    apply_scale_factor = False
    apply_add_offset = False
    scale_factor = 1.0
    add_offset = 0.0
    scale_error = False
    if scale_attr is not None or offset_attr is not None:
        scaled_already = True
        get_auto = getattr(var, "get_auto_maskandscale", None)
        if callable(get_auto):
            try:
                scaled_already = bool(get_auto())
            except Exception:
                scaled_already = True
        else:
            scaled_already = False
        if not scaled_already:
            apply_scale_factor = scale_attr is not None
            apply_add_offset = offset_attr is not None
            try:
                if apply_scale_factor:
                    scale_factor = float(_raw_scalar(scale_attr))
                if apply_add_offset:
                    add_offset = float(_raw_scalar(offset_attr))
            except (TypeError, ValueError, OverflowError):
                scale_error = True
    return _NumericVariableSpec(
        missing_values=missing_values,
        valid_min=valid_min,
        valid_max=valid_max,
        apply_scale_factor=apply_scale_factor,
        scale_factor=scale_factor,
        apply_add_offset=apply_add_offset,
        add_offset=add_offset,
        scale_error=scale_error,
    )


def _finite_number_with_spec(
    value: Any,
    spec: _NumericVariableSpec,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float | None:
    if _masked_scalar(value):
        return None
    raw = _raw_scalar(value)
    try:
        number = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number):
        return None
    if spec.missing_values and any(number == missing for missing in spec.missing_values):
        return None
    if spec.valid_min is not None and number < spec.valid_min:
        return None
    if spec.valid_max is not None and number > spec.valid_max:
        return None
    if spec.apply_scale_factor or spec.apply_add_offset:
        if spec.scale_error:
            return None
        if spec.apply_scale_factor:
            number *= spec.scale_factor
        if spec.apply_add_offset:
            number += spec.add_offset
        if not math.isfinite(number):
            return None
    if minimum is not None and number < minimum:
        return None
    if maximum is not None and number > maximum:
        return None
    return number


def _numeric_slice(
    values: Any,
    spec: _NumericVariableSpec,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> tuple[Any, Any]:
    """Decode a 1-D slice with one cached attribute spec.

    Returns ``(data, valid)`` where ``data`` holds float64 values (or a Python
    list for unusual/variable objects) and ``valid`` marks usable positions.
    """
    if _np is not None:
        try:
            if isinstance(values, _np.ma.MaskedArray):
                mask = _np.ma.getmaskarray(values)
                data = _np.ma.getdata(values)
            else:
                data = _np.asarray(values)
                mask = None
            if data.ndim == 1 and data.dtype.kind in "iufb" and (mask is None or mask.ndim <= 1):
                arr = data.astype(_np.float64, copy=False)
                if mask is None:
                    valid = _np.ones(arr.shape, dtype=bool)
                elif mask.ndim == 0:
                    valid = _np.full(arr.shape, not bool(mask), dtype=bool)
                else:
                    valid = ~mask.astype(bool, copy=False)
                valid &= _np.isfinite(arr)
                for missing in spec.missing_values:
                    if math.isfinite(missing):
                        valid &= arr != missing
                if spec.valid_min is not None:
                    valid &= arr >= spec.valid_min
                if spec.valid_max is not None:
                    valid &= arr <= spec.valid_max
                if spec.apply_scale_factor or spec.apply_add_offset:
                    if spec.scale_error:
                        valid &= False
                    else:
                        if spec.apply_scale_factor:
                            arr = arr * spec.scale_factor
                        if spec.apply_add_offset:
                            arr = arr + spec.add_offset
                        if spec.apply_scale_factor or spec.apply_add_offset:
                            valid &= _np.isfinite(arr)
                if minimum is not None:
                    valid &= arr >= minimum
                if maximum is not None:
                    valid &= arr <= maximum
                return arr, valid
        except Exception:
            pass
    data_list: list[float] = []
    valid_list: list[bool] = []
    for index in range(len(values)):
        number = _finite_number_with_spec(
            values[index],
            spec,
            minimum=minimum,
            maximum=maximum,
        )
        if number is None:
            data_list.append(0.0)
            valid_list.append(False)
        else:
            data_list.append(number)
            valid_list.append(True)
    return data_list, valid_list


def _numeric_value(decoded: tuple[Any, Any], index: int) -> float | None:
    data, valid = decoded
    if not valid[index]:
        return None
    return float(data[index])


def _quality_flag_text(value: Any, var: Any = None) -> str | None:
    if _masked_scalar(value):
        return None
    raw = _raw_scalar(value)
    if isinstance(raw, (bytes, bytearray)):
        text = bytes(raw).decode("utf-8", errors="ignore").strip("\x00 \t\r\n")
        if not text:
            return None
        missing_texts = _attribute_values(_variable_attr(var, "missing_value", "_FillValue"))
        if missing_texts and text in {str(item) for item in missing_texts}:
            return None
        return text
    try:
        number = float(raw)
    except (TypeError, ValueError, OverflowError):
        text = _scalar_text(raw)
        return text or None
    if not math.isfinite(number):
        return None
    missing_values = _attribute_values(_variable_attr(var, "missing_value", "_FillValue"))
    if any(number == missing for missing in missing_values):
        return None
    if number.is_integer():
        return str(int(number))
    return format(number, ".6g")


@dataclass(frozen=True)
class _QualityFlagSpec:
    missing_values: tuple[float, ...]
    missing_texts: frozenset[str]


def _quality_flag_spec(var: Any) -> _QualityFlagSpec:
    missing_values = _attribute_values(_variable_attr(var, "missing_value", "_FillValue"))
    return _QualityFlagSpec(
        missing_values=missing_values,
        missing_texts=frozenset(str(item) for item in missing_values),
    )


def _quality_flag_text_with_spec(value: Any, spec: _QualityFlagSpec) -> str | None:
    if _masked_scalar(value):
        return None
    raw = _raw_scalar(value)
    if isinstance(raw, (bytes, bytearray)):
        text = bytes(raw).decode("utf-8", errors="ignore").strip("\x00 \t\r\n")
        if not text:
            return None
        if spec.missing_texts and text in spec.missing_texts:
            return None
        return text
    try:
        number = float(raw)
    except (TypeError, ValueError, OverflowError):
        text = _scalar_text(raw)
        return text or None
    if not math.isfinite(number):
        return None
    if spec.missing_values and any(number == missing for missing in spec.missing_values):
        return None
    if number.is_integer():
        return str(int(number))
    return format(number, ".6g")


def _quality_flag_slice(values: Any, spec: _QualityFlagSpec) -> list[str | None]:
    if _np is not None:
        try:
            if isinstance(values, _np.ma.MaskedArray):
                mask = _np.ma.getmaskarray(values)
                data = _np.ma.getdata(values)
            else:
                data = _np.asarray(values)
                mask = None
            if data.ndim == 1 and data.dtype.kind in "iuf" and (mask is None or mask.ndim <= 1):
                arr = data.astype(_np.float64, copy=False)
                if mask is None:
                    valid = _np.ones(arr.shape, dtype=bool)
                elif mask.ndim == 0:
                    valid = _np.full(arr.shape, not bool(mask), dtype=bool)
                else:
                    valid = ~mask.astype(bool, copy=False)
                valid &= _np.isfinite(arr)
                for missing in spec.missing_values:
                    if math.isfinite(missing):
                        valid &= arr != missing
                result: list[str | None] = []
                for number, ok in zip(arr.tolist(), valid.tolist()):
                    if not ok:
                        result.append(None)
                    elif number.is_integer():
                        result.append(str(int(number)))
                    else:
                        result.append(format(number, ".6g"))
                return result
        except Exception:
            pass
    return [_quality_flag_text_with_spec(values[index], spec) for index in range(len(values))]


def _variable_ndim(var: Any) -> int | None:
    shape = getattr(var, "shape", None)
    if shape is None:
        return None
    try:
        return len(tuple(shape))
    except TypeError:
        return None


def _variable_length(var: Any) -> int:
    try:
        return len(var)
    except TypeError:
        return 0


def _require_one_dimensional(var: Any, name: str, expected_length: int | None = None) -> int:
    ndim = _variable_ndim(var)
    shape = tuple(getattr(var, "shape", ()) or ())
    if ndim is not None and ndim != 1:
        raise ValueError(f"Unsupported carbon dataset shape for {name}: expected 1-D, got {shape}")
    length = _variable_length(var)
    if expected_length is not None and length != expected_length:
        raise ValueError(
            f"Unsupported carbon dataset shape for {name}: length {length} does not match observation count {expected_length}"
        )
    return length


def _dataset_satellite_name(ds: Any, path: Path) -> str:
    fallback = ""
    for attr_name in (
        "platform",
        "satellite",
        "platform_name",
        "mission_name",
        "mission",
        "sensor",
        "title",
        "source",
    ):
        text = _scalar_text(getattr(ds, attr_name, ""))
        if not text:
            continue
        matched = _satellite_from_text(text)
        if matched:
            return matched
        if not fallback:
            fallback = text
    matched = _satellite_from_text(path.name)
    if matched:
        return matched
    if fallback:
        return _normalize_satellite_name(fallback)
    return "OCO2"


def _dataset_time_calendar(time_var: Any) -> str:
    calendar = _variable_attr(time_var, "calendar", "calendar_type")
    text = str(_raw_scalar(calendar)).strip() if calendar is not None else ""
    return text or "standard"


_SUPPORTED_TIME_CALENDARS = {
    "standard",
    "gregorian",
    "proleptic_gregorian",
    "julian",
    "noleap",
    "365_day",
    "all_leap",
    "366_day",
    "360_day",
}


def _validate_time_variable(time_var: Any) -> str:
    units = _variable_units(time_var)
    if not units:
        return ""
    lowered = units.casefold()
    if " since " not in f" {lowered} ":
        raise ValueError(f"Unsupported time units: {units!r}")
    calendar = _dataset_time_calendar(time_var).casefold()
    if calendar not in _SUPPORTED_TIME_CALENDARS:
        raise ValueError(f"Unsupported time calendar: {calendar!r}")
    try:
        from netCDF4 import num2date  # type: ignore

        num2date(0, units=units, calendar=calendar, only_use_cftime_datetimes=False)
    except Exception as exc:
        raise ValueError(f"Unsupported time units: {units!r}") from exc
    return units


def _dataset_time_iso(value: Any, time_var: Any) -> str:
    if _masked_scalar(value):
        raise ValueError("missing carbon observation time")
    raw = _raw_scalar(value)
    units = _variable_units(time_var)
    if units:
        if " since " not in f" {units.casefold()} ":
            raise ValueError(f"Unsupported time units: {units!r}")
        if not isinstance(raw, (str, bytes, bytearray)):
            if time_var is not None:
                raw = _raw_scalar(value)
                try:
                    numeric = float(raw)
                except (TypeError, ValueError, OverflowError):
                    numeric = None
                if numeric is not None:
                    missing = _attribute_values(_variable_attr(time_var, "missing_value", "_FillValue"))
                    if not math.isfinite(numeric) or any(numeric == item for item in missing):
                        raise ValueError("missing carbon observation time")
                    from netCDF4 import num2date  # type: ignore

                    try:
                        dt = num2date(
                            numeric,
                            units=units,
                            calendar=_dataset_time_calendar(time_var),
                            only_use_cftime_datetimes=False,
                        )
                    except Exception as exc:
                        raise ValueError(f"Unsupported time units: {units!r}") from exc
                    if hasattr(dt, "to_pydatetime"):
                        dt = dt.to_pydatetime()
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=UTC)
                    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")

    # Some generic point files store Unix seconds without a CF ``units`` attribute.
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(float(raw)):
        if time_var is not None:
            missing = _attribute_values(_variable_attr(time_var, "missing_value", "_FillValue"))
            if any(float(raw) == item for item in missing):
                raise ValueError("missing carbon observation time")
        try:
            dt = datetime.fromtimestamp(float(raw), tz=UTC)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError(f"Unsupported time value: {raw!r}") from exc
        return dt.isoformat().replace("+00:00", "Z")

    text = _scalar_text(raw)
    if text:
        normalized = text.replace(" ", "T")
        if normalized.endswith("Z"):
            try:
                dt = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError(f"Unsupported time value: {text}") from exc
            return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")
        try:
            dt = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
        except ValueError:
            if normalized.isdigit() and len(normalized) == 14:
                dt = datetime.strptime(normalized, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
            else:
                raise ValueError(f"Unsupported time value: {text}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")

    raise ValueError("missing carbon observation time")


@dataclass(frozen=True)
class _TimeVariableSpec:
    units: str
    calendar: str
    has_cf_units: bool
    invalid_units: bool
    missing_values: tuple[float, ...]


def _time_variable_spec(time_var: Any) -> _TimeVariableSpec:
    units = _variable_units(time_var)
    has_cf_units = bool(units) and " since " in f" {units.casefold()} "
    invalid_units = bool(units) and not has_cf_units
    calendar = _dataset_time_calendar(time_var) if has_cf_units else "standard"
    missing_values = _attribute_values(_variable_attr(time_var, "missing_value", "_FillValue"))
    return _TimeVariableSpec(
        units=units,
        calendar=calendar,
        has_cf_units=has_cf_units,
        invalid_units=invalid_units,
        missing_values=missing_values,
    )


def _decoded_datetime_iso(dt: Any) -> tuple[str, datetime]:
    if hasattr(dt, "to_pydatetime"):
        dt = dt.to_pydatetime()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    dt = dt.astimezone(UTC)
    return dt.isoformat().replace("+00:00", "Z"), dt


def _decode_time_values(
    values: Any,
    time_var: Any,
    *,
    spec: _TimeVariableSpec | None = None,
) -> tuple[list[str | None], list[datetime | None]]:
    time_spec = spec if spec is not None else _time_variable_spec(time_var)
    length = len(values)
    isos: list[str | None] = [None] * length
    dts: list[datetime | None] = [None] * length
    if time_spec.invalid_units:
        return isos, dts
    if _np is not None:
        try:
            if isinstance(values, _np.ma.MaskedArray):
                mask = _np.ma.getmaskarray(values)
                data = _np.ma.getdata(values)
            else:
                data = _np.asarray(values)
                mask = None
            if data.ndim == 1 and data.dtype.kind in "iuf" and (mask is None or mask.ndim <= 1):
                arr = data.astype(_np.float64, copy=False)
                if mask is None:
                    valid = _np.ones(arr.shape, dtype=bool)
                elif mask.ndim == 0:
                    valid = _np.full(arr.shape, not bool(mask), dtype=bool)
                else:
                    valid = ~mask.astype(bool, copy=False)
                valid &= _np.isfinite(arr)
                for missing in time_spec.missing_values:
                    if math.isfinite(missing):
                        valid &= arr != missing
                fast_isos: list[str | None] = [None] * length
                fast_dts: list[datetime | None] = [None] * length
                if time_spec.has_cf_units:
                    valid_indexes = _np.flatnonzero(valid)
                    if len(valid_indexes):
                        from netCDF4 import num2date  # type: ignore

                        decoded = num2date(
                            arr[valid_indexes],
                            units=time_spec.units,
                            calendar=time_spec.calendar,
                            only_use_cftime_datetimes=False,
                        )
                        decoded_items = list(decoded)
                        if len(decoded_items) != len(valid_indexes):
                            raise ValueError("unexpected CF time decode length")
                        for index, decoded_time in zip(valid_indexes.tolist(), decoded_items):
                            if _masked_scalar(decoded_time):
                                continue
                            iso, dt = _decoded_datetime_iso(decoded_time)
                            fast_isos[index] = iso
                            fast_dts[index] = dt
                    return fast_isos, fast_dts
                for index, (number, ok) in enumerate(zip(arr.tolist(), valid.tolist())):
                    if not ok:
                        continue
                    try:
                        dt = datetime.fromtimestamp(number, tz=UTC)
                    except (OverflowError, OSError, ValueError):
                        continue
                    fast_isos[index] = dt.isoformat().replace("+00:00", "Z")
                    fast_dts[index] = dt.astimezone(UTC)
                return fast_isos, fast_dts
        except Exception:
            pass
    for index in range(length):
        try:
            iso = _dataset_time_iso(values[index], time_var)
        except ValueError:
            continue
        dts[index] = _parse_time(iso)
        isos[index] = iso
    return isos, dts


def _sif_time_results(
    values: Any,
    time_var: Any,
    date_text: str,
    *,
    spec: _TimeVariableSpec | None = None,
) -> list[tuple[str, str, str]]:
    fallback = (
        datetime.strptime(date_text, "%Y%m%d").replace(tzinfo=UTC).isoformat().replace("+00:00", "Z"),
        "date",
        "filename_date",
    )
    time_spec = spec if spec is not None else _time_variable_spec(time_var)
    length = len(values)
    if not time_spec.has_cf_units:
        return [fallback] * length
    base = datetime.strptime(date_text, "%Y%m%d").replace(tzinfo=UTC)
    isos, dts = _decode_time_values(values, time_var, spec=time_spec)
    limit = timedelta(days=2)
    results: list[tuple[str, str, str]] = []
    for iso, dt in zip(isos, dts):
        if iso is not None and dt is not None and abs(dt - base) <= limit:
            results.append((iso, "second", "time_variable"))
        else:
            results.append(fallback)
    return results


def _decode_id_texts_from_values(values: Any, length: int) -> list[str]:
    if _np is not None:
        try:
            if isinstance(values, _np.ma.MaskedArray):
                mask = _np.ma.getmaskarray(values)
                has_mask = bool(_np.any(mask))
                data = _np.ma.getdata(values)
            else:
                has_mask = False
                data = _np.asarray(values)
            if not has_mask and data.ndim == 2 and data.dtype == _np.dtype("S1") and data.shape[0] == length:
                width = int(data.shape[1])
                if width <= 0:
                    return [""] * length
                arr = _np.ascontiguousarray(data)
                if not bool(_np.any(arr.view(_np.uint8) >= 128)):
                    delete_bytes = b"\x00 \t\r\n"
                    rows = arr.view(f"S{width}").reshape(-1).tolist()
                    return [row.translate(None, delete_bytes).decode("ascii") for row in rows]
        except Exception:
            pass
    return [_scalar_text(values[index]) for index in range(length)]


def _observation_id_texts_duplicates(texts: list[str]) -> bool:
    seen: set[str] = set()
    for text in texts:
        if not text:
            continue
        if text in seen:
            return True
        seen.add(text)
    return False


def _formatted_observation_id(
    text: str,
    global_index: int,
    *,
    source_token: str,
    duplicate_ids: bool,
) -> str:
    if not text:
        return f"{source_token}-{global_index:08d}"
    if duplicate_ids:
        return f"{text}:{source_token}-{global_index:08d}"
    return text


def _observation_id_duplicates(id_var: Any) -> bool:
    if id_var is None:
        return False
    ndim = _variable_ndim(id_var)
    if ndim not in (None, 1, 2):
        raise ValueError("Unsupported observation ID variable shape")
    try:
        values = id_var[:]
    except Exception:
        return False
    try:
        length = len(values)
    except TypeError:
        return False
    decoded = _decode_id_texts_from_values(values, length)
    return _observation_id_texts_duplicates(decoded)


def _dataset_observation_id(
    id_var: Any | None,
    offset: int,
    start_index: int,
    *,
    source_ref: str | Path = "",
    duplicate_ids: bool = False,
) -> str:
    global_index = start_index + offset
    if id_var is None:
        return _generated_observation_id(source_ref, global_index)
    ndim = _variable_ndim(id_var)
    if ndim not in (None, 1, 2):
        raise ValueError("Unsupported observation ID variable shape")
    text = _scalar_text(id_var[global_index])
    if not text:
        return _generated_observation_id(source_ref, global_index)
    if duplicate_ids:
        return f"{text}:{_source_identity_token(source_ref)}-{global_index:08d}"
    return text


def _footprint_vertex_axis(lon_var: Any, lat_var: Any, count: int, *, label: str = "footprint") -> int | None:
    if lon_var is None or lat_var is None:
        return None
    shape_lon = tuple(getattr(lon_var, "shape", ()) or ())
    shape_lat = tuple(getattr(lat_var, "shape", ()) or ())
    if len(shape_lon) != 2 or len(shape_lat) != 2:
        raise ValueError(f"Unsupported {label} footprint shape: {shape_lon} / {shape_lat}")
    if shape_lon != shape_lat:
        raise ValueError(f"Unsupported {label} footprint shapes do not match: {shape_lon} != {shape_lat}")
    dims_lon = tuple(str(dim) for dim in (getattr(lon_var, "dimensions", ()) or ()))
    dims_lat = tuple(str(dim) for dim in (getattr(lat_var, "dimensions", ()) or ()))
    if dims_lon and dims_lat and dims_lon != dims_lat:
        raise ValueError(f"Unsupported {label} footprint dimensions do not match: {dims_lon} != {dims_lat}")
    lower_dims = [dim.casefold() for dim in dims_lon]
    axis: int | None = None
    if len(lower_dims) == 2:
        vertex_dims = [
            idx
            for idx, name in enumerate(lower_dims)
            if "vertex" in name
            or "vertices" in name
            or "vert" in name
            or "corner" in name
            or name in {"nvertices", "nv"}
        ]
        if len(vertex_dims) == 1:
            axis = vertex_dims[0]
    if axis is None:
        candidates = []
        if shape_lon[0] == 4 and shape_lon[1] == count:
            candidates.append(0)
        if shape_lon[1] == 4 and shape_lon[0] == count:
            candidates.append(1)
        if len(candidates) != 1:
            # If only one dimension is four and the other matches count, allow
            # the unambiguous case even when both dimensions happen to be 4.
            if shape_lon[0] == 4 and shape_lon[1] != count and count is not None:
                raise ValueError(f"Unsupported {label} footprint shape for {count} observations: {shape_lon}")
            if shape_lon[1] == 4 and shape_lon[0] != count and count is not None:
                raise ValueError(f"Unsupported {label} footprint shape for {count} observations: {shape_lon}")
            if shape_lon[0] == 4 and shape_lon[1] == 4 and count == 4:
                raise ValueError(f"Ambiguous {label} footprint shape: {shape_lon}")
            raise ValueError(f"Unsupported {label} footprint shape: {shape_lon}; one dimension must be 4")
        axis = candidates[0]
    if shape_lon[axis] != 4:
        raise ValueError(f"Unsupported {label} footprint shape: {shape_lon}; vertex dimension must be 4")
    other_axis = 1 - axis
    if count is not None and shape_lon[other_axis] != count:
        raise ValueError(
            f"Unsupported {label} footprint shape: {shape_lon}; observation dimension must be {count}"
        )
    return axis


def _dataset_footprint_value(
    footprint_lon_var: Any | None,
    footprint_lat_var: Any | None,
    global_index: int,
    *,
    axis: int | None,
) -> list[list[float]] | None:
    if footprint_lon_var is None or footprint_lat_var is None or axis is None:
        return None
    if axis == 0:
        longitudes = footprint_lon_var[:, global_index]
        latitudes = footprint_lat_var[:, global_index]
    else:
        longitudes = footprint_lon_var[global_index, :]
        latitudes = footprint_lat_var[global_index, :]
    if len(longitudes) != 4 or len(latitudes) != 4:
        raise ValueError("Unsupported footprint vertex count")
    points: list[list[float]] = []
    for vertex_idx in range(4):
        lon = _finite_number(longitudes[vertex_idx], footprint_lon_var, minimum=-180.0, maximum=180.0)
        lat = _finite_number(latitudes[vertex_idx], footprint_lat_var, minimum=-90.0, maximum=90.0)
        if lon is None or lat is None:
            return None
        points.append([lon, lat])
    return points


def _dataset_footprint(
    footprint_lon_var: Any | None,
    footprint_lat_var: Any | None,
    offset: int,
) -> list[list[float]] | None:
    if footprint_lon_var is None or footprint_lat_var is None:
        return None
    count = _variable_length(footprint_lat_var)
    shape = tuple(getattr(footprint_lon_var, "shape", ()) or ())
    if len(shape) == 2 and shape[0] != count and shape[1] == count:
        axis = 1
    else:
        axis = 0
    return _dataset_footprint_value(footprint_lon_var, footprint_lat_var, offset, axis=axis)


def _decode_footprint_slice(
    footprint_lon_var: Any,
    footprint_lat_var: Any,
    start_index: int,
    end_index: int,
    axis: int,
    lon_spec: _NumericVariableSpec,
    lat_spec: _NumericVariableSpec,
) -> tuple[tuple[Any, Any], tuple[Any, Any]] | None:
    if _np is None:
        return None
    try:
        if axis == 0:
            lon_block = footprint_lon_var[:, start_index:end_index]
            lat_block = footprint_lat_var[:, start_index:end_index]
            lon_arr = _np.ma.asarray(lon_block)
            lat_arr = _np.ma.asarray(lat_block)
            if lon_arr.ndim != 2 or lat_arr.ndim != 2:
                return None
            lon_arr = _np.ma.transpose(lon_arr)
            lat_arr = _np.ma.transpose(lat_arr)
        else:
            lon_block = footprint_lon_var[start_index:end_index, :]
            lat_block = footprint_lat_var[start_index:end_index, :]
            lon_arr = _np.ma.asarray(lon_block)
            lat_arr = _np.ma.asarray(lat_block)
        if lon_arr.ndim != 2 or lat_arr.ndim != 2 or lon_arr.shape != lat_arr.shape:
            return None
        if lon_arr.shape[1] != 4:
            return None
        lon_decoded = _numeric_slice(lon_arr.reshape(-1), lon_spec, minimum=-180.0, maximum=180.0)
        lat_decoded = _numeric_slice(lat_arr.reshape(-1), lat_spec, minimum=-90.0, maximum=90.0)
        return lon_decoded, lat_decoded
    except Exception:
        return None


def _decoded_footprint_points(
    decoded: tuple[tuple[Any, Any], tuple[Any, Any]],
    offset: int,
) -> list[list[float]] | None:
    lon_decoded, lat_decoded = decoded
    base = offset * 4
    points: list[list[float]] = []
    for vertex_index in range(4):
        position = base + vertex_index
        lon = _numeric_value(lon_decoded, position)
        lat = _numeric_value(lat_decoded, position)
        if lon is None or lat is None:
            return None
        points.append([lon, lat])
    return points


def _dataset_observation_count(ds: Any) -> int:
    for variable in (
        _dataset_variable(ds, "sounding_id", "exposure_id", "exposureID", "observation_id"),
        _dataset_variable(ds, "latitude", "lat", "Latitude"),
        _dataset_variable(ds, "longitude", "lon", "Longitude"),
        _dataset_variable(ds, "xco2", "xco2_no_bias_correction"),
        _dataset_variable(ds, "time", "Time", "SIF_758nm"),
    ):
        if variable is not None:
            return len(variable)
    raise ValueError("Unsupported carbon netCDF/HDF dataset: missing observation dimension")


def _normalized_unit_text(value: Any) -> str:
    text = str(value or "").strip().casefold()
    text = text.replace("µ", "u").replace("μ", "u")
    return re.sub(r"\s+", " ", text).strip()


def _xco2_unit_multiplier(xco2_var: Any) -> float:
    units = _variable_units(xco2_var)
    if not units:
        return 1.0
    normalized = _normalized_unit_text(units)
    compact = normalized.replace(" ", "")
    # ESA-CCI GOSAT/GOSAT-2/TanSat files label numeric ppm values as ``1e-6``
    # or ``1e-9``; the stored numbers are already ppm (see sample values).
    if compact in {
        "ppm",
        "ppmv",
        "partspermillion",
        "umol/mol",
        "umolmol-1",
        "micromol/mol",
        "micromole/mole",
        "1e-6",
        "1e-9",
        "e-6",
        "e-9",
        "10-6",
        "10-9",
    }:
        return 1.0
    if compact in {"mol/mol", "molmol-1", "mole/mole"}:
        return 1_000_000.0
    raise ValueError(f"Unsupported xco2 units: {units!r}")


def _build_oco2_lite_observations(
    *,
    ds: Any,
    path: Path,
    source_uri: str,
    start_index: int,
    stop_index: int,
) -> list[CarbonSatelliteObservation]:
    satellite = _dataset_satellite_name(ds, path)
    sounding_id_var = ds.variables["sounding_id"]
    latitude_var = ds.variables["latitude"]
    longitude_var = ds.variables["longitude"]
    time_var = ds.variables["time"]
    xco2_var = ds.variables["xco2"]
    quality_var = ds.variables["xco2_quality_flag"]
    vertex_lat_var = ds.variables["vertex_latitude"]
    vertex_lon_var = ds.variables["vertex_longitude"]

    count = _require_one_dimensional(latitude_var, "latitude")
    for name, variable in (
        ("longitude", longitude_var),
        ("time", time_var),
        ("xco2", xco2_var),
        ("xco2_quality_flag", quality_var),
        ("sounding_id", sounding_id_var),
    ):
        _require_one_dimensional(variable, name, expected_length=count)
    vertex_axis = _footprint_vertex_axis(
        vertex_lon_var,
        vertex_lat_var,
        count,
        label="OCO Lite",
    )
    _validate_time_variable(time_var)
    unit_multiplier = _xco2_unit_multiplier(xco2_var)
    xco2_x2019_var = ds.variables.get("xco2_x2019")
    xco2_x2019_multiplier = 1.0
    if xco2_x2019_var is not None:
        _require_one_dimensional(xco2_x2019_var, "xco2_x2019", expected_length=count)
        xco2_x2019_multiplier = _xco2_unit_multiplier(xco2_x2019_var)

    end_index = min(stop_index, count)
    if start_index >= end_index:
        return []
    selection = slice(start_index, end_index)
    sounding_ids = sounding_id_var[selection]
    latitudes = latitude_var[selection]
    longitudes = longitude_var[selection]
    times = time_var[selection]
    xco2_values = xco2_var[selection]
    quality_flags = quality_var[selection]
    xco2_x2019_values = xco2_x2019_var[selection] if xco2_x2019_var is not None else None

    lat_decoded = _numeric_slice(
        latitudes,
        _numeric_variable_spec(latitude_var),
        minimum=-90.0,
        maximum=90.0,
    )
    lon_decoded = _numeric_slice(
        longitudes,
        _numeric_variable_spec(longitude_var),
        minimum=-180.0,
        maximum=180.0,
    )
    xco2_decoded = _numeric_slice(xco2_values, _numeric_variable_spec(xco2_var))
    time_isos, _ = _decode_time_values(times, time_var, spec=_time_variable_spec(time_var))
    quality_flags_decoded = _quality_flag_slice(quality_flags, _quality_flag_spec(quality_var))
    xco2_x2019_decoded = (
        _numeric_slice(xco2_x2019_values, _numeric_variable_spec(xco2_x2019_var))
        if xco2_x2019_values is not None and xco2_x2019_var is not None
        else None
    )
    footprint_decoded = (
        _decode_footprint_slice(
            vertex_lon_var,
            vertex_lat_var,
            start_index,
            end_index,
            vertex_axis,
            _numeric_variable_spec(vertex_lon_var),
            _numeric_variable_spec(vertex_lat_var),
        )
        if vertex_axis is not None
        else None
    )

    observations: list[CarbonSatelliteObservation] = []
    source_format = f"{satellite.casefold()}_lite_nc4"
    source_ref = source_uri or str(path)
    source_token = _source_identity_token(source_ref)
    for offset in range(end_index - start_index):
        source_index = start_index + offset
        lat = _numeric_value(lat_decoded, offset)
        lon = _numeric_value(lon_decoded, offset)
        xco2 = _numeric_value(xco2_decoded, offset)
        if lat is None or lon is None or xco2 is None:
            continue
        xco2 *= unit_multiplier
        if not math.isfinite(xco2) or not (0.0 < xco2 <= 10_000.0):
            continue
        sounding_id_text = _scalar_text(sounding_ids[offset])
        if not sounding_id_text or sounding_id_text in {"0", "0.0"}:
            observation_id = f"{source_token}-{source_index:08d}"
        else:
            observation_id = sounding_id_text
        acq_time = time_isos[offset]
        if acq_time is None:
            if not sounding_id_text or sounding_id_text in {"0", "0.0"}:
                continue
            try:
                acq_time = _format_oco_sounding_time(sounding_id_text)
            except ValueError:
                continue
        quality_flag = quality_flags_decoded[offset]
        if footprint_decoded is not None:
            footprint = _decoded_footprint_points(footprint_decoded, offset)
        else:
            footprint = _dataset_footprint_value(
                vertex_lon_var,
                vertex_lat_var,
                source_index,
                axis=vertex_axis,
            )
        metadata: dict[str, Any] = {"source_format": source_format}
        if xco2_x2019_decoded is not None:
            xco2_x2019 = _numeric_value(xco2_x2019_decoded, offset)
            if xco2_x2019 is not None:
                xco2_x2019 *= xco2_x2019_multiplier
                if math.isfinite(xco2_x2019) and 0.0 < xco2_x2019 <= 10_000.0:
                    metadata["xco2_x2019"] = xco2_x2019
        observations.append(
            CarbonSatelliteObservation(
                satellite=satellite,
                observation_id=observation_id,
                acq_time=acq_time,
                lon=lon,
                lat=lat,
                xco2=xco2,
                quality_flag=quality_flag,
                footprint=footprint,
                source_uri=source_uri,
                source_index=source_index,
                metadata=metadata,
            )
        )
    return observations


def _build_generic_xco2_observations(
    *,
    ds: Any,
    path: Path,
    source_uri: str,
    start_index: int,
    stop_index: int,
) -> list[CarbonSatelliteObservation]:
    satellite = _dataset_satellite_name(ds, path)
    latitude_var = _dataset_variable(ds, "latitude", "lat", "Latitude")
    longitude_var = _dataset_variable(ds, "longitude", "lon", "Longitude")
    time_var = _dataset_variable(ds, "time", "Time")
    xco2_var = _dataset_variable(ds, "xco2", "xco2_no_bias_correction", "XCO2")
    quality_var = _dataset_variable(
        ds,
        "xco2_quality_flag",
        "quality_flag",
        "retr_flag",
        "qa_value",
    )
    observation_id_var = _dataset_variable(
        ds,
        "sounding_id",
        "exposure_id",
        "exposureID",
        "observation_id",
    )
    footprint_lat_var = _dataset_variable(
        ds,
        "vertex_latitude",
        "footprint_latitude",
        "latitude_corners",
        "LatVertex",
    )
    footprint_lon_var = _dataset_variable(
        ds,
        "vertex_longitude",
        "footprint_longitude",
        "longitude_corners",
        "LongVertex",
    )

    if latitude_var is None or longitude_var is None or time_var is None or xco2_var is None:
        raise ValueError("Unsupported carbon netCDF/HDF dataset: missing 1-D latitude/longitude/time/xco2")

    count = _require_one_dimensional(latitude_var, "latitude")
    for name, variable in (
        ("longitude", longitude_var),
        ("time", time_var),
        ("xco2", xco2_var),
    ):
        _require_one_dimensional(variable, name, expected_length=count)
    if quality_var is not None:
        _require_one_dimensional(quality_var, "xco2_quality_flag", expected_length=count)
    if observation_id_var is not None:
        id_ndim = _variable_ndim(observation_id_var)
        if id_ndim not in (None, 1, 2):
            raise ValueError("Unsupported carbon dataset shape for observation ID variable")
        if _variable_length(observation_id_var) != count:
            raise ValueError("Unsupported carbon dataset shape: observation ID length does not match observations")
    if (footprint_lat_var is None) != (footprint_lon_var is None):
        raise ValueError("Unsupported carbon dataset footprint: both vertex latitude and longitude are required")

    _validate_time_variable(time_var)
    unit_multiplier = _xco2_unit_multiplier(xco2_var)
    footprint_axis = None
    if footprint_lat_var is not None and footprint_lon_var is not None:
        footprint_axis = _footprint_vertex_axis(
            footprint_lon_var,
            footprint_lat_var,
            count,
            label="carbon",
        )

    end_index = min(stop_index, count)
    if start_index >= end_index:
        return []
    selection = slice(start_index, end_index)
    latitudes = latitude_var[selection]
    longitudes = longitude_var[selection]
    times = time_var[selection]
    xco2_values = xco2_var[selection]
    quality_flags = quality_var[selection] if quality_var is not None else None

    id_texts: list[str] | None = None
    duplicate_ids = False
    if observation_id_var is not None:
        try:
            raw_ids = observation_id_var[:]
            raw_id_length = len(raw_ids)
        except Exception:
            raw_ids = None
            raw_id_length = 0
        if raw_ids is not None:
            id_texts = _decode_id_texts_from_values(raw_ids, raw_id_length)
            duplicate_ids = _observation_id_texts_duplicates(id_texts)

    lat_decoded = _numeric_slice(
        latitudes,
        _numeric_variable_spec(latitude_var),
        minimum=-90.0,
        maximum=90.0,
    )
    lon_decoded = _numeric_slice(
        longitudes,
        _numeric_variable_spec(longitude_var),
        minimum=-180.0,
        maximum=180.0,
    )
    xco2_decoded = _numeric_slice(xco2_values, _numeric_variable_spec(xco2_var))
    time_isos, _ = _decode_time_values(times, time_var, spec=_time_variable_spec(time_var))
    quality_flags_decoded = (
        _quality_flag_slice(quality_flags, _quality_flag_spec(quality_var))
        if quality_flags is not None and quality_var is not None
        else None
    )
    footprint_decoded = None
    if footprint_axis is not None and footprint_lon_var is not None and footprint_lat_var is not None:
        footprint_decoded = _decode_footprint_slice(
            footprint_lon_var,
            footprint_lat_var,
            start_index,
            end_index,
            footprint_axis,
            _numeric_variable_spec(footprint_lon_var),
            _numeric_variable_spec(footprint_lat_var),
        )

    observations: list[CarbonSatelliteObservation] = []
    source_token = _source_identity_token(source_uri)
    for offset in range(end_index - start_index):
        source_index = start_index + offset
        lat = _numeric_value(lat_decoded, offset)
        lon = _numeric_value(lon_decoded, offset)
        xco2 = _numeric_value(xco2_decoded, offset)
        if lat is None or lon is None or xco2 is None:
            continue
        xco2 *= unit_multiplier
        if not math.isfinite(xco2) or not (0.0 < xco2 <= 10_000.0):
            continue
        acq_time = time_isos[offset]
        if acq_time is None:
            continue
        quality_flag = quality_flags_decoded[offset] if quality_flags_decoded is not None else None
        if footprint_decoded is not None:
            footprint = _decoded_footprint_points(footprint_decoded, offset)
        elif footprint_axis is not None:
            footprint = _dataset_footprint_value(
                footprint_lon_var,
                footprint_lat_var,
                source_index,
                axis=footprint_axis,
            )
        else:
            footprint = None
        if observation_id_var is None:
            observation_id = f"{source_token}-{source_index:08d}"
        elif id_texts is not None and source_index < len(id_texts):
            observation_id = _formatted_observation_id(
                id_texts[source_index],
                source_index,
                source_token=source_token,
                duplicate_ids=duplicate_ids,
            )
        else:
            observation_id = _dataset_observation_id(
                observation_id_var,
                offset,
                start_index,
                source_ref=source_uri,
                duplicate_ids=duplicate_ids,
            )
        observations.append(
            CarbonSatelliteObservation(
                satellite=satellite,
                observation_id=observation_id,
                acq_time=acq_time,
                lon=lon,
                lat=lat,
                xco2=xco2,
                quality_flag=quality_flag,
                footprint=footprint,
                source_uri=source_uri,
                source_index=source_index,
                metadata={
                    "source_format": path.suffix.lower().lstrip("."),
                    "schema_kind": "generic_xco2_netcdf",
                },
            )
        )
    return observations


def _sif_date_text(path: Path) -> str:
    # OCO-2 SIF Lite names carry the acquisition date as YYMMDD and later an
    # upload timestamp, e.g. oco2_LtSIF_190319_B10206r_200729235724s.nc4.
    oco2_match = re.search(r"(?:LtSIF|SIF_L2)[_-](\d{2})(\d{2})(\d{2})(?=[_-])", path.name, re.IGNORECASE)
    if oco2_match:
        date_text = "20" + "".join(oco2_match.groups())
        datetime.strptime(date_text, "%Y%m%d")
        return date_text
    matches = re.findall(r"(?<!\d)(20\d{6})(?!\d)", path.name)
    if not matches:
        raise ValueError(f"SIF filename does not contain an acquisition date: {path.name}")
    # MinIO object names may carry an upload timestamp before the product's
    # acquisition date, so the final date token is the product date.
    date_text = matches[-1]
    datetime.strptime(date_text, "%Y%m%d")
    return date_text


def _sif_footprint(
    footprint_lon_var: Any,
    footprint_lat_var: Any,
    offset: int,
) -> list[list[float]] | None:
    if footprint_lon_var is None or footprint_lat_var is None:
        return None
    count = _variable_length(footprint_lat_var)
    shape = tuple(getattr(footprint_lon_var, "shape", ()) or ())
    if len(shape) != 2 or shape != tuple(getattr(footprint_lat_var, "shape", ()) or ()):
        raise ValueError("TanSat SIF L2 footprint variables must have matching two-dimensional shapes")
    if shape[0] == 4 and shape[1] == count:
        axis = 0
    elif shape[1] == 4 and shape[0] == count:
        axis = 1
    else:
        raise ValueError("TanSat SIF L2 footprint variables must have one dimension of size 4")
    return _dataset_footprint_value(footprint_lon_var, footprint_lat_var, offset, axis=axis)


def _sif_unit(var: Any) -> str:
    units = _variable_units(var)
    if not units:
        return _SIF_DEFAULT_UNIT
    compact = _normalized_unit_text(units).replace(" ", "")
    accepted = {
        "mw/m^2/sr/nm",
        "mw/m2/sr/nm",
        "mw/(m^2*sr*nm)",
        "mw/(m^2srnm)",
        "mwm-2sr-1nm-1",
        "mwm^-2sr^-1nm^-1",
        # 1 W / (m^2 sr um) == 1 mW / (m^2 sr nm) numerically.
        "w/m^2/sr/um",
        "w/m2/sr/um",
        "w/(m^2*sr*um)",
        "wm-2sr-1um-1",
    }
    if compact in accepted:
        return units.strip()
    raise ValueError(f"Unsupported SIF units: {units!r}")


def _sif_measurement_variables(ds: Any) -> list[tuple[str, Any]]:
    found: list[tuple[int, str, Any]] = []
    for name, variable in ds.variables.items():
        match = _SIF_VARIABLE_RE.fullmatch(str(name))
        if match:
            found.append((int(match.group(1)), str(name), variable))
    if not found:
        raise ValueError("TanSat SIF L2 file is missing SIF wavelength variables (e.g. SIF_758nm)")
    found.sort(key=lambda item: (item[0], item[1]))
    return [(name, variable) for _, name, variable in found]


def _sif_time_with_metadata(value: Any, date_text: str, time_var: Any) -> tuple[str, str, str]:
    base = datetime.strptime(date_text, "%Y%m%d").replace(tzinfo=UTC)
    fallback = base.isoformat().replace("+00:00", "Z")
    units = _variable_units(time_var)
    if units and " since " in f" {units.casefold()} ":
        try:
            iso = _dataset_time_iso(value, time_var)
            parsed = _parse_time(iso)
            if abs(parsed - base) <= timedelta(days=2):
                return iso, "second", "time_variable"
        except ValueError:
            pass
    return fallback, "date", "filename_date"


def _sif_time_iso(value: Any, date_text: str, time_var: Any = None) -> str:
    return _sif_time_with_metadata(value, date_text, time_var)[0]


def _sif_source_format(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix in {".h5", ".hdf", ".hdf5"}:
        return "hdf5"
    if suffix == ".sif":
        return "sif"
    return "netcdf"


def _load_sif_observation_slice(
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    if start_index < 0 or stop_index < start_index:
        raise ValueError("invalid SIF observation slice range")
    with NETCDF_READ_LOCK:
        return _load_sif_observation_slice_locked(
            path,
            start_index,
            stop_index,
            source_uri=source_uri,
        )


def _sif_variable_list(ds: Any, pattern: re.Pattern[str]) -> list[tuple[str, Any]]:
    found = [
        (str(name), variable)
        for name, variable in ds.variables.items()
        if pattern.fullmatch(str(name))
    ]
    found.sort(key=lambda item: item[0])
    return found


def _is_oco2_sif_dataset(ds: Any) -> bool:
    variables = getattr(ds, "variables", {})
    if "Latitude" not in variables or "Longitude" not in variables:
        return False
    if not any(_OCO2_SIF_MEASUREMENT_RE.fullmatch(str(name)) for name in variables):
        return False
    return any(
        name in variables
        for name in ("Delta_Time", "Latitude_Corners", "Longitude_Corners", "Quality_Flag")
    )


def _load_oco2_sif_slice_locked(
    ds: Any,
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    latitude_var = _dataset_variable(ds, "Latitude")
    longitude_var = _dataset_variable(ds, "Longitude")
    time_var = _dataset_variable(ds, "Delta_Time", "Time", "time")
    if latitude_var is None or longitude_var is None or time_var is None:
        raise ValueError("OCO-2 SIF Lite file is missing Latitude/Longitude/time variables")
    measurement_vars = _sif_variable_list(ds, _OCO2_SIF_MEASUREMENT_RE)
    if not measurement_vars:
        raise ValueError("OCO-2 SIF Lite file is missing SIF measurement variables")
    uncertainty_vars = _sif_variable_list(ds, _OCO2_SIF_UNCERTAINTY_RE)
    quality_var = _dataset_variable(ds, "Quality_Flag", "quality_flag")
    footprint_lat_var = _dataset_variable(ds, "Latitude_Corners")
    footprint_lon_var = _dataset_variable(ds, "Longitude_Corners")
    if (footprint_lat_var is None) != (footprint_lon_var is None):
        raise ValueError("OCO-2 SIF Lite file must provide both Latitude_Corners and Longitude_Corners")

    count = _require_one_dimensional(latitude_var, "Latitude")
    _require_one_dimensional(longitude_var, "Longitude", expected_length=count)
    _require_one_dimensional(time_var, "Delta_Time", expected_length=count)
    for name, variable in (*measurement_vars, *uncertainty_vars):
        _require_one_dimensional(variable, name, expected_length=count)
    if quality_var is not None:
        _require_one_dimensional(quality_var, "Quality_Flag", expected_length=count)
    _validate_time_variable(time_var)
    units_map = {name: _sif_unit(variable) for name, variable in measurement_vars}
    uncertainty_units = {name: _sif_unit(variable) for name, variable in uncertainty_vars}
    footprint_axis = None
    if footprint_lon_var is not None and footprint_lat_var is not None:
        footprint_axis = _footprint_vertex_axis(
            footprint_lon_var,
            footprint_lat_var,
            count,
            label="OCO-2 SIF Lite",
        )

    end_index = min(stop_index, count)
    if start_index >= end_index:
        return []
    date_text = _sif_date_text(path)
    selection = slice(start_index, end_index)
    latitudes = latitude_var[selection]
    longitudes = longitude_var[selection]
    times = time_var[selection]
    measurements = {name: variable[selection] for name, variable in measurement_vars}
    uncertainties = {name: variable[selection] for name, variable in uncertainty_vars}
    qualities = quality_var[selection] if quality_var is not None else None
    source_ref = source_uri or str(path)
    source_token = _source_identity_token(source_ref)
    source_format = _sif_source_format(path)
    satellite = _satellite_from_text(path.name) or "OCO2"
    lat_decoded = _numeric_slice(
        latitudes,
        _numeric_variable_spec(latitude_var),
        minimum=-90.0,
        maximum=90.0,
    )
    lon_decoded = _numeric_slice(
        longitudes,
        _numeric_variable_spec(longitude_var),
        minimum=-180.0,
        maximum=180.0,
    )
    measurement_decoded = {
        name: _numeric_slice(
            measurements[name],
            _numeric_variable_spec(variable),
            minimum=-10_000.0,
            maximum=10_000.0,
        )
        for name, variable in measurement_vars
    }
    uncertainty_decoded = {
        name: _numeric_slice(
            uncertainties[name],
            _numeric_variable_spec(variable),
            minimum=-10_000.0,
            maximum=10_000.0,
        )
        for name, variable in uncertainty_vars
    }
    quality_decoded = (
        _quality_flag_slice(qualities, _quality_flag_spec(quality_var))
        if qualities is not None and quality_var is not None
        else None
    )
    time_results = _sif_time_results(
        times,
        time_var,
        date_text,
        spec=_time_variable_spec(time_var),
    )
    footprint_decoded = (
        _decode_footprint_slice(
            footprint_lon_var,
            footprint_lat_var,
            start_index,
            end_index,
            footprint_axis,
            _numeric_variable_spec(footprint_lon_var),
            _numeric_variable_spec(footprint_lat_var),
        )
        if footprint_axis is not None and footprint_lon_var is not None and footprint_lat_var is not None
        else None
    )
    measurement_priority = sorted((name for name, _variable in measurement_vars), key=_measurement_sort_key)
    observations: list[CarbonSatelliteObservation] = []
    for offset in range(end_index - start_index):
        source_index = start_index + offset
        lat = _numeric_value(lat_decoded, offset)
        lon = _numeric_value(lon_decoded, offset)
        if lat is None or lon is None:
            continue
        measurement_values: dict[str, float] = {}
        for name, decoded in measurement_decoded.items():
            value = _numeric_value(decoded, offset)
            if value is not None:
                measurement_values[name] = value
        if not measurement_values:
            continue
        uncertainty_values: dict[str, float] = {}
        for name, decoded in uncertainty_decoded.items():
            value = _numeric_value(decoded, offset)
            if value is not None:
                uncertainty_values[name] = value
        quality_flag = quality_decoded[offset] if quality_decoded is not None else None
        acq_time, time_precision, time_source = time_results[offset]
        metadata: dict[str, Any] = {
            "source_format": source_format,
            "schema_kind": "oco2_sif_l2",
            "measurement_values": measurement_values,
            "measurement_units": units_map,
            "acq_time_precision": time_precision,
            "acq_time_source": time_source,
        }
        if uncertainty_values:
            metadata["measurement_uncertainties"] = uncertainty_values
            metadata["uncertainty_units"] = uncertainty_units
        if footprint_decoded is not None:
            footprint = _decoded_footprint_points(footprint_decoded, offset)
        elif footprint_axis is not None:
            footprint = _dataset_footprint_value(
                footprint_lon_var,
                footprint_lat_var,
                source_index,
                axis=footprint_axis,
            )
        else:
            footprint = None
        default_name = next(name for name in measurement_priority if name in measurement_values)
        observations.append(
            CarbonSatelliteObservation(
                satellite=satellite,
                observation_id=f"{date_text}-{source_token}-{source_index:08d}",
                acq_time=acq_time,
                lon=lon,
                lat=lat,
                xco2=measurement_values[default_name],
                quality_flag=quality_flag,
                footprint=footprint,
                source_uri=source_ref,
                source_index=source_index,
                metadata=metadata,
            )
        )
    return observations


def _is_tropomi_sif_dataset(ds: Any) -> bool:
    groups = getattr(ds, "groups", None)
    if not groups or "PRODUCT" not in groups:
        return False
    product = groups["PRODUCT"]
    variables = getattr(product, "variables", {})
    if "latitude" not in variables or "longitude" not in variables:
        return False
    return any(_TROPOMI_SIF_MEASUREMENT_RE.fullmatch(str(name)) for name in variables)


def _iter_group_variables(group: Any, prefix: str = ""):
    variables = getattr(group, "variables", {})
    for name, variable in variables.items():
        yield prefix + str(name), str(name), variable
    sub_groups = getattr(group, "groups", {}) or {}
    for group_name, sub_group in sub_groups.items():
        yield from _iter_group_variables(sub_group, prefix + str(group_name) + "/")


def _tropomi_grid_shape(product: Any) -> tuple[int, int, int]:
    latitude = product.variables.get("latitude")
    longitude = product.variables.get("longitude")
    if latitude is None or longitude is None:
        raise ValueError("TROPOMI TROPOSIF PRODUCT group is missing latitude/longitude")
    shape = tuple(getattr(latitude, "shape", ()) or ())
    longitude_shape = tuple(getattr(longitude, "shape", ()) or ())
    if len(shape) != 3 or shape != longitude_shape or shape[0] != 1 or shape[1] <= 0 or shape[2] <= 0:
        raise ValueError(f"Unsupported TROPOMI SIF shape: latitude={shape}, longitude={longitude_shape}")
    return shape


def _tropomi_pixel_count(ds: Any) -> int:
    shape = _tropomi_grid_shape(ds.groups["PRODUCT"])
    return shape[1] * shape[2]


def _tropomi_valid_pixel_mask(ds: Any, start_index: int, stop_index: int) -> Any:
    import numpy as np

    product = ds.groups["PRODUCT"]
    shape = _tropomi_grid_shape(product)
    latitude = _tropomi_pixel_slice(product.variables["latitude"], start_index, stop_index, shape)
    longitude = _tropomi_pixel_slice(product.variables["longitude"], start_index, stop_index, shape)
    lat = np.ma.filled(np.ma.asarray(latitude, dtype=float), np.nan)
    lon = np.ma.filled(np.ma.asarray(longitude, dtype=float), np.nan)
    valid = np.isfinite(lat) & np.isfinite(lon) & (lat >= -90.0) & (lat <= 90.0) & (lon >= -180.0) & (lon <= 180.0)
    any_measurement = np.zeros(valid.shape, dtype=bool)
    for name, variable in product.variables.items():
        if not _TROPOMI_SIF_MEASUREMENT_RE.fullmatch(str(name)):
            continue
        values = _tropomi_pixel_slice(variable, start_index, stop_index, shape)
        array = np.ma.filled(np.ma.asarray(values, dtype=float), np.nan)
        any_measurement |= np.isfinite(array) & (array > -10_000.0) & (array < 10_000.0)
    return valid & any_measurement


def _find_tropomi_next_valid_pixel(ds: Any, start_index: int, stop_index: int) -> int | None:
    total = _tropomi_pixel_count(ds)
    cursor = max(0, start_index)
    end_limit = min(stop_index, total)
    chunk_size = 65_536
    while cursor < end_limit:
        chunk_end = min(cursor + chunk_size, end_limit)
        mask = _tropomi_valid_pixel_mask(ds, cursor, chunk_end)
        valid_offsets = mask.nonzero()[0]
        if len(valid_offsets):
            return cursor + int(valid_offsets[0])
        cursor = chunk_end
    return None


def _tropomi_pixel_slice(var: Any, start_index: int, stop_index: int, shape: tuple[int, int, int]) -> Any:
    if tuple(getattr(var, "shape", ()) or ()) != shape:
        raise ValueError(
            f"Unsupported TROPOMI SIF shape for {getattr(var, 'name', 'variable')}: "
            f"{getattr(var, 'shape', ())} does not match grid {shape}"
        )
    if start_index >= stop_index:
        return []
    columns = shape[2]
    total = shape[1] * shape[2]
    end_index = min(stop_index, total)
    row_start = start_index // columns
    row_stop = (end_index - 1) // columns + 1
    chunk = var[0, row_start:row_stop, :]
    flattened = chunk.reshape(-1)
    offset = start_index - row_start * columns
    return flattened[offset : offset + (end_index - start_index)]


def _tropomi_scanline_slice(var: Any, first_scanline: int, last_scanline: int) -> Any:
    shape = tuple(getattr(var, "shape", ()) or ())
    if len(shape) != 2 or shape[0] != 1 or last_scanline > shape[1]:
        raise ValueError(f"Unsupported TROPOMI SIF time shape: {shape}")
    return var[0, first_scanline:last_scanline]


def _time_units_origin(time_var: Any) -> datetime:
    units = _variable_units(time_var)
    if not units or " since " not in f" {units.casefold()} ":
        raise ValueError(f"Unsupported time units: {units!r}")
    from netCDF4 import num2date  # type: ignore

    origin = num2date(
        0,
        units=units,
        calendar=_dataset_time_calendar(time_var),
        only_use_cftime_datetimes=False,
    )
    if hasattr(origin, "to_pydatetime"):
        origin = origin.to_pydatetime()
    if origin.tzinfo is None:
        origin = origin.replace(tzinfo=UTC)
    return origin.astimezone(UTC)


def _load_tropomi_sif_slice_locked(
    ds: Any,
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    product = ds.groups["PRODUCT"]
    shape = _tropomi_grid_shape(product)
    scanlines, ground_pixels = shape[1], shape[2]
    total = scanlines * ground_pixels
    end_index = min(stop_index, total)
    if start_index >= end_index:
        return []
    latitude_var = product.variables["latitude"]
    longitude_var = product.variables["longitude"]
    measurement_vars = sorted(
        (
            (str(name), variable)
            for name, variable in product.variables.items()
            if _TROPOMI_SIF_MEASUREMENT_RE.fullmatch(str(name))
        ),
        key=lambda item: item[0],
    )
    if not measurement_vars:
        raise ValueError("TROPOMI TROPOSIF PRODUCT group is missing SIF measurement variables")
    error_vars = sorted(
        (
            (str(name), variable)
            for name, variable in product.variables.items()
            if _TROPOMI_SIF_ERROR_RE.fullmatch(str(name))
        ),
        key=lambda item: item[0],
    )
    qa_vars: list[tuple[str, Any]] = []
    for _full_name, name, variable in _iter_group_variables(product):
        if _TROPOMI_QA_RE.fullmatch(name):
            qa_vars.append((name, variable))
    qa_vars.sort(key=lambda item: item[0])
    time_var = product.variables.get("time")
    delta_time_var = product.variables.get("delta_time")
    if time_var is None or delta_time_var is None:
        raise ValueError("TROPOMI TROPOSIF PRODUCT group is missing time/delta_time variables")
    time_shape = tuple(getattr(time_var, "shape", ()) or ())
    delta_shape = tuple(getattr(delta_time_var, "shape", ()) or ())
    if time_shape != (1,):
        raise ValueError(f"Unsupported TROPOMI SIF time shape: {time_shape}")
    if len(delta_shape) != 2 or delta_shape != (1, scanlines):
        raise ValueError(f"Unsupported TROPOMI SIF delta_time shape: {delta_shape}")
    _validate_time_variable(time_var)
    _validate_time_variable(delta_time_var)

    for name, variable in (("latitude", latitude_var), ("longitude", longitude_var)):
        if tuple(getattr(variable, "shape", ()) or ()) != shape:
            raise ValueError(f"Unsupported TROPOMI SIF shape for {name}: {getattr(variable, 'shape', ())}")
    for name, variable in (*measurement_vars, *error_vars, *qa_vars):
        if tuple(getattr(variable, "shape", ()) or ()) != shape:
            raise ValueError(f"Unsupported TROPOMI SIF shape for {name}: {getattr(variable, 'shape', ())}")
    units_map = {name: _sif_unit(variable) for name, variable in measurement_vars}
    error_units_map = {name: _sif_unit(variable) for name, variable in error_vars}

    date_text = _sif_date_text(path)
    base = datetime.strptime(date_text, "%Y%m%d").replace(tzinfo=UTC)
    fallback_time = base.isoformat().replace("+00:00", "Z")
    reference_time: datetime | None = None
    delta_origin: datetime | None = None
    try:
        reference_time = _parse_time(_dataset_time_iso(time_var[0], time_var))
        delta_origin = _time_units_origin(delta_time_var)
    except ValueError:
        reference_time = None
        delta_origin = None

    row_start = start_index // ground_pixels
    row_stop = (end_index - 1) // ground_pixels + 1
    delta_times = _tropomi_scanline_slice(delta_time_var, row_start, row_stop)
    fallback_time_result = (fallback_time, "date", "filename_date")
    scanline_time_results: list[tuple[str, str, str]] = [fallback_time_result] * (row_stop - row_start)
    if reference_time is not None and delta_origin is not None:
        delta_isos, delta_dts = _decode_time_values(
            delta_times,
            delta_time_var,
            spec=_time_variable_spec(delta_time_var),
        )
        for scanline_offset, (delta_iso, delta_dt) in enumerate(zip(delta_isos, delta_dts)):
            if delta_iso is None or delta_dt is None:
                continue
            actual = reference_time + (delta_dt - delta_origin)
            if abs(actual - base) <= timedelta(days=2):
                scanline_time_results[scanline_offset] = (
                    actual.isoformat().replace("+00:00", "Z"),
                    "second",
                    "delta_time_reference_time",
                )

    latitudes = _tropomi_pixel_slice(latitude_var, start_index, end_index, shape)
    longitudes = _tropomi_pixel_slice(longitude_var, start_index, end_index, shape)
    measurement_slices = {
        name: _tropomi_pixel_slice(variable, start_index, end_index, shape)
        for name, variable in measurement_vars
    }
    error_slices = {
        name: _tropomi_pixel_slice(variable, start_index, end_index, shape)
        for name, variable in error_vars
    }
    qa_slices = {
        name: _tropomi_pixel_slice(variable, start_index, end_index, shape)
        for name, variable in qa_vars
    }
    qa_by_wavelength: dict[str, str] = {}
    for name, variable in qa_vars:
        match = _TROPOMI_QA_RE.fullmatch(name)
        if match:
            qa_by_wavelength[match.group(1)] = name
    measurement_qa_name: dict[str, str | None] = {}
    for name, _variable in measurement_vars:
        wavelength_match = re.search(r"(\d+)", name)
        measurement_qa_name[name] = (
            qa_by_wavelength.get(wavelength_match.group(1)) if wavelength_match is not None else None
        )

    lat_decoded = _numeric_slice(
        latitudes,
        _numeric_variable_spec(latitude_var),
        minimum=-90.0,
        maximum=90.0,
    )
    lon_decoded = _numeric_slice(
        longitudes,
        _numeric_variable_spec(longitude_var),
        minimum=-180.0,
        maximum=180.0,
    )
    measurement_decoded = {
        name: _numeric_slice(
            measurement_slices[name],
            _numeric_variable_spec(variable),
            minimum=-10_000.0,
            maximum=10_000.0,
        )
        for name, variable in measurement_vars
    }
    error_decoded = {
        name: _numeric_slice(
            error_slices[name],
            _numeric_variable_spec(variable),
            minimum=-10_000.0,
            maximum=10_000.0,
        )
        for name, variable in error_vars
    }
    qa_decoded = {
        name: _quality_flag_slice(qa_slices[name], _quality_flag_spec(variable))
        for name, variable in qa_vars
    }
    measurement_priority = sorted((name for name, _variable in measurement_vars), key=_measurement_sort_key)

    source_ref = source_uri or str(path)
    source_token = _source_identity_token(source_ref)
    source_format = _sif_source_format(path)
    observations: list[CarbonSatelliteObservation] = []
    for local_index in range(end_index - start_index):
        source_index = start_index + local_index
        lat = _numeric_value(lat_decoded, local_index)
        lon = _numeric_value(lon_decoded, local_index)
        if lat is None or lon is None:
            continue
        measurement_values: dict[str, float] = {}
        for name, _variable in measurement_vars:
            value = _numeric_value(measurement_decoded[name], local_index)
            if value is not None:
                measurement_values[name] = value
        if not measurement_values:
            continue
        uncertainty_values: dict[str, float] = {}
        for name, _variable in error_vars:
            value = _numeric_value(error_decoded[name], local_index)
            if value is not None:
                uncertainty_values[name] = value
        measurement_quality: dict[str, str] = {}
        for measurement_name in measurement_values:
            qa_name = measurement_qa_name.get(measurement_name)
            if qa_name is None:
                continue
            qa_value = qa_decoded[qa_name][local_index]
            if qa_value is not None:
                measurement_quality[measurement_name] = qa_value
        default_name = next(name for name in measurement_priority if name in measurement_values)
        acq_time, time_precision, time_source = scanline_time_results[
            source_index // ground_pixels - row_start
        ]
        metadata: dict[str, Any] = {
            "source_format": source_format,
            "schema_kind": "tropomi_sif_l2",
            "measurement_values": measurement_values,
            "measurement_units": units_map,
            "acq_time_precision": time_precision,
            "acq_time_source": time_source,
        }
        if uncertainty_values:
            metadata["measurement_uncertainties"] = uncertainty_values
            metadata["uncertainty_units"] = error_units_map
        if measurement_quality:
            metadata["measurement_quality"] = measurement_quality
        observations.append(
            CarbonSatelliteObservation(
                satellite="TROPOMI",
                observation_id=f"{date_text}-{source_token}-{source_index:08d}",
                acq_time=acq_time,
                lon=lon,
                lat=lat,
                xco2=measurement_values[default_name],
                quality_flag=measurement_quality.get(default_name),
                footprint=None,
                source_uri=source_ref,
                source_index=source_index,
                metadata=metadata,
            )
        )
    return observations


def _load_tansat_sif_slice_locked(
    ds: Any,
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    latitude_var = _dataset_variable(ds, "Latitude")
    longitude_var = _dataset_variable(ds, "Longitude")
    time_var = _dataset_variable(ds, "Time")
    footprint_lat_var = _dataset_variable(ds, "LatVertex")
    footprint_lon_var = _dataset_variable(ds, "LongVertex")
    required = {
        "Latitude": latitude_var,
        "Longitude": longitude_var,
        "Time": time_var,
        "LatVertex": footprint_lat_var,
        "LongVertex": footprint_lon_var,
    }
    missing = sorted(name for name, variable in required.items() if variable is None)
    if missing:
        raise ValueError("TanSat SIF L2 file is missing variables: " + ", ".join(missing))
    measurement_vars = _sif_measurement_variables(ds)
    units_map = {name: _sif_unit(variable) for name, variable in measurement_vars}
    count = _require_one_dimensional(latitude_var, "Latitude")
    _require_one_dimensional(longitude_var, "Longitude", expected_length=count)
    _require_one_dimensional(time_var, "Time", expected_length=count)
    for name, variable in measurement_vars:
        _require_one_dimensional(variable, name, expected_length=count)
    footprint_axis = _footprint_vertex_axis(
        footprint_lon_var,
        footprint_lat_var,
        count,
        label="TanSat SIF",
    )

    end_index = min(stop_index, count)
    if start_index >= end_index:
        return []
    date_text = _sif_date_text(path)
    selection = slice(start_index, end_index)
    latitudes = latitude_var[selection]
    longitudes = longitude_var[selection]
    times = time_var[selection]
    measurements = {name: variable[selection] for name, variable in measurement_vars}
    source_ref = source_uri or str(path)
    source_token = _source_identity_token(source_ref)
    source_format = _sif_source_format(path)
    lat_decoded = _numeric_slice(
        latitudes,
        _numeric_variable_spec(latitude_var),
        minimum=-90.0,
        maximum=90.0,
    )
    lon_decoded = _numeric_slice(
        longitudes,
        _numeric_variable_spec(longitude_var),
        minimum=-180.0,
        maximum=180.0,
    )
    measurement_decoded = {
        name: _numeric_slice(
            measurements[name],
            _numeric_variable_spec(variable),
            minimum=-10_000.0,
            maximum=10_000.0,
        )
        for name, variable in measurement_vars
    }
    time_results = _sif_time_results(
        times,
        time_var,
        date_text,
        spec=_time_variable_spec(time_var),
    )
    footprint_decoded = (
        _decode_footprint_slice(
            footprint_lon_var,
            footprint_lat_var,
            start_index,
            end_index,
            footprint_axis,
            _numeric_variable_spec(footprint_lon_var),
            _numeric_variable_spec(footprint_lat_var),
        )
        if footprint_axis is not None
        else None
    )
    measurement_priority = sorted((name for name, _variable in measurement_vars), key=_measurement_sort_key)
    observations: list[CarbonSatelliteObservation] = []
    for offset in range(end_index - start_index):
        lat = _numeric_value(lat_decoded, offset)
        lon = _numeric_value(lon_decoded, offset)
        if lat is None or lon is None:
            continue
        measurement_values: dict[str, float] = {}
        for name, _variable in measurement_vars:
            value = _numeric_value(measurement_decoded[name], offset)
            if value is not None:
                measurement_values[name] = value
        if not measurement_values:
            continue
        source_index = start_index + offset
        acq_time, time_precision, time_source = time_results[offset]
        if footprint_decoded is not None:
            footprint = _decoded_footprint_points(footprint_decoded, offset)
        else:
            footprint = _dataset_footprint_value(
                footprint_lon_var,
                footprint_lat_var,
                source_index,
                axis=footprint_axis,
            )
        default_name = next(name for name in measurement_priority if name in measurement_values)
        observations.append(
            CarbonSatelliteObservation(
                satellite="TanSat",
                observation_id=f"{date_text}-{source_token}-{source_index:08d}",
                acq_time=acq_time,
                lon=lon,
                lat=lat,
                xco2=measurement_values[default_name],
                quality_flag=None,
                footprint=footprint,
                source_uri=source_ref,
                source_index=source_index,
                metadata={
                    "source_format": source_format,
                    "schema_kind": "tansat_sif_l2",
                    "measurement_values": measurement_values,
                    "measurement_units": units_map,
                    "acq_time_precision": time_precision,
                    "acq_time_source": time_source,
                },
            )
        )
    return observations


def _load_sif_open_slice(
    ds: Any,
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    if _is_tropomi_sif_dataset(ds):
        return _load_tropomi_sif_slice_locked(
            ds,
            path,
            start_index,
            stop_index,
            source_uri=source_uri,
        )
    if _is_oco2_sif_dataset(ds):
        return _load_oco2_sif_slice_locked(
            ds,
            path,
            start_index,
            stop_index,
            source_uri=source_uri,
        )
    return _load_tansat_sif_slice_locked(
        ds,
        path,
        start_index,
        stop_index,
        source_uri=source_uri,
    )


def _load_sif_observation_slice_locked(
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    Dataset = _netcdf4_dataset_class()
    if Dataset is None:
        raise RuntimeError("Reading SIF NetCDF4 files requires Python netCDF4")
    with Dataset(path, "r") as ds:
        return _load_sif_open_slice(
            ds,
            path,
            start_index,
            stop_index,
            source_uri=source_uri,
        )


def _load_sif_observations_from_file(
    path: Path,
    max_observations: int | None = None,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    with NETCDF_READ_LOCK:
        Dataset = _netcdf4_dataset_class()
        if Dataset is None:
            raise RuntimeError("Reading SIF NetCDF4 files requires Python netCDF4")
        with Dataset(path, "r") as ds:
            if _is_tropomi_sif_dataset(ds):
                total = _tropomi_pixel_count(ds)
                if max_observations is None:
                    return _load_tropomi_sif_slice_locked(
                        ds,
                        path,
                        0,
                        total,
                        source_uri=source_uri,
                    )
                results: list[CarbonSatelliteObservation] = []
                cursor = 0
                while cursor < total and len(results) < max_observations:
                    first_valid = _find_tropomi_next_valid_pixel(ds, cursor, total)
                    if first_valid is None:
                        break
                    window = max(2048, max_observations * 4 + 64)
                    window_end = min(first_valid + window, total)
                    part = _load_tropomi_sif_slice_locked(
                        ds,
                        path,
                        first_valid,
                        window_end,
                        source_uri=source_uri,
                    )
                    results.extend(part[: max_observations - len(results)])
                    cursor = window_end
                return results
            count = _dataset_observation_count(ds)
            limit = count if max_observations is None else min(max_observations, count)
            return _load_sif_open_slice(
                ds,
                path,
                0,
                limit,
                source_uri=source_uri,
            )


def _load_oco2_lite_with_netcdf4(
    path: Path,
    max_observations: int | None,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation] | None:
    Dataset = _netcdf4_dataset_class()
    if Dataset is None:
        return None
    source_ref = source_uri or str(path)
    with NETCDF_READ_LOCK:
        with Dataset(path, "r") as ds:
            count = _dataset_observation_count(ds)
            limit = count if max_observations is None else min(max_observations, count)
            if _dataset_has_oco2_lite_schema(ds):
                return _build_oco2_lite_observations(
                    ds=ds,
                    path=path,
                    source_uri=source_ref,
                    start_index=0,
                    stop_index=limit,
                )
            return _build_generic_xco2_observations(
                ds=ds,
                path=path,
                source_uri=source_ref,
                start_index=0,
                stop_index=limit,
            )


def carbon_observation_count(path: Path, *, product_type: str) -> int | None:
    normalize_carbon_product_type(product_type)
    suffix = path.suffix.lower()
    if suffix not in {".nc", ".nc4", ".h5", ".hdf", ".hdf5", ".sif"}:
        return None
    if not get_carbon_product_adapter(product_type).supports_file(path):
        return None
    Dataset = _netcdf4_dataset_class()
    if Dataset is None:
        return None
    with NETCDF_READ_LOCK:
        with Dataset(path, "r") as ds:
            if _is_tropomi_sif_dataset(ds):
                return _tropomi_pixel_count(ds)
            return _dataset_observation_count(ds)


def _load_oco2_lite_observation_slice(
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    if start_index < 0 or stop_index < start_index:
        raise ValueError("invalid OCO-2 observation slice range")
    with NETCDF_READ_LOCK:
        return _load_oco2_lite_observation_slice_locked(
            path,
            start_index,
            stop_index,
            source_uri=source_uri,
        )


def _load_oco2_lite_observation_slice_locked(
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    Dataset = _netcdf4_dataset_class()
    if Dataset is None:
        raise RuntimeError("Reading carbon netCDF/HDF slices on Ray workers requires Python netCDF4")
    source_ref = source_uri or str(path)
    with Dataset(path, "r") as ds:
        end_index = min(stop_index, _dataset_observation_count(ds))
        if start_index >= end_index:
            return []
        if _dataset_has_oco2_lite_schema(ds):
            return _build_oco2_lite_observations(
                ds=ds,
                path=path,
                source_uri=source_ref,
                start_index=start_index,
                stop_index=end_index,
            )
        return _build_generic_xco2_observations(
            ds=ds,
            path=path,
            source_uri=source_ref,
            start_index=start_index,
            stop_index=end_index,
        )


def _validate_product_observations(
    observations: list[CarbonSatelliteObservation],
    product_type: str,
) -> None:
    if product_type == "tansat":
        unsupported = sorted(
            {
                observation.satellite
                for observation in observations
                if _normalize_satellite_name(observation.satellite).casefold() != "tansat"
            }
        )
        if unsupported:
            raise ValueError(f"TanSat product requires TanSat observations, found: {', '.join(unsupported)}")
    elif product_type == "sif":
        allowed_sif_satellites = {"tansat", "oco2", "tropomi"}
        unsupported = sorted(
            {
                observation.satellite
                for observation in observations
                if _normalize_satellite_name(observation.satellite).casefold() not in allowed_sif_satellites
            }
        )
        if unsupported:
            raise ValueError(f"SIF product requires supported SIF observations, found: {', '.join(unsupported)}")


def load_carbon_observation_slice(
    path: Path,
    start_index: int,
    stop_index: int,
    *,
    product_type: str,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    normalized_product_type = normalize_carbon_product_type(product_type)
    if normalized_product_type == "sif":
        observations = _load_sif_observation_slice(path, start_index, stop_index, source_uri=source_uri)
    else:
        observations = _load_oco2_lite_observation_slice(path, start_index, stop_index, source_uri=source_uri)
    _validate_product_observations(observations, normalized_product_type)
    return observations


_NUMBER_RE = re.compile(r"[-+]?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][-+]?\d+)?")


def _h5dump_dataset_numbers(
    path: Path,
    dataset: str,
    max_rows: int | None,
    width: int = 1,
) -> list[float]:
    h5dump = shutil.which("h5dump")
    if not h5dump:
        raise RuntimeError("Reading carbon netCDF/HDF requires either Python netCDF4 or the h5dump CLI")

    command = [h5dump, "-d", f"/{dataset}"]
    if max_rows is not None:
        command.extend(["-s", "0" if width == 1 else "0,0", "-c", str(max_rows) if width == 1 else f"{max_rows},{width}"])
    command.append(str(path))

    completed = subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    numbers: list[float] = []
    in_data = False
    for line in completed.stdout.splitlines():
        stripped = line.strip()
        if stripped == "DATA {":
            in_data = True
            continue
        if in_data and stripped == "}":
            break
        if not in_data:
            continue
        payload = line.split("):", 1)[1] if "):" in line else line
        numbers.extend(float(match.group(0)) for match in _NUMBER_RE.finditer(payload))
    return numbers


def _load_oco2_lite_with_h5dump(
    path: Path,
    max_observations: int | None,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    sounding_ids = _h5dump_dataset_numbers(path, "sounding_id", max_observations)
    latitudes = _h5dump_dataset_numbers(path, "latitude", max_observations)
    longitudes = _h5dump_dataset_numbers(path, "longitude", max_observations)
    times = _h5dump_dataset_numbers(path, "time", max_observations)
    xco2_values = _h5dump_dataset_numbers(path, "xco2", max_observations)
    quality_flags = _h5dump_dataset_numbers(path, "xco2_quality_flag", max_observations)
    vertex_latitudes = _h5dump_dataset_numbers(path, "vertex_latitude", max_observations, width=4)
    vertex_longitudes = _h5dump_dataset_numbers(path, "vertex_longitude", max_observations, width=4)

    count = min(
        len(sounding_ids),
        len(latitudes),
        len(longitudes),
        len(times),
        len(xco2_values),
        len(quality_flags),
        len(vertex_latitudes) // 4,
        len(vertex_longitudes) // 4,
    )
    satellite = _satellite_from_text(path.name) or "OCO2"
    source_ref = source_uri or str(path)
    observations: list[CarbonSatelliteObservation] = []
    for idx in range(count):
        lat = latitudes[idx]
        lon = longitudes[idx]
        xco2 = xco2_values[idx]
        epoch_seconds = times[idx]
        if not (
            math.isfinite(lat)
            and -90.0 <= lat <= 90.0
            and math.isfinite(lon)
            and -180.0 <= lon <= 180.0
            and math.isfinite(xco2)
            and 0.0 < xco2 <= 10_000.0
            and math.isfinite(epoch_seconds)
            and epoch_seconds > -999000.0
        ):
            continue
        sounding_id_text = str(int(sounding_ids[idx]))
        if not sounding_id_text or sounding_id_text in {"0", "0.0"}:
            observation_id = _generated_observation_id(source_ref, idx)
        else:
            observation_id = sounding_id_text
        try:
            acq_time = _format_oco_sounding_time(sounding_id_text)
        except ValueError:
            continue
        vertex_start = idx * 4
        footprint: list[list[float]] | None = []
        for vertex_idx in range(4):
            vertex_lon = vertex_longitudes[vertex_start + vertex_idx]
            vertex_lat = vertex_latitudes[vertex_start + vertex_idx]
            if not (
                math.isfinite(vertex_lon)
                and -180.0 <= vertex_lon <= 180.0
                and math.isfinite(vertex_lat)
                and -90.0 <= vertex_lat <= 90.0
            ):
                footprint = None
                break
            footprint.append([vertex_lon, vertex_lat])
        quality_flag = None
        flag_value = quality_flags[idx]
        if math.isfinite(flag_value) and flag_value not in {127.0, -999999.0}:
            quality_flag = str(int(flag_value)) if float(flag_value).is_integer() else format(flag_value, ".15g")
        observations.append(
            CarbonSatelliteObservation(
                satellite=satellite,
                observation_id=observation_id,
                acq_time=acq_time,
                lon=lon,
                lat=lat,
                xco2=xco2,
                quality_flag=quality_flag,
                footprint=footprint,
                source_uri=source_ref,
                source_index=idx,
                metadata={"source_format": f"{satellite.casefold()}_lite_nc4"},
            )
        )
    return observations


def load_oco2_lite_observations(
    path: Path,
    max_observations: int | None = None,
    source_uri: str | None = None,
) -> list[CarbonSatelliteObservation]:
    observations = _load_oco2_lite_with_netcdf4(
        path,
        max_observations,
        source_uri=source_uri,
    )
    if observations is not None:
        return observations
    return _load_oco2_lite_with_h5dump(
        path,
        max_observations,
        source_uri=source_uri,
    )


def _iter_input_files(input_dir: Path) -> list[Path]:
    return sorted(
        path
        for path in input_dir.rglob("*")
        if path.is_file()
        and path.suffix.lower() in {".jsonl", ".csv", ".nc", ".nc4", ".h5", ".hdf", ".hdf5", ".sif"}
        and path.name not in {"carbon_observation_rows.jsonl", "index_rows.jsonl"}
    )


def _is_oco2_lite_netcdf_source(source_uri: str) -> bool:
    return Path(str(source_uri).strip()).suffix.lower() in {".nc", ".nc4", ".h5", ".hdf", ".hdf5", ".sif"}


def _resolve_oco2_lite_source_path(source_uri: str) -> Path:
    from cube_split.jobs.ray_partition_core import resolve_asset_source_path

    return Path(resolve_asset_source_path(source_uri))


def _oco2_lite_observation_count_for_source(source_uri: str) -> int | None:
    resolved = _resolve_oco2_lite_source_path(source_uri)
    product_type = "sif" if resolved.suffix.lower() == ".sif" else "xco2"
    return carbon_observation_count(resolved, product_type=product_type)


def _resolve_partition_chunk_size(requested_chunk_size: int, total_observations: int, worker_count: int) -> int:
    """Resolve an explicit chunk size or size auto chunks for the available workers."""
    if requested_chunk_size > 0:
        return requested_chunk_size
    if requested_chunk_size != _AUTO_PARTITION_CHUNK_SIZE:
        raise ValueError("partition_chunk_size must be >= 0")
    target_chunks = max(1, worker_count) * _AUTO_CHUNKS_PER_WORKER
    estimated_size = math.ceil(max(1, total_observations) / target_chunks)
    return min(_MAX_AUTO_PARTITION_CHUNK_SIZE, max(_MIN_AUTO_PARTITION_CHUNK_SIZE, estimated_size))


def _group_source_slices(
    slices: list[CarbonObservationSourceSlice],
    chunk_size: int,
) -> list[CarbonPartitionChunk]:
    """Combine small source slices so automatic chunking applies globally."""
    chunks: list[CarbonPartitionChunk] = []
    group: list[CarbonObservationSourceSlice] = []
    group_size = 0
    for source_slice in slices:
        slice_size = source_slice.stop_index - source_slice.start_index
        if group and group_size + slice_size > chunk_size:
            chunks.append(group[0] if len(group) == 1 else CarbonObservationSourceSliceGroup(tuple(group)))
            group = []
            group_size = 0
        group.append(source_slice)
        group_size += slice_size
    if group:
        chunks.append(group[0] if len(group) == 1 else CarbonObservationSourceSliceGroup(tuple(group)))
    return chunks


def _plan_oco2_lite_source_slices(
    source_uris: list[str],
    config: CarbonPartitionConfig,
    worker_count: int = 1,
) -> list[CarbonPartitionChunk] | None:
    if config.partition_backend != "ray":
        return None
    if normalize_carbon_product_type(config.product_type) not in {"xco2", "tansat", "sif"}:
        return None
    if config.selected_source_indexes:
        return None
    if not source_uris or any(not _is_oco2_lite_netcdf_source(source_uri) for source_uri in source_uris):
        return None
    if _netcdf4_dataset_class() is None:
        return None

    source_limits: list[tuple[str, int]] = []
    remaining = config.max_observations
    for source_uri in source_uris:
        if remaining is not None and remaining <= 0:
            break
        count = _oco2_lite_observation_count_for_source(source_uri)
        if count is None:
            return None
        limit = count if remaining is None else min(count, remaining)
        source_limits.append((source_uri, limit))
        if remaining is not None:
            remaining -= limit

    chunk_size = _resolve_partition_chunk_size(
        config.partition_chunk_size,
        sum(limit for _, limit in source_limits),
        worker_count,
    )
    slices: list[CarbonObservationSourceSlice] = []
    for source_uri, limit in source_limits:
        for start_index in range(0, limit, chunk_size):
            stop_index = min(start_index + chunk_size, limit)
            slices.append(
                CarbonObservationSourceSlice(
                    source_uri=source_uri,
                    start_index=start_index,
                    stop_index=stop_index,
                )
            )
    if config.partition_chunk_size == _AUTO_PARTITION_CHUNK_SIZE:
        return _group_source_slices(slices, chunk_size)
    return slices


def _chunk_observations(
    observations: list[CarbonSatelliteObservation],
    chunk_size: int,
) -> list[list[CarbonSatelliteObservation]]:
    if chunk_size <= 0:
        raise ValueError("partition_chunk_size must be > 0")
    return [observations[idx : idx + chunk_size] for idx in range(0, len(observations), chunk_size)]


def _partition_observation_chunk(
    observations: list[CarbonSatelliteObservation],
    config: CarbonPartitionConfig,
) -> list[dict[str, Any]]:
    sdk = CubeEncoderSDK()
    product_type = normalize_carbon_product_type(config.product_type)
    points = [[observation.lon, observation.lat] for observation in observations]
    locate_many = getattr(sdk, "locate_space_codes", None)
    addresses = (
        locate_many(config.grid_type, config.grid_level, points)
        if locate_many is not None
        else [
            sdk.locate_space_code(
                grid_type=config.grid_type,
                requested_grid_level=config.grid_level,
                point=point,
            )
            for point in points
        ]
    )
    timestamps = [_parse_time(observation.acq_time) for observation in observations]
    generate_many = getattr(sdk, "generate_st_codes", None)
    st_codes = (
        generate_many(
            grid_type=config.grid_type,
            grid_level=config.grid_level,
            space_codes=[address.space_code for address in addresses],
            timestamps=timestamps,
            time_granularity=config.time_granularity,
        )
        if generate_many is not None
        else [
            sdk.generate_st_code(
                address=address,
                timestamp=timestamp,
                time_granularity=config.time_granularity,
            ).st_code
            for address, timestamp in zip(addresses, timestamps)
        ]
    )
    rows: list[dict[str, Any]] = []
    for observation, address, timestamp, st_code in zip(observations, addresses, timestamps, st_codes):
        values = _measurement_values(observation)
        if not values:
            selected = _select_measurement(observation, None)
            if selected is None:
                continue
            selected_name, selected_value, selected_unit = selected
            rows.append(
                _partition_observation_row(
                    observation,
                    config,
                    product_type=product_type,
                    address=address,
                    timestamp=timestamp,
                    st_code=st_code,
                    selected_name=selected_name,
                    selected_value=selected_value,
                    selected_unit=selected_unit,
                )
            )
            continue
        normalized_by_name = {name: _normalize_measurement_name(name) for name in values}
        names_by_normalized: dict[str, list[str]] = {}
        for name in values:
            names_by_normalized.setdefault(normalized_by_name[name], []).append(name)
        for measurement_name in sorted(values, key=_measurement_sort_key):
            matches = names_by_normalized[normalized_by_name[measurement_name]]
            if len(matches) > 1:
                raise ValueError(
                    f"carbon observation measurement {measurement_name!r} is ambiguous; "
                    f"matches={sorted(matches)}"
                )
            selected_name = matches[0]
            rows.append(
                _partition_observation_row(
                    observation,
                    config,
                    product_type=product_type,
                    address=address,
                    timestamp=timestamp,
                    st_code=st_code,
                    selected_name=selected_name,
                    selected_value=values[selected_name],
                    selected_unit=_measurement_unit(observation, selected_name),
                )
            )
    return rows


def _partition_source_slice_chunk(
    chunk: CarbonObservationSourceSlice,
    config: CarbonPartitionConfig,
    *,
    resolved_source_path: str | None = None,
) -> list[dict[str, Any]]:
    normalized_product_type = normalize_carbon_product_type(config.product_type)
    observations = load_carbon_observation_slice(
        Path(resolved_source_path or _resolve_oco2_lite_source_path(chunk.source_uri)),
        chunk.start_index,
        chunk.stop_index,
        product_type=normalized_product_type,
        source_uri=chunk.source_uri,
    )
    return _partition_observation_chunk(observations, config)


def _partition_chunk(
    chunk: CarbonPartitionChunk,
    config: CarbonPartitionConfig,
) -> list[dict[str, Any]]:
    if isinstance(chunk, CarbonObservationSourceSlice):
        return _partition_source_slice_chunk(chunk, config)
    if isinstance(chunk, CarbonObservationSourceSliceGroup):
        rows: list[dict[str, Any]] = []
        for source_slice in chunk.slices:
            rows.extend(_partition_source_slice_chunk(source_slice, config))
        return rows
    return _partition_observation_chunk(chunk, config)


def _load_observation_chunks(
    files: list[Path],
    config: CarbonPartitionConfig,
    worker_count: int,
) -> list[list[CarbonSatelliteObservation]]:
    observation_groups: list[list[CarbonSatelliteObservation]] = []
    normalized_product_type = normalize_carbon_product_type(config.product_type)
    selected_source_indexes = set(config.selected_source_indexes or ())
    source_uris = tuple(str(source_uri).strip() for source_uri in (config.source_uris or ()) if str(source_uri).strip())

    def load_one(source: Path | str, max_observations: int | None = None) -> list[CarbonSatelliteObservation]:
        if isinstance(source, Path):
            if normalized_product_type == "xco2":
                return load_observations_from_file(source, max_observations=max_observations)
            return load_observations_from_file(source, max_observations=max_observations, product_type=config.product_type)
        resolved = _resolve_oco2_lite_source_path(source)
        if normalized_product_type == "xco2":
            return load_oco2_lite_observations(
                resolved,
                max_observations=max_observations,
                source_uri=str(source),
            )
        if normalized_product_type == "sif":
            return _load_sif_observations_from_file(
                resolved,
                max_observations=max_observations,
                source_uri=str(source),
            )
        return load_observations_from_file(
            resolved,
            max_observations=max_observations,
            product_type=config.product_type,
            source_uri=str(source),
        )

    def select_observations(observations: list[CarbonSatelliteObservation]) -> list[CarbonSatelliteObservation]:
        if not selected_source_indexes:
            return observations
        return [obs for obs in observations if obs.source_index in selected_source_indexes]

    sources: list[Path | str] = [*files, *source_uris]

    if config.max_observations is None and worker_count > 1 and len(sources) > 1:
        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            for observations in pool.map(load_one, sources):
                observations = select_observations(observations)
                observation_groups.append(observations)
    else:
        remaining = config.max_observations
        for source in sources:
            if remaining is not None and remaining <= 0:
                break
            observations = load_one(
                source,
                max_observations=None if selected_source_indexes else remaining,
            )
            observations = select_observations(observations)
            if remaining is not None:
                observations = observations[:remaining]
                remaining -= len(observations)
            observation_groups.append(observations)

    chunk_size = _resolve_partition_chunk_size(
        config.partition_chunk_size,
        sum(len(observations) for observations in observation_groups),
        worker_count,
    )
    if config.partition_chunk_size > 0:
        return [
            chunk
            for observations in observation_groups
            for chunk in _chunk_observations(observations, chunk_size)
        ]
    observations = [observation for group in observation_groups for observation in group]
    return _chunk_observations(observations, chunk_size)


def _partition_chunks(
    chunks: list[CarbonPartitionChunk],
    config: CarbonPartitionConfig,
    worker_count: int,
    on_chunk: Callable[[int, list[dict[str, Any]]], None] | None = None,
) -> list[dict[str, Any]]:
    if not chunks:
        return []
    worker_config = replace(config, cancellation_check=None)
    if config.partition_backend == "ray":
        return _partition_chunks_with_ray(chunks, config, worker_count, on_chunk=on_chunk)

    rows: list[dict[str, Any]] = []

    def consume(chunk_index: int, part: list[dict[str, Any]]) -> None:
        if on_chunk is None:
            rows.extend(part)
        else:
            on_chunk(chunk_index, part)

    if worker_count == 1 or len(chunks) <= 1:
        for chunk_index, chunk in enumerate(chunks):
            if config.cancellation_check is not None and config.cancellation_check():
                raise PartitionCancelledError("Partition task cancelled")
            consume(chunk_index, _partition_chunk(chunk, worker_config))
        return rows

    if config.partition_backend == "process":
        executor_cls = ProcessPoolExecutor
    elif config.partition_backend == "thread":
        executor_cls = ThreadPoolExecutor
    else:
        raise ValueError("partition_backend must be 'process', 'thread', or 'ray'")

    with executor_cls(max_workers=worker_count) as pool:
        for chunk_index, part in enumerate(pool.map(_partition_chunk, chunks, repeat(worker_config))):
            if config.cancellation_check is not None and config.cancellation_check():
                raise PartitionCancelledError("Partition task cancelled")
            consume(chunk_index, part)
    return rows


def _load_ray():
    try:
        import ray  # type: ignore
    except ModuleNotFoundError as exc:
        raise RuntimeError("Ray is not installed. Install `ray` before running carbon partition with Ray.") from exc
    return ray


def _ray_runtime_env_from_env() -> dict[str, Any] | None:
    raw = os.environ.get("RAY_RUNTIME_ENV_JSON", "").strip()
    if raw:
        loaded = json.loads(raw)
        if not isinstance(loaded, dict):
            raise ValueError("RAY_RUNTIME_ENV_JSON must decode to an object")
        return apply_ray_logging_defaults(loaded)

    project_root = Path(__file__).resolve().parents[3]
    minio = runtime_config.minio_settings()
    runtime_env = {
        "working_dir": str(project_root),
        "excludes": [
            ".git/**",
            ".agents/**",
            ".cache/**",
            ".codegraph/**",
            ".codex/**",
            ".mypy_cache/**",
            ".ruff_cache/**",
            ".tmp/**",
            ".venv/**",
            "**/__pycache__/**",
            "**/.pytest_cache/**",
            "cube_split/*.gz",
            "cube_split/*.nc4",
            "cube_split/data/**",
            "cube_split/data_tmp/**",
            "cube_split/test_output/**",
            "cube_split/results/**",
            "cube_web/frontend/node_modules/**",
            "cube_web/frontend/dist/**",
        ],
        "env_vars": {
            "CUBE_CARBON_RUNTIME_ENV_REV": "20260720-grid-v8",
            "CUBE_PROJECT_ROOT": ".",
            "CUBE_WEB_MINIO_ENDPOINT": minio.endpoint,
            "CUBE_WEB_MINIO_ACCESS_KEY": minio.access_key,
            "CUBE_WEB_MINIO_SECRET_KEY": minio.secret_key,
            "CUBE_WEB_MINIO_BUCKET": minio.bucket,
            "PYTHONPATH": ".:./cube_encoder:./cube_split:./cube_web",
        },
    }
    return apply_ray_logging_defaults(runtime_env)


def _ray_actor_options_from_env() -> dict[str, Any]:
    node_resource = os.environ.get("RAY_ACTOR_NODE_RESOURCE", "").strip()
    if not node_resource:
        return {}
    return {"resources": {node_resource: 0.001}}


def _init_ray(ray: Any, ray_address: str) -> bool:
    runtime_env = _ray_runtime_env_from_env()
    init_kwargs = {
        "ignore_reinit_error": True,
        "include_dashboard": False,
        "logging_level": ray_logging_level(),
        "runtime_env": runtime_env,
    }
    if ray_address:
        try:
            ray.init(address=ray_address, **init_kwargs)
        except Exception:
            if ray_address != "auto":
                raise
            ray.init(**init_kwargs)
    else:
        ray.init(**init_kwargs)
    logger.info("ray.initialized address=%s", ray_address or "auto")
    return True


def _ray_head_node_id(ray: Any) -> str | None:
    for node in ray.nodes():
        if not bool(node.get("Alive", node.get("alive", False))):
            continue
        resources = node.get("Resources", {})
        if "node:__internal_head__" in resources:
            node_id = str(node.get("NodeID") or "").strip()
            if node_id:
                return node_id
    return None


def _ray_actor_options(ray: Any, prefer_head: bool = False) -> dict[str, Any]:
    actor_options = _ray_actor_options_from_env()
    if actor_options or not prefer_head:
        return actor_options
    head_node_id = _ray_head_node_id(ray)
    if not head_node_id:
        return actor_options
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

    return {
        "scheduling_strategy": NodeAffinitySchedulingStrategy(head_node_id, soft=False),
    }


def _should_retry_runtime_env_on_head(ray: Any, exc: Exception) -> bool:
    if _ray_actor_options_from_env():
        return False
    if exc.__class__.__name__ != "RuntimeEnvSetupError":
        return False
    if "No space left on device" not in str(exc):
        return False
    return _ray_head_node_id(ray) is not None


def _partition_chunks_with_ray_once(
    ray: Any,
    chunks: list[CarbonPartitionChunk],
    config: CarbonPartitionConfig,
    worker_count: int,
    *,
    prefer_head: bool = False,
    on_chunk: Callable[[int, list[dict[str, Any]]], None] | None = None,
    emitted_chunk_indexes: set[int] | None = None,
) -> list[dict[str, Any]]:
    parallelism = max(1, min(worker_count, len(chunks)))
    worker_config = replace(config, cancellation_check=None)

    @ray.remote
    class CarbonChunkProcessor:
        def __init__(self):
            self._resolved_source_paths: dict[str, str] = {}

        def _resolved_source_path(self, source_uri: str) -> str:
            resolved = self._resolved_source_paths.get(source_uri)
            if resolved:
                return resolved
            resolved = str(_resolve_oco2_lite_source_path(source_uri))
            self._resolved_source_paths[source_uri] = resolved
            return resolved

        def process_chunk(
            self,
            chunk: CarbonPartitionChunk,
            cfg: CarbonPartitionConfig,
        ) -> list[dict[str, Any]]:
            import os
            import sys

            project_roots = [
                root
                for root in (os.environ.get("CUBE_PROJECT_ROOT", ""), os.getcwd(), "/tmp/cube_project_ray_code")
                if root
            ]
            package_paths = [
                os.path.abspath(os.path.join(project_root, rel_path))
                for project_root in project_roots
                for rel_path in ("", "cube_encoder", "cube_split", "cube_web")
            ]
            for package_path in reversed(package_paths):
                if os.path.isdir(package_path) and package_path not in sys.path:
                    sys.path.insert(0, package_path)

            from cube_split.partition.carbon import CarbonObservationSourceSlice, _partition_chunk, _partition_source_slice_chunk

            if isinstance(chunk, CarbonObservationSourceSlice):
                return _partition_source_slice_chunk(
                    chunk,
                    cfg,
                    resolved_source_path=self._resolved_source_path(chunk.source_uri),
                )
            return _partition_chunk(chunk, cfg)

    rows: list[dict[str, Any]] = []
    pending: list[tuple[int, Any]] = []

    def consume(chunk_index: int, part: list[dict[str, Any]]) -> None:
        if on_chunk is None:
            rows.extend(part)
        elif emitted_chunk_indexes is None or chunk_index not in emitted_chunk_indexes:
            on_chunk(chunk_index, part)
            if emitted_chunk_indexes is not None:
                emitted_chunk_indexes.add(chunk_index)

    try:
        actor_cls = CarbonChunkProcessor.options(**_ray_actor_options(ray, prefer_head=prefer_head))
        actors = [actor_cls.remote() for _ in range(parallelism)]
        if not hasattr(ray, "wait"):
            futures = [
                actors[idx % parallelism].process_chunk.remote(chunk, worker_config)
                for idx, chunk in enumerate(chunks)
            ]
            for chunk_index, part in enumerate(ray.get(futures)):
                consume(chunk_index, part)
            return rows
        next_idx = 0
        while next_idx < len(chunks) and len(pending) < parallelism:
            if config.cancellation_check is not None and config.cancellation_check():
                raise PartitionCancelledError("Partition task cancelled")
            pending.append((next_idx, actors[next_idx % parallelism].process_chunk.remote(chunks[next_idx], worker_config)))
            next_idx += 1
        while pending:
            if config.cancellation_check is not None and config.cancellation_check():
                raise PartitionCancelledError("Partition task cancelled")
            ready, pending_refs = ray.wait([ref for _, ref in pending], num_returns=1, timeout=1.0)
            if not ready:
                continue
            ready_ref = ready[0]
            chunk_index = next(index for index, ref in pending if ref == ready_ref)
            pending = [(index, ref) for index, ref in pending if ref in pending_refs]
            consume(chunk_index, ray.get(ready_ref))
            while next_idx < len(chunks) and len(pending) < parallelism:
                if config.cancellation_check is not None and config.cancellation_check():
                    raise PartitionCancelledError("Partition task cancelled")
                pending.append((next_idx, actors[next_idx % parallelism].process_chunk.remote(chunks[next_idx], worker_config)))
                next_idx += 1
    except PartitionCancelledError:
        cancel_ray_refs(ray, [ref for _, ref in pending])
        raise
    except Exception:
        cancel_ray_refs(ray, [ref for _, ref in pending])
        raise
    return rows


def _partition_chunks_with_ray(
    chunks: list[CarbonPartitionChunk],
    config: CarbonPartitionConfig,
    worker_count: int,
    *,
    on_chunk: Callable[[int, list[dict[str, Any]]], None] | None = None,
) -> list[dict[str, Any]]:
    ray = _load_ray()
    ray_already_initialized = bool(getattr(ray, "is_initialized", lambda: False)())
    last_exc: Exception | None = None
    emitted_chunk_indexes: set[int] | None = set() if on_chunk is not None else None
    for prefer_head in (False, True):
        if prefer_head and last_exc is None:
            break
        _init_ray(ray, config.ray_address)
        try:
            return _partition_chunks_with_ray_once(
                ray,
                chunks,
                config,
                worker_count,
                prefer_head=prefer_head,
                on_chunk=on_chunk,
                emitted_chunk_indexes=emitted_chunk_indexes,
            )
        except PartitionCancelledError:
            raise
        except Exception as exc:
            last_exc = exc
            if not prefer_head and _should_retry_runtime_env_on_head(ray, exc):
                continue
            raise
        finally:
            if not ray_already_initialized:
                try:
                    ray.shutdown()
                except Exception:
                    pass
    assert last_exc is not None
    raise last_exc


class CarbonSatellitePartitionService:
    data_type = "carbon"
    supported_product_types = supported_carbon_product_types()

    def run(
        self,
        input_dir: Path,
        output_dir: Path,
        config: CarbonPartitionConfig | None = None,
        workers: int = 1,
    ) -> PartitionResult:
        cfg = config or CarbonPartitionConfig()
        normalize_carbon_product_type(cfg.product_type)
        files = _iter_input_files(input_dir)
        source_uris = [str(path) for path in files]
        if cfg.source_uris:
            source_uris.extend(str(source_uri) for source_uri in cfg.source_uris if str(source_uri).strip())
        if not files and not source_uris:
            raise RuntimeError(f"No carbon observation input or source_uri found under: {input_dir}")

        worker_count = max(1, workers)
        if cfg.cancellation_check is not None and cfg.cancellation_check():
            raise PartitionCancelledError("Partition task cancelled")
        ray_source_slices = _plan_oco2_lite_source_slices(source_uris, cfg, worker_count)
        if ray_source_slices is not None:
            chunks: list[CarbonPartitionChunk] = ray_source_slices
        else:
            chunks = _load_observation_chunks(files, cfg, worker_count)
        if cfg.cancellation_check is not None and cfg.cancellation_check():
            raise PartitionCancelledError("Partition task cancelled")
        output_dir.mkdir(parents=True, exist_ok=True)
        rows_path = output_dir / "carbon_observation_rows.jsonl"
        temporary_rows_path = rows_path.with_suffix(f"{rows_path.suffix}.part")
        total_rows = 0
        try:
            with temporary_rows_path.open("w", encoding="utf-8") as fh:
                def write_chunk(_chunk_index: int, rows: list[dict[str, Any]]) -> None:
                    nonlocal total_rows
                    for row in rows:
                        fh.write(json.dumps(row, ensure_ascii=False) + "\n")
                    total_rows += len(rows)

                _partition_chunks(chunks, cfg, worker_count, on_chunk=write_chunk)
            if cfg.cancellation_check is not None and cfg.cancellation_check():
                raise PartitionCancelledError("Partition task cancelled")
            temporary_rows_path.replace(rows_path)
        except Exception:
            temporary_rows_path.unlink(missing_ok=True)
            raise

        return PartitionResult(data_type=self.data_type, rows_path=rows_path, total_rows=total_rows)
