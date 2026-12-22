from __future__ import annotations

import argparse
import json
import math
import re
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cube_split.quality import optical_quality

REQUIRED_CARBON_FIELDS = {
    "data_type",
    "satellite",
    "product_type",
    "observation_id",
    "acq_time",
    "time_bucket",
    "grid_type",
    "grid_level",
    "space_code",
    "st_code",
    "xco2",
    "center_lon",
    "center_lat",
}

XCO2_MIN = 250.0
XCO2_MAX = 650.0
SIF_MIN = -0.5
SIF_MAX = 5.0
_NETCDF_FILL_ABS = 1.0e30
_SIF_TANSAT_BOUNDS = (SIF_MIN, SIF_MAX)
_SIF_TROPOMI_BOUNDS = (-10.0, 10.0)
_SIF_OCO2_BOUNDS = (-20.0, 20.0)


def _decode_mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _row_metadata(row: dict[str, Any]) -> dict[str, Any]:
    metadata = _decode_mapping(row.get("metadata_json"))
    if not metadata:
        metadata = _decode_mapping(row.get("metadata"))
    return metadata


def _row_measurement_values(row: dict[str, Any], metadata: dict[str, Any] | None = None) -> dict[str, Any] | None:
    metadata = metadata if metadata is not None else _row_metadata(row)
    values = metadata.get("measurement_values")
    if values is None:
        values = row.get("measurement_values")
    return values if isinstance(values, dict) else None


def _row_measurement_name(row: dict[str, Any], metadata: dict[str, Any] | None = None) -> str | None:
    metadata = metadata if metadata is not None else _row_metadata(row)
    name = row.get("measurement_name") or metadata.get("measurement_name")
    return None if name in (None, "") else str(name)


def _is_fill_value(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return False
        try:
            number = float(text)
        except ValueError:
            return False
    else:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return False
    return math.isfinite(number) and abs(number) >= _NETCDF_FILL_ABS


def _normalized_unit_text(value: Any) -> str:
    text = str(value or "").strip().casefold()
    text = text.replace("µ", "u").replace("μ", "u").replace("²", "2")
    return text.replace(" ", "").replace("^", "")


def _unit_kind(value: Any) -> str | None:
    text = _normalized_unit_text(value)
    if not text:
        return None
    if "sr" in text and "nm" in text:
        if text.startswith("mw"):
            return "mw_nm"
        if text.startswith("w"):
            return "w_nm"
    if "sr" in text and "um" in text:
        if text.startswith("mw"):
            return "mw_um"
        if text.startswith("w"):
            return "w_um"
    return "other"


def _row_measurement_units(row: dict[str, Any], metadata: dict[str, Any] | None = None) -> dict[str, Any]:
    metadata = metadata if metadata is not None else _row_metadata(row)
    units = metadata.get("measurement_units")
    if not isinstance(units, dict):
        units = row.get("measurement_units")
    return units if isinstance(units, dict) else {}


def _sif_unit_for(
    units: dict[str, Any],
    single_unit: Any,
    measurement_name: str,
    *,
    is_primary: bool,
) -> str | None:
    if measurement_name in units and units[measurement_name] not in (None, ""):
        return str(units[measurement_name])
    folded = str(measurement_name).strip().casefold()
    matches = [
        str(value) for key, value in units.items()
        if str(key).strip().casefold() == folded and value not in (None, "")
    ]
    if len(matches) == 1:
        return matches[0]
    if is_primary and single_unit not in (None, ""):
        return str(single_unit)
    distinct = {str(value) for value in units.values() if value not in (None, "")}
    if len(distinct) == 1:
        return next(iter(distinct))
    return None


def _is_sif_row(row: dict[str, Any], metadata: dict[str, Any] | None = None) -> bool:
    if str(row.get("product_type") or "") == "sif":
        return True
    metadata = metadata if metadata is not None else _row_metadata(row)
    values = _row_measurement_values(row, metadata)
    if values and any("sif" in str(key).lower() for key in values):
        return True
    name = _row_measurement_name(row, metadata)
    return bool(name and "sif" in name.lower())


def _finite_number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or abs(number) >= _NETCDF_FILL_ABS:
        return None
    return number


def _row_sif_values(
    row: dict[str, Any],
    metadata: dict[str, Any] | None = None,
    raw_values: dict[str, Any] | None = None,
) -> list[tuple[str, Any, bool]]:
    """Collect every SIF value in metadata plus the legacy primary carrier."""
    metadata = metadata if metadata is not None else _row_metadata(row)
    if raw_values is None:
        raw_values = _row_measurement_values(row, metadata)
    collected: list[tuple[str, Any, bool]] = []
    represented: set[float] = set()
    if raw_values is not None:
        for raw_name, raw_value in raw_values.items():
            if raw_value is None or _is_fill_value(raw_value):
                continue
            name = str(raw_name)
            collected.append((name, raw_value, False))
            number = _finite_number(raw_value)
            if number is not None:
                represented.add(number)
    primary = row.get("xco2")
    if primary is not None and not _is_fill_value(primary):
        primary_number = _finite_number(primary)
        if primary_number is None or primary_number not in represented:
            collected.append((_row_measurement_name(row, metadata) or "xco2", primary, True))
    return collected


def _is_tropomi_row(row: dict[str, Any], metadata: dict[str, Any] | None = None) -> bool:
    satellite = str(row.get("satellite") or "").casefold()
    if any(token in satellite for token in ("tropomi", "sentinel-5p", "sentinel5p", "s5p")):
        return True
    metadata = metadata if metadata is not None else _row_metadata(row)
    values = _row_measurement_values(row, metadata) or {}
    names = " ".join(str(key) for key in values).casefold()
    name = _row_measurement_name(row, metadata)
    if name:
        names = f"{names} {name.casefold()}"
    if "743" in names or "735" in names or "qa_value" in names:
        return True
    if metadata:
        metadata_text = json.dumps(metadata, ensure_ascii=False).casefold()
        return "qa_value" in metadata_text or "tropomi" in metadata_text or "743" in metadata_text or "735" in metadata_text
    return False


_GOSAT2_PRODUCT_RE = re.compile(r"(?:^|[^a-z0-9])gosat[-_ ]?2(?:$|[^a-z0-9])", re.IGNORECASE)


def _is_gosat2_row(row: dict[str, Any], metadata: dict[str, Any] | None = None) -> bool:
    """Identify GOSAT-2 SRFP rows from the retained product/platform identifier.

    The ESA CCI+ GOSAT-2 source file has ``platform='GOSAT2'`` and its
    ``xco2_quality_flag`` variable attrs document a continuous QA score:
    meanings say "A value between 0 and 1 is given to each pixel ..." and
    comment says "0.0 to 0.8=good, 1=bad".
    """
    satellite = str(row.get("satellite") or "").strip()
    if satellite:
        return bool(_GOSAT2_PRODUCT_RE.search(satellite))
    metadata = metadata if metadata is not None else _row_metadata(row)
    for key in ("satellite", "platform", "platform_name", "mission", "product", "product_name", "title"):
        if _GOSAT2_PRODUCT_RE.search(str(metadata.get(key) or "")):
            return True
    return False


def _sif_product_kind(
    row: dict[str, Any],
    measurement_names: Iterable[str] | None = None,
    *,
    metadata: dict[str, Any] | None = None,
    values: dict[str, Any] | None = None,
    units: dict[str, Any] | None = None,
) -> str:
    metadata = metadata if metadata is not None else _row_metadata(row)
    if values is None:
        values = _row_measurement_values(row, metadata) or {}
    if units is None:
        units = _row_measurement_units(row, metadata)
    names = [str(key) for key in values]
    names.extend(str(name) for name in (measurement_names or ()))
    name = _row_measurement_name(row, metadata)
    if name:
        names.append(name)
    names_text = " ".join(names).casefold()
    text = " ".join(str(value or "") for value in (
        row.get("satellite"),
        row.get("product_type"),
        metadata.get("schema_kind"),
        metadata.get("source_format"),
        metadata.get("product"),
        metadata.get("product_name"),
    )).casefold()
    unit_kinds = {_unit_kind(value) for value in units.values()}
    if (
        any(token in text for token in ("tropomi", "sentinel-5p", "sentinel5p", "s5p"))
        or "743" in names_text
        or "735" in names_text
    ):
        return "tropomi"
    if (
        any(token in text for token in ("oco2", "oco-2", "oco 2"))
        or "740" in names_text
        or "757" in names_text
        or "daily_sif" in names_text
        or "w_um" in unit_kinds
    ):
        return "oco2"
    if "tansat" in text or "758" in names_text:
        return "tansat"
    return "default"


def _sif_bounds(product_kind: str, unit_kind: str | None) -> tuple[float, float] | None:
    if unit_kind in (None, "mw_nm"):
        if product_kind == "tropomi":
            return _SIF_TROPOMI_BOUNDS
        if product_kind == "oco2":
            return _SIF_OCO2_BOUNDS
        return _SIF_TANSAT_BOUNDS
    if unit_kind == "w_um":
        return _SIF_OCO2_BOUNDS
    return None


def _sif_bounds_for(
    row: dict[str, Any],
    measurement_name: str,
    *,
    is_primary: bool,
    units: dict[str, Any] | None = None,
    single_unit: Any = None,
    product_kind: str | None = None,
    metadata: dict[str, Any] | None = None,
    values: dict[str, Any] | None = None,
) -> tuple[float, float] | None:
    metadata = metadata if metadata is not None else _row_metadata(row)
    if units is None:
        units = _row_measurement_units(row, metadata)
    if single_unit is None:
        single_unit = metadata.get("measurement_unit") or row.get("measurement_unit")
    unit = _sif_unit_for(units, single_unit, measurement_name, is_primary=is_primary)
    if product_kind is None:
        product_kind = _sif_product_kind(row, (measurement_name,), metadata=metadata, values=values, units=units)
    return _sif_bounds(product_kind, _unit_kind(unit))


def _quality_flag_text(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return ""
        try:
            number = float(text)
        except ValueError:
            return text
    else:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return str(value).strip()
    if not math.isfinite(number) or abs(number) >= _NETCDF_FILL_ABS or number == -127:
        return ""
    if number.is_integer():
        return str(int(number))
    return format(number, ".6g")


def _quality_flag_is_standard(value: Any, row: dict[str, Any], metadata: dict[str, Any] | None = None) -> bool:
    flag = _quality_flag_text(value)
    if _is_gosat2_row(row, metadata):
        # Validate the raw value before the display formatting in
        # _quality_flag_text (e.g. 1.000001 must not format to "1" and pass).
        # Missing-value conventions (None, -127, fill values -> "") stay valid.
        if flag == "":
            return True
        try:
            number = float(value)
        except (TypeError, ValueError):
            return False
        return math.isfinite(number) and 0.0 <= number <= 1.0
    if flag in {"", "-1", "0", "1", "2"}:
        return True
    if _is_tropomi_row(row, metadata):
        try:
            number = float(flag)
        except (TypeError, ValueError):
            return False
        return math.isfinite(number) and 0.0 <= number <= 1.0
    return False


def _missing_for_row(row: dict[str, Any]) -> list[str]:
    return sorted(field for field in REQUIRED_CARBON_FIELDS if field not in row)


def _time_mismatch_for_row(row: dict[str, Any]) -> dict[str, Any] | None:
    try:
        expected = optical_quality._time_bucket_from_acq_time(str(row["acq_time"]))
    except Exception:
        return {"line_no": row.get("_line_no"), "time_bucket": row.get("time_bucket"), "acq_time": row.get("acq_time")}
    if str(row["time_bucket"]) != expected:
        return {
            "line_no": row.get("_line_no"),
            "time_bucket": row.get("time_bucket"),
            "expected": expected,
            "acq_time": row.get("acq_time"),
        }
    return None


def _coordinate_invalid_for_row(row: dict[str, Any]) -> dict[str, Any] | None:
    try:
        lon = float(row["center_lon"])
        lat = float(row["center_lat"])
    except Exception:
        return {"line_no": row.get("_line_no"), "reason": "non_numeric"}
    if not (-180 <= lon <= 180 and -90 <= lat <= 90):
        return {
            "line_no": row.get("_line_no"),
            "reason": "out_of_wgs84_range",
            "center_lon": row.get("center_lon"),
            "center_lat": row.get("center_lat"),
        }
    return None


def _xco2_measurement_for_row(row: dict[str, Any]) -> tuple[float | None, dict[str, Any] | None]:
    raw_value = row.get("xco2")
    if _is_fill_value(raw_value):
        return None, None
    try:
        value = float(raw_value)
    except Exception:
        return None, {"line_no": row.get("_line_no"), "reason": "non_numeric", "xco2": raw_value}
    if not (XCO2_MIN <= value <= XCO2_MAX):
        return value, {
            "line_no": row.get("_line_no"),
            "reason": "out_of_expected_range",
            "xco2": value,
            "expected_range": [XCO2_MIN, XCO2_MAX],
        }
    return value, None


def _sif_measurements_for_row(
    row: dict[str, Any], metadata: dict[str, Any] | None = None,
) -> list[tuple[float | None, dict[str, Any] | None]]:
    metadata = metadata if metadata is not None else _row_metadata(row)
    raw_values = _row_measurement_values(row, metadata)
    candidates = _row_sif_values(row, metadata, raw_values)
    units = _row_measurement_units(row, metadata)
    single_unit = metadata.get("measurement_unit") or row.get("measurement_unit")
    product_kind = _sif_product_kind(
        row, (name for name, _raw, _primary in candidates), metadata=metadata, values=raw_values, units=units,
    )
    results: list[tuple[float | None, dict[str, Any] | None]] = []
    for measurement_name, raw_value, is_primary in candidates:
        bounds = _sif_bounds_for(
            row,
            measurement_name,
            is_primary=is_primary,
            units=units,
            single_unit=single_unit,
            product_kind=product_kind,
            metadata=metadata,
            values=raw_values,
        )
        try:
            value = float(raw_value)
        except Exception:
            results.append((
                None,
                {
                    "line_no": row.get("_line_no"),
                    "reason": "non_numeric",
                    "sif": raw_value,
                    "measurement_name": measurement_name,
                },
            ))
            continue
        in_range = (
            math.isfinite(value)
            and bounds is not None
            and bounds[0] <= value <= bounds[1]
        ) or (math.isfinite(value) and bounds is None)
        if not in_range:
            invalid = {
                "line_no": row.get("_line_no"),
                "reason": "out_of_expected_range",
                "sif": value,
                "measurement_name": measurement_name,
            }
            if bounds is not None:
                invalid["expected_range"] = [bounds[0], bounds[1]]
            results.append((value if math.isfinite(value) else None, invalid))
            continue
        results.append((value, None))
    return results


def _footprint_for_row(row: dict[str, Any]) -> tuple[bool, dict[str, Any] | None]:
    value = row.get("footprint_geojson")
    if value in (None, "", {}):
        return False, None
    if not isinstance(value, dict) or value.get("type") not in {"Point", "Polygon", "MultiPolygon"}:
        return True, {
            "line_no": row.get("_line_no"),
            "type": value.get("type") if isinstance(value, dict) else type(value).__name__,
        }
    return True, None


def _check(name: str, status: str, message: str, **metrics: Any) -> dict[str, Any]:
    return {"name": name, "status": status, "message": message, "metrics": metrics}


def _validate_required_fields(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    missing_rows: list[dict[str, Any]] = []
    missing_count = 0
    for row in rows:
        missing = _missing_for_row(row)
        if missing:
            missing_count += 1
            if len(missing_rows) < 20:
                missing_rows.append({"line_no": row.get("_line_no"), "missing": missing})
    if missing_count:
        return _check(
            "carbon_schema",
            "FAIL",
            "Some carbon observation rows are missing required fields.",
            missing_rows=missing_rows,
            missing_count=missing_count,
        )
    return _check(
        "carbon_schema",
        "PASS",
        "All carbon observation rows contain required fields.",
        required_fields=len(REQUIRED_CARBON_FIELDS),
    )


def _validate_time_buckets(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    mismatches: list[dict[str, Any]] = []
    mismatch_count = 0
    row_count = 0
    for row in rows:
        row_count += 1
        mismatch = _time_mismatch_for_row(row)
        if mismatch is not None:
            mismatch_count += 1
            if len(mismatches) < 20:
                mismatches.append(mismatch)
    if mismatch_count:
        return _check(
            "time_bucket",
            "FAIL",
            "Some time_bucket values do not match acq_time.",
            mismatches=mismatches,
            mismatch_count=mismatch_count,
        )
    return _check("time_bucket", "PASS", "All time_bucket values match acq_time.", checked_rows=row_count)


def _validate_coordinates(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    invalid_rows: list[dict[str, Any]] = []
    invalid_count = 0
    row_count = 0
    for row in rows:
        row_count += 1
        invalid = _coordinate_invalid_for_row(row)
        if invalid is not None:
            invalid_count += 1
            if len(invalid_rows) < 20:
                invalid_rows.append(invalid)
    if invalid_count:
        return _check(
            "carbon_coordinates",
            "FAIL",
            "Some carbon observation coordinates are invalid.",
            invalid_rows=invalid_rows,
            invalid_count=invalid_count,
        )
    return _check("carbon_coordinates", "PASS", "All carbon observation coordinates are valid.", checked_rows=row_count)


def _validate_xco2(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    invalid_rows: list[dict[str, Any]] = []
    invalid_count = 0
    min_value: float | None = None
    max_value: float | None = None
    total = 0.0
    value_count = 0
    for row in rows:
        value, invalid = _xco2_measurement_for_row(row)
        if invalid is not None:
            invalid_count += 1
            if len(invalid_rows) < 20:
                invalid_rows.append(invalid)
        if value is not None and math.isfinite(value):
            min_value = value if min_value is None else min(min_value, value)
            max_value = value if max_value is None else max(max_value, value)
            total += value
            value_count += 1
    if invalid_count:
        return _check(
            "xco2_range",
            "FAIL",
            "Some XCO2 values are missing or outside the expected range.",
            invalid_rows=invalid_rows,
            invalid_count=invalid_count,
            expected_range=[XCO2_MIN, XCO2_MAX],
        )
    return _check(
        "xco2_range",
        "PASS",
        "All XCO2 values are numeric and within the expected range.",
        min_xco2=min_value,
        max_xco2=max_value,
        avg_xco2=round(total / value_count, 6) if value_count else None,
    )


def _validate_sif(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    invalid_rows: list[dict[str, Any]] = []
    invalid_count = 0
    min_value: float | None = None
    max_value: float | None = None
    total = 0.0
    value_count = 0
    for row in rows:
        for value, invalid in _sif_measurements_for_row(row):
            if invalid is not None:
                invalid_count += 1
                if len(invalid_rows) < 20:
                    invalid_rows.append(invalid)
            if value is not None and math.isfinite(value):
                min_value = value if min_value is None else min(min_value, value)
                max_value = value if max_value is None else max(max_value, value)
                total += value
                value_count += 1
    if invalid_count:
        return _check(
            "sif_range",
            "FAIL",
            "Some SIF values are missing or outside the expected range.",
            invalid_rows=invalid_rows,
            invalid_count=invalid_count,
            expected_range=[SIF_MIN, SIF_MAX],
        )
    return _check(
        "sif_range",
        "PASS",
        "All SIF values are numeric and within the expected range.",
        min_sif=min_value,
        max_sif=max_value,
        avg_sif=round(total / value_count, 6) if value_count else None,
    )


def _validate_quality_flags(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    counts: Counter[str] = Counter()
    bad_count = 0
    for row in rows:
        raw_value = row.get("quality_flag")
        standard = _quality_flag_is_standard(raw_value, row)
        flag = _quality_flag_text(raw_value)
        counts[flag] += 1
        if not standard:
            bad_count += 1
    if bad_count:
        return _check(
            "carbon_quality_flag",
            "WARN",
            "Some carbon quality flags are not standard OCO-2 pass/fail values.",
            quality_counts=dict(sorted(counts.items())),
            non_standard_count=bad_count,
        )
    return _check(
        "carbon_quality_flag",
        "PASS",
        "All carbon observations use standard quality flag values.",
        quality_counts=dict(sorted(counts.items())),
    )


def _validate_observation_duplicates(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    counts = Counter("" if row.get("observation_id") is None else str(row.get("observation_id")) for row in rows)
    duplicates: list[dict[str, Any]] = []
    duplicate_count = 0
    for key, count in counts.items():
        if key and count > 1:
            duplicate_count += 1
            if len(duplicates) < 20:
                duplicates.append({"observation_id": key, "count": count})
    if duplicate_count:
        return _check(
            "carbon_duplicates",
            "WARN",
            "Some carbon observation IDs appear more than once.",
            duplicate_count=duplicate_count,
            duplicates=duplicates,
        )
    return _check("carbon_duplicates", "PASS", "No duplicate carbon observation IDs were detected.", observation_count=len(counts))


def _validate_footprints(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    invalid_rows: list[dict[str, Any]] = []
    invalid_count = 0
    present_count = 0
    for row in rows:
        present, invalid = _footprint_for_row(row)
        if present:
            present_count += 1
        if invalid is not None:
            invalid_count += 1
            if len(invalid_rows) < 20:
                invalid_rows.append(invalid)
    if invalid_count:
        return _check(
            "carbon_footprint",
            "WARN",
            "Some carbon footprint geometries are not valid GeoJSON point or polygon objects.",
            invalid_rows=invalid_rows,
            invalid_count=invalid_count,
            present_count=present_count,
        )
    return _check("carbon_footprint", "PASS", "Carbon footprint geometries are valid where present.", present_count=present_count)


def _update_range(value: float | None, minimum: float | None, maximum: float | None, total: float, count: int):
    if value is None or not math.isfinite(value):
        return minimum, maximum, total, count
    minimum = value if minimum is None else min(minimum, value)
    maximum = value if maximum is None else max(maximum, value)
    return minimum, maximum, total + value, count + 1


class _CarbonQualityAccumulator:
    """Single-pass bounded accumulator for carbon observation rows."""

    def __init__(self) -> None:
        self.row_count = 0
        self.missing_rows: list[dict[str, Any]] = []
        self.missing_count = 0
        self.time_mismatches: list[dict[str, Any]] = []
        self.time_mismatch_count = 0
        self.coordinate_invalid: list[dict[str, Any]] = []
        self.coordinate_invalid_count = 0
        self.sif_invalid: list[dict[str, Any]] = []
        self.sif_invalid_count = 0
        self.xco2_invalid: list[dict[str, Any]] = []
        self.xco2_invalid_count = 0
        self.sif_min: float | None = None
        self.sif_max: float | None = None
        self.sif_sum = 0.0
        self.sif_count = 0
        self.xco2_min: float | None = None
        self.xco2_max: float | None = None
        self.xco2_sum = 0.0
        self.xco2_count = 0
        self.summary_xco2_min: float | None = None
        self.summary_xco2_max: float | None = None
        self.summary_xco2_sum = 0.0
        self.summary_xco2_count = 0
        self.has_sif = False
        self.has_non_sif = False
        self.quality_counts: Counter[str] = Counter()
        self.quality_bad_count = 0
        self.product_counts: Counter[str] = Counter()
        self.satellite_counts: Counter[str] = Counter()
        self.time_bucket_counts: Counter[str] = Counter()
        self.space_codes: set[Any] = set()
        self.st_codes: set[Any] = set()
        self.distinct_observations: set[Any] = set()
        self.observation_counts: Counter[str] = Counter()
        self.footprint_invalid: list[dict[str, Any]] = []
        self.footprint_invalid_count = 0
        self.footprint_present = 0

    def observe(self, row: dict[str, Any]) -> None:
        self.row_count += 1
        missing = _missing_for_row(row)
        if missing:
            self.missing_count += 1
            if len(self.missing_rows) < 20:
                self.missing_rows.append({"line_no": row.get("_line_no"), "missing": missing})
        mismatch = _time_mismatch_for_row(row)
        if mismatch is not None:
            self.time_mismatch_count += 1
            if len(self.time_mismatches) < 20:
                self.time_mismatches.append(mismatch)
        invalid_coordinate = _coordinate_invalid_for_row(row)
        if invalid_coordinate is not None:
            self.coordinate_invalid_count += 1
            if len(self.coordinate_invalid) < 20:
                self.coordinate_invalid.append(invalid_coordinate)
        metadata: dict[str, Any] | None = None
        if str(row.get("product_type") or "") != "sif":
            metadata = _row_metadata(row)
        raw_flag = row.get("quality_flag")
        standard = _quality_flag_is_standard(raw_flag, row, metadata)
        flag = _quality_flag_text(raw_flag)
        self.quality_counts[flag] += 1
        if not standard:
            self.quality_bad_count += 1
        self.product_counts[str(row.get("product_type", ""))] += 1
        self.satellite_counts[str(row.get("satellite", ""))] += 1
        self.time_bucket_counts[str(row.get("time_bucket", ""))] += 1
        if row.get("space_code") is not None:
            self.space_codes.add(row.get("space_code"))
        if row.get("st_code") is not None:
            self.st_codes.add(row.get("st_code"))
        raw_observation_id = row.get("observation_id")
        if raw_observation_id:
            self.distinct_observations.add(raw_observation_id)
        self.observation_counts["" if raw_observation_id is None else str(raw_observation_id)] += 1
        present, footprint_invalid = _footprint_for_row(row)
        if present:
            self.footprint_present += 1
        if footprint_invalid is not None:
            self.footprint_invalid_count += 1
            if len(self.footprint_invalid) < 20:
                self.footprint_invalid.append(footprint_invalid)
        summary_xco2 = _finite_number(row.get("xco2"))
        (
            self.summary_xco2_min,
            self.summary_xco2_max,
            self.summary_xco2_sum,
            self.summary_xco2_count,
        ) = _update_range(
            summary_xco2,
            self.summary_xco2_min,
            self.summary_xco2_max,
            self.summary_xco2_sum,
            self.summary_xco2_count,
        )
        if _is_sif_row(row, metadata):
            self.has_sif = True
            if metadata is None:
                metadata = _row_metadata(row)
            for value, invalid in _sif_measurements_for_row(row, metadata):
                if invalid is not None:
                    self.sif_invalid_count += 1
                    if len(self.sif_invalid) < 20:
                        self.sif_invalid.append(invalid)
                (
                    self.sif_min,
                    self.sif_max,
                    self.sif_sum,
                    self.sif_count,
                ) = _update_range(value, self.sif_min, self.sif_max, self.sif_sum, self.sif_count)
        else:
            self.has_non_sif = True
            value, invalid = _xco2_measurement_for_row(row)
            if invalid is not None:
                self.xco2_invalid_count += 1
                if len(self.xco2_invalid) < 20:
                    self.xco2_invalid.append(invalid)
            (
                self.xco2_min,
                self.xco2_max,
                self.xco2_sum,
                self.xco2_count,
            ) = _update_range(value, self.xco2_min, self.xco2_max, self.xco2_sum, self.xco2_count)

    def schema_check(self) -> dict[str, Any]:
        if self.missing_count:
            return _check(
                "carbon_schema",
                "FAIL",
                "Some carbon observation rows are missing required fields.",
                missing_rows=self.missing_rows,
                missing_count=self.missing_count,
            )
        return _check(
            "carbon_schema",
            "PASS",
            "All carbon observation rows contain required fields.",
            required_fields=len(REQUIRED_CARBON_FIELDS),
        )

    def time_bucket_check(self) -> dict[str, Any]:
        if self.time_mismatch_count:
            return _check(
                "time_bucket",
                "FAIL",
                "Some time_bucket values do not match acq_time.",
                mismatches=self.time_mismatches,
                mismatch_count=self.time_mismatch_count,
            )
        return _check("time_bucket", "PASS", "All time_bucket values match acq_time.", checked_rows=self.row_count)

    def coordinate_check(self) -> dict[str, Any]:
        if self.coordinate_invalid_count:
            return _check(
                "carbon_coordinates",
                "FAIL",
                "Some carbon observation coordinates are invalid.",
                invalid_rows=self.coordinate_invalid,
                invalid_count=self.coordinate_invalid_count,
            )
        return _check("carbon_coordinates", "PASS", "All carbon observation coordinates are valid.", checked_rows=self.row_count)

    def sif_check(self) -> dict[str, Any]:
        if self.sif_invalid_count:
            return _check(
                "sif_range",
                "FAIL",
                "Some SIF values are missing or outside the expected range.",
                invalid_rows=self.sif_invalid,
                invalid_count=self.sif_invalid_count,
                expected_range=[SIF_MIN, SIF_MAX],
            )
        return _check(
            "sif_range",
            "PASS",
            "All SIF values are numeric and within the expected range.",
            min_sif=self.sif_min,
            max_sif=self.sif_max,
            avg_sif=round(self.sif_sum / self.sif_count, 6) if self.sif_count else None,
        )

    def xco2_check(self) -> dict[str, Any]:
        if self.xco2_invalid_count:
            return _check(
                "xco2_range",
                "FAIL",
                "Some XCO2 values are missing or outside the expected range.",
                invalid_rows=self.xco2_invalid,
                invalid_count=self.xco2_invalid_count,
                expected_range=[XCO2_MIN, XCO2_MAX],
            )
        return _check(
            "xco2_range",
            "PASS",
            "All XCO2 values are numeric and within the expected range.",
            min_xco2=self.xco2_min,
            max_xco2=self.xco2_max,
            avg_xco2=round(self.xco2_sum / self.xco2_count, 6) if self.xco2_count else None,
        )

    def quality_flag_check(self) -> dict[str, Any]:
        bad_count = self.quality_bad_count
        if bad_count:
            return _check(
                "carbon_quality_flag",
                "WARN",
                "Some carbon quality flags are not standard OCO-2 pass/fail values.",
                quality_counts=dict(sorted(self.quality_counts.items())),
                non_standard_count=bad_count,
            )
        return _check(
            "carbon_quality_flag",
            "PASS",
            "All carbon observations use standard quality flag values.",
            quality_counts=dict(sorted(self.quality_counts.items())),
        )

    def duplicates_check(self) -> dict[str, Any]:
        duplicates: list[dict[str, Any]] = []
        duplicate_count = 0
        for key, count in self.observation_counts.items():
            if key and count > 1:
                duplicate_count += 1
                if len(duplicates) < 20:
                    duplicates.append({"observation_id": key, "count": count})
        if duplicate_count:
            return _check(
                "carbon_duplicates",
                "WARN",
                "Some carbon observation IDs appear more than once.",
                duplicate_count=duplicate_count,
                duplicates=duplicates,
            )
        return _check(
            "carbon_duplicates",
            "PASS",
            "No duplicate carbon observation IDs were detected.",
            observation_count=len(self.observation_counts),
        )

    def footprint_check(self) -> dict[str, Any]:
        if self.footprint_invalid_count:
            return _check(
                "carbon_footprint",
                "WARN",
                "Some carbon footprint geometries are not valid GeoJSON point or polygon objects.",
                invalid_rows=self.footprint_invalid,
                invalid_count=self.footprint_invalid_count,
                present_count=self.footprint_present,
            )
        return _check(
            "carbon_footprint",
            "PASS",
            "Carbon footprint geometries are valid where present.",
            present_count=self.footprint_present,
        )

    def summary(self, checks: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "index_rows": self.row_count,
            "observation_rows": self.row_count,
            "asset_count": 0,
            "distinct_space_codes": len(self.space_codes),
            "distinct_st_codes": len(self.st_codes),
            "distinct_observations": len(self.distinct_observations),
            "quality_counts": dict(sorted(self.quality_counts.items())),
            "rows_by_product_type": dict(sorted(self.product_counts.items())),
            "rows_by_satellite": dict(sorted(self.satellite_counts.items())),
            "rows_by_time_bucket": dict(sorted(self.time_bucket_counts.items())),
            "min_xco2": self.summary_xco2_min,
            "max_xco2": self.summary_xco2_max,
            "avg_xco2": (
                round(self.summary_xco2_sum / self.summary_xco2_count, 6)
                if self.summary_xco2_count
                else None
            ),
            "min_sif": self.sif_min,
            "max_sif": self.sif_max,
            "avg_sif": round(self.sif_sum / self.sif_count, 6) if self.sif_count else None,
            "passed_checks": sum(1 for check in checks if check["status"] == "PASS"),
            "warning_checks": sum(1 for check in checks if check["status"] == "WARN"),
            "failed_checks": sum(1 for check in checks if check["status"] == "FAIL"),
        }


def _iter_jsonl(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            text = line.strip()
            if not text:
                continue
            row = json.loads(text)
            row["_line_no"] = line_no
            yield row


def _summarize(rows: Iterable[dict[str, Any]], checks: list[dict[str, Any]]) -> dict[str, Any]:
    accumulator = _CarbonQualityAccumulator()
    for row in rows:
        accumulator.observe(row)
    return accumulator.summary(checks)


def run_quality_check(args: argparse.Namespace) -> dict[str, Any]:
    run_dir = Path(args.run_dir)
    target_crs = getattr(args, "target_crs", "EPSG:4326") or "EPSG:4326"
    rows_path = run_dir / "carbon_observation_rows.jsonl"
    checks: list[dict[str, Any]] = []

    if not rows_path.exists():
        checks.append(_check("carbon_rows", "FAIL", f"carbon_observation_rows.jsonl not found under run_dir: {run_dir}"))
        return optical_quality._finalize_report({
            "status": "FAIL",
            "run_dir": str(run_dir),
            "target_crs": target_crs,
            "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "summary": _summarize([], checks),
            "checks": checks,
            "assets": [],
            "data_type": "carbon",
        }, run_dir, args)

    accumulator = _CarbonQualityAccumulator()
    for row in _iter_jsonl(rows_path):
        accumulator.observe(row)
    if accumulator.row_count == 0:
        checks.append(_check("carbon_rows", "FAIL", "carbon_observation_rows.jsonl is empty."))
        return optical_quality._finalize_report({
            "status": "FAIL",
            "run_dir": str(run_dir),
            "target_crs": target_crs,
            "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "summary": accumulator.summary(checks),
            "checks": checks,
            "assets": [],
            "data_type": "carbon",
        }, run_dir, args)

    checks.append(_check(
        "carbon_rows",
        "PASS",
        "carbon_observation_rows.jsonl was loaded.",
        row_count=accumulator.row_count,
        path=str(rows_path),
    ))
    checks.append(accumulator.schema_check())
    if not any(check["name"] == "carbon_schema" and check["status"] == "FAIL" for check in checks):
        checks.append(accumulator.time_bucket_check())
        checks.append(accumulator.coordinate_check())
        if accumulator.has_sif:
            checks.append(accumulator.sif_check())
            if accumulator.has_non_sif:
                checks.append(accumulator.xco2_check())
        else:
            checks.append(accumulator.xco2_check())
        checks.append(accumulator.quality_flag_check())
        checks.append(accumulator.duplicates_check())
        checks.append(accumulator.footprint_check())

    report = {
        "status": optical_quality._overall_status(checks),
        "run_dir": str(run_dir.resolve()),
        "target_crs": target_crs,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "summary": accumulator.summary(checks),
        "checks": checks,
        "assets": [],
        "data_type": "carbon",
    }
    return optical_quality._finalize_report(report, run_dir, args)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run quality checks for carbon satellite partition output")
    parser.add_argument("--run-dir", required=True, help="Partition run directory containing carbon_observation_rows.jsonl")
    parser.add_argument("--target-crs", default="EPSG:4326", help="Expected CRS label for report compatibility")
    parser.add_argument("--output", default="", help="Optional quality report JSON path")
    return parser.parse_args()


def main() -> None:
    report = run_quality_check(parse_args())
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
