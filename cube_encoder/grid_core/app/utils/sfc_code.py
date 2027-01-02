"""Reversible 64-bit and 128-bit Space-Filling Curve (Morton / Hilbert) ST codes.

Pure-Python implementation with zero external dependencies, accelerated via:
- 4-bit (1024-entry) Hilbert state-machine lookup tables (5 lookups for order 20, 8 for order 32)
- 8-bit (256-entry) Morton spread lookup table + SWAR compacting
- Single-pass prefix derivation for combined 64/128-bit encoding (order-20 == order-32 >> 24)
- Direct integer slicing + LRU-cached UTC timestamp parsing
"""

from __future__ import annotations

import math
import re
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any

from grid_core.app.core.enums import GridType, SfcRule, TimeGranularity
from grid_core.app.models.st_code import SfcSTCode

EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)

RULE_TO_ID: dict[str, int] = {
    "morton": 0,
    "hilbert": 1,
}
ID_TO_RULE: dict[int, str] = {v: k for k, v in RULE_TO_ID.items()}

GRID_TYPE_TO_ID: dict[str, int] = {
    "geohash": 1,
    "mgrs": 2,
    "isea4h": 3,
}
ID_TO_GRID_TYPE: dict[int, str] = {
    0: "wgs84",
    1: "geohash",
    2: "mgrs",
    3: "isea4h",
}

GRANULARITY_TO_ID: dict[str, int] = {
    "month": 1,
    "day": 2,
    "hour": 3,
    "minute": 4,
    "second": 5,
}
ID_TO_GRANULARITY: dict[int, str] = {
    0: "unknown",
    1: "month",
    2: "day",
    3: "hour",
    4: "minute",
    5: "second",
}

_GRANULARITY_FORMATS: dict[str, str] = {
    "month": "%Y%m",
    "day": "%Y%m%d",
    "hour": "%Y%m%d%H",
    "minute": "%Y%m%d%H%M",
    "second": "%Y%m%d%H%M%S",
}

SFC_128_VERSION = 1
_MAX_UTC_DAYS = (1 << 16) - 1
_MAX_UTC_SECONDS = (1 << 40) - 1
_MASK_40 = (1 << 40) - 1
_MASK_64 = (1 << 64) - 1
_MASK_128 = (1 << 128) - 1
_MAX_32 = (1 << 32) - 1
_N32_FLOAT = float(1 << 32)

_CARBON_SUFFIX_RE = re.compile(r"^(\d{8})-\d+$")
_YYYY_MM_RE = re.compile(r"^(\d{4})-(\d{2})$")
_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")


# ---------------------------------------------------------------------------
# Precomputed Lookup Tables (computed once at import in <1 ms)
# ---------------------------------------------------------------------------


def _build_morton_spread_table() -> tuple[int, ...]:
    spread = [0] * 256
    for v in range(256):
        r = 0
        for b in range(8):
            if v & (1 << b):
                r |= 1 << (2 * b)
        spread[v] = r
    return tuple(spread)


def _build_hilbert_tables() -> tuple[
    tuple[int, ...],
    tuple[int, ...],
    tuple[int, ...],
    tuple[int, ...],
    tuple[int, ...],
]:
    orient_fn = (
        lambda a, b: (a, b),
        lambda a, b: (b, a),
        lambda a, b: (1 - b, 1 - a),
        lambda a, b: (1 - a, 1 - b),
    )
    sigs = [tuple(f(a, b) for a in (0, 1) for b in (0, 1)) for f in orient_fn]

    def find_orient(fn: Any) -> int:
        sig = tuple(fn(a, b) for a in (0, 1) for b in (0, 1))
        return sigs.index(sig)

    step_next: dict[tuple[int, int, int], tuple[int, int]] = {}
    for st in range(4):
        f = orient_fn[st]
        for xb in (0, 1):
            for yb in (0, 1):
                rx, ry = f(xb, yb)
                q = (3 * rx) ^ ry
                if ry == 0:
                    if rx == 1:
                        nxt = find_orient(lambda a, b, _f=f: (1 - _f(a, b)[1], 1 - _f(a, b)[0]))
                    else:
                        nxt = find_orient(lambda a, b, _f=f: (_f(a, b)[1], _f(a, b)[0]))
                else:
                    nxt = st
                step_next[(st, xb, yb)] = (nxt, q)

    enc_d = [0] * 1024
    enc_s = [0] * 1024
    dec_x = [0] * 1024
    dec_y = [0] * 1024
    dec_s = [0] * 1024

    for st0 in range(4):
        for x4 in range(16):
            for y4 in range(16):
                st = st0
                d8 = 0
                for bit in (3, 2, 1, 0):
                    st, q = step_next[(st, (x4 >> bit) & 1, (y4 >> bit) & 1)]
                    d8 = (d8 << 2) | q
                idx = (st0 << 8) | (x4 << 4) | y4
                enc_d[idx] = d8
                enc_s[idx] = st << 8
                didx = (st0 << 8) | d8
                dec_x[didx] = x4
                dec_y[didx] = y4
                dec_s[didx] = st << 8

    return tuple(enc_d), tuple(enc_s), tuple(dec_x), tuple(dec_y), tuple(dec_s)


_M8_SPREAD = _build_morton_spread_table()
_H4_ENC_D, _H4_ENC_S, _H4_DEC_X, _H4_DEC_Y, _H4_DEC_S = _build_hilbert_tables()


# ---------------------------------------------------------------------------
# 2D Morton (Z-order) curve — supports arbitrary order in 1..32
# ---------------------------------------------------------------------------


def _morton_xy2d_32_unchecked(x: int, y: int) -> int:
    m8 = _M8_SPREAD
    return (
        ((m8[(x >> 24) & 0xFF] | (m8[(y >> 24) & 0xFF] << 1)) << 48)
        | ((m8[(x >> 16) & 0xFF] | (m8[(y >> 16) & 0xFF] << 1)) << 32)
        | ((m8[(x >> 8) & 0xFF] | (m8[(y >> 8) & 0xFF] << 1)) << 16)
        | (m8[x & 0xFF] | (m8[y & 0xFF] << 1))
    )


def _morton_xy2d_20_unchecked(x: int, y: int) -> int:
    m8 = _M8_SPREAD
    return (
        ((m8[(x >> 16) & 0xF] | (m8[(y >> 16) & 0xF] << 1)) << 32)
        | ((m8[(x >> 8) & 0xFF] | (m8[(y >> 8) & 0xFF] << 1)) << 16)
        | (m8[x & 0xFF] | (m8[y & 0xFF] << 1))
    )


def _compact1by1_32(v: int) -> int:
    v &= 0x5555555555555555
    v = (v | (v >> 1)) & 0x3333333333333333
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0F
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FF
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFF
    v = (v | (v >> 16)) & 0x00000000FFFFFFFF
    return v


def morton_xy2d(x: int, y: int, order: int) -> int:
    """Interleave 2D integer coordinates (x, y) into a 2*order-bit Morton code."""
    if not 1 <= order <= 32:
        raise ValueError(f"Morton order must be in [1, 32], got {order}")
    limit = 1 << order
    if not (0 <= x < limit and 0 <= y < limit):
        raise ValueError(f"(x, y) must be in [0, {limit - 1}], got ({x}, {y})")
    if order <= 20:
        return _morton_xy2d_20_unchecked(x, y)
    return _morton_xy2d_32_unchecked(x, y)


def morton_d2xy(d: int, order: int) -> tuple[int, int]:
    """De-interleave a 2*order-bit Morton code into 2D integer coordinates (x, y)."""
    if not 1 <= order <= 32:
        raise ValueError(f"Morton order must be in [1, 32], got {order}")
    limit = 1 << (2 * order)
    if not (0 <= d < limit):
        raise ValueError(f"Morton code must be in [0, {limit - 1}], got {d}")
    return _compact1by1_32(d), _compact1by1_32(d >> 1)


# ---------------------------------------------------------------------------
# 2D Hilbert curve — 4-bit LUT accelerated, supports order in 1..32
# ---------------------------------------------------------------------------


def _hilbert_xy2d_32_unchecked(x: int, y: int) -> int:
    enc_d = _H4_ENC_D
    enc_s = _H4_ENC_S
    idx = ((x >> 24) & 0xF0) | ((y >> 28) & 0xF)
    d = enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 20) & 0xF0) | ((y >> 24) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 16) & 0xF0) | ((y >> 20) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 12) & 0xF0) | ((y >> 16) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 8) & 0xF0) | ((y >> 12) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 4) & 0xF0) | ((y >> 8) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | (x & 0xF0) | ((y >> 4) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x & 0xF) << 4) | (y & 0xF)
    return (d << 8) | enc_d[idx]


def _hilbert_xy2d_20_unchecked(x: int, y: int) -> int:
    enc_d = _H4_ENC_D
    enc_s = _H4_ENC_S
    idx = ((x >> 12) & 0xF0) | ((y >> 16) & 0xF)
    d = enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 8) & 0xF0) | ((y >> 12) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x >> 4) & 0xF0) | ((y >> 8) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | (x & 0xF0) | ((y >> 4) & 0xF)
    d = (d << 8) | enc_d[idx]
    st = enc_s[idx]
    idx = st | ((x & 0xF) << 4) | (y & 0xF)
    return (d << 8) | enc_d[idx]


def _hilbert_d2xy_32_unchecked(d: int) -> tuple[int, int]:
    dec_x = _H4_DEC_X
    dec_y = _H4_DEC_Y
    dec_s = _H4_DEC_S
    idx = (d >> 56) & 0xFF
    x = dec_x[idx]
    y = dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 48) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 40) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 32) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 24) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 16) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 8) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | (d & 0xFF)
    return (x << 4) | dec_x[idx], (y << 4) | dec_y[idx]


def _hilbert_d2xy_20_unchecked(d: int) -> tuple[int, int]:
    dec_x = _H4_DEC_X
    dec_y = _H4_DEC_Y
    dec_s = _H4_DEC_S
    idx = (d >> 32) & 0xFF
    x = dec_x[idx]
    y = dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 24) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 16) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | ((d >> 8) & 0xFF)
    x = (x << 4) | dec_x[idx]
    y = (y << 4) | dec_y[idx]
    st = dec_s[idx]
    idx = st | (d & 0xFF)
    return (x << 4) | dec_x[idx], (y << 4) | dec_y[idx]


def hilbert_xy2d(x: int, y: int, order: int) -> int:
    """Map 2D integer coordinates (x, y) to a 2*order-bit Hilbert distance."""
    if not 1 <= order <= 32:
        raise ValueError(f"Hilbert order must be in [1, 32], got {order}")
    n = 1 << order
    if not (0 <= x < n and 0 <= y < n):
        raise ValueError(f"(x, y) must be in [0, {n - 1}], got ({x}, {y})")
    if order == 32:
        return _hilbert_xy2d_32_unchecked(x, y)
    if order == 20:
        return _hilbert_xy2d_20_unchecked(x, y)
    shift = 32 - order
    return _hilbert_xy2d_32_unchecked(x << shift, y << shift) >> (2 * shift)


def hilbert_d2xy(d: int, order: int) -> tuple[int, int]:
    """Map a 2*order-bit Hilbert distance back to 2D integer coordinates (x, y)."""
    if not 1 <= order <= 32:
        raise ValueError(f"Hilbert order must be in [1, 32], got {order}")
    limit = 1 << (2 * order)
    if not (0 <= d < limit):
        raise ValueError(f"Hilbert distance must be in [0, {limit - 1}], got {d}")
    if order == 32:
        return _hilbert_d2xy_32_unchecked(d)
    if order == 20:
        return _hilbert_d2xy_20_unchecked(d)
    shift = 32 - order
    x32, y32 = _hilbert_d2xy_32_unchecked(d << (2 * shift))
    return x32 >> shift, y32 >> shift


# ---------------------------------------------------------------------------
# Coordinate quantization & cached fast time parsing helpers
# ---------------------------------------------------------------------------


def quantize_lon_lat(lon: float, lat: float, order: int) -> tuple[int, int]:
    """Quantize WGS84 (lon, lat) onto [0, 2^order - 1]^2."""
    if not 1 <= order <= 32:
        raise ValueError(f"Quantization order must be in [1, 32], got {order}")
    lon_f = float(lon)
    lat_f = float(lat)
    if not (math.isfinite(lon_f) and math.isfinite(lat_f)):
        raise ValueError(f"Coordinates must be finite numbers, got ({lon}, {lat})")
    if lon_f < -180.0 or lon_f > 180.0:
        raise ValueError(f"Longitude must be in [-180, 180], got {lon_f}")
    if lat_f < -90.0 or lat_f > 90.0:
        raise ValueError(f"Latitude must be in [-90, 90], got {lat_f}")

    n = 1 << order
    max_idx = n - 1
    x = int(((lon_f + 180.0) / 360.0) * n)
    y = int(((lat_f + 90.0) / 180.0) * n)
    if x < 0:
        x = 0
    elif x > max_idx:
        x = max_idx
    if y < 0:
        y = 0
    elif y > max_idx:
        y = max_idx
    return x, y


def dequantize_xy(x: int, y: int, order: int) -> tuple[list[float], list[float]]:
    """Return (center [lon, lat], bbox [min_lon, min_lat, max_lon, max_lat]) for cell (x, y)."""
    inv_n = 1.0 / (1 << order)
    min_lon = -180.0 + (x * inv_n) * 360.0
    max_lon = -180.0 + ((x + 1) * inv_n) * 360.0
    min_lat = -90.0 + (y * inv_n) * 180.0
    max_lat = -90.0 + ((y + 1) * inv_n) * 180.0
    return [(min_lon + max_lon) * 0.5, (min_lat + max_lat) * 0.5], [min_lon, min_lat, max_lon, max_lat]


@lru_cache(maxsize=4096)
def _parse_time_str_to_utc(raw: str) -> datetime:
    s = raw.strip()
    if not s:
        return EPOCH_UTC

    if len(s) > 9 and s[8] == "-":
        carbon_match = _CARBON_SUFFIX_RE.match(s)
        if carbon_match:
            s = carbon_match.group(1)

    if s.isdigit():
        n = len(s)
        if n == 8:
            return datetime(int(s[0:4]), int(s[4:6]), int(s[6:8]), tzinfo=timezone.utc)
        if n == 12:
            return datetime(
                int(s[0:4]), int(s[4:6]), int(s[6:8]), int(s[8:10]), int(s[10:12]), tzinfo=timezone.utc
            )
        if n == 14:
            return datetime(
                int(s[0:4]),
                int(s[4:6]),
                int(s[6:8]),
                int(s[8:10]),
                int(s[10:12]),
                int(s[12:14]),
                tzinfo=timezone.utc,
            )
        if n == 6:
            return datetime(int(s[0:4]), int(s[4:6]), 1, tzinfo=timezone.utc)
        if n == 10:
            return datetime(int(s[0:4]), int(s[4:6]), int(s[6:8]), int(s[8:10]), tzinfo=timezone.utc)
        if n == 4:
            return datetime(int(s[0:4]), 1, 1, tzinfo=timezone.utc)

    if len(s) == 7 and s[4] == "-":
        ym_match = _YYYY_MM_RE.match(s)
        if ym_match:
            return datetime(int(ym_match.group(1)), int(ym_match.group(2)), 1, tzinfo=timezone.utc)

    iso_candidate = s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s
    try:
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError as exc:
        raise ValueError(f"Unsupported time_bucket/timestamp format: {raw!r}") from exc


@lru_cache(maxsize=4096)
def _parse_time_str_to_epoch_secs(raw: str) -> int:
    dt = _parse_time_str_to_utc(raw)
    return int((dt - EPOCH_UTC).total_seconds())


def parse_time_bucket_to_utc(time_bucket: str | datetime | None) -> datetime:
    """Safely parse time_bucket / ISO8601 / datetime into a timezone-aware UTC datetime."""
    if time_bucket is None:
        return EPOCH_UTC
    if isinstance(time_bucket, datetime):
        if time_bucket.tzinfo is None:
            return time_bucket.replace(tzinfo=timezone.utc)
        return time_bucket.astimezone(timezone.utc)
    if isinstance(time_bucket, str):
        return _parse_time_str_to_utc(time_bucket)
    return _parse_time_str_to_utc(str(time_bucket))


def _timestamp_to_epoch_secs(timestamp: datetime | str | None) -> int:
    if timestamp is None:
        return 0
    if isinstance(timestamp, str):
        return _parse_time_str_to_epoch_secs(timestamp)
    if isinstance(timestamp, datetime):
        dt = timestamp.replace(tzinfo=timezone.utc) if timestamp.tzinfo is None else timestamp.astimezone(timezone.utc)
        return int((dt - EPOCH_UTC).total_seconds())
    return _parse_time_str_to_epoch_secs(str(timestamp))


@lru_cache(maxsize=4096)
def _utc_days_to_strings(utc_days: int) -> tuple[str, str]:
    dt = EPOCH_UTC + timedelta(days=utc_days)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), dt.strftime("%Y%m%d")


def _normalize_rule(rule: str | SfcRule) -> str:
    value = rule.value if isinstance(rule, SfcRule) else str(rule).strip().lower()
    if value not in RULE_TO_ID:
        raise ValueError(f"Unsupported SFC rule: {rule!r}; expected 'morton' or 'hilbert'")
    return value


def _normalize_grid_type(grid_type: str | GridType | None) -> tuple[str, int]:
    if grid_type is None:
        return "wgs84", 0
    value = grid_type.value if isinstance(grid_type, GridType) else str(grid_type).strip().lower()
    gid = GRID_TYPE_TO_ID.get(value)
    if gid is not None:
        return value, gid
    if value in ("", "wgs84", "generic"):
        return "wgs84", 0
    raise ValueError(f"Unsupported grid_type: {grid_type!r}")


def _normalize_granularity(granularity: str | TimeGranularity | None) -> tuple[str, int]:
    if granularity is None:
        return "unknown", 0
    value = granularity.value if isinstance(granularity, TimeGranularity) else str(granularity).strip().lower()
    gid = GRANULARITY_TO_ID.get(value)
    if gid is not None:
        return value, gid
    if value in ("", "unknown"):
        return "unknown", 0
    raise ValueError(f"Unsupported time_granularity: {granularity!r}")


def _format_utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# Public SFC ST-code encode / decode API
# ---------------------------------------------------------------------------


def encode_sfc_st_code(
    lon: float,
    lat: float,
    timestamp: datetime | str | None,
    grid_type: str | GridType | None,
    grid_level: int,
    rule: str | SfcRule = "hilbert",
    bit_width: int = 64,
    time_granularity: str | TimeGranularity = "minute",
    *,
    space_code: str | None = None,
) -> SfcSTCode:
    """Encode WGS84 coordinate + UTC time + grid metadata into a 64-bit or 128-bit SFC ST code."""
    if bit_width not in (64, 128):
        raise ValueError(f"bit_width must be 64 or 128, got {bit_width}")

    rule_name = _normalize_rule(rule)
    rule_id = RULE_TO_ID[rule_name]
    grid_type_name, grid_type_id = _normalize_grid_type(grid_type)
    gran_name, gran_id = _normalize_granularity(time_granularity)
    level = int(grid_level)
    delta_seconds = _timestamp_to_epoch_secs(timestamp)

    if bit_width == 64:
        if not 0 <= level <= 31:
            raise ValueError(f"grid_level for 64-bit SFC code must be in [0, 31], got {level}")
        order = 20
        x, y = quantize_lon_lat(lon, lat, order)
        spatial_index = _morton_xy2d_20_unchecked(x, y) if rule_id == 0 else _hilbert_xy2d_20_unchecked(x, y)
        utc_days = delta_seconds // 86400
        if utc_days < 0:
            utc_days = 0
        elif utc_days > _MAX_UTC_DAYS:
            utc_days = _MAX_UTC_DAYS
        code_int = (
            (rule_id << 63)
            | ((grid_type_id & 0x3) << 61)
            | ((level & 0x1F) << 56)
            | ((utc_days & 0xFFFF) << 40)
            | (spatial_index & _MASK_40)
        )
        code_hex = f"{code_int:016x}"
        ts_iso, time_code = _utc_days_to_strings(utc_days)
        effective_gran = "day"
    else:
        if not 0 <= level <= 255:
            raise ValueError(f"grid_level for 128-bit SFC code must be in [0, 255], got {level}")
        order = 32
        x, y = quantize_lon_lat(lon, lat, order)
        spatial_index = _morton_xy2d_32_unchecked(x, y) if rule_id == 0 else _hilbert_xy2d_32_unchecked(x, y)
        utc_seconds = delta_seconds
        if utc_seconds < 0:
            utc_seconds = 0
        elif utc_seconds > _MAX_UTC_SECONDS:
            utc_seconds = _MAX_UTC_SECONDS
        code_int = (
            ((SFC_128_VERSION & 0x7) << 125)
            | ((rule_id & 0x1) << 124)
            | ((grid_type_id & 0xF) << 120)
            | ((level & 0xFF) << 112)
            | ((utc_seconds & _MASK_40) << 72)
            | ((spatial_index & _MASK_64) << 8)
            | ((gran_id & 0xF) << 4)
        )
        code_hex = f"{code_int:032x}"
        reconstructed_dt = EPOCH_UTC + timedelta(seconds=utc_seconds)
        fmt = _GRANULARITY_FORMATS.get(gran_name, "%Y%m%d%H%M%S")
        time_code = reconstructed_dt.strftime(fmt)
        ts_iso = _format_utc_iso(reconstructed_dt)
        effective_gran = gran_name

    center, bbox = dequantize_xy(x, y, order)
    return SfcSTCode(
        rule=rule_name,
        bit_width=bit_width,
        grid_type=grid_type_name,
        grid_level=level,
        spatial_index=str(spatial_index),
        center=center,
        bbox=bbox,
        timestamp=ts_iso,
        time_code=time_code,
        time_granularity=effective_gran,
        space_code=space_code,
        code_hex=code_hex,
        code_int=str(code_int),
    )


def _parse_raw_code(code: str | int, bit_width: int | None) -> tuple[int, int]:
    """Parse hex or decimal code string / int into (code_int, resolved_bit_width)."""
    if bit_width is not None and bit_width not in (64, 128):
        raise ValueError(f"bit_width must be 64 or 128, got {bit_width}")

    if isinstance(code, bool):
        raise ValueError("code cannot be a boolean")

    if isinstance(code, int):
        if code < 0:
            raise ValueError("SFC code integer must be non-negative")
        width = bit_width if bit_width is not None else (128 if code >= (1 << 64) else 64)
        if code >= (1 << width):
            raise ValueError(f"SFC code exceeds {width}-bit unsigned range")
        return code, width

    raw = str(code).strip()
    if not raw:
        raise ValueError("SFC code cannot be empty")

    explicit_hex = raw.startswith(("0x", "0X"))
    body = raw[2:] if explicit_hex else raw
    if not body or not _HEX_RE.match(body):
        raise ValueError(f"Invalid SFC code characters: {code!r}")

    has_hex_letters = not body.isdigit()

    if explicit_hex or has_hex_letters:
        val = int(body, 16)
        if bit_width is not None:
            width = bit_width
        elif len(body) > 16 or val >= (1 << 64):
            width = 128
        else:
            width = 64
    else:
        if len(body) == 32 and (bit_width is None or bit_width == 128):
            val = int(body, 16)
            width = 128
        elif len(body) == 16 and (bit_width is None or bit_width == 64):
            val = int(body, 16)
            width = 64
        else:
            val = int(body, 10)
            if bit_width is not None:
                width = bit_width
            else:
                width = 128 if val >= (1 << 64) else 64

    if val < 0 or val >= (1 << width):
        raise ValueError(f"SFC code value out of range for {width}-bit integer")
    return val, width


def decode_sfc_st_code(code: str | int, bit_width: int | None = None) -> SfcSTCode:
    """Decode a 64-bit or 128-bit SFC ST code (hex string, decimal string, or int)."""
    val, width = _parse_raw_code(code, bit_width)

    if width == 64:
        rule_id = (val >> 63) & 0x1
        grid_type_id = (val >> 61) & 0x3
        level = (val >> 56) & 0x1F
        utc_days = (val >> 40) & 0xFFFF
        spatial_index = val & _MASK_40
        order = 20
        x, y = (
            (_compact1by1_32(spatial_index), _compact1by1_32(spatial_index >> 1))
            if rule_id == 0
            else _hilbert_d2xy_20_unchecked(spatial_index)
        )
        ts_iso, time_code = _utc_days_to_strings(utc_days)
        gran_name = "day"
        code_hex = f"{val:016x}"
    else:
        version = (val >> 125) & 0x7
        if version != SFC_128_VERSION:
            raise ValueError(f"Unsupported 128-bit SFC version: {version} (expected {SFC_128_VERSION})")
        rule_id = (val >> 124) & 0x1
        grid_type_id = (val >> 120) & 0xF
        level = (val >> 112) & 0xFF
        utc_seconds = (val >> 72) & _MASK_40
        spatial_index = (val >> 8) & _MASK_64
        gran_id = (val >> 4) & 0xF
        order = 32
        x, y = (
            (_compact1by1_32(spatial_index), _compact1by1_32(spatial_index >> 1))
            if rule_id == 0
            else _hilbert_d2xy_32_unchecked(spatial_index)
        )
        dt = EPOCH_UTC + timedelta(seconds=utc_seconds)
        gran_name = ID_TO_GRANULARITY.get(gran_id, "unknown")
        fmt = _GRANULARITY_FORMATS.get(gran_name, "%Y%m%d%H%M%S")
        time_code = dt.strftime(fmt)
        ts_iso = _format_utc_iso(dt)
        code_hex = f"{val:032x}"

    rule_name = ID_TO_RULE[rule_id]
    grid_type_name = ID_TO_GRID_TYPE.get(grid_type_id, "wgs84")
    center, bbox = dequantize_xy(x, y, order)

    return SfcSTCode(
        rule=rule_name,
        bit_width=width,
        grid_type=grid_type_name,
        grid_level=level,
        spatial_index=str(spatial_index),
        center=center,
        bbox=bbox,
        timestamp=ts_iso,
        time_code=time_code,
        time_granularity=gran_name,
        space_code=None,
        code_hex=code_hex,
        code_int=str(val),
    )


def _encode_all_sfc_tuple(
    lon: float,
    lat: float,
    timestamp: datetime | str | None,
    grid_type: str | GridType | None,
    grid_level: int,
    time_granularity: str | TimeGranularity = "minute",
) -> tuple[int, int, str, str]:
    """Single-pass order-32 encode deriving order-20 via exact >>24 bit prefix."""
    _, grid_type_id = _normalize_grid_type(grid_type)
    _, gran_id = _normalize_granularity(time_granularity)
    level = int(grid_level)
    if not 0 <= level <= 31:
        raise ValueError(f"grid_level must be in [0, 31] for combined 64/128-bit encoding, got {level}")

    lon_f = float(lon)
    lat_f = float(lat)
    if not (math.isfinite(lon_f) and math.isfinite(lat_f)):
        raise ValueError(f"Coordinates must be finite numbers, got ({lon}, {lat})")
    if lon_f < -180.0 or lon_f > 180.0:
        raise ValueError(f"Longitude must be in [-180, 180], got {lon_f}")
    if lat_f < -90.0 or lat_f > 90.0:
        raise ValueError(f"Latitude must be in [-90, 90], got {lat_f}")

    x32 = int(((lon_f + 180.0) / 360.0) * _N32_FLOAT)
    if x32 < 0:
        x32 = 0
    elif x32 > _MAX_32:
        x32 = _MAX_32
    y32 = int(((lat_f + 90.0) / 180.0) * _N32_FLOAT)
    if y32 < 0:
        y32 = 0
    elif y32 > _MAX_32:
        y32 = _MAX_32

    delta_seconds = _timestamp_to_epoch_secs(timestamp)
    utc_days = delta_seconds // 86400
    if utc_days < 0:
        utc_days = 0
    elif utc_days > _MAX_UTC_DAYS:
        utc_days = _MAX_UTC_DAYS
    utc_seconds = delta_seconds
    if utc_seconds < 0:
        utc_seconds = 0
    elif utc_seconds > _MAX_UTC_SECONDS:
        utc_seconds = _MAX_UTC_SECONDS

    m32 = _morton_xy2d_32_unchecked(x32, y32)
    h32 = _hilbert_xy2d_32_unchecked(x32, y32)

    prefix64 = ((grid_type_id & 0x3) << 61) | ((level & 0x1F) << 56) | ((utc_days & 0xFFFF) << 40)
    morton_64 = prefix64 | (m32 >> 24)
    hilbert_64 = (1 << 63) | prefix64 | (h32 >> 24)

    prefix128 = (
        ((SFC_128_VERSION & 0x7) << 125)
        | ((grid_type_id & 0xF) << 120)
        | ((level & 0xFF) << 112)
        | ((utc_seconds & _MASK_40) << 72)
    )
    suffix128 = (gran_id & 0xF) << 4
    morton_128 = prefix128 | (m32 << 8) | suffix128
    hilbert_128 = prefix128 | (1 << 124) | (h32 << 8) | suffix128

    return morton_64, hilbert_64, f"{morton_128:032x}", f"{hilbert_128:032x}"


def encode_all_sfc_codes(
    lon: float,
    lat: float,
    timestamp: datetime | str | None,
    grid_type: str | GridType | None,
    grid_level: int,
    time_granularity: str | TimeGranularity = "minute",
) -> dict[str, int | str]:
    """Compute all 4 SFC codes (64/128-bit x Morton/Hilbert) in one optimized pass."""
    m64, h64, m128, h128 = _encode_all_sfc_tuple(
        lon, lat, timestamp, grid_type, grid_level, time_granularity=time_granularity
    )
    return {
        "morton_code_64": m64,
        "hilbert_code_64": h64,
        "morton_code_128": m128,
        "hilbert_code_128": h128,
    }


def safe_encode_all_sfc_codes(
    lon: Any,
    lat: Any,
    timestamp: Any,
    grid_type: Any,
    grid_level: Any,
    time_granularity: str | TimeGranularity = "day",
) -> tuple[int | None, int | None, str | None, str | None]:
    """Fault-tolerant helper for ingest/backfill paths; returns 4 Nones on invalid input."""
    try:
        if lon is None or lat is None or grid_level is None:
            return None, None, None, None
        return _encode_all_sfc_tuple(
            lon, lat, timestamp, grid_type, grid_level, time_granularity=time_granularity
        )
    except Exception:
        return None, None, None, None
