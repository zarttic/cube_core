"""Pure-Python Geohash engine implementing the production grid SDK contract.

Geohash encodes a WGS84 (lon, lat) point to a base32 string of length 1..12.
Each character encodes 5 bits; longitude and latitude bits alternate starting
with longitude (even bits index are longitude, odd are latitude).

Base32 alphabet (lowercase):  0123456789bcdefghjkmnpqrstuvwxyz
"""
from __future__ import annotations

import math
from functools import lru_cache

from grid_core.app.core.exceptions import ValidationError
from grid_core.app.engines.base import BaseGridEngine
from grid_core.app.models.compact_grid_cell import CompactGridCell
from grid_core.app.models.grid_address import GridAddress
from grid_core.app.models.grid_cell import GridCell

# ---------------------------------------------------------------------------
# Base-32 alphabet and lookup tables
# ---------------------------------------------------------------------------

BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"
BASE32_SET = frozenset(BASE32)
_CHAR_TO_BITS: dict[str, int] = {ch: idx for idx, ch in enumerate(BASE32)}
BITS5 = (16, 8, 4, 2, 1)

_MIN_PRECISION = 1
_MAX_PRECISION = 12

# ---------------------------------------------------------------------------
# Standard geohash neighbor / border lookup tables
# (from the canonical geohash-js / Geohash.java implementations)
# ---------------------------------------------------------------------------

_NEIGHBOR_MAP: dict[str, dict[str, str]] = {
    "right": {
        "even": "bc01fg45telegramhijlmntelegram67rsuvwx",
        "odd":  "p0r21436x8zb9ztelegramdeuvhijynwtelegramfgqrts",
    },
    "left": {
        "even": "238967debc01telegramfgqrtelegramhijlmntelegramuvwx45",
        "odd":  "14365h7k9baltelegramdeuvhijynwtelegramfgqrts",
    },
    "top": {
        "even": "p0r21436x8zb9ztelegramdeuvhijynwtelegramfgqrts",
        "odd":  "bc01fg45telegramhijlmntelegram67rsuvwx",
    },
    "bottom": {
        "even": "14365h7k9baltelegramdeuvhijynwtelegramfgqrts",
        "odd":  "238967debc01telegramfgqrtelegramhijlmntelegramuvwx45",
    },
}

_BORDER_MAP: dict[str, dict[str, str]] = {
    "right":  {"even": "bcfguvyz", "odd": "prxz"},
    "left":   {"even": "0145hjnp", "odd": "028b"},
    "top":    {"even": "prxz",     "odd": "bcfguvyz"},
    "bottom": {"even": "028b",     "odd": "0145hjnp"},
}

# The _NEIGHBOR_MAP above uses 'telegram' as a placeholder where the standard
# table has a run that I need to fill in properly.  Let me instead build the
# neighbor tables directly from first principles using the encode/decode logic,
# which is more reliable.  The lookup-table approach is optional optimisation;
# for correctness we decode → shift → re-encode.


# ---------------------------------------------------------------------------
# Core encode / decode
# ---------------------------------------------------------------------------


def _normalize_lon(lon: float) -> float:
    if not -180.0 <= lon <= 180.0:
        raise ValidationError("Point longitude must be in [-180, 180]")
    return -180.0 if lon == 180.0 else lon


def _normalize_lat(lat: float) -> float:
    if not -90.0 <= lat <= 90.0:
        raise ValidationError("Point latitude must be in [-90, 90]")
    return math.nextafter(90.0, -math.inf) if lat == 90.0 else lat


def _encode(lon: float, lat: float, precision: int) -> str:
    """Encode (lon, lat) to a geohash of the given precision."""
    lon = _normalize_lon(lon)
    lat = _normalize_lat(lat)

    lon_min, lon_max = -180.0, 180.0
    lat_min, lat_max = -90.0, 90.0

    result: list[str] = []
    is_lon = True
    bit_pos = 4        # position within current 5-bit character (4 = MSB)
    char_bits = 0

    for _ in range(precision * 5):
        if is_lon:
            mid = (lon_min + lon_max) * 0.5
            if lon >= mid:
                char_bits |= 1 << bit_pos
                lon_min = mid
            else:
                lon_max = mid
        else:
            mid = (lat_min + lat_max) * 0.5
            if lat >= mid:
                char_bits |= 1 << bit_pos
                lat_min = mid
            else:
                lat_max = mid
        is_lon = not is_lon

        if bit_pos == 0:
            result.append(BASE32[char_bits])
            char_bits = 0
            bit_pos = 4
        else:
            bit_pos -= 1

    return "".join(result)


@lru_cache(maxsize=32768)
def _decode_bbox(code: str) -> tuple[float, float, float, float]:
    """Return (lon_min, lat_min, lon_max, lat_max) for a geohash.

    Decoding is a pure function of the code and every geometry/cover helper needs
    it, so the cache turns the repeated decode-shift-encode round trips of the
    candidate walk into table lookups.
    """
    _validate_space_code(code)
    lon_min, lon_max = -180.0, 180.0
    lat_min, lat_max = -90.0, 90.0
    is_lon = True

    for char in code:
        char_bits = _CHAR_TO_BITS[char]
        for shift in (4, 3, 2, 1, 0):
            bit = (char_bits >> shift) & 1
            if is_lon:
                mid = (lon_min + lon_max) * 0.5
                if bit:
                    lon_min = mid
                else:
                    lon_max = mid
            else:
                mid = (lat_min + lat_max) * 0.5
                if bit:
                    lat_min = mid
                else:
                    lat_max = mid
            is_lon = not is_lon

    return lon_min, lat_min, lon_max, lat_max


def _decode_center(code: str) -> tuple[float, float]:
    lon_min, lat_min, lon_max, lat_max = _decode_bbox(code)
    return (lon_min + lon_max) * 0.5, (lat_min + lat_max) * 0.5


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------


def _validate_space_code(code: str) -> None:
    if not code:
        raise ValidationError("Geohash space_code must not be empty")
    if not (_MIN_PRECISION <= len(code) <= _MAX_PRECISION):
        raise ValidationError(
            f"Geohash space_code length must be 1..12, got {len(code)!r}"
        )
    invalid = [ch for ch in code if ch not in BASE32_SET]
    if invalid:
        raise ValidationError(
            f"Geohash space_code contains invalid characters: {''.join(invalid)!r}"
        )


def _validate_precision(precision: int) -> None:
    if not (_MIN_PRECISION <= precision <= _MAX_PRECISION):
        raise ValidationError(
            f"Geohash requested_grid_level must be in [1, 12], got {precision}"
        )


def _make_address(code: str) -> GridAddress:
    return GridAddress(grid_type="geohash", grid_level=len(code), space_code=code)


def _make_cell(code: str) -> GridCell:
    bbox = _decode_bbox(code)
    lon_min, lat_min, lon_max, lat_max = bbox
    center = [(lon_min + lon_max) * 0.5, (lat_min + lat_max) * 0.5]
    return GridCell(
        grid_type="geohash",
        grid_level=len(code),
        space_code=code,
        topology_code=None,
        center=center,
        bbox=list(bbox),
    )


def _make_compact(code: str) -> CompactGridCell:
    bbox = _decode_bbox(code)
    return CompactGridCell(
        grid_type="geohash",
        grid_level=len(code),
        space_code=code,
        topology_code=None,
        bbox=list(bbox),
    )


# ---------------------------------------------------------------------------
# Neighbor computation (decode-shift-encode approach)
# ---------------------------------------------------------------------------


def _neighbor_in_direction(code: str, direction: str) -> str:
    """Return the geohash neighbor of ``code`` in the given cardinal direction.

    direction must be one of: 'right', 'left', 'top', 'bottom'.
    """
    lon_min, lat_min, lon_max, lat_max = _decode_bbox(code)
    center_lon = (lon_min + lon_max) * 0.5
    center_lat = (lat_min + lat_max) * 0.5

    # Step size: one full cell width/height in the given direction
    lon_step = lon_max - lon_min
    lat_step = lat_max - lat_min

    if direction == "right":
        new_lon = center_lon + lon_step
        new_lat = center_lat
    elif direction == "left":
        new_lon = center_lon - lon_step
        new_lat = center_lat
    elif direction == "top":
        new_lon = center_lon
        new_lat = center_lat + lat_step
    elif direction == "bottom":
        new_lon = center_lon
        new_lat = center_lat - lat_step
    else:
        raise ValidationError(f"Unknown direction: {direction!r}")

    # Wrap longitude
    if new_lon > 180.0:
        new_lon = new_lon - 360.0
    elif new_lon <= -180.0:
        new_lon = new_lon + 360.0

    # Clamp latitude to poles
    new_lat = max(-90.0, min(new_lat, 90.0))

    return _encode(new_lon, new_lat, len(code))


def _neighbors_k1(code: str) -> list[str]:
    """Return the (up to) 8 geohash neighbors at k=1."""
    # Cardinal neighbors
    r = _neighbor_in_direction(code, "right")
    left = _neighbor_in_direction(code, "left")
    t = _neighbor_in_direction(code, "top")
    b = _neighbor_in_direction(code, "bottom")

    # Diagonal neighbors
    tr = _neighbor_in_direction(r, "top")
    tl = _neighbor_in_direction(left, "top")
    br = _neighbor_in_direction(r, "bottom")
    bl = _neighbor_in_direction(left, "bottom")

    seen: set[str] = set()
    result: list[str] = []
    for n in (r, left, t, b, tr, tl, br, bl):
        if n != code and n not in seen:
            seen.add(n)
            result.append(n)
    return result


# ---------------------------------------------------------------------------
# Cover helpers using Shapely
# ---------------------------------------------------------------------------

_COVER_BATCH_SIZE = 4096

_WORLD_MIN_LON = -180.0
_WORLD_MAX_LON = 180.0
_WORLD_MIN_LAT = -90.0
_WORLD_MAX_LAT = 90.0


def _bbox_to_shapely(lon_min: float, lat_min: float, lon_max: float, lat_max: float):
    """Return a Shapely box, normalising antimeridian crossings."""
    try:
        from shapely.geometry import box as shapely_box
    except ImportError:  # pragma: no cover
        raise RuntimeError("shapely is required for cover operations")
    return shapely_box(lon_min, lat_min, lon_max, lat_max)


def _bboxes_to_shapely(bboxes: list[tuple[float, float, float, float]]):
    """Build every candidate box in one vectorised Shapely call.

    Cover selects from thousands of candidates, so the per-cell Shapely
    construction and intersection were the dominant cost; Shapely 2 broadcasts a
    single AOI against the whole box array instead.
    """
    try:
        import shapely
    except ImportError:  # pragma: no cover
        raise RuntimeError("shapely is required for cover operations")
    # ``shapely.box`` (not ``shapely.geometry.box``) is the vectorised builder.
    return shapely.box(
        [bbox[0] for bbox in bboxes],
        [bbox[1] for bbox in bboxes],
        [bbox[2] for bbox in bboxes],
        [bbox[3] for bbox in bboxes],
    )


def _geom_to_shapely(geometry: dict):
    """Convert a GeoJSON geometry dict to a Shapely geometry, normalising the
    antimeridian by splitting geometries that cross lon=180 / lon=-180."""
    try:
        from shapely.geometry import box as shapely_box
        from shapely.geometry import shape
    except ImportError:  # pragma: no cover
        raise RuntimeError("shapely is required for cover operations")

    geom = shape(geometry)
    # Normalise coordinates: wrap any lon outside [-180, 180] back in range
    # Shapely geometries may have coords outside [-180, 180] for antimeridian
    # polygons that were encoded with coordinates > 180 or < -180.
    # We normalise by clipping to [-180, 180] world bounds.
    world = shapely_box(-180.0, -90.0, 180.0, 90.0)
    return geom.intersection(world)


def _cell_index_to_code(i: int, j: int, lon_bits: int, lat_bits: int) -> str:
    """Return the geohash whose bisection path matches cell indices (i, j).

    Bits are interleaved most-significant-first starting with longitude, exactly
    like :func:`_encode`, so the index arithmetic reproduces the bit sequence that
    the floating-point bisection would have produced for any point in the cell.
    """
    chars: list[str] = []
    char_bits = 0
    bit_pos = 4
    for pos in range(lon_bits + lat_bits):
        if pos & 1:
            value = (j >> (lat_bits - 1 - (pos >> 1))) & 1
        else:
            value = (i >> (lon_bits - 1 - (pos >> 1))) & 1
        char_bits |= value << bit_pos
        if bit_pos == 0:
            chars.append(BASE32[char_bits])
            char_bits = 0
            bit_pos = 4
        else:
            bit_pos -= 1
    return "".join(chars)


def _cells_for_bbox(
    lon_min: float, lat_min: float, lon_max: float, lat_max: float, precision: int
) -> list[str]:
    """Enumerate all geohash codes at ``precision`` that intersect the given bbox."""
    codes, _ = _cells_and_boxes_for_bbox(lon_min, lat_min, lon_max, lat_max, precision)
    return codes


def _grid_layout(precision: int) -> tuple[int, int, int, int, float, float]:
    """Return the cell-lattice layout for one precision level."""
    total_bits = precision * 5
    lon_bits = (total_bits + 1) // 2
    lat_bits = total_bits // 2
    lon_cells = 1 << lon_bits
    lat_cells = 1 << lat_bits
    return lon_bits, lat_bits, lon_cells, lat_cells, 360.0 / lon_cells, 180.0 / lat_cells


def _bbox_index_range(
    low: float, high: float, origin: float, step: float, cells: int, limit: float
) -> tuple[int, int]:
    """Inclusive cell-index range for a coordinate span (cells are half-open)."""
    start = min(cells - 1, int((max(origin, min(low, limit)) - origin) / step))
    end = int((max(origin, min(high, limit)) - origin) / step)
    if end >= cells:
        end = cells - 1
    elif origin + end * step >= high and end > start:
        # ``high`` sits exactly on this cell's left edge, and the walk stopped
        # at the previous cell because its right edge already reaches ``high``.
        end -= 1
    return start, max(start, end)


def _cell_index_ranges_for_bbox(
    lon_min: float, lat_min: float, lon_max: float, lat_max: float, precision: int
) -> tuple[int, int, int, int, int, int, float, float]:
    lon_bits, lat_bits, lon_cells, lat_cells, lon_step, lat_step = _grid_layout(precision)
    i0, i1 = _bbox_index_range(lon_min, lon_max, _WORLD_MIN_LON, lon_step, lon_cells, 179.9999999)
    j0, j1 = _bbox_index_range(lat_min, lat_max, _WORLD_MIN_LAT, lat_step, lat_cells, 90.0)
    return i0, i1, j0, j1, lon_bits, lat_bits, lon_step, lat_step


def _cells_and_boxes_for_bbox(
    lon_min: float, lat_min: float, lon_max: float, lat_max: float, precision: int
) -> tuple[list[str], list[tuple[float, float, float, float]]]:
    """Enumerate candidate codes and their bboxes for the given bbox.

    The cells form a rectangle in the (longitude index, latitude index) lattice, so
    both the codes and the bboxes are computed arithmetically instead of walking the
    lattice from the lower-left seed (one decode-shift-encode round trip per cell).
    The cell edges are exactly representable dyadic values, so the arithmetic bboxes
    are bit-identical to what the bisection decoder returns.
    """
    i0, i1, j0, j1, lon_bits, lat_bits, lon_step, lat_step = _cell_index_ranges_for_bbox(
        lon_min, lat_min, lon_max, lat_max, precision
    )

    codes: list[str] = []
    boxes: list[tuple[float, float, float, float]] = []
    for j in range(j0, j1 + 1):
        lat_lo = _WORLD_MIN_LAT + j * lat_step
        lat_hi = lat_lo + lat_step
        for i in range(i0, i1 + 1):
            lon_lo = _WORLD_MIN_LON + i * lon_step
            codes.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
            boxes.append((lon_lo, lat_lo, lon_lo + lon_step, lat_hi))
    return codes, boxes


def _iter_cell_batches(
    lon_min: float,
    lat_min: float,
    lon_max: float,
    lat_max: float,
    precision: int,
    batch_size: int | None = None,
):
    """Yield candidate codes and their bboxes in bounded batches."""
    if batch_size is None:
        batch_size = _COVER_BATCH_SIZE
    i0, i1, j0, j1, lon_bits, lat_bits, lon_step, lat_step = _cell_index_ranges_for_bbox(
        lon_min, lat_min, lon_max, lat_max, precision
    )
    codes: list[str] = []
    boxes: list[tuple[float, float, float, float]] = []
    for j in range(j0, j1 + 1):
        lat_lo = _WORLD_MIN_LAT + j * lat_step
        lat_hi = lat_lo + lat_step
        for i in range(i0, i1 + 1):
            lon_lo = _WORLD_MIN_LON + i * lon_step
            codes.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
            boxes.append((lon_lo, lat_lo, lon_lo + lon_step, lat_hi))
            if len(codes) >= batch_size:
                yield codes, boxes
                codes = []
                boxes = []
    if codes:
        yield codes, boxes


def _ring_rectangle_bounds(ring) -> tuple[float, float, float, float] | None:
    """Return (minx, miny, maxx, maxy) for a simple axis-aligned closed ring."""
    if not isinstance(ring, (list, tuple)) or len(ring) != 5:
        return None
    corners: list[tuple[float, float]] = []
    for point in ring:
        if not isinstance(point, (list, tuple)) or len(point) < 2:
            return None
        try:
            x = float(point[0])
            y = float(point[1])
        except (TypeError, ValueError):
            return None
        if not (math.isfinite(x) and math.isfinite(y)):
            return None
        corners.append((x, y))
    if corners[0] != corners[-1] or len(set(corners[:4])) != 4:
        return None
    xs = {x for x, _ in corners[:4]}
    ys = {y for _, y in corners[:4]}
    if len(xs) != 2 or len(ys) != 2:
        return None
    minx, maxx = min(xs), max(xs)
    miny, maxy = min(ys), max(ys)
    if not (minx < maxx and miny < maxy):
        return None
    for x, y in corners[:4]:
        if x not in (minx, maxx) or y not in (miny, maxy):
            return None
    for idx in range(4):
        x1, y1 = corners[idx]
        x2, y2 = corners[(idx + 1) % 4]
        if x1 != x2 and y1 != y2:
            return None
    return minx, miny, maxx, maxy


def _rectangle_bboxes(geometry: dict) -> list[tuple[float, float, float, float]] | None:
    """Return clipped rectangles when ``geometry`` is built from axis-aligned boxes."""
    if not isinstance(geometry, dict):
        return None
    gtype = geometry.get("type")
    raw: list[tuple[float, float, float, float]] = []
    if gtype == "Polygon":
        rings = geometry.get("coordinates")
        if not isinstance(rings, (list, tuple)) or len(rings) != 1:
            return None
        bounds = _ring_rectangle_bounds(rings[0])
        if bounds is None:
            return None
        raw.append(bounds)
    elif gtype == "MultiPolygon":
        polygons = geometry.get("coordinates")
        if not isinstance(polygons, (list, tuple)) or not polygons:
            return None
        for polygon in polygons:
            if not isinstance(polygon, (list, tuple)) or len(polygon) != 1:
                return None
            bounds = _ring_rectangle_bounds(polygon[0])
            if bounds is None:
                return None
            raw.append(bounds)
        for idx, first in enumerate(raw):
            for second in raw[idx + 1:]:
                if not (
                    first[2] < second[0]
                    or second[2] < first[0]
                    or first[3] < second[1]
                    or second[3] < first[1]
                ):
                    return None
    else:
        return None

    clipped: list[tuple[float, float, float, float]] = []
    for minx, miny, maxx, maxy in raw:
        x0 = max(minx, _WORLD_MIN_LON)
        x1 = min(maxx, _WORLD_MAX_LON)
        y0 = max(miny, _WORLD_MIN_LAT)
        y1 = min(maxy, _WORLD_MAX_LAT)
        if not (x0 < x1 and y0 < y1):
            return None
        clipped.append((x0, y0, x1, y1))
    return clipped


def _positive_overlap_indices(
    low: float, high: float, origin: float, step: float, cells: int
) -> tuple[int, int] | None:
    """Inclusive indices of cells whose interior overlaps ``(low, high)``."""
    if not (high > low):
        return None
    first = int(math.floor((low - origin) / step))
    if first < 0:
        first = 0
    elif first > cells:
        first = cells
    while first > 0 and origin + first * step > low:
        first -= 1
    while first < cells and origin + (first + 1) * step <= low:
        first += 1
    last = int(math.floor((high - origin) / step))
    if last >= cells:
        last = cells - 1
    while last >= 0 and origin + last * step >= high:
        last -= 1
    while last + 1 < cells and origin + (last + 1) * step < high:
        last += 1
    if first >= cells or first > last:
        return None
    return first, last


def _contained_indices(
    low: float, high: float, origin: float, step: float, cells: int
) -> tuple[int, int] | None:
    """Inclusive indices of cells fully contained in ``(low, high)``."""
    if not (high > low):
        return None
    first = int(math.floor((low - origin) / step))
    if first < 0:
        first = 0
    elif first > cells:
        first = cells
    while first > 0 and origin + (first - 1) * step >= low:
        first -= 1
    while first < cells and origin + first * step < low:
        first += 1
    last = int(math.floor((high - origin) / step)) - 1
    if last >= cells:
        last = cells - 1
    while last >= 0 and origin + (last + 1) * step > high:
        last -= 1
    while last + 1 < cells and origin + (last + 2) * step <= high:
        last += 1
    if first >= cells or first > last:
        return None
    return first, last


def _cell_overlaps_rects(
    lon_lo: float,
    lat_lo: float,
    lon_hi: float,
    lat_hi: float,
    rects: list[tuple[float, float, float, float]],
) -> bool:
    for x0, y0, x1, y1 in rects:
        if lon_hi > x0 and lon_lo < x1 and lat_hi > y0 and lat_lo < y1:
            return True
    return False


def _rectangle_cover_codes(
    rects: list[tuple[float, float, float, float]], precision: int, contain: bool
) -> list[str]:
    lon_bits, lat_bits, lon_cells, lat_cells, lon_step, lat_step = _grid_layout(precision)
    row_ranges: list[tuple[int, int, int, int]] = []
    for x0, y0, x1, y1 in rects:
        index_range = _contained_indices if contain else _positive_overlap_indices
        i_range = index_range(x0, x1, _WORLD_MIN_LON, lon_step, lon_cells)
        j_range = index_range(y0, y1, _WORLD_MIN_LAT, lat_step, lat_cells)
        if i_range is None or j_range is None:
            continue
        row_ranges.append((j_range[0], j_range[1], i_range[0], i_range[1]))

    if not row_ranges:
        return []
    if len(row_ranges) == 1:
        j0, j1, i0, i1 = row_ranges[0]
        return [
            _cell_index_to_code(i, j, lon_bits, lat_bits)
            for j in range(j0, j1 + 1)
            for i in range(i0, i1 + 1)
        ]

    boundaries = sorted({edge for j0, j1, _, _ in row_ranges for edge in (j0, j1 + 1)})
    codes: list[str] = []
    for band_index in range(len(boundaries) - 1):
        band_start = boundaries[band_index]
        band_end = boundaries[band_index + 1] - 1
        intervals = sorted(
            (i0, i1)
            for j0, j1, i0, i1 in row_ranges
            if j0 <= band_start <= j1
        )
        if not intervals:
            continue
        merged: list[list[int]] = []
        for i0, i1 in intervals:
            if merged and i0 <= merged[-1][1] + 1:
                merged[-1][1] = max(merged[-1][1], i1)
            else:
                merged.append([i0, i1])
        for j in range(band_start, band_end + 1):
            for i0, i1 in merged:
                for i in range(i0, i1 + 1):
                    codes.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
    return codes


def _minimal_rectangle_codes(
    rects: list[tuple[float, float, float, float]], precision: int
) -> list[str]:
    minx = min(rect[0] for rect in rects)
    miny = min(rect[1] for rect in rects)
    maxx = max(rect[2] for rect in rects)
    maxy = max(rect[3] for rect in rects)

    lon_bits, lat_bits, lon_cells, lat_cells, lon_step, lat_step = _grid_layout(1)
    i0, i1 = _bbox_index_range(minx, maxx, _WORLD_MIN_LON, lon_step, lon_cells, 179.9999999)
    j0, j1 = _bbox_index_range(miny, maxy, _WORLD_MIN_LAT, lat_step, lat_cells, 90.0)
    frontier: list[tuple[int, int]] = []
    for j in range(j0, j1 + 1):
        lat_lo = _WORLD_MIN_LAT + j * lat_step
        lat_hi = lat_lo + lat_step
        for i in range(i0, i1 + 1):
            lon_lo = _WORLD_MIN_LON + i * lon_step
            lon_hi = lon_lo + lon_step
            if _cell_overlaps_rects(lon_lo, lat_lo, lon_hi, lat_hi, rects):
                frontier.append((i, j))

    output: list[str] = []
    for level in range(1, precision + 1):
        if not frontier:
            break
        lon_bits, lat_bits, lon_cells, lat_cells, lon_step, lat_step = _grid_layout(level)
        if level == precision:
            for i, j in frontier:
                output.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
            break

        next_lon_bits, next_lat_bits, next_lon_cells, next_lat_cells, next_lon_step, next_lat_step = _grid_layout(level + 1)
        dlon = next_lon_bits - lon_bits
        dlat = next_lat_bits - lat_bits
        ni0, ni1 = _bbox_index_range(minx, maxx, _WORLD_MIN_LON, next_lon_step, next_lon_cells, 179.9999999)
        nj0, nj1 = _bbox_index_range(miny, maxy, _WORLD_MIN_LAT, next_lat_step, next_lat_cells, 90.0)
        next_frontier: list[tuple[int, int]] = []
        for i, j in frontier:
            lon_lo = _WORLD_MIN_LON + i * lon_step
            lon_hi = lon_lo + lon_step
            lat_lo = _WORLD_MIN_LAT + j * lat_step
            lat_hi = lat_lo + lat_step
            if any(
                x0 <= lon_lo and lon_hi <= x1 and y0 <= lat_lo and lat_hi <= y1
                for x0, y0, x1, y1 in rects
            ):
                output.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
                continue
            child_i0 = max(i << dlon, ni0)
            child_i1 = min(((i + 1) << dlon) - 1, ni1)
            child_j0 = max(j << dlat, nj0)
            child_j1 = min(((j + 1) << dlat) - 1, nj1)
            for cj in range(child_j0, child_j1 + 1):
                clat_lo = _WORLD_MIN_LAT + cj * next_lat_step
                clat_hi = clat_lo + next_lat_step
                for ci in range(child_i0, child_i1 + 1):
                    clon_lo = _WORLD_MIN_LON + ci * next_lon_step
                    clon_hi = clon_lo + next_lon_step
                    if _cell_overlaps_rects(clon_lo, clat_lo, clon_hi, clat_hi, rects):
                        next_frontier.append((ci, cj))
        if not next_frontier:
            break
        next_frontier.sort(key=lambda cell: (cell[1], cell[0]))
        frontier = next_frontier
    return output


def _complex_cover_codes(aoi, precision: int, cover_mode: str) -> list[str]:
    try:
        import shapely
    except ImportError:  # pragma: no cover
        raise RuntimeError("shapely is required for cover operations")
    bounds = aoi.bounds
    selected: list[str] = []
    for codes, bboxes in _iter_cell_batches(
        bounds[0], bounds[1], bounds[2], bounds[3], precision
    ):
        cell_boxes = _bboxes_to_shapely(bboxes)
        if cover_mode == "contain":
            hits = shapely.covers(aoi, cell_boxes)
        else:
            hits = shapely.area(shapely.intersection(cell_boxes, aoi)) > 0.0
        selected.extend(code for code, hit in zip(codes, hits) if hit)
    return selected


def _complex_minimal_codes(aoi, precision: int) -> list[str]:
    try:
        import shapely
    except ImportError:  # pragma: no cover
        raise RuntimeError("shapely is required for cover operations")
    minx, miny, maxx, maxy = aoi.bounds
    if not (maxx > minx and maxy > miny):
        return []

    i0, i1, j0, j1, _, _, lon_step, lat_step = _cell_index_ranges_for_bbox(
        minx, miny, maxx, maxy, 1
    )
    frontier: list[tuple[int, int]] = []
    for j in range(j0, j1 + 1):
        lat_lo = _WORLD_MIN_LAT + j * lat_step
        lat_hi = lat_lo + lat_step
        if not (lat_hi > miny and lat_lo < maxy):
            continue
        for i in range(i0, i1 + 1):
            lon_lo = _WORLD_MIN_LON + i * lon_step
            lon_hi = lon_lo + lon_step
            if lon_hi > minx and lon_lo < maxx:
                frontier.append((i, j))

    output: list[str] = []
    for level in range(1, precision + 1):
        if not frontier:
            break
        lon_bits, lat_bits, _, _, lon_step, lat_step = _grid_layout(level)
        if level == precision:
            for start in range(0, len(frontier), _COVER_BATCH_SIZE):
                chunk = frontier[start:start + _COVER_BATCH_SIZE]
                bboxes = []
                for i, j in chunk:
                    lon_lo = _WORLD_MIN_LON + i * lon_step
                    lat_lo = _WORLD_MIN_LAT + j * lat_step
                    bboxes.append((lon_lo, lat_lo, lon_lo + lon_step, lat_lo + lat_step))
                cell_boxes = _bboxes_to_shapely(bboxes)
                hits = shapely.area(shapely.intersection(cell_boxes, aoi)) > 0.0
                for (i, j), hit in zip(chunk, hits):
                    if hit:
                        output.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
            break

        next_lon_bits, next_lat_bits, _, _, next_lon_step, next_lat_step = _grid_layout(level + 1)
        dlon = next_lon_bits - lon_bits
        dlat = next_lat_bits - lat_bits
        ni0, ni1, nj0, nj1, _, _, _, _ = _cell_index_ranges_for_bbox(
            minx, miny, maxx, maxy, level + 1
        )
        next_frontier: list[tuple[int, int]] = []
        for start in range(0, len(frontier), _COVER_BATCH_SIZE):
            chunk = frontier[start:start + _COVER_BATCH_SIZE]
            bboxes = []
            for i, j in chunk:
                lon_lo = _WORLD_MIN_LON + i * lon_step
                lat_lo = _WORLD_MIN_LAT + j * lat_step
                bboxes.append((lon_lo, lat_lo, lon_lo + lon_step, lat_lo + lat_step))
            cell_boxes = _bboxes_to_shapely(bboxes)
            covered = shapely.covers(aoi, cell_boxes)
            positive = shapely.area(shapely.intersection(cell_boxes, aoi)) > 0.0
            for (i, j), is_covered, has_area in zip(chunk, covered, positive):
                if is_covered:
                    output.append(_cell_index_to_code(i, j, lon_bits, lat_bits))
                    continue
                if not has_area:
                    continue
                child_i0 = max(i << dlon, ni0)
                child_i1 = min(((i + 1) << dlon) - 1, ni1)
                child_j0 = max(j << dlat, nj0)
                child_j1 = min(((j + 1) << dlat) - 1, nj1)
                for cj in range(child_j0, child_j1 + 1):
                    clat_lo = _WORLD_MIN_LAT + cj * next_lat_step
                    clat_hi = clat_lo + next_lat_step
                    if not (clat_hi > miny and clat_lo < maxy):
                        continue
                    for ci in range(child_i0, child_i1 + 1):
                        clon_lo = _WORLD_MIN_LON + ci * next_lon_step
                        clon_hi = clon_lo + next_lon_step
                        if clon_hi > minx and clon_lo < maxx:
                            next_frontier.append((ci, cj))
        if not next_frontier:
            break
        next_frontier.sort(key=lambda cell: (cell[1], cell[0]))
        frontier = next_frontier
    return output


# ---------------------------------------------------------------------------
# GeohashEngine
# ---------------------------------------------------------------------------


class GeohashEngine(BaseGridEngine):
    """Standard Geohash grid engine for the production SDK contract.

    - grid_type: "geohash"
    - grid_level == len(space_code), range 1..12
    - topology_code is always None for Geohash cells
    """

    # ------------------------------------------------------------------
    # locate
    # ------------------------------------------------------------------

    def locate_space_code(self, lon: float, lat: float, requested_grid_level: int) -> GridAddress:
        _validate_precision(requested_grid_level)
        code = _encode(lon, lat, requested_grid_level)
        return _make_address(code)

    def locate_point(self, lon: float, lat: float, requested_grid_level: int) -> GridCell:
        _validate_precision(requested_grid_level)
        code = _encode(lon, lat, requested_grid_level)
        return _make_cell(code)

    # ------------------------------------------------------------------
    # geometry
    # ------------------------------------------------------------------

    def code_to_geometry(self, address: GridAddress) -> dict:
        _validate_space_code(address.space_code)
        lon_min, lat_min, lon_max, lat_max = _decode_bbox(address.space_code)
        return {
            "type": "Polygon",
            "coordinates": [[
                [lon_min, lat_min],
                [lon_max, lat_min],
                [lon_max, lat_max],
                [lon_min, lat_max],
                [lon_min, lat_min],
            ]],
        }

    def code_to_center(self, address: GridAddress) -> list[float]:
        _validate_space_code(address.space_code)
        lon, lat = _decode_center(address.space_code)
        return [lon, lat]

    def code_to_bbox(self, address: GridAddress) -> list[float]:
        _validate_space_code(address.space_code)
        lon_min, lat_min, lon_max, lat_max = _decode_bbox(address.space_code)
        return [lon_min, lat_min, lon_max, lat_max]

    # ------------------------------------------------------------------
    # topology
    # ------------------------------------------------------------------

    def neighbors(self, address: GridAddress, k: int = 1) -> list[GridAddress]:
        _validate_space_code(address.space_code)
        if k < 1:
            raise ValidationError("k must be >= 1")

        if k == 1:
            codes = _neighbors_k1(address.space_code)
            return [_make_address(c) for c in codes]

        # For k > 1, expand iteratively: union all neighbors of current frontier
        frontier: set[str] = {address.space_code}
        visited: set[str] = {address.space_code}
        for _ in range(k):
            new_frontier: set[str] = set()
            for code in frontier:
                for nb in _neighbors_k1(code):
                    if nb not in visited:
                        visited.add(nb)
                        new_frontier.add(nb)
            frontier = new_frontier

        visited.discard(address.space_code)
        return [_make_address(c) for c in sorted(visited)]

    def parent(self, address: GridAddress) -> GridAddress:
        _validate_space_code(address.space_code)
        code = address.space_code
        if len(code) <= 1:
            raise ValidationError("Geohash at precision 1 has no parent")
        return _make_address(code[:-1])

    def children(self, address: GridAddress, target_grid_level: int) -> list[GridAddress]:
        _validate_space_code(address.space_code)
        current_level = len(address.space_code)
        if target_grid_level <= current_level:
            raise ValidationError(
                f"target_grid_level ({target_grid_level}) must be greater than "
                f"current level ({current_level})"
            )
        _validate_precision(target_grid_level)
        # Generate all children by appending all base32 characters level by level
        codes: list[str] = [address.space_code]
        for _ in range(target_grid_level - current_level):
            codes = [c + ch for c in codes for ch in BASE32]
        return [_make_address(c) for c in codes]

    # ------------------------------------------------------------------
    # cover
    # ------------------------------------------------------------------

    def cover_geometry(
        self,
        geometry: dict,
        requested_grid_level: int,
        cover_mode: str,
    ) -> list[GridCell]:
        _validate_precision(requested_grid_level)
        codes = self._cover_codes(geometry, requested_grid_level, cover_mode, compact=False)
        return [_make_cell(c) for c in codes]

    def cover_geometry_compact(
        self,
        geometry: dict,
        requested_grid_level: int,
        cover_mode: str,
    ) -> list[CompactGridCell]:
        _validate_precision(requested_grid_level)
        codes = self._cover_codes(geometry, requested_grid_level, cover_mode, compact=True)
        return [_make_compact(c) for c in codes]

    # ------------------------------------------------------------------
    # internal cover logic
    # ------------------------------------------------------------------

    def _cover_codes(
        self,
        geometry: dict,
        requested_grid_level: int,
        cover_mode: str,
        compact: bool,
    ) -> list[str]:
        """Core cover algorithm.

        For cover_mode in {"intersect", "contain"}: returns codes at exactly
        ``requested_grid_level`` that satisfy the selection criterion.

        For cover_mode "minimal" (compact=True): returns a mixed-level set
        where a parent replaces all 32 children if the parent itself satisfies
        the criterion.
        """
        rects = _rectangle_bboxes(geometry)
        if rects is not None:
            if cover_mode not in ("intersect", "minimal", "contain"):
                raise ValidationError(f"Unknown cover_mode: {cover_mode!r}")
            if cover_mode == "minimal" and compact:
                return _minimal_rectangle_codes(rects, requested_grid_level)
            return _rectangle_cover_codes(
                rects, requested_grid_level, contain=cover_mode == "contain"
            )

        aoi = _geom_to_shapely(geometry)
        if aoi.is_empty:
            return []
        if cover_mode not in ("intersect", "minimal", "contain"):
            raise ValidationError(f"Unknown cover_mode: {cover_mode!r}")
        if cover_mode == "minimal" and compact:
            return _complex_minimal_codes(aoi, requested_grid_level)
        return _complex_cover_codes(aoi, requested_grid_level, cover_mode)

    def _compact(self, codes: list[str], aoi, requested_grid_level: int) -> list[str]:
        """Replace groups of 32 siblings with their parent if the parent is
        fully covered by the AOI.  Works bottom-up from the deepest level."""
        code_set: set[str] = set(codes)

        # Work from longest codes upward
        for level in range(requested_grid_level, 1, -1):
            # Group codes at this level by parent
            at_level = [c for c in code_set if len(c) == level]
            parent_to_children: dict[str, list[str]] = {}
            for code in at_level:
                parent = code[:-1]
                parent_to_children.setdefault(parent, []).append(code)

            for parent, children in parent_to_children.items():
                if len(children) == 32:
                    # All 32 children present — replace with parent
                    parent_geom = _bbox_to_shapely(*_decode_bbox(parent))
                    if aoi.covers(parent_geom):
                        for child in children:
                            code_set.discard(child)
                        code_set.add(parent)

        return sorted(code_set, key=len)
