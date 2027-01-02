"""Clipped MGRS cell geometry: project square → densify → inverse-project → clip to domain."""
from __future__ import annotations

import ctypes
import threading
import warnings
from functools import lru_cache

import mgrs as mgrs_lib
import numpy as np
from mgrs import core as _mgrs_core
from mgrs.core import MGRSError
from pyproj import Transformer
from shapely import affinity
from shapely.geometry import MultiPolygon, Polygon, box, mapping
from shapely.ops import unary_union
from shapely.validation import make_valid

from grid_core.app.core.exceptions import ValidationError
from grid_core.app.engines.mgrs.domain import GridDomain, domain_polygon
from grid_core.app.engines.mgrs.projection import cell_size_metres, projected_to_wgs84, wgs84_to_projected
from grid_core.app.utils.geometry import normalize_ring_longitudes

_converter = mgrs_lib.MGRS()


class InvalidCellGeometryError(ValidationError):
    """A code is outside its MGRS domain or has no area in that domain.

    Distinct from unexpected conversion/projection failures: callers may skip
    candidates that raise this error, but must not hide other exceptions.
    """


def _bit_mask(bits) -> int:
    mask = 0
    for bit in bits:
        mask |= bit
    return mask


def _bind_raw_mgrs_decoder():
    """Bind the MGRS->UTM C decoder so the status bitmask is visible to us.

    ``mgrs`` installs an ``errcheck`` that reports the latitude-band warning through
    ``warnings.warn``.  Reading that warning back requires manipulating the
    process-global ``warnings`` filters, which is not thread safe: a concurrent
    caller can restore an older filter list and the promotion to an error is lost,
    silently accepting a band-inconsistent code.  Binding the same shared library a
    second time without the hook lets ``decode_utm`` read the bitmask directly.
    """
    raw = ctypes.CDLL(_mgrs_core.rt._name)
    decoder = raw.Convert_MGRS_To_UTM
    decoder.argtypes = [
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_long),
        ctypes.POINTER(ctypes.c_char),
        ctypes.POINTER(ctypes.c_double),
        ctypes.POINTER(ctypes.c_double),
    ]
    decoder.restype = ctypes.c_long
    return decoder, _bit_mask(_mgrs_core.errors), _bit_mask(_mgrs_core.warnings)


try:  # pragma: no cover - exercised by every decode on supported platforms
    _RAW_MGRS_TO_UTM, _MGRS_ERROR_BITS, _MGRS_WARNING_BITS = _bind_raw_mgrs_decoder()
except Exception:  # noqa: BLE001 - library layout is third-party, so keep a fallback
    _RAW_MGRS_TO_UTM, _MGRS_ERROR_BITS, _MGRS_WARNING_BITS = None, 0, 0

# Only used by the fallback path, which has to serialise the warnings-filter window.
_WARNINGS_LOCK = threading.Lock()

# Densification is anchored to a fixed projected spacing rather than a fixed
# per-cell segment count.  Neighbouring levels (100 km, 10 km, 1 km cells) then
# sample a shared projected boundary at the same vertices, so parent polygons
# and their children's union have identical edges.  The exact API lattice is
# forced to the level-3 (100 m) child cell size: every coarser parent must keep
# those child corners on its boundary to stay symmetric-difference-identical.
_EDGE_STEP_METRES = 100.0
# Stored partition grid-cell geometry does not need the level-3 lattice; a
# 1 000 m spacing divides 100 km / 10 km / 1 km cells evenly (seamless across
# levels) while cutting L0 vertex/JSON/gzip/DB volume by 10x.
_STORAGE_EDGE_STEP_METRES = 1000.0
_UTM_BANDS = "CDEFGHJKLMNPQRSTUVWX"


@lru_cache(maxsize=16384)
def decode_utm(code: str) -> tuple[int, str, float, float]:
    """Decode a UTM MGRS code, rejecting latitude-band-inconsistent results.

    Decoding is a pure function of the code (cover sliding windows revisit the same
    codes) and failures are not cached.  The status bitmask is read directly instead
    of through a warning so the band check is thread safe.
    """
    if _RAW_MGRS_TO_UTM is not None:
        zone = ctypes.c_long()
        hemisphere = ctypes.c_char()
        easting = ctypes.c_double()
        northing = ctypes.c_double()
        status = _RAW_MGRS_TO_UTM(
            code.encode("utf-8"),
            ctypes.byref(zone),
            ctypes.byref(hemisphere),
            ctypes.byref(easting),
            ctypes.byref(northing),
        )
        # Same precedence as the library: hard errors first, then the latitude warning.
        if status & _MGRS_ERROR_BITS:
            raise InvalidCellGeometryError(f"Cannot decode UTM MGRS code: {code!r}")
        if status & _MGRS_WARNING_BITS:
            raise InvalidCellGeometryError(f"UTM MGRS code has an invalid latitude band: {code!r}")
        return (zone.value, hemisphere.value.decode("utf-8"), easting.value, northing.value)

    with _WARNINGS_LOCK, warnings.catch_warnings():
        warnings.filterwarnings(
            "error",
            message=r'Warning in "Convert_MGRS_To_UTM"',
            category=RuntimeWarning,
        )
        try:
            decoded = _converter.MGRSToUTM(code)
        except RuntimeWarning as exc:  # latitude band mismatch reported by the C extension
            raise InvalidCellGeometryError(f"UTM MGRS code has an invalid latitude band: {code!r}") from exc
        except MGRSError as exc:
            raise InvalidCellGeometryError(f"Cannot decode UTM MGRS code: {code!r}") from exc
    return decoded


def _utm_band_letter(code: str) -> str:
    """Return the latitude-band letter of an MGRS code."""
    canonical = code.replace(" ", "").upper()
    zone_digits = 2 if len(canonical) > 1 and canonical[1].isdigit() else 1
    band = canonical[zone_digits : zone_digits + 1]
    if band not in _UTM_BANDS:
        raise InvalidCellGeometryError(f"Cannot determine UTM latitude band from MGRS code: {code!r}")
    return band


@lru_cache(maxsize=64)
def _band_polygon(band: str) -> Polygon:
    """Return the standard MGRS latitude band box (full longitude span)."""
    try:
        band_index = _UTM_BANDS.index(band)
    except ValueError as exc:
        raise InvalidCellGeometryError(f"Cannot determine UTM latitude band: {band!r}") from exc
    south = -80.0 + band_index * 8.0
    north = 84.0 if band == "X" else south + 8.0
    return box(-180.0, south, 180.0, north)


def _utm_band_polygon(code: str) -> Polygon:
    """Return the standard MGRS Grid Zone Designator latitude band."""
    return _band_polygon(_utm_band_letter(code))


@lru_cache(maxsize=4096)
def _valid_utm_domain(domain: GridDomain, band: str) -> Polygon | MultiPolygon:
    """Return the cached UTM (zone/hemisphere) clipped to one latitude band.

    The result depends only on the UTM domain and the latitude-band letter, so the
    key space is bounded by 60 zones x 2 hemispheres x 20 bands and a long-running
    cover never thrashes this cache.
    """
    return domain_polygon(domain).intersection(_band_polygon(band))


def _densify_projected_edge(
    x0: float, y0: float, x1: float, y1: float, segments: int
) -> list[tuple[float, float]]:
    """Return intermediate + end projected points along one edge."""
    pts = []
    for i in range(1, segments + 1):
        t = i / segments
        pts.append((x0 + (x1 - x0) * t, y0 + (y1 - y0) * t))
    return pts


def _projected_ring_to_wgs84(
    ring_xy: list[tuple[float, float]],
    transformer: Transformer,
) -> list[tuple[float, float]]:
    """Convert a densified projected ring to WGS84 (lon, lat) tuples."""
    if not ring_xy:
        return []
    xs, ys = zip(*ring_xy)
    lons, lats = transformer.transform(xs, ys)
    return list(zip(lons, lats))


def _projected_ring_to_wgs84_arrays(
    ring_xy: np.ndarray,
    transformer: Transformer,
) -> tuple[np.ndarray, np.ndarray]:
    """Convert a projected (N, 2) ring to float64 lon/lat arrays in one batch."""
    if len(ring_xy) == 0:
        empty = np.empty(0, dtype=np.float64)
        return empty, empty
    lons, lats = transformer.transform(ring_xy[:, 0], ring_xy[:, 1])
    return np.asarray(lons, dtype=np.float64), np.asarray(lats, dtype=np.float64)


def _build_cell_projected_ring(
    easting: float,
    northing: float,
    size_m: float,
    segments: int | None = None,
    *,
    edge_step: float | None = None,
) -> np.ndarray:
    """Build a densified projected ring for one MGRS cell square (open (N, 2) array)."""
    if segments is None:
        step = _EDGE_STEP_METRES if edge_step is None else float(edge_step)
        segments = max(1, int(round(size_m / step)))
    segments = max(1, int(segments))
    corners = np.array(
        [
            (easting, northing),
            (easting + size_m, northing),
            (easting + size_m, northing + size_m),
            (easting, northing + size_m),
        ],
        dtype=np.float64,
    )
    t = np.arange(segments, dtype=np.float64) / segments
    parts = []
    n = len(corners)
    for i in range(n):
        x0, y0 = corners[i]
        x1, y1 = corners[(i + 1) % n]
        parts.append(np.column_stack((x0 + (x1 - x0) * t, y0 + (y1 - y0) * t)))
    return np.concatenate(parts, axis=0)


def _ring_to_shapely_arrays(lons: np.ndarray, lats: np.ndarray) -> Polygon:
    """Build a WGS84 Shapely polygon from lon/lat arrays, fast-pathing continuous rings."""
    if len(lons) == 0:
        return Polygon()
    if float(np.max(lons) - np.min(lons)) <= 180.0:
        # All vertices lie in a <=180 degree span: normalize_ring_longitudes
        # changes neither vertex longitudes nor the mean shift.
        coords = np.column_stack((lons, lats))
    else:
        normalized = normalize_ring_longitudes(
            list(zip(lons.tolist(), lats.tolist()))
        )
        coords = np.asarray(normalized, dtype=np.float64)
    return Polygon(coords)


def _ring_to_shapely(
    wgs_ring: list[tuple[float, float]] | np.ndarray,
) -> Polygon:
    """Convert a WGS84 ring to a Shapely polygon, normalizing longitude continuity."""
    arr = np.asarray(wgs_ring, dtype=np.float64)
    if arr.size == 0:
        return Polygon()
    return _ring_to_shapely_arrays(arr[:, 0], arr[:, 1])


def _utm_raw_geometry(
    zone: int,
    hemisphere: str,
    easting: float,
    northing: float,
    precision: int,
    *,
    edge_step: float | None = None,
) -> Polygon:
    """Build raw (pre-clip) geometry for a UTM MGRS cell."""
    size_m = cell_size_metres(precision)
    domain = GridDomain(kind="utm", zone=zone, hemisphere=hemisphere.lower())  # type: ignore[arg-type]
    transformer = projected_to_wgs84(domain)
    ring_xy = _build_cell_projected_ring(easting, northing, size_m, edge_step=edge_step)
    lons, lats = _projected_ring_to_wgs84_arrays(ring_xy, transformer)
    poly = _ring_to_shapely_arrays(lons, lats)
    if not poly.is_valid:
        poly = make_valid(poly)
    return poly


def _ups_raw_geometry(
    code: str,
    precision: int,
    *,
    edge_step: float | None = None,
) -> Polygon:
    """Build raw (pre-clip) geometry for a UPS MGRS cell."""
    first_char = code[0].upper()
    if first_char in ("Y", "Z"):
        hemisphere: str = "n"
    elif first_char in ("A", "B"):
        hemisphere = "s"
    else:
        raise InvalidCellGeometryError(f"Cannot determine UPS hemisphere from code: {code!r}")

    domain = GridDomain(kind="ups", zone=None, hemisphere=hemisphere)  # type: ignore[arg-type]
    transformer_proj = projected_to_wgs84(domain)
    transformer_inv = wgs84_to_projected(domain)

    try:
        lat, lon = _converter.toLatLon(code)
    except MGRSError as exc:
        raise InvalidCellGeometryError(f"Cannot decode UPS MGRS code: {code!r}") from exc

    easting, northing = transformer_inv.transform(lon, lat)
    size_m = cell_size_metres(precision)
    # ``toLatLon`` round-trips through the MGRS library's own UPS formula,
    # which leaves a few millimetres of error at polar coordinates.  MGRS cell
    # origins are exact multiples of the cell size on the projected lattice;
    # snapping them keeps parent and child boundaries bit-identical.
    easting = round(easting / size_m) * size_m
    northing = round(northing / size_m) * size_m
    ring_xy = _build_cell_projected_ring(easting, northing, size_m, edge_step=edge_step)
    lons, lats = _projected_ring_to_wgs84_arrays(ring_xy, transformer_proj)
    poly = _ring_to_shapely_arrays(lons, lats)
    if not poly.is_valid:
        poly = make_valid(poly)
    return poly


def _clip_to_domain(raw, valid_domain):
    """Clip raw cell geometry to its domain, aligning longitude wrapping.

    ``pyproj`` returns longitudes in [-180, 180], so a UTM zone-1 cell that
    touches the antimeridian can be normalized to the +180 side while its
    domain polygon sits on the -180 side (and vice versa).  Intersect the
    longitude-shifted variants and keep the representative piece.
    """
    minx, miny, maxx, maxy = raw.bounds
    if -179.0 < minx and maxx < 179.0:
        # The raw polygon stays away from the antimeridian, so ±360° shifts
        # cannot overlap a domain polygon in [-180, 180]; only shift 0 matters.
        if valid_domain.covers(box(minx, miny, maxx, maxy)):
            return raw
        return raw.intersection(valid_domain)
    best = None
    best_area = 0.0
    for shift in (0.0, -360.0, 360.0):
        candidate = raw if shift == 0.0 else affinity.translate(raw, xoff=shift)
        clipped = candidate.intersection(valid_domain)
        if clipped.is_empty:
            continue
        area = clipped.area
        if best is None or area > best_area:
            best = clipped
            best_area = area
    return best if best is not None else raw.intersection(valid_domain)


def _clipped_geometry(
    code: str,
    precision: int,
    domain: GridDomain,
    edge_step: float | None,
) -> Polygon | MultiPolygon:
    if domain.kind == "utm":
        zone, hemisphere, easting, northing = decode_utm(code)
        raw = _utm_raw_geometry(
            zone, hemisphere, easting, northing, precision, edge_step=edge_step
        )
        valid_domain = _valid_utm_domain(domain, _utm_band_letter(code))
    else:
        raw = _ups_raw_geometry(code, precision, edge_step=edge_step)
        valid_domain = domain_polygon(domain)

    clipped = _clip_to_domain(raw, valid_domain)
    if clipped.is_empty:
        raise InvalidCellGeometryError(
            f"MGRS cell {code!r} has no area within domain {domain.token!r}"
        )
    if not clipped.is_valid:
        clipped = make_valid(clipped)

    if isinstance(clipped, (Polygon, MultiPolygon)):
        return clipped

    # GeometryCollection from edge-only intersections — extract polygonal parts
    polys = [
        g
        for g in getattr(clipped, "geoms", ())
        if isinstance(g, (Polygon, MultiPolygon)) and not g.is_empty
    ]
    if not polys:
        raise InvalidCellGeometryError(
            f"MGRS cell {code!r} clips to empty geometry in domain {domain.token!r}"
        )
    return unary_union(polys)


@lru_cache(maxsize=8192)
def cell_geometry_clipped(
    code: str, precision: int, domain: GridDomain
) -> Polygon | MultiPolygon:
    """Return exact WGS84 cell geometry clipped to the valid domain polygon.

    The boundary lattice matches level-3 (100 m) children so parent/children
    geometry stays identical.  Raises ValidationError when the cell has no area.
    """
    return _clipped_geometry(code, precision, domain, None)


@lru_cache(maxsize=8192)
def cell_geometry_storage(
    code: str, precision: int, domain: GridDomain
) -> Polygon | MultiPolygon:
    """Return domain-clipped WGS84 geometry for persisted partition grid cells.

    Uses the coarser 1 000 m projected lattice: ~10x fewer vertices at L0
    (≈16 KB) with sub-decimetre boundary deviation and seamless sharing across
    the 100 km / 10 km / 1 km levels.
    """
    return _clipped_geometry(code, precision, domain, _STORAGE_EDGE_STEP_METRES)


def cell_geometry_to_geojson(geom: Polygon | MultiPolygon) -> dict:
    """Convert a Shapely geometry to a GeoJSON-compatible dict."""
    return dict(mapping(geom))


def cell_geometry_storage_geojson(
    code: str, precision: int, domain: GridDomain
) -> dict:
    """Return persisted partition-cell GeoJSON using the coarser storage lattice."""
    return cell_geometry_to_geojson(cell_geometry_storage(code, precision, domain))


def cell_bbox(geom: Polygon | MultiPolygon) -> list[float]:
    """Return [min_lon, min_lat, max_lon, max_lat] bounding box."""
    minx, miny, maxx, maxy = geom.bounds
    return [float(minx), float(miny), float(maxx), float(maxy)]


def cell_center(geom: Polygon | MultiPolygon) -> list[float]:
    """Return [lon, lat] representative point."""
    pt = geom.representative_point()
    return [float(pt.x), float(pt.y)]
