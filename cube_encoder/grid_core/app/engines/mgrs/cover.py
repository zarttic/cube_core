"""Domain-split MGRS cover: intersect AOI with UTM/UPS domain polygons, enumerate cells."""
from __future__ import annotations

from collections import deque

import mgrs as mgrs_lib
from mgrs.core import MGRSError
from pyproj.exceptions import ProjError
from shapely.geometry import MultiPolygon, Polygon
from shapely.validation import make_valid

from grid_core.app.core.enums import CoverMode
from grid_core.app.core.exceptions import ValidationError
from grid_core.app.engines.mgrs.address import direct_child_space_codes, parent_space_code
from grid_core.app.engines.mgrs.domain import (
    GridDomain,
)
from grid_core.app.engines.mgrs.geometry import (
    InvalidCellGeometryError,
    cell_bbox,
    cell_geometry_clipped,
    decode_utm,
)
from grid_core.app.engines.mgrs.topology import _domain_for_address
from grid_core.app.models.compact_grid_cell import CompactGridCell
from grid_core.app.models.grid_address import GridAddress
from grid_core.app.utils.geometry import to_shapely, wrapped_geometry_variants

_converter = mgrs_lib.MGRS()
_UTM_BANDS = "CDEFGHJKLMNPQRSTUVWX"


def cover_geometry(
    geometry: dict,
    precision: int,
    cover_mode: str,
) -> list[CompactGridCell]:
    """Cover a GeoJSON geometry at the given MGRS precision.

    Returns cells identified by their standard MGRS space_code.
    Raises ValidationError for unsupported modes.
    """
    if cover_mode not in {CoverMode.INTERSECT.value, CoverMode.CONTAIN.value, CoverMode.MINIMAL.value}:
        raise ValidationError(f"MGRS cover does not support cover_mode={cover_mode!r}")

    aoi = to_shapely(geometry)
    if not aoi.is_valid:
        aoi = make_valid(aoi)
    aoi_variants = wrapped_geometry_variants(aoi)
    aoi_bounds = [variant.bounds for variant in aoi_variants]

    selected: dict[str, tuple[GridAddress, CompactGridCell]] = {}

    # Seed candidate codes from representative points in the AOI
    seed_codes = _seed_codes(aoi, precision)
    if not seed_codes:
        return []

    visited: set[str] = set()
    queue: deque[str] = deque(sorted(seed_codes))

    while queue:
        code = queue.popleft()
        if code in visited:
            continue
        visited.add(code)

        # Seed and validated neighbor codes must be convertible; a failure here
        # would silently drop a valid cell, so it is not swallowed.
        domain = _domain_for_address(code)
        clipped = cell_geometry_clipped(code, precision, domain)

        # Check intersection with AOI (handle antimeridian variants), skipping
        # variants whose bbox is disjoint from the cell before overlay work.
        c_minx, c_miny, c_maxx, c_maxy = clipped.bounds
        overlapping = [
            (variant, bounds)
            for variant, bounds in zip(aoi_variants, aoi_bounds)
            if not (
                c_maxx < bounds[0]
                or c_minx > bounds[2]
                or c_maxy < bounds[1]
                or c_miny > bounds[3]
            )
        ]
        intersects = any(clipped.intersects(v) for v, _ in overlapping)
        if not intersects:
            continue

        # Selection rules
        if cover_mode in {CoverMode.INTERSECT.value, CoverMode.MINIMAL.value}:
            # Intersect: positive area intersection (exclude boundary-only contact)
            for aoi_v, _ in overlapping:
                inter = clipped.intersection(aoi_v)
                if not inter.is_empty and inter.area > 0.0:
                    _add_cell(code, precision, domain, clipped, selected)
                    break
        else:  # CONTAIN
            # Contain: AOI must fully cover the clipped cell
            for aoi_v, bounds in overlapping:
                if (
                    bounds[0] <= c_minx
                    and bounds[1] <= c_miny
                    and bounds[2] >= c_maxx
                    and bounds[3] >= c_maxy
                    and aoi_v.covers(clipped)
                ):
                    _add_cell(code, precision, domain, clipped, selected)
                    break

        # Expand to neighbors using the UTM offset approach
        for nb_code in _neighbor_codes(code, precision, domain, visited=visited):
            if nb_code not in visited:
                queue.append(nb_code)

    if cover_mode == CoverMode.MINIMAL.value:
        selected = _coarsen_minimal(selected, aoi, precision)

    return [cell for _, cell in sorted(selected.values(), key=lambda x: x[0].space_code)]


def _add_cell(
    code: str,
    precision: int,
    domain: GridDomain,
    clipped: Polygon | MultiPolygon,
    selected: dict,
) -> None:
    if code in selected:
        return
    addr = GridAddress(
        grid_type="mgrs",
        grid_level=precision,
        space_code=code,
        topology_code=None,
    )
    compact = CompactGridCell(
        grid_type="mgrs",
        grid_level=precision,
        space_code=code,
        topology_code=None,
        bbox=cell_bbox(clipped),
    )
    selected[code] = (addr, compact)


def _seed_codes(aoi: Polygon | MultiPolygon, precision: int) -> set[str]:
    """Get seed MGRS codes from representative points in the AOI."""
    codes: set[str] = set()
    geoms = list(aoi.geoms) if hasattr(aoi, "geoms") else [aoi]
    for geom in geoms:
        rp = geom.representative_point()
        _try_add_code(float(rp.x), float(rp.y), precision, codes)
        minx, miny, maxx, maxy = geom.bounds
        midx = (minx + maxx) / 2
        midy = (miny + maxy) / 2
        for lon, lat in [
            (minx, miny), (minx, maxy), (maxx, miny), (maxx, maxy),
            (midx, miny), (midx, maxy), (minx, midy), (maxx, midy),
            (midx, midy),
        ]:
            if -90.0 < lat < 90.0:
                _try_add_code(lon, lat, precision, codes)
    return codes


def _try_add_code(lon: float, lat: float, precision: int, out: set[str]) -> None:
    """Try to encode lat/lon to MGRS and add to the set."""
    try:
        code = _converter.toMGRS(lat, lon, MGRSPrecision=precision)
        out.add(code.replace(" ", "").upper())
    except MGRSError:
        # A sampling point outside the MGRS latitude/longitude domain is not a
        # seed candidate; other failures must not be hidden.
        return


def _neighbor_codes(
    code: str,
    precision: int,
    domain: GridDomain,
    *,
    visited: set[str] | None = None,
) -> list[str]:
    """Return immediate neighbor candidate codes (k=1 grid expansion)."""
    from grid_core.app.engines.mgrs.projection import cell_size_metres, projected_to_wgs84

    candidates: set[str] = set()
    size_m = cell_size_metres(precision)

    if domain.kind == "utm":
        try:
            zone, hemisphere, easting, northing = decode_utm(code)
        except InvalidCellGeometryError:
            return []

        # MGRS latitude-band letters are part of the cell identity. At an
        # 8-degree band boundary, the same 100 km UTM square can have a
        # valid code in both adjacent bands (for example 48QTM/48RTM).
        # UTMToMGRS chooses only one of those aliases, so add the adjacent
        # band candidates explicitly or a cover crossing the boundary gets
        # a visible gap.
        _add_adjacent_band_aliases(code, precision, candidates, visited=visited)

        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                if dx == 0 and dy == 0:
                    continue
                try:
                    cand = _converter.UTMToMGRS(
                        zone, hemisphere,
                        easting + dx * size_m,
                        northing + dy * size_m,
                        MGRSPrecision=precision,
                    )
                except MGRSError:
                    continue
                _add_valid_neighbor(cand, precision, candidates, visited=visited)

        # Cross-zone: also try via lat/lon
        fwd = projected_to_wgs84(domain)
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                if dx == 0 and dy == 0:
                    continue
                try:
                    lon, lat = fwd.transform(
                        easting + dx * size_m + size_m / 2,
                        northing + dy * size_m + size_m / 2,
                    )
                except ProjError:
                    continue
                if -90.0 < lat < 90.0:
                    try:
                        cand = _converter.toMGRS(lat, lon, MGRSPrecision=precision)
                    except MGRSError:
                        continue
                    _add_valid_neighbor(cand, precision, candidates, visited=visited)
    else:
        # UPS: offset via polar projection
        from grid_core.app.engines.mgrs.projection import wgs84_to_projected
        try:
            lat, lon = _converter.toLatLon(code)
        except MGRSError as exc:
            raise ValidationError(f"Cannot decode UPS MGRS code: {code!r}") from exc
        try:
            inv = wgs84_to_projected(domain)
            fwd = projected_to_wgs84(domain)
            cx, cy = inv.transform(lon, lat)
        except ProjError as exc:
            raise ValidationError(f"Cannot project UPS cell {code!r}") from exc
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                if dx == 0 and dy == 0:
                    continue
                try:
                    cand_lon, cand_lat = fwd.transform(cx + dx * size_m, cy + dy * size_m)
                except ProjError:
                    continue
                if -90.0 <= cand_lat <= 90.0:
                    try:
                        cand = _converter.toMGRS(cand_lat, cand_lon, MGRSPrecision=precision)
                    except MGRSError:
                        continue
                    _add_valid_neighbor(cand, precision, candidates, visited=visited)

    return list(candidates)


def _add_adjacent_band_aliases(
    code: str,
    precision: int,
    out: set[str],
    *,
    visited: set[str] | None = None,
) -> None:
    """Add valid aliases for the UTM square at an adjacent latitude band."""
    canonical = code.replace(" ", "").upper()
    zone_digits = 2 if len(canonical) > 1 and canonical[1].isdigit() else 1
    band_position = zone_digits
    try:
        band_index = _UTM_BANDS.index(canonical[band_position])
    except (IndexError, ValueError):
        return

    for adjacent_index in (band_index - 1, band_index + 1):
        if not 0 <= adjacent_index < len(_UTM_BANDS):
            continue
        alias = (
            canonical[:band_position]
            + _UTM_BANDS[adjacent_index]
            + canonical[band_position + 1:]
        )
        _add_valid_neighbor(alias, precision, out, visited=visited)


def _add_valid_neighbor(
    code: str,
    precision: int,
    out: set[str],
    *,
    visited: set[str] | None = None,
) -> None:
    """Add only neighbor codes with positive geometry in their declared domain."""
    canonical = code.replace(" ", "").upper()
    if canonical in out:
        return
    if visited is not None and canonical in visited:
        return
    try:
        domain = _domain_for_address(canonical)
        cell_geometry_clipped(canonical, precision, domain)
    except InvalidCellGeometryError:
        return
    out.add(canonical)


def _coarsen_minimal(
    selected: dict,
    aoi: Polygon | MultiPolygon,
    precision: int,
) -> dict:
    """Coarsen the selected set by replacing complete 100-child groups with their parent.

    Only merges cells within the same domain encoded by the standard MGRS code.
    """
    if precision == 0:
        return selected

    out = dict(selected)
    changed = True
    while changed:
        changed = False
        grouped: dict[tuple[str, str, int], set[str]] = {}

        for cell_code, (addr, _) in out.items():
            if addr.grid_level <= 0:
                continue
            parent_code = parent_space_code(addr.space_code)
            domain_token = _domain_for_address(addr.space_code).token
            key = (domain_token, parent_code, addr.grid_level - 1)
            grouped.setdefault(key, set()).add(cell_code)

        for (domain_token, parent_code, parent_level), child_codes in grouped.items():
            valid_child_codes = set()
            for candidate in direct_child_space_codes(parent_code):
                try:
                    candidate_domain = _domain_for_address(candidate)
                    if candidate_domain.token != domain_token:
                        continue
                    cell_geometry_clipped(candidate, parent_level + 1, candidate_domain)
                    valid_child_codes.add(candidate)
                except InvalidCellGeometryError:
                    continue
            if child_codes != valid_child_codes:
                continue
            # All 100 children in same domain → replace with parent
            try:
                parent_domain = _domain_for_address(parent_code)
                if parent_domain.token != domain_token:
                    continue
                parent_clipped = cell_geometry_clipped(parent_code, parent_level, parent_domain)
            except InvalidCellGeometryError:
                continue

            # Verify parent is actually covered by AOI
            aoi_variants = wrapped_geometry_variants(aoi)
            parent_covered = any(v.covers(parent_clipped) for v in aoi_variants)
            if not parent_covered:
                continue

            # Replace children with parent
            for child_code in child_codes:
                del out[child_code]
            _add_cell(parent_code, parent_level, parent_domain, parent_clipped, out)
            changed = True

    return out
