"""Cover helpers shared by the logical chunk planner and Ray workers.

The logical chunk job runs one shard per piece of work.  ``intersect`` and
``contain`` use a per-shard ``intersect`` cover as the candidate set: contain is
decided against the original asset bbox, never against the shard bbox, and each
candidate cell is emitted only by the single shard that owns its representative
point.  ``minimal`` cannot be compacted per shard because the SDK compaction rule
works on the whole extent, so the planner computes the whole-extent compact cover
once per asset and distributes the resulting cells to the owning chunks.
"""

from __future__ import annotations

import bisect
from typing import Any, Iterable, Sequence

from grid_core.app.core.enums import BoundaryType
from grid_core.app.models.grid_address import GridAddress
from shapely.affinity import translate
from shapely.geometry import box, shape
from shapely.validation import make_valid

VALID_COVER_MODES = ("intersect", "contain", "minimal")


def normalize_cover_mode(value: Any) -> str:
    mode = str(value or "intersect").strip().lower()
    return mode if mode in VALID_COVER_MODES else "intersect"


def _as_float_bbox(value: Sequence[Any]) -> list[float]:
    return [float(item) for item in value[:4]]


def asset_bbox_for_value(value: dict[str, Any]) -> list[float]:
    """Return the original WGS84 asset bbox for a worker/planner value.

    Production values always carry ``asset["bbox"]``.  Hand-built values (and old
    tests) may only carry shards; their union is the best available fallback.
    """
    asset = value.get("asset") or {}
    explicit = asset.get("bbox") or value.get("asset_bbox")
    if explicit is not None and len(explicit) >= 4:
        return _as_float_bbox(explicit)
    shards = value.get("shards") or []
    if not shards:
        raise ValueError("logical task value has neither asset bbox nor shards")
    west = min(float(shard[0]) for shard in shards)
    south = min(float(shard[1]) for shard in shards)
    east = max(float(shard[2]) for shard in shards)
    north = max(float(shard[3]) for shard in shards)
    return [west, south, east, north]


def clamp_point_to_bbox(point: tuple[float, float], bbox: Sequence[float]) -> tuple[float, float]:
    west, south, east, north = (float(item) for item in bbox[:4])
    lon = min(max(float(point[0]), west), east)
    lat = min(max(float(point[1]), south), north)
    return lon, lat


def bbox_center_clamped(cell_bbox: Sequence[float], asset_bbox: Sequence[float]) -> tuple[float, float]:
    west, south, east, north = (float(item) for item in cell_bbox[:4])
    return clamp_point_to_bbox(((west + east) / 2.0, (south + north) / 2.0), asset_bbox)


def shard_owns_point(shard: Sequence[float], point: tuple[float, float], asset_bbox: Sequence[float]) -> bool:
    """Half-open shard ownership so shared edges belong to exactly one shard."""
    west, south, east, north = (float(item) for item in shard[:4])
    asset_west, asset_south, asset_east, asset_north = (float(item) for item in asset_bbox[:4])
    lon, lat = float(point[0]), float(point[1])
    if lon < west or lon > east or lat < south or lat > north:
        return False
    if lon == east and east < asset_east:
        return False
    if lat == north and north < asset_north:
        return False
    return True


def cell_key(cell: Any) -> tuple[str, int, str | None]:
    return (str(cell.space_code), int(cell.grid_level), getattr(cell, "topology_code", None))


def cell_geometry_geojson(sdk: Any, cell: Any, grid_type: str, cache: dict[tuple[str, int, str | None], dict[str, Any]]) -> dict[str, Any]:
    key = cell_key(cell)
    cached = cache.get(key)
    if cached is not None:
        return cached
    geometry = getattr(cell, "geometry", None)
    if geometry is None:
        address = GridAddress(
            grid_type=getattr(cell, "grid_type", grid_type),
            grid_level=int(cell.grid_level),
            space_code=cell.space_code,
            topology_code=getattr(cell, "topology_code", None),
        )
        geometry = sdk.code_to_geometry(address=address)
    cache[key] = geometry
    return geometry


def storage_cell_geometry_geojson(
    sdk: Any,
    cell: Any,
    grid_type: str,
    cache: dict[tuple[str, int, str | None], dict[str, Any]],
) -> dict[str, Any]:
    """GeoJSON persisted into ``partition_grid_cells`` rows.

    MGRS cells use the coarser storage lattice (1 000 m spacing) so an L0 cell is
    ~16 KB instead of ~164 KB; every other grid type already has compact cells
    and continues to use the exact SDK geometry.  Spatial ownership/contain
    checks still use ``cell_geometry_geojson`` (the exact lattice).
    """
    key = cell_key(cell)
    cached = cache.get(key)
    if cached is not None:
        return cached
    geometry = getattr(cell, "geometry", None)
    if geometry is None and str(grid_type or "").strip().lower() == "mgrs":
        from grid_core.app.engines.mgrs.geometry import cell_geometry_storage_geojson
        from grid_core.app.engines.mgrs.topology import _domain_for_address

        code = str(cell.space_code)
        geometry = cell_geometry_storage_geojson(
            code, int(cell.grid_level), _domain_for_address(code)
        )
    else:
        geometry = cell_geometry_geojson(sdk, cell, grid_type, cache)
    cache[key] = geometry
    return geometry


def _shape_for_cell(
    sdk: Any,
    cell: Any,
    grid_type: str,
    geometry_cache: dict[tuple[str, int, str | None], dict[str, Any]],
    shape_cache: dict[tuple[str, int, str | None], Any],
) -> Any:
    key = cell_key(cell)
    cached = shape_cache.get(key)
    if cached is not None:
        return cached
    geometry = cell_geometry_geojson(sdk, cell, grid_type, geometry_cache)
    geom = shape(geometry)
    if not geom.is_valid:
        geom = make_valid(geom)
    shape_cache[key] = geom
    return geom


def asset_polygon(asset_bbox: Sequence[float]) -> Any:
    west, south, east, north = (float(item) for item in asset_bbox[:4])
    return box(west, south, east, north)


def geohash_bbox_owner_point(cell_bbox: Sequence[float], asset_bbox: Sequence[float]) -> tuple[float, float]:
    cell_west, cell_south, cell_east, cell_north = (float(item) for item in cell_bbox[:4])
    asset_west, asset_south, asset_east, asset_north = (float(item) for item in asset_bbox[:4])
    west = max(cell_west, asset_west)
    south = max(cell_south, asset_south)
    east = min(cell_east, asset_east)
    north = min(cell_north, asset_north)
    if east > west and north > south:
        return ((west + east) / 2.0, (south + north) / 2.0)
    return bbox_center_clamped(cell_bbox, asset_bbox)


def asset_covers_cell(
    sdk: Any,
    cell: Any,
    *,
    grid_type: str,
    asset_bbox: Sequence[float],
    asset_poly: Any | None,
    geometry_cache: dict[tuple[str, int, str | None], dict[str, Any]],
    shape_cache: dict[tuple[str, int, str | None], Any],
) -> bool:
    if grid_type == "geohash":
        west, south, east, north = _as_float_bbox(cell.bbox)
        asset_west, asset_south, asset_east, asset_north = (float(item) for item in asset_bbox[:4])
        return asset_west <= west and east <= asset_east and asset_south <= south and north <= asset_north
    geom = _shape_for_cell(sdk, cell, grid_type, geometry_cache, shape_cache)
    polygon = asset_poly if asset_poly is not None else asset_polygon(asset_bbox)
    return any(translate(polygon, xoff=shift).covers(geom) for shift in (-360.0, 0.0, 360.0))


def cell_owner_point(
    sdk: Any,
    cell: Any,
    *,
    grid_type: str,
    asset_bbox: Sequence[float],
    asset_poly: Any | None,
    geometry_cache: dict[tuple[str, int, str | None], dict[str, Any]],
    shape_cache: dict[tuple[str, int, str | None], Any],
) -> tuple[float, float]:
    """A deterministic point inside the cell and the original asset bbox."""
    if grid_type == "geohash":
        return geohash_bbox_owner_point(cell.bbox, asset_bbox)
    geom = _shape_for_cell(sdk, cell, grid_type, geometry_cache, shape_cache)
    polygon = asset_poly if asset_poly is not None else asset_polygon(asset_bbox)
    for shift in (-360.0, 0.0, 360.0):
        candidate = geom if shift == 0.0 else translate(geom, xoff=shift)
        try:
            intersection = candidate.intersection(polygon)
        except Exception:  # noqa: BLE001 - geometry robustness; fall back to bbox anchor
            intersection = None
        if intersection is not None and not intersection.is_empty and intersection.area > 0.0:
            point = intersection.representative_point()
            return clamp_point_to_bbox((float(point.x), float(point.y)), asset_bbox)
    return bbox_center_clamped(cell.bbox, asset_bbox)


def cell_record(cell: Any, grid_type: str) -> dict[str, Any]:
    return {
        "grid_type": str(getattr(cell, "grid_type", grid_type) or grid_type),
        "grid_level": int(cell.grid_level),
        "space_code": str(cell.space_code),
        "topology_code": getattr(cell, "topology_code", None),
        "bbox": [float(value) for value in cell.bbox[:4]],
    }


def plan_minimal_asset_cells(
    sdk: Any, *, grid_type: str, grid_level: int, asset_bbox: Sequence[float],
) -> list[dict[str, Any]]:
    """Compute the whole-extent SDK ``minimal`` compact cover exactly once."""
    covered = sdk.cover(
        grid_type=grid_type,
        requested_grid_level=int(grid_level),
        cover_mode="minimal",
        boundary_type=BoundaryType.BBOX,
        bbox=_as_float_bbox(asset_bbox),
        crs="EPSG:4326",
    )
    return [cell_record(cell, grid_type) for cell in covered]


class ShardTiler:
    """Locate a point in the exact shard grid produced by ``iter_shards``."""

    def __init__(self, shards: Sequence[Sequence[float]], asset_bbox: Sequence[float]) -> None:
        self.shards = [tuple(float(value) for value in shard[:4]) for shard in shards]
        self.asset_bbox = _as_float_bbox(asset_bbox)
        self.rows: list[tuple[float, float, list[tuple[float, float, int]]]] = []
        current: tuple[float, float, list[tuple[float, float, int]]] | None = None
        for index, (west, south, east, north) in enumerate(self.shards):
            if current is None or current[0] != south or current[1] != north:
                current = (south, north, [])
                self.rows.append(current)
            current[2].append((west, east, index))
        self._row_starts = [row[0] for row in self.rows]
        self._row_west_starts = [[column[0] for column in row[2]] for row in self.rows]

    def locate_index(self, point: tuple[float, float]) -> int:
        if not self.shards:
            raise ValueError("cannot locate a point without shards")
        lon, lat = clamp_point_to_bbox(point, self.asset_bbox)
        if not self.rows:
            raise ValueError("shard tiler has no rows")
        row_index = max(0, min(len(self.rows) - 1, bisect.bisect_right(self._row_starts, lat) - 1))
        candidate_rows = (row_index, row_index - 1, row_index + 1)
        for candidate_row in candidate_rows:
            if not 0 <= candidate_row < len(self.rows):
                continue
            south, north, columns = self.rows[candidate_row]
            if lat < south or lat > north:
                continue
            west_starts = self._row_west_starts[candidate_row]
            column_index = max(0, min(len(columns) - 1, bisect.bisect_right(west_starts, lon) - 1))
            candidate_columns = (column_index, column_index - 1, column_index + 1)
            for candidate_column in candidate_columns:
                if not 0 <= candidate_column < len(columns):
                    continue
                index = columns[candidate_column][2]
                if shard_owns_point(self.shards[index], (lon, lat), self.asset_bbox):
                    return index
        for index, shard in enumerate(self.shards):
            if shard_owns_point(shard, (lon, lat), self.asset_bbox):
                return index
        raise ValueError(f"point {point!r} is outside the shard grid")


def bucket_minimal_cells_by_chunk(
    shards: Sequence[Sequence[float]],
    cells: Iterable[dict[str, Any]],
    *,
    asset_bbox: Sequence[float],
    per_task: int,
) -> dict[int, list[dict[str, Any]]]:
    """Assign every compact cell to one shard chunk by its bbox anchor."""
    tiler = ShardTiler(shards, asset_bbox)
    size = max(1, int(per_task))
    buckets: dict[int, list[dict[str, Any]]] = {}
    for record in cells:
        anchor = bbox_center_clamped(record["bbox"], asset_bbox)
        shard_index = tiler.locate_index(anchor)
        chunk_index = shard_index // size
        buckets.setdefault(chunk_index, []).append(record)
    return buckets


def value_shards_own_minimal_cell(
    shards: Sequence[Sequence[float]],
    record: dict[str, Any],
    *,
    asset_bbox: Sequence[float],
) -> bool:
    anchor = bbox_center_clamped(record["bbox"], asset_bbox)
    return any(shard_owns_point(shard, anchor, asset_bbox) for shard in shards)
