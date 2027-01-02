from __future__ import annotations

from grid_core.sdk import CubeEncoderSDK
from shapely.geometry import box, shape
from shapely.ops import unary_union

from cube_web.services.grid_preview import build_continuous_mgrs_preview


def test_continuous_mgrs_preview_uses_one_utm_lattice_across_a_zone_boundary() -> None:
    bbox = [100.6447907229, 23.2863720005, 104.8299474060, 27.0611663017]
    cells = CubeEncoderSDK().cover(
        "mgrs", 0, "intersect", "polygon", bbox=bbox, crs="EPSG:4326"
    )

    preview = build_continuous_mgrs_preview(
        cells,
        requested_grid_level=0,
        target_geometry=box(*bbox).__geo_interface__,
        preview_crs="EPSG:32648",
    )

    assert len(cells) == 40
    assert len(preview) == 30
    geometries = [shape(cell.geometry) for cell in preview]
    assert all(cell.metadata["preview_only"] is True for cell in preview)
    assert all(geometry.is_valid for geometry in geometries)
    assert abs(sum(geometry.area for geometry in geometries) - unary_union(geometries).area) < 1e-9

def test_continuous_mgrs_preview_treats_geographic_preview_crs_as_auto() -> None:
    # Radar AOI crossing the UTM 29/30 boundary at longitude -6 degrees.
    bbox = [-6.654154843201911, 50.91392441247092, -2.461134386720885, 52.81874490316386]
    cells = CubeEncoderSDK().cover(
        "mgrs", 0, "intersect", "polygon", bbox=bbox, crs="EPSG:4326"
    )
    assert any(cell.space_code.startswith("29") for cell in cells)
    assert any(cell.space_code.startswith("30") for cell in cells)

    preview = build_continuous_mgrs_preview(
        cells,
        requested_grid_level=0,
        target_geometry=box(*bbox).__geo_interface__,
        preview_crs="EPSG:4326",
    )
    auto_preview = build_continuous_mgrs_preview(
        cells,
        requested_grid_level=0,
        target_geometry=box(*bbox).__geo_interface__,
        preview_crs=None,
    )

    assert len(preview) == len(auto_preview) > 0
    assert {cell.metadata["preview_projection"] for cell in preview} == {"EPSG:32630"}
    geometries = [shape(cell.geometry) for cell in preview]
    assert all(geometry.is_valid for geometry in geometries)
    assert abs(sum(geometry.area for geometry in geometries) - unary_union(geometries).area) < 1e-9
