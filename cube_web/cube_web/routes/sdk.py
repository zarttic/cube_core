from __future__ import annotations

from typing import Literal

from cube_split.read.carbon_query import query_carbon_observations
from fastapi import APIRouter, HTTPException
from grid_core.app.utils.geometry import bbox_to_polygon
from grid_core.sdk import (
    BatchAddressRequest,
    BatchGeometryResponse,
    ChildrenRequest,
    ChildrenResponse,
    CodeToGeometryRequest,
    CoverRequest,
    CoverResponse,
    CubeEncoderSDK,
    GeometryResponse,
    GridCell,
    LocateRequest,
    LocateResponse,
    NeighborsRequest,
    NeighborsResponse,
    ParentRequest,
    ParentResponse,
    SfcCodeDecodeRequest,
    SfcCodeDecodeResponse,
    SfcCodeEncodeRequest,
    SfcCodeEncodeResponse,
    STCodeBatchGenerateRequest,
    STCodeBatchGenerateResponse,
    STCodeGenerateRequest,
    STCodeGenerateResponse,
    STCodeParseRequest,
    STCodeParseResponse,
)
from pydantic import Field

from cube_web.schemas import SpatiotemporalQueryRequest
from cube_web.services.grid_preview import build_continuous_mgrs_preview
from cube_web.services.preview_limits import (
    cover_preview_cells,
    ensure_preview_children_within_limit,
    preview_max_cells,
    truncation_notice,
)


class WebCoverRequest(CoverRequest):
    """Grid cover request with an explicit, display-only preview hint."""

    preview_mode: Literal["native", "continuous"] = "native"
    preview_crs: str | None = None


class WebCoverResponse(CoverResponse):
    """The web facade may return a separate display-only cell collection."""

    preview_cells: list[GridCell] = Field(default_factory=list)
    # Set when the preview was cut at CUBE_WEB_PREVIEW_MAX_CELLS so the UI can say so.
    truncated: bool = False
    notice: str | None = None


def create_sdk_router(sdk: CubeEncoderSDK) -> APIRouter:
    router = APIRouter(tags=["sdk-web"])

    @router.post("/grid/locate", response_model=LocateResponse)
    def locate(req: LocateRequest) -> LocateResponse:
        cell = sdk.locate(grid_type=req.grid_type, requested_grid_level=req.requested_grid_level, point=req.point)
        return LocateResponse(cell=cell)

    @router.post("/grid/cover", response_model=WebCoverResponse)
    def cover(req: WebCoverRequest) -> WebCoverResponse:
        # A cover materialises every cell in memory, so it is bounded and truncated at
        # the preview limit instead of allocating the whole extent (see preview_limits:
        # an unbounded request froze the host on 2026-09-17).
        cells, truncated = cover_preview_cells(
            sdk,
            grid_type=req.grid_type,
            grid_level=req.requested_grid_level,
            cover_mode=req.cover_mode,
            boundary_type=req.boundary_type,
            bbox=req.bbox,
            geometry=req.geometry,
            crs=req.crs,
        )
        preview_cells: list[GridCell] = []
        if req.preview_mode == "continuous" and req.grid_type.value == "mgrs":
            target_geometry = req.geometry
            if target_geometry is None and req.bbox is not None:
                target_geometry = bbox_to_polygon(req.bbox).__geo_interface__
            if target_geometry is not None:
                preview_cells = build_continuous_mgrs_preview(
                    cells,
                    requested_grid_level=req.requested_grid_level,
                    target_geometry=target_geometry,
                    preview_crs=req.preview_crs,
                )
        return WebCoverResponse(
            grid_type=req.grid_type.value,
            requested_grid_level=req.requested_grid_level,
            cover_mode=req.cover_mode.value,
            cells=cells,
            preview_cells=preview_cells,
            truncated=truncated,
            notice=truncation_notice(preview_max_cells()) if truncated else None,
            statistics={"cell_count": len(cells), "preview_cell_count": len(preview_cells)},
        )

    @router.post("/topology/neighbors", response_model=NeighborsResponse)
    def neighbors(req: NeighborsRequest) -> NeighborsResponse:
        addresses = sdk.neighbors(req.address, k=req.k)
        return NeighborsResponse(addresses=addresses, statistics={"count": len(addresses)})

    @router.post("/topology/geometry", response_model=GeometryResponse)
    def code_to_geometry(req: CodeToGeometryRequest) -> GeometryResponse:
        geometry = sdk.code_to_geometry(req.address, boundary_type=req.boundary_type)
        return GeometryResponse(geometry=geometry)

    @router.post("/topology/geometries", response_model=BatchGeometryResponse)
    def codes_to_geometries(req: BatchAddressRequest) -> BatchGeometryResponse:
        geometries = sdk.codes_to_geometries(req.addresses, boundary_type=req.boundary_type)
        return BatchGeometryResponse(geometries=geometries, statistics={"count": len(geometries)})

    @router.post("/topology/parent", response_model=ParentResponse)
    def parent(req: ParentRequest) -> ParentResponse:
        address = sdk.parent(req.address)
        return ParentResponse(address=address)

    @router.post("/topology/children", response_model=ChildrenResponse)
    def children(req: ChildrenRequest) -> ChildrenResponse:
        # Children grow by the branching factor per level; bound the extrapolation
        # before the engine builds the whole list in memory.
        ensure_preview_children_within_limit(
            sdk, address=req.address, target_grid_level=req.target_grid_level,
        )
        addresses = sdk.children(req.address, req.target_grid_level)
        return ChildrenResponse(addresses=addresses, statistics={"count": len(addresses)})

    @router.post("/code/st", response_model=STCodeGenerateResponse)
    def generate_st(req: STCodeGenerateRequest) -> STCodeGenerateResponse:
        result = sdk.generate_st_code(
            address=req.address,
            timestamp=req.timestamp,
            time_granularity=req.time_granularity,
        )
        return STCodeGenerateResponse(st_code=result.st_code)

    @router.post("/code/GNse", response_model=STCodeParseResponse)
    def parse_st(req: STCodeParseRequest) -> STCodeParseResponse:
        result = sdk.parse_st_code(req.st_code)
        return STCodeParseResponse(
            grid_type=result.grid_type,
            grid_level=result.grid_level,
            space_code=result.space_code,
            time_code=result.time_code,
        )

    @router.post("/code/st/batch", response_model=STCodeBatchGenerateResponse)
    def batch_generate_st(req: STCodeBatchGenerateRequest) -> STCodeBatchGenerateResponse:
        st_codes = sdk.generate_st_codes(
            grid_type=req.grid_type,
            grid_level=req.requested_grid_level,
            space_codes=[item.space_code for item in req.items],
            timestamps=[item.timestamp for item in req.items],
            time_granularity=req.time_granularity,
        )
        return STCodeBatchGenerateResponse(st_codes=st_codes, statistics={"count": len(st_codes)})

    @router.post("/code/sfc/encode", response_model=SfcCodeEncodeResponse)
    def encode_sfc(req: SfcCodeEncodeRequest) -> SfcCodeEncodeResponse:
        result = sdk.generate_sfc_st_code(
            timestamp=req.timestamp,
            rule=req.rule,
            bit_width=req.bit_width,
            time_granularity=req.time_granularity,
            point=req.point,
            grid_type=req.grid_type,
            requested_grid_level=req.requested_grid_level,
            address=req.address,
        )
        return SfcCodeEncodeResponse(
            rule=result.rule,
            bit_width=result.bit_width,
            grid_type=result.grid_type,
            grid_level=result.grid_level,
            spatial_index=result.spatial_index,
            center=result.center,
            bbox=result.bbox,
            timestamp=result.timestamp,
            time_code=result.time_code,
            space_code=result.space_code,
            code_hex=result.code_hex,
            code_int=result.code_int,
        )

    @router.post("/code/sfc/decode", response_model=SfcCodeDecodeResponse)
    def decode_sfc(req: SfcCodeDecodeRequest) -> SfcCodeDecodeResponse:
        result = sdk.parse_sfc_st_code(req.code, bit_width=req.bit_width)
        return SfcCodeDecodeResponse(
            rule=result.rule,
            bit_width=result.bit_width,
            grid_type=result.grid_type,
            grid_level=result.grid_level,
            spatial_index=result.spatial_index,
            center=result.center,
            bbox=result.bbox,
            timestamp=result.timestamp,
            time_code=result.time_code,
            space_code=result.space_code,
            code_hex=result.code_hex,
            code_int=result.code_int,
        )

    @router.post("/query/st")
    def spatiotemporal_query(req: SpatiotemporalQueryRequest) -> dict:
        bbox = req.bbox
        if bbox is None:
            if not req.point:
                raise HTTPException(status_code=422, detail="point or bbox is required")
            lon, lat = map(float, req.point[:2])
            epsilon = 0.00001
            bbox = [lon - epsilon, lat - epsilon, lon + epsilon, lat + epsilon]
        rows = query_carbon_observations(
            bbox=[float(value) for value in bbox],
            time_start=req.time_start,
            time_end=req.time_end,
            quality_flags=req.quality_flags,
            product_type=req.product_type,
            grid_type=req.grid_type,
            grid_level=req.grid_level,
            cube_version=req.cube_version,
            limit=req.limit,
        )
        return {
            "data_type": req.data_type,
            "query_mode": "point" if req.point is not None and req.bbox is None else "bbox",
            "grid_type": req.grid_type,
            "grid_level": req.grid_level,
            "time_start": req.time_start,
            "time_end": req.time_end,
            "statistics": {"count": len(rows)},
            "items": rows,
        }

    return router
