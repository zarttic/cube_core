from fastapi import APIRouter

from grid_core.app.models.request import (
    SfcCodeDecodeRequest,
    SfcCodeEncodeRequest,
    STCodeBatchGenerateRequest,
    STCodeGenerateRequest,
    STCodeParseRequest,
)
from grid_core.app.models.response import (
    SfcCodeDecodeResponse,
    SfcCodeEncodeResponse,
    STCodeBatchGenerateResponse,
    STCodeGenerateResponse,
    STCodeParseResponse,
)
from grid_core.app.services.code_service import CodeService

router = APIRouter(prefix="/code", tags=["code"])
service = CodeService()


@router.post("/st", response_model=STCodeGenerateResponse)
def generate_st(req: STCodeGenerateRequest) -> STCodeGenerateResponse:
    result = service.generate_st_code(
        address=req.address,
        timestamp=req.timestamp,
        time_granularity=req.time_granularity,
    )
    return STCodeGenerateResponse(st_code=result.st_code)


@router.post("/parse", response_model=STCodeParseResponse)
def parse_st(req: STCodeParseRequest) -> STCodeParseResponse:
    result = service.parse_st_code(req.st_code)
    return STCodeParseResponse(
        grid_type=result.grid_type,
        grid_level=result.grid_level,
        space_code=result.space_code,
        time_code=result.time_code,
    )


@router.post("/st/batch", response_model=STCodeBatchGenerateResponse)
def batch_generate_st(req: STCodeBatchGenerateRequest) -> STCodeBatchGenerateResponse:
    st_codes = service.batch_generate_st_codes(
        grid_type=req.grid_type,
        grid_level=req.requested_grid_level,
        items=[{"space_code": item.space_code, "timestamp": item.timestamp} for item in req.items],
        time_granularity=req.time_granularity,
    )
    return STCodeBatchGenerateResponse(st_codes=st_codes, statistics={"count": len(st_codes)})


@router.post("/sfc/encode", response_model=SfcCodeEncodeResponse)
def encode_sfc(req: SfcCodeEncodeRequest) -> SfcCodeEncodeResponse:
    result = service.generate_sfc_st_code(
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


@router.post("/sfc/decode", response_model=SfcCodeDecodeResponse)
def decode_sfc(req: SfcCodeDecodeRequest) -> SfcCodeDecodeResponse:
    result = service.parse_sfc_st_code(req.code, bit_width=req.bit_width)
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
