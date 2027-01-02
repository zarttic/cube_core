from typing import Optional

from pydantic import BaseModel


class STCode(BaseModel):
    """ST (Space-Time) code combining a grid address with a time code.

    Fields match the stable public SDK contract:
      grid_type, grid_level, space_code, time_code, st_code
    """

    grid_type: str
    grid_level: int
    space_code: str
    time_code: str
    st_code: str


class SfcSTCode(BaseModel):
    """Reversible 64-bit / 128-bit Space-Filling Curve (Morton/Hilbert) ST code."""

    rule: str
    bit_width: int
    grid_type: str
    grid_level: int
    spatial_index: str
    center: list[float]
    bbox: list[float]
    timestamp: str
    time_code: str
    time_granularity: str
    space_code: Optional[str] = None
    code_hex: str
    code_int: str
