from __future__ import annotations

from datetime import datetime

from grid_core.app.core.enums import GridType, SfcRule, TimeGranularity
from grid_core.app.core.exceptions import ValidationError
from grid_core.app.engines.registry import GridEngineRegistry
from grid_core.app.models.grid_address import GridAddress
from grid_core.app.models.request import validate_requested_grid_level
from grid_core.app.models.st_code import SfcSTCode, STCode
from grid_core.app.utils.sfc_code import decode_sfc_st_code, encode_sfc_st_code
from grid_core.app.utils.timecode import to_time_code
from grid_core.app.utils.validator import parse_st_code

# Public contract: only the three production grid types.
PREFIX_MAP = {
    GridType.GEOHASH: "gh",
    GridType.MGRS: "mgrs",
    GridType.ISEA4H: "i4h",
}
PREFIX_MAP_REVERSE = {v: k for k, v in PREFIX_MAP.items()}
TIME_CODE_FORMATS_BY_LENGTH = {
    6: "%Y%m",
    8: "%Y%m%d",
    10: "%Y%m%d%H",
    12: "%Y%m%d%H%M",
    14: "%Y%m%d%H%M%S",
}


class CodeService:
    def __init__(self, registry: GridEngineRegistry | None = None) -> None:
        self._registry = registry or GridEngineRegistry()

    def generate_st_code(
        self,
        address: GridAddress,
        timestamp: datetime,
        time_granularity: TimeGranularity,
    ) -> STCode:
        grid_type = GridType(address.grid_type)
        if grid_type not in PREFIX_MAP:
            raise ValidationError(f"Unsupported grid_type: {grid_type}")
        time_code = to_time_code(timestamp, time_granularity)
        return self.build_st_code(
            grid_type=grid_type,
            grid_level=address.grid_level,
            space_code=address.space_code,
            time_code=time_code,
        )

    def build_st_code(
        self,
        grid_type: GridType,
        grid_level: int,
        space_code: str,
        time_code: str,
    ) -> STCode:
        if grid_type not in PREFIX_MAP:
            raise ValidationError(f"Unsupported grid_type: {grid_type}")
        prefix = PREFIX_MAP[grid_type]
        st_code_str = f"{prefix}:{grid_level}:{space_code}:{time_code}"
        return STCode(
            grid_type=grid_type.value,
            grid_level=grid_level,
            space_code=space_code,
            time_code=time_code,
            st_code=st_code_str,
        )

    def parse_st_code(self, st_code: str) -> STCode:
        parsed = parse_st_code(st_code)
        prefix = parsed["prefix"]
        if prefix not in PREFIX_MAP_REVERSE:
            raise ValidationError(f"Unsupported grid prefix: {prefix}")
        grid_type = PREFIX_MAP_REVERSE[prefix]
        self._validate_time_code(parsed["time_code"])
        return STCode(
            grid_type=grid_type.value,
            grid_level=parsed["grid_level"],
            space_code=parsed["space_code"],
            time_code=parsed["time_code"],
            st_code=st_code,
        )

    def batch_generate_st_codes(
        self,
        grid_type: GridType,
        grid_level: int,
        items: list[dict],
        time_granularity: TimeGranularity,
    ) -> list[str]:
        return self.build_st_code_strings(
            grid_type=grid_type,
            grid_level=grid_level,
            space_codes=[str(item["space_code"]) for item in items],
            timestamps=[item["timestamp"] for item in items],
            time_granularity=time_granularity,
        )

    def build_st_code_strings(
        self,
        grid_type: GridType,
        grid_level: int,
        space_codes: list[str],
        timestamps: list[datetime],
        time_granularity: TimeGranularity,
    ) -> list[str]:
        """Build homogeneous ST code strings without transient response models."""
        if len(space_codes) != len(timestamps):
            raise ValidationError("space_codes and timestamps must have the same length")
        if grid_type not in PREFIX_MAP:
            raise ValidationError(f"Unsupported grid_type: {grid_type}")
        prefix = PREFIX_MAP[grid_type]
        return [
            f"{prefix}:{grid_level}:{space_code}:{to_time_code(timestamp, time_granularity)}"
            for space_code, timestamp in zip(space_codes, timestamps)
        ]

    @staticmethod
    def _validate_time_code(time_code: str) -> None:
        fmt = TIME_CODE_FORMATS_BY_LENGTH.get(len(time_code))
        if fmt is None:
            raise ValidationError("Invalid time_code length")
        try:
            datetime.strptime(time_code, fmt)
        except ValueError as exc:
            raise ValidationError("Invalid time_code value") from exc

    def generate_sfc_st_code(
        self,
        *,
        timestamp: datetime,
        rule: SfcRule | str = SfcRule.HILBERT,
        bit_width: int = 64,
        time_granularity: TimeGranularity | str = TimeGranularity.MINUTE,
        point: list[float] | None = None,
        grid_type: GridType | str | None = None,
        requested_grid_level: int | None = None,
        address: GridAddress | None = None,
    ) -> SfcSTCode:
        has_address = address is not None
        has_point = point is not None
        if has_address and has_point:
            raise ValidationError("Provide either 'address' or 'point', not both")
        if not has_address and not has_point:
            raise ValidationError("Either 'address' or 'point' must be provided")

        try:
            if has_address:
                assert address is not None
                resolved_grid_type = GridType(address.grid_type)
                resolved_level = validate_requested_grid_level(resolved_grid_type, int(address.grid_level))
                engine = self._registry.get_engine(resolved_grid_type)
                center = engine.code_to_center(address)
                lon, lat = float(center[0]), float(center[1])
                space_code: str | None = address.space_code
            else:
                if grid_type is None or requested_grid_level is None:
                    raise ValidationError("grid_type and requested_grid_level are required when encoding from point")
                resolved_grid_type = GridType(grid_type)
                resolved_level = validate_requested_grid_level(resolved_grid_type, int(requested_grid_level))
                assert point is not None
                if len(point) != 2:
                    raise ValidationError("point must contain [lon, lat]")
                lon, lat = float(point[0]), float(point[1])
                engine = self._registry.get_engine(resolved_grid_type)
                space_code = engine.locate_space_code(lon, lat, resolved_level).space_code

            return encode_sfc_st_code(
                lon=lon,
                lat=lat,
                timestamp=timestamp,
                grid_type=resolved_grid_type,
                grid_level=resolved_level,
                rule=rule,
                bit_width=bit_width,
                time_granularity=time_granularity,
                space_code=space_code,
            )
        except ValidationError:
            raise
        except ValueError as exc:
            raise ValidationError(str(exc)) from exc

    def parse_sfc_st_code(
        self,
        code: str | int,
        bit_width: int | None = None,
    ) -> SfcSTCode:
        try:
            decoded = decode_sfc_st_code(code, bit_width=bit_width)
        except ValueError as exc:
            raise ValidationError(str(exc)) from exc

        space_code: str | None = decoded.space_code
        if decoded.grid_type in ("geohash", "mgrs", "isea4h"):
            try:
                resolved_grid_type = GridType(decoded.grid_type)
                validate_requested_grid_level(resolved_grid_type, decoded.grid_level)
                engine = self._registry.get_engine(resolved_grid_type)
                space_code = engine.locate_space_code(
                    decoded.center[0], decoded.center[1], decoded.grid_level
                ).space_code
            except (ValidationError, ValueError):
                space_code = None

        if space_code != decoded.space_code:
            return decoded.model_copy(update={"space_code": space_code})
        return decoded
