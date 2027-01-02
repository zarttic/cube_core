"""Unit and integration tests for 64-bit / 128-bit Morton & Hilbert SFC ST codes."""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError as PydanticValidationError

from grid_core.app.core.enums import GridType, SfcRule, TimeGranularity
from grid_core.app.core.exceptions import ValidationError
from grid_core.app.models.grid_address import GridAddress
from grid_core.app.models.request import SfcCodeDecodeRequest, SfcCodeEncodeRequest
from grid_core.app.services.code_service import CodeService
from grid_core.app.utils.sfc_code import (
    decode_sfc_st_code,
    encode_all_sfc_codes,
    encode_sfc_st_code,
    hilbert_d2xy,
    hilbert_xy2d,
    morton_d2xy,
    morton_xy2d,
    parse_time_bucket_to_utc,
)
from grid_core.sdk import CubeEncoderSDK

REPRESENTATIVE_POINTS = [
    ("beijing", 116.391, 39.907),
    ("equator_prime", 0.0, 0.0),
    ("sw_corner", -180.0, -90.0),
    ("ne_corner", 180.0, 90.0),
    ("nw_corner", -180.0, 90.0),
    ("se_corner", 180.0, -90.0),
]

PRODUCTION_LEVELS = {
    GridType.GEOHASH: 5,
    GridType.MGRS: 3,
    GridType.ISEA4H: 6,
}


@pytest.mark.parametrize("order", [1, 2, 3, 4, 5])
def test_morton_and_hilbert_exhaustive_bijection(order: int) -> None:
    n = 1 << order
    total = n * n
    seen_morton: set[int] = set()
    seen_hilbert: set[int] = set()
    for x in range(n):
        for y in range(n):
            dm = morton_xy2d(x, y, order)
            dh = hilbert_xy2d(x, y, order)
            assert morton_d2xy(dm, order) == (x, y)
            assert hilbert_d2xy(dh, order) == (x, y)
            seen_morton.add(dm)
            seen_hilbert.add(dh)
    assert len(seen_morton) == total
    assert len(seen_hilbert) == total


@pytest.mark.parametrize("order", [2, 3, 4, 5])
def test_hilbert_consecutive_steps_are_unit_manhattan_distance(order: int) -> None:
    total = 1 << (2 * order)
    prev = hilbert_d2xy(0, order)
    for d in range(1, total):
        curr = hilbert_d2xy(d, order)
        assert abs(curr[0] - prev[0]) + abs(curr[1] - prev[1]) == 1
        prev = curr


@pytest.mark.parametrize("order", [20, 32])
def test_high_order_morton_and_hilbert_roundtrip(order: int) -> None:
    max_coord = (1 << order) - 1
    samples = [
        (0, 0),
        (max_coord, 0),
        (0, max_coord),
        (max_coord, max_coord),
        (max_coord // 2, max_coord // 2),
    ]
    rng = random.Random(20270102 + order)
    for _ in range(50):
        samples.append((rng.randint(0, max_coord), rng.randint(0, max_coord)))

    for x, y in samples:
        dm = morton_xy2d(x, y, order)
        dh = hilbert_xy2d(x, y, order)
        assert morton_d2xy(dm, order) == (x, y)
        assert hilbert_d2xy(dh, order) == (x, y)


@pytest.mark.parametrize("name,lon,lat", REPRESENTATIVE_POINTS)
@pytest.mark.parametrize("rule", [SfcRule.MORTON, SfcRule.HILBERT])
@pytest.mark.parametrize("bit_width", [64, 128])
def test_sfc_st_code_encode_decode_roundtrip_and_boundaries(
    name: str,
    lon: float,
    lat: float,
    rule: SfcRule,
    bit_width: int,
) -> None:
    _ = name
    ts = datetime(2026, 6, 15, 14, 25, 36, tzinfo=timezone.utc)
    encoded = encode_sfc_st_code(
        lon=lon,
        lat=lat,
        timestamp=ts,
        grid_type=GridType.GEOHASH,
        grid_level=6,
        rule=rule,
        bit_width=bit_width,
        time_granularity=TimeGranularity.SECOND,
    )

    assert encoded.rule == rule.value
    assert encoded.bit_width == bit_width
    assert encoded.grid_type == "geohash"
    assert encoded.grid_level == 6
    assert len(encoded.code_hex) == (16 if bit_width == 64 else 32)
    assert encoded.bbox[0] <= lon <= encoded.bbox[2]
    assert encoded.bbox[1] <= lat <= encoded.bbox[3]

    # Decode from hex string, decimal string, and int (both auto and explicit bit_width).
    for raw in (encoded.code_hex, f"0x{encoded.code_hex}", encoded.code_int, int(encoded.code_int)):
        decoded = decode_sfc_st_code(raw)
        assert decoded.rule == rule.value
        assert decoded.bit_width == bit_width
        assert decoded.grid_type == "geohash"
        assert decoded.grid_level == 6
        assert decoded.spatial_index == encoded.spatial_index
        assert decoded.code_hex == encoded.code_hex
        assert decoded.code_int == encoded.code_int
        assert decoded.timestamp == encoded.timestamp
        assert decoded.time_code == encoded.time_code
        assert decoded.center == encoded.center
        assert decoded.bbox == encoded.bbox

    # Precision check: 64-bit (~38m lon / 19m lat), 128-bit (<1e-7 deg).
    tol_lon = 360.0 / (1 << (20 if bit_width == 64 else 32))
    tol_lat = 180.0 / (1 << (20 if bit_width == 64 else 32))
    assert abs(encoded.center[0] - lon) <= tol_lon * 0.5 + 1e-12
    assert abs(encoded.center[1] - lat) <= tol_lat * 0.5 + 1e-12

    if bit_width == 64:
        assert encoded.time_code == "20260615"
    else:
        assert encoded.time_code == "20260615142536"
        assert encoded.timestamp == "2026-06-15T14:25:36Z"


@pytest.mark.parametrize("grid_type", [GridType.GEOHASH, GridType.MGRS, GridType.ISEA4H])
@pytest.mark.parametrize("rule", [SfcRule.MORTON, SfcRule.HILBERT])
@pytest.mark.parametrize("bit_width", [64, 128])
def test_grid_type_and_level_lossless_restoration(
    grid_type: GridType,
    rule: SfcRule,
    bit_width: int,
) -> None:
    ts = datetime(2025, 11, 20, 8, 15, 0, tzinfo=timezone.utc)
    level = PRODUCTION_LEVELS[grid_type]
    encoded = encode_sfc_st_code(
        lon=116.391,
        lat=39.907,
        timestamp=ts,
        grid_type=grid_type,
        grid_level=level,
        rule=rule,
        bit_width=bit_width,
        time_granularity=TimeGranularity.MINUTE,
    )
    decoded = decode_sfc_st_code(encoded.code_hex)
    assert decoded.grid_type == grid_type.value
    assert decoded.grid_level == level
    assert decoded.rule == rule.value
    assert decoded.bit_width == bit_width


def test_spatial_locality_nearby_points_closer_than_distant() -> None:
    ts = datetime(2026, 5, 1, 0, 0, 0, tzinfo=timezone.utc)
    beijing = (116.391, 39.907)
    nearby = (116.393, 39.908)  # ~200m away
    distant = (-74.006, 40.7128)  # New York

    for rule in (SfcRule.MORTON, SfcRule.HILBERT):
        for bit_width in (64, 128):
            c_bj = int(encode_sfc_st_code(*beijing, ts, GridType.GEOHASH, 5, rule=rule, bit_width=bit_width).spatial_index)
            c_near = int(encode_sfc_st_code(*nearby, ts, GridType.GEOHASH, 5, rule=rule, bit_width=bit_width).spatial_index)
            c_far = int(encode_sfc_st_code(*distant, ts, GridType.GEOHASH, 5, rule=rule, bit_width=bit_width).spatial_index)
            assert abs(c_bj - c_near) < abs(c_bj - c_far)


def test_encode_all_sfc_codes_matches_individual_encoders() -> None:
    ts = datetime(2024, 6, 15, 10, 20, 30, tzinfo=timezone.utc)
    bundle = encode_all_sfc_codes(116.391, 39.907, ts, GridType.MGRS, 3, time_granularity=TimeGranularity.SECOND)
    m64 = encode_sfc_st_code(116.391, 39.907, ts, GridType.MGRS, 3, rule="morton", bit_width=64, time_granularity="second")
    h64 = encode_sfc_st_code(116.391, 39.907, ts, GridType.MGRS, 3, rule="hilbert", bit_width=64, time_granularity="second")
    m128 = encode_sfc_st_code(116.391, 39.907, ts, GridType.MGRS, 3, rule="morton", bit_width=128, time_granularity="second")
    h128 = encode_sfc_st_code(116.391, 39.907, ts, GridType.MGRS, 3, rule="hilbert", bit_width=128, time_granularity="second")

    assert bundle["morton_code_64"] == int(m64.code_int)
    assert bundle["hilbert_code_64"] == int(h64.code_int)
    assert bundle["morton_code_128"] == m128.code_hex
    assert bundle["hilbert_code_128"] == h128.code_hex


def test_parse_time_bucket_to_utc_variants_and_clamping() -> None:
    assert parse_time_bucket_to_utc("2024") == datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("202406") == datetime(2024, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("2024-06") == datetime(2024, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("20240615") == datetime(2024, 6, 15, 0, 0, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("20240615-000000007") == datetime(2024, 6, 15, 0, 0, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("2024061512") == datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("202406151234") == datetime(2024, 6, 15, 12, 34, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("20240615123456") == datetime(2024, 6, 15, 12, 34, 56, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc("2024-06-15T20:30:00+08:00") == datetime(2024, 6, 15, 12, 30, 0, tzinfo=timezone.utc)
    assert parse_time_bucket_to_utc(None) == datetime(1970, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    # Pre-1970 clamps to epoch day 0; far future (>2149) clamps to 65535.
    early = encode_sfc_st_code(0.0, 0.0, datetime(1960, 1, 1, tzinfo=timezone.utc), "geohash", 5, bit_width=64)
    assert early.time_code == "19700101"
    late = encode_sfc_st_code(0.0, 0.0, datetime(2200, 1, 1, tzinfo=timezone.utc), "geohash", 5, bit_width=64)
    assert late.timestamp.startswith((datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(days=65535)).strftime("%Y-%m-%d"))


@pytest.mark.parametrize("grid_type", [GridType.GEOHASH, GridType.MGRS, GridType.ISEA4H])
@pytest.mark.parametrize("rule", [SfcRule.MORTON, SfcRule.HILBERT])
@pytest.mark.parametrize("bit_width", [64, 128])
def test_code_service_and_sdk_point_and_address_modes(
    grid_type: GridType,
    rule: SfcRule,
    bit_width: int,
) -> None:
    sdk = CubeEncoderSDK()
    service = CodeService()
    level = PRODUCTION_LEVELS[grid_type]
    ts = datetime(2026, 4, 24, 9, 30, 0, tzinfo=timezone.utc)
    point = [116.391, 39.907]

    # Point mode via SDK
    by_point = sdk.generate_sfc_st_code(
        point=point,
        grid_type=grid_type,
        requested_grid_level=level,
        timestamp=ts,
        rule=rule,
        bit_width=bit_width,
        time_granularity=TimeGranularity.MINUTE,
    )
    assert by_point.grid_type == grid_type.value
    assert by_point.grid_level == level
    assert by_point.space_code is not None

    decoded_point = sdk.parse_sfc_st_code(by_point.code_hex)
    assert decoded_point.grid_type == grid_type.value
    assert decoded_point.grid_level == level
    assert decoded_point.space_code == by_point.space_code

    # Address mode via CodeService
    cell = sdk.locate(grid_type=grid_type, requested_grid_level=level, point=point)
    address = GridAddress(
        grid_type=cell.grid_type,
        grid_level=cell.grid_level,
        space_code=cell.space_code,
        topology_code=cell.topology_code,
    )
    by_address = service.generate_sfc_st_code(
        address=address,
        timestamp=ts,
        rule=rule,
        bit_width=bit_width,
        time_granularity=TimeGranularity.MINUTE,
    )
    assert by_address.space_code == address.space_code
    decoded_addr = service.parse_sfc_st_code(by_address.code_int, bit_width=bit_width)
    assert decoded_addr.grid_type == grid_type.value
    assert decoded_addr.grid_level == level
    assert decoded_addr.space_code == address.space_code


def test_request_model_and_service_validation() -> None:
    ts = datetime(2026, 4, 24, 9, 30, 0, tzinfo=timezone.utc)
    # Neither point nor address
    with pytest.raises(PydanticValidationError):
        SfcCodeEncodeRequest(timestamp=ts)

    # Both point and address
    with pytest.raises(PydanticValidationError):
        SfcCodeEncodeRequest(
            point=[116.391, 39.907],
            grid_type=GridType.GEOHASH,
            requested_grid_level=5,
            address=GridAddress(grid_type="geohash", grid_level=5, space_code="wx4g0"),
            timestamp=ts,
        )

    # Valid decode request
    req = SfcCodeDecodeRequest(code="deadbeef01234567")
    assert req.bit_width is None

    # Invalid code triggers ValidationError in service
    service = CodeService()
    with pytest.raises(ValidationError):
        service.parse_sfc_st_code("not-a-valid-hex-code!")
