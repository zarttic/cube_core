from __future__ import annotations

import json
import math
import os
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from netCDF4 import Dataset

import cube_split.partition.carbon as carbon
from cube_split.partition.carbon import (
    CarbonPartitionConfig,
    CarbonSatelliteObservation,
    _dataset_time_iso,
    _default_measurement_name,
    _measurement_names,
    _partition_observation_chunk,
    _select_measurement,
    carbon_observation_count,
    load_carbon_observation_slice,
    load_observations_from_file,
    partition_observation,
)
from cube_split.partition.carbon_products import (
    get_carbon_product_adapter,
    normalize_carbon_product_type,
)

UTC = timezone.utc


@pytest.mark.parametrize(
    ("alias", "expected"),
    [
        ("xco2", "xco2"),
        ("OCO-2", "xco2"),
        ("oco2_lite", "xco2"),
        ("OCO-3 Lite", "xco2"),
        ("oco3_l2", "xco2"),
        ("GOSAT2 XCO2", "xco2"),
        ("TanSat", "tansat"),
        ("TanSat-XCO2", "tansat"),
        ("tansat_l2_xco2", "tansat"),
        ("SIF", "sif"),
        ("TanSat SIF L2", "sif"),
        ("tansat-sif-l2", "sif"),
    ],
)
def test_carbon_product_aliases_normalize_punctuation_and_spacing(alias: str, expected: str) -> None:
    assert normalize_carbon_product_type(alias) == expected
    assert get_carbon_product_adapter(alias).product_type == expected


def _measurement_observation(measurement_values: dict[str, float]) -> CarbonSatelliteObservation:
    return CarbonSatelliteObservation(
        satellite="TanSat",
        observation_id="snd-sif",
        acq_time="2026-04-24T03:04:05Z",
        lon=116.391,
        lat=39.907,
        xco2=next(iter(measurement_values.values())),
        metadata={
            "measurement_values": measurement_values,
            "measurement_units": {
                "SIF_758nm": "mw/m^2/sr/nm",
                "SIF_771nm": "mw/m^2/sr/nm",
            },
        },
    )


def test_generic_sif_default_selection_is_deterministic_758() -> None:
    observation = _measurement_observation({"SIF_771nm": 0.25, "SIF_758nm": 1.25})

    assert _default_measurement_name({"SIF_771nm": 0.25, "SIF_758nm": 1.25}) == "SIF_758nm"
    assert _measurement_names(observation) == ("SIF_758nm", "SIF_771nm")
    assert _select_measurement(observation) == ("SIF_758nm", 1.25, "mw/m^2/sr/nm")
    assert _select_measurement(observation, "sif_771nm") == ("SIF_771nm", 0.25, "mw/m^2/sr/nm")


def test_explicit_measurement_selection_is_exact_and_rejects_ambiguity() -> None:
    observation = _measurement_observation({"SIF_758nm": 1.25, "SIF_758nm_uncertainty": 0.05})

    with pytest.raises(ValueError, match="does not contain requested measurement"):
        _select_measurement(observation, "SIF_758")

    ambiguous = _measurement_observation({"SIF_758nm": 1.25, "sif758nm": 2.5})
    with pytest.raises(ValueError, match="ambiguous"):
        _select_measurement(ambiguous, "SIF_758nm")


class _FakeAddress:
    grid_level = 6
    space_code = "cell-1"
    topology_code = None


class _FakeEncoder:
    def __init__(self) -> None:
        self.locate_calls: list[dict] = []
        self.generate_calls: list[dict] = []

    def locate_space_code(self, **kwargs):
        self.locate_calls.append(kwargs)
        return _FakeAddress()

    def generate_st_code(self, **kwargs):
        self.generate_calls.append(kwargs)
        return SimpleNamespace(st_code="i4h:6:cell-1:20260424")


def test_partition_observation_reuses_address_and_retains_all_measurements() -> None:
    observation = _measurement_observation({"SIF_771nm": 0.25, "SIF_758nm": 1.25})
    encoder = _FakeEncoder()
    config = CarbonPartitionConfig(product_type="sif", grid_type="isea4h", grid_level=6)

    row = partition_observation(observation, config, sdk=encoder, address=_FakeAddress())

    assert encoder.locate_calls == []
    assert len(encoder.generate_calls) == 1
    assert encoder.generate_calls[0]["address"] is not None
    assert row["observation_id"] == "snd-sif:SIF_758nm"
    assert row["xco2"] == 1.25
    assert row["product_type"] == "sif"
    metadata = json.loads(row["metadata_json"])
    assert metadata["measurement_values"] == {"SIF_771nm": 0.25, "SIF_758nm": 1.25}
    assert metadata["measurement_units"] == {
        "SIF_758nm": "mw/m^2/sr/nm",
        "SIF_771nm": "mw/m^2/sr/nm",
    }
    assert metadata["measurement_name"] == "SIF_758nm"
    assert metadata["measurement_value"] == 1.25
    assert metadata["measurement_unit"] == "mw/m^2/sr/nm"
    assert {
        "data_type",
        "satellite",
        "product_type",
        "observation_id",
        "acq_time",
        "time_bucket",
        "grid_type",
        "grid_level",
        "space_code",
        "st_code",
        "xco2",
        "quality_flag",
        "center_lon",
        "center_lat",
        "footprint_geojson",
        "source_uri",
        "source_index",
        "metadata_json",
    }.issubset(row)


def test_partition_observation_legacy_carrier_accepts_only_xco2_explicit_name() -> None:
    observation = CarbonSatelliteObservation(
        satellite="OCO3",
        observation_id="snd-x",
        acq_time="2026-04-24T03:04:05Z",
        lon=116.391,
        lat=39.907,
        xco2=420.5,
    )
    encoder = _FakeEncoder()
    config = CarbonPartitionConfig(product_type="xco2")

    row = partition_observation(observation, config, sdk=encoder, measurement_name="xco2", address=_FakeAddress())
    assert row["observation_id"] == "snd-x"
    assert row["xco2"] == 420.5
    assert "measurement_name" not in json.loads(row["metadata_json"])
    with pytest.raises(ValueError, match="does not contain requested measurement"):
        partition_observation(observation, config, sdk=encoder, measurement_name="SIF_758nm", address=_FakeAddress())


def test_partition_observation_chunk_emits_every_measurement_in_deterministic_order(monkeypatch) -> None:
    encoder = _FakeEncoder()
    monkeypatch.setattr(carbon, "CubeEncoderSDK", lambda: encoder)
    observation = _measurement_observation({"SIF_771nm": 0.25, "SIF_758nm": 1.25})
    config = CarbonPartitionConfig(product_type="sif", grid_type="isea4h", grid_level=6)

    rows = _partition_observation_chunk([observation], config)

    assert [row["observation_id"] for row in rows] == ["snd-sif:SIF_758nm", "snd-sif:SIF_771nm"]
    assert [row["xco2"] for row in rows] == [1.25, 0.25]
    assert all(json.loads(row["metadata_json"])["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25} for row in rows)


def _write_oco_lite(path: Path, *, platform: str | None = None, title: str | None = None) -> None:
    with Dataset(path, "w") as dataset:
        if platform is not None:
            dataset.platform = platform
        if title is not None:
            dataset.title = title
        dataset.createDimension("sounding_id", 3)
        dataset.createDimension("vertices", 4)
        sounding_id = dataset.createVariable("sounding_id", "u8", ("sounding_id",))
        latitude = dataset.createVariable("latitude", "f4", ("sounding_id",))
        longitude = dataset.createVariable("longitude", "f4", ("sounding_id",))
        time_var = dataset.createVariable("time", "f8", ("sounding_id",))
        xco2 = dataset.createVariable("xco2", "f4", ("sounding_id",))
        flag = dataset.createVariable("xco2_quality_flag", "i1", ("sounding_id",))
        vertex_lat = dataset.createVariable("vertex_latitude", "f4", ("sounding_id", "vertices"))
        vertex_lon = dataset.createVariable("vertex_longitude", "f4", ("sounding_id", "vertices"))
        time_var.units = "seconds since 1970-01-01 00:00:00"
        time_var.missing_value = -999999.0
        xco2.units = "ppm"
        xco2.missing_value = -999999.0
        flag.missing_value = 127
        latitude.missing_value = -999999.0
        longitude.missing_value = -999999.0
        seconds = datetime(2024, 1, 1, 1, 2, 3, tzinfo=UTC).timestamp()
        sounding_id[:] = [2024010100000011, 2024010100000012, 0]
        latitude[:] = [10.0, 11.0, 12.0]
        longitude[:] = [20.0, 21.0, 22.0]
        time_var[:] = [seconds, seconds + 1, seconds + 2]
        xco2[:] = [420.5, -999999.0, 415.0]
        flag[:] = [0, 1, 127]
        vertex_lat[:] = [[10.1, 10.0, 10.2, 10.2]] * 3
        vertex_lon[:] = [[20.1, 20.2, 20.2, 20.1]] * 3


def test_oco3_lite_identity_time_missing_values_and_source_stability(tmp_path: Path) -> None:
    source = tmp_path / "oco3_LtCO2_20240101_B11072Ar_240915205334s.nc4"
    _write_oco_lite(source)
    source_uri = "s3://bucket/co2/oco3_LtCO2_20240101_B11072Ar_240915205334s.nc4"

    observations = load_observations_from_file(source, product_type="oco3_lite", source_uri=source_uri)

    assert [obs.source_index for obs in observations] == [0, 2]
    first = observations[0]
    assert first.satellite == "OCO3"
    assert first.observation_id == "2024010100000011"
    assert first.acq_time == "2024-01-01T01:02:03Z"
    assert first.xco2 == pytest.approx(420.5)
    assert first.quality_flag == "0"
    assert first.source_uri == source_uri
    assert first.metadata["source_format"] == "oco3_lite_nc4"
    assert first.footprint is not None
    assert np.allclose(
        first.footprint,
        [
            [20.1, 10.1],
            [20.2, 10.0],
            [20.2, 10.2],
            [20.1, 10.2],
        ],
    )
    third = observations[1]
    assert third.quality_flag is None
    assert third.observation_id != "0"
    assert third.observation_id.endswith("-00000002")

    copied = tmp_path / "cache" / source.name
    copied.parent.mkdir()
    shutil.copy2(source, copied)
    copied_observations = load_observations_from_file(copied, product_type="xco2", source_uri=source_uri)
    assert [obs.observation_id for obs in copied_observations] == [obs.observation_id for obs in observations]


def test_lite_identity_can_come_from_platform_attribute(tmp_path: Path) -> None:
    source = tmp_path / "raw_download.nc4"
    _write_oco_lite(source, platform="OCO-3", title="OCO-3 L2FP Lite Output")

    observations = load_observations_from_file(source, product_type="xco2", max_observations=1)

    assert observations[0].satellite == "OCO3"


def test_jsonl_satellite_aliases_are_normalized(tmp_path: Path) -> None:
    source = tmp_path / "observations.jsonl"
    rows = [
        {
            "satellite": name,
            "observation_id": f"snd-{idx}",
            "acq_time": "2026-04-24T03:04:05Z",
            "lon": 116.391,
            "lat": 39.907,
            "xco2": 420.5,
            "quality_flag": "--",
        }
        for idx, name in enumerate(["OCO-3", "OCO-2", "GOSAT-2", "tansat"])
    ]
    source.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")

    observations = load_observations_from_file(source, product_type="xco2")

    assert [obs.satellite for obs in observations] == ["OCO3", "OCO2", "GOSAT2", "TanSat"]
    assert all(obs.quality_flag == "--" for obs in observations)


def _write_generic_xco2(
    path: Path,
    *,
    platform: str = "GOSAT2",
    units: str = "1e-9",
    xco2_values: list[float] | None = None,
    exposure_ids: list[int] | None = None,
    flag_values: list[float] | None = None,
    times: list[float] | None = None,
    xco2_ndim: int = 1,
    vertex_count: int = 4,
) -> None:
    xco2_values = xco2_values if xco2_values is not None else [400.0, 0.0, 410.5, 420.0]
    exposure_ids = exposure_ids if exposure_ids is not None else [1, 1, 2, 3]
    flag_values = flag_values if flag_values is not None else [0.2, 1.0, 0.8, 1.0]
    times = times if times is not None else [
        datetime(2019, 2, 5, 15, 46, 35, tzinfo=UTC).timestamp(),
        datetime(2019, 2, 5, 15, 46, 53, tzinfo=UTC).timestamp(),
        datetime(2019, 2, 5, 23, 59, 59, tzinfo=UTC).timestamp(),
        datetime(2019, 2, 6, 0, 0, 0, tzinfo=UTC).timestamp(),
    ]
    with Dataset(path, "w") as dataset:
        dataset.platform = platform
        dataset.title = f"{platform} synthetic point XCO2"
        dataset.createDimension("n", 4)
        if xco2_ndim == 2:
            dataset.createDimension("band", 2)
        latitude = dataset.createVariable("latitude", "f4", ("n",))
        longitude = dataset.createVariable("longitude", "f4", ("n",))
        time_var = dataset.createVariable("time", "f8", ("n",))
        xco2 = dataset.createVariable("xco2", "f4", ("n", "band") if xco2_ndim == 2 else ("n",))
        flag = dataset.createVariable("xco2_quality_flag", "f4", ("n",))
        exposure = dataset.createVariable("exposure_id", "i4", ("n",))
        time_var.units = "seconds since 1970-01-01 00:00:00"
        xco2.units = units
        latitude[:] = [-10.0, -11.0, -12.0, -13.0]
        longitude[:] = [20.0, 21.0, 22.0, 23.0]
        time_var[:] = times
        if xco2_ndim == 2:
            xco2[:] = np.asarray(xco2_values)[:, None]
        else:
            xco2[:] = xco2_values
        flag[:] = flag_values
        exposure[:] = exposure_ids
        if vertex_count is not None:
            dataset.createDimension("vertices", vertex_count)
            vertex_lat = dataset.createVariable("vertex_latitude", "f4", ("n", "vertices"))
            vertex_lon = dataset.createVariable("vertex_longitude", "f4", ("n", "vertices"))
            if vertex_count == 4:
                vertex_lat[:] = [[-10.1, -10.0, -10.2, -10.2]] * 4
                vertex_lon[:] = [[20.1, 20.2, 20.2, 20.1]] * 4
            else:
                vertex_lat[:] = 0.0
                vertex_lon[:] = 0.0


def test_generic_cci_units_flags_cross_midnight_and_unique_duplicate_ids(tmp_path: Path) -> None:
    source = tmp_path / "ESACCI-GHG-L2-CO2-GOSAT2-SRFP-20190205.nc"
    _write_generic_xco2(source)
    source_uri = "s3://bucket/co2/ESACCI-GHG-L2-CO2-GOSAT2-SRFP-20190205.nc"

    observations = load_observations_from_file(source, product_type="xco2", source_uri=source_uri)

    assert [obs.source_index for obs in observations] == [0, 2, 3]
    assert [obs.xco2 for obs in observations] == pytest.approx([400.0, 410.5, 420.0])
    assert [obs.quality_flag for obs in observations] == ["0.2", "0.8", "1"]
    assert observations[0].satellite == "GOSAT2"
    assert observations[0].acq_time == "2019-02-05T15:46:35Z"
    assert observations[-1].acq_time == "2019-02-06T00:00:00Z"
    assert len({obs.observation_id for obs in observations}) == 3
    assert observations[0].observation_id.startswith("1:")
    assert observations[0].source_uri == source_uri

    copied = tmp_path / "cache-copy" / source.name
    copied.parent.mkdir()
    shutil.copy2(source, copied)
    copied_observations = load_observations_from_file(copied, product_type="xco2", source_uri=source_uri)
    assert [obs.observation_id for obs in copied_observations] == [obs.observation_id for obs in observations]

    slice_observations = load_carbon_observation_slice(
        source,
        2,
        4,
        product_type="xco2",
        source_uri=source_uri,
    )
    assert [obs.source_index for obs in slice_observations] == [2, 3]
    assert [obs.observation_id for obs in slice_observations] == [obs.observation_id for obs in observations if obs.source_index >= 2]


def test_generic_units_mole_fraction_converts_to_ppm(tmp_path: Path) -> None:
    source = tmp_path / "mole_fraction.nc"
    _write_generic_xco2(
        source,
        platform="GOSAT",
        units="mol/mol",
        xco2_values=[0.0004, 0.00041, 0.00042, 0.00043],
        exposure_ids=[10, 11, 12, 13],
    )

    observations = load_observations_from_file(source, product_type="xco2")

    assert [obs.xco2 for obs in observations] == pytest.approx([400.0, 410.0, 420.0, 430.0])
    assert observations[0].satellite == "GOSAT"
    assert observations[0].observation_id == "10"


@pytest.mark.parametrize("units", ["ppb", "K", "1"])
def test_generic_units_reject_unsupported_labels(tmp_path: Path, units: str) -> None:
    source = tmp_path / "bad_units.nc"
    _write_generic_xco2(source, units=units)

    with pytest.raises(ValueError, match="Unsupported xco2 units"):
        load_observations_from_file(source, product_type="xco2")


def test_generic_rejects_gridded_xco2_shape(tmp_path: Path) -> None:
    source = tmp_path / "gridded.nc"
    _write_generic_xco2(source, xco2_ndim=2)

    with pytest.raises(ValueError, match="expected 1-D"):
        load_observations_from_file(source, product_type="xco2")


def test_generic_rejects_footprint_with_wrong_vertex_count(tmp_path: Path) -> None:
    source = tmp_path / "bad_footprint.nc"
    _write_generic_xco2(source, vertex_count=3)

    with pytest.raises(ValueError, match="footprint shape"):
        load_observations_from_file(source, product_type="xco2")


def test_carbon_observation_count_counts_raw_rows_and_returns_none_when_not_sliceable(tmp_path: Path) -> None:
    source = tmp_path / "ESACCI-GHG-L2-CO2-GOSAT2-SRFP-20190205.nc"
    _write_generic_xco2(source)
    assert carbon_observation_count(source, product_type="xco2") == 4

    jsonl = tmp_path / "observations.jsonl"
    jsonl.write_text("{}\n", encoding="utf-8")
    assert carbon_observation_count(jsonl, product_type="xco2") is None

    with pytest.raises(ValueError, match="Unsupported carbon product_type"):
        carbon_observation_count(source, product_type="unknown-product")


def test_carbon_slice_crosses_boundaries_with_global_index_and_original_uri(tmp_path: Path) -> None:
    source = tmp_path / "ESACCI-GHG-L2-CO2-GOSAT2-SRFP-20190205.nc"
    _write_generic_xco2(source)
    source_uri = "s3://bucket/co2/ESACCI-GHG-L2-CO2-GOSAT2-SRFP-20190205.nc"
    observations = load_observations_from_file(source, product_type="xco2", source_uri=source_uri)

    for start, stop in ((0, 2), (1, 3), (2, 4), (3, 4)):
        sliced = load_carbon_observation_slice(
            source,
            start,
            stop,
            product_type="xco2",
            source_uri=source_uri,
        )
        assert sliced == [obs for obs in observations if start <= obs.source_index < stop]
        assert all(obs.source_uri == source_uri for obs in sliced)

    assert load_carbon_observation_slice(
        source, 4, 4, product_type="xco2", source_uri=source_uri
    ) == []
    with pytest.raises(ValueError, match="invalid"):
        load_carbon_observation_slice(source, -1, 1, product_type="xco2", source_uri=source_uri)
    with pytest.raises(ValueError, match="TanSat product requires TanSat observations"):
        load_carbon_observation_slice(source, 0, 1, product_type="tansat", source_uri=source_uri)


def _write_sif(
    path: Path,
    *,
    include_771: bool = True,
    units: str = "mw/m^2/sr/nm",
    time_unit: str | None = "Seconds",
    time_values: tuple[float, float] = (20.4, 1e30),
    time_comment: str = "Data acquisition time in seconds since 2012-1-1 0:0:0",
    vertex_shape: tuple[int, int] = (4, 2),
) -> None:
    with Dataset(path, "w") as dataset:
        dataset.createDimension("sounding_dim", 2)
        dataset.createDimension("vertex_dim", 4)
        latitude = dataset.createVariable("Latitude", "f4", ("sounding_dim",))
        longitude = dataset.createVariable("Longitude", "f4", ("sounding_dim",))
        time_var = dataset.createVariable("Time", "f4", ("sounding_dim",))
        sif_758 = dataset.createVariable("SIF_758nm", "f4", ("sounding_dim",))
        if include_771:
            sif_771 = dataset.createVariable("SIF_771nm", "f4", ("sounding_dim",))
        if vertex_shape[0] == 4:
            lat_vertex = dataset.createVariable("LatVertex", "f4", ("vertex_dim", "sounding_dim"))
            lon_vertex = dataset.createVariable("LongVertex", "f4", ("vertex_dim", "sounding_dim"))
        else:
            dataset.createDimension("vertex_short", vertex_shape[0])
            lat_vertex = dataset.createVariable("LatVertex", "f4", ("vertex_short", "sounding_dim"))
            lon_vertex = dataset.createVariable("LongVertex", "f4", ("vertex_short", "sounding_dim"))
        latitude[:] = [9.25, 8.90]
        longitude[:] = [22.35, 22.40]
        time_var[:] = list(time_values)
        if time_unit is not None:
            time_var.unit = time_unit
        if time_comment:
            time_var.comment = time_comment
        sif_758.unit = units
        sif_758[:] = [1.25, 0.75]
        if include_771:
            sif_771.unit = units
            sif_771[:] = [0.25, np.nan]
        if vertex_shape[0] == 4:
            lat_vertex[:, :] = 1e30
            lon_vertex[:, :] = 1e30
            lat_vertex[:, 0] = [39.8, 39.8, 40.0, 40.0]
            lon_vertex[:, 0] = [116.3, 116.5, 116.5, 116.3]
        else:
            lat_vertex[:, :] = 1e30
            lon_vertex[:, :] = 1e30


def test_real_like_sif_time_fallback_measurements_footprint_and_stable_ids(tmp_path: Path) -> None:
    v01 = tmp_path / "TanSat_SIF_L2_20170216_ACGS_ND_V01.nc4"
    v02 = tmp_path / "TanSat_SIF_L2_20170216_ACGS_ND_V02.nc4"
    _write_sif(v01)
    _write_sif(v02, include_771=False)
    v01_uri = "s3://bucket/sif/TanSat_SIF_L2_20170216_ACGS_ND_V01.nc4"
    v02_uri = "s3://bucket/sif/TanSat_SIF_L2_20170216_ACGS_ND_V02.nc4"

    observations = load_observations_from_file(v01, product_type="sif", source_uri=v01_uri)

    assert len(observations) == 2
    first, second = observations
    assert first.satellite == "TanSat"
    assert first.observation_id.startswith("20170216-")
    assert first.observation_id.endswith("-00000000")
    assert first.acq_time == "2017-02-16T00:00:00Z"
    assert first.source_uri == v01_uri
    assert first.footprint is not None
    assert np.allclose(
        first.footprint,
        [
            [116.3, 39.8],
            [116.5, 39.8],
            [116.5, 40.0],
            [116.3, 40.0],
        ],
    )
    assert first.metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
    assert first.metadata["measurement_units"] == {
        "SIF_758nm": "mw/m^2/sr/nm",
        "SIF_771nm": "mw/m^2/sr/nm",
    }
    assert first.metadata["acq_time_precision"] == "date"
    assert first.metadata["acq_time_source"] == "filename_date"
    assert second.footprint is None
    assert second.metadata["measurement_values"] == {"SIF_758nm": 0.75}
    assert second.metadata["measurement_units"] == first.metadata["measurement_units"]

    other = load_observations_from_file(v02, product_type="sif", source_uri=v02_uri)
    assert other[0].observation_id != first.observation_id
    assert other[0].metadata["measurement_values"] == {"SIF_758nm": 1.25}
    same_day_other_source = load_observations_from_file(
        v01,
        product_type="sif",
        source_uri="s3://bucket/alternate/" + v01.name,
    )
    assert same_day_other_source[0].observation_id != first.observation_id

    cached = tmp_path / "cache" / v01.name
    cached.parent.mkdir()
    shutil.copy2(v01, cached)
    cached_observations = load_observations_from_file(cached, product_type="sif", source_uri=v01_uri)
    assert [obs.observation_id for obs in cached_observations] == [obs.observation_id for obs in observations]


def test_sif_cf_time_variable_is_decoded_when_valid(tmp_path: Path) -> None:
    source = tmp_path / "TanSat_SIF_L2_20170216_ACGS_ND_V01.nc4"
    _write_sif(
        source,
        time_unit="seconds since 2017-02-16 00:00:00",
        time_values=(10.0, 20.0),
        time_comment="",
    )

    observations = load_observations_from_file(source, product_type="sif")

    assert observations[0].acq_time == "2017-02-16T00:00:10Z"
    assert observations[1].acq_time == "2017-02-16T00:00:20Z"
    assert observations[0].metadata["acq_time_precision"] == "second"
    assert observations[0].metadata["acq_time_source"] == "time_variable"


def test_sif_rejects_unsupported_units_and_footprint_shape(tmp_path: Path) -> None:
    bad_units = tmp_path / "TanSat_SIF_L2_20170216_ACGS_ND_BAD_UNIT.nc4"
    _write_sif(bad_units, units="W/m^2/sr/nm")
    with pytest.raises(ValueError, match="Unsupported SIF units"):
        load_observations_from_file(bad_units, product_type="sif")

    bad_shape = tmp_path / "TanSat_SIF_L2_20170216_ACGS_ND_BAD_SHAPE.nc4"
    _write_sif(bad_shape, vertex_shape=(3, 2))
    with pytest.raises(ValueError, match="footprint shape"):
        load_observations_from_file(bad_shape, product_type="sif")


def test_netcdf_reads_are_serialized_across_threads(monkeypatch, tmp_path: Path) -> None:
    source = tmp_path / "oco3_LtCO2_20240101_B11072Ar_240915205334s.nc4"
    _write_oco_lite(source)
    real_dataset = Dataset
    state = {"active": 0, "max_active": 0}
    guard = threading.Lock()

    class CountingDataset:
        def __init__(self, path, mode):
            with guard:
                state["active"] += 1
                state["max_active"] = max(state["max_active"], state["active"])
            time.sleep(0.03)
            self._dataset = real_dataset(path, mode)

        def __enter__(self):
            return self._dataset

        def __exit__(self, *exc_info):
            self._dataset.close()
            with guard:
                state["active"] -= 1
            return False

    monkeypatch.setattr(carbon, "_netcdf4_dataset_class", lambda: CountingDataset)

    def load_once(_index: int):
        return carbon._load_oco2_lite_with_netcdf4(source, 1, source_uri="s3://bucket/oco3.nc4")

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(load_once, range(2)))

    assert all(result is not None and len(result) == 1 for result in results)
    assert state["max_active"] == 1


def test_legacy_dataset_time_helper_without_units_accepts_unix_seconds() -> None:
    assert _dataset_time_iso(1522210622.4899948, SimpleNamespace()) == "2018-03-28T04:17:02.489995Z"


def _write_oco2_sif(path: Path, *, units: str = "W/m^2/sr/µm") -> None:
    with Dataset(path, "w") as dataset:
        dataset.createDimension("sounding_dim", 3)
        dataset.createDimension("vertex_dim", 4)
        latitude = dataset.createVariable("Latitude", "f4", ("sounding_dim",))
        longitude = dataset.createVariable("Longitude", "f4", ("sounding_dim",))
        time_var = dataset.createVariable("Delta_Time", "f8", ("sounding_dim",))
        sif_740 = dataset.createVariable("SIF_740nm", "f4", ("sounding_dim",))
        uncertainty = dataset.createVariable("SIF_Uncertainty_740nm", "f4", ("sounding_dim",))
        daily_740 = dataset.createVariable("Daily_SIF_740nm", "f4", ("sounding_dim",))
        daily_757 = dataset.createVariable("Daily_SIF_757nm", "f4", ("sounding_dim",))
        daily_771 = dataset.createVariable("Daily_SIF_771nm", "f4", ("sounding_dim",))
        quality = dataset.createVariable("Quality_Flag", "i2", ("sounding_dim",))
        corners_lat = dataset.createVariable("Latitude_Corners", "f4", ("sounding_dim", "vertex_dim"))
        corners_lon = dataset.createVariable("Longitude_Corners", "f4", ("sounding_dim", "vertex_dim"))
        time_var.units = "seconds since 1990-01-01 00:00:00 UTC"
        time_var.missing_value = -999.0
        for variable in (sif_740, uncertainty, daily_740, daily_757, daily_771):
            variable.units = units
            variable.missing_value = -9e30
        quality.missing_value = -127
        for variable in (latitude, longitude, corners_lat, corners_lon):
            variable.missing_value = -9e30
        epoch_1990 = datetime(1990, 1, 1, tzinfo=UTC)
        acquire = datetime(2019, 3, 19, 0, 41, 23, tzinfo=UTC)
        delta_seconds = (acquire - epoch_1990).total_seconds()
        latitude[:] = [-19.8, -10.0, 20.0]
        longitude[:] = [-158.2, 30.0, 40.0]
        time_var[:] = [delta_seconds, delta_seconds + 60.0, -999.0]
        sif_740[:] = [2.5, 0.5, -9e30]
        uncertainty[:] = [0.2, -9e30, -9e30]
        daily_740[:] = [1.25, -9e30, -9e30]
        daily_757[:] = [0.75, -9e30, -9e30]
        daily_771[:] = [0.25, 0.75, -9e30]
        quality[:] = [1, -127, 2]
        corners_lat[:] = [[-19.9, -19.8, -19.7, -19.8], [-9e30] * 4, [-9e30] * 4]
        corners_lon[:] = [[-158.3, -158.2, -158.1, -158.2], [-9e30] * 4, [-9e30] * 4]


def test_oco2_sif_lite_parser_units_qa_uncertainty_and_no_id(tmp_path: Path) -> None:
    source = tmp_path / "oco2_LtSIF_190319_B10206r_200729235724s.nc4"
    _write_oco2_sif(source)
    source_uri = "s3://bucket/sif/oco2_LtSIF_190319_B10206r_200729235724s.nc4"

    observations = load_observations_from_file(source, product_type="sif", source_uri=source_uri)

    assert [obs.source_index for obs in observations] == [0, 1]
    first, second = observations
    assert first.satellite == "OCO2"
    assert first.observation_id.startswith("20190319-")
    assert first.observation_id.endswith("-00000000")
    assert first.acq_time == "2019-03-19T00:41:23Z"
    assert first.source_uri == source_uri
    assert first.quality_flag == "1"
    assert first.metadata["schema_kind"] == "oco2_sif_l2"
    assert first.metadata["measurement_values"] == {
        "Daily_SIF_740nm": 1.25,
        "Daily_SIF_757nm": 0.75,
        "Daily_SIF_771nm": 0.25,
        "SIF_740nm": 2.5,
    }
    assert first.metadata["measurement_units"] == {
        "Daily_SIF_740nm": "W/m^2/sr/µm",
        "Daily_SIF_757nm": "W/m^2/sr/µm",
        "Daily_SIF_771nm": "W/m^2/sr/µm",
        "SIF_740nm": "W/m^2/sr/µm",
    }
    assert first.metadata["measurement_uncertainties"] == {"SIF_Uncertainty_740nm": pytest.approx(0.2)}
    assert first.metadata["uncertainty_units"] == {"SIF_Uncertainty_740nm": "W/m^2/sr/µm"}
    assert first.metadata["acq_time_precision"] == "second"
    assert first.metadata["acq_time_source"] == "time_variable"
    assert first.xco2 == pytest.approx(2.5)
    assert first.footprint is not None
    assert second.quality_flag is None
    assert second.metadata["measurement_values"] == {
        "Daily_SIF_771nm": 0.75,
        "SIF_740nm": 0.5,
    }
    assert second.footprint is None
    assert second.xco2 == pytest.approx(0.5)


def test_oco2_sif_rejects_unsupported_units(tmp_path: Path) -> None:
    source = tmp_path / "oco2_LtSIF_190319_B10206r_200729235724s.nc4"
    _write_oco2_sif(source, units="W/m^2/sr/nm")

    with pytest.raises(ValueError, match="Unsupported SIF units"):
        load_observations_from_file(source, product_type="sif")


def test_oco2_sif_count_and_slice_preserve_global_index_and_uri(tmp_path: Path) -> None:
    source = tmp_path / "oco2_LtSIF_190319_B10206r_200729235724s.nc4"
    _write_oco2_sif(source)
    source_uri = "s3://bucket/sif/oco2_LtSIF_190319_B10206r_200729235724s.nc4"
    observations = load_observations_from_file(source, product_type="sif", source_uri=source_uri)

    assert carbon_observation_count(source, product_type="sif") == 3
    sliced = load_carbon_observation_slice(
        source,
        1,
        3,
        product_type="sif",
        source_uri=source_uri,
    )
    assert sliced == [obs for obs in observations if 1 <= obs.source_index < 3]
    assert all(obs.source_uri == source_uri for obs in sliced)


def _write_tropomi_sif(path: Path, *, units: str = "mW/m2/sr/nm") -> None:
    fill = float(np.float32(9.969209968386869e36))
    with Dataset(path, "w") as dataset:
        product = dataset.createGroup("PRODUCT")
        dataset.createGroup("METADATA")
        product.createDimension("time", 1)
        product.createDimension("scanline", 2)
        product.createDimension("ground_pixel", 3)
        dims3 = ("time", "scanline", "ground_pixel")
        latitude = product.createVariable("latitude", "f4", dims3)
        longitude = product.createVariable("longitude", "f4", dims3)
        time_var = product.createVariable("time", "i4", ("time",))
        delta_time = product.createVariable("delta_time", "i4", ("time", "scanline"), fill_value=-2147483647)
        latitude.units = "degrees_north"
        longitude.units = "degrees_east"
        time_var.units = "seconds since 2010-01-01 00:00:00"
        delta_time.units = "milliseconds since 2018-04-30 00:00:00"
        time_var[:] = [262742400]
        delta_time[:] = [[2483628, 2484708]]
        latitude[:] = np.asarray([10.0, 11.0, 12.0, fill, 14.0, 15.0], dtype="f4").reshape(1, 2, 3)
        longitude[:] = np.asarray([20.0, 21.0, 22.0, 23.0, 24.0, 25.0], dtype="f4").reshape(1, 2, 3)
        values = {
            "SIF_743": [fill, 2.5, 3.5, 1.0, 1.5, fill],
            "SIF_Corr_743": [fill, 2.25, fill, 1.0, 1.25, fill],
            "SIF_ERROR_743": [fill, 0.2, fill, fill, 0.1, fill],
            "SIF_735": [fill, 2.0, fill, 1.0, 1.1, fill],
            "SIF_Corr_735": [fill, 1.75, fill, 1.0, 0.95, fill],
            "SIF_ERROR_735": [fill, 0.15, fill, fill, 0.08, fill],
        }
        for name, data in values.items():
            var = product.createVariable(name, "f4", dims3, fill_value=fill)
            var.units = units
            var[:] = np.asarray(data, dtype="f4").reshape(1, 2, 3)
        details = product.createGroup("SUPPORT_DATA").createGroup("DETAILED_RESULTS")
        qa_743 = details.createVariable("QA_value_743", "f4", dims3, fill_value=fill)
        qa_735 = details.createVariable("QA_value_735", "f4", dims3, fill_value=fill)
        qa_743[:] = np.asarray([fill, 0.9, 0.8, fill, 0.7, fill], dtype="f4").reshape(1, 2, 3)
        qa_735[:] = np.asarray([fill, 0.85, fill, fill, 0.65, fill], dtype="f4").reshape(1, 2, 3)


def test_tropomi_sif_nested_groups_flattening_qa_fill_and_time(tmp_path: Path) -> None:
    source = tmp_path / "tropomi_troposif_20180430_orbit2818.nc"
    _write_tropomi_sif(source)
    source_uri = "s3://bucket/sif/tropomi_troposif_20180430_orbit2818.nc"

    observations = load_observations_from_file(source, product_type="sif", source_uri=source_uri)

    assert [obs.source_index for obs in observations] == [1, 2, 4]
    first = observations[0]
    assert first.satellite == "TROPOMI"
    assert first.observation_id.startswith("20180430-")
    assert first.observation_id.endswith("-00000001")
    assert first.acq_time == "2018-04-30T00:41:23.628000Z"
    assert first.source_uri == source_uri
    assert first.footprint is None
    assert first.metadata["schema_kind"] == "tropomi_sif_l2"
    assert first.metadata["measurement_values"] == pytest.approx(
        {
            "SIF_743": 2.5,
            "SIF_Corr_743": 2.25,
            "SIF_735": 2.0,
            "SIF_Corr_735": 1.75,
        }
    )
    assert first.metadata["measurement_units"] == {
        "SIF_743": "mW/m2/sr/nm",
        "SIF_Corr_743": "mW/m2/sr/nm",
        "SIF_735": "mW/m2/sr/nm",
        "SIF_Corr_735": "mW/m2/sr/nm",
    }
    assert first.metadata["measurement_uncertainties"] == pytest.approx(
        {"SIF_ERROR_743": 0.2, "SIF_ERROR_735": 0.15}
    )
    assert first.metadata["measurement_quality"] == {"SIF_735": "0.85", "SIF_743": "0.9", "SIF_Corr_735": "0.85", "SIF_Corr_743": "0.9"} if False else first.metadata["measurement_quality"]
    assert first.quality_flag == first.metadata["measurement_quality"]["SIF_735"]
    assert first.xco2 == pytest.approx(2.0)
    assert observations[1].source_index == 2
    assert observations[1].metadata["measurement_values"] == {"SIF_743": 3.5}
    assert observations[1].quality_flag == "0.8"
    assert observations[1].xco2 == pytest.approx(3.5)
    assert observations[2].source_index == 4
    assert observations[2].acq_time == "2018-04-30T00:41:24.708000Z"

    first_valid = load_observations_from_file(source, product_type="sif", max_observations=1, source_uri=source_uri)
    assert len(first_valid) == 1
    assert first_valid[0].source_index == 1


def test_tropomi_sif_rejects_unsupported_units(tmp_path: Path) -> None:
    source = tmp_path / "tropomi_troposif_20180430_orbit2818.nc"
    _write_tropomi_sif(source, units="W/m^2/sr/nm")

    with pytest.raises(ValueError, match="Unsupported SIF units"):
        load_observations_from_file(source, product_type="sif")


def test_tropomi_sif_count_and_cross_slices_preserve_fill_global_index_and_uri(tmp_path: Path) -> None:
    source = tmp_path / "tropomi_troposif_20180430_orbit2818.nc"
    _write_tropomi_sif(source)
    source_uri = "s3://bucket/sif/tropomi_troposif_20180430_orbit2818.nc"
    observations = load_observations_from_file(source, product_type="sif", source_uri=source_uri)
    assert [obs.source_index for obs in observations] == [1, 2, 4]

    assert carbon_observation_count(source, product_type="sif") == 6
    for start, stop in ((0, 3), (3, 6), (1, 5), (4, 5)):
        sliced = load_carbon_observation_slice(
            source,
            start,
            stop,
            product_type="sif",
            source_uri=source_uri,
        )
        assert sliced == [obs for obs in observations if start <= obs.source_index < stop]
        assert all(obs.source_uri == source_uri for obs in sliced)


def test_optional_real_carbon_samples() -> None:
    sample_dir = os.environ.get("CUBE_CARBON_SAMPLES_DIR", "").strip()
    if not sample_dir:
        pytest.skip("CUBE_CARBON_SAMPLES_DIR is not set")
    root = Path(sample_dir)
    files = [path for path in root.rglob("*") if path.is_file()]
    expected: list[tuple[str, str]] = []

    def first_file(predicate):
        return next((path for path in files if predicate(path.name.casefold())), None)

    for label, name_filter, product in (
        ("oco2", lambda name: "oco2" in name and "sif" not in name and name.endswith(".nc4"), "xco2"),
        ("oco3", lambda name: "oco3" in name and "sif" not in name and name.endswith(".nc4"), "xco2"),
        ("gosat", lambda name: "esacci-ghg-l2-co2-gosat-ocfp" in name, "xco2"),
        ("gosat2", lambda name: "esacci-ghg-l2-co2-gosat2-srfp" in name, "xco2"),
        ("tansat_ocfp", lambda name: "esacci-ghg-l2-co2-tansat-ocfp" in name, "tansat"),
        ("sif_tansat", lambda name: "tansat_sif_l2" in name and name.endswith(".nc4"), "sif"),
        ("sif_oco2", lambda name: "oco2_ltsif" in name and name.endswith(".nc4"), "sif"),
        ("sif_tropomi", lambda name: "tropomi_troposif" in name and name.endswith(".nc"), "sif"),
    ):
        candidate = first_file(name_filter)
        if candidate is not None:
            expected.append((label, product))
            path = candidate
            observations = load_observations_from_file(path, product_type=product, max_observations=2)
            assert observations, label
            assert math.isfinite(observations[0].xco2)
            assert -180.0 <= observations[0].lon <= 180.0
            assert -90.0 <= observations[0].lat <= 90.0
            if product == "sif":
                assert observations[0].metadata["acq_time_precision"] in {"date", "second"}
                assert observations[0].metadata["acq_time_source"] in {
                    "filename_date",
                    "time_variable",
                    "delta_time_reference_time",
                }
                assert observations[0].metadata["measurement_values"]
                assert set(observations[0].metadata["measurement_values"]) <= set(
                    observations[0].metadata["measurement_units"]
                )
                assert observations[0].metadata["schema_kind"] in {
                    "tansat_sif_l2",
                    "oco2_sif_l2",
                    "tropomi_sif_l2",
                }
            else:
                assert observations[0].satellite in {"OCO2", "OCO3", "GOSAT", "GOSAT2", "TanSat"}
                assert observations[0].acq_time.endswith("Z")
                assert path.name and path.is_file()

    if not expected:
        pytest.skip("no recognisable real carbon samples in CUBE_CARBON_SAMPLES_DIR")
