from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType, SimpleNamespace

import cube_split.ingest.carbon_ingest_job as carbon_ingest_job
from cube_split.ingest.carbon_ingest_job import build_carbon_facts, run_carbon_ingest
from cube_split.read.carbon_query import _parse_args, query_carbon_observations, summarize_xco2


def _carbon_row(observation_id: str) -> dict:
    return {
        "data_type": "carbon",
        "satellite": "OCO2",
        "product_type": "xco2",
        "observation_id": observation_id,
        "acq_time": "2020-12-31T00:01:06.700000Z",
        "time_bucket": "20201231",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "85230a2ffffffff",
        "st_code": "hx:6:85230a2ffffffff:20201231",
        "xco2": 417.384,
        "quality_flag": "1",
        "center_lon": -167.413,
        "center_lat": 41.1686,
        "footprint_geojson": {
            "type": "Polygon",
            "coordinates": [
                [
                    [-167.416, 41.1673],
                    [-167.424, 41.1848],
                    [-167.409, 41.1699],
                    [-167.402, 41.1524],
                    [-167.416, 41.1673],
                ]
            ],
        },
        "source_uri": "s3://cube/carbon/raw/oco2.nc4",
        "source_index": 0,
        "metadata_json": json.dumps({"source_format": "oco2_lite_nc4"}),
    }


def _write_rows(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def test_run_carbon_ingest_uses_postgres_backend(monkeypatch, tmp_path: Path):
    rows_path = tmp_path / "run_001" / "carbon_observation_rows.jsonl"
    _write_rows(rows_path, [_carbon_row("snd-postgres")])
    calls: list[tuple[str, object]] = []
    captured: list[carbon_ingest_job.TileProbeMetric] = []

    def fake_report_tile_metrics(metrics):
        captured.extend(list(metrics))

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def execute(self, sql, params=None):
            _ = params
            calls.append(("execute", sql))
            if "SELECT retry_count" in sql:
                self._row = None

        def executemany(self, sql, values):
            calls.append(("executemany", len(values)))

        def copy(self, sql):
            calls.append(("copy", sql))
            return self

        def write_row(self, row):
            calls.append(("copy_row", row[2]))

        def fetchone(self):
            return getattr(self, "_row", None)

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def cursor(self):
            return FakeCursor()

        def commit(self):
            calls.append(("commit", None))

    class FakePsycopg:
        @staticmethod
        def connect(dsn):
            calls.append(("connect", dsn))
            return FakeConnection()

    monkeypatch.setitem(sys.modules, "psycopg", FakePsycopg)
    monkeypatch.setattr(carbon_ingest_job, "report_tile_metrics", fake_report_tile_metrics)

    stats = run_carbon_ingest(
        SimpleNamespace(
            run_dir=str(rows_path.parent),
            rows_path="",
            job_id="carbon-job-postgres",
            cube_version="v1",
            metadata_backend="postgres",
            postgres_dsn="postgresql://test_user:test_password@10.3.100.180:15400/postgres",
        )
    )

    assert stats["carbon_fact_rows"] == 1
    assert stats["metadata_backend"] == "postgres"
    assert ("connect", "postgresql://test_user:test_password@10.3.100.180:15400/postgres") in calls
    assert ("copy_row", "snd-postgres") in calls
    assert not any(call[0] == "executemany" for call in calls)
    assert not any("ON COMMIT DROP" in str(call[1]) for call in calls if call[0] == "execute")
    # The ON keys are typed TEXT on both sides (see ``columns`` above), so the MERGE
    # must compare them directly.  Wrapping either side in CAST() hides the unique
    # index from the planner: the plan degrades to a sequential scan of the whole
    # fact table (cost 38030 for 227 MB) instead of an index-only scan (cost 8.28),
    # which pinned every ingest to a cost independent of the batch size.
    assert any("target.satellite = source.satellite" in str(call[1]) for call in calls if call[0] == "execute")
    assert not any("CAST(target.satellite" in str(call[1]) for call in calls if call[0] == "execute")
    assert len(captured) == 1
    assert captured[0].task_name == "cube.partition.carbon.ingest"
    assert captured[0].method_name == "merge.rs_carbon_observation_fact"
    assert captured[0].attributes["cube.observation_id"] == "snd-postgres"
    assert captured[0].attributes["cube.space_code"] == "85230a2ffffffff"
    assert captured[0].attributes["cube.target_table"] == "rs_carbon_observation_fact"


def test_summarize_xco2_reports_count_and_range():
    summary = summarize_xco2([{"xco2": 416.0}, {"xco2": 418.0}])

    assert summary == {
        "count": 2,
        "xco2_min": 416.0,
        "xco2_max": 418.0,
        "xco2_avg": 417.0,
    }


def test_carbon_query_defaults_match_carbon_partition_grid(monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "carbon_query",
            "--bbox",
            "-168.0",
            "40.5",
            "-166.5",
            "42.0",
            "--time-start",
            "20201231",
            "--time-end",
            "20201231",
        ],
    )

    args = _parse_args()

    assert args.grid_type == "isea4h"
    assert args.grid_level == 6


def test_carbon_query_uses_frozen_sdk_cover_signature(monkeypatch):
    calls: list[dict[str, object]] = []

    class FakeSDK:
        def cover_compact(self, grid_type, requested_grid_level, cover_mode, bbox, crs):
            calls.append(
                {
                    "grid_type": grid_type,
                    "requested_grid_level": requested_grid_level,
                    "cover_mode": cover_mode,
                    "bbox": bbox,
                    "crs": crs,
                }
            )
            return []

    monkeypatch.setattr("cube_split.read.carbon_query.CubeEncoderSDK", FakeSDK)

    assert query_carbon_observations(
        bbox=[116.3, 39.8, 116.4, 39.9],
        time_start="20260424",
        time_end="20260424",
        grid_type="geohash",
        grid_level=5,
    ) == []
    assert calls == [
        {
            "grid_type": "geohash",
            "requested_grid_level": 5,
            "cover_mode": "intersect",
            "bbox": [116.3, 39.8, 116.4, 39.9],
            "crs": "EPSG:4326",
        }
    ]


def _sif_legacy_row(observation_id: str = "20170209-00000000", **overrides) -> dict:
    row = _carbon_row(observation_id)
    row.update(
        {
            "satellite": "TanSat",
            "product_type": "sif",
            "xco2": 1.25,
            "quality_flag": "0",
            "source_uri": "s3://cube/carbon/raw/20170209_tansat_sif.nc4",
            "source_index": 11,
            "metadata_json": json.dumps(
                {
                    "source_format": "netcdf",
                    "schema_kind": "tansat_sif_l2",
                    "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
                    "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
                },
                ensure_ascii=False,
            ),
        }
    )
    row.update(overrides)
    return row


def _sif_explicit_row(observation_id: str = "20170209-00000000:SIF_758nm", **overrides) -> dict:
    metadata = {
        "source_format": "netcdf",
        "schema_kind": "tansat_sif_l2",
        "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
        "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        "measurement_name": "SIF_758nm",
        "measurement_value": 1.25,
        "measurement_unit": "mw/m^2/sr/nm",
    }
    row = _sif_legacy_row(observation_id, metadata_json=json.dumps(metadata, ensure_ascii=False), **overrides)
    return row


def test_build_carbon_facts_expands_legacy_sif_measurements():
    facts = build_carbon_facts([_sif_legacy_row(product_type="tansat_sif")], "v4", "job-sif")

    by_id = {fact.observation_id: fact for fact in facts}
    assert set(by_id) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    assert by_id["20170209-00000000:SIF_758nm"].xco2 == 1.25
    assert by_id["20170209-00000000:SIF_771nm"].xco2 == 0.25
    for name, expected_value in (("SIF_758nm", 1.25), ("SIF_771nm", 0.25)):
        fact = by_id[f"20170209-00000000:{name}"]
        metadata = json.loads(fact.metadata_json)
        assert fact.product_type == "sif"
        assert fact.satellite == "TanSat"
        assert fact.source_uri == "s3://cube/carbon/raw/20170209_tansat_sif.nc4"
        assert fact.source_index == 11
        assert fact.quality_flag == "0"
        assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
        assert metadata["measurement_units"] == {
            "SIF_758nm": "mw/m^2/sr/nm",
            "SIF_771nm": "mw/m^2/sr/nm",
        }
        assert metadata["measurement_name"] == name
        assert metadata["measurement_value"] == expected_value
        assert metadata["measurement_unit"] == "mw/m^2/sr/nm"


def test_build_carbon_facts_expands_actual_legacy_managed_sif_shape():
    legacy = _sif_explicit_row()
    legacy["band_code"] = "sif"

    facts = build_carbon_facts([legacy], "v4", "job-sif")

    by_id = {fact.observation_id: fact for fact in facts}
    assert set(by_id) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    assert by_id["20170209-00000000:SIF_758nm"].xco2 == 1.25
    assert by_id["20170209-00000000:SIF_771nm"].xco2 == 0.25
    for name, expected_value in (("SIF_758nm", 1.25), ("SIF_771nm", 0.25)):
        metadata = json.loads(by_id[f"20170209-00000000:{name}"].metadata_json)
        assert metadata["measurement_name"] == name
        assert metadata["measurement_value"] == expected_value
        assert metadata["measurement_unit"] == "mw/m^2/sr/nm"
        assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
        assert metadata["measurement_units"] == {
            "SIF_758nm": "mw/m^2/sr/nm",
            "SIF_771nm": "mw/m^2/sr/nm",
        }


def test_build_carbon_facts_expands_legacy_sif_suffix_even_without_band_code():
    facts = build_carbon_facts([_sif_explicit_row()], "v4", "job-sif")

    assert {fact.observation_id for fact in facts} == {
        "20170209-00000000:SIF_758nm",
        "20170209-00000000:SIF_771nm",
    }
    assert {fact.xco2 for fact in facts} == {1.25, 0.25}


def test_build_carbon_facts_keeps_explicit_band_code_exact():
    explicit = _sif_explicit_row()
    explicit["band_code"] = "SIF_758nm"

    facts = build_carbon_facts([explicit], "v4", "job-sif")

    assert len(facts) == 1
    fact = facts[0]
    assert fact.observation_id == "20170209-00000000:SIF_758nm"
    assert fact.xco2 == 1.25
    metadata = json.loads(fact.metadata_json)
    assert metadata["measurement_name"] == "SIF_758nm"
    assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}


def test_build_carbon_facts_does_not_expand_explicit_sif_band_or_duplicate_it():
    facts = build_carbon_facts([_sif_legacy_row(), _sif_explicit_row()], "v4", "job-sif")

    assert len(facts) == 2
    by_id = {fact.observation_id: fact for fact in facts}
    assert set(by_id) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    explicit = by_id["20170209-00000000:SIF_758nm"]
    assert explicit.xco2 == 1.25
    assert json.loads(explicit.metadata_json)["measurement_name"] == "SIF_758nm"
    assert json.loads(explicit.metadata_json)["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
    assert by_id["20170209-00000000:SIF_771nm"].xco2 == 0.25


def _install_fake_query_db(monkeypatch, rows: list[dict], captured: dict) -> None:
    class FakeSDK:
        def cover_compact(self, **_kwargs):
            return [SimpleNamespace(space_code="cell-sif")]

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def execute(self, sql, params):
            captured["sql"] = sql
            captured["params"] = params

        def fetchall(self):
            return rows

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def cursor(self):
            return FakeCursor()

    class FakePsycopg:
        @staticmethod
        def connect(_dsn, row_factory=None):
            _ = row_factory
            return FakeConnection()

    monkeypatch.setattr("cube_split.read.carbon_query.CubeEncoderSDK", FakeSDK)
    monkeypatch.setitem(sys.modules, "psycopg", FakePsycopg)
    fake_rows = ModuleType("psycopg.rows")
    fake_rows.dict_row = object()
    monkeypatch.setitem(sys.modules, "psycopg.rows", fake_rows)


def _sif_db_row(
    observation_id: str = "20170209-00000000",
    *,
    metadata: dict | None = None,
) -> dict:
    if metadata is None:
        metadata = {
            "source_format": "netcdf",
            "schema_kind": "tansat_sif_l2",
            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
            "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        }
    return {
        "satellite": "TanSat",
        "product_type": "sif",
        "observation_id": observation_id,
        "acq_time": datetime(2017, 2, 9, tzinfo=timezone.utc),
        "time_bucket": "20170209",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "cell-sif",
        "st_code": "st-sif",
        "xco2": 1.25,
        "quality_flag": "0",
        "center_lon": 116.4,
        "center_lat": 39.9,
        "footprint_geojson": {"type": "Point", "coordinates": [116.4, 39.9]},
        "source_uri": "s3://cube/carbon/raw/20170209_tansat_sif.nc4",
        "source_index": 11,
        "metadata_json": metadata,
        "cube_version": "v1",
        "run_id": "job-sif",
        "ingest_time": None,
    }


def test_carbon_query_expands_legacy_sif_row_into_individual_wavelengths(monkeypatch):
    captured: dict = {}
    _install_fake_query_db(monkeypatch, [_sif_db_row()], captured)

    rows = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="tansat_sif",
    )

    by_id = {row["observation_id"]: row for row in rows}
    assert set(by_id) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    assert by_id["20170209-00000000:SIF_758nm"]["xco2"] == 1.25
    assert by_id["20170209-00000000:SIF_771nm"]["xco2"] == 0.25
    for name, expected_value in (("SIF_758nm", 1.25), ("SIF_771nm", 0.25)):
        row = by_id[f"20170209-00000000:{name}"]
        assert row["satellite"] == "TanSat"
        assert row["product_type"] == "sif"
        assert row["source_uri"] == "s3://cube/carbon/raw/20170209_tansat_sif.nc4"
        assert row["source_index"] == 11
        assert row["quality_flag"] == "0"
        assert row["metadata_json"]["measurement_name"] == name
        assert row["metadata_json"]["measurement_value"] == expected_value
        assert row["metadata_json"]["measurement_unit"] == "mw/m^2/sr/nm"
        assert row["metadata_json"]["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
        assert row["metadata_json"]["measurement_units"] == {
            "SIF_758nm": "mw/m^2/sr/nm",
            "SIF_771nm": "mw/m^2/sr/nm",
        }


def test_carbon_query_filters_individual_sif_wavelength_and_dedups_explicit_bands(monkeypatch):
    captured: dict = {}
    explicit_metadata = {
        "source_format": "netcdf",
        "schema_kind": "tansat_sif_l2",
        "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
        "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        "measurement_name": "SIF_758nm",
        "measurement_value": 1.25,
        "measurement_unit": "mw/m^2/sr/nm",
    }
    _install_fake_query_db(
        monkeypatch,
        [
            _sif_db_row(),
            _sif_db_row("20170209-00000000:SIF_758nm", metadata=explicit_metadata),
        ],
        captured,
    )

    rows = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="sif",
    )
    assert {row["observation_id"] for row in rows} == {
        "20170209-00000000:SIF_758nm",
        "20170209-00000000:SIF_771nm",
    }
    assert len(rows) == 2

    filtered = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="sif",
        measurement_name="SIF_771nm",
    )
    assert [row["observation_id"] for row in filtered] == ["20170209-00000000:SIF_771nm"]
    assert filtered[0]["xco2"] == 0.25
    assert "measurement_values" in captured["sql"]
    assert captured["params"][7] == "SIF_771nm"


def test_carbon_query_expands_actual_legacy_explicit_sif_row_and_honors_limit(monkeypatch):
    explicit_metadata = {
        "source_format": "netcdf",
        "schema_kind": "tansat_sif_l2",
        "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
        "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        "measurement_name": "SIF_758nm",
        "measurement_value": 1.25,
        "measurement_unit": "mw/m^2/sr/nm",
    }
    captured: dict = {}
    _install_fake_query_db(
        monkeypatch,
        [_sif_db_row("20170209-00000000:SIF_758nm", metadata=explicit_metadata)],
        captured,
    )

    rows = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="sif",
    )
    by_id = {row["observation_id"]: row for row in rows}
    assert set(by_id) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    assert "20170209-00000000:SIF_758nm:SIF_771nm" not in by_id
    assert by_id["20170209-00000000:SIF_758nm"]["xco2"] == 1.25
    assert by_id["20170209-00000000:SIF_771nm"]["xco2"] == 0.25
    assert by_id["20170209-00000000:SIF_771nm"]["metadata_json"]["measurement_name"] == "SIF_771nm"
    assert by_id["20170209-00000000:SIF_771nm"]["metadata_json"]["measurement_unit"] == "mw/m^2/sr/nm"
    assert by_id["20170209-00000000:SIF_771nm"]["metadata_json"]["measurement_values"] == {
        "SIF_758nm": 1.25,
        "SIF_771nm": 0.25,
    }
    assert by_id["20170209-00000000:SIF_771nm"]["source_uri"] == "s3://cube/carbon/raw/20170209_tansat_sif.nc4"
    assert by_id["20170209-00000000:SIF_771nm"]["quality_flag"] == "0"

    filtered = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="sif",
        measurement_name="SIF_771nm",
    )
    assert [row["observation_id"] for row in filtered] == ["20170209-00000000:SIF_771nm"]
    assert filtered[0]["xco2"] == 0.25
    assert "(metadata_json->'measurement_values'->>%s::text) IS NOT NULL" in captured["sql"]

    limited = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="sif",
        limit=1,
    )
    assert len(limited) == 1


def test_carbon_query_keeps_explicit_stored_sif_bands_exact(monkeypatch):
    metadata_758 = {
        "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
        "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        "measurement_name": "SIF_758nm",
        "measurement_value": 1.25,
        "measurement_unit": "mw/m^2/sr/nm",
    }
    metadata_771 = {
        **metadata_758,
        "measurement_name": "SIF_771nm",
        "measurement_value": 0.25,
    }
    captured: dict = {}
    _install_fake_query_db(
        monkeypatch,
        [
            _sif_db_row("20170209-00000000:SIF_758nm", metadata=metadata_758),
            {**_sif_db_row("20170209-00000000:SIF_771nm", metadata=metadata_771), "xco2": 0.25},
        ],
        captured,
    )

    rows = query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.5, 40.0],
        time_start="20170209",
        time_end="20170209",
        product_type="sif",
    )
    assert len(rows) == 2
    assert {row["observation_id"] for row in rows} == {
        "20170209-00000000:SIF_758nm",
        "20170209-00000000:SIF_771nm",
    }
    assert {row["xco2"] for row in rows} == {1.25, 0.25}


def test_carbon_query_normalizes_tansat_alias_before_sql(monkeypatch):
    class FakeSDK:
        def cover_compact(self, **_kwargs):
            return [SimpleNamespace(space_code="cell-tansat")]

    captured: dict[str, object] = {}

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def execute(self, sql, params):
            captured["sql"] = sql
            captured["params"] = params

        def fetchall(self):
            return []

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def cursor(self):
            return FakeCursor()

    class FakePsycopg:
        @staticmethod
        def connect(_dsn, row_factory=None):
            _ = row_factory
            return FakeConnection()

    monkeypatch.setattr("cube_split.read.carbon_query.CubeEncoderSDK", FakeSDK)
    monkeypatch.setitem(sys.modules, "psycopg", FakePsycopg)
    fake_rows = ModuleType("psycopg.rows")
    fake_rows.dict_row = object()
    monkeypatch.setitem(sys.modules, "psycopg.rows", fake_rows)

    assert query_carbon_observations(
        postgres_dsn="postgresql://example",
        bbox=[116.3, 39.8, 116.4, 39.9],
        time_start="20260424",
        time_end="20260424",
        product_type="tansat_xco2",
    ) == []
    assert captured["params"][4] == "tansat"
