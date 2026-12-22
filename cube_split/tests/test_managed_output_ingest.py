from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from cube_split.ingest import managed_output_ingest as managed


class _Conn:
    pass


def _snapshot(data_type="optical", method="logical", geometry=None, attributes=None):
    geometry = geometry or {
        "type": "Polygon",
        "coordinates": [[[116.0, 39.0], [116.1, 39.0], [116.1, 39.1], [116.0, 39.1], [116.0, 39.0]]],
    }
    return {
        "dataset": {"dataset_id": "dataset-a", "dataset_title": "Dataset A", "data_type": data_type, "product_type": "xco2", "attributes": {}},
        "output": {"partition_method": method},
        "scene_assets": [{"scene_id": "scene-a", "asset_id": "asset-a", "source_uri": "s3://cube/source.tif", "acquisition_time": "2026-01-02T00:00:00Z"}],
        "indexes": [{
            "source_asset_id": "asset-a", "band_code": "b1", "acquisition_time": "2026-01-02T00:00:00Z",
            "cog_uri": "s3://cube/source.tif", "source_uri": None, "grid_type": "isea4h" if method == "entity" else "geohash",
            "grid_level": 1 if method == "entity" else 5, "space_code": "cell-a", "topology_code": None,
            "time_bucket": "20260102", "st_code": "st-a", "value_ref_uri": "s3://cube/tile.tif" if method == "entity" else "s3://cube/source.tif#window=0,0,8,8",
            "cell_bbox": [116.0, 39.0, 116.1, 39.1], "cell_geometry": geometry, "width": 8, "height": 8,
            "attributes": attributes or {},
        }],
    }


@pytest.fixture
def capture(monkeypatch):
    values = {}
    monkeypatch.setattr(managed, "ensure_tables_postgres", lambda _conn: None)
    monkeypatch.setattr(managed, "ensure_product_tables_postgres", lambda _conn: None)
    monkeypatch.setattr(managed, "_ensure_entity_tables_postgres", lambda _conn: None)
    monkeypatch.setattr(managed, "upsert_raw_assets_postgres", lambda _conn, rows: values.setdefault("raw", rows))
    monkeypatch.setattr(managed, "upsert_cube_facts_postgres", lambda _conn, rows: values.setdefault("cube", rows))
    monkeypatch.setattr(managed, "upsert_product_assets_postgres", lambda _conn, rows: values.setdefault("product_assets", rows))
    monkeypatch.setattr(managed, "upsert_product_facts_postgres", lambda _conn, rows: values.setdefault("product_facts", rows))
    monkeypatch.setattr(managed, "upsert_carbon_facts_postgres", lambda _conn, rows: values.setdefault("carbon", rows))
    monkeypatch.setattr(managed, "_upsert_entity_tiles_postgres", lambda _conn, rows, *_args: values.setdefault("entity", rows))
    return values


def test_raster_logical_writes_actual_managed_cell_geometry(capture):
    snapshot = _snapshot()
    result = managed._ingest_raster(_Conn(), snapshot, "output-v1", "job-a", entity=False)
    assert result.target_tables == ("rs_raw_scene_asset", "rs_cube_cell_fact")
    assert json.loads(capture["cube"][0].cell_geom_geojson) == snapshot["indexes"][0]["cell_geometry"]
    assert capture["cube"][0].cube_version == "output-v1"


def test_managed_ingest_verifies_accessible_cross_bucket_source(monkeypatch):
    calls = []

    class Client:
        def __init__(self, *_args, **_kwargs):
            pass

        def stat_object(self, bucket, key):
            calls.append((bucket, key))
            return SimpleNamespace(metadata={})

    import minio

    monkeypatch.setattr(minio, "Minio", Client)
    monkeypatch.setattr(
        managed.runtime_config,
        "minio_settings",
        lambda: SimpleNamespace(endpoint="minio:9000", access_key="key", secret_key="secret", secure=False, bucket="cube"),
    )
    snapshot = _snapshot()
    snapshot["indexes"][0].update({
        "cog_uri": "s3://user-1/cog/source.tif",
        "value_ref_uri": "s3://user-1/cog/source.tif#window=0,0,8,8",
    })

    managed._verify_minio_objects(snapshot)

    assert calls == [("user-1", "cog/source.tif")]


def test_managed_ingest_rejects_cross_bucket_entity_tile(monkeypatch):
    class Client:
        def __init__(self, *_args, **_kwargs):
            pass

        def stat_object(self, _bucket, _key):
            return SimpleNamespace(metadata={})

    import minio

    monkeypatch.setattr(minio, "Minio", Client)
    monkeypatch.setattr(
        managed.runtime_config,
        "minio_settings",
        lambda: SimpleNamespace(endpoint="minio:9000", access_key="key", secret_key="secret", secure=False, bucket="cube"),
    )
    snapshot = _snapshot(method="entity")
    snapshot["indexes"][0]["value_ref_uri"] = "s3://user-1/cog/entity-tile.tif"

    with pytest.raises(RuntimeError, match="outside configured MinIO bucket"):
        managed._verify_minio_objects(snapshot)


def test_carbon_raw_source_can_remain_in_its_source_bucket(monkeypatch):
    calls = []

    class Client:
        def __init__(self, *_args, **_kwargs):
            pass

        def stat_object(self, bucket, key):
            calls.append((bucket, key))
            return SimpleNamespace(metadata={})

    import minio

    monkeypatch.setattr(minio, "Minio", Client)
    monkeypatch.setattr(
        managed.runtime_config,
        "minio_settings",
        lambda: SimpleNamespace(endpoint="minio:9000", access_key="key", secret_key="secret", secure=False, bucket="cube"),
    )
    snapshot = _snapshot("carbon", "entity")
    snapshot["indexes"][0].update({
        "cog_uri": "s3://user-1/cog/source.nc",
        "source_uri": "s3://user-1/cog/source.nc",
        "value_ref_uri": "s3://user-1/cog/source.nc",
    })

    managed._verify_minio_objects(snapshot)

    assert calls == [("user-1", "cog/source.nc")]


def test_raster_entity_writes_cube_geometry_and_entity_catalog(capture):
    geometry = {
        "type": "Polygon",
        "coordinates": [[[116.0, 39.0], [116.1, 39.0], [116.15, 39.05], [116.1, 39.1], [116.0, 39.1], [115.95, 39.05], [116.0, 39.0]]],
    }
    result = managed._ingest_raster(_Conn(), _snapshot("radar", "entity", geometry), "output-v1", "job-a", entity=True)
    assert "rs_entity_tile_asset" in result.target_tables
    assert json.loads(capture["cube"][0].cell_geom_geojson) == geometry
    assert capture["entity"][0]["entity_tile_uri"] == "s3://cube/tile.tif"


def test_managed_entity_failure_rolls_back_all_target_rows(monkeypatch):
    class TransactionConnection:
        def __init__(self):
            self.pending = []
            self.committed = []
            self.commit_count = 0
            self.rollback_count = 0

        def cursor(self, *args, **kwargs):
            _ = args, kwargs
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_exc_info):
            return False

        def execute(self, *_args, **_kwargs):
            pass

        def commit(self):
            self.committed.extend(self.pending)
            self.pending.clear()
            self.commit_count += 1

        def rollback(self):
            self.pending.clear()
            self.rollback_count += 1

    conn = TransactionConnection()
    geometry = {
        "type": "Polygon",
        "coordinates": [[
            [116.0, 39.0], [116.1, 39.0], [116.15, 39.05], [116.1, 39.1],
            [116.0, 39.1], [115.95, 39.05], [116.0, 39.0],
        ]],
    }
    snapshot = _snapshot("radar", "entity", geometry)
    monkeypatch.setattr(managed, "_load_snapshot", lambda *_args, **_kwargs: snapshot)
    monkeypatch.setattr(managed, "_verify_minio_objects", lambda _snapshot: None)
    monkeypatch.setattr(managed, "_ensure_managed_schema", lambda _conn, _kind: None)
    monkeypatch.setattr(managed, "ensure_tables_postgres", lambda _conn: None)
    monkeypatch.setattr(managed, "upsert_raw_assets_postgres", lambda target, _rows: target.pending.append("raw"))
    monkeypatch.setattr(managed, "upsert_cube_facts_postgres", lambda target, _rows: target.pending.append("cube"))
    monkeypatch.setattr(
        managed,
        "_upsert_job_status_postgres",
        lambda target, _job_id, status, *_args, **_kwargs: target.pending.append(f"job:{status}"),
    )

    def fail_entity_write(target, *_args):
        target.pending.append("entity")
        raise RuntimeError("entity write failed")

    monkeypatch.setattr(managed, "_upsert_entity_tiles_postgres", fail_entity_write)

    with pytest.raises(RuntimeError, match="entity write failed"):
        managed.ingest_managed_output(
            conn,
            dataset_id="dataset-a",
            output_dataset_id="output-a",
            output_version="output-v1",
            ingest_job_id="job-a",
            scene_ids=("scene-a",),
        )

    assert conn.rollback_count == 1
    assert conn.commit_count == 1
    assert conn.committed == ["job:failed"]


def test_product_logical_uses_output_version(capture):
    result = managed._ingest_product(_Conn(), _snapshot("product"), "output-v2", "job-p")
    assert result.row_counts == {"rs_product_asset": 1, "rs_product_cell_fact": 1}
    assert capture["product_assets"][0].version == "output-v2"
    assert capture["product_facts"][0].cube_version == "output-v2"


def test_carbon_expands_legacy_generic_sif_row_into_wavelengths(capture):
    attrs = {
        "satellite": "TanSat",
        "product_type": "tansat_sif",
        "observation_id": "20170209-00000000",
        "xco2": 1.25,
        "quality_flag": "0",
        "center_lon": 116.4,
        "center_lat": 39.9,
        "footprint_geojson": {"type": "Point", "coordinates": [116.4, 39.9]},
        "source_index": 11,
        "metadata_json": {
            "source_format": "netcdf",
            "schema_kind": "tansat_sif_l2",
            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
            "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        },
    }
    snapshot = _snapshot("carbon", attributes=attrs)
    snapshot["dataset"]["product_type"] = "sif"
    expected_source_uri = snapshot["indexes"][0]["value_ref_uri"]

    result = managed._ingest_carbon(_Conn(), snapshot, "output-v4", "job-sif")

    assert result.row_counts == {"rs_carbon_observation_fact": 2}
    rows = {row.observation_id: row for row in capture["carbon"]}
    assert set(rows) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    for name, expected_value in (("SIF_758nm", 1.25), ("SIF_771nm", 0.25)):
        row = rows[f"20170209-00000000:{name}"]
        metadata = json.loads(row.metadata_json)
        assert row.product_type == "sif"
        assert row.xco2 == expected_value
        assert row.quality_flag == "0"
        assert row.source_uri == expected_source_uri
        assert row.source_index == 11
        assert metadata["measurement_name"] == name
        assert metadata["measurement_value"] == expected_value
        assert metadata["measurement_unit"] == "mw/m^2/sr/nm"
        assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
        assert metadata["measurement_units"] == {
            "SIF_758nm": "mw/m^2/sr/nm",
            "SIF_771nm": "mw/m^2/sr/nm",
        }


def test_carbon_expands_actual_legacy_band_sif_with_suffix_and_measurement_name(capture):
    attrs = {
        "satellite": "TanSat",
        "product_type": "sif",
        "observation_id": "20170209-00000000:SIF_758nm",
        "xco2": 1.25,
        "quality_flag": "0",
        "center_lon": 116.4,
        "center_lat": 39.9,
        "footprint_geojson": {"type": "Point", "coordinates": [116.4, 39.9]},
        "source_index": 11,
        "metadata_json": {
            "source_format": "netcdf",
            "schema_kind": "tansat_sif_l2",
            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
            "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
            "measurement_name": "SIF_758nm",
            "measurement_value": 1.25,
            "measurement_unit": "mw/m^2/sr/nm",
        },
    }
    snapshot = _snapshot("carbon", attributes=attrs)
    snapshot["dataset"]["product_type"] = "sif"
    snapshot["indexes"][0]["band_code"] = "sif"

    result = managed._ingest_carbon(_Conn(), snapshot, "output-v5", "job-sif-old")

    assert result.row_counts == {"rs_carbon_observation_fact": 2}
    rows = {row.observation_id: row for row in capture["carbon"]}
    assert set(rows) == {"20170209-00000000:SIF_758nm", "20170209-00000000:SIF_771nm"}
    assert "20170209-00000000:SIF_758nm:SIF_771nm" not in rows
    assert rows["20170209-00000000:SIF_758nm"].xco2 == 1.25
    assert rows["20170209-00000000:SIF_771nm"].xco2 == 0.25
    for name, expected_value in (("SIF_758nm", 1.25), ("SIF_771nm", 0.25)):
        metadata = json.loads(rows[f"20170209-00000000:{name}"].metadata_json)
        assert metadata["measurement_name"] == name
        assert metadata["measurement_value"] == expected_value
        assert metadata["measurement_unit"] == "mw/m^2/sr/nm"
        assert metadata["measurement_values"] == {"SIF_758nm": 1.25, "SIF_771nm": 0.25}
        assert metadata["measurement_units"] == {
            "SIF_758nm": "mw/m^2/sr/nm",
            "SIF_771nm": "mw/m^2/sr/nm",
        }


def test_carbon_keeps_explicit_managed_sif_band_code_exact(capture):
    attrs = {
        "satellite": "TanSat",
        "product_type": "sif",
        "observation_id": "20170209-00000000:SIF_758nm",
        "xco2": 1.25,
        "quality_flag": "0",
        "center_lon": 116.4,
        "center_lat": 39.9,
        "source_index": 11,
        "metadata_json": {
            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
            "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
            "measurement_name": "SIF_758nm",
            "measurement_value": 1.25,
            "measurement_unit": "mw/m^2/sr/nm",
        },
    }
    snapshot = _snapshot("carbon", attributes=attrs)
    snapshot["dataset"]["product_type"] = "sif"
    snapshot["indexes"][0]["band_code"] = "SIF_758nm"

    result = managed._ingest_carbon(_Conn(), snapshot, "output-v6", "job-sif-explicit")

    assert result.row_counts == {"rs_carbon_observation_fact": 1}
    assert len(capture["carbon"]) == 1
    row = capture["carbon"][0]
    assert row.observation_id == "20170209-00000000:SIF_758nm"
    assert row.xco2 == 1.25
    assert json.loads(row.metadata_json)["measurement_name"] == "SIF_758nm"


def test_carbon_ingest_lean_flattened_rows_match_attributes_dict(monkeypatch):
    metadata = {
        "source_format": "netcdf",
        "schema_kind": "tansat_sif_l2",
        "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
        "measurement_units": {"SIF_758nm": "mw/m^2/sr/nm", "SIF_771nm": "mw/m^2/sr/nm"},
        "measurement_name": "SIF_758nm",
        "measurement_value": 1.25,
        "measurement_unit": "mw/m^2/sr/nm",
    }
    attrs = {
        "satellite": "TanSat",
        "product_type": "sif",
        "observation_id": "20170209-00000000:SIF_758nm",
        "xco2": 1.25,
        "quality_flag": "0",
        "center_lon": 116.4,
        "center_lat": 39.9,
        "footprint_geojson": {"type": "Point", "coordinates": [116.4, 39.9]},
        "source_index": 11,
        "metadata_json": json.dumps(metadata, ensure_ascii=False),
    }
    legacy_snapshot = _snapshot("carbon", attributes=attrs)
    legacy_snapshot["dataset"]["product_type"] = "sif"
    legacy_snapshot["indexes"][0]["band_code"] = "SIF_758nm"
    captured: list[list] = []
    monkeypatch.setattr(managed, "upsert_carbon_facts_postgres", lambda _conn, rows: captured.append(list(rows)))

    result = managed._ingest_carbon(_Conn(), legacy_snapshot, "output-v9", "job-a")
    legacy_rows = captured.pop()

    lean_snapshot = json.loads(json.dumps(legacy_snapshot))
    lean_row = lean_snapshot["indexes"][0]
    lean_row.pop("attributes")
    lean_row.update({
        "satellite": attrs["satellite"],
        "observation_id": attrs["observation_id"],
        "xco2": attrs["xco2"],
        "quality_flag": attrs["quality_flag"],
        "center_lon": attrs["center_lon"],
        "center_lat": attrs["center_lat"],
        "footprint_geojson": json.dumps(attrs["footprint_geojson"], ensure_ascii=False),
        "source_index": attrs["source_index"],
        "metadata_json": attrs["metadata_json"],
        "product_type": attrs["product_type"],
        "attributes": None,
    })
    lean_result = managed._ingest_carbon(_Conn(), lean_snapshot, "output-v9", "job-a")

    assert lean_result == result
    assert captured.pop() == legacy_rows
    assert [row.observation_id for row in legacy_rows] == ["20170209-00000000:SIF_758nm"]
    assert legacy_rows[0].metadata_json == attrs["metadata_json"]


def test_carbon_ingest_normalizes_product_type_once_per_distinct_alias(monkeypatch):
    base = {
        "satellite": "OCO2", "product_type": "oco2_xco2", "observation_id": "obs-0", "xco2": 411.2,
        "quality_flag": "0", "center_lon": 116.1, "center_lat": 39.9,
        "footprint_geojson": {"type": "Point", "coordinates": [116.1, 39.9]},
        "source_index": 0, "metadata_json": "{}",
    }
    snapshot = _snapshot("carbon", attributes=base)
    snapshot["dataset"]["product_type"] = "xco2"
    template = dict(snapshot["indexes"][0])
    snapshot["indexes"] = []
    for index in range(20):
        row = dict(template)
        attrs = dict(base, observation_id=f"obs-{index}", source_index=index)
        if index == 10:
            attrs["product_type"] = "xco2"
        row["attributes"] = attrs
        snapshot["indexes"].append(row)
    calls: list[str] = []

    def normalize(value: str) -> str:
        calls.append(value)
        return "xco2" if value == "oco2_xco2" else value

    monkeypatch.setattr(managed, "normalize_carbon_product_type", normalize)
    monkeypatch.setattr(managed, "upsert_carbon_facts_postgres", lambda *_args: None)

    managed._ingest_carbon(_Conn(), snapshot, "output-v1", "job-a")

    assert calls == ["oco2_xco2", "xco2"]


def test_carbon_ingest_rejects_missing_required_attributes_from_legacy_fallback(monkeypatch):
    snapshot = _snapshot("carbon", attributes={"satellite": "OCO2", "observation_id": "obs-1"})
    snapshot["dataset"]["product_type"] = "xco2"
    snapshot["indexes"][0]["attributes"] = json.dumps({"satellite": "OCO2", "observation_id": "obs-1"})
    monkeypatch.setattr(managed, "upsert_carbon_facts_postgres", lambda *_args: pytest.fail("must not write"))

    with pytest.raises(RuntimeError, match="lacks observation attributes: center_lat, center_lon, xco2"):
        managed._ingest_carbon(_Conn(), snapshot, "output-v1", "job-a")
    empty_fallback = _snapshot("carbon", attributes={})
    empty_fallback["dataset"]["product_type"] = "xco2"
    empty_fallback["indexes"][0].update({
        "attributes": "{}", "satellite": None, "observation_id": None, "xco2": None,
        "center_lon": None, "center_lat": None,
    })
    with pytest.raises(RuntimeError, match="lacks observation attributes: center_lat, center_lon, observation_id, satellite, xco2"):
        managed._ingest_carbon(_Conn(), empty_fallback, "output-v1", "job-a")


def test_carbon_requires_and_writes_lossless_observation_attributes(capture):
    attrs = {
        "satellite": "OCO2", "product_type": "xco2", "observation_id": "obs-1", "xco2": 411.2,
        "quality_flag": "0", "center_lon": 116.1, "center_lat": 39.9, "footprint_geojson": {"type": "Point", "coordinates": [116.1, 39.9]},
        "source_index": 7, "metadata_json": {"orbit": "a"},
    }
    snapshot = _snapshot("carbon", attributes=attrs)
    snapshot["indexes"][0]["time_bucket"] = "20260102-000000007"
    result = managed._ingest_carbon(_Conn(), snapshot, "output-v3", "job-c")
    assert capture["carbon"][0].time_bucket == "20260102"
    assert capture["carbon"][0].source_index == 7
    assert result.row_counts["rs_carbon_observation_fact"] == 1
    assert capture["carbon"][0].observation_id == "obs-1"
    with pytest.raises(RuntimeError, match="lacks observation attributes"):
        managed._ingest_carbon(_Conn(), _snapshot("carbon"), "output-v3", "job-c")


def test_managed_target_verification_casts_opengauss_text_keys() -> None:
    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, sql, _params):
            self.sql = sql

        def fetchone(self):
            return (1,)

    class Connection:
        def __init__(self):
            self.cursor_value = Cursor()

        def cursor(self):
            return self.cursor_value

    connection = Connection()
    managed._verify_targets(
        connection,
        "job-a",
        "version-a",
        managed.ManagedIngestResult(("rs_carbon_observation_fact",), {"rs_carbon_observation_fact": 1}),
    )

    assert "CAST(run_id AS VARCHAR(128))=%s::varchar(128)" in connection.cursor_value.sql
    assert "CAST(cube_version AS VARCHAR(128))=%s::varchar(128)" in connection.cursor_value.sql


def test_load_snapshot_fetches_cell_geometry_once_per_cell() -> None:
    """格元几何改为一次性批量取回(实测 70,909 行 : 248 格元, 8.71 s -> 5.30 s)。

    锁定两点: 主查询不得再逐行 JOIN 取几何; snapshot 行必须仍带 cell_bbox/cell_geometry。
    """
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    index_rows = [
        {"grid_type": "isea4h", "grid_level": 4, "space_code": "A2", "topology_code": None, "output_id": 2,
         "dataset_id": "ds", "source_asset_id": "asset-1", "band_code": "B01", "time_bucket": "2026-01", "st_code": "st", "value_ref_uri": "s3://cube/v/2"},
        {"grid_type": "isea4h", "grid_level": 4, "space_code": "A1", "topology_code": None, "output_id": 1,
         "dataset_id": "ds", "source_asset_id": "asset-1", "band_code": "B01", "time_bucket": "2026-01", "st_code": "st", "value_ref_uri": "s3://cube/v/1"},
    ]
    cell_rows = [
        {"grid_type": "isea4h", "grid_level": 4, "space_code": "A1", "topology_code": None, "bbox": "[1,2,3,4]", "geometry": '{"type":"Polygon","coordinates":[]}'},
        {"grid_type": "isea4h", "grid_level": 4, "space_code": "A2", "topology_code": None, "bbox": [5.0, 6.0, 7.0, 8.0], "geometry": {"type": "Polygon", "coordinates": [[[5, 6]]]}},
    ]

    class FakeCursor:
        def __init__(self) -> None:
            self.executed: list[str] = []

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params=None):
            self.executed.append(" ".join(sql.split()))
            return self

        def fetchone(self):
            sql = self.executed[-1]
            if sql.startswith("SELECT * FROM datasets"):
                return {"dataset_id": "ds", "data_type": "optical"}
            if sql.startswith("SELECT * FROM partition_output_versions"):
                return {"output_version": "v1", "partition_method": "entity"}
            return None

        def fetchall(self):
            sql = self.executed[-1]
            if "FROM partition_indexes" in sql:
                return index_rows
            if "FROM partition_grid_cells" in sql:
                return cell_rows
            return [{"scene_id": "S1", "asset_id": "asset-1"}]

    class FakeConn:
        def __init__(self) -> None:
            self.cursor_obj = FakeCursor()

        def cursor(self, **_kwargs):
            return self.cursor_obj

    conn = FakeConn()
    snapshot = _load_snapshot(conn, "ds", "ds", "v1", ("S1",))
    main_sql = next(sql for sql in conn.cursor_obj.executed if "FROM partition_indexes" in sql)
    assert "cell_bbox" not in main_sql and "cell_geometry" not in main_sql
    assert "g.geometry" not in main_sql
    assert "JOIN partition_grid_cells g" in main_sql  # 非 carbon 保持原 SQL 的过滤语义
    assert "i.*" not in main_sql
    assert "ORDER BY i.output_id" not in main_sql  # 排序移到客户端，避免数据库百兆级外部排序
    assert "CAST(i.attributes AS TEXT) AS attributes" in main_sql
    assert "a.attributes" not in main_sql and "b.band_name" not in main_sql
    assert any(sql.startswith("SELECT grid_type, grid_level, space_code, topology_code, bbox, geometry FROM partition_grid_cells") for sql in conn.cursor_obj.executed)
    assert [row["output_id"] for row in snapshot["indexes"]] == [1, 2]
    assert snapshot["indexes"][0]["cell_bbox"] == "[1,2,3,4]"
    assert snapshot["indexes"][1]["cell_geometry"] == {"type": "Polygon", "coordinates": [[[5, 6]]]}


def test_load_snapshot_extracts_lean_carbon_attribute_columns() -> None:
    """carbon 快照不再取整块 attributes JSONB，也不在 SQL 中做外部排序。"""
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    index_rows = [
        {"output_id": "2", "dataset_id": "ds", "output_version": "v1", "source_asset_id": "asset-1",
         "band_code": "SIF_758nm", "acquisition_time": "2017-02-09T00:00:00Z", "time_bucket": "20170209",
         "grid_type": "isea4h", "grid_level": 6, "space_code": "cell-a", "topology_code": None, "st_code": "st-a",
         "value_ref_uri": "s3://cube/source.nc4", "satellite": "TanSat", "observation_id": "obs-2",
         "xco2": "1.25", "quality_flag": "0", "center_lon": "116.4", "center_lat": "39.9",
         "footprint_geojson": '{"type": "Point", "coordinates": [116.4, 39.9]}',
         "source_index": "2", "metadata_json": '{"source_format": "netcdf"}', "product_type": "sif",
         "attributes": None, "cog_uri": None, "source_uri": "s3://cube/source.nc4", "time_start": None,
         "band_unit_id": "bu-758", "width": None, "height": None, "tile_checksum": None},
        {"output_id": "1", "dataset_id": "ds", "output_version": "v1", "source_asset_id": "asset-1",
         "band_code": "SIF_758nm", "acquisition_time": "2017-02-09T00:00:00Z", "time_bucket": "20170209",
         "grid_type": "isea4h", "grid_level": 6, "space_code": "cell-a", "topology_code": None, "st_code": "st-a",
         "value_ref_uri": "s3://cube/source.nc4", "satellite": "TanSat", "observation_id": "obs-1",
         "xco2": "1.25", "quality_flag": "0", "center_lon": "116.4", "center_lat": "39.9",
         "footprint_geojson": '{"type": "Point", "coordinates": [116.4, 39.9]}',
         "source_index": "1", "metadata_json": '{"source_format": "netcdf"}', "product_type": "sif",
         "attributes": None, "cog_uri": None, "source_uri": "s3://cube/source.nc4", "time_start": None,
         "band_unit_id": "bu-758", "width": None, "height": None, "tile_checksum": None},
    ]

    class FakeCursor:
        def __init__(self) -> None:
            self.executed: list[str] = []

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params=None):
            self.executed.append(" ".join(sql.split()))
            return self

        def fetchone(self):
            sql = self.executed[-1]
            if sql.startswith("SELECT * FROM datasets"):
                return {"dataset_id": "ds", "data_type": "carbon"}
            if sql.startswith("SELECT * FROM partition_output_versions"):
                return {"output_version": "v1", "partition_method": "logical"}
            return None

        def fetchall(self):
            sql = self.executed[-1]
            if "FROM partition_indexes" in sql:
                return index_rows
            if "FROM partition_grid_cells" in sql:
                return [{"grid_type": "isea4h", "grid_level": 6, "space_code": "cell-a", "topology_code": None,
                         "bbox": [116, 39, 117, 40], "geometry": {"type": "Polygon", "coordinates": []}}]
            return [{"scene_id": "S1", "asset_id": "asset-1"}]

    class FakeConn:
        def __init__(self) -> None:
            self.cursor_obj = FakeCursor()

        def cursor(self, **_kwargs):
            return self.cursor_obj

    conn = FakeConn()
    snapshot = _load_snapshot(conn, "ds", "ds", "v1", ("S1",))
    main_sql = next(sql for sql in conn.cursor_obj.executed if "FROM partition_indexes" in sql)
    assert "i.*" not in main_sql
    assert "ORDER BY" not in main_sql
    assert "i.attributes->>'satellite' AS satellite" in main_sql
    assert "i.attributes->>'metadata_json' AS metadata_json" in main_sql
    assert "CAST(i.attributes AS TEXT) ELSE NULL END AS attributes" in main_sql
    assert "a.attributes" not in main_sql and "b.band_name" not in main_sql
    assert "JOIN partition_grid_cells" not in main_sql
    assert "partition_tiles" not in main_sql
    assert [row["output_id"] for row in snapshot["indexes"]] == ["1", "2"]
    assert snapshot["indexes"][0]["attributes"] is None
    assert snapshot["indexes"][0]["satellite"] == "TanSat"


def _carbon_tile_snapshot_cursor(index_rows: list[dict], tile_rows: list[dict]):
    class FakeCursor:
        def __init__(self) -> None:
            self.executed: list[tuple[str, object]] = []
            self._row: object = None

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params=None):
            normalized = " ".join(sql.split())
            self.executed.append((normalized, params))
            return self

        def fetchone(self):
            sql = self.executed[-1][0]
            if sql.startswith("SELECT * FROM datasets"):
                return {"dataset_id": "ds", "data_type": "carbon"}
            if sql.startswith("SELECT * FROM partition_output_versions"):
                return {"output_version": "v1", "partition_method": "logical"}
            if "SELECT count(*) FROM (SELECT 1 FROM partition_tiles" in sql:
                return (len(tile_rows),)
            return None

        def fetchall(self):
            sql = self.executed[-1][0]
            if "FROM partition_indexes" in sql:
                return [dict(row) for row in index_rows]
            if "FROM partition_grid_cells" in sql:
                return [{"grid_type": "isea4h", "grid_level": 6, "space_code": "cell-a", "topology_code": None,
                         "bbox": [116, 39, 117, 40], "geometry": {"type": "Polygon", "coordinates": []}}]
            if "FROM partition_tiles" in sql:
                return [dict(row) for row in tile_rows]
            return [{"scene_id": "S1", "asset_id": "asset-1"}]

    class FakeConn:
        def __init__(self) -> None:
            self.cursor_obj = FakeCursor()

        def cursor(self, **_kwargs):
            return self.cursor_obj

    return FakeConn()


def _carbon_tile_index(**overrides):
    row = {
        "output_id": "1", "dataset_id": "ds", "output_version": "v1", "source_asset_id": "asset-1",
        "band_code": "sif", "acquisition_time": "2017-02-09T00:00:00Z", "time_bucket": "20170209",
        "grid_type": "isea4h", "grid_level": 6, "space_code": "cell-a", "topology_code": None,
        "st_code": "st-a", "value_ref_uri": "s3://cube/source.nc4", "tile_output_id": None,
        "satellite": "TanSat", "observation_id": "obs-1", "xco2": "1.25", "quality_flag": "0",
        "center_lon": "116.4", "center_lat": "39.9", "footprint_geojson": "{}", "source_index": "1",
        "metadata_json": "{}", "product_type": "sif", "attributes": None, "cog_uri": None,
        "source_uri": "s3://cube/source.nc4", "time_start": None, "band_unit_id": "bu-1",
    }
    row.update(overrides)
    return row


def test_load_snapshot_carbon_lock_locks_tiles_without_transferring_unreferenced_rows() -> None:
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    conn = _carbon_tile_snapshot_cursor([_carbon_tile_index()], [{"output_id": "unused-tile", "width": 8, "height": 8, "checksum": None}])
    snapshot = _load_snapshot(conn, "ds", "ds", "v1", ("S1",), lock_for_remote_write=True)
    sqls = [sql for sql, _params in conn.cursor_obj.executed]
    assert any("SELECT count(*) FROM (SELECT 1 FROM partition_tiles" in sql and "FOR SHARE) locked" in sql for sql in sqls)
    assert not any("output_id=ANY" in sql for sql in sqls)  # 无引用瓦片时不传输瓦片行
    assert snapshot["indexes"][0]["width"] is None and snapshot["indexes"][0]["tile_checksum"] is None


def test_load_snapshot_carbon_filters_tiles_by_output_and_rejects_cross_version_reference() -> None:
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    conn = _carbon_tile_snapshot_cursor([_carbon_tile_index(tile_output_id="other-version-tile")], [])
    with pytest.raises(RuntimeError, match="tile outside selected output"):
        _load_snapshot(conn, "ds", "ds", "v1", ("S1",))
    tile_queries = [
        (sql, params) for sql, params in conn.cursor_obj.executed
        if "FROM partition_tiles" in sql and "output_id=ANY" in sql
    ]
    assert tile_queries and tile_queries[0][1] == ("ds", "v1", ["other-version-tile"])


def test_load_snapshot_carbon_fills_referenced_tile_fields() -> None:
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    conn = _carbon_tile_snapshot_cursor(
        [_carbon_tile_index(tile_output_id="tile-1")],
        [{"output_id": "tile-1", "width": 8, "height": 4, "checksum": "a" * 64}],
    )
    snapshot = _load_snapshot(conn, "ds", "ds", "v1", ("S1",))
    row = snapshot["indexes"][0]
    assert (row["width"], row["height"], row["tile_checksum"]) == (8, 4, "a" * 64)


def test_load_snapshot_rejects_index_without_grid_cell() -> None:
    """批量取回后仍必须保证每个索引行都能配上格元, 缺失要立刻报错而不是默默产生坏几何。"""
    import pytest

    from cube_split.ingest.managed_output_ingest import _load_snapshot

    class FakeCursor:
        def __init__(self) -> None:
            self.executed: list[str] = []

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params=None):
            self.executed.append(" ".join(sql.split()))
            return self

        def fetchone(self):
            sql = self.executed[-1]
            if sql.startswith("SELECT * FROM datasets"):
                return {"dataset_id": "ds", "data_type": "optical"}
            if sql.startswith("SELECT * FROM partition_output_versions"):
                return {"output_version": "v1", "partition_method": "entity"}
            return None

        def fetchall(self):
            sql = self.executed[-1]
            if "FROM partition_indexes" in sql:
                return [{"grid_type": "isea4h", "grid_level": 4, "space_code": "MISSING", "topology_code": None, "output_id": 1}]
            if "FROM partition_grid_cells" in sql:
                return []
            return [{"scene_id": "S1", "asset_id": "asset-1"}]

    class FakeConn:
        def cursor(self, **_kwargs):
            return FakeCursor()

    with pytest.raises(RuntimeError, match="has no grid cell"):
        _load_snapshot(FakeConn(), "ds", "ds", "v1", ("S1",))



def _entity_snapshot():
    geometry = {
        "type": "Polygon",
        "coordinates": [[[116.0, 39.0], [116.1, 39.0], [116.15, 39.05], [116.1, 39.1],
                         [116.0, 39.1], [115.95, 39.05], [116.0, 39.0]]],
    }
    snapshot = _snapshot("radar", "entity", geometry)
    snapshot["output"].update(dataset_id="partition-output-a", output_version="version-a", status="completed")
    snapshot["indexes"][0].update(dataset_id="partition-output-a", output_version="version-a")
    return snapshot


def test_remote_raster_preparation_matches_local_winners_and_strips_unneeded_payload(monkeypatch):
    from cube_split.ingest import ray_ingest_prepare as remote

    snapshot = _entity_snapshot()
    snapshot["indexes"][0]["private_attribute"] = "not used"
    later = dict(snapshot["indexes"][0], source_asset_id="asset-b", acquisition_time="2026-01-03T00:00:00Z",
                 value_ref_uri="s3://cube/tile-b.tif")
    snapshot["indexes"].append(later)
    snapshot["scene_assets"].append({
        "asset_id": "asset-b", "scene_id": "scene-b", "acquisition_time": "2026-01-03T00:00:00Z",
    })

    def complete(_ray, worker, payloads, **args):
        assert args["granted_slots"] == 1
        assert args["worker_resource"] == "isolated_slot"
        assert len(payloads) == 1
        assert "private_attribute" not in payloads[0].snapshot["indexes"][0]
        return [worker(payloads[0])]

    monkeypatch.setattr(remote, "run_read_only_shards", complete)
    actual = remote.prepare_raster_on_ray(
        object(), snapshot, dataset_id="dataset-a", output_dataset_id="partition-output-a",
        output_version="version-a", job_id="job-a", scene_ids=("scene-a", "scene-b"), entity=True,
        worker_resource="isolated_slot", granted_slots=1, lease_alive=lambda: True, timeout_seconds=3,
    )
    expected = managed.prepare_managed_raster_rows(snapshot, "version-a", "job-a", entity=True)
    assert actual == expected
    assert len(actual.cube) == 1
    assert len(actual.entity_tiles) == 2


def test_remote_raster_preparation_refuses_wrong_result_identity(monkeypatch):
    from cube_split.ingest import ray_ingest_prepare as remote

    snapshot = _entity_snapshot()
    expected = managed.prepare_managed_raster_rows(snapshot, "version-a", "job-a", entity=True)
    monkeypatch.setattr(remote, "run_read_only_shards", lambda *_a, **_kw: [
        ("dataset-a", "partition-output-a", "other-version", "job-a", expected),
    ])
    with pytest.raises(RuntimeError, match="different output identity"):
        remote.prepare_raster_on_ray(
            object(), snapshot, dataset_id="dataset-a", output_dataset_id="partition-output-a",
        output_version="version-a", job_id="job-a", scene_ids=("scene-a", "scene-b"), entity=True,
            worker_resource="isolated_slot", granted_slots=1, lease_alive=lambda: True, timeout_seconds=3,
        )

@pytest.mark.parametrize("mutation", [
    lambda s: s["output"].update(output_version="old"),
    lambda s: s["output"].update(status="running"),
    lambda s: s["indexes"][0].update(dataset_id="another-output"),
    lambda s: s["indexes"][0].update(output_version="old"),
    lambda s: s["dataset"].update(data_type="carbon"),
    lambda s: s["dataset"].update(attributes={"sensor": {"not": "text"}}),
    lambda s: s["output"].update(dataset_id="different-output-dataset"),
])
def test_remote_raster_preparation_rejects_unbound_or_unsupported_snapshot(monkeypatch, mutation):
    from cube_split.ingest import ray_ingest_prepare as remote

    snapshot = _entity_snapshot()
    mutation(snapshot)
    monkeypatch.setattr(remote, "run_read_only_shards", lambda *_a, **_kw: pytest.fail("no Ray submission permitted"))
    with pytest.raises(ValueError, match="selected output|selected completed|not eligible"):
        remote.prepare_raster_on_ray(
            object(), snapshot, dataset_id="dataset-a", output_dataset_id="partition-output-a",
        output_version="version-a", job_id="job-a", scene_ids=("scene-a", "scene-b"), entity=True,
            worker_resource="isolated_slot", granted_slots=1, lease_alive=lambda: True, timeout_seconds=3,
        )


def test_remote_raster_rejects_secret_fragment_and_preserves_normal_window(monkeypatch):
    from cube_split.ingest import ray_ingest_prepare as remote

    snapshot = _snapshot()
    snapshot["output"].update(dataset_id="output", output_version="v", status="completed")
    snapshot["indexes"][0].update(dataset_id="output", output_version="v")
    calls = []

    def complete(_ray, worker, payloads, **_kw):
        calls.append(len(payloads))
        return [worker(payloads[0])]

    monkeypatch.setattr(remote, "run_read_only_shards", complete)
    arguments = dict(
        dataset_id="dataset-a", output_dataset_id="output", output_version="v",
        job_id="job", scene_ids=("scene-a",), entity=False, worker_resource="slot", granted_slots=1,
        lease_alive=lambda: True, timeout_seconds=1,
    )
    expected = managed.prepare_managed_raster_rows(snapshot, "v", "job", entity=False)
    assert remote.prepare_raster_on_ray(object(), snapshot, **arguments) == expected
    snapshot["indexes"][0]["value_ref_uri"] = "s3://cube/source.tif#token=example"
    with pytest.raises(ValueError, match="not eligible"):
        remote.prepare_raster_on_ray(object(), snapshot, **arguments)
    assert calls == [1]


def test_prepared_raster_needs_domain_guard_and_commit_remains_local(monkeypatch):
    class Conn:
        def __init__(self):
            self.events = []

        def commit(self):
            self.events.append("commit")

        def rollback(self):
            self.events.append("rollback")

    conn = Conn()
    snapshot = _entity_snapshot()
    monkeypatch.setattr(managed, "_load_snapshot", lambda *_a, **_kw: snapshot)
    monkeypatch.setattr(managed, "_verify_minio_objects", lambda _data: conn.events.append("objects"))
    monkeypatch.setattr(managed, "_ensure_managed_schema", lambda _conn, _kind: conn.events.append("schema"))
    monkeypatch.setattr(managed, "_upsert_job_status_postgres",
                        lambda _conn, _job, state, *_a, **_kw: conn.events.append(state))
    monkeypatch.setattr(managed, "upsert_raw_assets_postgres", lambda _conn, _rows: conn.events.append("raw"))
    monkeypatch.setattr(managed, "upsert_cube_facts_postgres", lambda _conn, _rows: conn.events.append("cube"))
    monkeypatch.setattr(managed, "_ensure_entity_tables_postgres", lambda _conn: None)
    monkeypatch.setattr(managed, "_upsert_entity_tiles_postgres", lambda _conn, *_a: conn.events.append("entity"))
    monkeypatch.setattr(managed, "_verify_targets", lambda *_a: conn.events.append("verified"))

    def prepare(data, **context):
        assert conn.events == ["objects"]
        assert context["output_dataset_id"] == "partition-output-a"
        conn.events.append("prepared")
        return managed.prepare_managed_raster_rows(data, context["output_version"], context["job_id"], entity=True)

    arguments = dict(dataset_id="dataset-a", output_dataset_id="partition-output-a", output_version="version-a",
                     ingest_job_id="job-a", scene_ids=("scene-a",), raster_preparer=prepare)
    with pytest.raises(ValueError, match="commit guards"):
        managed.ingest_managed_output(conn, **arguments)
    assert not conn.events
    result = managed.ingest_managed_output(
        conn, **arguments, before_commit=lambda _conn: conn.events.append("guard"),
        verify_prepared_output=lambda _conn, _snapshot: conn.events.append("quality-version"),
    )
    assert result.row_counts["rs_entity_tile_asset"] == 1
    assert conn.events == ["objects", "prepared", "schema", "quality-version", "running", "raw", "cube",
                           "entity", "verified", "guard", "succeeded", "commit"]
