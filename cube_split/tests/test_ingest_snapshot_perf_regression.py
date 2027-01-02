from __future__ import annotations

import pytest

from cube_split.ingest.managed_output_ingest import _load_snapshot


def _make_conn(data_type: str = "radar", missing_cell: bool = False):
    index_rows = [{
        "output_id": "idx-1", "dataset_id": "ds", "output_version": "v1", "source_asset_id": "asset-1",
        "band_code": "B01", "acquisition_time": "2026-01-01T00:00:00Z", "time_bucket": "20260101",
        "grid_type": "geohash", "grid_level": 5, "topology_code": None,
        "space_code": "MISSING" if missing_cell else "wx4cb", "st_code": "st",
        "value_ref_uri": "s3://cube/t.tif", "width": 32, "height": 32, "tile_checksum": "ab",
        "cog_uri": "s3://cube/src.tif", "source_uri": "s3://cube/src.tif", "time_start": None, "band_unit_id": "bu-1",
    }]
    cell_rows = [{
        "grid_type": "geohash", "grid_level": 5, "space_code": "wx4cb", "topology_code": None,
        "bbox": [116.0, 39.0, 116.1, 39.1], "geometry": {"type": "Polygon", "coordinates": []},
    }]

    class FakeCursor:
        def __init__(self):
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
                return {"dataset_id": "ds", "data_type": data_type}
            if sql.startswith("SELECT * FROM partition_output_versions"):
                return {"output_version": "v1", "partition_method": "logical"}
            return None

        def fetchall(self):
            sql = self.executed[-1]
            if "FROM partition_indexes" in sql:
                return [dict(r) for r in index_rows]
            if "FROM partition_grid_cells" in sql:
                return [dict(r) for r in cell_rows]
            return [{"scene_id": "S1", "asset_id": "asset-1"}]

    class FakeConn:
        def __init__(self):
            self.cursor_obj = FakeCursor()

        def cursor(self, **_kwargs):
            return self.cursor_obj

    return FakeConn()


def test_non_carbon_snapshot_does_not_join_grid_cells_per_index_row_and_locks_via_bulk_select() -> None:
    conn = _make_conn("radar")
    snap = _load_snapshot(conn, "ds", "ds", "v1", ("S1",), ("bu-1",), lock_for_remote_write=True)
    sqls = conn.cursor_obj.executed
    main_sql = next(s for s in sqls if "FROM partition_indexes" in s)
    cells_sql = next(s for s in sqls if s.startswith("SELECT grid_type, grid_level, space_code, topology_code, bbox, geometry FROM partition_grid_cells"))
    assert "JOIN partition_grid_cells g" not in main_sql
    assert "FOR SHARE OF i,a,sb" in main_sql and "FOR SHARE OF i,a,sb,g" not in main_sql
    assert cells_sql.endswith("FOR SHARE")  # lock coverage for grid cells preserved via one bulk query
    row = snap["indexes"][0]
    assert row["cell_bbox"] == [116.0, 39.0, 116.1, 39.1]
    assert row["width"] == 32


def test_non_carbon_snapshot_still_rejects_missing_cell_without_sql_join() -> None:
    conn = _make_conn("radar", missing_cell=True)
    with pytest.raises(RuntimeError, match="has no grid cell"):
        _load_snapshot(conn, "ds", "ds", "v1", ("S1",), ("bu-1",))
