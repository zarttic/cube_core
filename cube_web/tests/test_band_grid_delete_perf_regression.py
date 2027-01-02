from __future__ import annotations

from typing import Any

from contextlib import contextmanager

from cube_split.ingest.dataset_cleanup import make_ingest_job_id
from cube_web.services.dataset_management import OpenGaussDatasetManagementRepository


class _CopyBuffer:
    def __init__(self, cursor: "FakeCursor", table_key: str) -> None:
        self.cursor = cursor
        self.table_key = table_key

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def write_row(self, row: Any) -> None:
        self.cursor.copied.setdefault(self.table_key, []).append(tuple(row))


class FakeCursor:
    def __init__(self, scenario: dict[str, Any] | None = None) -> None:
        self.statements: list[str] = []
        self.scenario = scenario or {}
        self.rowcount = 0
        self.copied: dict[str, list[tuple]] = {}
        self._last_key = ""
        self._tables_by_name: dict[str, str] = {}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def copy(self, sql: str):
        # COPY tmp_x (...) FROM STDIN
        table_name = sql.split()[1]
        return _CopyBuffer(self, self._tables_by_name.get(table_name, table_name))

    def execute(self, sql: str, params=()):
        normalized = " ".join(sql.split())
        self.statements.append(normalized)
        self.rowcount = 0
        if normalized.startswith("CREATE TEMP TABLE "):
            name = normalized.split()[3]
            if name.startswith("tmp_gc_del_"):
                self._tables_by_name[name] = "gc_del"
            elif name.startswith("tmp_gc_upd_"):
                self._tables_by_name[name] = "gc_upd"
            elif name.startswith("tmp_del_uris_"):
                self._tables_by_name[name] = "uris"
        elif "FROM scene_bands sb" in normalized:
            self._last_key = "band"
        elif "FROM partition_data_unit_grid_status" in normalized:
            self._last_key = "statuses"
        elif "SELECT EXISTS" in normalized and "partition_publications" in normalized:
            self._last_key = "pub"
        elif "FROM partition_tiles" in normalized and "GROUP BY space_code" in normalized:
            self._last_key = "t_counts"
        elif "FROM partition_indexes" in normalized and "GROUP BY space_code" in normalized:
            self._last_key = "i_counts"
        elif "FROM partition_grid_cells" in normalized and "SELECT output_id,space_code" in normalized:
            self._last_key = "g_rows"
        elif "SELECT u.uri FROM tmp_del_uris_" in normalized:
            self._last_key = "uri_ref"
        elif "SELECT current_output_version FROM partition_datasets" in normalized:
            self._last_key = "current_ov"
        elif "SELECT attributes FROM datasets" in normalized:
            self._last_key = "ds_attrs"
        elif "SELECT EXISTS" in normalized and "AS has_rows" in normalized:
            self._last_key = "has_rows"
        else:
            self._last_key = "other"
        return self

    def fetchone(self):
        s = self.scenario
        if self._last_key == "band":
            return s.get("band")
        if self._last_key == "pub":
            return {"referenced": False}
        if self._last_key == "current_ov":
            return {"current_output_version": None}
        if self._last_key == "ds_attrs":
            return {"attributes": {}}
        if self._last_key == "has_rows":
            return {"has_rows": False}
        return None

    def fetchall(self):
        s = self.scenario
        if self._last_key == "statuses":
            return s.get("statuses", [])
        if self._last_key == "t_counts":
            return s.get("t_counts", [])
        if self._last_key == "i_counts":
            return s.get("i_counts", [])
        if self._last_key == "g_rows":
            return s.get("g_rows", [])
        if self._last_key == "uri_ref":
            uris = [r[0] for r in self.copied.get("uris", [])]
            referenced = s.get("referenced_uris", set())
            return [{"uri": u} for u in uris if u in referenced]
        return []


class FakeConn:
    def __init__(self, cursor: FakeCursor) -> None:
        self._cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def cursor(self, **_kwargs):
        return self._cursor


def test_validate_band_grid_deletion_is_read_only_without_row_locks() -> None:
    """Pre-enqueue validation runs in the HTTP thread while background delete tasks hold row locks."""
    cur = FakeCursor({
        "band": {"source_asset_id": "asset-1", "band_code": "b1", "scene_id": "scene-1"},
        "statuses": [],
    })

    class _Repo(OpenGaussDatasetManagementRepository):
        @contextmanager
        def _connection(self):
            yield type("Conn", (), {"cursor": lambda self, **kw: cur})()

    repo = _Repo.__new__(_Repo)
    repo.validate_band_grid_deletion("ds-1", "band-1", "geohash")

    assert cur.statements[0] == "SET LOCAL statement_timeout = '15s'"
    assert not any("FOR UPDATE" in s for s in cur.statements)


def test_recount_and_prune_only_touches_changed_and_orphan_cells() -> None:
    cur = FakeCursor({
        "t_counts": [
            {"space_code": "c1", "topology_code": None, "grid_level": 5, "cnt": 2},
            {"space_code": "c2", "topology_code": None, "grid_level": 5, "cnt": 1},
        ],
        "i_counts": [
            {"space_code": "c1", "topology_code": None, "grid_level": 5, "cnt": 2},
            {"space_code": "c2", "topology_code": "top", "grid_level": 5, "cnt": 3},
        ],
        "g_rows": [
            {"output_id": "g1", "space_code": "c1", "topology_code": None, "grid_level": 5, "tile_count": 2, "index_count": 2},
            {"output_id": "g2", "space_code": "c2", "topology_code": None, "grid_level": 5, "tile_count": 1, "index_count": 1},
            {"output_id": "g3", "space_code": "orphan", "topology_code": None, "grid_level": 5, "tile_count": 1, "index_count": 1},
        ],
    })
    # give g2 real count ic=1 via a matching index entry (topology None) -> modify t_counts/i_counts cleanly:
    cur.scenario["t_counts"].append({"space_code": "c2", "topology_code": "top", "grid_level": 5, "cnt": 0})
    cur.scenario["i_counts"] = [
        {"space_code": "c1", "topology_code": None, "grid_level": 5, "cnt": 2},
        {"space_code": "c2", "topology_code": None, "grid_level": 5, "cnt": 1},
        {"space_code": "c2", "topology_code": "top", "grid_level": 5, "cnt": 3},
    ]
    # g2 had topology None and new_tc=1 new_ic=1 -> unchanged! Instead give g2 tile_count=1 -> make t_counts for c2 = 5 to force change:
    cur.scenario["t_counts"] = [
        {"space_code": "c1", "topology_code": None, "grid_level": 5, "cnt": 2},
        {"space_code": "c2", "topology_code": None, "grid_level": 5, "cnt": 5},
    ]

    deleted = OpenGaussDatasetManagementRepository._recount_and_prune_grid_cells(cur, "ds", "v1", "geohash")
    assert deleted == 1
    assert cur.copied["gc_del"] == [("g3",)]
    # only g2 changed (tc 1 -> 5, ic stays 1); g1 unchanged is not touched
    assert cur.copied["gc_upd"] == [("g2", 5, 1)]
    # temp tables dropped
    assert any(s.startswith("DROP TABLE IF EXISTS tmp_gc_del_") for s in cur.statements)
    assert any(s.startswith("DROP TABLE IF EXISTS tmp_gc_upd_") for s in cur.statements)
    # no correlated per-cell subqueries remain
    assert not any("IS NOT DISTINCT FROM" in s for s in cur.statements)


def test_delete_band_grid_lock_order_timeout_and_batched_uri_check() -> None:
    prefix = "s3://cube/partition/dataset-a/versions/v1/tiles"
    scenario = {
        "band": {"source_asset_id": "a1", "band_code": "B01", "scene_id": "scene-a1"},
        "statuses": [{
            "dataset_id": "dataset-a", "band_unit_id": "b1", "grid_type": "geohash",
            "output_version": "v1", "partition_status": "completed", "quality_status": "pass", "ingest_status": "completed",
        }],
        "referenced_uris": {f"{prefix}/keep.tif"},  # still referenced: keep; orphan drop.tif: clean
    }
    cur = FakeCursor(scenario)

    # simulate SELECT tile_rows (non-FOR UPDATE path in our fake returns via 'other' -> override below)
    orig_fetchall = cur.fetchall
    def fetchall_with_tiles():
        last = cur.statements[-1]
        if last.startswith("SELECT output_id,output_version,tile_uri FROM partition_tiles"):
            return [
                {"output_id": "t1", "output_version": "v1", "tile_uri": f"{prefix}/keep.tif"},
                {"output_id": "t2", "output_version": "v1", "tile_uri": f"{prefix}/drop.tif"},
                {"output_id": "t3", "output_version": "v1", "tile_uri": "s3://cube/datas/raw.tif"},
            ]
        return orig_fetchall()
    cur.fetchall = fetchall_with_tiles  # type: ignore[method-assign]

    repo = OpenGaussDatasetManagementRepository(None, connection_factory=lambda: FakeConn(cur))
    result = repo.delete_band_grid("dataset-a", "b1", "geohash", actor="admin")

    stmts = cur.statements
    assert stmts[0] == "SET LOCAL statement_timeout = '120s'"
    # per-URI tile_uri=%s EXISTS is gone; batched tmp_del_uris query used instead
    assert not any("WHERE tile_uri=%s" in s for s in stmts)
    assert any("FROM tmp_del_uris_" in s for s in stmts)
    # Only unreferenced objects under this dataset's own version prefix are queued for cleanup.
    # keep.tif is still referenced, drop.tif is orphaned, datas/raw.tif is outside partition namespace.
    assert result["object_uris"] == [f"{prefix}/drop.tif"]

    # ingest_runs parent lock happens before ingest_run_scenes FOR UPDATE lock
    idx_parent = next(i for i, s in enumerate(stmts) if s.startswith("SELECT ir.ingest_run_id FROM ingest_runs ir") and "FOR UPDATE" in s)
    idx_child = next(i for i, s in enumerate(stmts) if "FROM ingest_run_scenes irs JOIN ingest_runs ir" in s and "FOR UPDATE" in s)
    assert idx_parent < idx_child


def test_delete_band_grid_deletes_target_band_fact_rows_and_queues_orphan_objects() -> None:
    dataset_id = "dataset-a"
    band_unit_id = "band-target"
    sibling_band_unit_id = "band-sibling"
    version = "ov-shared"
    own_job = make_ingest_job_id(dataset_id, version, band_unit_id)
    sibling_job = make_ingest_job_id(dataset_id, version, sibling_band_unit_id)
    prefix = f"s3://cube/partition/{dataset_id}/versions/{version}/tiles"

    class Conn:
        def __init__(self, cur):
            self._cur = cur

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self, **_kwargs):
            return self._cur

    class Cur:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple[Any, ...]]] = []
            self.rowcount = 0
            self.last_sql = ""
            self.rs_cube_rows = {
                own_job: [{"value_ref_uri": f"{prefix}/own.tif"}],
                sibling_job: [{"value_ref_uri": f"{prefix}/sibling.tif"}],
            }
            self.copied: list[tuple[str, ...]] = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def copy(self, _sql: str):
            cur = self

            class _Copy:
                def __enter__(self_inner):
                    return self_inner

                def __exit__(self_inner, *_args):
                    return False

                def write_row(self_inner, row: Any) -> None:
                    cur.copied.append(tuple(row))
            return _Copy()

        def execute(self, sql: str, params=()) -> None:
            norm = " ".join(sql.split())
            self.last_sql = norm
            self.calls.append((norm, tuple(params)))
            self.rowcount = 0
            if norm.startswith("SELECT c.relname FROM pg_class"):
                return
            if norm.startswith("DELETE FROM rs_cube_cell_fact"):
                wanted = set(params[0])
                matched = sum(len(self.rs_cube_rows.get(job, [])) for job in wanted)
                for job in list(wanted):
                    self.rs_cube_rows.pop(job, None)
                self.rowcount = matched
                return
            if norm.startswith("DELETE FROM ") or norm.startswith("UPDATE "):
                self.rowcount = 1

        def fetchone(self):
            if "FROM scene_bands sb" in self.last_sql:
                return {"source_asset_id": "asset-1", "band_code": "B01", "scene_id": "scene-1"}
            if "SELECT EXISTS" in self.last_sql and "partition_publications" in self.last_sql:
                return {"referenced": False}
            if "SELECT current_output_version FROM partition_datasets" in self.last_sql:
                return {"current_output_version": None}
            if "SELECT attributes FROM datasets" in self.last_sql:
                return {"attributes": {}}
            if "AS has_rows" in self.last_sql:
                return {"has_rows": False}
            return None

        def fetchall(self):
            if "FROM partition_data_unit_grid_status" in self.last_sql and "FOR UPDATE" in self.last_sql:
                return [{
                    "output_version": version, "partition_status": "completed",
                    "quality_status": "pass", "ingest_status": "completed",
                }]
            if "SELECT output_id,output_version,tile_uri FROM partition_tiles" in self.last_sql and "FOR UPDATE" in self.last_sql:
                return [{"output_id": "tile-own", "output_version": version, "tile_uri": f"{prefix}/own.tif"}]
            if "SELECT output_id,output_version,value_ref_uri FROM partition_indexes" in self.last_sql:
                return [{"output_id": "idx-own", "output_version": version, "value_ref_uri": f"{prefix}/idx-own.tif"}]
            if "SELECT c.relname FROM pg_class" in self.last_sql:
                return [{"relname": name} for name in ("rs_cube_cell_fact", "rs_ingest_job")]
            if "SELECT value_ref_uri FROM rs_cube_cell_fact" in self.last_sql:
                rows = self.rs_cube_rows.get(own_job, [])
                return [{"value_ref_uri": r["value_ref_uri"]} for r in rows]
            if "SELECT u.uri FROM tmp_del_uris_" in self.last_sql:
                # simulate the sibling band still referencing sibling.tif (not in own candidate list anyway)
                return []
            if "GROUP BY space_code,topology_code,grid_level" in self.last_sql:
                return []
            if "FROM partition_grid_cells" in self.last_sql and "SELECT output_id,space_code" in self.last_sql:
                return []
            return []

    cur = Cur()
    repo = OpenGaussDatasetManagementRepository(None, connection_factory=lambda: Conn(cur))
    result = repo.delete_band_grid(dataset_id, band_unit_id, "isea4h", actor="admin")

    # target band's rs_cube_cell_fact rows removed; sibling band sharing output_version untouched
    assert own_job not in cur.rs_cube_rows
    assert sibling_job in cur.rs_cube_rows
    assert result["deleted_ingest_rows_by_table"]["rs_cube_cell_fact"] == 1
    assert result["deleted_ingest_rows"] >= 1
    # every rs_cube_cell_fact delete uses deterministic per-band run_id (never broad cube_version wipe)
    cube_deletes = [p for s, p in cur.calls if s.startswith("DELETE FROM rs_cube_cell_fact")]
    assert cube_deletes == [(list([own_job]),)] or cube_deletes == [( [own_job], )]
    # source/foreign-bucket paths never enter object cleanup list; only own partition URI queued
    assert f"{prefix}/own.tif" in result["object_uris"]
    assert all("datas/" not in uri and "/versions/" in uri for uri in result["object_uris"])
