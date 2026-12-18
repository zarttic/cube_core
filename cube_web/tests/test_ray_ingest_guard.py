import pytest

from cube_web.services.ray_ingest_guard import PreparedIngestScopeChanged, verify_prepared_output


class ScriptedCursor:
    def __init__(self, values):
        self.values = iter(values)
        self.calls = []

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql, params):
        self.calls.append((" ".join(sql.split()), params))

    def fetchone(self):
        return next(self.values)

    def fetchall(self):
        return next(self.values)


def guard(cursor, *, source_scene="s1", bands=("b1", "b2")):
    return verify_prepared_output(
        cursor,
        {"dataset": {"dataset_id": "catalog"}, "output": {"dataset_id": "partition", "output_version": "v1"},
         "scene_assets": [{"asset_id": "a1", "scene_id": source_scene}],
         "indexes": [{"source_asset_id": "a1", "band_unit_id": band} for band in bands]},
        claimed_items=[{"ingest_run_id": "i1", "dataset_id": "catalog", "scene_id": "s1", "output_version": "v1",
                        "band_unit_ids": ["b1", "b2"]}],
        claim_token="claim",
    )


def test_verifies_same_current_version_quality_claim_and_every_band():
    cur = ScriptedCursor([
        ("v1", "q", "warn"), ("completed",), ("warn", True, 0, "rs1"), ("approval",), ("running",),
        ("running", "v1", "catalog", ["b2", "b1"], "claim", "q"), [("b1", "warn"), ("b2", "warn")],
    ])
    guard(cur)
    assert len(cur.calls) == 7
    assert "FOR UPDATE" in cur.calls[0][0] and cur.calls[0][1] == ("partition",)
    assert cur.calls[3][1] == ("partition", "v1", "q", "rs1")
    assert "FOR UPDATE" in cur.calls[6][0] and cur.calls[6][1][-1] == ["b1", "b2"]


@pytest.mark.parametrize(("values", "message"), [
    ([("v2", "q", "pass")], "selection changed"),
    ([("v1", "q", "pass"), ("superseded",)], "no longer completed"),
    ([("v1", "q", "pass"), ("completed",), ("pass", False, 0, "rs")], "incomplete"),
    ([("v1", "q", "warn"), ("completed",), ("warn", True, 0, "rs"), None], "approval"),
    ([("v1", "q", "pass"), ("completed",), ("pass", True, 0, "rs"), ("running",),
      ("running", "v1", "catalog", ["b1", "b2"], "stale", "q")], "stale claim"),
    ([("v1", "q", "pass"), ("completed",), ("pass", True, 0, "rs"), ("running",),
      ("running", "v1", "catalog", ["b1", "b2"], "claim", "q"), [("b1", "pass")]], "band quality"),
])
def test_remote_guard_rejects_stale_output_approval_claim_or_missing_bands(values, message):
    with pytest.raises(PreparedIngestScopeChanged, match=message):
        guard(ScriptedCursor(values))

@pytest.mark.parametrize("scope", [{"source_scene": "another-scene"}, {"bands": ("b1", "unclaimed")}])
def test_actual_compute_snapshot_must_equal_the_claimed_scene_band_cohort(scope):
    cursor = ScriptedCursor([])
    with pytest.raises(PreparedIngestScopeChanged, match="exactly match"):
        guard(cursor, **scope)
    assert cursor.calls == []


def test_guard_against_isolated_postgres_executes_locks_and_rejects_live_band_change():
    import os

    import psycopg

    dsn = os.getenv("CUBE_TEST_DISPATCH_DATABASE_DSN")
    if not dsn:
        pytest.skip("isolated test database is required for real guard SQL")
    tag = "aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"
    with psycopg.connect(dsn) as conn:
        conn.execute(
            """
            CREATE TEMP TABLE partition_datasets(dataset_id text,current_output_version text,current_quality_run_id uuid,quality_status text);
            CREATE TEMP TABLE partition_output_versions(dataset_id text, output_version text,status text);
            CREATE TEMP TABLE partition_quality_runs(dataset_id text,output_version text,quality_run_id uuid,status text,result_complete bool,
                error_count integer,rule_set_version text);
            CREATE TEMP TABLE partition_quality_warn_approvals(dataset_id text,output_version text,quality_run_id uuid,rule_set_version text,
                approval_id uuid);
            CREATE TEMP TABLE ingest_runs(ingest_run_id text,dataset_id text,status text);
            CREATE TEMP TABLE ingest_run_scenes(ingest_run_id text,scene_id text,status text,output_version text,band_unit_ids text[],provenance jsonb);
            CREATE TEMP TABLE partition_data_unit_grid_status(dataset_id text,scene_id text,band_unit_id text,output_version text,
                partition_status text,quality_status text,grid_type text,grid_level integer);
            """
        )
        conn.execute("INSERT INTO partition_datasets VALUES ('partition','v1',%s,'warn')", (tag,))
        conn.execute("INSERT INTO partition_output_versions VALUES ('partition','v1','completed')")
        conn.execute("INSERT INTO partition_quality_runs VALUES ('partition','v1',%s,'warn',true,0,'rules')", (tag,))
        conn.execute("INSERT INTO partition_quality_warn_approvals VALUES ('partition','v1',%s,'rules',%s)", (tag, tag))
        conn.execute("INSERT INTO ingest_runs VALUES ('i1','catalog','running')")
        conn.execute(
            "INSERT INTO ingest_run_scenes VALUES ('i1','s1','running','v1',ARRAY['b1','b2'],jsonb_build_object("
            "'ingest_claim_token','claim','quality_run_id',%s::text))", (tag,),
        )
        conn.execute(
            "INSERT INTO partition_data_unit_grid_status VALUES "
            "('catalog','s1','b1','v1','completed','warn','isea4h',2),"
            "('catalog','s1','b2','v1','completed','warn','isea4h',2)"
        )
        guard(conn)
        conn.execute("UPDATE partition_data_unit_grid_status SET quality_status='fail' WHERE band_unit_id='b2'")
        with pytest.raises(PreparedIngestScopeChanged, match="band quality"):
            guard(conn)
