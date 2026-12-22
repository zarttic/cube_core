"""Direct Runtime, real loopback Postgres and simulated HTTPS/Ray (no network)."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
from psycopg.types.json import Jsonb
from test_partition_dispatch_store import attempts as attempts
from test_partition_dispatch_store import (
    lock_timeout_error_type,
    set_local_lock_timeout,
)
from test_postprocess_claim_guards import _ingest_fixture, _quality_fixture
from test_postprocess_dispatch import POLICY, _receipt

from cube_web.jobs import postprocess_readonly_job as worker
from cube_web.services import postprocess_mailbox, postprocess_raster, quality_worker
from cube_web.services.postprocess_claim_guards import quality_readability_claim
from cube_web.services.postprocess_coordinator import (
    DirectPostprocessCoordinator,
    MinioRayPostprocessTransport,
    PostprocessExecutionError,
)
from cube_web.services.postprocess_dispatch_store import PostprocessDispatchStore
from cube_web.services.postprocess_manifests import readability_manifest
from cube_web.services.postprocess_readability import DirectReadabilityExecutor
from cube_web.services.quality_rules import default_rule_registry, snapshot_rules
from cube_web.services.scene_domain_schema import schema_statements

HOST = "mailbox.example.test"
RAY = "https://ray.example.test"
ROW = {
    "dataset_id": "partition", "output_version": "v1", "source_asset_id": "asset",
    "source_format": "cog", "source_uri": "s3://source/quality/example.tif", "checksum": "a" * 64,
}


class World:
    address = RAY
    lease_target = "this-real-cluster-private-incarnation"

    def __init__(self, attempts, monkeypatch):
        self.db = attempts
        self.objects = {}
        self.options = {}
        self.status = "SUCCEEDED"
        self.calls = []
        self.time = 0.0
        self.fetch_hook = lambda: None
        self.transport = SimpleNamespace(check_session=lambda: None)
        self.lookup_hook = lambda: None

        monkeypatch.setattr(postprocess_mailbox, "HttpsMailbox", lambda caps: SimpleNamespace(
            read_result_for_coordinator=lambda url: self.read(url), read_input=lambda: self.objects[urlsplit(caps.input_url).path],
        ))
        monkeypatch.setattr(worker.SourceIdentity, "from_worker_env", lambda: SimpleNamespace(
            object_key=lambda *_args: "quality/example.tif",
            open_reader=lambda: SimpleNamespace(inspect=lambda *_a, **_k: None, transport_failed=False),
        ))

    def read(self, url):
        self.calls.append("fetch")
        self.fetch_hook()
        return self.objects[urlsplit(url).path]

    def put_object(self, bucket, key, data, length, **_kwargs):
        body = data.read()
        assert len(body) == length
        assert key.startswith("isolated/postprocess-")
        self.calls.append("stage")
        self.objects[f"/{bucket}/{key}"] = body

    def presigned_get_object(self, bucket, key, **_kwargs):
        return f"https://{HOST}/{bucket}/{key}?sig=get"

    def presigned_put_object(self, bucket, key, **_kwargs):
        return f"https://{HOST}/{bucket}/{key}?sig=put"

    def submit_job(self, **options):
        submission_id = options["submission_id"]
        assert submission_id not in self.options
        self.options[submission_id] = options
        env = options["runtime_env"]["env_vars"]
        assert not any(key.startswith(("MINIO", "POSTGRES", "CUBE_WEB_")) for key in env)
        assert options["entrypoint_num_cpus"] == 1 and options["entrypoint_resources"] == {"worker": 1}
        with self.db._connect() as conn:
            assert conn.execute(
                "SELECT submission_started_at IS NOT NULL FROM postprocess_dispatch_reservation WHERE submission_id=%s",
                (submission_id,),
            ).fetchone() == (True,)
        self.calls.append("submit")
        mailbox = SimpleNamespace(
            read_input=lambda: self.objects[urlsplit(env["CUBE_POSTPROCESS_INPUT_URL"]).path],
            write_result=lambda body: self.objects.update({urlsplit(env["CUBE_POSTPROCESS_RESULT_URL"]).path: body}),
        )
        worker.run(
            mailbox, kind=env["CUBE_POSTPROCESS_KIND"], identity=env["CUBE_POSTPROCESS_IDENTITY"],
            submission_id=submission_id, digest=env["CUBE_POSTPROCESS_MANIFEST_SHA256"],
        )
        if self.status is None:
            raise TimeoutError("mock lost accept response")
        return submission_id

    def lookup(self, lease):
        self.calls.append("lookup")
        self.lookup_hook()
        if self.status is None:
            return None
        status = _receipt(lease, self.status)
        return type(status)(lease.target_fingerprint, status.payload)

    def stop(self, _lease):
        self.calls.append("stop")
        return True

    def wait(self, duration):
        self.time += duration
        # Advance only the test's due-row clock while preserving lease/item
        # times in PostgreSQL. No sleeps or off-host calls are involved.
        with self.db._connect() as conn:
            conn.execute("UPDATE postprocess_dispatch_reservation SET next_check_at=clock_timestamp() WHERE released_at IS NULL")

    def coordinator(self, *, timeout=15):
        return DirectPostprocessCoordinator(
            PostprocessDispatchStore(self.db), self, MinioRayPostprocessTransport(self, HOST, "mailbox", "isolated", self.lease_target, 900, self),
            policy=POLICY, max_active=3, lease_seconds=90, recheck_seconds=1, timeout_seconds=timeout,
            wait=self.wait, clock=lambda: self.time,
        )


def _quality_job(attempts):
    lease = _quality_fixture(attempts)
    snap = next(rule for rule in snapshot_rules(default_rule_registry(), data_type="optical", product_type=None)
                if rule.code == "asset_readability")
    with attempts._connect() as conn:
        for sql in schema_statements():
            conn.execute(sql)
        conn.execute("UPDATE partition_quality_runs SET rule_snapshot=%s WHERE quality_run_id=%s",
                     (Jsonb([snap.model_dump()]), lease.quality_run_id))
    return lease, snap.implementation_version


def _quality_work(lease, version):
    claim = quality_readability_claim(
        lease, dataset_id="partition", output_version="v1", rule_version=version, requested_by="alice", data_type="optical",
    )
    manifest = readability_manifest(
        identity=claim.key.digest(), run_id=str(lease.quality_run_id), dataset_id="partition", output_version="v1",
        rule_version=version, data_type="optical", ordinal=0, scoped_rows=[ROW],
    )
    return manifest, claim


def test_opted_in_quality_persists_only_after_direct_job_and_exact_receipt(attempts, monkeypatch):
    lease, _ = _quality_job(attempts)
    world = World(attempts, monkeypatch)
    monkeypatch.setattr(quality_worker, "require_open_gauss_domain_store", lambda: SimpleNamespace(transaction=attempts._connect))
    monkeypatch.setattr(quality_worker, "_readability_rows", lambda *_args, **_kw: (ROW, dict(ROW, source_asset_id="asset2")))
    monkeypatch.setattr(quality_worker, "auto_ingest_after_quality_enabled", lambda: False)
    execute = DirectReadabilityExecutor(world.coordinator(), source_bucket="source", source_prefix="quality", parallelism=2, shard_rows=1)
    quality_worker.execute_quality_run(lease, readability_executor=execute)
    with attempts._connect() as conn:
        assert conn.execute("SELECT status,result_complete FROM partition_quality_runs").fetchone() == ("pass", True)
        assert conn.execute("SELECT rule_code,status FROM partition_quality_results").fetchall() == [("asset_readability", "pass")]
    assert world.calls.count("fetch") == world.calls.count("stage") == world.calls.count("submit") == 2


def test_unconfirmed_post_and_stop_ack_retain_quota_no_fetch_or_replay(attempts, monkeypatch):
    lease, version = _quality_job(attempts)
    world = World(attempts, monkeypatch)
    world.status = None
    coordinator = world.coordinator(timeout=1)
    manifest, claim = _quality_work(lease, version)
    with pytest.raises(PostprocessExecutionError, match="terminal evidence"):
        coordinator.execute(manifest, claim, alive=lambda: True, deadline=coordinator.deadline())
    assert world.calls.count("submit") == 1 and "fetch" not in world.calls
    with attempts._connect() as conn:
        assert conn.execute(
            "SELECT released_at, cancel_requested_at IS NOT NULL FROM postprocess_dispatch_reservation",
        ).fetchone() == (None, True)
    world.status = "RUNNING"
    world.wait(0)
    coordinator.reconcile_abandoned()
    assert "stop" in world.calls
    with attempts._connect() as conn:
        assert conn.execute("SELECT released_at FROM postprocess_dispatch_reservation").fetchone() == (None,)
    world.status = "STOPPED"
    world.wait(0)
    coordinator.reconcile_abandoned()
    with attempts._connect() as conn:
        assert conn.execute("SELECT terminal_reason FROM postprocess_dispatch_reservation").fetchone() == ("STOPPED",)


def test_late_claim_replacement_prevents_result_download(attempts, monkeypatch):
    lease, version = _quality_job(attempts)
    world = World(attempts, monkeypatch)
    manifest, claim = _quality_work(lease, version)

    def revoke_after_success():
        if world.calls.count("lookup") == 2:
            with attempts._connect() as conn:
                conn.execute("UPDATE partition_quality_runs SET attempt_count=2")

    world.lookup_hook = revoke_after_success
    coordinator = world.coordinator()
    with pytest.raises(PostprocessExecutionError, match="authorized for download"):
        coordinator.execute(manifest, claim, alive=lambda: True, deadline=coordinator.deadline())
    assert "fetch" not in world.calls


def test_ingest_direct_preparation_is_off_connection_and_fenced_at_actual_use(attempts, monkeypatch):
    quality_id = _ingest_fixture(attempts)
    with attempts._connect() as conn:
        conn.execute(
            """
            INSERT INTO partition_quality_warn_approvals
              (approval_id,dataset_id,output_version,quality_run_id,rule_set_version,approved_by,approved_at,reason)
            VALUES (%s,'partition','v1',%s,'rules','approver',now(),'approved for test')
            """,
            (uuid4(), quality_id),
        )
    snapshot = {
        "dataset": {"dataset_id": "catalog", "data_type": "optical"},
        "output": {"dataset_id": "partition", "output_version": "v1", "status": "completed", "partition_method": "logical"},
        "scene_assets": [{"asset_id": "asset1", "scene_id": "s1", "acquisition_time": datetime(2026, 1, 1, tzinfo=UTC)}],
        "indexes": [{
            "dataset_id": "partition", "output_version": "v1", "source_asset_id": "asset1", "band_code": "B1", "band_unit_id": "b1",
            "grid_type": "geohash", "grid_level": 3, "space_code": "cell", "time_bucket": "20260101",
            "st_code": "cell-20260101", "cog_uri": "s3://source/input.tif", "value_ref_uri": "s3://source/input.tif#window=0,0,5,5",
            "cell_bbox": [0, 0, 1, 1], "cell_geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]},
        }],
    }
    connections = 0

    @contextmanager
    def connection():
        nonlocal connections
        connections += 1
        try:
            with attempts._connect() as conn:
                yield conn
        finally:
            connections -= 1

    world = World(attempts, monkeypatch)

    def check_no_connection():
        assert connections == 0

    world.fetch_hook = check_no_connection
    world.lookup_hook = check_no_connection
    monkeypatch.setattr(postprocess_raster, "_load_snapshot", lambda *_args: snapshot)
    direct = postprocess_raster.DirectRasterExecutor(world.coordinator())
    item = {"dataset_id": "catalog", "output_version": "v1", "ingest_run_id": "i1",
            "scene_id": "s1", "band_unit_ids": ["b1"], "requested_by": "bob"}
    prepared = direct(
        SimpleNamespace(pool=SimpleNamespace(connection=connection)), item, claim_token="test-claim", dataset_id="catalog",
        output_dataset_id="partition", output_version="v1", ingest_job_id="ingest-1", scene_ids=("s1",), band_unit_ids=("b1",),
    )
    args = {"dataset_id": "catalog", "output_dataset_id": "partition", "output_version": "v1", "job_id": "ingest-1",
            "scene_ids": ("s1",), "entity": False}
    assert len(prepared.read_prepared(snapshot, **args).cube) == 1
    with attempts._connect() as conn:
        prepared.verify_at_write(conn, snapshot)
    with attempts._connect() as conn:
        conn.execute("UPDATE ingest_run_scenes SET status='cancelled' WHERE ingest_run_id='i1'")
    with attempts._connect() as conn, pytest.raises(PostprocessExecutionError, match="claim before write"):
        prepared.verify_at_write(conn, snapshot)
    snapshot["indexes"][0]["cell_bbox"] = [0, 0, 2, 2]
    with pytest.raises(PostprocessExecutionError, match="inputs changed"):
        prepared.read_prepared(snapshot, **args)


def test_bad_protected_session_never_grants_a_post_permit(attempts, monkeypatch):
    lease, version = _quality_job(attempts)
    world = World(attempts, monkeypatch)
    manifest, claim = _quality_work(lease, version)

    def changed_session():
        raise RuntimeError("mock auth/session disagreement")

    world.transport.check_session = changed_session
    coordinator = world.coordinator()
    with pytest.raises(RuntimeError, match="auth/session"):
        coordinator.execute(manifest, claim, alive=lambda: True, deadline=coordinator.deadline())
    assert "submit" not in world.calls
    with attempts._connect() as conn:
        assert conn.execute(
            "SELECT submission_started_at, terminal_reason FROM postprocess_dispatch_reservation"
        ).fetchone() == (None, "UNSUBMITTED")


def _catalog_raster_fixture(attempts):
    _ingest_fixture(attempts)
    with attempts._connect() as conn:
        conn.execute(
            """
            UPDATE scenes SET acquisition_time='2026-01-01T00:00:00Z' WHERE scene_id='s1';
            INSERT INTO scene_assets (scene_id,asset_id,source_uri)
                VALUES ('s1','asset1','s3://source/quality/input.tif');
            INSERT INTO scene_bands (scene_id,asset_id,band_code,band_unit_id) VALUES ('s1','asset1','B1','b1');
            INSERT INTO partition_dataset_assets (dataset_id,source_asset_id,cog_uri,source_uri)
                VALUES ('partition','asset1','s3://source/quality/input.tif','s3://source/quality/input.tif');
            INSERT INTO partition_dataset_bands (dataset_id,source_asset_id,band_code)
                VALUES ('partition','asset1','B1');
            INSERT INTO partition_grid_cells (output_id,dataset_id,output_version,grid_type,grid_level,grid_level_name,
                space_code,bbox,geometry) VALUES ('cell','partition','v1','isea4h',2,'2','cell','[0,0,1,1]',
                '{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,0.5],[1,1],[0,1],[0,0.5],[0,0]]]}');
            INSERT INTO partition_indexes (output_id,dataset_id,output_version,source_asset_id,band_code,
                time_bucket,grid_type,grid_level,grid_level_name,space_code,st_code,value_ref_uri) VALUES (
                'index1','partition','v1','asset1','B1','20260101','isea4h',2,'2','cell','cell-2026',
                's3://source/quality/input.tif#window=0,0,5,5');
            """,
        )


def test_final_raster_snapshot_locks_same_version_asset_index_and_new_index_fk(attempts):
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    _catalog_raster_fixture(attempts)
    with attempts._connect() as writer:
        locked = _load_snapshot(writer, "catalog", "partition", "v1", ("s1",), ("b1",), lock_for_remote_write=True)
        assert locked["indexes"][0]["band_unit_id"] == "b1"
        for statement in (
            "UPDATE partition_dataset_assets SET cog_uri='s3://source/new.tif' WHERE source_asset_id='asset1'",
            "UPDATE partition_indexes SET value_ref_uri='s3://source/new.tif' WHERE output_id='index1'",
            """
            INSERT INTO partition_indexes (output_id,dataset_id,output_version,source_asset_id,band_code,
                time_bucket,grid_type,grid_level,grid_level_name,space_code,st_code,value_ref_uri)
            SELECT 'index2',dataset_id,output_version,source_asset_id,band_code,time_bucket,grid_type,grid_level,
                grid_level_name,space_code,'another-time','s3://source/new.tif' FROM partition_indexes WHERE output_id='index1'
            """,
        ):
            with pytest.raises(lock_timeout_error_type(attempts.dsn)), attempts._connect() as racing:
                set_local_lock_timeout(racing, 100)
                racing.execute(statement)


def test_carbon_snapshot_locks_unreferenced_output_tiles_without_materializing_them(attempts):
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    _catalog_raster_fixture(attempts)
    with attempts._connect() as conn:
        conn.execute("UPDATE datasets SET data_type='carbon' WHERE dataset_id='catalog'")
        conn.execute(
            """
            INSERT INTO partition_tiles (output_id,dataset_id,output_version,source_asset_id,band_code,
                grid_type,grid_level,grid_level_name,space_code,topology_code,time_bucket,tile_uri,tile_kind,
                width,height,status)
            VALUES ('tile-unused','partition','v1','asset1','B1','isea4h',2,'2','cell',NULL,'20260101',
                's3://unused-test/tile.tif','logical_reference',5,5,'ready')
            """
        )
    with attempts._connect() as writer:
        locked = _load_snapshot(writer, "catalog", "partition", "v1", ("s1",), ("b1",), lock_for_remote_write=True)
        assert locked["indexes"][0]["tile_output_id"] is None
        assert locked["indexes"][0]["width"] is None and locked["indexes"][0]["tile_checksum"] is None
        with pytest.raises(lock_timeout_error_type(attempts.dsn)), attempts._connect() as racing:
            set_local_lock_timeout(racing, 100)
            racing.execute("UPDATE partition_tiles SET width=6 WHERE output_id='tile-unused'")


def test_carbon_snapshot_rejects_index_without_real_grid_cell(attempts):
    from cube_split.ingest.managed_output_ingest import _load_snapshot

    _catalog_raster_fixture(attempts)
    with attempts._connect() as conn:
        conn.execute("UPDATE datasets SET data_type='carbon' WHERE dataset_id='catalog'")
        conn.execute("DELETE FROM partition_grid_cells WHERE output_id='cell'")
    with attempts._connect() as writer, pytest.raises(RuntimeError, match="has no grid cell"):
        _load_snapshot(writer, "catalog", "partition", "v1", ("s1",), ("b1",))


def test_changed_same_version_inputs_during_schema_commit_cannot_reach_raster_writes(attempts, monkeypatch):
    from cube_split.ingest import managed_output_ingest as managed

    _catalog_raster_fixture(attempts)
    monkeypatch.setattr(managed, "_verify_minio_objects", lambda _snapshot: None)

    def ensure_and_race(conn):
        conn.commit()  # The real schema helper commits here.
        with attempts._connect() as racing:
            racing.execute("UPDATE partition_dataset_assets SET cog_uri='s3://source/changed.tif' WHERE source_asset_id='asset1'")

    monkeypatch.setattr(managed, "ensure_tables_postgres", ensure_and_race)
    monkeypatch.setattr(managed, "_upsert_job_status_postgres", lambda *_args, **_kw: pytest.fail("stale result wrote a status"))
    with attempts._connect() as writer, pytest.raises(RuntimeError, match="changed before authoritative write"):
        managed.ingest_managed_output(
            writer, dataset_id="catalog", output_dataset_id="partition", output_version="v1", ingest_job_id="job-1",
            scene_ids=("s1",), band_unit_ids=("b1",),
            before_commit=lambda _conn: pytest.fail("stale result reached publication"),
            raster_preparer=lambda snapshot, **_kwargs: managed.prepare_managed_raster_rows(snapshot, "v1", "job-1", entity=False),
            verify_prepared_output=lambda *_args: None,
        )
