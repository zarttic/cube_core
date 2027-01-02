from __future__ import annotations

import csv
import io
import os
import socket
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest


# ---------------------------------------------------------------------------
# CODE-1: CUBE_SOURCE_CACHE_DIR & GDAL_CACHEMAX
# ---------------------------------------------------------------------------


def test_quality_object_reader_respects_source_cache_dir_env(monkeypatch, tmp_path) -> None:
    from cube_split import runtime_config
    from cube_web.services.quality_object_reader import QualityObjectReader

    custom = str(tmp_path / "custom-cache")
    monkeypatch.setattr(runtime_config, "env_text", lambda name, default=None: custom if name == "CUBE_SOURCE_CACHE_DIR" else default)
    reader = QualityObjectReader()
    assert reader._resolve_options["source_cache_dir"] == os.path.join(custom, "quality")

    explicit = str(tmp_path / "explicit")
    explicit_reader = QualityObjectReader(source_cache_dir=explicit)
    assert explicit_reader._resolve_options["source_cache_dir"] == explicit

    monkeypatch.setattr(runtime_config, "env_text", lambda _name, default=None: default)
    default_reader = QualityObjectReader()
    assert default_reader._resolve_options["source_cache_dir"] == "/tmp/cube_split_source_cache/quality"


def test_quality_object_reader_sets_gdal_cachemax(monkeypatch, tmp_path) -> None:
    from cube_web.services import quality_object_reader as mod

    monkeypatch.delenv("GDAL_CACHEMAX", raising=False)

    class _DummyDataset:
        width = 1
        height = 1
        count = 1
        crs = None

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    monkeypatch.setattr(mod.rasterio, "open", lambda _path: _DummyDataset())
    result = mod.QualityObjectReader._inspect_raster(tmp_path / "dummy.tif", sample_pixels=False)
    assert result.crs is None
    assert os.environ.get("GDAL_CACHEMAX") == "128"


def test_scene_service_preview_uses_source_cache_dir_env(monkeypatch, tmp_path) -> None:
    from cube_web.services import scene_service as mod

    seen_options: list[dict] = []
    monkeypatch.setenv("CUBE_SOURCE_CACHE_DIR", str(tmp_path / "shared-cache"))
    monkeypatch.setattr(
        mod,
        "resolve_asset_source_path",
        lambda _uri, opts: (seen_options.append(dict(opts)), str(tmp_path / "file.nc"))[1],
    )
    monkeypatch.setattr(mod, "load_observations_from_file", lambda *_a, **_kw: [])

    class _FakeRepo:
        def get_load_batch(self, batch_id):
            return {"load_batch_id": batch_id, "data_type": "carbon", "status": "completed"}

        def list_carbon_preview_sources(self, _batch_ids, _scene_ids):
            return [
                {
                    "scene_id": "s1",
                    "load_batch_id": "b1",
                    "source_uri": "s3://cube/a.nc",
                    "product_type": "xco2",
                }
            ]

    svc = mod.SceneDomainService(_FakeRepo(), SimpleNamespace())
    req = mod.CarbonFootprintPreviewRequest(source_batch_ids=["b1"], scene_ids=["s1"], limit=10)
    svc.preview_carbon_footprints(req)
    assert seen_options
    assert seen_options[0]["source_cache_dir"] == str(tmp_path / "shared-cache" / "preview")


# ---------------------------------------------------------------------------
# CODE-2: Cached ray.remote + max_calls
# ---------------------------------------------------------------------------


def test_cached_remote_reuses_and_falls_back_on_type_error(monkeypatch) -> None:
    from cube_web.services import partition_dataset_runner as mod

    mod._REMOTE_CACHE.clear()
    monkeypatch.setenv("CUBE_RAY_WORKER_MAX_CALLS", "50")

    calls_with_kwargs: list[tuple[dict, object]] = []

    class _KwargsRay:
        def remote(self, *args, **kwargs):
            if args and not kwargs:
                return ("direct", args[0])

            def _decorator(fn):
                calls_with_kwargs.append((dict(kwargs), fn))
                return ("wrapped", kwargs.get("max_calls"), fn)

            return _decorator

    def _fn(x):
        return x

    ray1 = _KwargsRay()
    r1 = mod._cached_remote(ray1, _fn)
    r2 = mod._cached_remote(ray1, _fn)
    assert r1 is r2
    assert r1 == ("wrapped", 50, _fn)
    assert len(calls_with_kwargs) == 1

    # max_calls=0 disables max_calls wrapper
    r0 = mod._cached_remote(ray1, _fn, max_calls=0)
    assert r0 == ("direct", _fn)

    # Fake ray.remote that does not accept max_calls falls back cleanly
    legacy_calls: list[object] = []

    class _LegacyRay:
        def remote(self, fn):
            legacy_calls.append(fn)
            return ("legacy", fn)

    ray2 = _LegacyRay()
    rl1 = mod._cached_remote(ray2, _fn)
    rl2 = mod._cached_remote(ray2, _fn)
    assert rl1 is rl2
    assert rl1 == ("legacy", _fn)
    assert len(legacy_calls) == 1


# ---------------------------------------------------------------------------
# CODE-3: _PostgresPool hygiene & close_all
# ---------------------------------------------------------------------------


class _PingableConn:
    def __init__(self, *, fail_ping: bool = False):
        self.closed = False
        self.pings = 0
        self.rollbacks = 0
        self.fail_ping = fail_ping

    def cursor(self):
        conn = self

        class _Cur:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql):
                assert sql == "SELECT 1"
                conn.pings += 1
                if conn.fail_ping:
                    raise ConnectionError("dead socket")

            def fetchone(self):
                return (1,)

        return _Cur()

    def commit(self):
        pass

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


def test_db_pool_conditional_ping_max_idle_max_lifetime_and_close_all(monkeypatch) -> None:
    from cube_web.services import db_pool as mod

    now = [1000.0]
    monkeypatch.setattr(mod.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(mod._PostgresPool, "_pools", {})
    monkeypatch.setenv("CUBE_WEB_PG_POOL_MAX_LIFETIME_SECONDS", "1800")
    monkeypatch.setenv("CUBE_WEB_PG_POOL_MAX_IDLE_SECONDS", "300")
    monkeypatch.setenv("CUBE_WEB_PG_POOL_PING_IDLE_SECONDS", "30")

    created: list[_PingableConn] = []

    def _factory(_self):
        c = _PingableConn()
        created.append(c)
        return c

    monkeypatch.setattr(mod._PostgresPool, "_new_conn", _factory)
    pool = mod._PostgresPool.for_dsn("dsn-stab", min_size=0, max_size=2)

    # Hot checkout (<30s idle): ZERO pings
    with pool.connection() as c1:
        assert c1 is created[0]
    now[0] += 10.0
    with pool.connection() as c2:
        assert c2 is created[0]
    assert created[0].pings == 0

    # Warm checkout (>=30s idle, <300s idle): exactly 1 ping
    now[0] += 35.0
    with pool.connection() as c3:
        assert c3 is created[0]
    assert created[0].pings == 1

    # Failed ping discards connection and opens a fresh one
    created[0].fail_ping = True
    now[0] += 40.0
    with pool.connection() as c4:
        assert c4 is created[1]
    assert created[0].closed is True

    # Max idle discards connection without reusing it
    now[0] += 350.0
    with pool.connection() as c5:
        assert c5 is created[2]
    assert created[1].closed is True

    # Max lifetime discards on release
    c5 = pool._acquire()
    now[0] += 1900.0
    pool._release(c5)
    assert c5.closed is True

    # close_all closes idle pooled connections and clears registry
    c_idle = pool._acquire()
    pool._release(c_idle)
    assert not c_idle.closed
    mod._PostgresPool.close_all()
    assert c_idle.closed is True
    assert mod._PostgresPool._pools == {}


# ---------------------------------------------------------------------------
# CODE-4: PartitionTaskStore pruning, Ray status cache bound, MinIO cache
# ---------------------------------------------------------------------------


def test_partition_task_store_prunes_terminal_and_clears_callbacks() -> None:
    from cube_web.services.partition_service import PartitionTaskStore

    store = PartitionTaskStore(max_workers=1, history_limit=5)
    blocker = threading.Event()
    started = threading.Event()
    active = store.submit(
        data_type="optical",
        operation="active",
        runner=lambda: (started.set(), blocker.wait(timeout=5), {"ok": True})[-1],
        cancellation_check=lambda: False,
    )
    assert started.wait(timeout=5)

    try:
        for i in range(12):
            t = store.submit(
                data_type="optical",
                operation=f"queued-{i}",
                runner=lambda: {"ok": True},
                cancellation_check=lambda: False,
            )
            store.cancel(t.task_id)
            assert t.task_id not in store._cancellation_checks
            assert t.task_id not in store._allow_running_cancel

        # Non-terminal active task must remain untouched; terminal tasks capped at 5
        assert store.get(active.task_id) is not None
        terminal_count = sum(
            1 for task in store._tasks.values() if task.status in {"completed", "succeeded", "failed", "cancelled"}
        )
        assert terminal_count == 5
    finally:
        blocker.set()
        store.shutdown(wait=True)
        # Double shutdown is safe/idempotent
        store.shutdown(wait=True)


def test_ray_status_cache_is_bounded(monkeypatch) -> None:
    from cube_web.services import ray_job_submitter as mod

    mod._STATUS_CACHE.clear()
    now = [100.0]
    monkeypatch.setattr(mod.time, "monotonic", lambda: now[0])

    for i in range(mod._STATUS_CACHE_MAX_SIZE + 50):
        mod._cache_status("http://ray:8265", f"job-{i}", "RUNNING")

    assert len(mod._STATUS_CACHE) == mod._STATUS_CACHE_MAX_SIZE
    assert mod._cached_status("http://ray:8265", "job-0") is None
    assert mod._cached_status("http://ray:8265", f"job-{mod._STATUS_CACHE_MAX_SIZE + 49}") == "RUNNING"

    # Expired entries evicted cleanly
    now[0] += mod.JOB_STATUS_CACHE_SECONDS + 1.0
    mod._cache_status("http://ray:8265", "fresh-job", "SUCCEEDED")
    assert len(mod._STATUS_CACHE) == 1
    assert mod._cached_status("http://ray:8265", "fresh-job") == "SUCCEEDED"
    mod._STATUS_CACHE.clear()


def test_minio_client_cache_and_monkeypatch_isolation() -> None:
    from cube_web.services.minio_client import clear_minio_client_cache, get_minio_client

    clear_minio_client_cache()
    created_a: list[tuple] = []
    created_b: list[tuple] = []

    class _FakeMinioA:
        def __init__(self, endpoint, access_key, secret_key, secure):
            created_a.append((endpoint, access_key, secret_key, secure))

    class _FakeMinioB:
        def __init__(self, endpoint, access_key, secret_key, secure):
            created_b.append((endpoint, access_key, secret_key, secure))

    a1 = get_minio_client("minio:9000", "ak", "sk", False, minio_cls=_FakeMinioA)
    a2 = get_minio_client("minio:9000", "ak", "sk", False, minio_cls=_FakeMinioA)
    a_secure = get_minio_client("minio:9000", "ak", "sk", True, minio_cls=_FakeMinioA)
    b1 = get_minio_client("minio:9000", "ak", "sk", False, minio_cls=_FakeMinioB)

    assert a1 is a2
    assert a1 is not a_secure
    assert a1 is not b1
    assert len(created_a) == 2
    assert len(created_b) == 1
    clear_minio_client_cache()


# ---------------------------------------------------------------------------
# CODE-5: PersistentDriverServer concurrency cap & health _check_ray lock
# ---------------------------------------------------------------------------


def test_persistent_driver_server_rejects_when_saturated() -> None:
    from cube_web.jobs.persistent_driver_server import PersistentDriverHandler, PersistentDriverServer

    server = PersistentDriverServer(("127.0.0.1", 0), PersistentDriverHandler, token="tok", max_concurrency=1)
    try:
        assert server._concurrency_sem.acquire(blocking=False)
        client_sock, server_sock = socket.socketpair()
        try:
            server.process_request(server_sock, ("127.0.0.1", 12345))
            client_sock.settimeout(2.0)
            response = client_sock.recv(1024)
            assert b"503 Service Unavailable" in response
        finally:
            client_sock.close()
            server._concurrency_sem.release()
    finally:
        server.server_close()


# ---------------------------------------------------------------------------
# CODE-6: Streaming quality CSV export equivalence (5,000+ error rows)
# ---------------------------------------------------------------------------


def test_stream_quality_export_csv_streams_5000_errors_byte_identical(monkeypatch) -> None:
    from cube_web.services import quality_export as mod
    from cube_web.services.quality_contracts import QualityError, QualityResult, QualityRun

    run_id = uuid4()
    now = datetime(2026, 7, 15, 1, 2, 3, tzinfo=UTC)
    run = QualityRun(
        quality_run_id=run_id,
        dataset_id="ds-1",
        dataset_code="DS_1",
        dataset_title="Dataset 1",
        batch_id="batch-1",
        batch_name="Batch 1",
        data_type="optical",
        product_type=None,
        partition_status="completed",
        output_version="v1",
        quality_sequence=1,
        trigger_event_id=None,
        trigger="manual",
        requested_by="tester",
        rule_set_version="2026.07.14-v1",
        rule_snapshot=(),
        status="fail",
        results_complete=True,
        error_count=5000,
        warning_count=0,
        execution_error=None,
        started_at=now,
        completed_at=now,
        created_at=now,
        is_current=True,
    )
    results = (
        QualityResult(
            quality_run_id=run_id,
            rule_code="index_schema",
            status="pass",
            finding_count=0,
            error_count=0,
            warning_count=0,
            metrics={},
            execution_error=None,
            started_at=now,
            completed_at=now,
        ),
        QualityResult(
            quality_run_id=run_id,
            rule_code="bounds",
            status="fail",
            finding_count=5000,
            error_count=5000,
            warning_count=0,
            metrics={},
            execution_error=None,
            started_at=now,
            completed_at=now,
        ),
    )
    errors = [
        QualityError(
            quality_error_id=uuid4(),
            quality_run_id=run_id,
            rule_code="bounds",
            source_asset_id="asset-1",
            band_code="B1",
            band_name="Blue",
            scene_id="scene-1",
            scene_name="scene-one",
            tile_id=f"t-{i}",
            index_id=None,
            output_id=None,
            row_number=i,
            field="bbox",
            error_code="outside_extent",
            message=f"err-{i}",
            context={},
            created_at=now,
        )
        for i in range(5000)
    ]
    scene_bands = (
        {
            "scene_id": "scene-1",
            "scene_name": "scene-one",
            "source_asset_id": "asset-1",
            "band_unit_id": "bu-1",
            "band_code": "B1",
            "band_name": "Blue",
        },
    )
    iter_calls: list[tuple[bool, str | None]] = []
    in_metadata_tx = [False]

    class _FakeCur:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=()):
            assert "GROUP BY rule_code" in sql

        def fetchall(self):
            return [{"rule_code": "bounds", "cnt": 5000}]

    class _FakeTx:
        def cursor(self, row_factory=None):
            return _FakeCur()

    tx_depth = [0]

    class _FakeStore:
        @contextmanager
        def transaction(self):
            tx_depth[0] += 1
            try:
                yield _FakeTx()
            finally:
                tx_depth[0] -= 1

    monkeypatch.setattr(mod, "require_open_gauss_domain_store", lambda: _FakeStore())
    monkeypatch.setattr(mod, "get_quality_run", lambda _tx, quality_run_id: run)
    monkeypatch.setattr(mod, "iter_quality_results", lambda _tx, quality_run_id: iter(results))
    monkeypatch.setattr(mod, "list_quality_scene_bands", lambda _tx, **_kw: list(scene_bands))
    monkeypatch.setattr(mod, "get_quality_output_summary", lambda _tx, **_kw: {"grid_cell_count": 10})

    def _fake_iter_errors(_tx, *, quality_run_id, filters):
        iter_calls.append((in_metadata_tx[0], filters.rule_code))
        return (e for e in errors if filters.rule_code is None or e.rule_code == filters.rule_code)

    monkeypatch.setattr(mod, "iter_quality_errors", _fake_iter_errors)

    in_metadata_tx[0] = True
    chunks, total, filename, media_type = mod.stream_quality_export(run_id, "csv")
    in_metadata_tx[0] = False

    # Metadata call MUST NOT scan errors before streaming begins!
    assert iter_calls == []
    assert total == 5002  # 1 summary + 1 success + 5000 failed
    assert media_type == "text/csv; charset=utf-8"
    assert filename.endswith(".csv")

    streamed_bytes = b"".join(chunks)
    assert iter_calls == [(False, "bounds")]

    # Byte-for-byte identical to the reference _quality_compact_csv_rows output
    ref_summary, ref_success, ref_failed = mod._quality_compact_csv_rows(
        run, results, errors, scene_bands, output_summary={"grid_cell_count": 10}
    )
    ref_bytes = b"".join(mod.rows_to_csv_chunks(ref_success, ref_failed, summary_rows=ref_summary))
    assert streamed_bytes == ref_bytes

    reader = csv.DictReader(io.StringIO(streamed_bytes.decode("utf-8-sig")))
    assert tuple(reader.fieldnames or ()) == mod.QUALITY_CSV_COLUMNS
    assert len(mod.QUALITY_CSV_COLUMNS) == 27
    rows = list(reader)
    assert len(rows) == 5002
