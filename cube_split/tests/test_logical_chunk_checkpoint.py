"""Checkpoint recovery, write fencing and planned chunk identity tests."""

from __future__ import annotations

import io
import sys
from types import SimpleNamespace

import pytest

from urllib3._collections import HTTPHeaderDict

import cube_split.jobs.ray_logical_chunk_job as chunk_job
from cube_split.jobs.logical_chunk_checkpoint import (
    LogicalChunkWriteFenceError,
    assert_chunk_write_allowed,
    build_checkpoint_record,
    checkpoint_object_metadata,
    recover_existing_chunk,
)
from cube_split.jobs.logical_chunk_codec import (
    compress_logical_chunk,
    decode_logical_chunk_rows,
    logical_chunk_id,
    logical_chunk_id_for_value,
    serialize_logical_chunk_rows,
)


def _task_value(name: str, *, output_version: str = "version-a", shard_id: str = "asset-a:0") -> dict:
    return {
        "name": name,
        "dataset": {
            "dataset_id": "dataset-a",
            "bands": [
                {"source_asset_id": "asset-a", "band_code": "B01", "attributes": {"band_unit_id": "unit-1"}},
                {"source_asset_id": "asset-a", "band_code": "B02", "attributes": {"band_unit_id": "unit-2"}},
            ],
        },
        "asset": {
            "source_asset_id": "asset-a",
            "bbox": [114.0, 33.0, 114.2, 33.2],
            "time_start": "2020-07-01T00:00:00Z",
            "cog_uri": "s3://cube/cube/source/asset-a.tif",
        },
        "output_version": output_version,
        "grid_type": "geohash",
        "requested_grid_level": 4,
        "cover_mode": "intersect",
        "time_granularity": "day",
        "shard_id": shard_id,
        "shards": [[114.0, 33.0, 114.2, 33.2]],
    }


class _FakeObjectRef:
    def __init__(self, value):
        self.value = value


class _FakeRemote:
    def __init__(self, func, reverse=False):
        self._func = func
        self._reverse = reverse

    def options(self, **kwargs):
        return self

    def remote(self, value):
        return _FakeObjectRef(self._func(value))


class _FakeSchedulerRay:
    def __init__(self, func, reverse=False):
        self._func = func
        self._reverse = reverse
        self.cancelled = []

    def is_initialized(self):
        return True

    def remote(self, func):
        return _FakeRemote(func, reverse=self._reverse)

    def wait(self, pending, num_returns=1, timeout=1.0):
        if self._reverse:
            ready = pending[-num_returns:]
            remaining = pending[:-num_returns]
        else:
            ready = pending[:num_returns]
            remaining = pending[num_returns:]
        return ready, remaining

    def get(self, ref):
        return ref.value

    def cancel(self, ref, *, force):
        self.cancelled.append((ref, force))


def _driver_payload() -> dict:
    return {
        "dataset": {"dataset_id": "dataset-a"},
        "task_id": "task-a",
        "output_version": "version-a",
        "grid_type": "geohash",
        "requested_grid_level": 4,
        "ray_address": "auto",
    }


def test_driver_publishes_planned_chunk_ids_in_receipt_order(monkeypatch):
    values = [_task_value("a"), _task_value("b", shard_id="asset-a:1")]
    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_MAX_RETRIES", "0")
    monkeypatch.setitem(sys.modules, "ray", _FakeSchedulerRay(
        lambda value: {"chunk_id": logical_chunk_id_for_value(value), "timing": {}},
        reverse=True,
    ))
    monkeypatch.setattr(chunk_job, "_logical_task_values", lambda payload: iter(values))
    monkeypatch.setattr(chunk_job, "_plan_logical_chunk", lambda value: {
        "chunk_id": logical_chunk_id_for_value(value), "timing": {},
    })

    outcomes = chunk_job.run_logical_chunk_jobs([_driver_payload()], runtime_env=None)

    planned = [logical_chunk_id_for_value(value) for value in values]
    result = outcomes[0]["result"]
    assert result["planned_chunk_ids"] == planned
    assert [chunk["chunk_id"] for chunk in result["chunks"]] == planned
    assert len(result["planned_chunk_ids"]) == len(result["chunks"])


@pytest.mark.parametrize(
    ("worker_ids", "match"),
    [
        ({"a": "planned-b"}, "mismatch"),
        ({"a": "planned-a", "b": "planned-a"}, "duplicate"),
        ({"a": None}, "missing"),
    ],
)
def test_driver_rejects_missing_duplicate_and_mismatched_receipts(monkeypatch, worker_ids, match):
    values = [_task_value("a"), _task_value("b", shard_id="asset-a:1")]
    planned_a = logical_chunk_id_for_value(values[0])
    planned_b = logical_chunk_id_for_value(values[1])
    ids = {
        "planned-a": planned_a,
        "planned-b": planned_b,
        "a": planned_a,
        "b": planned_b,
    }
    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_MAX_RETRIES", "0")
    monkeypatch.setitem(sys.modules, "ray", _FakeSchedulerRay(lambda value: value))
    monkeypatch.setattr(chunk_job, "_logical_task_values", lambda payload: iter(values))

    def worker(value):
        raw = worker_ids.get(value["name"], "planned-" + value["name"])
        if raw is None:
            return {}
        return {"chunk_id": ids[raw], "timing": {}}

    monkeypatch.setattr(chunk_job, "_plan_logical_chunk", worker)

    outcomes = chunk_job.run_logical_chunk_jobs([_driver_payload()], runtime_env=None)

    assert "error" in outcomes[0]
    assert match in outcomes[0]["error"]


def test_driver_retries_lost_receipt_without_replanning(monkeypatch):
    values = [_task_value("a")]
    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_MAX_RETRIES", "1")
    monkeypatch.setitem(sys.modules, "ray", _FakeSchedulerRay(lambda value: value))
    monkeypatch.setattr(chunk_job, "_logical_task_values", lambda payload: iter(values))
    attempts = {"count": 0}

    def worker(value):
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("receipt lost")
        return {"chunk_id": logical_chunk_id_for_value(value), "timing": {}}

    monkeypatch.setattr(chunk_job, "_plan_logical_chunk", worker)

    outcomes = chunk_job.run_logical_chunk_jobs([_driver_payload()], runtime_env=None)

    planned = [logical_chunk_id_for_value(values[0])]
    assert attempts["count"] == 2
    assert outcomes[0]["result"]["planned_chunk_ids"] == planned
    assert [chunk["chunk_id"] for chunk in outcomes[0]["result"]["chunks"]] == planned


@pytest.mark.parametrize(
    "error",
    [
        LogicalChunkWriteFenceError("late logical chunk write rejected"),
        PermissionError("permission denied"),
        ValueError("invalid input"),
    ],
)
def test_driver_does_not_retry_unrecoverable_errors(monkeypatch, error):
    values = [_task_value("a")]
    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_MAX_RETRIES", "3")
    monkeypatch.setitem(sys.modules, "ray", _FakeSchedulerRay(lambda value: value))
    monkeypatch.setattr(chunk_job, "_logical_task_values", lambda payload: iter(values))
    attempts = {"count": 0}

    def worker(value):
        attempts["count"] += 1
        raise error

    monkeypatch.setattr(chunk_job, "_plan_logical_chunk", worker)

    outcomes = chunk_job.run_logical_chunk_jobs([_driver_payload()], runtime_env=None)

    assert attempts["count"] == 1
    assert "error" in outcomes[0]


def test_planned_chunk_id_changes_with_identity_inputs():
    value = _task_value("a")
    base = logical_chunk_id_for_value(value)
    assert base == logical_chunk_id(
        dataset_id="dataset-a",
        output_version="version-a",
        shard_id="asset-a:0",
        bands=value["dataset"]["bands"],
    )
    changed_version = _task_value("a", output_version="version-b")
    changed_shard = _task_value("a", shard_id="asset-a:1")
    changed_bands = _task_value("a")
    changed_bands["dataset"]["bands"] = changed_bands["dataset"]["bands"][:1]
    assert logical_chunk_id_for_value(changed_version) != base
    assert logical_chunk_id_for_value(changed_shard) != base
    assert logical_chunk_id_for_value(changed_bands) != base


class _MissingObject(Exception):
    code = "NoSuchKey"


class _FakeMinioStore:
    def __init__(self):
        self.objects: dict[str, dict] = {}
        self.put_calls = 0

    def factory(self, *args, **kwargs):
        return _FakeMinioClient(self)


class _FakeMinioClient:
    def __init__(self, store: _FakeMinioStore):
        self.store = store

    def stat_object(self, bucket, key):
        item = self.store.objects.get(key)
        if item is None:
            raise _MissingObject(key)
        return SimpleNamespace(size=len(item["body"]), metadata=HTTPHeaderDict(item["metadata"]))

    def put_object(self, bucket, key, data, length, content_type=None, metadata=None):
        self.store.put_calls += 1
        body = data.getvalue() if hasattr(data, "getvalue") else bytes(data)
        self.store.objects[key] = {"body": body, "metadata": HTTPHeaderDict(metadata or {})}

    def get_object(self, bucket, key):
        item = self.store.objects.get(key)
        if item is None:
            raise _MissingObject(key)
        return io.BytesIO(item["body"])


class _FakeCell:
    def __init__(self, space_code: str = "wzz00001"):
        self.space_code = space_code
        self.grid_level = 4
        self.topology_code = None
        self.geometry = None
        self.bbox = [114.0, 33.0, 114.1, 33.1]


class _FakeSDK:
    cover_calls = 0

    def cover(self, **kwargs):
        type(self).cover_calls += 1
        bbox = list(kwargs.get("bbox") or [114.0, 33.0, 114.2, 33.2])
        code = "wzz00001" if float(bbox[2]) <= 114.2 else "wzz00002"
        return [_FakeCell(code)]

    def code_to_geometry(self, address=None):
        return {"type": "Polygon", "coordinates": [[[114.0, 33.0], [114.1, 33.0], [114.1, 33.1], [114.0, 33.1], [114.0, 33.0]]]}

    def generate_st_code(self, *, address, timestamp, time_granularity):
        return SimpleNamespace(st_code=f"st:{address.space_code}")


def _worker_setup(monkeypatch):
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "")
    store = _FakeMinioStore()
    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=store.factory))
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(endpoint="localhost:9000", access_key="key", secret_key="secret", secure=False, bucket="cube"),
    )
    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", _FakeSDK)
    _FakeSDK.cover_calls = 0
    return store


def test_worker_replays_verified_object_after_db_rollback_without_geometry(monkeypatch):
    store = _worker_setup(monkeypatch)
    value = _task_value("a")
    persisted: list[dict] = []
    replay_counts = [
        RuntimeError("db transaction rolled back"),
        {"grid_cells": 1, "tiles": 2, "indexes": 2},
        {"grid_cells": 0, "tiles": 0, "indexes": 0},
    ]

    def flaky_persist(**kwargs):
        persisted.append(kwargs)
        outcome = replay_counts[len(persisted) - 1]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(chunk_job, "_persist_chunk_rows", flaky_persist)

    with pytest.raises(RuntimeError, match="rolled back"):
        chunk_job._plan_logical_chunk(value)
    assert _FakeSDK.cover_calls == 1
    assert len(store.objects) == 1

    recovered = chunk_job._plan_logical_chunk(value)
    assert _FakeSDK.cover_calls == 1
    assert recovered["chunk_id"] == logical_chunk_id_for_value(value)
    assert recovered["grid_cell_count"] == 1
    assert recovered["tile_count"] == 2
    assert recovered["index_count"] == 2
    assert recovered["inserted_counts"] == {"grid_cells": 1, "tiles": 2, "indexes": 2}

    replayed = chunk_job._plan_logical_chunk(value)
    assert _FakeSDK.cover_calls == 1
    assert len(persisted) == 3
    assert replayed["checksum"] == recovered["checksum"]
    assert replayed["byte_size"] == recovered["byte_size"]
    assert replayed["inserted_counts"] == {"grid_cells": 0, "tiles": 0, "indexes": 0}


def test_worker_reads_checkpoint_from_http_header_dict_metadata(monkeypatch):
    store = _worker_setup(monkeypatch)
    value = _task_value("a")
    monkeypatch.setattr(
        chunk_job, "_persist_chunk_rows",
        lambda **kwargs: {"grid_cells": 1, "tiles": 2, "indexes": 2},
    )
    first = chunk_job._plan_logical_chunk(value)
    key = next(iter(store.objects))
    raw_metadata = store.objects[key]["metadata"]
    prefixed = HTTPHeaderDict({
        f"x-amz-meta-{name}": raw_metadata.get(name)
        for name in ("checksum-sha256", "logical-chunk-checkpoint")
    })
    store.objects[key]["metadata"] = prefixed

    recovered = chunk_job._plan_logical_chunk(value)

    assert _FakeSDK.cover_calls == 1
    assert recovered["checksum"] == first["checksum"]


def test_worker_rejects_corrupted_checkpoint_content(monkeypatch):
    store = _worker_setup(monkeypatch)
    value = _task_value("a")
    monkeypatch.setattr(
        chunk_job, "_persist_chunk_rows",
        lambda **kwargs: {"grid_cells": 1, "tiles": 2, "indexes": 2},
    )
    first = chunk_job._plan_logical_chunk(value)
    key = next(iter(store.objects))
    original = store.objects[key]["body"]
    store.objects[key]["body"] = original[:-1] + bytes([original[-1] ^ 0xFF])

    with pytest.raises(RuntimeError, match="verification failed"):
        chunk_job._plan_logical_chunk(value)
    assert _FakeSDK.cover_calls == 1
    assert first["checksum"]


def test_worker_rejects_changed_input_reuse(monkeypatch):
    store = _worker_setup(monkeypatch)
    value = _task_value("a")
    monkeypatch.setattr(
        chunk_job, "_persist_chunk_rows",
        lambda **kwargs: {"grid_cells": 1, "tiles": 2, "indexes": 2},
    )
    chunk_job._plan_logical_chunk(value)

    changed = _task_value("a")
    changed["asset"]["bbox"] = [114.0, 33.0, 114.4, 33.4]
    changed["shards"] = [[114.0, 33.0, 114.4, 33.4]]
    with pytest.raises(RuntimeError, match="immutable logical chunk collision"):
        chunk_job._plan_logical_chunk(changed)
    assert _FakeSDK.cover_calls == 2
    assert len(store.objects) == 1


def test_old_version_checkpoint_is_not_reused():
    value = _task_value("a", output_version="version-new")
    old_value = _task_value("a", output_version="version-old")
    old_chunk_id = logical_chunk_id_for_value(old_value)
    body = compress_logical_chunk(serialize_logical_chunk_rows([{
        "kind": "tiles",
        "row": {
            "output_id": "tile-1",
            "source_asset_id": "asset-a",
            "band_code": "B01",
            "grid_type": "geohash",
            "grid_level": 4,
            "space_code": "wzz00001",
            "time_bucket": "20200701",
            "tile_uri": "s3://cube/x.tif",
        },
    }]))
    _rows, counts = decode_logical_chunk_rows(body)
    record = build_checkpoint_record(
        value=old_value,
        chunk_id=old_chunk_id,
        checksum=__import__("hashlib").sha256(body).hexdigest(),
        byte_size=len(body),
        counts=counts,
    )
    metadata = HTTPHeaderDict(checkpoint_object_metadata(record))
    stat = SimpleNamespace(size=len(body), metadata=metadata)
    store = _FakeMinioStore()
    store.objects["new-key"] = {"body": body, "metadata": metadata}
    client = _FakeMinioClient(store)
    assert recover_existing_chunk(
        client,
        bucket="cube",
        key="new-key",
        value=value,
        chunk_id=logical_chunk_id_for_value(value),
        stat=stat,
    ) is None


class _GuardCursor:
    def __init__(
        self,
        *,
        tables=None,
        versions=None,
        attempts=None,
        published=False,
        query_error=None,
    ):
        self.tables = set(tables if tables is not None else {"partition_output_versions"})
        self.versions = versions or {}
        self.attempts = attempts or {}
        self.published = published
        self.query_error = query_error
        self.executed: list[tuple[str, tuple | None]] = []
        self._row = None

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if self.query_error is not None:
            raise self.query_error
        self._row = None
        if "information_schema.tables" in sql:
            self._row = (1,) if params[0] in self.tables else None
        elif "partition_output_versions" in sql:
            status = self.versions.get(tuple(params))
            self._row = None if status is None else (status,)
        elif "partition_publications" in sql:
            self._row = (1,) if self.published else None
        elif "partition_job_attempts" in sql:
            status = self.attempts.get(params[0])
            self._row = None if status is None else (status,)

    def fetchone(self):
        return self._row

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _GuardConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.autocommit = False
        self.committed = 0

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed += 1

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _install_guard_psycopg(monkeypatch, cursor):
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "postgresql://test")
    connection = _GuardConnection(cursor)
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=lambda *args, **kwargs: connection))
    return connection


def test_write_fence_rejects_failed_missing_published_and_cancelled_versions(monkeypatch):
    _install_guard_psycopg(monkeypatch, _GuardCursor(versions={("dataset-a", "version-a"): "failed"}))
    with pytest.raises(LogicalChunkWriteFenceError, match="late logical chunk write rejected"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")

    _install_guard_psycopg(monkeypatch, _GuardCursor(versions={("dataset-a", "version-a"): "FAILED"}))
    with pytest.raises(LogicalChunkWriteFenceError, match="FAILED"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")

    _install_guard_psycopg(monkeypatch, _GuardCursor(versions={("dataset-a", "version-a"): " STAGING "}))
    assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")

    _install_guard_psycopg(monkeypatch, _GuardCursor(versions={}))
    with pytest.raises(LogicalChunkWriteFenceError, match="does not exist"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")

    _install_guard_psycopg(monkeypatch, _GuardCursor(
        tables={"partition_output_versions", "partition_publications"},
        versions={("dataset-a", "version-a"): "staging"},
        published=True,
    ))
    with pytest.raises(LogicalChunkWriteFenceError, match="published"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")

    _install_guard_psycopg(monkeypatch, _GuardCursor(
        tables={"partition_output_versions", "partition_job_attempts"},
        versions={("dataset-a", "version-a"): "staging"},
        attempts={"task-a": "cancel_requested"},
    ))
    with pytest.raises(LogicalChunkWriteFenceError, match="cancel_requested"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a", task_id="task-a")

    _install_guard_psycopg(monkeypatch, _GuardCursor(
        tables={"partition_output_versions", "partition_job_attempts"},
        versions={("dataset-a", "version-a"): "staging"},
        attempts={"task-a": "running"},
    ))
    assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a", task_id="task-a")


def test_write_fence_allows_standalone_without_business_tables(monkeypatch):
    _install_guard_psycopg(monkeypatch, _GuardCursor(tables=set()))
    assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")


def test_write_fence_propagates_network_and_permission_errors(monkeypatch):
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "postgresql://test")

    def refuse_connect(*args, **kwargs):
        raise TimeoutError("connection timed out")

    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=refuse_connect))
    with pytest.raises(TimeoutError, match="timed out"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")

    _install_guard_psycopg(
        monkeypatch,
        _GuardCursor(query_error=PermissionError("permission denied for table partition_output_versions")),
    )
    with pytest.raises(PermissionError, match="permission denied"):
        assert_chunk_write_allowed(dataset_id="dataset-a", output_version="version-a")


def test_worker_blocks_late_write_before_geometry_or_upload(monkeypatch):
    store = _worker_setup(monkeypatch)
    value = _task_value("a")
    value["task_id"] = "task-a"
    cursor = _GuardCursor(versions={("dataset-a", "version-a"): "failed"})
    _install_guard_psycopg(monkeypatch, cursor)
    persisted: list[dict] = []
    monkeypatch.setattr(chunk_job, "_persist_chunk_rows", lambda **kwargs: persisted.append(kwargs))

    with pytest.raises(LogicalChunkWriteFenceError):
        chunk_job._plan_logical_chunk(value)

    assert _FakeSDK.cover_calls == 0
    assert store.put_calls == 0
    assert persisted == []
    assert not any("FOR SHARE" in sql for sql, _ in cursor.executed)


def test_worker_blocks_network_error_before_geometry_or_upload(monkeypatch):
    store = _worker_setup(monkeypatch)
    value = _task_value("a")
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "postgresql://test")

    def refuse_connect(*args, **kwargs):
        raise PermissionError("database password rejected")

    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=refuse_connect))
    persisted: list[dict] = []
    monkeypatch.setattr(chunk_job, "_persist_chunk_rows", lambda **kwargs: persisted.append(kwargs))

    with pytest.raises(PermissionError, match="password rejected"):
        chunk_job._plan_logical_chunk(value)

    assert _FakeSDK.cover_calls == 0
    assert store.put_calls == 0
    assert persisted == []


class _StagingConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.autocommit = True
        self.committed = 0
        self.copied: list[tuple] = []

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed += 1

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _StagingCopy:
    def __init__(self):
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def write_row(self, row):
        self.rows.append(row)


class _StagingCursor(_GuardCursor):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.rowcount = 0
        self.copy_calls = 0
        self.copied: list[tuple] = []

    def execute(self, sql, params=None):
        if "SELECT count(*) FROM partition_logical_staging_rows" in sql:
            self.executed.append((sql, params))
            self._row = (0,)
            return
        super().execute(sql, params)

    def copy(self, sql):
        self.copy_calls += 1
        context = _StagingCopy()
        original_write = context.write_row

        def write_row(row):
            original_write(row)
            self.copied.append(row)

        context.write_row = write_row
        return context


def test_staging_write_is_protected_by_shared_lock_in_same_transaction(monkeypatch):
    cursor = _StagingCursor(versions={("dataset-a", "version-a"): "staging"})
    connection = _StagingConnection(cursor)
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: "postgresql://test")
    monkeypatch.setattr("cube_split.runtime_config.require_postgres_dsn", lambda: "postgresql://test")
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=lambda *args, **kwargs: connection))
    cursor._row = (1,)  # table exists; status query sets staging
    # Avoid the staging count query for this guard test by failing the fence first.
    cursor.versions = {("dataset-a", "version-a"): ("failed",)}
    with pytest.raises(LogicalChunkWriteFenceError):
        chunk_job._stage_chunk_rows(
            dataset_id="dataset-a",
            output_version="version-a",
            chunk_id="chunk-a",
            rows=[{"kind": "tiles", "row": {"output_id": "tile-1"}}],
        )
    assert connection.autocommit is False
    assert any(
        "partition_output_versions" in sql and "FOR SHARE" in sql
        for sql, _ in cursor.executed
    )
    assert cursor.copy_calls == 0


def test_staging_write_commits_rows_while_holding_shared_lock(monkeypatch):
    cursor = _StagingCursor(versions={("dataset-a", "version-a"): "staging"})
    connection = _StagingConnection(cursor)
    monkeypatch.setattr("cube_split.runtime_config.require_postgres_dsn", lambda: "postgresql://test")
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=lambda *args, **kwargs: connection))

    chunk_job._stage_chunk_rows(
        dataset_id="dataset-a",
        output_version="version-a",
        chunk_id="chunk-a",
        rows=[{"kind": "tiles", "row": {"output_id": "tile-1"}}],
    )

    assert connection.autocommit is False
    assert connection.committed == 1
    assert cursor.copy_calls == 1
    assert len(cursor.copied) == 1
    assert any(
        "partition_output_versions" in sql and "FOR SHARE" in sql
        for sql, _ in cursor.executed
    )
