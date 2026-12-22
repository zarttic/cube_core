"""Focused tests for direct carbon chunk writing (no external services needed)."""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import sys
from types import SimpleNamespace

import pytest
from psycopg.errors import UniqueViolation

from cube_split.jobs.carbon_chunk_writer import (
    CARBON_DIRECT_MANIFEST_KEY,
    CarbonChunkConflictError,
    carbon_chunk_id,
    write_carbon_chunks,
)
from cube_split.jobs.logical_chunk_checkpoint import LogicalChunkWriteFenceError
from cube_split.jobs.logical_chunk_codec import decode_logical_chunk_rows


def _value(
    *,
    bands: tuple[str, ...] = ("xco2", "sif"),
    carbon_slice: tuple[int, int] | None = (0, 2),
    output_version: str = "version-a",
    dataset_id: str = "dataset-carbon",
    source_asset_id: str = "asset-1",
    source_uri: str = "s3://bucket/oco2.nc4",
    source_checksum: str = "a" * 64,
    task_id: str = "task-1",
) -> dict:
    return {
        "dataset": {
            "dataset_id": dataset_id,
            "data_type": "carbon",
            "product_type": "xco2",
            "assets": [{
                "source_asset_id": source_asset_id,
                "source_uri": source_uri,
                "source_format": "netcdf",
                "checksum": source_checksum,
            }],
            "bands": [
                {"source_asset_id": source_asset_id, "band_code": code}
                for code in bands
            ],
        },
        "task_id": task_id,
        "output_version": output_version,
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "time_granularity": "day",
        "max_cells_per_asset": 0,
        "max_observations": None,
        "_carbon_slice": carbon_slice,
    }


def _cell(code: str, *, level: int = 6) -> dict:
    return {
        "output_id": f"cell-{code}",
        "grid_type": "isea4h",
        "grid_level": level,
        "space_code": code,
        "topology_code": None,
        "bbox": [116.0, 39.0, 116.1, 39.1],
        "geometry": {"type": "Polygon", "coordinates": [[[116.0, 39.0], [116.1, 39.0], [116.1, 39.1], [116.0, 39.1], [116.0, 39.0]]]},
    }


def _rows(result_bands: tuple[str, ...], cells: list[str], *, observations: tuple[int, ...] = (0, 1)) -> dict:
    tiles: list[dict] = []
    indexes: list[dict] = []
    for observation in observations:
        code = cells[observation % len(cells)] if cells else ""
        for band in result_bands:
            output_id = f"dataset-carbon:{band}:{observation}"
            time_bucket = f"20260424-{observation:09d}"
            tiles.append({
                "output_id": output_id,
                "source_asset_id": "asset-1",
                "band_code": band,
                "grid_type": "isea4h",
                "grid_level": 6,
                "space_code": code,
                "topology_code": None,
                "time_bucket": time_bucket,
                "tile_uri": "s3://bucket/oco2.nc4",
                "tile_kind": "logical_reference",
                "bbox": [116.0, 39.0, 116.1, 39.1],
            })
            indexes.append({
                "output_id": f"{output_id}-index",
                "source_asset_id": "asset-1",
                "band_code": band,
                "acquisition_time": "2026-04-24T03:04:05Z",
                "time_bucket": time_bucket,
                "grid_type": "isea4h",
                "grid_level": 6,
                "space_code": code,
                "topology_code": None,
                "st_code": f"st-{observation}",
                "value_ref_uri": "s3://bucket/oco2.nc4",
                "attributes": {"source_index": observation, "band_code": band},
            })
    return {
        "dataset_id": "dataset-carbon",
        "output_version": "version-a",
        "grid_type": "isea4h",
        "requested_grid_level": 6,
        "tiles": tiles,
        "indexes": indexes,
        "grid_cells": [_cell(code) for code in cells],
    }


class _MissingObject(Exception):
    code = "NoSuchKey"


class _PreconditionFailed(Exception):
    code = "PreconditionFailed"


class _FakeMinioStore:
    def __init__(self) -> None:
        self.objects: dict[str, dict] = {}
        self.put_calls = 0
        self.put_keys: list[str] = []

    def factory(self, *args, **kwargs):
        return _FakeMinioClient(self)

    def chunk_keys(self) -> list[str]:
        return [key for key in self.objects if not key.endswith(".manifest.jsonl.gz")]

    def manifest_keys(self) -> list[str]:
        return [key for key in self.objects if key.endswith(".manifest.jsonl.gz")]


class _FakeMinioClient:
    def __init__(self, store: _FakeMinioStore) -> None:
        self.store = store

    def stat_object(self, bucket, key):
        item = self.store.objects.get(key)
        if item is None:
            raise _MissingObject(key)
        return SimpleNamespace(size=len(item["body"]), metadata=dict(item["metadata"]))

    def _put_object(self, bucket, key, body, headers=None):
        if not isinstance(headers, dict) or headers.get("If-None-Match") != "*":
            raise AssertionError("carbon chunk writes must use conditional PutObject")
        if key in self.store.objects:
            raise _PreconditionFailed()
        metadata = {
            name[len("x-amz-meta-"):]: value
            for name, value in headers.items()
            if str(name).lower().startswith("x-amz-meta-")
        }
        self.store.put_calls += 1
        self.store.put_keys.append(key)
        self.store.objects[key] = {"body": bytes(body), "metadata": metadata}
        return SimpleNamespace(etag="")

    def get_object(self, bucket, key):
        item = self.store.objects.get(key)
        if item is None:
            raise _MissingObject(key)
        return io.BytesIO(item["body"])


class _FakeCopy:
    def __init__(self, cursor: "_FakeCursor", sql: str) -> None:
        self.cursor = cursor
        self.sql = sql
        self.rows: list[tuple] = []
        self.failed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.cursor.log.append(("copy", self.sql, len(self.rows)))
        if exc_type is not None:
            return False
        target = self.sql.split()[1]
        failures = self.cursor.connection.direct_copy_failures
        if target.startswith("partition_") and failures.get(target, 0) > 0:
            failures[target] -= 1
            raise UniqueViolation("duplicate key value violates unique constraint")
        return False

    def write_row(self, value: tuple) -> None:
        self.rows.append(tuple(value))


class _FakeCursor:
    def __init__(self, connection: "_FakeConnection") -> None:
        self.connection = connection
        self.log = connection.log
        self.rowcount = 0
        self._rows: list = []
        self._row = None

    def execute(self, sql: str, params=None) -> None:
        log = self.log
        log.append(("execute", sql))
        if "information_schema.tables" in sql:
            self._row = (1,) if params[0] in self.connection.tables else None
            self._rows = []
            return
        if sql.startswith("SELECT status FROM partition_output_versions"):
            self._row = None if self.connection.version_status is None else (self.connection.version_status,)
            self._rows = []
            return
        if sql.startswith("SELECT status FROM partition_job_attempts"):
            self._row = None if self.connection.attempt_status is None else (self.connection.attempt_status,)
            self._rows = []
            return
        if sql.startswith("SELECT 1 FROM partition_publications"):
            self._row = (1,) if self.connection.published else None
            self._rows = []
            return
        if sql.startswith("SELECT t.output_id FROM tmp_carbon_"):
            table = "partition_tiles" if "partition_tiles" in sql else "partition_indexes"
            queue = self.connection.conflict_sequences.get(table)
            if queue:
                self._rows = list(queue.pop(0))
            else:
                self._rows = list(self.connection.conflicts.get(table, []))
            self._row = self._rows[0] if self._rows else None
            return
        if sql.startswith("SELECT count(*) FROM tmp_carbon_"):
            table = "partition_tiles" if "partition_tiles" in sql else "partition_indexes"
            self._rows = []
            self._row = (int(self.connection.remaining_missing.get(table, 0)),)
            return
        if sql.startswith("INSERT INTO partition_"):
            table = sql.split()[2]
            if self.connection.insert_failures.get(table, 0) > 0:
                self.connection.insert_failures[table] -= 1
                raise UniqueViolation("duplicate key value violates unique constraint")
            self.rowcount = int(self.connection.insert_rowcounts.get(table, 1))
            self._rows = []
            self._row = None
            return
        if sql.startswith("DROP TABLE"):
            return
        self._rows = []
        self._row = None

    def fetchone(self):
        return self._row

    def fetchall(self):
        return list(self._rows)

    def copy(self, sql: str) -> _FakeCopy:
        return _FakeCopy(self, sql)

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False


class _FakeConnection:
    def __init__(
        self,
        log: list,
        *,
        version_status: str | None = "staging",
        attempt_status: str | None = "running",
        published: bool = False,
        tables: set[str] | None = None,
        direct_copy_failures: dict[str, int] | None = None,
        conflicts: dict[str, list] | None = None,
        conflict_sequences: dict[str, list[list]] | None = None,
        remaining_missing: dict[str, int] | None = None,
        insert_failures: dict[str, int] | None = None,
        insert_rowcounts: dict[str, int] | None = None,
    ) -> None:
        self.log = log
        self.autocommit = True
        self.commits = 0
        self.rollbacks = 0
        self.version_status = version_status
        self.attempt_status = attempt_status
        self.published = published
        self.tables = tables if tables is not None else {"partition_output_versions", "partition_job_attempts"}
        self.direct_copy_failures = dict(direct_copy_failures or {})
        self.conflicts = dict(conflicts or {})
        self.conflict_sequences = {key: list(value) for key, value in (conflict_sequences or {}).items()}
        self.remaining_missing = dict(remaining_missing or {})
        self.insert_failures = dict(insert_failures or {})
        self.insert_rowcounts = dict(insert_rowcounts or {})
        self._cursor = _FakeCursor(self)

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def commit(self) -> None:
        self.commits += 1
        self.log.append(("commit", ""))

    def rollback(self) -> None:
        self.rollbacks += 1
        self.log.append(("rollback", ""))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is not None:
            self.rollbacks += 1
        return False


def _install(monkeypatch, store: _FakeMinioStore, connection: _FakeConnection | None = None, *, dsn: str = "postgresql://ignored"):
    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=store.factory))
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=lambda *a, **k: connection))
    monkeypatch.setattr(
        "cube_split.runtime_config.minio_settings",
        lambda: SimpleNamespace(
            endpoint="minio:9000", access_key="key", secret_key="secret", bucket="cube", secure=False,
        ),
    )
    monkeypatch.setattr("cube_split.runtime_config.postgres_dsn", lambda: dsn)
    monkeypatch.setattr("cube_split.runtime_config.require_postgres_dsn", lambda: dsn)


def test_carbon_chunk_id_is_deterministic_and_scoped() -> None:
    value = _value()
    chunk_id = carbon_chunk_id(value, "xco2")

    assert len(chunk_id) == 32
    assert all(char in "0123456789abcdef" for char in chunk_id)
    assert chunk_id == carbon_chunk_id({**value, "task_id": "another-task"}, "xco2")
    assert chunk_id != carbon_chunk_id(value, "sif")
    assert chunk_id != carbon_chunk_id({**value, "_carbon_slice": (0, 3)}, "xco2")
    assert chunk_id != carbon_chunk_id({**value, "output_version": "version-b"}, "xco2")
    assert chunk_id != carbon_chunk_id({**value, "dataset": {**value["dataset"], "dataset_id": "other"}}, "xco2")
    other_source = _value(source_asset_id="asset-2", source_uri="s3://bucket/other.nc4")
    assert chunk_id != carbon_chunk_id(other_source, "xco2")
    with pytest.raises(ValueError, match="not selected"):
        carbon_chunk_id(value, "missing")


def test_write_carbon_chunks_splits_bands_uploads_and_direct_writes(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value()
    result = _rows(("xco2", "sif"), ["cell-a", "cell-b"])
    # An identical repeated row is deduplicated rather than rejected.
    result["tiles"].append(dict(result["tiles"][0]))
    result["indexes"].append(dict(result["indexes"][0]))

    written = write_carbon_chunks(value, result)

    assert list(written) == ["xco2", "sif"]
    assert len(store.objects) == 4
    assert len(store.chunk_keys()) == 2
    assert len(store.manifest_keys()) == 2
    assert store.put_calls == 4
    assert connection.commits == 1
    assert connection.autocommit is False
    for band_code, entry in written.items():
        descriptor = entry["chunk"]
        assert descriptor["carbon_direct"] is True
        assert descriptor["grid_cell_count"] == 0
        assert descriptor["chunk_id"] == carbon_chunk_id(value, band_code)
        assert descriptor["tile_count"] == 2
        assert descriptor["index_count"] == 2
        assert descriptor["inserted_counts"] == {"grid_cells": 0, "tiles": 2, "indexes": 2}
        assert descriptor["object_uri"].startswith(
            f"s3://cube/partition/dataset-carbon/versions/version-a/logical-chunks/{descriptor['chunk_id']}.jsonl.gz"
        )
        key = descriptor["object_uri"].split("s3://cube/", 1)[1]
        item = store.objects[key]
        rows, counts = decode_logical_chunk_rows(item["body"])
        assert counts == {"grid_cells": 0, "tiles": 2, "indexes": 2}
        assert {row["kind"] for row in rows} == {"tiles", "indexes"}
        assert {row["row"]["band_code"] for row in rows} == {band_code}
        assert item["metadata"]["checksum-sha256"] == descriptor["checksum"]
        manifest = json.loads(item["metadata"][CARBON_DIRECT_MANIFEST_KEY])
        assert manifest["band_code"] == band_code
        assert manifest["checksum"] == descriptor["checksum"]
        assert manifest["grid_cell_count"] == 0
        # Compact immutable rows manifest: identity/association/digest only.
        manifest_key = key[: -len(".jsonl.gz")] + ".manifest.jsonl.gz"
        manifest_item = store.objects[manifest_key]
        manifest_checksum = hashlib.sha256(manifest_item["body"]).hexdigest()
        assert descriptor["manifest_checksum"] == manifest_checksum
        assert manifest_item["metadata"]["checksum-sha256"] == manifest_checksum
        manifest_records = [
            json.loads(line)
            for line in gzip.decompress(manifest_item["body"]).decode("utf-8").splitlines()
        ]
        assert len(manifest_records) == 4
        assert {record["kind"] for record in manifest_records} == {"tiles", "indexes"}
        expected_fields = {
            "kind", "output_id", "source_asset_id", "band_code", "grid_type", "grid_level",
            "space_code", "topology_code", "time_bucket", "tile_output_id", "row_sha256",
        }
        assert all(set(record) == expected_fields for record in manifest_records)
        rows_sha256 = hashlib.sha256(
            "".join(
                f"{record['kind']}:{record['output_id']}:{record['row_sha256']}\n"
                for record in manifest_records
            ).encode("utf-8")
        ).hexdigest()
        assert manifest["rows_sha256"] == rows_sha256
        receipt = json.loads(manifest_item["metadata"]["carbon-rows-manifest"])
        assert receipt["rows_sha256"] == rows_sha256
        assert receipt["checksum"] == descriptor["manifest_checksum"]
        rows_by_id = {row["row"]["output_id"]: row["row"] for row in rows}
        assert {record["output_id"] for record in manifest_records} == set(rows_by_id)
        for record in manifest_records:
            assert len(record["row_sha256"]) == 64
            canonical = json.dumps(rows_by_id[record["output_id"]], separators=(",", ":"), ensure_ascii=False, sort_keys=True)
            assert record["row_sha256"] == hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            assert record["band_code"] == band_code
            assert record["source_asset_id"] == "asset-1"
            if record["kind"] == "tiles":
                assert record["tile_output_id"] is None
        # One cell per observation; both cells have real per-band counts.
        assert [cell["output_id"] for cell in entry["grid_cells"]] == ["cell-cell-a", "cell-cell-b"]
        assert all(cell["tile_count"] == 1 and cell["index_count"] == 1 for cell in entry["grid_cells"])

    chunk_indices = [index for index, key in enumerate(store.put_keys) if not key.endswith(".manifest.jsonl.gz")]
    manifest_indices = [index for index, key in enumerate(store.put_keys) if key.endswith(".manifest.jsonl.gz")]
    assert max(chunk_indices) < min(manifest_indices)
    copies = [item[1] for item in log if item[0] == "copy"]
    direct_copies = [sql for sql in copies if sql.split()[1].startswith("partition_")]
    assert [sql.split()[1] for sql in direct_copies] == [
        "partition_tiles", "partition_tiles", "partition_indexes", "partition_indexes",
    ]
    assert not any(
        "partition_grid_cells" in item[1] for item in log if item[0] in {"copy", "execute"}
    )
    lock_index = next(
        index for index, item in enumerate(log)
        if item[0] == "execute" and "partition_output_versions" in item[1] and "FOR SHARE" in item[1]
    )
    first_copy = next(index for index, item in enumerate(log) if item[0] == "copy")
    assert lock_index < first_copy


def test_prepare_bands_dedupes_identical_cells_and_rejects_conflicts() -> None:
    from cube_split.jobs.carbon_chunk_writer import _prepare_bands

    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a"])
    cell = result["grid_cells"][0]

    bands, _tiles, _indexes, cells, cell_map = _prepare_bands(
        value,
        {**result, "grid_cells": [cell, dict(cell)]},
    )
    assert bands == ["xco2"]
    assert len(cells) == 1
    assert cell_map[
        ("isea4h", 6, "cell-a", None)
    ]["output_id"] == "cell-cell-a"

    with pytest.raises(CarbonChunkConflictError, match="conflicting carbon grid_cells duplicate cell"):
        _prepare_bands(
            value,
            {**result, "grid_cells": [cell, dict(cell, output_id="cell-other")]},
        )
    with pytest.raises(CarbonChunkConflictError, match="conflicting carbon grid_cells duplicate cell"):
        _prepare_bands(
            value,
            {**result, "grid_cells": [cell, dict(cell, bbox=[0.0, 0.0, 1.0, 1.0])]},
        )


def test_write_carbon_chunks_rejects_conflicting_duplicate_rows(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])
    duplicate = dict(result["tiles"][0])
    duplicate["time_bucket"] = "changed"
    result["tiles"].append(duplicate)

    with pytest.raises(CarbonChunkConflictError, match="conflicting carbon tiles output_id"):
        write_carbon_chunks(value, result)

    assert store.put_calls == 0
    assert connection.commits == 0


def test_write_carbon_chunks_empty_band_is_a_valid_chunk(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value()
    result = _rows(("xco2",), ["cell-a", "cell-b"])

    written = write_carbon_chunks(value, result)

    assert list(written) == ["xco2", "sif"]
    empty = written["sif"]
    assert empty["chunk"]["tile_count"] == 0
    assert empty["chunk"]["index_count"] == 0
    assert empty["chunk"]["grid_cell_count"] == 0
    assert empty["chunk"]["inserted_counts"] == {"grid_cells": 0, "tiles": 0, "indexes": 0}
    key = empty["chunk"]["object_uri"].split("s3://cube/", 1)[1]
    rows, counts = decode_logical_chunk_rows(store.objects[key]["body"])
    assert rows == []
    assert counts == {"grid_cells": 0, "tiles": 0, "indexes": 0}
    assert all(cell["tile_count"] == 0 and cell["index_count"] == 0 for cell in empty["grid_cells"])
    # Only the non-empty band is copied into the target tables.
    assert len([item for item in log if item[0] == "copy"]) == 2


def test_write_carbon_chunks_all_empty_bands_skip_database(monkeypatch) -> None:
    store = _FakeMinioStore()
    _install(monkeypatch, store, None, dsn="")
    value = _value()
    result = _rows((), [])

    written = write_carbon_chunks(value, result)

    assert list(written) == ["xco2", "sif"]
    assert all(entry["chunk"]["tile_count"] == 0 for entry in written.values())
    assert all(entry["chunk"]["grid_cell_count"] == 0 for entry in written.values())
    assert all(entry["grid_cells"] == [] for entry in written.values())
    assert len(store.objects) == 4
    for manifest_key in store.manifest_keys():
        assert gzip.decompress(store.objects[manifest_key]["body"]) == b""


def test_write_carbon_chunks_retry_verifies_identical_rows_and_existing_object(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])
    first = write_carbon_chunks(value, result)
    assert store.put_calls == 2
    assert connection.commits == 1

    # Retry: the object already exists and the direct COPY hits duplicate keys,
    # but every existing row matches, so it is accepted without rewriting.
    connection.log.clear()
    connection.direct_copy_failures = {"partition_tiles": 1, "partition_indexes": 1}
    second = write_carbon_chunks(value, result)

    assert second == first
    assert store.put_calls == 2
    assert connection.commits == 2
    statements = [item[1] for item in log if item[0] == "execute"]
    assert "ROLLBACK TO SAVEPOINT carbon_direct_tiles" in statements
    assert "ROLLBACK TO SAVEPOINT carbon_direct_indexes" in statements
    assert "RELEASE SAVEPOINT carbon_direct_tiles" in statements
    assert "RELEASE SAVEPOINT carbon_direct_indexes" in statements
    assert any(item[0] == "copy" and item[1].split()[1].startswith("tmp_carbon_") for item in log)


def test_write_carbon_chunks_rejects_corrupted_existing_object(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])
    write_carbon_chunks(value, result)
    key = next(key for key in store.objects if not key.endswith(".manifest.jsonl.gz"))
    original = store.objects[key]["body"]
    store.objects[key]["body"] = original[:-1] + bytes([original[-1] ^ 0xFF])

    with pytest.raises(CarbonChunkConflictError, match="collision|verification"):
        write_carbon_chunks(value, result)

    assert store.put_calls == 2
    assert connection.commits == 1


def test_write_carbon_chunks_rejects_corrupted_existing_manifest(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])
    write_carbon_chunks(value, result)
    key = store.manifest_keys()[0]
    original = store.objects[key]["body"]
    store.objects[key]["body"] = original[:-1] + bytes([original[-1] ^ 0xFF])

    with pytest.raises(CarbonChunkConflictError, match="collision|verification"):
        write_carbon_chunks(value, result)

    assert store.put_calls == 2
    assert connection.commits == 1


def test_write_carbon_chunks_rejects_existing_object_metadata_conflict(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])
    write_carbon_chunks(value, result)
    key = next(key for key in store.objects if not key.endswith(".manifest.jsonl.gz"))
    manifest = json.loads(store.objects[key]["metadata"][CARBON_DIRECT_MANIFEST_KEY])
    manifest["slice"] = [0, 999]
    store.objects[key]["metadata"][CARBON_DIRECT_MANIFEST_KEY] = json.dumps(manifest)

    with pytest.raises(CarbonChunkConflictError, match="collision"):
        write_carbon_chunks(value, result)


def test_write_carbon_chunks_rejects_conflicting_existing_db_row(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])
    write_carbon_chunks(value, result)
    connection.commits = 0
    connection.log.clear()
    connection.direct_copy_failures = {"partition_tiles": 1}
    connection.conflicts = {"partition_tiles": [("dataset-carbon:xco2:0",)]}

    with pytest.raises(CarbonChunkConflictError, match="row conflict"):
        write_carbon_chunks(value, result)

    assert connection.commits == 0


def test_write_carbon_chunks_rejects_conflict_committed_after_not_exists_insert(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(
        log,
        direct_copy_failures={"partition_tiles": 1},
        conflict_sequences={"partition_tiles": [
            [],
            [("dataset-carbon:xco2:0",)],
        ]},
    )
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])

    with pytest.raises(CarbonChunkConflictError, match="row conflict"):
        write_carbon_chunks(value, result)

    assert connection.commits == 0


def test_write_carbon_chunks_without_conditional_put_fails_closed(monkeypatch) -> None:
    class _UnsupportedClient:
        def __init__(self, store: _FakeMinioStore) -> None:
            self.store = store

        def stat_object(self, bucket, key):
            raise _MissingObject(key)

        def put_object(self, *args, **kwargs):
            self.store.put_calls += 1
            raise AssertionError("unconditional put_object fallback is forbidden")

        def get_object(self, bucket, key):
            raise _MissingObject(key)

    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    monkeypatch.setitem(
        sys.modules, "minio",
        SimpleNamespace(Minio=lambda *a, **k: _UnsupportedClient(store)),
    )
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])

    with pytest.raises(RuntimeError, match="conditional PutObject"):
        write_carbon_chunks(value, result)

    assert store.put_calls == 0
    assert store.objects == {}
    assert connection.commits == 0


def test_write_carbon_chunks_conditional_put_verifies_concurrent_object(monkeypatch) -> None:
    class _ConditionalStore(_FakeMinioStore):
        conflict_once = True

        def factory(self, *args, **kwargs):
            return _ConditionalClient(self)

    class _ConditionalClient(_FakeMinioClient):
        def _put_object(self, bucket, key, body, headers=None):
            if self.store.conflict_once:
                self.store.conflict_once = False
                self.store.put_calls += 1
                self.store.objects[key] = {
                    "body": b"other-concurrent-body",
                    "metadata": {"checksum-sha256": "0" * 64},
                }
                raise _PreconditionFailed()
            if key in self.store.objects:
                raise _PreconditionFailed()
            self.store.put_calls += 1
            self.store.put_keys.append(key)
            metadata = {
                name[len("x-amz-meta-"):]: value
                for name, value in (headers or {}).items()
                if name.startswith("x-amz-meta-")
            }
            self.store.objects[key] = {"body": body, "metadata": metadata}
            return SimpleNamespace(etag="")

    store = _ConditionalStore()
    log: list = []
    connection = _FakeConnection(log)
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])

    with pytest.raises(CarbonChunkConflictError, match="collision"):
        write_carbon_chunks(value, result)

    assert connection.commits == 0


def test_write_carbon_chunks_fence_rejects_cancelled_version_before_upload(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log, version_status="failed")
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])

    with pytest.raises(LogicalChunkWriteFenceError, match="failed"):
        write_carbon_chunks(value, result)

    assert store.put_calls == 0
    assert connection.commits == 0
    assert not any(item[0] == "copy" for item in log)


def test_write_carbon_chunks_fence_rejects_cancel_requested_attempt(monkeypatch) -> None:
    store = _FakeMinioStore()
    log: list = []
    connection = _FakeConnection(log, attempt_status="cancel_requested")
    _install(monkeypatch, store, connection)
    value = _value(bands=("xco2",))
    result = _rows(("xco2",), ["cell-a", "cell-b"])

    with pytest.raises(LogicalChunkWriteFenceError, match="cancel_requested"):
        write_carbon_chunks(value, result)

    assert store.put_calls == 0
    assert connection.commits == 0
