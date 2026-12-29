"""Unit tests for the direct logical chunk row writer (no database required)."""

from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest
from psycopg.errors import UniqueViolation

from cube_split.jobs.logical_chunk_checkpoint import LogicalChunkWriteFenceError
from cube_split.jobs.logical_row_writer import (
    TARGET_COLUMNS,
    WRITE_ORDER,
    group_chunk_rows,
    merge_temp_table,
    row_values,
    write_chunk_rows,
)


def _cell_row(output_id: str = "cell-1") -> dict:
    return {
        "output_id": output_id,
        "grid_type": "geohash",
        "grid_level": 4,
        "space_code": "u4pr",
        "topology_code": "geohash-topo-v1:u4pr",
        "bbox": [1.0, 2.0, 3.0, 4.0],
        "geometry": {"type": "Polygon", "coordinates": [[[1.0, 2.0]]]},
    }


def _tile_row(output_id: str = "tile-1") -> dict:
    return {
        "output_id": output_id,
        "source_asset_id": "asset-a",
        "band_code": "B04",
        "grid_type": "geohash",
        "grid_level": 4,
        "space_code": "u4pr",
        "topology_code": None,
        "time_bucket": "20260701",
        "tile_uri": "s3://cube/source/a.tif",
        "tile_kind": "logical_reference",
        "bbox": [1.0, 2.0, 3.0, 4.0],
    }


def _index_row(output_id: str = "index-1") -> dict:
    return {
        "output_id": output_id,
        "tile_output_id": None,
        "source_asset_id": "asset-a",
        "band_code": "B04",
        "acquisition_time": "2026-07-01T00:00:00Z",
        "time_bucket": "20260701",
        "grid_type": "geohash",
        "grid_level": 4,
        "space_code": "u4pr",
        "topology_code": None,
        "st_code": "u4pr-1",
        "value_ref_uri": "s3://cube/source/a.tif",
        "attributes": {"band_unit_id": "unit-a"},
    }


def test_group_chunk_rows_keeps_first_row_per_output_id() -> None:
    rows = [
        {"kind": "grid_cells", "row": _cell_row("cell-1")},
        {"kind": "grid_cells", "row": dict(_cell_row("cell-1"), space_code="later")},
        {"kind": "tiles", "row": _tile_row()},
    ]

    grouped = group_chunk_rows(rows)

    assert list(grouped) == ["grid_cells", "tiles"]
    assert list(grouped["grid_cells"]) == ["cell-1"]
    assert grouped["grid_cells"]["cell-1"]["space_code"] == "u4pr"


def test_group_chunk_rows_rejects_unknown_kind() -> None:
    with pytest.raises(ValueError, match="unsupported logical chunk row kind"):
        group_chunk_rows([{"kind": "entities", "row": {"output_id": "x"}}])


@pytest.mark.parametrize(
    ("kind", "row"),
    [("grid_cells", _cell_row()), ("tiles", _tile_row()), ("indexes", _index_row())],
)
def test_row_values_match_declared_columns_and_derive_level_name(kind: str, row: dict) -> None:
    _table, columns = TARGET_COLUMNS[kind]

    values = row_values(kind, row, "dataset-a", "version-a")

    assert len(values) == len(columns)
    mapped = dict(zip(columns, values))
    assert mapped["dataset_id"] == "dataset-a"
    assert mapped["output_version"] == "version-a"
    assert mapped["grid_level_name"] == "4"


def test_row_values_serialize_json_columns() -> None:
    _table, columns = TARGET_COLUMNS["grid_cells"]

    mapped = dict(zip(columns, row_values("grid_cells", _cell_row(), "dataset-a", "version-a")))

    assert mapped["bbox"] == "[1.0,2.0,3.0,4.0]"
    assert mapped["geometry"] == '{"type":"Polygon","coordinates":[[[1.0,2.0]]]}'


class _FakeCopy:
    def __init__(self, log: list, *, raise_unique_violation: bool = False) -> None:
        self.log = log
        self.rows: list[tuple] = []
        self._raise_unique_violation = raise_unique_violation

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def write_row(self, value: tuple) -> None:
        if self._raise_unique_violation:
            raise UniqueViolation("duplicate key value violates unique constraint")
        self.rows.append(value)

    def close(self) -> None:
        self.log.append(("copy", tuple(self.rows)))


class _FakeCursor:
    def __init__(
        self,
        log: list,
        unique_violations: int = 0,
        *,
        copy_unique_violations: int = 0,
        tables: set[str] | None = None,
        version_status: str | None = "staging",
        insert_rowcount: int = 2,
        attempt_status: str | None = None,
    ) -> None:
        self.log = log
        self.rowcount = 0
        self._unique_violations = unique_violations
        self._copy_unique_violations = copy_unique_violations
        self.tables = tables if tables is not None else {"partition_output_versions"}
        self.version_status = version_status
        self.insert_rowcount = insert_rowcount
        self.attempt_status = attempt_status
        self._row = None

    def execute(self, sql: str, params=None) -> None:
        self.log.append(("execute", sql))
        if "information_schema.tables" in sql:
            self._row = (1,) if params[0] in self.tables else None
            return
        if "partition_output_versions" in sql:
            self._row = None if self.version_status is None else (self.version_status,)
            return
        if "partition_job_attempts" in sql:
            self._row = None if self.attempt_status is None else (self.attempt_status,)
            return
        if sql.startswith("INSERT INTO partition_"):
            if self._unique_violations > 0:
                self._unique_violations -= 1
                raise UniqueViolation("duplicate key value violates unique constraint")
            self.rowcount = self.insert_rowcount

    def fetchone(self):
        return self._row

    def copy(self, sql: str) -> _FakeCopy:
        self.log.append(("copy_start", sql))
        should_fail = False
        if sql.startswith("COPY partition_") and self._copy_unique_violations > 0:
            self._copy_unique_violations -= 1
            should_fail = True
        return _FakeCopy(self.log, raise_unique_violation=should_fail)

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False


class _FakeConnection:
    def __init__(
        self,
        log: list,
        unique_violations: int = 0,
        *,
        copy_unique_violations: int = 0,
        tables: set[str] | None = None,
        version_status: str | None = "staging",
        insert_rowcount: int = 2,
        attempt_status: str | None = None,
    ) -> None:
        self.log = log
        self.autocommit = False
        self.commits = 0
        self.rollbacks = 0
        self._cursor = _FakeCursor(
            log,
            unique_violations,
            copy_unique_violations=copy_unique_violations,
            tables=tables,
            version_status=version_status,
            insert_rowcount=insert_rowcount,
            attempt_status=attempt_status,
        )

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

    def __exit__(self, *exc) -> bool:
        return False


def _install_fake_psycopg(monkeypatch, connection: _FakeConnection) -> None:
    module = SimpleNamespace(connect=lambda *_args, **_kwargs: connection)
    monkeypatch.setitem(sys.modules, "psycopg", module)


def test_write_chunk_rows_merges_in_foreign_key_order(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(log)
    _install_fake_psycopg(monkeypatch, connection)

    inserted = write_chunk_rows(
        dsn="postgresql://ignored",
        dataset_id="dataset-a",
        output_version="version-a",
        rows=[
            {"kind": "indexes", "row": _index_row()},
            {"kind": "tiles", "row": _tile_row()},
            {"kind": "grid_cells", "row": _cell_row()},
        ],
    )

    assert connection.autocommit is False
    assert connection.commits == 1
    # Optimistic fast path copies straight into target tables without TEMP tables
    copies = [sql for action, sql in log if action == "copy_start"]
    assert [sql.split()[1] for sql in copies] == [
        "partition_grid_cells", "partition_tiles", "partition_indexes",
    ]
    assert not any(sql.startswith("CREATE TEMP TABLE") for action, sql in log if action == "execute")
    assert inserted == {"grid_cells": 1, "tiles": 1, "indexes": 1}
    lock_index = next(
        index
        for index, (action, sql) in enumerate(log)
        if action == "execute" and "partition_output_versions" in sql and "FOR SHARE" in sql
    )
    first_copy = next(
        index
        for index, (action, sql) in enumerate(log)
        if action == "copy_start" and sql.startswith("COPY partition_")
    )
    assert lock_index < first_copy


def test_write_chunk_rows_skips_kinds_without_rows(monkeypatch) -> None:
    log: list = []
    _install_fake_psycopg(monkeypatch, _FakeConnection(log))

    inserted = write_chunk_rows(
        dsn="postgresql://ignored",
        dataset_id="dataset-a",
        output_version="version-a",
        rows=[{"kind": "tiles", "row": _tile_row()}],
    )

    assert inserted == {"grid_cells": 0, "tiles": 1, "indexes": 0}
    copies = [sql for action, sql in log if action == "copy_start"]
    assert [sql.split()[1] for sql in copies] == ["partition_tiles"]


def test_write_chunk_rows_retries_on_unique_violation(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(log, copy_unique_violations=1, unique_violations=1)
    _install_fake_psycopg(monkeypatch, connection)

    inserted = write_chunk_rows(
        dsn="postgresql://ignored",
        dataset_id="dataset-a",
        output_version="version-a",
        rows=[{"kind": "tiles", "row": _tile_row()}],
    )

    assert connection.rollbacks == 0
    assert connection.commits == 1
    assert inserted["tiles"] == 2
    copies = [sql for action, sql in log if action == "copy_start"]
    assert [sql.split()[1] for sql in copies] == ["partition_tiles", "tmp_chunk_tiles"]
    assert len([sql for action, sql in log if action == "execute" and sql.startswith("INSERT INTO partition_tiles")]) == 2
    assert len([sql for action, sql in log if action == "execute" and sql.startswith("ROLLBACK TO SAVEPOINT")]) == 2


def test_merge_temp_table_gives_up_after_max_attempts() -> None:
    log: list = []
    connection = _FakeConnection(log, unique_violations=5)
    cursor = _FakeCursor(log, unique_violations=5)

    with pytest.raises(UniqueViolation):
        merge_temp_table(
            cursor, connection,
            table="partition_tiles", columns=("output_id",), temp_table="tmp_chunk_tiles",
            max_attempts=2,
        )

    assert connection.rollbacks == 0
    assert len([sql for action, sql in log if action == "execute" and sql.startswith("ROLLBACK TO SAVEPOINT")]) == 2


def test_write_order_matches_target_tables() -> None:
    assert WRITE_ORDER == ("grid_cells", "tiles", "indexes")
    assert set(WRITE_ORDER) == set(TARGET_COLUMNS)


def test_write_chunk_rows_rejects_non_staging_version_before_copy(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(log, version_status="failed")
    _install_fake_psycopg(monkeypatch, connection)

    with pytest.raises(LogicalChunkWriteFenceError, match="failed"):
        write_chunk_rows(
            dsn="postgresql://ignored",
            dataset_id="dataset-a",
            output_version="version-a",
            rows=[{"kind": "tiles", "row": _tile_row()}],
            task_id="task-a",
        )

    assert connection.commits == 0
    assert not any(action == "copy_start" for action, _ in log)
    assert not any(sql.startswith("INSERT INTO partition_") for action, sql in log if action == "execute")
    assert any("FOR SHARE" in sql for action, sql in log if action == "execute" and "partition_output_versions" in sql)


def test_write_chunk_rows_rejects_missing_version_row(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(log, version_status=None)
    _install_fake_psycopg(monkeypatch, connection)

    with pytest.raises(LogicalChunkWriteFenceError, match="does not exist"):
        write_chunk_rows(
            dsn="postgresql://ignored",
            dataset_id="dataset-a",
            output_version="version-a",
            rows=[{"kind": "tiles", "row": _tile_row()}],
        )
    assert not any(action == "copy_start" for action, _ in log)


def test_write_chunk_rows_allows_standalone_without_domain_tables(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(log, tables=set())
    _install_fake_psycopg(monkeypatch, connection)

    inserted = write_chunk_rows(
        dsn="postgresql://ignored",
        dataset_id="dataset-a",
        output_version="version-a",
        rows=[{"kind": "tiles", "row": _tile_row()}],
    )

    assert inserted["tiles"] == 1
    assert not any("partition_output_versions" in sql for action, sql in log if action == "execute")
    assert connection.commits == 1


def test_write_chunk_rows_rejects_cancelled_attempt_before_copy(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(
        log,
        tables={"partition_output_versions", "partition_job_attempts"},
        attempt_status="cancel_requested",
    )
    _install_fake_psycopg(monkeypatch, connection)

    with pytest.raises(LogicalChunkWriteFenceError, match="cancel_requested"):
        write_chunk_rows(
            dsn="postgresql://ignored",
            dataset_id="dataset-a",
            output_version="version-a",
            rows=[{"kind": "tiles", "row": _tile_row()}],
            task_id="task-a",
        )

    assert not any(action == "copy_start" for action, _ in log)
    assert connection.commits == 0


def test_repeated_write_reports_zero_inserted_counts(monkeypatch) -> None:
    log: list = []
    connection = _FakeConnection(log, copy_unique_violations=3, insert_rowcount=0)
    _install_fake_psycopg(monkeypatch, connection)

    inserted = write_chunk_rows(
        dsn="postgresql://ignored",
        dataset_id="dataset-a",
        output_version="version-a",
        rows=[
            {"kind": "grid_cells", "row": _cell_row()},
            {"kind": "tiles", "row": _tile_row()},
            {"kind": "indexes", "row": _index_row()},
        ],
    )

    assert inserted == {"grid_cells": 0, "tiles": 0, "indexes": 0}
