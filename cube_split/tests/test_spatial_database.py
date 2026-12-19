from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

from cube_split.ingest import spatial_capability
from cube_split.scripts import prepare_spatial_database as script


class _Cursor:
    def __init__(self, *, one=(), all_=()):
        self._one = list(one)
        self._all = list(all_)
        self.calls: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql, _params=None):
        self.calls.append(sql)

    def fetchone(self):
        return self._one.pop(0) if self._one else None

    def fetchall(self):
        return self._all.pop(0) if self._all else []


class _Connection:
    def __init__(self, cursor: _Cursor):
        self.cursor_obj = cursor
        self.commits = 0

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.commits += 1


def test_ingest_capability_check_passes_when_geometry_and_functions_exist():
    cursor = _Cursor(one=[(True, len(spatial_capability.REQUIRED_SPATIAL_FUNCTIONS))])
    connection = _Connection(cursor)

    spatial_capability.require_ingest_spatial_capability(connection)

    assert len(cursor.calls) == 1
    assert "pg_type" in cursor.calls[0] and "pg_proc" in cursor.calls[0]
    assert "CREATE EXTENSION" not in cursor.calls[0]


@pytest.mark.parametrize("capability_row", [(False, 8), (True, 1), None])
def test_ingest_capability_check_fails_fast_without_creating_extension(capability_row):
    cursor = _Cursor(one=[capability_row])
    connection = _Connection(cursor)

    with pytest.raises(RuntimeError, match="prepare_spatial_database") as exc_info:
        spatial_capability.require_ingest_spatial_capability(connection)

    assert "does not create extensions automatically" in str(exc_info.value)
    assert all("CREATE EXTENSION" not in sql for sql in cursor.calls)


def test_inspect_spatial_capability_reports_ready_and_missing_functions():
    functions = [(name,) for name in spatial_capability.REQUIRED_SPATIAL_FUNCTIONS]
    ready_cursor = _Cursor(one=[("cube_spatial46",), ("3.6.3",), ("3.6.3",), (True,)], all_=[functions])
    report = spatial_capability.inspect_spatial_capability(_Connection(ready_cursor))
    assert report["database"] == "cube_spatial46"
    assert report["postgis_installed"] is True
    assert report["geometry_type"] is True
    assert report["missing_functions"] == []
    assert report["ready"] is True

    partial_cursor = _Cursor(one=[("cube_v3",), (None,), (None,), (False,)], all_=[[("st_srid",)]])
    report = spatial_capability.inspect_spatial_capability(_Connection(partial_cursor))
    assert report["postgis_installed"] is False
    assert report["postgis_available"] is False
    assert report["geometry_type"] is False
    assert "st_geomfromgeojson" in report["missing_functions"]
    assert report["ready"] is False


def test_create_postgis_extension_is_explicit_and_commits():
    cursor = _Cursor()
    connection = _Connection(cursor)

    spatial_capability.create_postgis_extension(connection)

    assert cursor.calls == ["CREATE EXTENSION IF NOT EXISTS postgis"]
    assert connection.commits == 1


def _report(*, database="cube_spatial46", ready=False, available=False, installed=False):
    return {
        "database": database,
        "postgis_installed": installed,
        "postgis_version": "3.6.3" if installed else None,
        "postgis_available": available,
        "available_version": "3.6.3" if available else None,
        "geometry_type": installed,
        "missing_functions": [] if ready else ["st_srid"],
        "ready": ready,
    }


def _patch_psycopg(monkeypatch, connection):
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=lambda *_a, **_k: connection))


def test_prepare_preview_never_mutates_or_creates_extension(monkeypatch):
    connection = _Connection(_Cursor())
    _patch_psycopg(monkeypatch, connection)
    calls = []
    monkeypatch.setattr(script, "inspect_spatial_capability", lambda _conn: _report(available=True))
    monkeypatch.setattr(script, "create_postgis_extension", lambda _conn: calls.append("create"))

    assert script.main(["--postgres-dsn", "configured"]) == 1
    assert calls == []
    assert connection.commits == 0


def test_prepare_execute_requires_exact_database_confirmation(monkeypatch):
    connection = _Connection(_Cursor())
    _patch_psycopg(monkeypatch, connection)
    calls = []
    monkeypatch.setattr(script, "inspect_spatial_capability", lambda _conn: _report(available=True))
    monkeypatch.setattr(script, "create_postgis_extension", lambda _conn: calls.append("create"))

    with pytest.raises(RuntimeError, match="confirm-database"):
        script.main(["--postgres-dsn", "configured", "--execute"])
    with pytest.raises(RuntimeError, match="confirm-database"):
        script.main(["--postgres-dsn", "configured", "--execute", "--confirm-database", "other"])
    assert calls == []


def test_prepare_execute_refuses_when_postgis_extension_is_unavailable(monkeypatch):
    connection = _Connection(_Cursor())
    _patch_psycopg(monkeypatch, connection)
    calls = []
    monkeypatch.setattr(script, "inspect_spatial_capability", lambda _conn: _report(available=False))
    monkeypatch.setattr(script, "create_postgis_extension", lambda _conn: calls.append("create"))

    with pytest.raises(RuntimeError, match="not available"):
        script.main([
            "--postgres-dsn", "configured", "--execute", "--confirm-database", "cube_spatial46",
        ])
    assert calls == []


def test_prepare_execute_creates_extension_only_on_confirmed_database(monkeypatch, capsys):
    connection = _Connection(_Cursor())
    _patch_psycopg(monkeypatch, connection)
    reports = iter([_report(available=True), _report(ready=True, available=True, installed=True)])
    calls = []
    monkeypatch.setattr(script, "inspect_spatial_capability", lambda _conn: next(reports))
    monkeypatch.setattr(script, "create_postgis_extension", lambda _conn: calls.append("create"))

    assert script.main([
        "--postgres-dsn", "configured", "--execute", "--confirm-database", "cube_spatial46",
    ]) == 0
    assert calls == ["create"]
    output = capsys.readouterr().out
    assert '"mode": "execute"' in output
    assert '"ready": true' in output


def test_prepare_execute_explains_initial_user_requirement_when_creation_is_denied(monkeypatch):
    connection = _Connection(_Cursor())
    _patch_psycopg(monkeypatch, connection)
    monkeypatch.setattr(
        script, "inspect_spatial_capability", lambda _conn: _report(available=True),
    )
    monkeypatch.setattr(
        script,
        "create_postgis_extension",
        lambda _conn: (_ for _ in ()).throw(RuntimeError("permission denied: must be initial user")),
    )

    with pytest.raises(RuntimeError, match="initial user") as exc_info:
        script.main([
            "--postgres-dsn", "configured", "--execute", "--confirm-database", "cube_spatial46",
        ])
    assert "administrator" in str(exc_info.value)
    assert "permission denied: must be initial user" in str(exc_info.value)
