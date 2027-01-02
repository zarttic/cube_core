"""Persist logical chunk rows straight into the partition target tables.

Why this exists
---------------
The original flow stored every row twice inside OpenGauss: Ray workers ``COPY``ed
each chunk into ``partition_logical_staging_rows`` as JSONB, the web process then
re-extracted those rows with a set-based ``INSERT ... SELECT`` promote, and the
staging rows were deleted afterwards.  Measured on the production cluster with 36
writers x 10k rows (360k rows): staging flow 65.6 s (23.4 s staging COPY + 34.5 s
promote + 3.7 s delete) versus 7.8 s for a single write pass, plus the staging
table no longer grows to gigabytes and churns millions of deletes.

How duplicates are handled
--------------------------
``openGauss`` has no ``INSERT ... ON CONFLICT`` (verified on 7.0.0-RC1 and
7.0.0-RC3: ``syntax error at or near "CONFLICT"``), and adjacent shards can emit
the same boundary cell.  Each chunk is therefore ``COPY``ed into a session-local
TEMP table and merged with one ``INSERT ... SELECT ... WHERE NOT EXISTS`` per
target table.  A concurrent duplicate can still raise a unique violation between
the anti-join and the insert, so the merge retries; the retry is cheap because the
anti-join then sees the winning row.  Measured conflict rate with 10% injected
duplicate keys: 2 retries out of 360k rows.
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Any

from psycopg.errors import InterfaceError, OperationalError, UniqueViolation

# kind -> (target table, ordered target columns).  The column order is the single
# source of truth for chunk row -> table mapping on the write side.
TARGET_COLUMNS: dict[str, tuple[str, tuple[str, ...]]] = {
    "grid_cells": (
        "partition_grid_cells",
        ("output_id", "dataset_id", "output_version", "grid_type", "grid_level", "grid_level_name",
         "space_code", "topology_code", "bbox", "geometry", "tile_count", "index_count"),
    ),
    "tiles": (
        "partition_tiles",
        ("output_id", "dataset_id", "output_version", "source_asset_id", "band_code", "grid_type",
         "grid_level", "grid_level_name", "space_code", "topology_code", "time_bucket", "tile_uri",
         "tile_kind", "bbox", "width", "height", "byte_size", "checksum", "status"),
    ),
    "indexes": (
        "partition_indexes",
        ("output_id", "dataset_id", "output_version", "tile_output_id", "source_asset_id",
         "band_code", "acquisition_time", "time_bucket", "grid_type", "grid_level",
         "grid_level_name", "topology_code", "space_code", "st_code", "window_col_off",
         "window_row_off", "window_width", "window_height", "value_ref_uri", "attributes"),
    ),
}

# ``partition_indexes`` references ``partition_tiles``, which references
# ``partition_dataset_bands``, so cells and tiles must land before indexes.
# Write disjoint per-band tiles -> indexes first (preserving the
# partition_indexes -> partition_tiles FK) and merge shared grid_cells last
# right before COMMIT so sibling bands never block on grid_cells row locks
# while writing their own tiles/indexes.
WRITE_ORDER: tuple[str, ...] = ("tiles", "indexes", "grid_cells")

DEFAULT_MAX_ATTEMPTS = 3
STATEMENT_TIMEOUT = "1800s"

# One reusable connection per worker thread (and per DSN).  Ray keeps warm
# worker processes across chunks, so reconnecting per chunk paid TCP/auth and
# OpenGauss backend startup every time.  The tuple stores
# (dsn, psycopg_module, connection, created_temps, created_at, last_used_at)
# so a test that swaps the psycopg module never reuses a stale fake, and idle
# or aged connections are recycled to release session-local pg_temp_* tables.
_CONNECTION_CACHE = threading.local()
_DEFAULT_CONNECTION_IDLE_TTL_SECONDS = 300.0
_DEFAULT_CONNECTION_MAX_LIFETIME_SECONDS = 1800.0
_DEFAULT_CONNECT_TIMEOUT_SECONDS = 10


def _connection_float_env(name: str, default: float) -> float:
    raw = os.environ.get(name, "")
    text = str(raw).strip()
    if not text:
        return default
    try:
        return max(0.0, float(text))
    except ValueError:
        return default


def _connect_timeout_seconds() -> int:
    raw = os.environ.get("CUBE_LOGICAL_WRITER_CONNECT_TIMEOUT_SECONDS", "")
    text = str(raw).strip()
    if not text:
        return _DEFAULT_CONNECT_TIMEOUT_SECONDS
    try:
        return max(0, int(text))
    except ValueError:
        return _DEFAULT_CONNECT_TIMEOUT_SECONDS


def _connection_expired(created_at: float, last_used_at: float, now: float) -> bool:
    idle_ttl = _connection_float_env(
        "CUBE_LOGICAL_WRITER_CONN_IDLE_TTL_SECONDS", _DEFAULT_CONNECTION_IDLE_TTL_SECONDS
    )
    max_lifetime = _connection_float_env(
        "CUBE_LOGICAL_WRITER_CONN_MAX_LIFETIME_SECONDS", _DEFAULT_CONNECTION_MAX_LIFETIME_SECONDS
    )
    if idle_ttl > 0.0 and (now - last_used_at) > idle_ttl:
        return True
    if max_lifetime > 0.0 and (now - created_at) > max_lifetime:
        return True
    return False


def _connect_psycopg(psycopg_module: Any, dsn: str) -> Any:
    timeout = _connect_timeout_seconds()
    if timeout > 0:
        try:
            return psycopg_module.connect(dsn, client_encoding="UTF8", connect_timeout=timeout)
        except TypeError:
            pass
    return psycopg_module.connect(dsn, client_encoding="UTF8")


def _close_quietly(connection: Any) -> None:
    close = getattr(connection, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # noqa: BLE001 - closing a broken connection is best effort
            pass


def _connection_usable(connection: Any) -> bool:
    return not bool(getattr(connection, "closed", False))


def _touch_connection_last_used(connection: Any) -> None:
    entry = getattr(_CONNECTION_CACHE, "entry", None)
    if entry is not None and entry[2] is connection:
        now = time.monotonic()
        _CONNECTION_CACHE.entry = (entry[0], entry[1], entry[2], entry[3], entry[4], now)


def _cached_connection(psycopg_module: Any, dsn: str) -> tuple[Any, set[str]]:
    now = time.monotonic()
    entry = getattr(_CONNECTION_CACHE, "entry", None)
    if entry is not None:
        cached_dsn, cached_module, cached_connection, created_temps, created_at, last_used_at = entry
        if (
            cached_dsn == dsn
            and cached_module is psycopg_module
            and _connection_usable(cached_connection)
            and not _connection_expired(created_at, last_used_at, now)
        ):
            _CONNECTION_CACHE.entry = (
                cached_dsn, cached_module, cached_connection, created_temps, created_at, now
            )
            return cached_connection, created_temps
        _close_quietly(cached_connection)
        _CONNECTION_CACHE.entry = None
    connection = _connect_psycopg(psycopg_module, dsn)
    created_temps: set[str] = set()
    _CONNECTION_CACHE.entry = (dsn, psycopg_module, connection, created_temps, now, now)
    return connection, created_temps


def _discard_connection(connection: Any) -> None:
    entry = getattr(_CONNECTION_CACHE, "entry", None)
    if entry is not None and entry[2] is connection:
        _CONNECTION_CACHE.entry = None
    _close_quietly(connection)


def _json(value: Any, default: Any = None) -> str | None:
    if value is None:
        value = default
    return None if value is None else json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def row_values(kind: str, row: dict[str, Any], dataset_id: str, output_version: str) -> tuple[Any, ...]:
    """Map one chunk row onto its target table columns.

    ``grid_level_name`` is derived from ``grid_level`` because chunk payloads only
    carry the numeric level, matching the previous promote SQL.
    """
    if kind == "grid_cells":
        return (
            row["output_id"], dataset_id, output_version, row["grid_type"], int(row["grid_level"]),
            str(row["grid_level"]), row["space_code"], row.get("topology_code"),
            _json(row.get("bbox")), _json(row.get("geometry")),
            int(row.get("tile_count") or 0), int(row.get("index_count") or 0),
        )
    if kind == "tiles":
        return (
            row["output_id"], dataset_id, output_version, row["source_asset_id"], row["band_code"],
            row["grid_type"], int(row["grid_level"]), str(row["grid_level"]), row["space_code"],
            row.get("topology_code"), row["time_bucket"], row["tile_uri"],
            row.get("tile_kind") or "logical_reference", _json(row.get("bbox")),
            row.get("width"), row.get("height"), row.get("byte_size"), row.get("checksum"),
            row.get("status") or "ready",
        )
    if kind == "indexes":
        return (
            row["output_id"], dataset_id, output_version, row.get("tile_output_id"),
            row["source_asset_id"], row["band_code"], row.get("acquisition_time"),
            row["time_bucket"], row["grid_type"], int(row["grid_level"]), str(row["grid_level"]),
            row.get("topology_code"), row["space_code"], row["st_code"],
            row.get("window_col_off"), row.get("window_row_off"),
            row.get("window_width"), row.get("window_height"),
            row["value_ref_uri"], _json(row.get("attributes"), {}),
        )
    raise ValueError(f"unsupported logical chunk row kind: {kind}")


def group_chunk_rows(rows: list[dict[str, Any]]) -> dict[str, dict[str, dict[str, Any]]]:
    """Group chunk rows by kind, keeping the first row per output_id.

    The previous promote used ``DISTINCT ON (output_id) ... ORDER BY output_id,
    chunk_id, row_number``, which keeps the first occurrence as well.
    """
    grouped: dict[str, dict[str, dict[str, Any]]] = {}
    for item in rows:
        kind = str(item["kind"])
        if kind not in TARGET_COLUMNS:
            raise ValueError(f"unsupported logical chunk row kind: {kind}")
        grouped.setdefault(kind, {}).setdefault(str(item["row"]["output_id"]), item["row"])
    return grouped


def merge_temp_table(
    cursor: Any,
    connection: Any,
    *,
    table: str,
    columns: tuple[str, ...],
    temp_table: str,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> int:
    """One set-based ``INSERT ... WHERE NOT EXISTS`` from a session TEMP table.

    Each attempt runs inside a savepoint so a unique violation rolls back only the
    failed INSERT while keeping the transaction (and its shared version-row lock)
    alive for the retry.  ``connection`` is kept in the signature for callers.
    """
    del connection
    names = ", ".join(columns)
    statement = (
        f"INSERT INTO {table} ({names}) SELECT {names} FROM {temp_table} incoming "
        f"WHERE NOT EXISTS (SELECT 1 FROM {table} target WHERE target.output_id = incoming.output_id)"
    )
    savepoint = f"merge_{table}"
    for attempt in range(1, max_attempts + 1):
        cursor.execute(f"SAVEPOINT {savepoint}")
        try:
            cursor.execute(statement)
            inserted = max(int(cursor.rowcount or 0), 0)
            cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
            return inserted
        except UniqueViolation:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
            cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
            if attempt >= max_attempts:
                raise
    return 0


def write_chunk_rows(
    *,
    dsn: str,
    dataset_id: str,
    output_version: str,
    rows: list[dict[str, Any]],
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    task_id: str | None = None,
) -> dict[str, int]:
    """Write one chunk's rows into the target tables, returning inserted counts."""
    grouped = group_chunk_rows(rows)
    inserted = {kind: 0 for kind in WRITE_ORDER}
    if not any(grouped.values()):
        return inserted
    import psycopg

    from cube_split.jobs.logical_chunk_checkpoint import check_business_status

    def _write(connection: Any, created_temps: set[str]) -> dict[str, int]:
        written = {kind: 0 for kind in WRITE_ORDER}
        # One transaction holds the shared version-row lock until all target rows
        # commit; merge retries use savepoints so the TEMP table survives them.
        connection.autocommit = False
        with connection.cursor() as cursor:
            check_business_status(
                cursor,
                dataset_id=dataset_id,
                output_version=output_version,
                task_id=task_id,
                lock=True,
            )
            cursor.execute(f"SET statement_timeout='{STATEMENT_TIMEOUT}'")
            cursor.execute("SET LOCAL synchronous_commit = off")
            for kind in WRITE_ORDER:
                chunk_rows = grouped.get(kind)
                if not chunk_rows:
                    continue
                table, columns = TARGET_COLUMNS[kind]
                names = ", ".join(columns)
                temp_table = f"tmp_chunk_{kind}"
                # OpenGauss cannot parse CREATE TEMP TABLE ... AS SELECT under
                # IF NOT EXISTS; LIKE + TRUNCATE lets a reused connection keep
                # the session TEMP table without catalog churn or duplicates.
                if temp_table not in created_temps:
                    cursor.execute(
                        f"CREATE TEMP TABLE IF NOT EXISTS {temp_table} (LIKE {table} INCLUDING DEFAULTS)"
                    )
                    created_temps.add(temp_table)
                else:
                    cursor.execute(f"TRUNCATE {temp_table}")
                values = [row_values(kind, row, dataset_id, output_version) for row in chunk_rows.values()]
                with cursor.copy(f"COPY {temp_table} ({names}) FROM STDIN") as copy:
                    for value in values:
                        copy.write_row(value)
                written[kind] = merge_temp_table(
                    cursor, connection, table=table, columns=columns,
                    temp_table=temp_table, max_attempts=max_attempts,
                )
        connection.commit()
        return written

    for attempt in range(2):
        connection, created_temps = _cached_connection(psycopg, dsn)
        try:
            written = _write(connection, created_temps)
            _touch_connection_last_used(connection)
            return written
        except (OperationalError, InterfaceError):
            _discard_connection(connection)
            if attempt == 1:
                raise
        except BaseException:
            # Never leave a pooled connection in an aborted transaction state,
            # and clear temp-table tracking in case CREATE TEMP TABLE rolled back.
            created_temps.clear()
            try:
                connection.rollback()
            except Exception:  # noqa: BLE001 - discard a connection that cannot rollback
                _discard_connection(connection)
            raise
    return inserted
