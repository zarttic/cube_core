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
the same boundary cell.  Each kind first attempts an optimistic direct ``COPY``
into the target table inside a savepoint so non-conflicting chunks avoid the
per-chunk ``CREATE TEMP TABLE`` + anti-join ``INSERT`` overhead.  If a
``UniqueViolation`` occurs (boundary cell overlap or retry replay), the savepoint
rolls back and falls back to a session-local TEMP table merged with
``INSERT ... SELECT ... WHERE NOT EXISTS`` with bounded retries.
"""

from __future__ import annotations

import json
from typing import Any

from psycopg.errors import UniqueViolation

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
WRITE_ORDER: tuple[str, ...] = ("grid_cells", "tiles", "indexes")

DEFAULT_MAX_ATTEMPTS = 3
STATEMENT_TIMEOUT = "1800s"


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


def _write_kind_rows(
    cursor: Any,
    connection: Any,
    *,
    kind: str,
    table: str,
    columns: tuple[str, ...],
    values: list[tuple[Any, ...]],
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> int:
    """Optimistically COPY directly into ``table``, falling back to TEMP merge on conflict."""
    names = ", ".join(columns)
    savepoint = f"logical_direct_{kind}"
    cursor.execute(f"SAVEPOINT {savepoint}")
    try:
        with cursor.copy(f"COPY {table} ({names}) FROM STDIN") as copy:
            for value in values:
                copy.write_row(value)
        cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
        return len(values)
    except UniqueViolation:
        cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
        cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
        temp_table = f"tmp_chunk_{kind}"
        cursor.execute(
            f"CREATE TEMP TABLE {temp_table} AS SELECT {names} FROM {table} WHERE 1 = 0"
        )
        with cursor.copy(f"COPY {temp_table} ({names}) FROM STDIN") as copy:
            for value in values:
                copy.write_row(value)
        return merge_temp_table(
            cursor,
            connection,
            table=table,
            columns=columns,
            temp_table=temp_table,
            max_attempts=max_attempts,
        )
    except Exception:
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
            cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
        except Exception:
            pass
        raise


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

    with psycopg.connect(dsn, client_encoding="UTF8") as connection:
        # One transaction holds the shared version-row lock until all target rows
        # commit; direct COPY and fallback merge retries use savepoints so the
        # transaction and lock stay alive on UniqueViolation.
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
            for kind in WRITE_ORDER:
                chunk_rows = grouped.get(kind)
                if not chunk_rows:
                    continue
                table, columns = TARGET_COLUMNS[kind]
                values = [row_values(kind, row, dataset_id, output_version) for row in chunk_rows.values()]
                inserted[kind] = _write_kind_rows(
                    cursor,
                    connection,
                    kind=kind,
                    table=table,
                    columns=columns,
                    values=values,
                    max_attempts=max_attempts,
                )
        connection.commit()
    return inserted
