"""Resumable checkpoints and write fencing for immutable logical chunks.

The checkpoint travels as metadata on the uploaded chunk object itself.  Recovery
downloads and verifies that object content, then replays the idempotent database
write (a repeated write reports zero inserted rows) instead of keeping a local
commit cache that could outlive a database cleanup.

Write fencing reads the partition domain tables when they exist.  Missing domain
tables (standalone CLI/test installations) are allowed; a domain table that exists
but has no output-version row, or is not ``staging``, rejects the write.
"""

from __future__ import annotations

import json
from hashlib import sha256
from typing import Any

from cube_split import runtime_config
from cube_split.jobs.logical_chunk_codec import decode_logical_chunk_rows

CHECKPOINT_SCHEMA_VERSION = 1
CHECKPOINT_METADATA_KEY = "logical-chunk-checkpoint"
_MISSING_OBJECT_CODES = {"NoSuchKey", "NoSuchObject", "ResourceNotFound"}
_ACTIVE_ATTEMPT_STATUSES = {"queued", "running", "retrying"}
_PUBLISHED_STATUSES = ("publishing", "active", "withdrawing")


class LogicalChunkWriteFenceError(RuntimeError):
    """Raised when a cancelled, failed or published version must not be written."""


def _stable_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def _selected_bands(dataset: dict[str, Any], asset_id: Any) -> list[dict[str, Any]]:
    raw_bands = dataset.get("bands")
    if not isinstance(raw_bands, list):
        return []
    selected = [
        band for band in raw_bands
        if isinstance(band, dict) and (asset_id is None or band.get("source_asset_id") == asset_id)
    ]
    return sorted(selected, key=_stable_json)


def _normalized_bands(bands: list[dict[str, Any]]) -> list[dict[str, Any]]:
    normalized = []
    for band in bands:
        attrs = band.get("attributes") if isinstance(band.get("attributes"), dict) else {}
        normalized.append({
            "source_asset_id": band.get("source_asset_id"),
            "band_code": band.get("band_code"),
            "band_unit_id": attrs.get("band_unit_id") or "",
        })
    return normalized


def chunk_input_fingerprint(value: dict[str, Any]) -> str:
    """Fingerprint every input that can change a planned chunk's content."""
    dataset = value.get("dataset") if isinstance(value.get("dataset"), dict) else {}
    asset = value.get("asset") if isinstance(value.get("asset"), dict) else {}
    asset_id = asset.get("source_asset_id")
    asset_fields = {
        key: asset.get(key)
        for key in (
            "source_asset_id",
            "bbox",
            "time_start",
            "time_end",
            "cog_uri",
            "source_uri",
            "crs",
            "checksum",
            "source_kind",
            "source_format",
            "attributes",
        )
        if key in asset
    }
    identity = {
        "dataset_id": dataset.get("dataset_id"),
        "output_version": value.get("output_version"),
        "grid_type": value.get("grid_type"),
        "requested_grid_level": value.get("requested_grid_level"),
        "cover_mode": value.get("cover_mode"),
        "time_granularity": value.get("time_granularity"),
        "asset": asset_fields,
        "bands": _normalized_bands(_selected_bands(dataset, asset_id)),
        "shard_id": value.get("shard_id"),
        "shards": value.get("shards"),
        "planned_cells": value.get("planned_cells"),
    }
    return sha256(_stable_json(identity).encode("utf-8")).hexdigest()


def build_checkpoint_record(
    *,
    value: dict[str, Any],
    chunk_id: str,
    checksum: str,
    byte_size: int,
    counts: dict[str, int],
    timing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    dataset = value.get("dataset") if isinstance(value.get("dataset"), dict) else {}
    return {
        "schema_version": CHECKPOINT_SCHEMA_VERSION,
        "dataset_id": str(dataset.get("dataset_id") or ""),
        "output_version": str(value.get("output_version") or ""),
        "chunk_id": str(chunk_id),
        "input_fingerprint": chunk_input_fingerprint(value),
        "checksum": str(checksum),
        "byte_size": int(byte_size),
        "grid_cell_count": int(counts.get("grid_cells") or 0),
        "tile_count": int(counts.get("tiles") or 0),
        "index_count": int(counts.get("indexes") or 0),
        "timing": timing,
    }


def checkpoint_object_metadata(record: dict[str, Any]) -> dict[str, str]:
    """Metadata attached to the immutable chunk object itself (no sidecar object)."""
    return {
        "checksum-sha256": str(record["checksum"]),
        CHECKPOINT_METADATA_KEY: json.dumps(
            record, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str,
        ),
    }


def _metadata_text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("latin-1")
    return str(value)


def normalize_metadata(metadata: Any) -> dict[str, str]:
    """Normalize MinIO's HTTPHeaderDict (or any Mapping-like metadata)."""
    items = getattr(metadata, "items", None)
    if not callable(items):
        return {}
    return {
        _metadata_text(name).lower(): _metadata_text(value)
        for name, value in items()
    }


def _metadata_value(metadata: dict[str, str], name: str) -> str | None:
    for candidate in (name, f"x-amz-meta-{name}"):
        value = metadata.get(candidate)
        if value:
            return value
    return None


def parse_checkpoint_metadata(metadata: Any) -> dict[str, Any] | None:
    normalized = normalize_metadata(metadata)
    raw = _metadata_value(normalized, CHECKPOINT_METADATA_KEY)
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _checkpoint_counts(record: dict[str, Any]) -> dict[str, int]:
    return {
        "grid_cells": int(record.get("grid_cell_count") or 0),
        "tiles": int(record.get("tile_count") or 0),
        "indexes": int(record.get("index_count") or 0),
    }


def _record_matches_input(
    record: dict[str, Any] | None,
    *,
    value: dict[str, Any],
    chunk_id: str,
    fingerprint: str,
) -> bool:
    if not isinstance(record, dict):
        return False
    if record.get("schema_version") != CHECKPOINT_SCHEMA_VERSION:
        return False
    dataset = value.get("dataset") if isinstance(value.get("dataset"), dict) else {}
    if str(record.get("dataset_id") or "") != str(dataset.get("dataset_id") or ""):
        return False
    if str(record.get("output_version") or "") != str(value.get("output_version") or ""):
        return False
    if str(record.get("chunk_id") or "") != str(chunk_id):
        return False
    if str(record.get("input_fingerprint") or "") != fingerprint:
        return False
    checksum = str(record.get("checksum") or "")
    if len(checksum) != 64:
        return False
    try:
        int(record.get("byte_size"))
        _checkpoint_counts(record)
    except (TypeError, ValueError):
        return False
    return True


def read_object_bytes(client: Any, bucket: str, key: str) -> bytes:
    response = client.get_object(bucket, key)
    try:
        data = response.read() if hasattr(response, "read") else response
    finally:
        close = getattr(response, "close", None)
        if callable(close):
            close()
        release = getattr(response, "release_conn", None)
        if callable(release):
            release()
    if isinstance(data, str):
        data = data.encode("utf-8")
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise RuntimeError("logical chunk object content is not bytes")
    return bytes(data)


def _validate_object_content(
    *,
    body: bytes,
    record: dict[str, Any],
    key: str,
    stat: Any,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    checksum = str(record.get("checksum") or "")
    byte_size = int(record.get("byte_size") or -1)
    actual_checksum = sha256(body).hexdigest()
    stat_size = int(getattr(stat, "size", -1))
    metadata = normalize_metadata(getattr(stat, "metadata", None))
    metadata_checksum = _metadata_value(metadata, "checksum-sha256")
    if (
        actual_checksum != checksum
        or byte_size != len(body)
        or (stat_size >= 0 and stat_size != len(body))
        or (metadata_checksum is not None and metadata_checksum != actual_checksum)
    ):
        raise RuntimeError(f"logical chunk checkpoint content verification failed: {key}")
    try:
        rows, counts = decode_logical_chunk_rows(body)
    except (ValueError, OSError, UnicodeError) as exc:
        raise RuntimeError(f"logical chunk checkpoint content verification failed: {key}") from exc
    if counts != _checkpoint_counts(record):
        raise RuntimeError(f"logical chunk checkpoint content verification failed: {key}")
    return rows, counts


def recover_existing_chunk(
    client: Any,
    *,
    bucket: str,
    key: str,
    value: dict[str, Any],
    chunk_id: str,
    stat: Any,
) -> dict[str, Any] | None:
    """Recover a previously uploaded chunk from verified object content.

    Returns ``None`` when the object carries no matching checkpoint, so the caller
    recomputes instead of reusing content from another input or version.
    """
    fingerprint = chunk_input_fingerprint(value)
    metadata_checkpoint = parse_checkpoint_metadata(getattr(stat, "metadata", None))
    if not _record_matches_input(
        metadata_checkpoint, value=value, chunk_id=chunk_id, fingerprint=fingerprint,
    ):
        return None
    record = metadata_checkpoint
    metadata = normalize_metadata(getattr(stat, "metadata", None))
    expected_checksum = str(record.get("checksum") or "")
    stat_checksum = _metadata_value(metadata, "checksum-sha256")
    if stat_checksum is not None and stat_checksum != expected_checksum:
        raise RuntimeError(f"logical chunk checkpoint content verification failed: {key}")
    body = read_object_bytes(client, bucket, key)
    rows, counts = _validate_object_content(body=body, record=record, key=key, stat=stat)
    return {
        "rows": rows,
        "counts": counts,
        "checksum": expected_checksum,
        "byte_size": len(body),
    }


def _row_status(row: Any) -> str | None:
    if row is None:
        return None
    if isinstance(row, dict):
        if "status" in row:
            return str(row["status"]) if row["status"] is not None else None
        values = list(row.values())
        return str(values[0]) if values and values[0] is not None else None
    if isinstance(row, (tuple, list)):
        return str(row[0]) if row and row[0] is not None else None
    return str(row)


def _table_exists(cursor: Any, table: str) -> bool:
    cursor.execute(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = current_schema() AND table_name = %s LIMIT 1",
        (table,),
    )
    return cursor.fetchone() is not None


def check_business_status(
    cursor: Any,
    *,
    dataset_id: str,
    output_version: str,
    task_id: str | None = None,
    lock: bool = False,
) -> None:
    """Reject late writes once the version/attempt is cancelled, failed or published.

    With ``lock=True`` the staging output-version row is held with ``FOR SHARE``
    until the caller's transaction ends, serializing against completion/failure
    (which lock the same row ``FOR UPDATE``).
    """
    if not _table_exists(cursor, "partition_output_versions"):
        return

    lock_sql = " FOR SHARE" if lock else ""
    cursor.execute(
        "SELECT status FROM partition_output_versions "
        f"WHERE dataset_id=%s AND output_version=%s{lock_sql}",
        (dataset_id, output_version),
    )
    status_row = cursor.fetchone()
    if status_row is None:
        raise LogicalChunkWriteFenceError(
            f"late logical chunk write rejected: output version does not exist: {dataset_id}/{output_version}"
        )
    status = _row_status(status_row)
    if status is None or status.strip().lower() != "staging":
        raise LogicalChunkWriteFenceError(
            f"late logical chunk write rejected: output version {dataset_id}/{output_version} is {status}"
        )

    if _table_exists(cursor, "partition_publications"):
        placeholders = ",".join(["%s"] * len(_PUBLISHED_STATUSES))
        cursor.execute(
            "SELECT 1 FROM partition_publications WHERE dataset_id=%s AND output_version=%s "
            f"AND status IN ({placeholders}) LIMIT 1",
            (dataset_id, output_version, *_PUBLISHED_STATUSES),
        )
        if cursor.fetchone() is not None:
            raise LogicalChunkWriteFenceError(
                f"late logical chunk write rejected: output version {dataset_id}/{output_version} is published"
            )

    if task_id and _table_exists(cursor, "partition_job_attempts"):
        candidates = [str(task_id)]
        base = str(task_id).split(":", 1)[0]
        if base and base not in candidates:
            candidates.append(base)
        attempt_status = None
        attempt_task = None
        for candidate in candidates:
            cursor.execute(
                "SELECT status FROM partition_job_attempts WHERE task_id=%s",
                (candidate,),
            )
            attempt_row = cursor.fetchone()
            if attempt_row is not None:
                attempt_status = _row_status(attempt_row)
                attempt_task = candidate
                break
        if attempt_status is None:
            raise LogicalChunkWriteFenceError(
                f"late logical chunk write rejected: partition attempt does not exist: {task_id}"
            )
        if attempt_status.strip().lower() not in _ACTIVE_ATTEMPT_STATUSES:
            raise LogicalChunkWriteFenceError(
                f"late logical chunk write rejected: task {attempt_task} is {attempt_status}"
            )


def assert_chunk_write_allowed(
    *,
    dataset_id: str,
    output_version: str,
    task_id: str | None = None,
    dsn: str | None = None,
) -> None:
    """Early write-fence check; connection and SQL errors propagate as rejection."""
    if not dataset_id or not output_version:
        return
    resolved_dsn = str(dsn or runtime_config.postgres_dsn() or "").strip()
    if not resolved_dsn:
        return
    import psycopg

    with psycopg.connect(resolved_dsn, client_encoding="UTF8") as connection:
        with connection.cursor() as cursor:
            check_business_status(
                cursor,
                dataset_id=dataset_id,
                output_version=output_version,
                task_id=task_id,
            )


def is_missing_object_error(exc: BaseException) -> bool:
    return str(getattr(exc, "code", "") or "") in _MISSING_OBJECT_CODES
