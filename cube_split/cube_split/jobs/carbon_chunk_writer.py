"""Direct, per-band carbon chunk writer for sharded carbon workflows.

Carbon observations can produce millions of tiles/indexes per scene.  Sending
those rows back to the web driver as JSON is the bottleneck this module avoids:
the Ray worker merges its own slice, writes ``partition_tiles`` and
``partition_indexes`` directly (version-fenced), uploads one compact immutable
MinIO chunk per band containing only those rows, and returns a compact
descriptor plus per-band grid-cell summary rows to the driver.

The uploaded object uses the existing logical-chunk JSONL/gzip layout and path
prefix (``partition/{dataset}/versions/{version}/logical-chunks/``), so the
existing MinIO chunk verification helpers can stream and verify it unchanged.
Each chunk is paired with a compact immutable rows manifest
(``{chunk_id}.manifest.jsonl.gz``) holding only per-row identity, key
association fields and the canonical row SHA-256, allowing publication-time
validation without streaming the full row JSON back through the driver.
``grid_cell_count`` is always zero in the descriptor because grid cells are not
stored in the object; ``complete_output`` writes the driver-merged summary rows
inside the same transaction that publishes the version.
"""

from __future__ import annotations

import json
from hashlib import sha256
from typing import Any
from uuid import uuid4

from psycopg.errors import UniqueViolation

from cube_split import runtime_config
from cube_split.jobs.logical_chunk_checkpoint import (
    assert_chunk_write_allowed,
    check_business_status,
    is_missing_object_error,
    normalize_metadata,
    read_object_bytes,
)
from cube_split.jobs.logical_chunk_codec import (
    compress_logical_chunk,
    serialize_logical_chunk_rows,
)
from cube_split.jobs.logical_row_writer import TARGET_COLUMNS, row_values

CARBON_DIRECT_MANIFEST_VERSION = 1
CARBON_DIRECT_MANIFEST_KEY = "carbon-chunk-manifest"
CARBON_MANIFEST_RECEIPT_KEY = "carbon-rows-manifest"
CARBON_DIRECT_KINDS = ("tiles", "indexes")
CARBON_DIRECT_WRITE_ORDER = ("tiles", "indexes")
_DEFAULT_MAX_ATTEMPTS = 3
_STATEMENT_TIMEOUT = "1800s"
_MISSING_BAND_ERROR = "carbon chunk band is not selected for the source asset"


class CarbonChunkConflictError(RuntimeError):
    """Raised when immutable chunk content or a direct-written row conflicts."""


def _source_asset(value: dict[str, Any]) -> dict[str, Any]:
    dataset = value.get("dataset")
    if not isinstance(dataset, dict):
        raise ValueError("carbon chunk task value is missing dataset")
    dataset_id = str(dataset.get("dataset_id") or "")
    if not dataset_id:
        raise ValueError("carbon chunk task value is missing dataset_id")
    assets = dataset.get("assets")
    if not isinstance(assets, list) or len(assets) != 1 or not isinstance(assets[0], dict):
        raise ValueError("carbon direct chunks require exactly one source asset")
    source_asset_id = str(assets[0].get("source_asset_id") or "")
    if not source_asset_id:
        raise ValueError("carbon chunk source asset is missing source_asset_id")
    return assets[0]


def _dataset_id(value: dict[str, Any]) -> str:
    return str(value["dataset"]["dataset_id"])


def _output_version(value: dict[str, Any]) -> str:
    version = str(value.get("output_version") or "")
    if not version:
        raise ValueError("carbon chunk task value is missing output_version")
    return version


def _slice_bounds(value: dict[str, Any]) -> list[int] | None:
    """Normalize the optional half-open raw-observation range."""
    raw = value.get("_carbon_slice")
    if raw is None:
        return None
    if not isinstance(raw, (list, tuple)) or len(raw) != 2:
        raise ValueError("_carbon_slice must be a (start, stop) pair")
    start, stop = raw
    if isinstance(start, bool) or isinstance(stop, bool) or not isinstance(start, int) or not isinstance(stop, int):
        raise ValueError("_carbon_slice bounds must be integers")
    if start < 0 or start > stop:
        raise ValueError("_carbon_slice must satisfy 0 <= start <= stop")
    return [start, stop]


def _requested_bands(value: dict[str, Any], source: dict[str, Any]) -> list[str]:
    dataset = value["dataset"]
    raw_bands = dataset.get("bands")
    if not isinstance(raw_bands, list) or not raw_bands:
        raise ValueError("carbon chunk task value has no bands")
    source_id = str(source["source_asset_id"])
    ordered: list[str] = []
    for band in raw_bands:
        if not isinstance(band, dict):
            raise ValueError("carbon band entry must be an object")
        if "source_asset_id" in band and str(band.get("source_asset_id")) != source_id:
            continue
        code = str(band.get("band_code") or "")
        if not code:
            raise ValueError("carbon band entry is missing band_code")
        if code not in ordered:
            ordered.append(code)
    if not ordered:
        raise ValueError("carbon chunk task value has no bands for the source asset")
    return ordered


def carbon_chunk_id(value: dict[str, Any], band_code: str) -> str:
    """Return the stable immutable chunk id for one source/band/slice.

    The identity includes the output version, source identity, band and the raw
    observation slice bounds.  ``task_id`` is deliberately excluded so retries of
    the same version map onto the same immutable object.
    """
    source = _source_asset(value)
    bands = _requested_bands(value, source)
    code = str(band_code or "")
    if not code:
        raise ValueError("carbon chunk id requires band_code")
    if code not in bands:
        raise ValueError(_MISSING_BAND_ERROR)
    dataset = value["dataset"]
    identity = {
        "schema_version": CARBON_DIRECT_MANIFEST_VERSION,
        "dataset_id": _dataset_id(value),
        "output_version": _output_version(value),
        "source_asset_id": str(source["source_asset_id"]),
        "source_uri": str(source.get("source_uri") or source.get("cog_uri") or ""),
        "source_checksum": str(source.get("checksum") or ""),
        "source_format": str(source.get("source_format") or ""),
        "band_code": code,
        "slice": _slice_bounds(value),
        "grid_type": str(value.get("grid_type") or ""),
        "requested_grid_level": value.get("requested_grid_level"),
        "time_granularity": str(value.get("time_granularity") or ""),
        "product_type": str(dataset.get("product_type") or ""),
        "max_observations": value.get("max_observations"),
        "max_cells_per_asset": value.get("max_cells_per_asset"),
    }
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(canonical.encode("utf-8")).hexdigest()[:32]


def _normalized_topology_code(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return None if text == "" else text


def _cell_identity(row: dict[str, Any]) -> tuple[Any, ...]:
    try:
        level: Any = int(row.get("grid_level") or 0)
    except (TypeError, ValueError):
        level = row.get("grid_level")
    return (
        row.get("grid_type"),
        level,
        row.get("space_code"),
        _normalized_topology_code(row.get("topology_code")),
    )


def _cell_static(row: dict[str, Any]) -> dict[str, Any]:
    static = {
        key: value for key, value in row.items()
        if key not in ("tile_count", "index_count")
    }
    identity = _cell_identity(row)
    static["grid_level"] = identity[1]
    static["topology_code"] = identity[3]
    return static


def _dedupe_rows(
    rows: Any,
    *,
    kind: str,
    source_id: str,
    allowed_bands: list[str],
    by_band: dict[str, dict[str, dict[str, Any]]],
) -> None:
    if rows is None:
        return
    if not isinstance(rows, list):
        raise TypeError(f"carbon {kind} rows must be a list")
    allowed = set(allowed_bands)
    for row in rows:
        if not isinstance(row, dict):
            raise TypeError(f"carbon {kind} row must be a dict")
        output_id = row.get("output_id")
        if not isinstance(output_id, str) or not output_id:
            raise ValueError(f"carbon {kind} row is missing output_id")
        band_code = str(row.get("band_code") or "")
        if band_code not in allowed:
            raise ValueError(f"carbon {kind} row has unexpected band_code: {band_code!r}")
        if str(row.get("source_asset_id") or "") != source_id:
            raise ValueError(f"carbon {kind} row has unexpected source_asset_id: {row.get('source_asset_id')!r}")
        bucket = by_band[band_code]
        existing = bucket.get(output_id)
        if existing is not None:
            if existing != row:
                raise CarbonChunkConflictError(
                    f"conflicting carbon {kind} output_id in worker result: {output_id}"
                )
            continue
        bucket[output_id] = row


def _dedupe_cells(grid_cells: Any) -> tuple[list[dict[str, Any]], dict[tuple[Any, ...], dict[str, Any]]]:
    if grid_cells is None:
        cells: list[dict[str, Any]] = []
    elif isinstance(grid_cells, list):
        cells = grid_cells
    else:
        raise TypeError("carbon grid_cells rows must be a list")
    ordered: list[dict[str, Any]] = []
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for cell in cells:
        if not isinstance(cell, dict):
            raise TypeError("carbon grid_cells row must be a dict")
        if not str(cell.get("output_id") or ""):
            raise ValueError("carbon grid_cells row is missing output_id")
        key = _cell_identity(cell)
        existing = by_key.get(key)
        if existing is not None:
            if _cell_static(existing) != _cell_static(cell):
                raise CarbonChunkConflictError(
                    f"conflicting carbon grid_cells duplicate cell: {key}"
                )
            continue
        by_key[key] = cell
        ordered.append(cell)
    return ordered, by_key


def _prepare_bands(
    value: dict[str, Any],
    result: dict[str, Any],
) -> tuple[
    list[str],
    dict[str, dict[str, dict[str, Any]]],
    dict[str, dict[str, dict[str, Any]]],
    list[dict[str, Any]],
    dict[tuple[Any, ...], dict[str, Any]],
]:
    source = _source_asset(value)
    source_id = str(source["source_asset_id"])
    bands = _requested_bands(value, source)
    dataset_id = _dataset_id(value)
    version = _output_version(value)
    if "dataset_id" in result and result.get("dataset_id") is not None and str(result.get("dataset_id")) != dataset_id:
        raise ValueError("carbon worker result dataset_id does not match task value")
    if "output_version" in result and result.get("output_version") is not None and str(result.get("output_version")) != version:
        raise ValueError("carbon worker result output_version does not match task value")

    tiles_by_band: dict[str, dict[str, dict[str, Any]]] = {code: {} for code in bands}
    indexes_by_band: dict[str, dict[str, dict[str, Any]]] = {code: {} for code in bands}
    _dedupe_rows(
        result.get("tiles"), kind="tiles", source_id=source_id,
        allowed_bands=bands, by_band=tiles_by_band,
    )
    _dedupe_rows(
        result.get("indexes"), kind="indexes", source_id=source_id,
        allowed_bands=bands, by_band=indexes_by_band,
    )
    cells, cell_map = _dedupe_cells(result.get("grid_cells"))
    for kind, by_band in (("tiles", tiles_by_band), ("indexes", indexes_by_band)):
        for code in bands:
            for row in by_band[code].values():
                if _cell_identity(row) not in cell_map:
                    raise ValueError(
                        f"carbon {kind} row references a cell missing from grid_cells: {row.get('output_id')}"
                    )
    return bands, tiles_by_band, indexes_by_band, cells, cell_map


def _band_grid_cells(
    cells: list[dict[str, Any]],
    cell_map: dict[tuple[Any, ...], dict[str, Any]],
    *,
    tiles: dict[str, dict[str, Any]],
    indexes: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return this band's deduplicated cell summaries with real per-band counts."""
    tile_counts: dict[tuple[Any, ...], int] = {}
    index_counts: dict[tuple[Any, ...], int] = {}
    for row in tiles.values():
        key = _cell_identity(row)
        tile_counts[key] = tile_counts.get(key, 0) + 1
    for row in indexes.values():
        key = _cell_identity(row)
        index_counts[key] = index_counts.get(key, 0) + 1
    summary: list[dict[str, Any]] = []
    for cell in cells:
        key = _cell_identity(cell)
        if key not in cell_map:
            continue
        item = dict(cell)
        item["tile_count"] = tile_counts.get(key, 0)
        item["index_count"] = index_counts.get(key, 0)
        summary.append(item)
    return summary


def _metadata_value(metadata: dict[str, str], name: str) -> str | None:
    for candidate in (name, f"x-amz-meta-{name}"):
        value = metadata.get(candidate)
        if value:
            return value
    return None


def _object_key(dataset_id: str, output_version: str, chunk_id: str) -> str:
    return f"partition/{dataset_id}/versions/{output_version}/logical-chunks/{chunk_id}.jsonl.gz"


def _manifest_object_key(dataset_id: str, output_version: str, chunk_id: str) -> str:
    return f"partition/{dataset_id}/versions/{output_version}/logical-chunks/{chunk_id}.manifest.jsonl.gz"


def _row_digest(row: dict[str, Any]) -> str:
    canonical = json.dumps(row, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    return sha256(canonical.encode("utf-8")).hexdigest()


def _manifest_record(item: dict[str, Any]) -> dict[str, Any]:
    kind = str(item.get("kind") or "")
    row = item.get("row")
    if kind not in CARBON_DIRECT_KINDS or not isinstance(row, dict):
        raise ValueError("carbon manifest row is invalid")
    for field in ("output_id", "source_asset_id", "band_code", "grid_type", "space_code", "time_bucket"):
        if row.get(field) is None or str(row.get(field)) == "":
            raise ValueError(f"carbon {kind} row is missing {field} for manifest")
    if isinstance(row.get("grid_level"), bool):
        raise ValueError(f"carbon {kind} row has invalid grid_level for manifest")
    try:
        grid_level = int(row["grid_level"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"carbon {kind} row has invalid grid_level for manifest") from exc
    topology = row.get("topology_code")
    if topology is not None and not isinstance(topology, str):
        raise ValueError(f"carbon {kind} row has invalid topology_code for manifest")
    tile_output_id = row.get("tile_output_id")
    if tile_output_id is not None and not isinstance(tile_output_id, str):
        raise ValueError(f"carbon indexes row has invalid tile_output_id for manifest")
    if kind == "tiles" and tile_output_id is not None:
        raise ValueError("carbon tiles row must not set tile_output_id in manifest")
    return {
        "kind": kind,
        "output_id": str(row["output_id"]),
        "source_asset_id": str(row["source_asset_id"]),
        "band_code": str(row["band_code"]),
        "grid_type": str(row["grid_type"]),
        "grid_level": grid_level,
        "space_code": str(row["space_code"]),
        "topology_code": topology,
        "time_bucket": str(row["time_bucket"]),
        "tile_output_id": tile_output_id if kind == "indexes" else None,
        "row_sha256": _row_digest(row),
    }


def _build_manifest_body(rows: list[dict[str, Any]]) -> tuple[bytes, str]:
    """Encode the compact manifest and its aggregate row-digest commitment."""
    ordered = sorted(
        rows,
        key=lambda item: (str(item["kind"]), str(item["row"]["output_id"])),
    )
    records = [_manifest_record(item) for item in ordered]
    content = b"".join(
        json.dumps(
            record,
            separators=(",", ":"), ensure_ascii=False, sort_keys=True,
        ).encode("utf-8") + b"\n"
        for record in records
    )
    rows_sha256 = sha256(
        "".join(
            f"{record['kind']}:{record['output_id']}:{record['row_sha256']}\n"
            for record in records
        ).encode("utf-8")
    ).hexdigest()
    return compress_logical_chunk(content), rows_sha256


def _build_chunk(
    *,
    value: dict[str, Any],
    band_code: str,
    rows: list[dict[str, Any]],
    slice_bounds: list[int] | None,
    source: dict[str, Any],
) -> tuple[
    dict[str, Any], bytes, dict[str, str], dict[str, Any],
    bytes, dict[str, str], dict[str, Any],
]:
    dataset_id = _dataset_id(value)
    version = _output_version(value)
    chunk_id = carbon_chunk_id(value, band_code)
    content = serialize_logical_chunk_rows(rows)
    body = compress_logical_chunk(content)
    checksum = sha256(body).hexdigest()
    tile_count = sum(item["kind"] == "tiles" for item in rows)
    index_count = sum(item["kind"] == "indexes" for item in rows)
    key = _object_key(dataset_id, version, chunk_id)
    manifest_body, rows_sha256 = _build_manifest_body(rows)
    manifest_checksum = sha256(manifest_body).hexdigest()
    manifest = {
        "schema_version": CARBON_DIRECT_MANIFEST_VERSION,
        "carbon_direct": True,
        "chunk_id": chunk_id,
        "dataset_id": dataset_id,
        "output_version": version,
        "source_asset_id": str(source["source_asset_id"]),
        "band_code": band_code,
        "slice": slice_bounds,
        "checksum": checksum,
        "byte_size": len(body),
        "grid_cell_count": 0,
        "tile_count": tile_count,
        "index_count": index_count,
        "rows_sha256": rows_sha256,
    }
    metadata = {
        "checksum-sha256": checksum,
        CARBON_DIRECT_MANIFEST_KEY: json.dumps(
            manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ),
    }
    descriptor = {
        "chunk_id": chunk_id,
        "object_uri": f"s3://{runtime_config.minio_settings().bucket}/{key}",
        "checksum": checksum,
        "byte_size": len(body),
        "grid_cell_count": 0,
        "tile_count": tile_count,
        "index_count": index_count,
        "inserted_counts": {
            "grid_cells": 0,
            "tiles": tile_count,
            "indexes": index_count,
        },
        "manifest_checksum": manifest_checksum,
        "carbon_direct": True,
    }
    manifest_metadata = {
        "checksum-sha256": manifest_checksum,
        CARBON_MANIFEST_RECEIPT_KEY: json.dumps(
            {
                "schema_version": CARBON_DIRECT_MANIFEST_VERSION,
                "kind": "carbon-rows-manifest",
                "carbon_direct": True,
                "chunk_id": chunk_id,
                "dataset_id": dataset_id,
                "output_version": version,
                "source_asset_id": str(source["source_asset_id"]),
                "band_code": band_code,
                "checksum": manifest_checksum,
                "byte_size": len(manifest_body),
                "row_count": len(rows),
                "tile_count": tile_count,
                "index_count": index_count,
                "rows_sha256": rows_sha256,
            },
            sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ),
    }
    manifest_receipt = json.loads(manifest_metadata[CARBON_MANIFEST_RECEIPT_KEY])
    return descriptor, body, metadata, manifest, manifest_body, manifest_metadata, manifest_receipt


def _verify_existing_chunk(
    client: Any,
    *,
    bucket: str,
    key: str,
    body: bytes,
    checksum: str,
    manifest: dict[str, Any],
    existing: Any,
    manifest_key: str = CARBON_DIRECT_MANIFEST_KEY,
) -> None:
    size = getattr(existing, "size", None)
    if size is not None and int(size) != len(body):
        raise CarbonChunkConflictError(f"immutable carbon chunk collision: {key}")
    metadata = normalize_metadata(getattr(existing, "metadata", None))
    existing_checksum = _metadata_value(metadata, "checksum-sha256")
    if existing_checksum is not None and existing_checksum != checksum:
        raise CarbonChunkConflictError(f"immutable carbon chunk collision: {key}")
    raw_manifest = _metadata_value(metadata, manifest_key)
    if raw_manifest is not None:
        try:
            parsed = json.loads(raw_manifest)
        except (TypeError, ValueError) as exc:
            raise CarbonChunkConflictError(f"immutable carbon chunk manifest is invalid: {key}") from exc
        if parsed != manifest:
            raise CarbonChunkConflictError(f"immutable carbon chunk collision: {key}")
    try:
        actual_body = read_object_bytes(client, bucket, key)
    except Exception as exc:  # noqa: BLE001 - missing/unreadable object must not be reused
        raise CarbonChunkConflictError(f"immutable carbon chunk verification failed: {key}") from exc
    if len(actual_body) != len(body) or sha256(actual_body).hexdigest() != checksum:
        raise CarbonChunkConflictError(f"immutable carbon chunk collision: {key}")


_CONDITIONAL_WRITE_REQUIRED = (
    "MinIO client does not support conditional PutObject (If-None-Match); "
    "refusing unconditional overwrite of an immutable carbon chunk"
)
_PRECONDITION_FAILED_CODES = {"PreconditionFailed", "ConditionalRequestConflict"}


def _put_object_if_absent(
    client: Any,
    *,
    bucket: str,
    key: str,
    body: bytes,
    metadata: dict[str, str],
) -> bool:
    """Create an immutable object atomically or fail closed.

    MinIO servers honor ``If-None-Match: *`` on PutObject; the public
    ``put_object`` helper does not expose extra headers, so use the client's
    single-PUT primitive directly.  A client without that primitive must fail
    rather than fall back to an unconditional overwrite.  Returns ``False`` when
    the key already exists (verified by the caller).
    """
    conditional_put = getattr(client, "_put_object", None)
    if not callable(conditional_put):
        raise RuntimeError(_CONDITIONAL_WRITE_REQUIRED)
    headers = {
        "Content-Type": "application/gzip",
        "If-None-Match": "*",
    }
    for name, value in metadata.items():
        headers[f"x-amz-meta-{str(name).lower()}"] = str(value)
    try:
        conditional_put(bucket, key, body, headers=headers)
        return True
    except Exception as exc:  # noqa: BLE001 - classify S3 precondition races
        if str(getattr(exc, "code", "") or "") not in _PRECONDITION_FAILED_CODES:
            raise
        return False


def _ensure_chunk_object(
    client: Any,
    *,
    bucket: str,
    key: str,
    body: bytes,
    checksum: str,
    metadata: dict[str, str],
    manifest: dict[str, Any],
    manifest_key: str = CARBON_DIRECT_MANIFEST_KEY,
) -> None:
    try:
        existing = client.stat_object(bucket, key)
    except Exception as exc:  # noqa: BLE001 - only missing objects are created
        if not is_missing_object_error(exc):
            raise
        existing = None
    if existing is not None:
        _verify_existing_chunk(
            client, bucket=bucket, key=key, body=body,
            checksum=checksum, manifest=manifest, existing=existing,
            manifest_key=manifest_key,
        )
        return
    if _put_object_if_absent(
        client, bucket=bucket, key=key, body=body, metadata=metadata,
    ):
        return
    # Another writer created the immutable key first; verify its exact content.
    try:
        existing = client.stat_object(bucket, key)
    except Exception as exc:  # noqa: BLE001 - object vanished or unreadable
        raise CarbonChunkConflictError(
            f"immutable carbon chunk verification failed: {key}"
        ) from exc
    _verify_existing_chunk(
        client, bucket=bucket, key=key, body=body,
        checksum=checksum, manifest=manifest, existing=existing,
        manifest_key=manifest_key,
    )


def _row_output_id(row: Any) -> str:
    if isinstance(row, dict):
        return str(row.get("output_id") or "")
    if isinstance(row, (tuple, list)) and row:
        return str(row[0])
    return str(row)


def _reconcile_target(
    cursor: Any,
    *,
    table: str,
    columns: tuple[str, ...],
    names: str,
    values: list[tuple[Any, ...]],
    max_attempts: int,
) -> int:
    """Compare conflicting incoming rows with existing rows, then insert missing.

    This path only runs after a direct ``COPY`` hit an existing unique key (a
    retry).  Identical rows are accepted idempotently; any changed column is
    rejected.  Concurrent writers may still race on the missing-row insert, so
    the comparison/insert loop is bounded and retried.
    """
    temp = f"tmp_carbon_{table}_{uuid4().hex[:12]}"
    try:
        cursor.execute(
            f"CREATE TEMP TABLE {temp} AS SELECT {names} FROM {table} WHERE 1 = 0"
        )
        with cursor.copy(f"COPY {temp} ({names}) FROM STDIN") as copy:
            for value in values:
                copy.write_row(value)
        distinct = " OR ".join(f"t.{column} IS DISTINCT FROM x.{column}" for column in columns)
        conflict_sql = (
            f"SELECT t.output_id FROM {temp} t JOIN {table} x ON x.output_id = t.output_id "
            f"WHERE {distinct} ORDER BY t.output_id LIMIT 5"
        )
        missing_count_sql = (
            f"SELECT count(*) FROM {temp} t "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table} x WHERE x.output_id = t.output_id)"
        )
        insert_missing = (
            f"INSERT INTO {table} ({names}) SELECT {names} FROM {temp} t "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table} x WHERE x.output_id = t.output_id)"
        )

        def assert_no_conflicts() -> None:
            cursor.execute(conflict_sql)
            conflicts = list(cursor.fetchall() or [])
            if conflicts:
                ids = ", ".join(_row_output_id(row) for row in conflicts)
                raise CarbonChunkConflictError(
                    f"immutable {table} row conflict with existing data: {ids}"
                )

        savepoint = f"carbon_reconcile_{table}"
        for _attempt in range(max_attempts):
            assert_no_conflicts()
            cursor.execute(f"SAVEPOINT {savepoint}")
            try:
                cursor.execute(insert_missing)
                inserted = max(int(cursor.rowcount or 0), 0)
                cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
            except UniqueViolation:
                cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
                continue
            except Exception:
                cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
                raise
            # A concurrent writer may commit a same-key/different-row between our
            # conflict check and INSERT; ``WHERE NOT EXISTS`` then skips the row
            # without raising, so re-check both conflicts and missing rows.
            assert_no_conflicts()
            cursor.execute(missing_count_sql)
            remaining = int(cursor.fetchone()[0] or 0)
            if remaining == 0:
                return inserted
        raise CarbonChunkConflictError(f"immutable {table} rows changed while reconciling")
    finally:
        try:
            cursor.execute(f"DROP TABLE IF EXISTS {temp}")
        except Exception:
            pass


def _write_kind(
    cursor: Any,
    *,
    kind: str,
    rows: list[dict[str, Any]],
    dataset_id: str,
    output_version: str,
    max_attempts: int = _DEFAULT_MAX_ATTEMPTS,
) -> int:
    if not rows:
        return 0
    table, columns = TARGET_COLUMNS[kind]
    names = ", ".join(columns)
    values = [row_values(kind, row, dataset_id, output_version) for row in rows]
    savepoint = f"carbon_direct_{kind}"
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
        return _reconcile_target(
            cursor,
            table=table,
            columns=columns,
            names=names,
            values=values,
            max_attempts=max_attempts,
        )
    except Exception:
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
            cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
        except Exception:
            pass
        raise


def _write_direct_rows(
    *,
    dataset_id: str,
    output_version: str,
    task_id: str | None,
    band_rows: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]],
) -> dict[str, dict[str, int]]:
    """Write every band's tiles/indexes in one fenced version transaction."""
    if not any(tiles or indexes for tiles, indexes in band_rows.values()):
        return {}
    dsn = runtime_config.require_postgres_dsn()
    import psycopg

    totals: dict[str, dict[str, int]] = {}
    try:
        conn_ctx = psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10)
    except TypeError:
        conn_ctx = psycopg.connect(dsn, client_encoding="UTF8")
    with conn_ctx as connection:
        connection.autocommit = False
        with connection.cursor() as cursor:
            check_business_status(
                cursor,
                dataset_id=dataset_id,
                output_version=output_version,
                task_id=task_id,
                lock=True,
            )
            cursor.execute(f"SET statement_timeout='{_STATEMENT_TIMEOUT}'")
            for kind in CARBON_DIRECT_WRITE_ORDER:
                for band_code, (tiles, indexes) in band_rows.items():
                    rows = tiles if kind == "tiles" else indexes
                    if not rows:
                        continue
                    inserted = _write_kind(
                        cursor,
                        kind=kind,
                        rows=rows,
                        dataset_id=dataset_id,
                        output_version=output_version,
                    )
                    totals.setdefault(band_code, {})[kind] = inserted
        connection.commit()
    return totals


def write_carbon_chunks(value: dict[str, Any], result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Write one carbon worker result directly and return per-band chunk receipts.

    ``result`` is the original inline worker output (``tiles``, ``indexes``,
    ``grid_cells``).  Each returned band entry is
    ``{"chunk": descriptor, "grid_cells": [summary rows]}``; the descriptor is
    compatible with the standard logical chunk manifest fields and carries
    ``carbon_direct=True`` with ``grid_cell_count=0`` because the immutable
    object contains only tiles/indexes.
    """
    if not isinstance(value, dict):
        raise ValueError("carbon chunk task value must be an object")
    if not isinstance(result, dict):
        raise TypeError("carbon worker result must be an object")
    source = _source_asset(value)
    dataset_id = _dataset_id(value)
    version = _output_version(value)
    slice_bounds = _slice_bounds(value)
    task_id = value.get("task_id")
    task_id_text = str(task_id) if task_id is not None and str(task_id) else None

    bands, tiles_by_band, indexes_by_band, cells, cell_map = _prepare_bands(value, result)

    # Reject cancelled/failed/published versions before creating immutable objects.
    assert_chunk_write_allowed(
        dataset_id=dataset_id,
        output_version=version,
        task_id=task_id_text,
    )

    band_payloads: dict[str, dict[str, Any]] = {}
    band_rows: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] = {}
    for band_code in bands:
        tiles = list(tiles_by_band[band_code].values())
        indexes = list(indexes_by_band[band_code].values())
        rows = (
            [{"kind": "tiles", "row": row} for row in tiles]
            + [{"kind": "indexes", "row": row} for row in indexes]
        )
        (
            descriptor, body, metadata, manifest,
            manifest_body, manifest_metadata, manifest_receipt,
        ) = _build_chunk(
            value=value,
            band_code=band_code,
            rows=rows,
            slice_bounds=slice_bounds,
            source=source,
        )
        grid_cells = _band_grid_cells(
            cells, cell_map, tiles=tiles_by_band[band_code], indexes=indexes_by_band[band_code],
        )
        band_payloads[band_code] = {
            "descriptor": descriptor,
            "body": body,
            "metadata": metadata,
            "manifest": manifest,
            "manifest_body": manifest_body,
            "manifest_metadata": manifest_metadata,
            "manifest_receipt": manifest_receipt,
            "grid_cells": grid_cells,
        }
        band_rows[band_code] = (tiles, indexes)

    settings = runtime_config.minio_settings()
    from minio import Minio

    client = Minio(
        settings.endpoint,
        access_key=settings.access_key,
        secret_key=settings.secret_key,
        secure=settings.secure,
    )
    # Upload every immutable chunk object before its compact manifest so a
    # partial upload can never leave a manifest pointing at a missing chunk.
    for band_code in bands:
        payload = band_payloads[band_code]
        descriptor = payload["descriptor"]
        key = _object_key(dataset_id, version, descriptor["chunk_id"])
        _ensure_chunk_object(
            client,
            bucket=str(settings.bucket),
            key=key,
            body=payload["body"],
            checksum=descriptor["checksum"],
            metadata=payload["metadata"],
            manifest=payload["manifest"],
        )
    for band_code in bands:
        payload = band_payloads[band_code]
        descriptor = payload["descriptor"]
        key = _manifest_object_key(dataset_id, version, descriptor["chunk_id"])
        _ensure_chunk_object(
            client,
            bucket=str(settings.bucket),
            key=key,
            body=payload["manifest_body"],
            checksum=sha256(payload["manifest_body"]).hexdigest(),
            metadata=payload["manifest_metadata"],
            manifest=payload["manifest_receipt"],
            manifest_key=CARBON_MANIFEST_RECEIPT_KEY,
        )

    _write_direct_rows(
        dataset_id=dataset_id,
        output_version=version,
        task_id=task_id_text,
        band_rows=band_rows,
    )

    return {
        band_code: {
            "chunk": dict(band_payloads[band_code]["descriptor"]),
            "grid_cells": list(band_payloads[band_code]["grid_cells"]),
        }
        for band_code in bands
    }
