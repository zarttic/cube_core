"""Validation helpers for compact carbon-direct chunks and manifests.

Carbon workers write tiles/indexes directly and upload one immutable compact
manifest per band chunk.  These helpers remain independent of the domain store
so both the store transaction checks and unit tests can exercise descriptor,
manifest, digest and compact-row invariants without importing persistence code.
"""

from __future__ import annotations

import hashlib
import json
import uuid
import zlib
from typing import Any, Iterator

from cube_web.services.partition_chunk_validation import (
    CHUNK_COUNT_FIELDS,
    LOGICAL_CHUNK_KINDS,
    TARGET_TABLES,
    LogicalChunkValidationError,
    chunk_location,
    descriptor_matches_manifest,
)

_OUTPUT_INSERT_COLUMNS: dict[str, tuple[str, ...]] = {
    "grid_cells": (
        "output_id", "dataset_id", "output_version", "grid_type", "grid_level", "grid_level_name",
        "space_code", "topology_code", "bbox", "geometry", "tile_count", "index_count",
    ),
    "tiles": (
        "output_id", "dataset_id", "output_version", "source_asset_id", "band_code", "grid_type",
        "grid_level", "grid_level_name", "space_code", "topology_code", "time_bucket", "tile_uri",
        "tile_kind", "bbox", "width", "height", "byte_size", "checksum", "status",
    ),
    "indexes": (
        "output_id", "dataset_id", "output_version", "tile_output_id", "source_asset_id",
        "band_code", "acquisition_time", "time_bucket", "grid_type", "grid_level", "grid_level_name",
        "topology_code", "space_code", "st_code", "window_col_off", "window_row_off",
        "window_width", "window_height", "value_ref_uri", "attributes",
    ),
}


def _field(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, dict):
        return value.get(name, default)
    return getattr(value, name, default)


def _json_value(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if isinstance(value, tuple):
        return [_json_value(item) for item in value]
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    return value


def _hex_digest(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    )


def _non_negative_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def validate_carbon_direct_grid_rows(result: Any) -> None:
    """Validate the per-cell summary rows returned by a carbon direct driver."""
    grid_type = str(_field(result, "grid_type"))
    try:
        requested_level = int(_field(result, "requested_grid_level"))
    except (TypeError, ValueError) as exc:
        raise LogicalChunkValidationError("carbon direct requested_grid_level is invalid") from exc
    if isinstance(_field(result, "requested_grid_level"), bool):
        raise LogicalChunkValidationError("carbon direct requested_grid_level is invalid")
    rows = _field(result, "grid_cells", ()) or ()
    seen_ids: set[str] = set()
    seen_cells: set[tuple[str, int, str, str]] = set()
    for raw in rows:
        row = _json_value(raw)
        if not isinstance(row, dict):
            raise LogicalChunkValidationError("carbon direct grid_cells row is invalid")
        output_id = row.get("output_id")
        if not isinstance(output_id, str) or not output_id.strip():
            raise LogicalChunkValidationError("carbon direct grid_cells row is missing output_id")
        if output_id in seen_ids:
            raise LogicalChunkValidationError(f"duplicate carbon direct grid_cells output_id: {output_id}")
        seen_ids.add(output_id)
        if str(row.get("grid_type") or "") != grid_type:
            raise LogicalChunkValidationError(f"carbon direct grid_cells grid_type mismatch: {output_id}")
        level = row.get("grid_level")
        if isinstance(level, bool) or not isinstance(level, int) or level != requested_level:
            raise LogicalChunkValidationError(f"carbon direct grid_cells grid_level mismatch: {output_id}")
        space_code = row.get("space_code")
        if not isinstance(space_code, str) or not space_code:
            raise LogicalChunkValidationError(f"carbon direct grid_cells space_code is missing: {output_id}")
        topology_code = row.get("topology_code")
        if topology_code is not None and not isinstance(topology_code, str):
            raise LogicalChunkValidationError(f"carbon direct grid_cells topology_code is invalid: {output_id}")
        identity = (grid_type, level, topology_code or "", space_code)
        if identity in seen_cells:
            raise LogicalChunkValidationError(f"duplicate carbon direct grid cell identity: {identity}")
        seen_cells.add(identity)
        for name in ("tile_count", "index_count"):
            if not _non_negative_int(row.get(name)):
                raise LogicalChunkValidationError(f"carbon direct grid_cells {name} is invalid: {output_id}")
        if row.get("bbox") is None or row.get("geometry") is None:
            raise LogicalChunkValidationError(f"carbon direct grid_cells geometry/bbox is missing: {output_id}")


def validate_carbon_direct_result(
    result: Any,
    planned: tuple[str, ...] | None,
    descriptors: list[dict[str, Any]],
) -> bool:
    """Return whether ``result`` is carbon-direct, rejecting mixed/unsafe shapes."""
    flags = [descriptor.get("carbon_direct", False) for descriptor in descriptors]
    for flag in flags:
        if flag not in (True, False):
            raise LogicalChunkValidationError("carbon_direct descriptor flag is invalid")
    if not any(flag is True for flag in flags):
        return False
    if not all(flag is True for flag in flags):
        raise LogicalChunkValidationError("carbon direct output mixes carbon_direct and legacy chunks")
    if planned is None:
        raise LogicalChunkValidationError("carbon direct output requires planned_chunk_ids")
    if _field(result, "tiles", ()) or _field(result, "indexes", ()):
        raise LogicalChunkValidationError("carbon direct output must not include inline tiles or indexes")
    for descriptor in descriptors:
        chunk_id = str(descriptor.get("chunk_id") or "")
        grid_cell_count = descriptor.get("grid_cell_count")
        if not _non_negative_int(grid_cell_count) or grid_cell_count != 0:
            raise LogicalChunkValidationError(f"carbon direct chunk must report grid_cell_count=0: {chunk_id}")
        counts = descriptor.get("inserted_counts")
        if (
            not isinstance(counts, dict)
            or set(counts) != set(LOGICAL_CHUNK_KINDS)
            or not all(_non_negative_int(counts.get(kind)) for kind in LOGICAL_CHUNK_KINDS)
            or counts.get("grid_cells") != 0
        ):
            raise LogicalChunkValidationError(f"carbon direct chunk inserted_counts is incomplete: {chunk_id}")
        if not _hex_digest(descriptor.get("manifest_checksum")):
            raise LogicalChunkValidationError(f"carbon direct chunk manifest_checksum is invalid: {chunk_id}")
    validate_carbon_direct_grid_rows(result)
    return True


def chunks_are_carbon_direct(chunks: tuple[Any, ...]) -> bool:
    for raw in chunks:
        chunk = _json_value(raw)
        if isinstance(chunk, dict) and chunk.get("carbon_direct") is True:
            return True
    return False


def carbon_manifest_location(
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> tuple[str, str, str]:
    """Derive the canonical chunk object key and compact manifest key."""
    chunk_id = str(descriptor.get("chunk_id") or "")
    if not chunk_id:
        raise LogicalChunkValidationError("carbon direct chunk descriptor is missing chunk_id")
    object_bucket, object_key = chunk_location(
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )
    expected_key = (
        f"partition/{dataset_id}/versions/{output_version}/logical-chunks/"
        f"{chunk_id}.jsonl.gz"
    )
    if object_key != expected_key:
        raise LogicalChunkValidationError(f"carbon direct chunk object path is not canonical: {chunk_id}")
    manifest_key = (
        f"partition/{dataset_id}/versions/{output_version}/logical-chunks/"
        f"{chunk_id}.manifest.jsonl.gz"
    )
    return object_bucket, object_key, manifest_key


def _parse_manifest_line(raw: bytes, chunk_id: str) -> dict[str, Any]:
    if not raw.strip():
        raise LogicalChunkValidationError(f"carbon manifest contains an empty row: {chunk_id}")
    try:
        record = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LogicalChunkValidationError(f"carbon manifest row is invalid: {chunk_id}") from exc
    if not isinstance(record, dict):
        raise LogicalChunkValidationError(f"carbon manifest row is invalid: {chunk_id}")
    return record


def _metadata_value(metadata: Any, name: str) -> str | None:
    if metadata is None or not hasattr(metadata, "items"):
        return None
    lowered = name.lower()
    for key, value in metadata.items():
        key_text = str(key).lower()
        if key_text in {lowered, f"x-amz-meta-{lowered}"}:
            if value is None:
                return None
            text = str(value)
            return text or None
    return None


def _metadata_json(metadata: Any, name: str, chunk_id: str, label: str) -> dict[str, Any]:
    raw = _metadata_value(metadata, name)
    if raw is None:
        raise LogicalChunkValidationError(f"carbon {label} metadata is missing: {chunk_id}")
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", "replace")
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise LogicalChunkValidationError(f"carbon {label} metadata is invalid: {chunk_id}") from exc
    if not isinstance(parsed, dict):
        raise LogicalChunkValidationError(f"carbon {label} metadata is invalid: {chunk_id}")
    return parsed


def _close_response(response: Any) -> None:
    try:
        response.close()
    except Exception:
        pass
    release = getattr(response, "release_conn", None)
    if callable(release):
        try:
            release()
        except Exception:
            pass


def verify_carbon_chunk_body(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> None:
    """Stream the compressed chunk body once and verify size + SHA-256."""
    chunk_id = str(descriptor.get("chunk_id") or "")
    object_bucket, object_key, _manifest_key = carbon_manifest_location(
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )
    try:
        response = client.get_object(object_bucket, object_key)
    except Exception as exc:
        raise LogicalChunkValidationError(f"carbon direct chunk object is missing: {chunk_id}") from exc
    digest = hashlib.sha256()
    total = 0
    try:
        while True:
            try:
                block = response.read(1024 * 1024)
            except Exception as exc:
                raise LogicalChunkValidationError(f"carbon direct chunk read failed: {chunk_id}") from exc
            if not block:
                break
            if not isinstance(block, (bytes, bytearray, memoryview)):
                raise LogicalChunkValidationError(f"carbon direct chunk read failed: {chunk_id}")
            raw_block = bytes(block)
            total += len(raw_block)
            digest.update(raw_block)
    finally:
        _close_response(response)
    if total != int(descriptor.get("byte_size") or 0):
        raise LogicalChunkValidationError(f"carbon direct chunk byte_size mismatch: {chunk_id}")
    if digest.hexdigest() != str(descriptor.get("checksum") or ""):
        raise LogicalChunkValidationError(f"carbon direct chunk sha256 mismatch: {chunk_id}")


def iter_carbon_manifest_records(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> Iterator[dict[str, Any]]:
    """Stream one carbon manifest after verifying its bound metadata commitments.

    The descriptor's ``manifest_checksum`` is the authority for the manifest
    body digest; object metadata must agree with it (never trusted alone).  The
    chunk body is not read here (``verify_carbon_chunk_body`` does that once
    during parallel chunk verification); the chunk metadata binds checksum,
    size/counts and the ``rows_sha256`` aggregate recomputed over every row's
    ``row_sha256`` while streaming.
    """
    chunk_id = str(descriptor.get("chunk_id") or "")
    object_bucket, object_key, manifest_key = carbon_manifest_location(
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )
    descriptor_checksum = str(descriptor.get("checksum") or "")
    descriptor_size = int(descriptor.get("byte_size") or 0)
    descriptor_manifest_checksum = descriptor.get("manifest_checksum")
    if not _hex_digest(descriptor_manifest_checksum):
        raise LogicalChunkValidationError(f"carbon direct descriptor manifest_checksum is invalid: {chunk_id}")
    expected_manifest_checksum = str(descriptor_manifest_checksum)
    expected_counts = {
        kind: int(descriptor.get(field) or 0)
        for kind, field in CHUNK_COUNT_FIELDS.items()
    }
    try:
        chunk_stat = client.stat_object(object_bucket, object_key)
    except Exception as exc:
        raise LogicalChunkValidationError(f"carbon direct chunk object is missing: {chunk_id}") from exc
    chunk_size = getattr(chunk_stat, "size", None)
    if chunk_size is None or int(chunk_size) != descriptor_size:
        raise LogicalChunkValidationError(f"carbon direct chunk byte_size mismatch: {chunk_id}")
    chunk_metadata = getattr(chunk_stat, "metadata", None)
    if _metadata_value(chunk_metadata, "checksum-sha256") != descriptor_checksum:
        raise LogicalChunkValidationError(f"carbon direct chunk checksum metadata mismatch: {chunk_id}")
    chunk_summary = _metadata_json(chunk_metadata, "carbon-chunk-manifest", chunk_id, "chunk manifest")
    if (
        chunk_summary.get("carbon_direct") is not True
        or str(chunk_summary.get("chunk_id") or "") != chunk_id
        or str(chunk_summary.get("dataset_id") or "") != dataset_id
        or str(chunk_summary.get("output_version") or "") != output_version
        or str(chunk_summary.get("checksum") or "") != descriptor_checksum
        or int(chunk_summary.get("byte_size") or 0) != descriptor_size
        or int(chunk_summary.get("grid_cell_count") or 0) != 0
        or int(chunk_summary.get("tile_count") or 0) != expected_counts["tiles"]
        or int(chunk_summary.get("index_count") or 0) != expected_counts["indexes"]
        or not str(chunk_summary.get("source_asset_id") or "")
        or not str(chunk_summary.get("band_code") or "")
        or not _hex_digest(chunk_summary.get("rows_sha256"))
    ):
        raise LogicalChunkValidationError(f"carbon direct chunk metadata does not match descriptor: {chunk_id}")
    expected_rows_digest = str(chunk_summary["rows_sha256"])

    try:
        manifest_stat = client.stat_object(object_bucket, manifest_key)
    except Exception as exc:
        raise LogicalChunkValidationError(f"carbon manifest is missing: {chunk_id}") from exc
    manifest_metadata = getattr(manifest_stat, "metadata", None)
    metadata_checksum = _metadata_value(manifest_metadata, "checksum-sha256")
    if metadata_checksum != expected_manifest_checksum:
        raise LogicalChunkValidationError(f"carbon manifest checksum metadata mismatch: {chunk_id}")
    receipt = _metadata_json(manifest_metadata, "carbon-rows-manifest", chunk_id, "rows manifest")
    if (
        receipt.get("carbon_direct") is not True
        or str(receipt.get("chunk_id") or "") != chunk_id
        or str(receipt.get("dataset_id") or "") != dataset_id
        or str(receipt.get("output_version") or "") != output_version
        or str(receipt.get("checksum") or "") != expected_manifest_checksum
        or int(receipt.get("tile_count") or 0) != expected_counts["tiles"]
        or int(receipt.get("index_count") or 0) != expected_counts["indexes"]
        or int(receipt.get("row_count") or 0) != expected_counts["tiles"] + expected_counts["indexes"]
        or str(receipt.get("rows_sha256") or "") != expected_rows_digest
        or not str(receipt.get("source_asset_id") or "")
        or not str(receipt.get("band_code") or "")
    ):
        raise LogicalChunkValidationError(f"carbon manifest metadata does not match chunk: {chunk_id}")
    manifest_size = getattr(manifest_stat, "size", None)
    if manifest_size is None or int(manifest_size) != int(receipt.get("byte_size") or -1):
        raise LogicalChunkValidationError(f"carbon manifest byte_size mismatch: {chunk_id}")

    try:
        response = client.get_object(object_bucket, manifest_key)
    except Exception as exc:
        raise LogicalChunkValidationError(f"carbon manifest is missing: {chunk_id}") from exc
    body_digest = hashlib.sha256()
    rows_digest = hashlib.sha256()
    record_count = 0
    previous_key: tuple[str, str] | None = None
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    buffer = bytearray()

    def accept_line(line: bytes) -> dict[str, Any]:
        nonlocal previous_key, record_count
        record = _parse_manifest_line(line, chunk_id)
        kind = record.get("kind")
        output_id = record.get("output_id")
        digest = record.get("row_sha256")
        if kind not in {"tiles", "indexes"}:
            raise LogicalChunkValidationError(f"carbon manifest contains unsupported rows: {chunk_id}")
        if not isinstance(output_id, str) or not output_id.strip():
            raise LogicalChunkValidationError(f"carbon manifest row is missing output_id: {chunk_id}")
        if not _hex_digest(digest):
            raise LogicalChunkValidationError(f"carbon manifest row_sha256 is invalid: {chunk_id}")
        key = (str(kind), output_id)
        if previous_key is not None and key <= previous_key:
            raise LogicalChunkValidationError(f"carbon manifest rows are duplicate or unsorted: {chunk_id}")
        previous_key = key
        rows_digest.update(f"{kind}:{output_id}:{digest}\n".encode("utf-8"))
        record_count += 1
        return record

    try:
        while True:
            try:
                block = response.read(1024 * 1024)
            except Exception as exc:
                raise LogicalChunkValidationError(f"carbon manifest read failed: {chunk_id}") from exc
            if not block:
                break
            if not isinstance(block, (bytes, bytearray, memoryview)):
                raise LogicalChunkValidationError(f"carbon manifest read failed: {chunk_id}")
            raw_block = bytes(block)
            body_digest.update(raw_block)
            try:
                decoded = decompressor.decompress(raw_block)
            except zlib.error as exc:
                raise LogicalChunkValidationError(f"carbon manifest is not valid gzip: {chunk_id}") from exc
            if decoded:
                buffer.extend(decoded)
                while True:
                    newline = buffer.find(b"\n")
                    if newline < 0:
                        break
                    line = bytes(buffer[:newline])
                    del buffer[: newline + 1]
                    yield accept_line(line)
        try:
            tail = decompressor.flush()
        except zlib.error as exc:
            raise LogicalChunkValidationError(f"carbon manifest is not valid gzip: {chunk_id}") from exc
        if tail:
            buffer.extend(tail)
        if not decompressor.eof or decompressor.unused_data:
            raise LogicalChunkValidationError(f"carbon manifest is not valid gzip: {chunk_id}")
        if buffer:
            yield accept_line(bytes(buffer))
        if body_digest.hexdigest() != expected_manifest_checksum:
            raise LogicalChunkValidationError(f"carbon manifest body checksum mismatch: {chunk_id}")
        if rows_digest.hexdigest() != expected_rows_digest:
            raise LogicalChunkValidationError(f"carbon manifest rows_sha256 mismatch: {chunk_id}")
        if record_count != expected_counts["tiles"] + expected_counts["indexes"]:
            raise LogicalChunkValidationError(f"carbon manifest row count mismatch: {chunk_id}")
    finally:
        _close_response(response)


def verify_carbon_manifest_object(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> str:
    """Verify one carbon manifest and its metadata without reading the chunk body."""
    chunk_id = str(descriptor.get("chunk_id") or "")
    counts = {kind: 0 for kind in LOGICAL_CHUNK_KINDS}
    for record in iter_carbon_manifest_records(
        client,
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    ):
        counts[str(record["kind"])] += 1
    expected = {
        kind: int(descriptor.get(field) or 0)
        for kind, field in CHUNK_COUNT_FIELDS.items()
    }
    if counts != expected:
        raise LogicalChunkValidationError(f"carbon manifest row counts do not match descriptor: {chunk_id}")
    return chunk_id


def verify_carbon_chunk_artifact(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> str:
    """Verify the actual compressed chunk bytes once and its manifest metadata."""
    verify_carbon_chunk_body(
        client,
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )
    return verify_carbon_manifest_object(
        client,
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )


def validate_carbon_manifest_record(
    record: dict[str, Any],
    *,
    chunk_id: str,
    grid_type: str,
    requested_level: int,
    asset_ids: set[str],
    band_pairs: set[tuple[str, str]],
) -> tuple[Any, ...]:
    kind = record.get("kind")
    if kind not in {"tiles", "indexes"}:
        raise LogicalChunkValidationError(f"carbon manifest contains unsupported rows: {chunk_id}")
    output_id = record.get("output_id")
    if not isinstance(output_id, str) or not output_id.strip():
        raise LogicalChunkValidationError(f"carbon manifest row is missing output_id: {chunk_id}")
    asset_id = record.get("source_asset_id")
    if not isinstance(asset_id, str) or asset_id not in asset_ids:
        raise LogicalChunkValidationError(f"carbon manifest row references an unknown asset: {output_id}")
    band_code = record.get("band_code")
    if not isinstance(band_code, str) or (asset_id, band_code) not in band_pairs:
        raise LogicalChunkValidationError(f"carbon manifest row references an unknown band: {output_id}")
    if str(record.get("grid_type") or "") != grid_type:
        raise LogicalChunkValidationError(f"carbon manifest row grid_type mismatch: {output_id}")
    level = record.get("grid_level")
    if isinstance(level, bool) or not isinstance(level, int) or level != requested_level:
        raise LogicalChunkValidationError(f"carbon manifest row grid_level mismatch: {output_id}")
    space_code = record.get("space_code")
    if not isinstance(space_code, str) or not space_code:
        raise LogicalChunkValidationError(f"carbon manifest row space_code is missing: {output_id}")
    topology_code = record.get("topology_code")
    if topology_code is not None and not isinstance(topology_code, str):
        raise LogicalChunkValidationError(f"carbon manifest row topology_code is invalid: {output_id}")
    time_bucket = record.get("time_bucket")
    if not isinstance(time_bucket, str) or not time_bucket:
        raise LogicalChunkValidationError(f"carbon manifest row time_bucket is missing: {output_id}")
    tile_output_id = record.get("tile_output_id")
    if kind == "tiles":
        if tile_output_id is not None:
            raise LogicalChunkValidationError(f"carbon manifest tile row has tile_output_id: {output_id}")
    elif tile_output_id is not None and (not isinstance(tile_output_id, str) or not tile_output_id):
        raise LogicalChunkValidationError(f"carbon manifest index tile_output_id is invalid: {output_id}")
    digest = record.get("row_sha256")
    if not _hex_digest(digest):
        raise LogicalChunkValidationError(f"carbon manifest row_sha256 is invalid: {output_id}")
    return (
        kind, output_id, asset_id, band_code, grid_type, level,
        space_code, topology_code, time_bucket, tile_output_id, digest,
    )


def carbon_grid_cell_target_row(
    payload: dict[str, Any],
    *,
    dataset_id: str,
    output_version: str,
    grid_type: str,
    grid_level: Any,
) -> tuple[Any, ...]:
    return (
        payload.get("output_id"),
        dataset_id,
        output_version,
        payload.get("grid_type", grid_type),
        payload.get("grid_level", grid_level),
        str(payload.get("grid_level", grid_level)),
        payload.get("space_code", ""),
        payload.get("topology_code"),
        json.dumps(payload.get("bbox")),
        json.dumps(payload.get("geometry")),
        payload.get("tile_count", 0),
        payload.get("index_count", 0),
    )


def validate_carbon_direct_output(
    store: Any,
    connection: Any,
    result: Any,
    planned: tuple[str, ...] | None,
    descriptors: list[dict[str, Any]],
    *,
    grid_cells_persisted: bool,
) -> None:
    """Strictly validate a carbon-direct result inside the caller's transaction.

    Every planned chunk's compact manifest is streamed (never the full chunk
    body) and copied into TEMP tables, then compared against
    ``partition_tiles`` / ``partition_indexes`` / ``partition_grid_cells`` for
    this exact version.  Extra, missing, duplicate or mismatched rows, wrong
    ownership, unknown grid cells and broken tile/index links all fail before
    publication.
    """
    if not validate_carbon_direct_result(result, planned, descriptors):
        raise LogicalChunkValidationError("carbon direct validation requires carbon_direct chunks")
    assert planned is not None
    dataset_id = str(_field(result, "dataset_id"))
    version = str(_field(result, "output_version"))
    grid_type = str(_field(result, "grid_type"))
    try:
        requested_level = int(_field(result, "requested_grid_level"))
    except (TypeError, ValueError) as exc:
        raise LogicalChunkValidationError("carbon direct requested_grid_level is invalid") from exc
    descriptor_map = {str(descriptor["chunk_id"]): descriptor for descriptor in descriptors}
    rows = store._fetchall(
        connection,
        "SELECT chunk_id,object_uri,checksum,byte_size,grid_cell_count,tile_count,index_count,status "
        "FROM partition_output_chunks WHERE dataset_id=%s AND output_version=%s ORDER BY chunk_id",
        (dataset_id, version),
    )
    manifest = {str(row.get("chunk_id") or ""): row for row in rows}
    expected = set(planned)
    missing = sorted(expected - set(manifest))
    extra = sorted(set(manifest) - expected)
    if missing or extra:
        raise LogicalChunkValidationError(
            f"logical chunk manifest does not match planned ids: missing={missing[:5]} extra={extra[:5]}"
        )
    for chunk_id in planned:
        manifest_row = manifest[chunk_id]
        if not descriptor_matches_manifest(descriptor_map[chunk_id], manifest_row):
            raise LogicalChunkValidationError(f"logical chunk manifest does not match result: {chunk_id}")
        if str(manifest_row.get("status") or "") == "failed":
            raise LogicalChunkValidationError(f"logical chunk is failed: {chunk_id}")
        if int(manifest_row.get("grid_cell_count") or 0) != 0:
            raise LogicalChunkValidationError(f"carbon direct manifest grid_cell_count must be 0: {chunk_id}")
    asset_rows = store._fetchall(
        connection,
        "SELECT source_asset_id FROM partition_dataset_assets WHERE dataset_id=%s",
        (dataset_id,),
    )
    band_rows = store._fetchall(
        connection,
        "SELECT source_asset_id,band_code FROM partition_dataset_bands WHERE dataset_id=%s",
        (dataset_id,),
    )
    asset_ids = {
        str(row.get("source_asset_id")) for row in asset_rows if row.get("source_asset_id")
    }
    band_pairs = {
        (str(row.get("source_asset_id")), str(row.get("band_code")))
        for row in band_rows
        if row.get("source_asset_id") and row.get("band_code")
    }
    if not asset_ids or not band_pairs:
        raise LogicalChunkValidationError("carbon direct dataset ownership metadata is missing")

    suffix = uuid.uuid4().hex[:12]
    temps = {
        "grid_cells": f"tmp_carbon_cells_{suffix}",
        "manifest": f"tmp_carbon_manifest_{suffix}",
    }
    manifest_columns = (
        "kind", "output_id", "source_asset_id", "band_code", "grid_type",
        "grid_level", "space_code", "topology_code", "time_bucket",
        "tile_output_id", "row_sha256",
    )
    try:
        columns = ", ".join(_OUTPUT_INSERT_COLUMNS["grid_cells"])
        store._execute(
            connection,
            f"CREATE TEMP TABLE {temps['grid_cells']} AS SELECT {columns} "
            f"FROM {TARGET_TABLES['grid_cells']} WHERE 1 = 0",
        )
        store._execute(
            connection,
            f"CREATE TEMP TABLE {temps['manifest']} ("
            "kind TEXT NOT NULL, output_id TEXT NOT NULL, source_asset_id TEXT NOT NULL, "
            "band_code TEXT NOT NULL, grid_type TEXT NOT NULL, grid_level INT NOT NULL, "
            "space_code TEXT NOT NULL, topology_code TEXT, time_bucket TEXT NOT NULL, "
            "tile_output_id TEXT, row_sha256 CHAR(64) NOT NULL)",
        )
        cell_rows = [
            carbon_grid_cell_target_row(
                _json_value(raw),
                dataset_id=dataset_id,
                output_version=version,
                grid_type=grid_type,
                grid_level=requested_level,
            )
            for raw in (_field(result, "grid_cells", ()) or ())
        ]
        if cell_rows:
            store._copy_validation_rows(
                connection,
                temps["grid_cells"],
                _OUTPUT_INSERT_COLUMNS["grid_cells"],
                cell_rows,
            )

        from cube_split import runtime_config
        from minio import Minio

        from cube_web.services.minio_client import get_minio_client

        settings = runtime_config.minio_settings()
        client = get_minio_client(
            settings.endpoint,
            settings.access_key,
            settings.secret_key,
            settings.secure,
            minio_cls=Minio,
        )
        pending_manifest: list[tuple[Any, ...]] = []

        def flush_manifest() -> None:
            if not pending_manifest:
                return
            store._copy_validation_rows(
                connection,
                temps["manifest"],
                manifest_columns,
                pending_manifest,
            )
            pending_manifest.clear()

        for chunk_id in planned:
            manifest_row = manifest[chunk_id]
            counts = {kind: 0 for kind in LOGICAL_CHUNK_KINDS}
            for record in iter_carbon_manifest_records(
                client,
                descriptor_map[chunk_id],
                bucket=settings.bucket,
                dataset_id=dataset_id,
                output_version=version,
            ):
                row_tuple = validate_carbon_manifest_record(
                    record,
                    chunk_id=chunk_id,
                    grid_type=grid_type,
                    requested_level=requested_level,
                    asset_ids=asset_ids,
                    band_pairs=band_pairs,
                )
                counts[str(row_tuple[0])] += 1
                pending_manifest.append(row_tuple)
                if len(pending_manifest) >= 5000:
                    flush_manifest()
            expected_counts = {
                kind: int(manifest_row.get(field) or 0)
                for kind, field in CHUNK_COUNT_FIELDS.items()
            }
            if counts != expected_counts:
                raise LogicalChunkValidationError(f"logical chunk row counts do not match manifest: {chunk_id}")
        flush_manifest()
        store._execute(
            connection,
            f"CREATE INDEX idx_cm_oid_{suffix} ON {temps['manifest']} (kind, output_id)",
        )
        store._execute(
            connection,
            f"CREATE INDEX idx_cm_cell_{suffix} ON {temps['manifest']} (grid_type, grid_level, space_code, topology_code)",
        )
        store._execute(
            connection,
            f"CREATE INDEX idx_cc_cell_{suffix} ON {temps['grid_cells']} (grid_type, grid_level, space_code, topology_code)",
        )
        store._execute(connection, f"ANALYZE {temps['manifest']}")
        store._execute(connection, f"ANALYZE {temps['grid_cells']}")

        duplicates = store._fetchall(
            connection,
            f"SELECT kind, output_id FROM {temps['manifest']} GROUP BY kind, output_id "
            "HAVING count(*) > 1 LIMIT 5",
        )
        if duplicates:
            raise LogicalChunkValidationError(
                "duplicate carbon direct manifest output_id: "
                + ", ".join(str(row.get("output_id")) for row in duplicates)
            )

        def assert_manifest_matches_target(kind: str) -> None:
            target = TARGET_TABLES[kind]
            missing_rows = store._fetchall(
                connection,
                f"SELECT output_id FROM (SELECT output_id FROM {temps['manifest']} WHERE kind=%s "
                f"EXCEPT SELECT output_id FROM {target} WHERE dataset_id=%s AND output_version=%s) diff "
                "LIMIT 5",
                (kind, dataset_id, version),
            )
            if missing_rows:
                raise LogicalChunkValidationError(
                    f"carbon direct {kind} rows are missing from {target}: "
                    + ", ".join(str(row.get("output_id")) for row in missing_rows)
                )
            extra_rows = store._fetchall(
                connection,
                f"SELECT output_id FROM (SELECT output_id FROM {target} "
                "WHERE dataset_id=%s AND output_version=%s "
                f"EXCEPT SELECT output_id FROM {temps['manifest']} WHERE kind=%s) diff "
                "LIMIT 5",
                (dataset_id, version, kind),
            )
            if extra_rows:
                raise LogicalChunkValidationError(
                    f"unexpected carbon direct rows in {target}: "
                    + ", ".join(str(row.get("output_id")) for row in extra_rows)
                )
            comparisons = (
                "t.source_asset_id IS DISTINCT FROM m.source_asset_id OR "
                "t.band_code IS DISTINCT FROM m.band_code OR "
                "t.grid_type IS DISTINCT FROM m.grid_type OR "
                "t.grid_level IS DISTINCT FROM m.grid_level OR "
                "t.space_code IS DISTINCT FROM m.space_code OR "
                "t.topology_code IS DISTINCT FROM m.topology_code OR "
                "t.time_bucket IS DISTINCT FROM m.time_bucket"
            )
            if kind == "indexes":
                comparisons += " OR t.tile_output_id IS DISTINCT FROM m.tile_output_id"
            mismatched = store._fetchall(
                connection,
                f"SELECT m.output_id FROM {temps['manifest']} m "
                f"JOIN {target} t ON t.output_id=m.output_id "
                "WHERE m.kind=%s AND t.dataset_id=%s AND t.output_version=%s "
                f"AND ({comparisons}) LIMIT 5",
                (kind, dataset_id, version),
            )
            if mismatched:
                raise LogicalChunkValidationError(
                    f"carbon direct {kind} rows do not match {target}: "
                    + ", ".join(str(row.get("output_id")) for row in mismatched)
                )

        def assert_grid_cells_match_target(*, persisted: bool) -> None:
            temp = temps["grid_cells"]
            target = TARGET_TABLES["grid_cells"]
            if not persisted:
                stray = store._fetchall(
                    connection,
                    f"SELECT output_id FROM {target} WHERE dataset_id=%s AND output_version=%s "
                    "ORDER BY output_id LIMIT 5",
                    (dataset_id, version),
                )
                if stray:
                    raise LogicalChunkValidationError(
                        f"staging carbon direct grid_cells has rows in {target}: "
                        + ", ".join(str(row.get("output_id")) for row in stray)
                    )
                return
            missing_rows = store._fetchall(
                connection,
                f"SELECT output_id FROM (SELECT output_id FROM {temp} "
                f"EXCEPT SELECT output_id FROM {target} WHERE dataset_id=%s AND output_version=%s) diff "
                "LIMIT 5",
                (dataset_id, version),
            )
            if missing_rows:
                raise LogicalChunkValidationError(
                    f"carbon direct grid_cells rows are missing from {target}: "
                    + ", ".join(str(row.get("output_id")) for row in missing_rows)
                )
            extra_rows = store._fetchall(
                connection,
                f"SELECT output_id FROM (SELECT output_id FROM {target} "
                "WHERE dataset_id=%s AND output_version=%s "
                f"EXCEPT SELECT output_id FROM {temp}) diff "
                "LIMIT 5",
                (dataset_id, version),
            )
            if extra_rows:
                raise LogicalChunkValidationError(
                    f"unexpected carbon direct grid_cells rows in {target}: "
                    + ", ".join(str(row.get("output_id")) for row in extra_rows)
                )
            columns = ", ".join(_OUTPUT_INSERT_COLUMNS["grid_cells"])
            mismatched = store._fetchall(
                connection,
                    f"SELECT output_id FROM (SELECT {columns} FROM {temp} EXCEPT "
                    f"SELECT {columns} FROM {target} WHERE dataset_id=%s AND output_version=%s) diff "
                    "LIMIT 5",
                (dataset_id, version),
            )
            if mismatched:
                raise LogicalChunkValidationError(
                    f"carbon direct grid_cells rows do not match {target}: "
                    + ", ".join(str(row.get("output_id")) for row in mismatched)
                )

        assert_manifest_matches_target("tiles")
        assert_manifest_matches_target("indexes")
        assert_grid_cells_match_target(persisted=grid_cells_persisted)

        grid_keys_sql = (
            f"(SELECT grid_type,grid_level,space_code,topology_code AS topology_key "
            f"FROM {temps['grid_cells']} GROUP BY grid_type,grid_level,space_code,topology_code)"
        )
        for kind in ("tiles", "indexes"):
            missing_cells = store._fetchall(
                connection,
                f"SELECT m.output_id FROM {temps['manifest']} m LEFT JOIN {grid_keys_sql} c "
                "ON c.grid_type=m.grid_type AND c.grid_level=m.grid_level "
                "AND c.space_code=m.space_code AND c.topology_key IS NOT DISTINCT FROM m.topology_code "
                "WHERE m.kind=%s AND c.grid_type IS NULL LIMIT 5",
                (kind,),
            )
            if missing_cells:
                raise LogicalChunkValidationError(
                    f"carbon direct {kind} rows reference unknown grid cells: "
                    + ", ".join(str(row.get("output_id")) for row in missing_cells)
                )

        orphan_links = store._fetchall(
            connection,
            f"SELECT i.output_id FROM {temps['manifest']} i LEFT JOIN {temps['manifest']} t "
            "ON t.kind='tiles' AND t.output_id=i.tile_output_id "
            "WHERE i.kind='indexes' AND i.tile_output_id IS NOT NULL AND t.output_id IS NULL LIMIT 5",
        )
        if orphan_links:
            raise LogicalChunkValidationError(
                "carbon direct indexes reference unknown tiles: "
                + ", ".join(str(row.get("output_id")) for row in orphan_links)
            )
        unmatched_pairs = store._fetchall(
            connection,
            f"SELECT MIN(output_id) AS output_id FROM {temps['manifest']} "
            "WHERE kind IN ('tiles','indexes') "
            "GROUP BY source_asset_id,band_code,grid_type,grid_level,space_code,"
            "topology_code,time_bucket "
            "HAVING SUM(CASE WHEN kind='tiles' THEN 1 ELSE -1 END) <> 0 LIMIT 5",
        )
        if unmatched_pairs:
            raise LogicalChunkValidationError(
                "carbon direct tiles and indexes do not pair by association key: "
                + ", ".join(str(row.get("output_id")) for row in unmatched_pairs)
            )
        mismatches = store._fetchall(
            connection,
            f"SELECT cell.output_id FROM {temps['grid_cells']} cell LEFT JOIN ("
            "SELECT grid_type,grid_level,space_code,topology_code AS topology_key,"
            "SUM(CASE WHEN kind='tiles' THEN 1 ELSE 0 END) AS tile_count,"
            "SUM(CASE WHEN kind='indexes' THEN 1 ELSE 0 END) AS index_count "
            f"FROM {temps['manifest']} GROUP BY grid_type,grid_level,space_code,topology_code) actual "
            "ON actual.grid_type=cell.grid_type AND actual.grid_level=cell.grid_level "
            "AND actual.space_code=cell.space_code AND actual.topology_key IS NOT DISTINCT FROM cell.topology_code "
            "WHERE cell.tile_count <> COALESCE(actual.tile_count,0) "
            "OR cell.index_count <> COALESCE(actual.index_count,0) LIMIT 5",
        )
        if mismatches:
            raise LogicalChunkValidationError(
                "carbon direct grid cell counts do not match tiles/indexes: "
                + ", ".join(str(row.get("output_id")) for row in mismatches)
            )
    finally:
        for temp in temps.values():
            try:
                store._execute(connection, f"DROP TABLE IF EXISTS {temp}")
            except Exception:
                pass
