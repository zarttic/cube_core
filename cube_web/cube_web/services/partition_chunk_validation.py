"""Streaming validation helpers for immutable logical partition chunks."""

from __future__ import annotations

import hashlib
import json
import zlib
from hashlib import sha256
from string import hexdigits
from typing import Any, Iterator
from urllib.parse import unquote, urlparse

LOGICAL_CHUNK_KINDS = ("grid_cells", "tiles", "indexes")
CHUNK_COUNT_FIELDS = {
    "grid_cells": "grid_cell_count",
    "tiles": "tile_count",
    "indexes": "index_count",
}
TARGET_TABLES = {
    "grid_cells": "partition_grid_cells",
    "tiles": "partition_tiles",
    "indexes": "partition_indexes",
}


class LogicalChunkValidationError(RuntimeError):
    """Raised when immutable logical chunks do not match their manifest or plan."""


def normalize_planned_chunk_ids(value: Any) -> tuple[str, ...] | None:
    if value is None:
        return None
    if isinstance(value, (str, bytes)):
        raise ValueError("planned_chunk_ids must be a sequence of chunk ids")
    try:
        items = tuple(value)
    except TypeError as exc:
        raise ValueError("planned_chunk_ids must be a sequence of chunk ids") from exc
    chunk_ids = tuple(str(item).strip() if isinstance(item, str) else "" for item in items)
    if any(not chunk_id for chunk_id in chunk_ids):
        raise ValueError("planned_chunk_ids entries must be non-empty strings")
    if len(set(chunk_ids)) != len(chunk_ids):
        raise ValueError("planned_chunk_ids must be unique")
    return chunk_ids


def normalize_chunk_descriptors(chunks: Any) -> list[dict[str, Any]]:
    descriptors: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in chunks or ():
        if hasattr(raw, "model_dump"):
            raw = raw.model_dump(mode="json")
        if not isinstance(raw, dict):
            raise LogicalChunkValidationError("logical chunk descriptor is invalid")
        chunk_id = str(raw.get("chunk_id") or "")
        if not chunk_id:
            raise LogicalChunkValidationError("chunk descriptor is missing chunk_id")
        if chunk_id in seen:
            raise LogicalChunkValidationError(f"duplicate logical chunk descriptor: {chunk_id}")
        seen.add(chunk_id)
        descriptors.append(raw)
    return descriptors


def validate_planned_chunk_descriptors(
    planned: tuple[str, ...] | None,
    descriptors: list[dict[str, Any]],
) -> None:
    if planned is None:
        return
    actual = {str(descriptor.get("chunk_id") or "") for descriptor in descriptors}
    expected = set(planned)
    missing = sorted(expected - actual)
    extra = sorted(actual - expected)
    if missing or extra:
        raise LogicalChunkValidationError(
            f"logical chunk plan mismatch: missing={missing[:5]} extra={extra[:5]}"
        )


def chunk_location(
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> tuple[str, str]:
    uri = str(descriptor.get("object_uri") or "")
    expected_prefix = f"s3://{bucket}/partition/{dataset_id}/versions/{output_version}/logical-chunks/"
    parsed = urlparse(uri)
    key = unquote(parsed.path.lstrip("/"))
    expected_key_prefix = f"partition/{dataset_id}/versions/{output_version}/logical-chunks/"
    if (
        parsed.scheme != "s3"
        or parsed.netloc != bucket
        or not uri.startswith(expected_prefix)
        or not key.startswith(expected_key_prefix)
        or any(part in {"", ".", ".."} for part in key.split("/"))
    ):
        raise LogicalChunkValidationError("logical chunk is outside the immutable output prefix")
    return bucket, key


def _parse_chunk_line(raw: bytes, chunk_id: str) -> dict[str, Any]:
    if not raw.strip():
        raise LogicalChunkValidationError(f"logical chunk contains an empty row: {chunk_id}")
    try:
        record = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LogicalChunkValidationError(f"logical chunk row is invalid: {chunk_id}") from exc
    if not isinstance(record, dict):
        raise LogicalChunkValidationError(f"logical chunk row is invalid: {chunk_id}")
    kind = record.get("kind")
    row = record.get("row")
    if kind not in LOGICAL_CHUNK_KINDS or not isinstance(row, dict):
        raise LogicalChunkValidationError(f"logical chunk row is invalid: {chunk_id}")
    output_id = row.get("output_id")
    if not isinstance(output_id, str) or not output_id:
        raise LogicalChunkValidationError(f"logical chunk row is missing output_id: {chunk_id}")
    return record


def iter_chunk_records(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> Iterator[dict[str, Any]]:
    """Stream decompressed JSONL records while verifying actual object SHA256 and size."""
    chunk_id = str(descriptor.get("chunk_id") or "")
    if not chunk_id:
        raise LogicalChunkValidationError("chunk descriptor is missing chunk_id")
    checksum = str(descriptor.get("checksum") or "")
    if len(checksum) != 64 or any(char not in hexdigits for char in checksum):
        raise LogicalChunkValidationError(f"logical chunk checksum is invalid: {chunk_id}")
    try:
        expected_size = int(descriptor.get("byte_size"))
    except (TypeError, ValueError) as exc:
        raise LogicalChunkValidationError(f"logical chunk byte_size is invalid: {chunk_id}") from exc
    if expected_size < 0:
        raise LogicalChunkValidationError(f"logical chunk byte_size is invalid: {chunk_id}")
    object_bucket, key = chunk_location(
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )
    try:
        response = client.get_object(object_bucket, key)
    except Exception as exc:
        raise LogicalChunkValidationError(f"logical chunk object is missing: {chunk_id}") from exc

    digest = sha256()
    total = 0
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    buffer = bytearray()
    try:
        while True:
            try:
                block = response.read(1024 * 1024)
            except Exception as exc:
                raise LogicalChunkValidationError(f"logical chunk read failed: {chunk_id}") from exc
            if not block:
                break
            if not isinstance(block, (bytes, bytearray, memoryview)):
                raise LogicalChunkValidationError(f"logical chunk read failed: {chunk_id}")
            raw_block = bytes(block)
            digest.update(raw_block)
            total += len(raw_block)
            try:
                decoded = decompressor.decompress(raw_block)
            except zlib.error as exc:
                raise LogicalChunkValidationError(f"logical chunk is not valid gzip: {chunk_id}") from exc
            if decoded:
                buffer.extend(decoded)
                while True:
                    newline = buffer.find(b"\n")
                    if newline < 0:
                        break
                    line = bytes(buffer[:newline])
                    del buffer[: newline + 1]
                    yield _parse_chunk_line(line, chunk_id)
        try:
            tail = decompressor.flush()
        except zlib.error as exc:
            raise LogicalChunkValidationError(f"logical chunk is not valid gzip: {chunk_id}") from exc
        if tail:
            buffer.extend(tail)
        if not decompressor.eof or decompressor.unused_data:
            raise LogicalChunkValidationError(f"logical chunk is not valid gzip: {chunk_id}")
        if buffer:
            yield _parse_chunk_line(bytes(buffer), chunk_id)
        if total != expected_size:
            raise LogicalChunkValidationError(
                f"logical chunk size mismatch: {chunk_id} ({total} != {expected_size})"
            )
        if digest.hexdigest() != checksum:
            raise LogicalChunkValidationError(f"logical chunk sha256 mismatch: {chunk_id}")
    finally:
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


def verify_chunk_object_stat(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> None:
    """Verify an immutable logical chunk via object stat metadata without downloading."""
    chunk_id = str(descriptor.get("chunk_id") or "")
    if not chunk_id:
        raise LogicalChunkValidationError("chunk descriptor is missing chunk_id")
    checksum = str(descriptor.get("checksum") or "")
    if len(checksum) != 64 or any(char not in hexdigits for char in checksum):
        raise LogicalChunkValidationError(f"logical chunk checksum is invalid: {chunk_id}")
    try:
        expected_size = int(descriptor.get("byte_size"))
    except (TypeError, ValueError) as exc:
        raise LogicalChunkValidationError(f"logical chunk byte_size is invalid: {chunk_id}") from exc
    if expected_size < 0:
        raise LogicalChunkValidationError(f"logical chunk byte_size is invalid: {chunk_id}")
    object_bucket, key = chunk_location(
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    )
    try:
        stat = client.stat_object(object_bucket, key)
    except Exception as exc:
        raise LogicalChunkValidationError(f"logical chunk object is missing: {chunk_id}") from exc
    actual_size = getattr(stat, "size", None)
    if actual_size is None or int(actual_size) != expected_size:
        raise LogicalChunkValidationError(
            f"logical chunk size mismatch: {chunk_id} ({actual_size} != {expected_size})"
        )
    raw_metadata = getattr(stat, "metadata", None) or {}
    normalized = {str(k).lower(): str(v) for k, v in raw_metadata.items()}
    meta_checksum = normalized.get("x-amz-meta-checksum-sha256") or normalized.get("checksum-sha256")
    if meta_checksum is not None and meta_checksum != checksum:
        raise LogicalChunkValidationError(f"logical chunk sha256 mismatch: {chunk_id}")


def _use_fast_stat_verify(client: Any) -> bool:
    if not callable(getattr(client, "stat_object", None)):
        return False
    from cube_split import runtime_config
    from cube_split.jobs.ray_logical_chunk_job import logical_chunk_persist_mode

    mode = str(runtime_config.env_text("CUBE_LOGICAL_CHUNK_VERIFY_MODE", "") or "").strip().lower()
    if mode == "full":
        return False
    return logical_chunk_persist_mode() == "direct"


def verify_chunk_object(
    client: Any,
    descriptor: dict[str, Any],
    *,
    bucket: str,
    dataset_id: str,
    output_version: str,
) -> dict[str, int]:
    chunk_id = str(descriptor.get("chunk_id") or "")
    expected = {
        kind: int(descriptor.get(field) or 0)
        for kind, field in CHUNK_COUNT_FIELDS.items()
    }
    if _use_fast_stat_verify(client):
        verify_chunk_object_stat(
            client,
            descriptor,
            bucket=bucket,
            dataset_id=dataset_id,
            output_version=output_version,
        )
        return expected
    counts = {kind: 0 for kind in LOGICAL_CHUNK_KINDS}
    for record in iter_chunk_records(
        client,
        descriptor,
        bucket=bucket,
        dataset_id=dataset_id,
        output_version=output_version,
    ):
        counts[str(record["kind"])] += 1
    if counts != expected:
        raise LogicalChunkValidationError(f"logical chunk row counts do not match manifest: {chunk_id}")
    return counts


def descriptor_matches_manifest(descriptor: dict[str, Any], manifest_row: dict[str, Any]) -> bool:
    if str(descriptor.get("chunk_id") or "") != str(manifest_row.get("chunk_id") or ""):
        return False
    if str(descriptor.get("object_uri") or "") != str(manifest_row.get("object_uri") or ""):
        return False
    if str(descriptor.get("checksum") or "") != str(manifest_row.get("checksum") or ""):
        return False
    try:
        if int(descriptor.get("byte_size") or 0) != int(manifest_row.get("byte_size") or 0):
            return False
    except (TypeError, ValueError):
        return False
    for field in CHUNK_COUNT_FIELDS.values():
        try:
            if int(descriptor.get(field) or 0) != int(manifest_row.get(field) or 0):
                return False
        except (TypeError, ValueError):
            return False
    return True


def chunk_row_digest(row: dict[str, Any]) -> str:
    canonical = json.dumps(row, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
