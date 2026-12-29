"""Stable binary encoding for immutable logical partition chunks."""

from __future__ import annotations

import gzip
import json
from hashlib import sha256
from typing import Any

from cube_split import runtime_config

DEFAULT_LOGICAL_CHUNK_GZIP_LEVEL = 1


def logical_chunk_gzip_level() -> int:
    """Resolve deterministic gzip level (1..9) for logical chunk compression."""
    raw = str(runtime_config.env_text("CUBE_LOGICAL_CHUNK_GZIP_LEVEL", "") or "").strip()
    if not raw:
        return DEFAULT_LOGICAL_CHUNK_GZIP_LEVEL
    try:
        level = int(raw)
    except ValueError:
        return DEFAULT_LOGICAL_CHUNK_GZIP_LEVEL
    return min(9, max(1, level))


def compress_logical_chunk(content: bytes, *, compresslevel: int | None = None) -> bytes:
    """Compress chunk rows deterministically so retries remain idempotent."""
    level = logical_chunk_gzip_level() if compresslevel is None else min(9, max(1, int(compresslevel)))
    return gzip.compress(content, compresslevel=level, mtime=0)


def serialize_logical_chunk_rows(rows: list[dict[str, Any]]) -> bytes:
    """Encode logical rows in a stable order before immutable object upload."""
    ordered_rows = sorted(
        rows,
        key=lambda item: (str(item["kind"]), str(item["row"]["output_id"])),
    )
    return b"".join(
        json.dumps(row, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode()
        + b"\n"
        for row in ordered_rows
    )


def logical_chunk_id(
    *, dataset_id: str, output_version: str, shard_id: str, bands: list[dict[str, Any]],
) -> str:
    """Identify one immutable logical chunk, including its selected bands."""
    band_identity = "\0".join(
        sorted(
            f"{band['source_asset_id']}:{band['band_code']}:{(band.get('attributes') or {}).get('band_unit_id') or ''}"
            for band in bands
        )
    )
    return sha256(f"{dataset_id}\0{output_version}\0{shard_id}\0{band_identity}".encode()).hexdigest()[:32]


def logical_chunk_id_for_value(value: dict[str, Any]) -> str:
    """Derive the planned chunk id from a driver/worker task value.

    Production task values always carry the dataset, output version, shard id and
    selected bands.  The fallback keeps synthetic scheduler tests (which only yield
    a ``name``) working, and lets callers pass an explicit plan id without changing
    the production identity formula.
    """
    dataset = value.get("dataset")
    dataset_id = dataset.get("dataset_id") if isinstance(dataset, dict) else None
    output_version = value.get("output_version")
    shard_id = value.get("shard_id")
    bands = dataset.get("bands") if isinstance(dataset, dict) else None
    if dataset_id and output_version and shard_id and isinstance(bands, list):
        asset = value.get("asset")
        asset_id = asset.get("source_asset_id") if isinstance(asset, dict) else None
        selected = [
            band for band in bands
            if asset_id is None or band.get("source_asset_id") == asset_id
        ]
        return logical_chunk_id(
            dataset_id=str(dataset_id),
            output_version=str(output_version),
            shard_id=str(shard_id),
            bands=selected,
        )
    explicit = value.get("planned_chunk_id")
    if explicit:
        return str(explicit)
    if value.get("name") is not None:
        return str(value["name"])
    if shard_id is not None:
        return logical_chunk_id(
            dataset_id=str(dataset_id or ""),
            output_version=str(output_version or ""),
            shard_id=str(shard_id),
            bands=[],
        )
    raise ValueError("logical chunk task value is missing its planned identity")


def decode_logical_chunk_rows(body: bytes) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Decode and validate an uploaded logical chunk body for safe recovery."""
    raw = gzip.decompress(body)
    rows: list[dict[str, Any]] = []
    counts = {"grid_cells": 0, "tiles": 0, "indexes": 0}
    for line in raw.splitlines():
        if not line.strip():
            continue
        record = json.loads(line.decode("utf-8"))
        if not isinstance(record, dict):
            raise ValueError("logical chunk row must be an object")
        kind = record.get("kind")
        row = record.get("row")
        if kind not in counts or not isinstance(row, dict):
            raise ValueError("logical chunk row is invalid")
        if not str(row.get("output_id") or ""):
            raise ValueError("logical chunk row is missing output_id")
        counts[kind] += 1
        rows.append(record)
    return rows, counts
