from __future__ import annotations

import gzip
import json
from hashlib import sha256
from io import BytesIO
from typing import Any

import pytest

from cube_web.services.partition_chunk_validation import (
    LogicalChunkValidationError,
    descriptor_matches_manifest,
    iter_chunk_records,
    normalize_chunk_descriptors,
    normalize_planned_chunk_ids,
    validate_planned_chunk_descriptors,
    verify_chunk_object,
    verify_chunk_object_stat,
)


class _Response:
    def __init__(self, payload: bytes, block_size: int = 17) -> None:
        self._stream = BytesIO(payload)
        self._block_size = block_size
        self.closed = False
        self.released = False

    def read(self, _size: int = -1) -> bytes:
        return self._stream.read(self._block_size)

    def close(self) -> None:
        self.closed = True

    def release_conn(self) -> None:
        self.released = True


class _FakeMinio:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = dict(objects)

    def get_object(self, bucket: str, key: str) -> _Response:
        assert bucket == "cube"
        if key not in self.objects:
            raise KeyError(key)
        return _Response(self.objects[key])


def _chunk_bytes(rows: list[dict[str, Any]], *, sort: bool = True) -> bytes:
    if sort:
        rows = sorted(rows, key=lambda item: (item["kind"], str(item["row"].get("output_id") or "")))
    content = b"".join(
        json.dumps(row, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode("utf-8") + b"\n"
        for row in rows
    )
    return gzip.compress(content, mtime=0)


def _descriptor(version: str, body: bytes, counts: dict[str, int], chunk_id: str = "chunk-a") -> dict[str, Any]:
    return {
        "chunk_id": chunk_id,
        "object_uri": f"s3://cube/partition/dataset-a/versions/{version}/logical-chunks/{chunk_id}.jsonl.gz",
        "checksum": sha256(body).hexdigest(),
        "byte_size": len(body),
        "grid_cell_count": counts.get("grid_cells", 0),
        "tile_count": counts.get("tiles", 0),
        "index_count": counts.get("indexes", 0),
    }


def _rows() -> list[dict[str, Any]]:
    return [
        {"kind": "grid_cells", "row": {"output_id": "cell-a", "bbox": [0, 0, 1, 1]}},
        {"kind": "tiles", "row": {"output_id": "tile-a", "tile_uri": "s3://cube/source.tif"}},
        {"kind": "indexes", "row": {"output_id": "index-a", "attributes": {}}},
    ]


def test_verify_chunk_object_streams_records_and_checks_real_sha256() -> None:
    body = _chunk_bytes(_rows())
    descriptor = _descriptor("v1", body, {"grid_cells": 1, "tiles": 1, "indexes": 1})
    client = _FakeMinio({"partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz": body})

    counts = verify_chunk_object(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")

    assert counts == {"grid_cells": 1, "tiles": 1, "indexes": 1}

    tampered = _chunk_bytes(_rows() + [{"kind": "tiles", "row": {"output_id": "tile-extra"}}])
    client.objects["partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz"] = tampered
    with pytest.raises(LogicalChunkValidationError, match="size mismatch|sha256 mismatch"):
        verify_chunk_object(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")


def test_iter_chunk_records_rejects_tampered_body_with_same_size() -> None:
    body = _chunk_bytes(_rows())
    descriptor = _descriptor("v1", body, {"grid_cells": 1, "tiles": 1, "indexes": 1})
    tampered = bytearray(body)
    tampered[len(tampered) // 2] ^= 0xFF
    client = _FakeMinio({"partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz": bytes(tampered)})

    with pytest.raises(LogicalChunkValidationError):
        verify_chunk_object(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")


def test_iter_chunk_records_rejects_missing_object_and_outside_prefix() -> None:
    body = _chunk_bytes(_rows())
    descriptor = _descriptor("v1", body, {"grid_cells": 1, "tiles": 1, "indexes": 1})
    client = _FakeMinio({})
    with pytest.raises(LogicalChunkValidationError, match="object is missing"):
        verify_chunk_object(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")

    outside = {**descriptor, "object_uri": "s3://cube/partition/other/versions/v1/logical-chunks/chunk-a.jsonl.gz"}
    with pytest.raises(LogicalChunkValidationError, match="outside the immutable output prefix"):
        verify_chunk_object(client, outside, bucket="cube", dataset_id="dataset-a", output_version="v1")


def test_iter_chunk_records_rejects_invalid_row_and_count_mismatch() -> None:
    body = _chunk_bytes([{"kind": "tiles", "row": {"source_asset_id": "asset-a"}}])
    descriptor = _descriptor("v1", body, {"tiles": 1})
    client = _FakeMinio({"partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz": body})
    with pytest.raises(LogicalChunkValidationError, match="missing output_id"):
        verify_chunk_object(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")

    valid_body = _chunk_bytes(_rows())
    valid_descriptor = _descriptor("v1", valid_body, {"tiles": 1})
    client = _FakeMinio({"partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz": valid_body})
    with pytest.raises(LogicalChunkValidationError, match="counts do not match manifest"):
        verify_chunk_object(client, valid_descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")


def test_planned_id_normalization_and_descriptor_plan_validation() -> None:
    assert normalize_planned_chunk_ids(None) is None
    assert normalize_planned_chunk_ids(["chunk-a", "chunk-b"]) == ("chunk-a", "chunk-b")
    with pytest.raises(ValueError, match="unique"):
        normalize_planned_chunk_ids(["chunk-a", "chunk-a"])
    with pytest.raises(ValueError, match="non-empty"):
        normalize_planned_chunk_ids(["chunk-a", " "])

    descriptors = normalize_chunk_descriptors([
        {"chunk_id": "chunk-a"},
        {"chunk_id": "chunk-b"},
    ])
    validate_planned_chunk_descriptors(("chunk-b", "chunk-a"), descriptors)
    with pytest.raises(LogicalChunkValidationError, match="plan mismatch"):
        validate_planned_chunk_descriptors(("chunk-a",), descriptors)
    with pytest.raises(LogicalChunkValidationError, match="duplicate"):
        normalize_chunk_descriptors([{"chunk_id": "chunk-a"}, {"chunk_id": "chunk-a"}])


def test_descriptor_matches_manifest_compares_identity_and_counts() -> None:
    body = _chunk_bytes(_rows())
    descriptor = _descriptor("v1", body, {"grid_cells": 1, "tiles": 1, "indexes": 1})
    manifest = {**descriptor, "status": "ready"}

    assert descriptor_matches_manifest(descriptor, manifest)
    assert not descriptor_matches_manifest({**descriptor, "checksum": "0" * 64}, manifest)
    assert not descriptor_matches_manifest({**descriptor, "tile_count": 2}, manifest)
    assert not descriptor_matches_manifest({**descriptor, "object_uri": "s3://cube/other"}, manifest)


def test_iter_chunk_records_handles_gzip_split_across_reads() -> None:
    rows = _rows()
    body = _chunk_bytes(rows)
    descriptor = _descriptor("v1", body, {"grid_cells": 1, "tiles": 1, "indexes": 1})
    client = _FakeMinio({"partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz": body})

    records = list(iter_chunk_records(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1"))

    assert [record["row"]["output_id"] for record in records] == ["cell-a", "index-a", "tile-a"]


def test_verify_chunk_object_stat_checks_size_and_metadata_without_download() -> None:
    from types import SimpleNamespace

    body = _chunk_bytes(_rows())
    descriptor = _descriptor("v1", body, {"grid_cells": 1, "tiles": 1, "indexes": 1})
    key = "partition/dataset-a/versions/v1/logical-chunks/chunk-a.jsonl.gz"

    class _StatMinio:
        def __init__(self, stats: dict[str, SimpleNamespace]) -> None:
            self.stats = stats

        def stat_object(self, bucket: str, object_key: str) -> SimpleNamespace:
            assert bucket == "cube"
            if object_key not in self.stats:
                raise FileNotFoundError(object_key)
            return self.stats[object_key]

        def get_object(self, *_args, **_kwargs):
            raise AssertionError("stat verification must not download the chunk object")

    client = _StatMinio({
        key: SimpleNamespace(size=len(body), metadata={"x-amz-meta-checksum-sha256": descriptor["checksum"]})
    })
    verify_chunk_object_stat(client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")

    bad_size = _StatMinio({key: SimpleNamespace(size=len(body) + 1, metadata={})})
    with pytest.raises(LogicalChunkValidationError, match="size mismatch"):
        verify_chunk_object_stat(bad_size, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")

    bad_sha = _StatMinio({
        key: SimpleNamespace(size=len(body), metadata={"x-amz-meta-checksum-sha256": "0" * 64})
    })
    with pytest.raises(LogicalChunkValidationError, match="sha256 mismatch"):
        verify_chunk_object_stat(bad_sha, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")

    empty_client = _StatMinio({})
    with pytest.raises(LogicalChunkValidationError, match="object is missing"):
        verify_chunk_object_stat(empty_client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="v1")
