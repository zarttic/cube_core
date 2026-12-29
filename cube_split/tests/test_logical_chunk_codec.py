"""Unit tests for logical chunk codec gzip level configuration and compatibility."""

from __future__ import annotations

import gzip

from cube_split.jobs.logical_chunk_codec import (
    DEFAULT_LOGICAL_CHUNK_GZIP_LEVEL,
    compress_logical_chunk,
    decode_logical_chunk_rows,
    logical_chunk_gzip_level,
    serialize_logical_chunk_rows,
)


def _sample_rows() -> list[dict]:
    return [
        {"kind": "grid_cells", "row": {"output_id": "cell-1", "space_code": "u4pr", "grid_level": 4}},
        {"kind": "tiles", "row": {"output_id": "tile-1", "band_code": "B04"}},
        {"kind": "indexes", "row": {"output_id": "index-1", "st_code": "u4pr-20260701"}},
    ]


def test_default_gzip_level_is_fast_and_deterministic(monkeypatch) -> None:
    monkeypatch.delenv("CUBE_LOGICAL_CHUNK_GZIP_LEVEL", raising=False)
    content = serialize_logical_chunk_rows(_sample_rows())

    assert logical_chunk_gzip_level() == DEFAULT_LOGICAL_CHUNK_GZIP_LEVEL == 1
    compressed = compress_logical_chunk(content)
    assert compressed == gzip.compress(content, compresslevel=1, mtime=0)
    assert compressed == compress_logical_chunk(content)


def test_gzip_level_env_override_and_cross_level_decode(monkeypatch) -> None:
    content = serialize_logical_chunk_rows(_sample_rows())

    monkeypatch.setenv("CUBE_LOGICAL_CHUNK_GZIP_LEVEL", "6")
    assert logical_chunk_gzip_level() == 6
    body_l6 = compress_logical_chunk(content)
    assert body_l6 == gzip.compress(content, compresslevel=6, mtime=0)

    body_l9 = compress_logical_chunk(content, compresslevel=9)
    assert body_l9 == gzip.compress(content, compresslevel=9, mtime=0)

    for body in (compress_logical_chunk(content, compresslevel=1), body_l6, body_l9):
        rows, counts = decode_logical_chunk_rows(body)
        assert counts == {"grid_cells": 1, "tiles": 1, "indexes": 1}
        assert len(rows) == 3
