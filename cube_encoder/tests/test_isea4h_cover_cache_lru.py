"""Unit test for bounded LRU _COVER_INDEX_CACHE in ISEA4HEngine."""

from __future__ import annotations

from grid_core.app.engines import isea4h_engine


def test_isea4h_cover_index_cache_bounded_lru(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ISEA4H_COVER_INDEX_CACHE_MAX_SIZE", "2")
    with isea4h_engine._COVER_INDEX_CACHE_LOCK:
        saved = dict(isea4h_engine._COVER_INDEX_CACHE)
        isea4h_engine._COVER_INDEX_CACHE.clear()
    engine = isea4h_engine.ISEA4HEngine()
    broad_aoi = {
        "type": "Polygon",
        "coordinates": [[[0.0, 0.0], [20.0, 0.0], [20.0, 20.0], [0.0, 20.0], [0.0, 0.0]]],
    }
    try:
        engine._cover_cells(broad_aoi, 0, "intersect")
        engine._cover_cells(broad_aoi, 1, "intersect")
        # Hit level 0 so level 1 becomes LRU.
        engine._cover_cells(broad_aoi, 0, "intersect")
        # Insert level 2 -> evicts level 1.
        engine._cover_cells(broad_aoi, 2, "intersect")
        with isea4h_engine._COVER_INDEX_CACHE_LOCK:
            keys = list(isea4h_engine._COVER_INDEX_CACHE.keys())
        assert len(keys) == 2
        assert keys == [0, 2]
    finally:
        with isea4h_engine._COVER_INDEX_CACHE_LOCK:
            isea4h_engine._COVER_INDEX_CACHE.clear()
            isea4h_engine._COVER_INDEX_CACHE.update(saved)
