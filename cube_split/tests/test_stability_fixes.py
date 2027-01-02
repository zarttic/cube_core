"""Unit tests for P0+P1 long-term runtime stability fixes in cube_split."""

from __future__ import annotations

import fcntl
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from cube_split.jobs import logical_row_writer as lrw
from cube_split.jobs import ray_entity_dataset_job as redj
from cube_split.jobs import ray_partition_core as rpc
from cube_split.partition_timing import TimingRecorder


class _SizedMinio:
    def __init__(self, payloads: dict[str, bytes]) -> None:
        self.payloads = payloads
        self.downloads: list[str] = []

    def stat_object(self, bucket: str, key: str) -> SimpleNamespace:
        data = self.payloads[key]
        return SimpleNamespace(etag=f"etag-{key}", size=len(data))

    def fget_object(self, bucket: str, key: str, target: str) -> None:
        self.downloads.append(key)
        Path(target).write_bytes(self.payloads[key])


def test_source_cache_proactive_lru_eviction_and_lock_protection(tmp_path: Path, monkeypatch) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    payloads = {
        "a.tif": b"a" * 1000,
        "b.tif": b"b" * 1000,
        "c.tif": b"c" * 1000,
        "d.tif": b"d" * 1000,
    }
    client = _SizedMinio(payloads)
    # Disable eviction while populating 4 files (4000+ bytes total including sidecars).
    monkeypatch.setenv("CUBE_SOURCE_CACHE_MAX_BYTES", "0")
    p_a = rpc.cache_source_cog("s3://cube/a.tif", cache_dir, client, "cube")
    p_b = rpc.cache_source_cog("s3://cube/b.tif", cache_dir, client, "cube")
    p_c = rpc.cache_source_cog("s3://cube/c.tif", cache_dir, client, "cube")

    base = time.time() - 600
    for idx, p in enumerate((p_a, p_b, p_c)):
        os.utime(p, (base + idx * 10, base + idx * 10))
        rpc._write_identity_sidecar(
            p,
            remote=rpc._read_identity_sidecar(p)["remote"],
            stat=rpc._local_stat_identity(p),
        )

    # Touch p_a via cache hit (>60s old): must refresh mtime AND keep hit valid without redownload.
    metrics: dict = {}
    assert rpc.cache_source_cog("s3://cube/a.tif", cache_dir, client, "cube", metrics=metrics) == p_a
    assert metrics["cache_hit"] is True
    assert len(client.downloads) == 3

    # Hold an exclusive flock on p_b (oldest remaining) so eviction MUST skip it.
    lock_b = rpc._cache_lock_path_for_target(p_b)
    lock_b.parent.mkdir(parents=True, exist_ok=True)
    with lock_b.open("a+") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            # Cap = 3200 -> 4 files (~4300B) exceeds cap; low watermark = 2400.
            # Order: p_b (locked -> skipped), p_c (evicted), p_a (evicted if still >2400), p_d (protected).
            monkeypatch.setenv("CUBE_SOURCE_CACHE_MAX_BYTES", "3200")
            p_d = rpc.cache_source_cog("s3://cube/d.tif", cache_dir, client, "cube")
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    assert p_d.exists()  # newly downloaded target is protected
    assert p_b.exists()  # actively locked target is never deleted
    assert not p_c.exists()  # oldest unlocked file evicted
    assert not rpc._identity_sidecar_path(p_c).exists()


def test_source_cache_hit_keeps_stat_identity_valid_after_mtime_touch(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    client = _SizedMinio({"x.tif": b"hello-world"})
    p_x = rpc.cache_source_cog("s3://cube/x.tif", cache_dir, client, "cube")
    old = time.time() - 300
    os.utime(p_x, (old, old))
    rpc._write_identity_sidecar(
        p_x,
        remote=rpc._read_identity_sidecar(p_x)["remote"],
        stat=rpc._local_stat_identity(p_x),
    )

    m1: dict = {}
    assert rpc.cache_source_cog("s3://cube/x.tif", cache_dir, client, "cube", metrics=m1) == p_x
    assert m1["cache_hit"] is True
    assert p_x.stat().st_mtime > old + 100

    # Immediate second call must still hit (sidecar stat matches touched mtime).
    m2: dict = {}
    assert rpc.cache_source_cog("s3://cube/x.tif", cache_dir, client, "cube", metrics=m2) == p_x
    assert m2["cache_hit"] is True
    assert len(client.downloads) == 1


def test_source_cache_local_locks_prunes_only_unlocked_entries() -> None:
    with rpc._SOURCE_CACHE_LOCAL_LOCKS_GUARD:
        original = dict(rpc._SOURCE_CACHE_LOCAL_LOCKS)
        rpc._SOURCE_CACHE_LOCAL_LOCKS.clear()
    try:
        held_lock = rpc._source_cache_local_lock(Path("/tmp/held.lock"))
        held_lock.acquire()
        try:
            for idx in range(rpc._SOURCE_CACHE_LOCAL_LOCKS_MAX_SIZE + 50):
                rpc._source_cache_local_lock(Path(f"/tmp/k_{idx}.lock"))
            with rpc._SOURCE_CACHE_LOCAL_LOCKS_GUARD:
                assert "/tmp/held.lock" in rpc._SOURCE_CACHE_LOCAL_LOCKS
                assert rpc._SOURCE_CACHE_LOCAL_LOCKS["/tmp/held.lock"] is held_lock
                assert len(rpc._SOURCE_CACHE_LOCAL_LOCKS) <= rpc._SOURCE_CACHE_LOCAL_LOCKS_MAX_SIZE
        finally:
            held_lock.release()
    finally:
        with rpc._SOURCE_CACHE_LOCAL_LOCKS_GUARD:
            rpc._SOURCE_CACHE_LOCAL_LOCKS.clear()
            rpc._SOURCE_CACHE_LOCAL_LOCKS.update(original)


def test_entity_cover_and_checksum_caches_are_bounded_lru(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CUBE_ENTITY_COVER_CACHE_MAX_SIZE", "2")
    monkeypatch.setenv("CUBE_SOURCE_CHECKSUM_CACHE_MAX_SIZE", "2")

    calls = 0

    class FakeSDK:
        def cover(self, **kwargs):
            nonlocal calls
            calls += 1
            return []

    monkeypatch.setattr("grid_core.sdk.CubeEncoderSDK", FakeSDK)
    with redj._ENTITY_COVER_CACHE_LOCK:
        saved_cover = dict(redj._ENTITY_COVER_CACHE)
        redj._ENTITY_COVER_CACHE.clear()
    with redj._SOURCE_CHECKSUM_CACHE_LOCK:
        saved_checksum = dict(redj._SOURCE_CHECKSUM_CACHE)
        redj._SOURCE_CHECKSUM_CACHE.clear()
    try:
        t = TimingRecorder("test")
        redj._entity_cover_cells(grid_type="isea4h", requested_grid_level=6, cover_mode="intersect", asset_bbox=[0, 0, 1, 1], timing=t)
        redj._entity_cover_cells(grid_type="isea4h", requested_grid_level=6, cover_mode="intersect", asset_bbox=[1, 0, 2, 1], timing=t)
        # Hit first entry so second becomes LRU.
        redj._entity_cover_cells(grid_type="isea4h", requested_grid_level=6, cover_mode="intersect", asset_bbox=[0, 0, 1, 1], timing=t)
        # Insert third entry -> evicts second, keeps first & third.
        redj._entity_cover_cells(grid_type="isea4h", requested_grid_level=6, cover_mode="intersect", asset_bbox=[2, 0, 3, 1], timing=t)
        assert calls == 3
        with redj._ENTITY_COVER_CACHE_LOCK:
            keys = list(redj._ENTITY_COVER_CACHE.keys())
        assert len(keys) == 2
        assert keys[0][3] == (0.0, 0.0, 1.0, 1.0)
        assert keys[1][3] == (2.0, 0.0, 3.0, 1.0)

        files = []
        for idx in range(3):
            f = tmp_path / f"f{idx}.tif"
            f.write_bytes(f"data-{idx}".encode())
            files.append(f)
        assert redj._sha256_file_cached(files[0])[2] is False
        assert redj._sha256_file_cached(files[1])[2] is False
        assert redj._sha256_file_cached(files[0])[2] is True  # promotes files[0]
        assert redj._sha256_file_cached(files[2])[2] is False  # evicts files[1]
        with redj._SOURCE_CHECKSUM_CACHE_LOCK:
            ck_paths = [k[0] for k in redj._SOURCE_CHECKSUM_CACHE.keys()]
        assert ck_paths == [str(files[0]), str(files[2])]
    finally:
        with redj._ENTITY_COVER_CACHE_LOCK:
            redj._ENTITY_COVER_CACHE.clear()
            redj._ENTITY_COVER_CACHE.update(saved_cover)
        with redj._SOURCE_CHECKSUM_CACHE_LOCK:
            redj._SOURCE_CHECKSUM_CACHE.clear()
            redj._SOURCE_CHECKSUM_CACHE.update(saved_checksum)


def test_cached_remote_reuses_handle_applies_max_calls_and_falls_back(monkeypatch) -> None:
    monkeypatch.setenv("CUBE_RAY_WORKER_MAX_CALLS", "50")

    class KwargRay:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def remote(self, *args, **kwargs):
            if args and not kwargs:
                raise AssertionError("expected max_calls kwarg path")
            self.calls.append(kwargs)
            return lambda fn: ("wrapped", fn, kwargs)

    class LegacyFakeRay:
        def __init__(self) -> None:
            self.calls = 0

        def remote(self, fn):
            self.calls += 1
            return ("legacy", fn)

    def sample_fn(x):
        return x

    kw_ray = KwargRay()
    h1 = redj._cached_remote(kw_ray, sample_fn)
    h2 = redj._cached_remote(kw_ray, sample_fn)
    assert h1 == h2 == ("wrapped", sample_fn, {"max_calls": 50})
    assert len(kw_ray.calls) == 1

    legacy = LegacyFakeRay()
    l1 = redj._cached_remote(legacy, sample_fn)
    l2 = redj._cached_remote(legacy, sample_fn)
    assert l1 == l2 == ("legacy", sample_fn)
    assert legacy.calls == 1


def test_logical_row_writer_connection_idle_ttl_and_max_lifetime(monkeypatch) -> None:
    created: list[object] = []

    class FakeConn:
        def __init__(self) -> None:
            self.closed = False
            created.append(self)

        def close(self) -> None:
            self.closed = True

    class FakePsycopg:
        def __init__(self) -> None:
            self.connect_kwargs: list[dict] = []

        def connect(self, dsn, **kwargs):
            self.connect_kwargs.append(kwargs)
            return FakeConn()

    fake_now = [100.0]
    monkeypatch.setattr(lrw.time, "monotonic", lambda: fake_now[0])
    monkeypatch.setenv("CUBE_LOGICAL_WRITER_CONN_IDLE_TTL_SECONDS", "10")
    monkeypatch.setenv("CUBE_LOGICAL_WRITER_CONN_MAX_LIFETIME_SECONDS", "25")
    monkeypatch.setenv("CUBE_LOGICAL_WRITER_CONNECT_TIMEOUT_SECONDS", "7")

    psycopg = FakePsycopg()
    old_entry = getattr(lrw._CONNECTION_CACHE, "entry", None)
    lrw._CONNECTION_CACHE.entry = None
    try:
        c1, _ = lrw._cached_connection(psycopg, "postgresql://dsn")
        assert psycopg.connect_kwargs[0]["connect_timeout"] == 7

        # Within idle TTL and lifetime -> reused.
        fake_now[0] = 105.0
        c2, _ = lrw._cached_connection(psycopg, "postgresql://dsn")
        assert c2 is c1 and not c1.closed

        # Exceeds idle TTL (116 - 105 = 11 > 10) -> recycled.
        fake_now[0] = 116.0
        c3, _ = lrw._cached_connection(psycopg, "postgresql://dsn")
        assert c3 is not c1 and c1.closed

        # Keep alive past max lifetime (116 -> 124 -> 132 -> 140 -> 142; age = 26 > 25) -> recycled.
        for t in (124.0, 132.0, 140.0):
            fake_now[0] = t
            assert lrw._cached_connection(psycopg, "postgresql://dsn")[0] is c3
        fake_now[0] = 142.0
        c4, _ = lrw._cached_connection(psycopg, "postgresql://dsn")
        assert c4 is not c3 and c3.closed
    finally:
        lrw._CONNECTION_CACHE.entry = old_entry
