from __future__ import annotations

import hashlib
import multiprocessing
import os
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from cube_split.jobs import ray_partition_core as rpc

PAYLOAD = b"loader-owned-cog"
SOURCE_URI = "s3://cube/loader/dataset/a.tif"


class RecordingMinio:
    def __init__(self, etag: str = "etag-1", delay: float = 0.0) -> None:
        self.downloads: list[tuple[str, str, str]] = []
        self.etag = etag
        self.delay = delay

    def stat_object(self, bucket: str, key: str) -> SimpleNamespace:
        return SimpleNamespace(etag=self.etag, size=len(PAYLOAD))

    def fget_object(self, bucket: str, key: str, target: str) -> None:
        self.downloads.append((bucket, key, target))
        if self.delay:
            time.sleep(self.delay)
        Path(target).write_bytes(PAYLOAD)


class SharedCountingMinio:
    def __init__(self, downloads) -> None:
        self.downloads = downloads

    def stat_object(self, bucket: str, key: str) -> SimpleNamespace:
        return SimpleNamespace(etag="etag-shared", size=len(PAYLOAD))

    def fget_object(self, bucket: str, key: str, target: str) -> None:
        with self.downloads.get_lock():
            self.downloads.value += 1
        time.sleep(0.2)
        Path(target).write_bytes(PAYLOAD)


def _concurrent_cache_worker(cache_dir_text, downloads, barrier, results, index) -> None:
    client = SharedCountingMinio(downloads)
    metrics: dict = {}
    barrier.wait(timeout=10)
    path = rpc.cache_source_cog(SOURCE_URI, Path(cache_dir_text), client, "cube", metrics=metrics)
    results.put((index, str(path), bool(metrics.get("cache_hit"))))


def test_cache_download_and_hit_do_not_read_source_bytes_for_digest(tmp_path: Path, monkeypatch) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    client = RecordingMinio()
    original_identity = rpc._local_file_identity

    def fail_rehash(_path: Path) -> str:
        raise AssertionError("cache download/hit must not hash non-checksum sources")

    monkeypatch.setattr(rpc, "_local_file_identity", fail_rehash)
    first = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")
    metrics: dict = {}
    second = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube", metrics=metrics)

    assert first == second
    assert metrics["cache_hit"] is True
    assert len(client.downloads) == 1
    assert not list(cache_dir.rglob("*.lock"))

    monkeypatch.setattr(rpc, "_local_file_identity", original_identity)
    expected = (hashlib.sha256(PAYLOAD).hexdigest(), len(PAYLOAD))
    assert rpc.cached_source_checksum(first) == (expected[0], expected[1], False)

    monkeypatch.setattr(rpc, "_local_file_identity", fail_rehash)
    assert rpc.cached_source_sha256(first) == expected
    assert rpc.cached_source_checksum(first) == (expected[0], expected[1], True)
    assert len(client.downloads) == 1


def test_legacy_sidecar_verifies_content_once_then_upgrades_stat_identity(tmp_path: Path, monkeypatch) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    client = RecordingMinio()
    cached = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")
    assert rpc.cached_source_sha256(cached) == (hashlib.sha256(PAYLOAD).hexdigest(), len(PAYLOAD))
    sidecar = cached.with_name(f"{cached.name}.identity")
    legacy_lines = [line for line in sidecar.read_text(encoding="utf-8").splitlines() if not line.startswith("stat=")]
    sidecar.write_text("\n".join(legacy_lines), encoding="utf-8")

    original = rpc._local_file_identity
    calls: list[Path] = []

    def spy(path: Path) -> str:
        calls.append(path)
        return original(path)

    monkeypatch.setattr(rpc, "_local_file_identity", spy)
    metrics: dict = {}
    assert rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube", metrics=metrics) == cached
    assert metrics["cache_hit"] is True
    assert len(client.downloads) == 1
    assert len(calls) == 1
    assert "stat=" in sidecar.read_text(encoding="utf-8")

    calls.clear()
    assert rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube") == cached
    assert len(calls) == 0


def test_tampered_cache_file_same_size_is_detected_and_redownloaded(tmp_path: Path, monkeypatch) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    client = RecordingMinio()
    cached = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")
    assert rpc.cached_source_sha256(cached) == (hashlib.sha256(PAYLOAD).hexdigest(), len(PAYLOAD))
    previous_stat = rpc._local_stat_identity(cached)
    original_stat = cached.stat()
    cached.write_bytes(b"x" * len(PAYLOAD))
    os.utime(cached, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns + 1_000_000_000))
    assert rpc._local_stat_identity(cached) != previous_stat
    assert rpc.cached_source_sha256(cached) is None

    metrics: dict = {}
    refreshed = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube", metrics=metrics)

    assert refreshed == cached
    assert metrics["cache_hit"] is False
    assert len(client.downloads) == 2
    assert refreshed.read_bytes() == PAYLOAD
    assert rpc.cached_source_sha256(refreshed) == (hashlib.sha256(PAYLOAD).hexdigest(), len(PAYLOAD))


def test_remote_without_etag_never_reuses_cached_source(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    client = RecordingMinio(etag="")

    first = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")
    second = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")

    assert first == second
    assert len(client.downloads) == 2


def test_concurrent_processes_download_immutable_source_once(tmp_path: Path) -> None:
    if "fork" not in multiprocessing.get_all_start_methods():
        pytest.skip("requires fork for cross-process cache coordination")
    ctx = multiprocessing.get_context("fork")
    cache_dir = tmp_path / "cube_split_source_cache"
    downloads = ctx.Value("i", 0)
    barrier = ctx.Barrier(4)
    results = ctx.Queue()
    processes = [
        ctx.Process(target=_concurrent_cache_worker, args=(str(cache_dir), downloads, barrier, results, idx))
        for idx in range(4)
    ]
    for process in processes:
        process.start()
    for process in processes:
        process.join(timeout=15)
        assert process.exitcode == 0
    outcomes = [results.get(timeout=5) for _ in processes]

    assert downloads.value == 1
    assert len({path for _idx, path, _hit in outcomes}) == 1
    assert [hit for _idx, _path, hit in outcomes].count(False) == 1
    assert [hit for _idx, _path, hit in outcomes].count(True) == 3
    assert Path(outcomes[0][1]).read_bytes() == PAYLOAD
