from __future__ import annotations

import errno
import hashlib
import multiprocessing
import os
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from cube_split.jobs import ray_partition_core as rpc

PAYLOAD = b"loader-owned-cog"
SOURCE_URI = "s3://cube/loader/dataset/a.tif"


class RecordingMinio:
    def __init__(self, etag: str = "etag-1", delay: float = 0.0, payload: bytes = PAYLOAD) -> None:
        self.downloads: list[tuple[str, str, str]] = []
        self.etag = etag
        self.delay = delay
        self.payload = payload
        self.range_calls: list[tuple[int, int]] = []

    def stat_object(self, bucket: str, key: str) -> SimpleNamespace:
        return SimpleNamespace(etag=self.etag, size=len(self.payload))

    def fget_object(self, bucket: str, key: str, target: str) -> None:
        self.downloads.append((bucket, key, target))
        if self.delay:
            time.sleep(self.delay)
        Path(target).write_bytes(self.payload)

    def get_object(self, *args, **kwargs):
        self.range_calls.append((kwargs.get("offset", 0), kwargs.get("length", 0)))
        raise AssertionError("small/no-ETag objects must keep using fget_object")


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


class RangeResponse:
    def __init__(self, body: bytes, *, status: int = 206) -> None:
        self._body = memoryview(body)
        self._position = 0
        self.status = status
        self.closed = False
        self.released = False

    def read(self, amount: int = -1) -> bytes:
        if self.closed:
            raise AssertionError("response read after close")
        if amount is None or amount < 0:
            amount = len(self._body) - self._position
        end = min(len(self._body), self._position + amount)
        chunk = bytes(self._body[self._position:end])
        self._position = end
        return chunk

    def close(self) -> None:
        self.closed = True

    def release_conn(self) -> None:
        self.released = True


class RangeMinio:
    def __init__(
        self,
        payload: bytes,
        *,
        etag: str = "etag-range",
        fail_enospc_once: bool = False,
        fail_on_call: int | None = None,
        delay: float = 0.03,
    ) -> None:
        self.payload = payload
        self.etag = etag
        self.fail_enospc_once = fail_enospc_once
        self.fail_on_call = fail_on_call
        self.delay = delay
        self.calls: list[tuple[int, int, dict[str, str]]] = []
        self.responses: list[RangeResponse] = []
        self.fget_calls = 0
        self._active = 0
        self.max_active = 0
        self._lock = threading.Lock()

    def stat_object(self, bucket: str, key: str) -> SimpleNamespace:
        return SimpleNamespace(etag=self.etag, size=len(self.payload))

    def fget_object(self, bucket: str, key: str, target: str) -> None:
        self.fget_calls += 1
        Path(target).write_bytes(self.payload)

    def get_object(self, bucket: str, key: str, *, offset: int = 0, length: int = 0, request_headers=None):
        headers = dict(request_headers or {})
        with self._lock:
            self._active += 1
            self.max_active = max(self.max_active, self._active)
            call_index = len(self.calls)
            self.calls.append((offset, length, headers))
            should_fail_enospc = self.fail_enospc_once and call_index == 0
            if should_fail_enospc:
                self.fail_enospc_once = False
        try:
            if self.delay:
                time.sleep(self.delay)
            if should_fail_enospc:
                raise OSError(errno.ENOSPC, "no space left on device")
            if headers.get("If-Match") != f'"{self.etag}"':
                raise RuntimeError("precondition failed")
            if self.fail_on_call is not None and call_index >= self.fail_on_call:
                raise RuntimeError("range GET precondition failed")
            body = self.payload[offset:offset + length]
            if len(body) != length:
                raise OSError(errno.EIO, "short range body")
            response = RangeResponse(body)
            with self._lock:
                self.responses.append(response)
            return response
        finally:
            with self._lock:
                self._active -= 1


def _concurrent_cache_worker(cache_dir_text, downloads, barrier, results, index) -> None:
    client = SharedCountingMinio(downloads)
    metrics: dict = {}
    barrier.wait(timeout=10)
    path = rpc.cache_source_cog(SOURCE_URI, Path(cache_dir_text), client, "cube", metrics=metrics)
    results.put((index, str(path), bool(metrics.get("cache_hit"))))


def test_cache_source_cog_reports_actual_cold_download_interval_only(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cube_split_source_cache"
    client = RecordingMinio(delay=0.05)
    intervals: list[tuple[float, float]] = []
    started = time.perf_counter()

    cached = rpc.cache_source_cog(
        SOURCE_URI,
        cache_dir,
        client,
        "cube",
        download_interval_observer=lambda start, end: intervals.append((start, end)),
    )

    finished = time.perf_counter()
    assert len(intervals) == 1
    transfer_started, transfer_finished = intervals[0]
    assert started <= transfer_started <= transfer_finished <= finished
    assert transfer_finished - transfer_started >= 0.03

    intervals.clear()
    assert rpc.cache_source_cog(
        SOURCE_URI,
        cache_dir,
        client,
        "cube",
        download_interval_observer=lambda start, end: intervals.append((start, end)),
    ) == cached
    assert intervals == []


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


def test_large_source_download_uses_parallel_if_match_ranges(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CUBE_SOURCE_CACHE_RANGE_THRESHOLD_BYTES", "1024")
    monkeypatch.setenv("CUBE_SOURCE_CACHE_RANGE_WORKERS", "4")
    payload = bytes(range(256)) * 256
    client = RangeMinio(payload)
    cache_dir = tmp_path / "cube_split_source_cache"

    cached = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")

    assert cached.read_bytes() == payload
    assert len(client.calls) == 4
    assert client.max_active >= 2
    assert all(headers == {"If-Match": '"etag-range"'} for _offset, _length, headers in client.calls)
    assert sorted((offset, length) for offset, length, _headers in client.calls) == [
        (0, len(payload) // 4),
        (len(payload) // 4, len(payload) // 4),
        (len(payload) // 2, len(payload) // 4),
        (3 * len(payload) // 4, len(payload) // 4),
    ]
    assert all(response.closed and response.released for response in client.responses)
    assert client.fget_calls == 0
    assert not cached.with_suffix(".tif.part").exists()
    assert rpc.cached_source_sha256(cached) == (hashlib.sha256(payload).hexdigest(), len(payload))


def test_range_download_cleans_temp_file_when_precondition_fails(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CUBE_SOURCE_CACHE_RANGE_THRESHOLD_BYTES", "1024")
    payload = bytes(range(256)) * 256
    client = RangeMinio(payload, fail_on_call=2)
    cache_dir = tmp_path / "cube_split_source_cache"

    with pytest.raises(RuntimeError, match="precondition failed"):
        rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")

    assert not list(cache_dir.rglob("*.part"))
    assert not list(cache_dir.rglob("*.tif"))
    assert not list(cache_dir.rglob("*.identity"))
    assert all(response.closed and response.released for response in client.responses)


def test_range_download_enospc_cleanup_and_retry(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CUBE_SOURCE_CACHE_RANGE_THRESHOLD_BYTES", "1024")
    payload = bytes(range(256)) * 256
    client = RangeMinio(payload, fail_enospc_once=True)
    cache_dir = tmp_path / "cube_split_source_cache"

    cached = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")

    assert cached.read_bytes() == payload
    assert client.fget_calls == 0
    assert len(client.calls) == 8
    assert all(response.closed and response.released for response in client.responses)


def test_large_source_without_etag_keeps_single_request_download_behavior(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CUBE_SOURCE_CACHE_RANGE_THRESHOLD_BYTES", "1")
    payload = bytes(range(256)) * 64
    client = RecordingMinio(etag="", payload=payload)
    cache_dir = tmp_path / "cube_split_source_cache"

    cached = rpc.cache_source_cog(SOURCE_URI, cache_dir, client, "cube")

    assert cached.read_bytes() == payload
    assert len(client.downloads) == 1
    assert client.range_calls == []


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
