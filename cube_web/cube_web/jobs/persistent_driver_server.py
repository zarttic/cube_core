"""Long-lived Ray Job driver serving partition attempts over a private HTTP API."""
from __future__ import annotations

import argparse
import hmac
import ipaddress
import json
import logging
import os
import re
import signal
import socket
import threading
import time
import zlib
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import quote, urlparse

from cube_split.jobs.dispatch_limits import dispatch_slot_context
from cube_split.logging_config import configure_logging, logging_context, ray_logging_level

logger = logging.getLogger(__name__)

DEFAULT_PORT = 18446
MAX_EXECUTOR_WORKERS = 8
DEFAULT_MAX_HTTP_CONCURRENCY = 64
MAX_TRACKED_JOBS = 1000
WARMUP_TASK_LIMIT = 24
WARMUP_TASK_RESOURCE = "cube_partition_worker"
MAX_REQUEST_BODY_BYTES = 1024 * 1024
_TERMINAL_STATUSES = frozenset({"SUCCEEDED", "FAILED", "STOPPED"})
_ALLOWED_STATUSES = frozenset({"PENDING", "RUNNING", *_TERMINAL_STATUSES})
_SUBMISSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,254}$")

_JOBS: OrderedDict[str, dict[str, Any]] = OrderedDict()
_JOBS_LOCK = threading.Lock()
_WARM_LOCK = threading.Lock()
_WARMED_WORKERS = 0
_WARMED_HOSTS: list[str] = []
_RAY: Any = None
_EXECUTOR: ThreadPoolExecutor | None = None
_INSPECT_QUALITY_REMOTE: Any = None


def _import_optional(name: str) -> None:
    try:
        __import__(name)
    except Exception as exc:  # pragma: no cover - startup diagnostics
        logger.warning("driver.preimport_failed module=%s error_type=%s", name, type(exc).__name__)


def _preimport() -> None:
    """Load the hot partition worker modules once in the persistent driver."""
    for name in (
        "cube_web.jobs.partition_batch_job",
        "cube_web.services.quality_object_reader",
        "cube_split.jobs.ray_logical_chunk_job",
        "cube_split.jobs.ray_entity_dataset_job",
        "cube_encoder.grid_core.app.services.grid_service",
        "rasterio",
        "shapely",
        "pyproj",
        "psycopg",
        "minio",
        "numpy",
    ):
        _import_optional(name)


def _warmup_worker_task() -> dict[str, Any]:
    """Pre-import worker-side modules and hold the CPU slot briefly for spread."""
    for module_name in (
        "cube_split.jobs.ray_logical_chunk_job",
        "cube_split.jobs.ray_entity_dataset_job",
        "cube_split.jobs.ray_partition_core",
        "cube_web.services.quality_object_reader",
        "cube_encoder.grid_core.app.services.grid_service",
        "rasterio",
        "shapely",
        "pyproj",
        "psycopg",
        "minio",
        "numpy",
    ):
        try:
            __import__(module_name)
        except Exception:
            pass
    time.sleep(0.4)
    return {"hostname": socket.gethostname(), "pid": os.getpid()}


def _make_warmup_remote(ray: Any):
    return ray.remote(num_cpus=1, resources={WARMUP_TASK_RESOURCE: 0.001})(_warmup_worker_task)


def _warm_workers() -> dict[str, Any]:
    """Launch one short task per available CPU slot on worker pods."""
    global _WARMED_WORKERS, _WARMED_HOSTS
    with _WARM_LOCK:
        ray = _RAY
        if ray is None:
            return {"warmed_workers": 0, "hosts": [], "requested": 0, "error": "ray is not initialized"}
        try:
            resources = ray.cluster_resources()
        except Exception:
            logger.exception("driver.warmup_cluster_resources_failed")
            return {"warmed_workers": 0, "hosts": [], "requested": 0, "error": "cluster resources unavailable"}
        try:
            cpu_slots = int(float(resources.get("CPU", 0) or 0))
        except (TypeError, ValueError):
            cpu_slots = 0
        try:
            named_slots = int(float(resources.get(WARMUP_TASK_RESOURCE, 0) or 0))
        except (TypeError, ValueError):
            named_slots = 0
        count = min(max(cpu_slots, 0), WARMUP_TASK_LIMIT)
        if count <= 0:
            count = min(max(named_slots, 0), WARMUP_TASK_LIMIT)
        if count <= 0:
            return {"warmed_workers": 0, "hosts": [], "requested": 0, "error": "no eligible worker capacity"}
        warmer = _make_warmup_remote(ray)
        started = time.monotonic()
        refs = []
        for _ in range(count):
            try:
                refs.append(warmer.remote())
            except Exception:
                logger.exception("driver.warmup_submit_failed")
        results: list[dict[str, Any]] = []
        for ref in refs:
            try:
                value = ray.get(ref, timeout=120)
                if isinstance(value, dict):
                    results.append(value)
            except Exception as exc:
                logger.warning("driver.warmup_task_failed error_type=%s", type(exc).__name__)
        hosts = sorted({str(item.get("hostname") or "") for item in results if item.get("hostname")})
        _WARMED_WORKERS = len(results)
        _WARMED_HOSTS = hosts
        summary = {
            "warmed_workers": len(results),
            "hosts": hosts,
            "requested": count,
            "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
        }
        logger.info(
            "driver.warmup_complete warmed_workers=%s requested=%s hosts=%s elapsed_ms=%s",
            summary["warmed_workers"], count, len(hosts), summary["elapsed_ms"],
        )
        return summary


def _prune_locked() -> None:
    if len(_JOBS) <= MAX_TRACKED_JOBS:
        return
    for submission_id in list(_JOBS):
        if len(_JOBS) <= MAX_TRACKED_JOBS:
            break
        if _JOBS[submission_id].get("status") in _TERMINAL_STATUSES:
            _JOBS.pop(submission_id, None)


def _public_job_record_locked(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "SUBMISSION",
        "submission_id": record["submission_id"],
        "status": record["status"],
        "metadata": dict(record.get("metadata") or {}),
    }


def _job_counts_locked() -> tuple[int, int]:
    active = 0
    completed = 0
    for record in _JOBS.values():
        status = record.get("status")
        if status in _TERMINAL_STATUSES:
            completed += 1
        else:
            active += 1
    return active, completed


def _preferred_quality_node_ids(ray: Any) -> list[str]:
    raw_cidrs = os.environ.get("CUBE_ENTITY_PREFERRED_NODE_CIDRS", "").strip()
    networks = []
    for entry in raw_cidrs.split(","):
        text = entry.strip()
        if not text:
            continue
        try:
            networks.append(ipaddress.ip_network(text, strict=False))
        except ValueError:
            continue
    preferred: list[str] = []
    fallback: list[str] = []
    try:
        nodes = ray.nodes()
    except Exception:
        return []
    for node in nodes:
        if not node.get("Alive"):
            continue
        resources = node.get("Resources") or {}
        if float(resources.get(WARMUP_TASK_RESOURCE, 0) or 0) <= 0:
            continue
        node_id = str(node.get("NodeID") or "")
        if not node_id:
            continue
        fallback.append(node_id)
        if networks:
            addr_raw = str(node.get("NodeManagerAddress") or "").strip()
            try:
                addr = ipaddress.ip_address(addr_raw)
                if any(addr in net for net in networks):
                    preferred.append(node_id)
            except ValueError:
                pass
    return sorted(preferred) if preferred else sorted(fallback)


def _inspect_quality_asset_worker(asset: dict[str, Any], cache_dir: str) -> dict[str, Any]:
    from cube_web.services.quality_object_reader import QualityObjectReader

    uri = str(asset.get("uri") or "").strip()
    source_format = str(asset.get("source_format") or "cog").strip()
    expected_checksum = asset.get("expected_checksum")
    if expected_checksum is not None:
        expected_checksum = str(expected_checksum).strip() or None
    sample_pixels = bool(asset.get("sample_pixels", True))
    reader = QualityObjectReader(
        source_cache_dir=cache_dir,
        use_process_cache=True,
    )
    try:
        inspection = reader.inspect(
            uri,
            source_format,
            sample_pixels=sample_pixels,
            expected_checksum=expected_checksum,
        )
        return {
            "uri": uri,
            "source_format": source_format,
            "expected_checksum": expected_checksum,
            "ok": True,
            "inspection": asdict(inspection),
            "hostname": socket.gethostname(),
        }
    except Exception as exc:
        return {
            "uri": uri,
            "source_format": source_format,
            "expected_checksum": expected_checksum,
            "ok": False,
            "error_type": type(exc).__name__,
            "error": str(exc)[:300],
            "hostname": socket.gethostname(),
        }


def _inspect_quality_assets(assets: list[dict[str, Any]]) -> dict[str, Any]:
    global _INSPECT_QUALITY_REMOTE
    ray = _RAY
    if ray is None or not ray.is_initialized():
        raise RuntimeError("ray is not initialized")
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

    cache_dir = os.environ.get("CUBE_SOURCE_CACHE_DIR", "").strip() or "/data/cube_split_source_cache"
    node_ids = _preferred_quality_node_ids(ray)
    remote_fn = _INSPECT_QUALITY_REMOTE
    if remote_fn is None:
        remote_fn = ray.remote(num_cpus=0.25, resources={WARMUP_TASK_RESOURCE: 0.001})(_inspect_quality_asset_worker)
        _INSPECT_QUALITY_REMOTE = remote_fn
    refs = []
    for asset in assets:
        uri = str(asset.get("uri") or "")
        if node_ids:
            target_node = node_ids[zlib.crc32(uri.encode("utf-8")) % len(node_ids)]
            ref = remote_fn.options(
                scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=target_node, soft=True),
            ).remote(asset, cache_dir)
        else:
            ref = remote_fn.remote(asset, cache_dir)
        refs.append(ref)
    results = ray.get(refs, timeout=25)
    return {"results": results}


def _run_job(record: dict[str, Any], task_id: str, slot_grant: int | None, slot_resource: str | None) -> None:
    from cube_web.jobs import partition_batch_job

    with _JOBS_LOCK:
        if record.get("status") == "STOPPED":
            return
        record["status"] = "RUNNING"
    final_status = "FAILED"
    try:
        with dispatch_slot_context(slot_grant, slot_resource):
            with logging_context(task_id=task_id, component="ray-job-driver"):
                logger.info("driver.started")
                partition_batch_job._execute_task(task_id)
        final_status = "SUCCEEDED"
    except Exception:
        logger.exception("driver.job_failed submission_id=%s task_id=%s", record["submission_id"], task_id)
    finally:
        with _JOBS_LOCK:
            if record.get("status") != "STOPPED":
                record["status"] = final_status


class PersistentDriverHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "cube-ray-persistent-driver"
    sys_version = ""

    def log_message(self, fmt, *args):  # pragma: no cover - operational noise
        return

    def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_bytes(status, body, "application/json")

    def _authorized(self) -> bool:
        expected = self.server.token  # type: ignore[attr-defined]
        if not expected:
            return False
        header = self.headers.get("Authorization", "")
        return hmac.compare_digest(header.encode("utf-8"), ("Bearer " + expected).encode("utf-8"))

    def _read_json_body(self) -> dict[str, Any] | None:
        raw_length = self.headers.get("Content-Length")
        try:
            length = int(raw_length) if raw_length is not None else 0
        except ValueError:
            length = -1
        if length < 0 or length > MAX_REQUEST_BODY_BYTES:
            self._send_json(400, {"error": "invalid request body length"})
            return None
        raw = self.rfile.read(length) if length else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_json(400, {"error": "invalid JSON body"})
            return None
        if not isinstance(payload, dict):
            self._send_json(400, {"error": "JSON body must be an object"})
            return None
        return payload

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        if path == "/healthz":
            with _JOBS_LOCK:
                active, completed = _job_counts_locked()
            self._send_json(200, {
                "ok": True,
                "ray_initialized": bool(_RAY is not None and _RAY.is_initialized()),
                "warmed_workers": _WARMED_WORKERS,
                "active_jobs": active,
                "completed_jobs": completed,
            })
            return
        if path.startswith("/v1/driver/jobs/"):
            submission_id = path[len("/v1/driver/jobs/"):]
            if not submission_id or "/" in submission_id:
                self._send_json(404, {"error": "not found"})
                return
            with _JOBS_LOCK:
                record = _JOBS.get(submission_id)
                payload = _public_job_record_locked(record) if record is not None else None
            if payload is None:
                message = f"Job {submission_id} does not exist"
                self._send_bytes(404, message.encode("utf-8"), "text/plain; charset=utf-8")
                return
            self._send_json(200, payload)
            return
        self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        if path == "/v1/driver/warmup":
            payload = self._read_json_body()
            if payload is None:
                return
            self._send_json(200, _warm_workers())
            return
        if path == "/v1/driver/quality/inspect":
            self._handle_quality_inspect()
            return
        if path == "/v1/driver/jobs":
            self._handle_submit()
            return
        if path.startswith("/v1/driver/jobs/") and path.endswith("/stop"):
            submission_id = path[len("/v1/driver/jobs/"):-len("/stop")]
            if not submission_id or "/" in submission_id:
                self._send_json(404, {"error": "not found"})
                return
            with _JOBS_LOCK:
                record = _JOBS.get(submission_id)
                if record is not None:
                    record["status"] = "STOPPED"
            if record is None:
                message = f"Job {submission_id} does not exist"
                self._send_bytes(404, message.encode("utf-8"), "text/plain; charset=utf-8")
                return
            self._send_json(200, {"stopped": True})
            return
        self._send_json(404, {"error": "not found"})

    def _handle_quality_inspect(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        assets = payload.get("assets")
        if not isinstance(assets, list) or not assets or len(assets) > 256:
            self._send_json(400, {"error": "assets must be a non-empty list of at most 256 items"})
            return
        cleaned: list[dict[str, Any]] = []
        for item in assets:
            if not isinstance(item, dict):
                self._send_json(400, {"error": "each asset must be an object"})
                return
            uri = str(item.get("uri") or "").strip()
            if not uri.startswith("s3://"):
                self._send_json(400, {"error": "each asset uri must be an s3:// URI"})
                return
            cleaned.append({
                "uri": uri,
                "source_format": str(item.get("source_format") or "cog").strip(),
                "expected_checksum": item.get("expected_checksum"),
                "sample_pixels": bool(item.get("sample_pixels", True)),
            })
        try:
            outcome = _inspect_quality_assets(cleaned)
        except Exception as exc:
            logger.exception("driver.quality_inspect_failed count=%s", len(cleaned))
            self._send_json(500, {"error": f"quality inspect failed: {type(exc).__name__}"})
            return
        self._send_json(200, outcome)

    def _handle_submit(self) -> None:
        global _EXECUTOR
        payload = self._read_json_body()
        if payload is None:
            return
        task_id = payload.get("task_id")
        submission_id = payload.get("submission_id")
        slot_grant = payload.get("slot_grant")
        slot_resource = payload.get("slot_resource")
        metadata = payload.get("metadata")
        if not isinstance(task_id, str) or not task_id.strip():
            self._send_json(400, {"error": "task_id is required"})
            return
        if not isinstance(submission_id, str) or not _SUBMISSION_ID_RE.fullmatch(submission_id):
            self._send_json(400, {"error": "invalid submission_id"})
            return
        if not isinstance(metadata, dict):
            self._send_json(400, {"error": "metadata must be an object"})
            return
        if slot_grant is not None:
            if type(slot_grant) is not int or not 1 <= slot_grant <= 64:
                self._send_json(400, {"error": "invalid slot_grant"})
                return
        if slot_resource is not None and not isinstance(slot_resource, str):
            self._send_json(400, {"error": "invalid slot_resource"})
            return
        if (slot_grant is None) != (slot_resource is None):
            self._send_json(400, {"error": "slot_grant and slot_resource must both be set"})
            return
        with _JOBS_LOCK:
            existing = _JOBS.get(submission_id)
            if existing is not None:
                status = existing.get("status")
            else:
                status = None
                record = {
                    "submission_id": submission_id,
                    "task_id": task_id,
                    "status": "PENDING",
                    "metadata": dict(metadata),
                    "created_at": time.time(),
                }
                _JOBS[submission_id] = record
                _prune_locked()
        if status is not None:
            self._send_json(200, {"submission_id": submission_id, "status": status})
            return
        with _JOBS_LOCK:
            record = _JOBS[submission_id]
            record["status"] = "RUNNING"
        executor = _EXECUTOR
        if executor is None:
            executor = ThreadPoolExecutor(max_workers=MAX_EXECUTOR_WORKERS, thread_name_prefix="cube-partition-driver")
            _EXECUTOR = executor
        try:
            executor.submit(_run_job, record, task_id, slot_grant, slot_resource)
        except Exception:
            logger.exception("driver.enqueue_failed submission_id=%s", submission_id)
            with _JOBS_LOCK:
                record["status"] = "FAILED"
            self._send_json(500, {"error": "failed to enqueue partition task"})
            return
        self._send_json(200, {"submission_id": submission_id, "status": "RUNNING"})


def _resolve_max_http_concurrency() -> int:
    raw = os.environ.get("CUBE_RAY_DRIVER_MAX_HTTP_CONCURRENCY", "").strip()
    if not raw:
        return DEFAULT_MAX_HTTP_CONCURRENCY
    try:
        return max(1, int(raw))
    except ValueError:
        return DEFAULT_MAX_HTTP_CONCURRENCY


class PersistentDriverServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        address: tuple[str, int],
        handler: type[BaseHTTPRequestHandler],
        *,
        token: str,
        max_concurrency: int | None = None,
    ):
        super().__init__(address, handler)
        self.token = token
        self._max_concurrency = (
            max(1, int(max_concurrency)) if max_concurrency is not None else _resolve_max_http_concurrency()
        )
        self._concurrency_sem = threading.BoundedSemaphore(self._max_concurrency)

    def process_request(self, request, client_address) -> None:
        if not self._concurrency_sem.acquire(timeout=0.5):
            try:
                body = b'{"error":"driver busy"}'
                request.sendall(
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
                    b"Connection: close\r\n\r\n" + body
                )
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._concurrency_sem.release()
            raise

    def process_request_thread(self, request, client_address) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._concurrency_sem.release()


def main(argv: list[str] | None = None) -> int:
    global _RAY
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=int(os.environ.get("CUBE_RAY_PERSISTENT_DRIVER_PORT", DEFAULT_PORT)))
    args = parser.parse_args(argv)
    configure_logging(service="cube-web-ray-persistent-driver")
    token = os.environ.get("CUBE_RAY_PERSISTENT_DRIVER_TOKEN", "").strip()
    if not token:
        raise RuntimeError("CUBE_RAY_PERSISTENT_DRIVER_TOKEN is required")
    import ray

    _RAY = ray
    ray.init(
        address="auto",
        ignore_reinit_error=True,
        include_dashboard=False,
        logging_level=ray_logging_level(),
    )
    _preimport()
    try:
        summary = _warm_workers()
        logger.info("driver.startup_warmup summary=%s", summary)
    except Exception:
        logger.exception("driver.startup_warmup_failed")
    server = PersistentDriverServer(("0.0.0.0", args.port), PersistentDriverHandler, token=token)
    logger.info("driver.http_listening port=%s warmed_workers=%s", args.port, _WARMED_WORKERS)
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:  # pragma: no cover - service stop
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised as a Ray Job
    raise SystemExit(main())
