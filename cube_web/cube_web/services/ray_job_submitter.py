"""Submit managed partition attempts as independent Ray Jobs."""
from __future__ import annotations

import logging
import os
import time
from collections import OrderedDict
from collections.abc import Callable
from shlex import quote as shell_quote
from threading import Lock, local
from typing import Any, TypeVar
from urllib.parse import quote

from cube_split import runtime_config
from cube_split.jobs.dispatch_limits import (
    DISPATCH_SLOT_ENV,
    DISPATCH_WORKER_RESOURCE_ENV,
    validate_worker_slot_resource,
)
from cube_split.jobs.ray_logical_partition_job import _ray_runtime_env_from_env
from requests import RequestException, Session, Timeout as RequestsTimeout

from cube_web.services.partition_dispatch_store import ray_submission_id

logger = logging.getLogger(__name__)

DEFAULT_JOB_CLIENT_TIMEOUT_SECONDS = 30.0
MIN_JOB_CLIENT_TIMEOUT_SECONDS = 1.0
JOB_STATUS_CACHE_SECONDS = 2.0
PERSISTENT_DRIVER_URL_ENV = "CUBE_WEB_RAY_PERSISTENT_DRIVER_URL"
PERSISTENT_DRIVER_TIMEOUT_SECONDS = 5.0
_SUBMISSION_STATUSES = frozenset({"PENDING", "RUNNING", "SUCCEEDED", "FAILED", "STOPPED"})

_JobResult = TypeVar("_JobResult")

_JOB_CLIENT_LOCAL = local()
_PERSISTENT_SESSION_LOCAL = local()
_STATUS_CACHE_MAX_SIZE = 2048
_STATUS_CACHE: OrderedDict[tuple[str, str], tuple[float, str]] = OrderedDict()
_STATUS_CACHE_LOCK = Lock()


class RayJobClientTimeoutError(TimeoutError):
    """A Ray JobSubmissionClient call exceeded the configured timeout."""


def _job_client(address: str):
    """Reuse one timeout-configured JobSubmissionClient per caller thread."""
    clients = getattr(_JOB_CLIENT_LOCAL, "clients", None)
    if clients is None:
        clients = {}
        _JOB_CLIENT_LOCAL.clients = clients
    client = clients.get(address)
    if client is None:
        from ray.job_submission import JobSubmissionClient

        timeout_seconds = job_client_timeout_seconds()

        class TimeoutJobSubmissionClient(JobSubmissionClient):
            def _do_request(self, method, endpoint, **kwargs):
                kwargs.setdefault("timeout", timeout_seconds)
                return super()._do_request(method, endpoint, **kwargs)

        client = TimeoutJobSubmissionClient(address)
        clients[address] = client
    return client


def _cached_status(address: str, ray_job_id: str) -> str | None:
    key = (address, ray_job_id)
    with _STATUS_CACHE_LOCK:
        cached = _STATUS_CACHE.get(key)
        if cached is None:
            return None
        if time.monotonic() - cached[0] >= JOB_STATUS_CACHE_SECONDS:
            _STATUS_CACHE.pop(key, None)
            return None
        _STATUS_CACHE.move_to_end(key)
        return cached[1]


def _cache_status(address: str, ray_job_id: str, status: str) -> None:
    key = (address, ray_job_id)
    now = time.monotonic()
    with _STATUS_CACHE_LOCK:
        if len(_STATUS_CACHE) >= _STATUS_CACHE_MAX_SIZE:
            expired = [
                cache_key
                for cache_key, (cached_at, _) in _STATUS_CACHE.items()
                if now - cached_at >= JOB_STATUS_CACHE_SECONDS
            ]
            for cache_key in expired:
                _STATUS_CACHE.pop(cache_key, None)
        _STATUS_CACHE[key] = (now, status)
        _STATUS_CACHE.move_to_end(key)
        while len(_STATUS_CACHE) > _STATUS_CACHE_MAX_SIZE:
            _STATUS_CACHE.popitem(last=False)


def _invalidate_status(address: str, ray_job_id: str) -> None:
    with _STATUS_CACHE_LOCK:
        _STATUS_CACHE.pop((address, ray_job_id), None)


def _persistent_driver_url() -> str:
    return runtime_config.env_text(PERSISTENT_DRIVER_URL_ENV, "").strip().rstrip("/")


def _ray_bearer_token() -> str:
    token = runtime_config.env_text("CUBE_GROUP_RAY_BEARER_TOKEN", "").strip()
    if token:
        return token
    token_path = runtime_config.env_text("RAY_AUTH_TOKEN_PATH", "").strip() or os.environ.get("RAY_AUTH_TOKEN_PATH", "").strip()
    if not token_path:
        return ""
    try:
        with open(token_path, "r", encoding="ascii") as stream:
            return stream.read().strip()
    except OSError:
        return ""


def _persistent_session() -> Session:
    session = getattr(_PERSISTENT_SESSION_LOCAL, "session", None)
    if session is None:
        session = Session()
        _PERSISTENT_SESSION_LOCAL.session = session
    return session


def _persistent_driver_request(
    method: str, path: str, *, json_body: dict[str, Any] | None = None,
) -> Any | None:
    """Call the long-lived driver service; None means the caller should fall back."""
    base_url = _persistent_driver_url()
    if not base_url:
        return None
    headers: dict[str, str] = {}
    token = _ray_bearer_token()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        return _persistent_session().request(
            method,
            f"{base_url}{path}",
            json=json_body,
            headers=headers,
            timeout=PERSISTENT_DRIVER_TIMEOUT_SECONDS,
        )
    except RequestException as exc:
        logger.warning("ray_job.persistent_driver_unavailable method=%s error_type=%s", method, type(exc).__name__)
        return None


def _validate_submission_payload(
    payload: Any, task_id: str, submission_id: str, slot_grant: int | None, slot_resource: str | None,
) -> str:
    if not isinstance(payload, dict):
        raise RuntimeError("Ray Job lookup returned an invalid status record")
    metadata = payload.get("metadata")
    if (
        payload.get("type") != "SUBMISSION" or payload.get("submission_id") != submission_id
        or not isinstance(metadata, dict) or metadata.get("cube_task_id") != task_id
        or metadata.get("cube_job_kind") != "partition"
        or metadata.get("cube_dispatch_slot_grant") != (str(slot_grant) if slot_grant is not None else None)
        or metadata.get("cube_dispatch_slot_resource") != slot_resource
    ):
        raise RuntimeError("Ray Job lookup returned an unexpected job identity")
    status = payload.get("status")
    if status not in _SUBMISSION_STATUSES:
        raise RuntimeError("Ray Job lookup returned an unknown status")
    return status


def ray_job_executor_enabled() -> bool:
    return runtime_config.env_text("CUBE_WEB_PARTITION_EXECUTOR", "local").lower() == "ray_job"


def job_client_timeout_seconds() -> float:
    """Resolve the Ray job client timeout from CUBE_WEB_RAY_JOB_TIMEOUT_SECONDS."""
    raw = runtime_config.env_text("CUBE_WEB_RAY_JOB_TIMEOUT_SECONDS")
    try:
        value = float(raw) if raw else DEFAULT_JOB_CLIENT_TIMEOUT_SECONDS
    except ValueError:
        value = DEFAULT_JOB_CLIENT_TIMEOUT_SECONDS
    return max(value, MIN_JOB_CLIENT_TIMEOUT_SECONDS)


def _call_job_client(operation: str, context: str, call: Callable[[], _JobResult]) -> _JobResult:
    """Translate the transport timeout configured on JobSubmissionClient calls."""
    timeout_seconds = job_client_timeout_seconds()
    try:
        return call()
    except RequestsTimeout as exc:
        raise RayJobClientTimeoutError(
            f"Ray job {operation} timed out after {timeout_seconds:g}s ({context})"
        ) from exc


class RayJobPartitionSubmitter:
    def __init__(
        self, address: str | None = None, *, client_for_address: Callable[[str], object] | None = None,
    ) -> None:
        self.address = address or runtime_config.env_text("CUBE_WEB_RAY_JOB_ADDRESS")
        self._client_for_address = client_for_address

    def _client(self):
        return (self._client_for_address or _job_client)(self.address)

    def submit(self, task_id: str, *, slot_grant: int | None = None, slot_resource: str | None = None) -> str:
        if not self.address:
            raise RuntimeError("CUBE_WEB_RAY_JOB_ADDRESS is required for the ray_job partition executor")
        job_id = ray_submission_id(task_id)
        metadata: dict[str, Any] = {"cube_task_id": task_id, "cube_job_kind": "partition"}
        if slot_grant is not None or slot_resource is not None:
            if type(slot_grant) is not int or not 1 <= slot_grant <= 64:
                raise ValueError("invalid reserved dispatch slot grant")
            worker = validate_worker_slot_resource(slot_resource)
            metadata["cube_dispatch_slot_grant"] = str(slot_grant)
            metadata["cube_dispatch_slot_resource"] = worker

        response = _persistent_driver_request(
            "POST",
            "/v1/driver/jobs",
            json_body={
                "task_id": task_id,
                "submission_id": job_id,
                "slot_grant": slot_grant,
                "slot_resource": slot_resource,
                "metadata": metadata,
            },
        )
        if response is not None:
            if response.status_code == 200:
                try:
                    payload = response.json()
                    returned_id = str(payload.get("submission_id") or "") if isinstance(payload, dict) else ""
                except Exception as exc:
                    raise RuntimeError("Persistent Ray driver submit returned an invalid response") from exc
                if returned_id != job_id:
                    raise RuntimeError("Persistent Ray driver submit returned an unexpected submission_id")
                _invalidate_status(self.address, returned_id)
                return returned_id
            if response.status_code < 500:
                raise RuntimeError(f"Persistent Ray driver submit returned HTTP {response.status_code}")
            logger.warning(
                "ray_job.persistent_driver_submit_failed status=%s; falling back to Ray Jobs API",
                response.status_code,
            )

        runtime_env = dict(_ray_runtime_env_from_env() or {})
        env_vars = dict(runtime_env.get("env_vars") or {})
        minio = runtime_config.minio_settings()
        env_vars.update({
            "CUBE_WEB_RAY_JOB_DRIVER": "1",
            "CUBE_WEB_POSTGRES_DSN": runtime_config.require_postgres_dsn(),
            "CUBE_WEB_RAY_ADDRESS": runtime_config.require_ray_address(),
            "CUBE_WEB_MINIO_ENDPOINT": minio.endpoint,
            "CUBE_WEB_MINIO_ACCESS_KEY": minio.access_key,
            "CUBE_WEB_MINIO_SECRET_KEY": minio.secret_key,
            "CUBE_WEB_MINIO_BUCKET": minio.bucket,
            "CUBE_WEB_MINIO_SECURE": "1" if minio.secure else "0",
        })
        for name in (
            "CUBE_WEB_RAY_BATCH_SCHEDULER",
            "CUBE_ENTITY_RAY_PARALLELISM",
            "CUBE_ENTITY_ADAPTIVE_SUBDIVISION",
            "CUBE_ENTITY_BANDS_PER_TASK",
            "CUBE_ENTITY_UPLOAD_WORKERS",
            "CUBE_ENTITY_MINIO_PARALLEL_UPLOADS",
            "CUBE_ENTITY_NODE_RESOURCE",
            "CUBE_ENTITY_PREFERRED_NODE_CIDRS",
            "CUBE_ENTITY_ELASTIC_LOCALITY",
            "CUBE_ENTITY_READ_BLOCK_PIXELS",
            "CUBE_ENTITY_TILE_TMP_DIR",
            "CUBE_SOURCE_CACHE_DIR",
            "CUBE_SOURCE_CACHE_RANGE_THRESHOLD_BYTES",
            "CUBE_SOURCE_CACHE_RANGE_WORKERS",
            "CUBE_ENTITY_MAX_IN_FLIGHT",
            "CUBE_ENTITY_WAIT_TIMEOUT_SECONDS",
            "CUBE_ENTITY_CAPACITY_REFRESH_SECONDS",
            "CUBE_ENTITY_AUTOSCALE_PROBE",
            "CUBE_ENTITY_CAPACITY_UNAVAILABLE_SECONDS",
            "CUBE_WEB_RAY_WORKER_RESOURCE",
            # 逻辑剖分的分片/分块规划（2026-09-19 起支持预估格元动态分片）
            "CUBE_LOGICAL_SHARD_MODE",
            "CUBE_LOGICAL_SHARD_DEGREES",
            "CUBE_LOGICAL_SHARDS_PER_TASK",
            "CUBE_LOGICAL_TARGET_ROWS_PER_CHUNK",
            "CUBE_LOGICAL_MAX_CHUNKS",
            "CUBE_LOGICAL_MAX_IN_FLIGHT",
            # 行落地方式：direct=worker 直写目标表（默认），staging=回退旧的 JSONB 暂存+promote
            "CUBE_LOGICAL_CHUNK_PERSIST",
        ):
            value = runtime_config.env_text(name)
            if value is not None:
                env_vars[name] = value
        # A grant only comes from the durable claim; copied runtime env cannot
        # reserve capacity or increase an older reservation.
        env_vars.pop(DISPATCH_SLOT_ENV, None)
        env_vars.pop(DISPATCH_WORKER_RESOURCE_ENV, None)
        if slot_grant is not None or slot_resource is not None:
            env_vars[DISPATCH_SLOT_ENV] = str(slot_grant)
            env_vars[DISPATCH_WORKER_RESOURCE_ENV] = str(slot_resource)
        runtime_env["env_vars"] = env_vars

        def _submit() -> str:
            return self._client().submit_job(
                entrypoint=f"python3.11 -m cube_web.jobs.partition_batch_job --task-id {shell_quote(task_id)}",
                submission_id=job_id,
                runtime_env=runtime_env,
                metadata=metadata,
                entrypoint_num_cpus=0,
            )

        submitted_job_id = str(_call_job_client("submit", task_id, _submit))
        _invalidate_status(self.address, submitted_job_id)
        return submitted_job_id

    def lookup(
        self, task_id: str, submission_id: str, *, slot_grant: int | None = None, slot_resource: str | None = None,
    ) -> str | None:
        """Get uncached, identity-verified status; None is Ray's exact job-not-found."""
        if not self.address:
            raise RuntimeError("CUBE_WEB_RAY_JOB_ADDRESS is required for the ray_job partition executor")
        if submission_id != ray_submission_id(task_id):
            raise ValueError("Ray submission ID does not match the partition attempt")

        persistent = _persistent_driver_request("GET", f"/v1/driver/jobs/{quote(submission_id, safe='')}")
        if persistent is not None:
            if persistent.status_code == 200:
                try:
                    payload = persistent.json()
                except Exception as exc:
                    raise RuntimeError("Ray Job lookup returned an invalid status record") from exc
                return _validate_submission_payload(payload, task_id, submission_id, slot_grant, slot_resource)
            if persistent.status_code not in (404,) and persistent.status_code < 500:
                raise RuntimeError(f"Persistent Ray driver lookup returned HTTP {persistent.status_code}")

        def _lookup() -> str | None:
            # Ray 2.55's get_job_info raises the same RuntimeError for HTTP
            # errors and missing jobs. Use its timed transport and recognize
            # only the Ray Job API's job-specific 404, not a proxy/route 404.
            response = self._client()._do_request(
                "GET", f"/api/jobs/{quote(submission_id, safe='')}"
            )
            if response.status_code == 404 and response.text.strip() == f"Job {submission_id} does not exist":
                return None
            if response.status_code != 200:
                raise RuntimeError(f"Ray Job status lookup returned HTTP {response.status_code}")
            return _validate_submission_payload(
                response.json(), task_id, submission_id, slot_grant, slot_resource,
            )

        return _call_job_client("lookup", submission_id, _lookup)

    def status(self, ray_job_id: str) -> str:
        cached = _cached_status(self.address, ray_job_id)
        if cached is not None:
            return cached
        persistent = _persistent_driver_request("GET", f"/v1/driver/jobs/{quote(ray_job_id, safe='')}")
        if persistent is not None and persistent.status_code == 200:
            try:
                payload = persistent.json()
                value = payload.get("status") if isinstance(payload, dict) else None
            except Exception:
                value = None
            if value in _SUBMISSION_STATUSES:
                _cache_status(self.address, ray_job_id, str(value))
                return str(value)

        def _status() -> str:
            return str(self._client().get_job_status(ray_job_id))

        status = str(_call_job_client("status", ray_job_id, _status))
        _cache_status(self.address, ray_job_id, status)
        return status

    def stop(self, ray_job_id: str) -> bool:
        persistent = _persistent_driver_request("POST", f"/v1/driver/jobs/{quote(ray_job_id, safe='')}/stop")
        if persistent is not None and persistent.status_code == 200:
            try:
                payload = persistent.json()
                stopped = bool(payload.get("stopped")) if isinstance(payload, dict) else True
            except Exception:
                stopped = True
            _invalidate_status(self.address, ray_job_id)
            return stopped

        def _stop() -> bool:
            return bool(self._client().stop_job(ray_job_id))

        stopped = bool(_call_job_client("stop", ray_job_id, _stop))
        _invalidate_status(self.address, ray_job_id)
        return stopped
