"""Submit managed partition attempts as independent Ray Jobs."""
from __future__ import annotations

import time
from collections.abc import Callable
from shlex import quote as shell_quote
from threading import Lock, local
from typing import TypeVar
from urllib.parse import quote

from cube_split import runtime_config
from cube_split.jobs.dispatch_limits import (
    DISPATCH_SLOT_ENV,
    DISPATCH_WORKER_RESOURCE_ENV,
    validate_worker_slot_resource,
)
from cube_split.jobs.ray_logical_partition_job import _ray_runtime_env_from_env
from requests import Timeout as RequestsTimeout

from cube_web.services.partition_dispatch_store import ray_submission_id

DEFAULT_JOB_CLIENT_TIMEOUT_SECONDS = 30.0
MIN_JOB_CLIENT_TIMEOUT_SECONDS = 1.0
JOB_STATUS_CACHE_SECONDS = 2.0

_JobResult = TypeVar("_JobResult")

_JOB_CLIENT_LOCAL = local()
_STATUS_CACHE: dict[tuple[str, str], tuple[float, str]] = {}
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
    with _STATUS_CACHE_LOCK:
        cached = _STATUS_CACHE.get((address, ray_job_id))
        if cached is None:
            return None
        if time.monotonic() - cached[0] >= JOB_STATUS_CACHE_SECONDS:
            _STATUS_CACHE.pop((address, ray_job_id), None)
            return None
        return cached[1]


def _cache_status(address: str, ray_job_id: str, status: str) -> None:
    with _STATUS_CACHE_LOCK:
        _STATUS_CACHE[(address, ray_job_id)] = (time.monotonic(), status)


def _invalidate_status(address: str, ray_job_id: str) -> None:
    with _STATUS_CACHE_LOCK:
        _STATUS_CACHE.pop((address, ray_job_id), None)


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
        metadata = {"cube_task_id": task_id, "cube_job_kind": "partition"}
        if slot_grant is not None or slot_resource is not None:
            if type(slot_grant) is not int or not 1 <= slot_grant <= 64:
                raise ValueError("invalid reserved dispatch slot grant")
            worker = validate_worker_slot_resource(slot_resource)
            env_vars[DISPATCH_SLOT_ENV] = str(slot_grant)
            env_vars[DISPATCH_WORKER_RESOURCE_ENV] = worker
            metadata["cube_dispatch_slot_grant"] = str(slot_grant)
            metadata["cube_dispatch_slot_resource"] = worker
        runtime_env["env_vars"] = env_vars
        job_id = ray_submission_id(task_id)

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
            payload = response.json()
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
            if status not in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "STOPPED"):
                raise RuntimeError("Ray Job lookup returned an unknown status")
            return status

        return _call_job_client("lookup", submission_id, _lookup)

    def status(self, ray_job_id: str) -> str:
        cached = _cached_status(self.address, ray_job_id)
        if cached is not None:
            return cached

        def _status() -> str:
            return str(self._client().get_job_status(ray_job_id))

        status = str(_call_job_client("status", ray_job_id, _status))
        _cache_status(self.address, ray_job_id, status)
        return status

    def stop(self, ray_job_id: str) -> bool:
        def _stop() -> bool:
            return bool(self._client().stop_job(ray_job_id))

        stopped = bool(_call_job_client("stop", ray_job_id, _stop))
        _invalidate_status(self.address, ray_job_id)
        return stopped
