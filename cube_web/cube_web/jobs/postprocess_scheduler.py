"""Explicit isolated direct postprocessing coordinator; not a Web startup hook."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import signal
import sys
from threading import Event
from urllib.parse import urlsplit

from cube_split.logging_config import configure_logging

from cube_web.services.dispatch_backpressure import configured_dispatch_backpressure
from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy
from cube_web.services.ingest_repository import OpenGaussIngestRepository
from cube_web.services.ingest_worker import process_queued_ingest_scenes
from cube_web.services.partition_domain_store import OpenGaussPartitionDomainStore, set_partition_domain_store
from cube_web.services.partition_job_store import PostgresPartitionJobStore
from cube_web.services.postprocess_coordinator import DirectPostprocessCoordinator, MinioRayPostprocessTransport
from cube_web.services.postprocess_dispatch_store import PostprocessDispatchStore
from cube_web.services.postprocess_dispatcher import RayPostprocessJobControl
from cube_web.services.postprocess_raster import DirectRasterExecutor
from cube_web.services.postprocess_ray_transport import pinned_postprocess_client
from cube_web.services.postprocess_readability import DirectReadabilityExecutor
from cube_web.services.quality_worker import QualityRuntime
from cube_web.services.ray_job_submitter import job_client_timeout_seconds

logger = logging.getLogger(__name__)


class PostprocessConfigurationError(ValueError):
    pass


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise PostprocessConfigurationError(f"set {name} explicitly for isolated postprocessing")
    return value


def _int(name: str, default: int, low: int, high: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError:
        value = 0
    if not low <= value <= high:
        raise PostprocessConfigurationError(f"{name} must be in {low}–{high}")
    return value


def _tls_endpoint(value: str, name: str, *, pathless: bool) -> str:
    try:
        url = urlsplit(value)
        allowed = (
            url.scheme == "https" and url.hostname and not any(c.isspace() or c == "\\" for c in value)
            and not (url.username or url.password or url.query or url.fragment)
            and (not pathless or url.path in ("", "/"))
        )
        if url.port is not None:
            allowed = allowed and 1 <= url.port <= 65535
    except ValueError:
        allowed = False
    if not allowed:
        raise PostprocessConfigurationError(f"{name} must be an isolated HTTPS endpoint with no inline credentials")
    return url.netloc if pathless else value.rstrip("/")


def _require_encryption(client, bucket: str) -> None:
    try:
        config = client.get_bucket_encryption(bucket)
        valid = config and config.rule.sse_algorithm in {"AES256", "aws:kms"}
    except Exception:
        raise PostprocessConfigurationError("could not verify default encryption on the isolated mailbox bucket") from None
    if not valid:
        raise PostprocessConfigurationError("the isolated mailbox bucket must encrypt both input and Worker result by default")


def build_runtime(stopped: Event, *, source: bool = True) -> tuple[DirectPostprocessCoordinator, QualityRuntime | None]:
    from minio import Minio
    from urllib3 import PoolManager, Timeout

    if os.environ.get("CUBE_WEB_DIRECT_POSTPROCESS", "") != "1":
        raise PostprocessConfigurationError("set CUBE_WEB_DIRECT_POSTPROCESS=1 explicitly")
    dsn = _required("CUBE_WEB_POSTGRES_DSN")
    address = _tls_endpoint(_required("CUBE_WEB_RAY_JOB_ADDRESS"), "CUBE_WEB_RAY_JOB_ADDRESS", pathless=False)
    max_active = _int("CUBE_WEB_DISPATCH_MAX_ACTIVE", 1, 1, 1000)
    lease = _int("CUBE_WEB_DISPATCH_LEASE_SECONDS", 90, 10, 86400)
    recheck = _int("CUBE_WEB_DISPATCH_RECHECK_SECONDS", 2, 1, 300)
    timeout_seconds = _int("CUBE_WEB_POSTPROCESS_TIMEOUT_SECONDS", 600, 30, 6900)
    api_timeout = job_client_timeout_seconds()
    if not math.isfinite(api_timeout) or lease < max(2 * api_timeout + 5, 55):
        raise PostprocessConfigurationError("dispatch lease must allow two Ray API timeouts and five seconds of margin")
    try:
        policy = DispatchResourcePolicy.from_mapping(json.loads(_required("CUBE_WEB_DISPATCH_RESOURCE_POLICY")))
        raw_fairness = os.environ.get("CUBE_WEB_DISPATCH_FAIRNESS_POLICY", "").strip()
        fairness = DispatchFairnessPolicy.from_mapping(json.loads(raw_fairness)) if raw_fairness else None
    except (ValueError, TypeError):
        raise PostprocessConfigurationError("provide the same valid resource/fairness policies as partition dispatch") from None
    attempts = PostgresPartitionJobStore(dsn)
    store = PostprocessDispatchStore(attempts)
    try:
        pressure = configured_dispatch_backpressure(attempts) if source else None
    except ValueError as exc:
        raise PostprocessConfigurationError(str(exc)) from exc
    try:
        job_client, lease_target = pinned_postprocess_client(
            address, expected_session=_required("CUBE_WEB_POSTPROCESS_RAY_EXPECTED_SESSION"),
            incarnation_id=_required("CUBE_WEB_POSTPROCESS_RAY_INCARNATION_ID"),
            bearer_token=_required("CUBE_WEB_POSTPROCESS_RAY_BEARER_TOKEN"),
            ca_bundle=os.environ.get("CUBE_WEB_POSTPROCESS_RAY_CA_BUNDLE") or None,
        )
    except ValueError:
        raise PostprocessConfigurationError("configure the authenticated per-incarnation private Ray Jobs target") from None
    ray = RayPostprocessJobControl(address, lease_target=lease_target, job_client=job_client)
    transport = None
    if source:
        if os.environ.get("CUBE_WEB_EMBEDDED_QUALITY_RUNTIME", "") != "0":
            raise PostprocessConfigurationError("disable the embedded quality/ingest runtime on every Web replica")
        mailbox = _tls_endpoint(_required("CUBE_WEB_POSTPROCESS_MAILBOX_URL"), "CUBE_WEB_POSTPROCESS_MAILBOX_URL", pathless=True)
        bucket = _required("CUBE_WEB_POSTPROCESS_MAILBOX_BUCKET")
        prefix = _required("CUBE_WEB_POSTPROCESS_MAILBOX_PREFIX")
        source_bucket = _required("CUBE_POSTPROCESS_SOURCE_MINIO_BUCKET")
        source_prefix = _required("CUBE_POSTPROCESS_SOURCE_MINIO_PREFIX")
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", source_prefix):
            raise PostprocessConfigurationError("source workload identity needs an approved key prefix")
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket) or not re.fullmatch(
            r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", prefix,
        ):
            raise PostprocessConfigurationError("mailbox needs a valid isolated bucket and key prefix")
        if bucket == source_bucket or bucket == _required("CUBE_WEB_MINIO_BUCKET"):
            raise PostprocessConfigurationError("the mailbox bucket must differ from source and product buckets")
        for field in ("ENDPOINT", "ACCESS_KEY", "SECRET_KEY"):
            _required(f"CUBE_WEB_MINIO_{field}")
        ttl = _int("CUBE_WEB_POSTPROCESS_MAILBOX_TTL_SECONDS", 900, timeout_seconds + 30, 7200)
        region = os.environ.get("CUBE_WEB_POSTPROCESS_MAILBOX_REGION", "us-east-1").strip() or "us-east-1"
        if not re.fullmatch(r"[a-z0-9-]{1,64}", region):
            raise PostprocessConfigurationError("CUBE_WEB_POSTPROCESS_MAILBOX_REGION must be a valid region name")
        client = Minio(
            mailbox, _required("CUBE_WEB_POSTPROCESS_MAILBOX_ACCESS_KEY"), _required("CUBE_WEB_POSTPROCESS_MAILBOX_SECRET_KEY"),
            secure=True, region=region,
            http_client=PoolManager(timeout=Timeout(connect=5, read=15), retries=False, cert_reqs="CERT_REQUIRED"),
        )
        _require_encryption(client, bucket)
        transport = MinioRayPostprocessTransport(client, mailbox, bucket, prefix, lease_target, ttl, job_client)
    # Reconciliation-only mode never stages, launches, or reads any mailbox.
    coordinator = DirectPostprocessCoordinator(
        store, ray, transport, policy=policy, fairness=fairness, max_active=max_active,
        lease_seconds=lease, recheck_seconds=recheck, timeout_seconds=timeout_seconds,
        stopped=stopped.is_set, wait=stopped.wait, allow_fresh=pressure or (lambda: True),
    )
    if not source:
        return coordinator, None
    set_partition_domain_store(OpenGaussPartitionDomainStore(dsn=dsn))
    ingest = DirectRasterExecutor(coordinator)
    repository = OpenGaussIngestRepository(dsn)
    runtime = QualityRuntime(
        worker_id="cube-web-direct-postprocess",
        readability_executor=DirectReadabilityExecutor(
            coordinator, source_bucket=source_bucket, source_prefix=source_prefix,
            parallelism=_int("CUBE_WEB_POSTPROCESS_SHARD_PARALLELISM", 1, 1, 4),
            shard_rows=_int("CUBE_WEB_POSTPROCESS_SHARD_ROWS", 32, 1, 64),
        ),
        ingest_executor=lambda: process_queued_ingest_scenes(repository=repository, direct_raster=ingest),
        reconcile_postprocess=coordinator.reconcile_abandoned,
    )
    return coordinator, runtime


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ack-isolated-scope", action="store_true")
    parser.add_argument("--reconcile-only", action="store_true", help="Settle old permits without launching jobs")
    args = parser.parse_args(argv)
    if not args.ack_isolated_scope:
        parser.error("confirm the isolated database, Ray and storage with --ack-isolated-scope")
    configure_logging(service="cube-web-postprocess")
    stopped = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_args: stopped.set())
    try:
        coordinator, runtime = build_runtime(stopped, source=not args.reconcile_only)
    except PostprocessConfigurationError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    if runtime is None:
        while not stopped.is_set():
            try:
                coordinator.reconcile_abandoned()
            except Exception as exc:
                logger.warning("postprocess.reconcile_deferred error_type=%s", type(exc).__name__)
            stopped.wait(1)
        return 0
    runtime.start()
    try:
        stopped.wait()
    finally:
        runtime.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
