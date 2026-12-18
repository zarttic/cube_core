"""Read-only, configured admission brake; no new work when storage is unhealthy."""
from __future__ import annotations

import logging
import os
import re
import time
from collections.abc import Callable
from threading import Lock, Thread
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cube_web.services.partition_job_store import PostgresPartitionJobStore

logger = logging.getLogger(__name__)
_COMPONENT = re.compile(r"[a-zA-Z0-9_.-]{1,128}")


class DispatchBackpressure:
    """Cheap periodic samples; active jobs still reconcile while fresh work waits."""

    def __init__(
        self, *, sample: Callable[[], bool], interval: float = 5.0,
        cooldown: float = 20.0, clock: Callable[[], float] = time.monotonic, async_probe: bool = False,
    ) -> None:
        if not 0 < interval <= cooldown:
            raise ValueError("invalid dispatch backpressure sample interval")
        self._sample = sample
        self._interval = interval
        self._cooldown = cooldown
        self._clock = clock
        self._until = float("-inf")
        self._allowed = False
        self._async_probe = async_probe
        self._running = False
        self._sample_started = float("-inf")
        self._lock = Lock()

    def __call__(self) -> bool:
        # The production sampler never holds the scheduling/reconciliation
        # loop on a DNS, DB connect, or object store outage.
        with self._lock:
            now = self._clock()
            if self._running:
                return self._allowed and now - self._sample_started <= self._interval
            if now < self._until:
                return self._allowed
            self._running = True
            self._sample_started = now
            if self._async_probe:
                Thread(target=self._refresh, name="cube-dispatch-pressure", daemon=True).start()
                return self._allowed
        return self._refresh()

    def _refresh(self) -> bool:
        try:
            allowed = self._sample() is True
        except Exception as exc:
            logger.warning("dispatch.pressure_probe_failed error_type=%s", type(exc).__name__)
            allowed = False
        with self._lock:
            if allowed != self._allowed:
                logger.info("dispatch.fresh_admission_gate allowed=%s", allowed)
            self._allowed = allowed
            self._until = self._clock() + (self._interval if allowed else self._cooldown)
            self._running = False
        return allowed


def configured_dispatch_backpressure(attempts: PostgresPartitionJobStore) -> DispatchBackpressure | None:
    """Enable with one known sentinel object and a DB session cap, never scan buckets."""
    if os.environ.get("CUBE_WEB_DISPATCH_PRESSURE_GATE") != "1":
        return None
    import psycopg
    from cube_split import runtime_config
    from minio import Minio
    from urllib3 import PoolManager, Timeout

    key = os.environ.get("CUBE_WEB_DISPATCH_PRESSURE_OBJECT", "")
    try:
        max_db = int(os.environ.get("CUBE_WEB_DISPATCH_PRESSURE_DB_CONNECTIONS", ""))
    except ValueError:
        max_db = 0
    if (
        not 2 <= max_db <= 10_000 or not 1 <= len(key.split("/")) <= 10
        or any(part in {".", ".."} or not _COMPONENT.fullmatch(part) for part in key.split("/"))
    ):
        raise ValueError("pressure gate requires an existing MinIO probe object and database connection bound")
    settings = runtime_config.minio_settings()
    access_key = os.environ.get("CUBE_WEB_DISPATCH_PRESSURE_MINIO_ACCESS_KEY", "")
    secret_key = os.environ.get("CUBE_WEB_DISPATCH_PRESSURE_MINIO_SECRET_KEY", "")
    if not settings.secure or not access_key or not secret_key:
        raise ValueError("pressure probe requires dedicated read-only MinIO credentials and verified TLS")
    client = Minio(
        settings.endpoint, access_key=access_key, secret_key=secret_key, secure=True,
        http_client=PoolManager(cert_reqs="CERT_REQUIRED", timeout=Timeout(connect=2.0, read=3.0), retries=False),
    )

    def sample() -> bool:
        # Short database probe releases its session before the MinIO call.
        # Count includes this probe's own connection; the cap is deliberately
        # conservative and reflects all consumers of the configured database.
        with psycopg.connect(attempts.dsn, connect_timeout=3) as conn, conn.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute("SET LOCAL statement_timeout = '2s'")
            cursor.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()")
            sessions = cursor.fetchone()[0]
        if sessions >= max_db:
            return False
        stat = client.stat_object(settings.bucket, key)
        return type(stat.size) is int and stat.size > 0

    return DispatchBackpressure(sample=sample, async_probe=True)
