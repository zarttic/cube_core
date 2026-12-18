"""Explicit standalone poller for #50 durable Ray dispatch, not a Web startup hook."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import signal
import sys
from collections.abc import Callable
from threading import Event
from typing import Protocol

from cube_split import runtime_config
from cube_split.logging_config import configure_logging

from cube_web.services.dispatch_backpressure import configured_dispatch_backpressure
from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy
from cube_web.services.partition_dispatcher import DispatchStep, PartitionDispatcher
from cube_web.services.partition_domain_store import OpenGaussPartitionDomainStore
from cube_web.services.partition_job_store import PostgresPartitionJobStore
from cube_web.services.partition_service import PartitionService
from cube_web.services.partition_workflow import PartitionWorkflowService
from cube_web.services.ray_job_submitter import (
    RayJobPartitionSubmitter,
    job_client_timeout_seconds,
    ray_job_executor_enabled,
)
from cube_web.services.scene_repository import OpenGaussSceneRepository

logger = logging.getLogger(__name__)


class DispatchConfigurationError(ValueError):
    pass


class DispatchPoller(Protocol):
    def step(self) -> DispatchStep | None: ...


def _integer_env(name: str, default: int, maximum: int) -> int:
    try:
        value = int(runtime_config.env_text(name, str(default)))
    except (ValueError, TypeError) as exc:
        raise DispatchConfigurationError(f"{name} must be a positive integer") from exc
    if not 1 <= value <= maximum:
        raise DispatchConfigurationError(f"{name} is outside its supported range")
    return value


def ensure_dispatch_worker_config() -> tuple[int, int, int]:
    if not runtime_config.bool_option(
        runtime_config.env_text("CUBE_WEB_DURABLE_DISPATCH_WORKER", "0"), default=False
    ):
        raise DispatchConfigurationError("CUBE_WEB_DURABLE_DISPATCH_WORKER must be explicitly enabled")
    if not ray_job_executor_enabled() or not runtime_config.env_text("CUBE_WEB_RAY_JOB_ADDRESS"):
        raise DispatchConfigurationError("dedicated Ray Jobs executor and address are required")
    capacity = _integer_env("CUBE_WEB_DISPATCH_MAX_ACTIVE", 1, 1000)
    lease = _integer_env("CUBE_WEB_DISPATCH_LEASE_SECONDS", 90, 86400)
    recheck = _integer_env("CUBE_WEB_DISPATCH_RECHECK_SECONDS", 5, 3600)
    request_timeout = job_client_timeout_seconds()
    if not math.isfinite(request_timeout) or lease < 2 * request_timeout + 5:
        raise DispatchConfigurationError("dispatch lease must allow two Ray API timeouts and five seconds of margin")
    return capacity, lease, recheck


def build_dispatch_worker() -> DispatchPoller:
    capacity, lease, recheck = ensure_dispatch_worker_config()
    dsn = os.environ.get("CUBE_WEB_POSTGRES_DSN", "").strip()
    job_address = os.environ.get("CUBE_WEB_RAY_JOB_ADDRESS", "").strip()
    if not dsn or not job_address:
        raise DispatchConfigurationError("set CUBE_WEB_POSTGRES_DSN and CUBE_WEB_RAY_JOB_ADDRESS in process environment")
    if os.environ.get("CUBE_WEB_RAY_ADDRESS", "").strip() != "auto":
        raise DispatchConfigurationError("set CUBE_WEB_RAY_ADDRESS=auto so the Ray Job driver uses its own cluster")
    for key in ("ENDPOINT", "ACCESS_KEY", "SECRET_KEY", "BUCKET"):
        name = f"CUBE_WEB_MINIO_{key}"
        if not os.environ.get(name, "").strip():
            raise DispatchConfigurationError(f"set {name} explicitly for isolated dispatch (no environment-file fallback)")
    raw_policy = os.environ.get("CUBE_WEB_DISPATCH_RESOURCE_POLICY", "").strip()
    try:
        resource_policy = DispatchResourcePolicy.from_mapping(json.loads(raw_policy)) if raw_policy else None
    except (ValueError, TypeError) as exc:
        raise DispatchConfigurationError(f"Invalid CUBE_WEB_DISPATCH_RESOURCE_POLICY: {exc}") from exc
    raw_fairness = os.environ.get("CUBE_WEB_DISPATCH_FAIRNESS_POLICY", "").strip()
    try:
        fairness_policy = DispatchFairnessPolicy.from_mapping(json.loads(raw_fairness)) if raw_fairness else None
    except (ValueError, TypeError) as exc:
        raise DispatchConfigurationError(f"Invalid CUBE_WEB_DISPATCH_FAIRNESS_POLICY: {exc}") from exc
    if fairness_policy is not None and resource_policy is None:
        raise DispatchConfigurationError("Fair dispatch requires CUBE_WEB_DISPATCH_RESOURCE_POLICY")
    store = PostgresPartitionJobStore(dsn)
    try:
        pressure = configured_dispatch_backpressure(store)
    except ValueError as exc:
        raise DispatchConfigurationError(str(exc)) from exc
    group_transport = None
    group_sources = None
    group_enabled = os.environ.get("CUBE_WEB_MICROBATCH_DISPATCH") == "1"
    group_draining = os.environ.get("CUBE_WEB_MICROBATCH_DRAIN") == "1"
    if group_enabled or group_draining:
        from cube_web.services.microbatch_immutable_source import MinioImmutableSources
        from cube_web.services.microbatch_ray_transport import PinnedSingletonJobClient, configured_group_ray_transport

        if resource_policy is None or fairness_policy is None or lease < 150:
            raise DispatchConfigurationError("microbatch requires explicit shared resource/fairness policies and a 150s lease")
        try:
            group_transport = configured_group_ray_transport()
            group_sources = MinioImmutableSources.from_env()
            client = PinnedSingletonJobClient(group_transport).for_address(job_address)
        except ValueError as exc:
            raise DispatchConfigurationError(str(exc)) from exc
        ray = RayJobPartitionSubmitter(address=job_address, client_for_address=client.for_address)
    else:
        ray = RayJobPartitionSubmitter(address=job_address)
    workflow = PartitionWorkflowService(
        PartitionService(),
        store=store,
        domain_store=OpenGaussPartitionDomainStore(dsn=dsn),
        scene_repository=OpenGaussSceneRepository(dsn=dsn),
        ray_job_submitter=ray,
    )
    singleton = PartitionDispatcher(
        store, ray, max_active=capacity, lease_seconds=lease, recheck_seconds=recheck,
        reconcile_terminal=workflow.reconcile_deferred_terminal, resource_policy=resource_policy,
        fairness_policy=fairness_policy, allow_fresh=pressure,
    )
    if group_transport is None:
        return singleton
    from cube_web.services.microbatch_mixed_dispatcher import MixedPartitionDispatcher

    assert group_sources is not None and resource_policy is not None and fairness_policy is not None
    return MixedPartitionDispatcher(
        singleton, store, workflow, group_transport, group_sources,
        resource=resource_policy, fairness=fairness_policy, max_active=capacity, lease=lease, recheck=recheck,
        max_cost=_integer_env("CUBE_GROUP_MAX_COST", 40_000, 640_000), allow_fresh=pressure,
        drain_groups=group_draining,
    )


def drive(
    worker: DispatchPoller,
    *,
    once: bool,
    stopped: Callable[[], bool],
    wait: Callable[[float], object],
) -> int:
    while not stopped():
        try:
            step = worker.step()
        except Exception as exc:
            # An interrupted or ambiguous operation must retain its lease and
            # reservation. Only the reconciliation code may release capacity.
            logger.error("dispatch.worker.step_failed error_type=%s", type(exc).__name__)
            if once:
                return 1
            wait(1)
            continue
        if step is not None:
            logger.info("dispatch.worker.step task=%s outcome=%s", step.task_id, step.outcome)
        if once:
            return 0
        # Yield between ticks even with eligible work; outages cannot spin.
        wait(0.1 if step is not None else 1)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ack-isolated-scope", action="store_true")
    parser.add_argument("--once", action="store_true", help="Reconcile up to one eligible reservation and exit")
    args = parser.parse_args(argv)
    if not args.ack_isolated_scope:
        parser.error("confirm the isolated database and Ray target using --ack-isolated-scope")
    if args.once and any(os.environ.get(name) == "1" for name in (
        "CUBE_WEB_MICROBATCH_DISPATCH", "CUBE_WEB_MICROBATCH_DRAIN",
    )):
        parser.error("microbatch reconciliation needs a continuously running poller, not --once")
    configure_logging(service="cube-web-partition-dispatch")
    try:
        worker = build_dispatch_worker()
    except DispatchConfigurationError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda _sig, _frame: stop.set())
    return drive(worker, once=args.once, stopped=stop.is_set, wait=stop.wait)


if __name__ == "__main__":
    raise SystemExit(main())
