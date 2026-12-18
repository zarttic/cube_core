"""Bounded, read-only Ray execution for controllers that own publication rights."""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from time import monotonic
from typing import Any


class ReadOnlyTransferNotEligible(ValueError):
    """A snapshot was rejected before sending any Worker request."""


class RayWorkAbandoned(RuntimeError):
    """The authoritative coordinator asked this read-only work to stop."""


def run_read_only_shards(
    ray: Any,
    execute: Callable[[Any], Any],
    payloads: Sequence[Any],
    *,
    worker_resource: str,
    granted_slots: int,
    lease_alive: Callable[[], bool],
    timeout_seconds: float,
) -> list[Any]:
    """Run one CPU and one named Worker slot per shard, returning in input order.

    The caller is responsible for obtaining and validating a persisted grant and
    rechecking domain/version leases before applying results. A remote task may
    outlive best-effort cancellation; it must have no SQL write side effects.
    """
    if (type(granted_slots) is not int or not 1 <= granted_slots <= 64
            or not isinstance(worker_resource, str) or not worker_resource.strip()
            or worker_resource in {"CPU", "GPU", "memory", "object_store_memory"}
            or not math.isfinite(timeout_seconds) or timeout_seconds <= 0):
        raise ValueError("a valid Worker grant and positive deadline are required")
    if not payloads:
        if not lease_alive():
            raise RayWorkAbandoned("read-only Ray work lost its coordinator lease")
        return []
    remote = ray.remote(execute).options(num_cpus=1, resources={worker_resource: 1})
    deadline = monotonic() + timeout_seconds
    pending: dict[Any, int] = {}
    output = [None] * len(payloads)
    submitted = 0

    def remaining() -> float:
        if not lease_alive():
            raise RayWorkAbandoned("read-only Ray work lost its coordinator lease")
        left = deadline - monotonic()
        if left <= 0:
            raise TimeoutError("read-only Ray work exceeded its deadline")
        return left

    try:
        while submitted < len(payloads) or pending:
            remaining()
            while submitted < len(payloads) and len(pending) < granted_slots:
                remaining()
                ref = remote.remote(payloads[submitted])
                pending[ref] = submitted
                submitted += 1
            ready, _ = ray.wait(list(pending), num_returns=1, timeout=min(0.25, remaining()))
            for ref in ready:
                if ref not in pending:
                    raise RuntimeError("Ray returned a shard outside the active grant")
                remaining()
                # Ready in Ray's local object store: no unbounded remote wait.
                value = ray.get(ref)
                output[pending.pop(ref)] = value
        remaining()
    except BaseException:
        for ref in pending:
            try:
                ray.cancel(ref, force=False)
            except Exception:
                pass
        raise
    return output
