"""Bounded, per-driver capacity observations from the Ray Autoscaler v2 SDK."""

from __future__ import annotations

import math
from dataclasses import dataclass
from time import monotonic, time
from typing import Any, Callable


@dataclass(frozen=True)
class RayCapacityNode:
    node_id: str
    ip_address: str
    total_slots: int
    available_slots: int


@dataclass(frozen=True)
class RayCapacity:
    """Only nodes eligible for this task shape; demand is cluster-wide."""

    total_cpu: float
    available_cpu: float
    total_slots: int
    available_slots: int
    pending_task_bundles: int
    nodes: tuple[RayCapacityNode, ...] = ()


def _positive(value: object) -> float:
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0
    return number if math.isfinite(number) and number > 0 else 0.0


def task_capacity(status: Any, options: dict[str, Any]) -> RayCapacity:
    """Do not combine CPU on one node with a Worker slot on another."""
    shape = {
        str(name): amount
        for name, raw in (options.get("resources") or {}).items()
        if (amount := _positive(raw)) > 0
    }
    shape["CPU"] = _positive(options.get("num_cpus", 1)) or 1.0
    total_cpu = available_cpu = 0.0
    total_slots = available_slots = 0
    seen: set[str] = set()
    eligible: list[RayCapacityNode] = []
    for node in (*status.active_nodes, *status.idle_nodes):
        if not node.node_id or node.node_id in seen or node.node_status not in {"RUNNING", "IDLE"}:
            continue
        seen.add(node.node_id)
        total = node.total_resources()
        slots = math.floor(min(_positive(total.get(name)) / amount for name, amount in shape.items()))
        if slots <= 0:
            continue
        available = node.available_resources()
        free = {
            name: min(_positive(total.get(name)), _positive(available.get(name)))
            for name in (*shape, "CPU")
        }
        free_slots = math.floor(min(free[name] / amount for name, amount in shape.items()))
        total_cpu += _positive(total.get("CPU"))
        available_cpu += free["CPU"]
        total_slots += slots
        available_slots += free_slots
        eligible.append(RayCapacityNode(node.node_id, str(getattr(node, "ip_address", "") or ""), slots, free_slots))
    pending = sum(
        max(0, request.count)
        for demand in status.resource_demands.ray_task_actor_demand
        for request in demand.bundles_by_count
    )
    return RayCapacity(total_cpu, available_cpu, total_slots, available_slots, pending, tuple(eligible))


def read_ray_capacity(ray: Any, options: dict[str, Any]) -> RayCapacity:
    from ray.autoscaler.v2.schema import Stats
    from ray.autoscaler.v2.utils import ClusterStatusParser
    from ray.core.generated.autoscaler_pb2 import GetClusterStatusReply

    # Ray 2.55's SDK constructs a fresh GcsClient before applying the RPC
    # timeout; that constructor can spend much longer discovering the ID.
    # Reuse the initialized driver's authenticated client, never a Jobs URL.
    client = ray.get_runtime_context().worker.gcs_client
    started_at = time()
    started_tick = monotonic()
    payload = client.get_cluster_status(timeout_s=1)
    reply = GetClusterStatusReply()
    reply.ParseFromString(payload)
    status = ClusterStatusParser.from_get_cluster_status_reply(
        reply,
        stats=Stats(gcs_request_time_s=monotonic() - started_tick, request_ts_s=started_at),
    )
    return task_capacity(status, options)


class RayCapacityPoll:
    """Refresh at most once per interval, including during idle Ray waits."""

    def __init__(
        self,
        read: Callable[[], RayCapacity],
        *,
        interval: float,
        unavailable_timeout: float,
        clock: Callable[[], float] = monotonic,
        allow_pending_probe: bool = False,
    ) -> None:
        self._read = read
        self._interval = interval
        self._unavailable_timeout = unavailable_timeout
        self._clock = clock
        self._allow_pending_probe = allow_pending_probe
        self._next_poll = -math.inf
        self._unavailable_since: float | None = None
        self.snapshot: RayCapacity | None = None
        self.last_budget: int | None = None
        self.refreshes = 0
        self.errors = 0

    def record_progress(self) -> None:
        if self._unavailable_since is not None:
            # A completed task proves progress even if the status API is late.
            self._unavailable_since = self._clock()

    def budget(self, ceiling: int, *, pending: bool = True) -> int:
        now = self._clock()
        if now >= self._next_poll:
            self.refreshes += 1
            try:
                self.snapshot = self._read()
            except Exception:
                self.errors += 1
                self.snapshot = None
            now = self._clock()
            self._next_poll = now + self._interval
            if self.snapshot is not None:
                # A measured zero invalidates any earlier, larger window.
                probe = 1 if self._allow_pending_probe else 0
                self.last_budget = min(ceiling, self.snapshot.total_slots + probe) or 1
        if not pending or (self.snapshot is not None and self.snapshot.total_slots > 0):
            self._unavailable_since = None
        elif self._unavailable_since is None:
            self._unavailable_since = now
        if self._unavailable_since is not None and now - self._unavailable_since >= self._unavailable_timeout:
            reason = "Ray capacity status unavailable" if self.snapshot is None else "no eligible Ray workers"
            raise TimeoutError(f"Partition batch cannot schedule: {reason}")
        # A bounded real task can make demand visible at zero workers. Do not
        # mistake a cluster whose eligible workers are all busy for zero nodes.
        if self.snapshot is not None and self.snapshot.total_slots == 0:
            return 1
        if self._allow_pending_probe and self.snapshot is None:
            return 1  # Do not reuse stale expanded capacity as a demand signal.
        return min(ceiling, self.last_budget or 1)
