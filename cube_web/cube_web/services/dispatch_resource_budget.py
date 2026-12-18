"""Resource-envelope arithmetic to use under the durable queue's budget lock."""

from __future__ import annotations

from dataclasses import dataclass

from cube_split.jobs.dispatch_limits import validate_worker_slot_resource

_CPU = "cpu_millis"
_MEMORY = "memory_mib"


def _quantity(value: int) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("resource quantities must be nonnegative integers")
    return value


@dataclass(frozen=True)
class ResourceEnvelope:
    """Finite configured capacity; Ray custom label units are part of the same vector."""

    resources: tuple[tuple[str, int], ...]

    @classmethod
    def from_mapping(cls, mapping: dict[str, int]) -> ResourceEnvelope:
        return cls(tuple(sorted(mapping.items())))

    def __post_init__(self) -> None:
        seen: set[str] = set()
        for name, amount in self.resources:
            if not isinstance(name, str) or not name or name in seen:
                raise ValueError("resource names must be nonempty and unique")
            seen.add(name)
            _quantity(amount)

    def totals(self) -> dict[str, int]:
        return dict(self.resources)

    def multiply(self, factor: int) -> ResourceEnvelope:
        factor = _quantity(factor)
        return ResourceEnvelope(tuple((name, qty * factor) for name, qty in self.resources))


def grant_slots(
    *,
    capacity: ResourceEnvelope,
    reserved: list[ResourceEnvelope],
    per_slot: ResourceEnvelope,
    desired: int,
) -> int:
    """Return <= desired or zero. The caller must hold the shared DB budget lock.

    A busy/vanished cluster doesn't change the reservation. Only reconcile
    terminal jobs to return capacity; current availability isn't capacity.
    """
    grant = _quantity(desired)
    need = per_slot.totals()
    available = capacity.totals()
    if need.get(_CPU, 0) <= 0 or need.get(_MEMORY, 0) <= 0:
        raise ValueError("every reservation must consume positive CPU and memory")
    for row in reserved:
        for name, amount in row.resources:
            available[name] = available.get(name, 0) - amount
    if any(amount < 0 for amount in available.values()):
        # A lowered quota or retired label must never create new allocations
        # until outstanding reservations reconcile.
        return 0
    for name, amount in need.items():
        if amount:
            grant = min(grant, available.get(name, 0) // amount)
    return grant


@dataclass(frozen=True)
class DispatchResourcePolicy:
    """Installation budget and conservative fixed cost of one partition task slot."""

    capacity: ResourceEnvelope
    per_slot: ResourceEnvelope
    max_slots_per_driver: int

    def __post_init__(self) -> None:
        if not 1 <= _quantity(self.max_slots_per_driver) <= 64:
            raise ValueError("max_slots_per_driver must be in 1–64")
        per_slot = self.per_slot.totals()
        # The shared logical/entity/carbon task-options function consumes 1 CPU
        # and exactly one unit of this resource, even with no user Worker cap.
        if per_slot.get(_CPU, 0) < 1000:
            raise ValueError("partition task slots consume one Ray CPU; reserve at least 1000 millicores")
        reservation_grant(1, per_slot)
        if grant_slots(capacity=self.capacity, reserved=[], per_slot=self.per_slot, desired=1) != 1:
            raise ValueError("configured totals cannot cover even one task slot")

    @classmethod
    def from_mapping(cls, document: object) -> DispatchResourcePolicy:
        if not isinstance(document, dict) or set(document) != {"capacity", "per_slot", "max_slots_per_driver"}:
            raise ValueError("expected capacity, per_slot and max_slots_per_driver")
        capacity = document["capacity"]
        per_slot = document["per_slot"]
        if not isinstance(capacity, dict) or not isinstance(per_slot, dict):
            raise ValueError("capacity and per_slot must be resource objects")
        return cls(
            ResourceEnvelope.from_mapping(capacity),
            ResourceEnvelope.from_mapping(per_slot),
            document["max_slots_per_driver"],
        )

    def snapshot(self, *, max_active_drivers: int) -> dict[str, int | dict[str, int]]:
        return {
            "capacity": self.capacity.totals(),
            "per_slot": self.per_slot.totals(),
            "max_slots_per_driver": self.max_slots_per_driver,
            "max_active_drivers": _quantity(max_active_drivers),
        }



def reservation_grant(slots: int | None, vector: object) -> tuple[int | None, str | None]:
    """Read and validate the immutable CPU/common-Worker contract on a queue row."""
    if slots is None and vector is None:
        return None, None
    if slots is None or not 1 <= _quantity(slots) <= 64 or not isinstance(vector, dict):
        raise ValueError("invalid persisted dispatch reservation")
    resources = ResourceEnvelope.from_mapping(vector).totals()
    labels = set(resources) - {_CPU, _MEMORY}
    if resources.get(_CPU, 0) < 1000 * slots or resources.get(_MEMORY, 0) < slots or len(labels) != 1:
        raise ValueError("reserve CPU, memory and exactly one common Worker slot resource per Driver grant")
    worker = validate_worker_slot_resource(next(iter(labels)))
    if resources[worker] != slots:
        raise ValueError("reserve exactly one unit of the common Worker resource per task slot")
    return slots, worker
