"""Pure fair selection and conservative compatibility for #53.

Call under the durable budget lock using database time and persisted owner
turns. Empty candidate lists and missing capacity are not release signals.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

CLASSES = frozenset({"logical", "entity", "quality", "ingest"})
PARTITION_CLASSES = frozenset({"logical", "entity"})
MAX_PRIORITY = 2


@dataclass(frozen=True)
class DispatchCandidate:
    task_id: str
    owner: str
    work_class: str
    priority: int
    queued_at: datetime
    estimated_cost: int = 1
    authorization_fingerprint: str | None = None
    execution_fingerprint: str | None = None
    additional_classes: tuple[str, ...] = ()

    @property
    def required_classes(self) -> frozenset[str]:
        return frozenset((self.work_class, *self.additional_classes))

    def __post_init__(self) -> None:
        if not self.task_id or not self.owner or not self.required_classes <= CLASSES:
            raise ValueError("candidate must have a verified owner, task ID and work class")
        if type(self.priority) is not int or not 0 <= self.priority <= MAX_PRIORITY:
            raise ValueError("priority is outside the supported range")
        if self.queued_at.utcoffset() is None:
            raise ValueError("queue time must be timezone-aware")
        if type(self.estimated_cost) is not int or self.estimated_cost < 1:
            raise ValueError("estimated cost must be a positive integer")


def next_candidate(
    candidates: Sequence[DispatchCandidate],
    *,
    now: datetime,
    owner_active: Mapping[str, int],
    class_active: Mapping[str, int],
    owner_last_turn: Mapping[str, datetime],
    per_owner_limit: int,
    class_limits: Mapping[str, int],
    class_soft_shares: Mapping[str, int],
    promotion_seconds: int,
) -> DispatchCandidate | None:
    """Select among candidates already feasible under the resource ledger.

    Within a class an owner's older requests are first at equal priority.
    Across owners an unused/older turn gets preference. Once waiting reaches
    the full aging period, FIFO overrides class soft shares and turn order.
    """
    if now.utcoffset() is None or per_owner_limit < 1 or promotion_seconds < 1:
        raise ValueError("timezone-aware now and positive policy caps are required")
    if any(value < 0 for value in class_limits.values()) or any(
        not 0 <= share <= class_limits.get(key, 0) for key, share in class_soft_shares.items()
    ):
        raise ValueError("invalid queue class caps")

    def rank(item: DispatchCandidate) -> tuple:
        age_periods = int(max(0, (now - item.queued_at).total_seconds()) // promotion_seconds)
        if age_periods >= MAX_PRIORITY:
            return 0, item.queued_at, item.task_id
        effective_priority = min(MAX_PRIORITY, item.priority + age_periods)
        last = owner_last_turn.get(item.owner)
        last_turn = last.timestamp() if last is not None else float("-inf")
        under_share = all(
            class_active.get(kind, 0) < class_soft_shares.get(kind, 0) for kind in item.required_classes
        )
        return 1, -effective_priority, not under_share, last_turn, item.queued_at, item.task_id

    return min(
        (item for item in candidates
         if owner_active.get(item.owner, 0) < per_owner_limit
         and all(class_active.get(kind, 0) < class_limits.get(kind, 0) for kind in item.required_classes)),
        key=rank, default=None,
    )


def compatible_microbatch(
    anchor: DispatchCandidate,
    candidates: Sequence[DispatchCandidate],
    *,
    max_members: int,
    max_cost: int,
) -> tuple[DispatchCandidate, ...]:
    """Group only exact matching verified scopes; caller persists members independently."""
    if max_members < 1 or max_cost < 1:
        raise ValueError("microbatch bounds must be positive")
    key = _microbatch_key(anchor)
    if key is None:
        return (anchor,)
    chosen = [anchor]
    seen = {anchor.task_id}
    cost = anchor.estimated_cost
    for item in sorted(candidates, key=lambda task: (task.queued_at, task.task_id)):
        if len(chosen) >= max_members:
            break
        if item.task_id in seen or _microbatch_key(item) != key or cost + item.estimated_cost > max_cost:
            continue
        chosen.append(item)
        cost += item.estimated_cost
        seen.add(item.task_id)
    return tuple(chosen)


def _microbatch_key(item: DispatchCandidate) -> tuple[str, str, int, str, str] | None:
    if (
        item.work_class not in PARTITION_CLASSES or len(item.required_classes) != 1
        or not item.authorization_fingerprint or not item.execution_fingerprint
    ):
        return None
    # These fingerprints must be computed from server-owned verified context,
    # not accepted from a request. Do not combine authenticated principals.
    return (item.owner, item.work_class, item.priority, item.authorization_fingerprint, item.execution_fingerprint)


@dataclass(frozen=True)
class DispatchFairnessPolicy:
    """Server-configured limits, not values from a partition submission."""

    per_owner_limit: int
    class_limits: tuple[tuple[str, int], ...]
    class_soft_shares: tuple[tuple[str, int], ...]
    class_priorities: tuple[tuple[str, int], ...]
    promotion_seconds: int

    def __post_init__(self) -> None:
        _bounded_int(self.per_owner_limit, 1, 1000, "per_owner_limit")
        _bounded_int(self.promotion_seconds, 1, 86400, "promotion_seconds")
        for pairs in (self.class_limits, self.class_soft_shares, self.class_priorities):
            keys = [kind for kind, _ in pairs]
            if len(set(keys)) != len(keys) or not set(keys) <= PARTITION_CLASSES:
                raise ValueError("fair policy classes must be unique logical/entity keys")
        limits = dict(self.class_limits)
        if set(limits) != PARTITION_CLASSES or not any(limits.values()):
            raise ValueError("logical and entity limits are required, at least one must be positive")
        for kind, value in limits.items():
            _bounded_int(value, 0, 1000, f"{kind} class limit")
        for kind, share in self.class_soft_shares:
            _bounded_int(share, 0, limits[kind], f"{kind} class soft share")
        for kind, priority in self.class_priorities:
            _bounded_int(priority, 0, MAX_PRIORITY, f"{kind} class priority")

    @classmethod
    def from_mapping(cls, value: object) -> DispatchFairnessPolicy:
        required = {"per_owner_limit", "class_limits", "class_soft_shares", "promotion_seconds"}
        if not isinstance(value, dict) or not required <= set(value) <= required | {"class_priorities"}:
            raise ValueError("expected per_owner_limit, class_limits, class_soft_shares, promotion_seconds and optional class_priorities")

        def pairs(name: str) -> tuple[tuple[str, int], ...]:
            raw = value.get(name, {})
            if not isinstance(raw, dict) or not all(isinstance(kind, str) for kind in raw):
                raise ValueError(f"{name} must be a class object")
            return tuple(sorted(raw.items()))

        return cls(
            value["per_owner_limit"], pairs("class_limits"), pairs("class_soft_shares"),
            pairs("class_priorities"), value["promotion_seconds"],
        )

    def snapshot(self) -> dict[str, Any]:
        shares = dict(self.class_soft_shares)
        priorities = dict(self.class_priorities)
        kinds = sorted(PARTITION_CLASSES)
        return {
            "per_owner_limit": self.per_owner_limit,
            "class_limits": dict(self.class_limits),
            "class_soft_shares": {kind: shares.get(kind, 0) for kind in kinds},
            "class_priorities": {kind: priorities.get(kind, 0) for kind in kinds},
            "promotion_seconds": self.promotion_seconds,
        }

    def candidate(
        self, task_id: str, owner: str, methods: Sequence[str], queued_at: datetime,
    ) -> DispatchCandidate:
        verified = frozenset(methods)
        if not verified or not verified <= PARTITION_CLASSES:
            raise ValueError("fair partition candidate must have verified logical/entity methods")
        priorities = dict(self.class_priorities)
        primary = min(verified, key=lambda kind: (priorities.get(kind, 0), kind))
        return DispatchCandidate(
            task_id, owner, primary, priorities.get(primary, 0), queued_at,
            additional_classes=tuple(sorted(verified - {primary})),
        )


def _bounded_int(value: Any, minimum: int, maximum: int, field: str) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{field} must be an integer in {minimum}–{maximum}")
    return value
