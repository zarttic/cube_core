"""Apply a durable dispatcher's immutable slot grant to a single Ray driver."""

from __future__ import annotations

import os
import re
from typing import Any

DISPATCH_SLOT_ENV = "CUBE_WEB_DISPATCH_TASK_SLOTS"
DISPATCH_WORKER_RESOURCE_ENV = "CUBE_WEB_DISPATCH_WORKER_RESOURCE"
_STANDARD_RAY_RESOURCES = frozenset({"CPU", "GPU", "memory", "object_store_memory"})


def validate_worker_slot_resource(name: object) -> str:
    if (
        not isinstance(name, str) or name in _STANDARD_RAY_RESOURCES
        or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.:/-]{0,127}", name)
    ):
        raise ValueError("dispatch requires a valid custom Worker slot resource name")
    return name


def dispatch_slot_resource() -> str | None:
    raw = os.environ.get(DISPATCH_WORKER_RESOURCE_ENV)
    return validate_worker_slot_resource(raw) if raw is not None else None


def dispatch_worker_task_options() -> dict[str, Any] | None:
    """Budgeted jobs use one fixed worker shape, regardless of local env limits."""
    slots = dispatch_slot_grant()
    resource = dispatch_slot_resource()
    if slots is None and resource is None:
        return None
    if slots is None or resource is None:
        raise ValueError("persisted dispatch slot grant and Worker resource must both be set")
    return {"num_cpus": 1, "resources": {resource: 1}}


def dispatch_slot_grant() -> int | None:
    raw = os.environ.get(DISPATCH_SLOT_ENV)
    if raw is None:
        return None
    try:
        cap = int(raw)
    except ValueError as exc:
        raise ValueError("invalid persisted Ray dispatch slot grant") from exc
    if not 1 <= cap <= 64:
        raise ValueError("persisted Ray dispatch slot grant must be positive and at most 64")
    return cap


def dispatch_slot_limit(driver_budget: int) -> int:
    """The scheduler's reservation can tighten, but never widen, existing limits."""
    cap = dispatch_slot_grant()
    return min(driver_budget, cap) if cap is not None else driver_budget
