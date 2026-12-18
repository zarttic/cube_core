"""Opt-in boundary used before a future shared Driver continues to another scene."""
from __future__ import annotations

import logging
from collections.abc import Hashable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from math import isfinite
from time import monotonic
from typing import Any

logger = logging.getLogger(__name__)


class LogicalMemberBoundaryUncertain(RuntimeError):
    """Stop the shared Driver; this member's remote work may still be active."""


@dataclass
class _ReferenceFence:
    ray: Any = None
    pending: set[Hashable] = field(default_factory=set)
    submission_uncertain: bool = False
    scheduler_entered: bool = False

    def record(self, ray: Any, ref: Hashable) -> None:
        if self.ray is not None and self.ray is not ray:
            self.submission_uncertain = True
            raise LogicalMemberBoundaryUncertain("a logical member used more than one Ray handle")
        self.ray = ray
        try:
            if ref in self.pending or ref is None:
                raise ValueError("invalid Ray task reference")
            self.pending.add(ref)
        except (TypeError, ValueError) as exc:
            self.submission_uncertain = True
            raise LogicalMemberBoundaryUncertain("a logical submission has no unique observable reference") from exc

    def drain(self, timeout: float) -> None:
        deadline = monotonic() + timeout
        for ref in self.pending:
            try:
                self.ray.cancel(ref, force=True)
            except Exception:
                # Still require terminal observation after any cancel error.
                logger.warning("logical member reference cancellation was not acknowledged")
        while self.pending:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise LogicalMemberBoundaryUncertain("logical member references did not reach terminal state")
            try:
                ready, waiting = self.ray.wait(
                    list(self.pending), num_returns=1, timeout=min(remaining, 1.0), fetch_local=False,
                )
                observed = set(ready)
                unready = set(waiting)
                if observed & unready or observed | unready != self.pending:
                    raise ValueError("Ray returned an inconsistent reference partition")
            except Exception as exc:
                raise LogicalMemberBoundaryUncertain("could not verify terminal logical references") from exc
            self.pending.difference_update(observed)
        if self.submission_uncertain:
            raise LogicalMemberBoundaryUncertain("a logical Ray submission returned no trackable reference")


_ACTIVE_FENCE: ContextVar[_ReferenceFence | None] = ContextVar("logical_microbatch_reference_fence", default=None)


@contextmanager
def logical_member_fence(timeout: float = 30.0) -> Iterator[None]:
    """Scope exactly one synchronous logical member; continuations must fail closed.

    Call around the complete member execution, *outside* handlers that translate
    an individual runner failure into an output status. Ray reference readiness,
    not cancellation acknowledgement, is the local continuation criterion. It
    does not prove node resources have physically been reclaimed.
    """
    if not isfinite(timeout) or timeout <= 0:
        raise ValueError("logical member fence timeout must be finite and positive")
    if _ACTIVE_FENCE.get() is not None:
        raise LogicalMemberBoundaryUncertain("logical member fences may not be nested")
    fence = _ReferenceFence()
    token = _ACTIVE_FENCE.set(fence)
    try:
        yield
    finally:
        _ACTIVE_FENCE.reset(token)
        fence.drain(timeout)


def begin_logical_member_scheduler() -> None:
    fence = _ACTIVE_FENCE.get()
    if fence is not None:
        if fence.scheduler_entered:
            fence.submission_uncertain = True
            raise LogicalMemberBoundaryUncertain("only one logical scheduler may own a scoped member")
        fence.scheduler_entered = True


def track_logical_reference(ray: Any, ref: Hashable) -> None:
    fence = _ACTIVE_FENCE.get()
    if fence is not None:
        fence.record(ray, ref)


def finish_logical_references(refs: list[Hashable]) -> None:
    fence = _ACTIVE_FENCE.get()
    if fence is not None:
        if not set(refs) <= fence.pending:
            fence.submission_uncertain = True
            raise LogicalMemberBoundaryUncertain("Ray completed an untracked logical reference")
        fence.pending.difference_update(refs)


def logical_submission_unknown() -> bool:
    fence = _ACTIVE_FENCE.get()
    if fence is not None:
        fence.submission_uncertain = True
        return True
    return False
