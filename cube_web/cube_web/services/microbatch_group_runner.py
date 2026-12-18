"""Internal shared-Driver sequencing (requires an actual version-pinned adapter)."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from cube_split.jobs.logical_member_fence import LogicalMemberBoundaryUncertain, logical_member_fence

from cube_web.services.microbatch_group_store import GroupLease, MicrobatchGroupStore


class GroupDriverBlocked(RuntimeError):
    pass


@dataclass(frozen=True)
class GroupMemberExecution:
    task_id: str
    source_version: str
    slot_grant: int
    slot_resource: str
    source_uri: str
    source_checksum: str
    source_realm: str
    start_original_attempt: Callable[[], dict[str, Any] | None]


def run_group_members(
    store: MicrobatchGroupStore,
    manifest: GroupLease,
    *,
    verify_member_input: Callable[[GroupMemberExecution], bool],
    execute_member: Callable[[GroupMemberExecution], None],
    drain_timeout: float = 30.0,
) -> tuple[str, ...]:
    """One sequential process; no publication API or default runtime binding.

    The adapter must verify and consume the specified immutable object version,
    and persist each original task's normal terminal result. This function must
    not be wired to a runner that silently falls back to mutable bucket/key.
    """
    token = store.acquire_driver(manifest)
    if token is None:
        raise GroupDriverBlocked("the group Driver does not own a matching unclaimed manifest")
    visited = []
    for task_id, version in zip(manifest.task_ids, manifest.source_versions, strict=True):
        mode = store.check_driver_member(group_id=manifest.group_id, token=token, task_id=task_id)
        if mode == "blocked":
            raise GroupDriverBlocked("the next member is not authorized to start")
        source = store.member_source(group_id=manifest.group_id, token=token, task_id=task_id, source_version=version)
        if source is None:
            raise GroupDriverBlocked("pinned source facts no longer match the group manifest")
        step = GroupMemberExecution(
            task_id, version, manifest.slot_grant, manifest.slot_resource, source[0], source[1], manifest.source_realm,
            lambda task=task_id, pin=version: store.start_member_attempt(
                manifest=manifest, token=token, task_id=task, source_version=pin,
            ),
        )
        if mode == "execute" and not verify_member_input(step):
            raise GroupDriverBlocked("the current source version or authorization could not be verified")
        started = store.enter_driver_member(group_id=manifest.group_id, token=token, task_id=task_id)
        if started == "blocked":
            raise GroupDriverBlocked("the member changed before execution")
        if started == "cancelled":
            continue
        failure = None
        with logical_member_fence(drain_timeout):
            try:
                execute_member(step)
            except LogicalMemberBoundaryUncertain:
                raise
            except Exception as exc:
                # A runner may throw after its own failure transaction. An
                # isolated business failure can continue only after both the
                # drain and the exact terminal-state receipt are verified.
                failure = exc
        if not store.finish_driver_member(group_id=manifest.group_id, token=token, task_id=task_id):
            raise GroupDriverBlocked("member execution did not persist a terminal result") from failure
        visited.append(task_id)
    return tuple(visited)
