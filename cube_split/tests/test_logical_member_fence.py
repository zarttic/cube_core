"""Shared-Driver boundary checks for one logical member using only fake Ray."""
from __future__ import annotations

import sys

import pytest
from test_ray_logical_partition_job import _BoundedLogicalChunkRay, _BoundedLogicalChunkRemote

from cube_split.jobs.cancellation import PartitionCancelledError
from cube_split.jobs.logical_member_fence import (
    LogicalMemberBoundaryUncertain,
    finish_logical_references,
    logical_member_fence,
    track_logical_reference,
)
from cube_split.jobs.ray_capacity import RayCapacity
from cube_split.jobs.ray_logical_chunk_job import run_logical_chunk_jobs


def _wire(monkeypatch, ray):
    monkeypatch.setitem(sys.modules, "ray", ray)
    monkeypatch.setenv("CUBE_WEB_DISPATCH_TASK_SLOTS", "2")
    monkeypatch.setenv("CUBE_WEB_DISPATCH_WORKER_RESOURCE", "shape_worker")
    monkeypatch.setattr(
        "cube_split.jobs.ray_logical_chunk_job.read_ray_capacity", lambda *_: RayCapacity(2, 2, 2, 2, 0),
    )
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._logical_task_values",
                        lambda payload: ({"name": f"{payload['task_id']}:{i}"} for i in range(4)))
    monkeypatch.setattr("cube_split.jobs.ray_logical_chunk_job._plan_logical_chunk",
                        lambda value: {"chunk_id": value["name"]})


def _member(task_id):
    return {
        "dataset": {"dataset_id": task_id}, "task_id": task_id, "output_version": "v1",
        "grid_type": "geohash", "requested_grid_level": 4, "ray_address": "auto",
    }


def test_cancelled_member_waits_for_terminal_refs_before_second_member(monkeypatch):
    tracker = {"active": 0, "maximum": 0, "options": []}

    class Ray(_BoundedLogicalChunkRay):
        drained = []

        def cancel(self, ref, *, force):
            raise TimeoutError("fake cancel return lost")

        def wait(self, pending, num_returns=1, timeout=1.0, fetch_local=True):
            if not fetch_local:
                self.drained.append(tuple(ref.value["chunk_id"] for ref in pending))
            return super().wait(pending, num_returns=num_returns, timeout=timeout)

    ray = Ray(tracker)
    _wire(monkeypatch, ray)
    with pytest.raises(PartitionCancelledError):
        with logical_member_fence():
            run_logical_chunk_jobs([_member("first")], runtime_env=None, cancellation_check=lambda: tracker["active"] >= 1)
    assert tracker["active"] == 0 and ray.drained
    assert all(name.startswith("first:") for wave in ray.drained for name in wave)
    received = len(ray.drained)
    with logical_member_fence():
        outcomes = run_logical_chunk_jobs([_member("second")], runtime_env=None)
    assert len(outcomes[0]["result"]["chunks"]) == 4
    # Terminal references observed through normal completion do not get extra waits.
    assert tracker["active"] == 0 and tracker["maximum"] == 2 and len(ray.drained) == received


def test_unobservable_submit_after_acceptance_aborts_scope_without_retry(monkeypatch):
    tracker = {"active": 0, "maximum": 0, "options": [], "submits": 0}

    class Remote(_BoundedLogicalChunkRemote):
        def remote(self, value):
            tracker["submits"] += 1
            super().remote(value)
            raise TimeoutError("fake acceptance before the ObjectRef reply was lost")

    class Ray(_BoundedLogicalChunkRay):
        def remote(self, func):
            return Remote(func, tracker)

    _wire(monkeypatch, Ray(tracker))
    with pytest.raises(LogicalMemberBoundaryUncertain, match="no trackable"):
        with logical_member_fence():
            try:
                run_logical_chunk_jobs([_member("first")], runtime_env=None)
            except RuntimeError:
                pass  # Mirrors workflow projecting one business failure before the outer boundary.
    assert tracker["submits"] == 1 and tracker["active"] == 1


def test_scope_cannot_reuse_grant_when_cancelled_ref_never_terminal(monkeypatch):
    class Ray:
        def cancel(self, ref, *, force):
            return None

        def wait(self, pending, **kwargs):
            assert kwargs["fetch_local"] is False
            return [], pending

    now = iter((0.0, 0.5, 1.1))
    monkeypatch.setattr("cube_split.jobs.logical_member_fence.monotonic", lambda: next(now))
    with pytest.raises(LogicalMemberBoundaryUncertain, match="did not reach terminal"):
        with logical_member_fence(timeout=1):
            track_logical_reference(Ray(), "still-running")


def test_nested_member_and_wrong_completion_cannot_authorize_next_scene():
    with pytest.raises(LogicalMemberBoundaryUncertain, match="may not be nested"):
        with logical_member_fence():
            with logical_member_fence():
                pytest.fail("unsafe second member")
    with pytest.raises(LogicalMemberBoundaryUncertain):
        with logical_member_fence():
            finish_logical_references(["ref-from-another-member"])



def test_completed_first_scheduler_cannot_be_reused_inside_same_scope(monkeypatch):
    tracker = {"active": 0, "maximum": 0, "options": []}
    _wire(monkeypatch, _BoundedLogicalChunkRay(tracker))
    with pytest.raises(LogicalMemberBoundaryUncertain):
        with logical_member_fence():
            assert run_logical_chunk_jobs([_member("first")], runtime_env=None)[0]["result"]
            submitted = len(tracker["options"])
            with pytest.raises(LogicalMemberBoundaryUncertain, match="only one logical scheduler"):
                run_logical_chunk_jobs([_member("second")], runtime_env=None)
    assert len(tracker["options"]) == submitted
