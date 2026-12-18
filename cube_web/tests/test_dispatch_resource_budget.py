import pytest
from cube_split.jobs.dispatch_limits import DISPATCH_SLOT_ENV
from cube_split.jobs.ray_capacity import RayCapacity, RayCapacityPoll
from cube_split.jobs.ray_entity_dataset_job import _entity_max_in_flight
from cube_split.jobs.ray_logical_chunk_job import _logical_task_limit

from cube_web.services.dispatch_resource_budget import ResourceEnvelope, grant_slots


def vector(cpu=0, mem=0, **labels):
    return ResourceEnvelope.from_mapping({"cpu_millis": cpu, "memory_mib": mem, **labels})


def test_partial_grant_applies_all_dimensions_and_released_work_can_be_replaced():
    cap = vector(8000, 16000, large=3)
    large = vector(1000, 4000, large=1)
    standard = vector(1000, 2000)
    a = grant_slots(capacity=cap, reserved=[], per_slot=large, desired=8)
    assert a == 3
    b = grant_slots(capacity=cap, reserved=[large.multiply(a)], per_slot=standard, desired=8)
    assert b == 2
    assert grant_slots(capacity=cap, reserved=[large.multiply(a), standard.multiply(b)],
                       per_slot=large, desired=8) == 0
    assert grant_slots(capacity=cap, reserved=[standard.multiply(b)], per_slot=large, desired=8) == 3


def test_unknown_resource_and_overdrawn_quota_never_grant_work():
    cap = vector(4000, 8000)
    assert grant_slots(capacity=cap, reserved=[], per_slot=vector(1000, 2000, unknown=1), desired=2) == 0
    assert grant_slots(capacity=cap, reserved=[vector(4500, 2000)],
                       per_slot=vector(1000, 1000), desired=2) == 0
    with pytest.raises(ValueError, match="positive CPU and memory"):
        grant_slots(capacity=cap, reserved=[], per_slot=vector(mem=2000), desired=2)


def test_reserved_driver_upper_bound_tightens_both_engines_but_not_explicit_user_limits(monkeypatch):
    monkeypatch.setenv(DISPATCH_SLOT_ENV, "3")
    monkeypatch.setenv("CUBE_LOGICAL_MAX_IN_FLIGHT", "16")
    monkeypatch.setenv("CUBE_ENTITY_MAX_IN_FLIGHT", "16")
    assert _logical_task_limit(12) == 3
    assert _logical_task_limit() == 3
    assert _logical_task_limit(2) == 2
    assert _entity_max_in_flight(12, cpu_capacity=16) == 3
    assert _entity_max_in_flight(2, cpu_capacity=16) == 2
    monkeypatch.setenv(DISPATCH_SLOT_ENV, "0")
    with pytest.raises(ValueError, match="positive"):
        _logical_task_limit(8)

def test_bounded_extra_real_demand_requires_a_persisted_headroom_grant():
    def read():
        return RayCapacity(6, 0, 6, 0, 0)

    default = RayCapacityPoll(read, interval=5, unavailable_timeout=300)
    grant = RayCapacityPoll(read, interval=5, unavailable_timeout=300, allow_pending_probe=True)
    assert default.budget(12) == 6
    assert grant.budget(12) == 7
    assert grant.budget(6) == 6


@pytest.mark.parametrize("per_slot", [
    {"cpu_millis": 999, "memory_mib": 1, "worker": 1},
    {"cpu_millis": 1000, "memory_mib": 1},
    {"cpu_millis": 1000, "memory_mib": 1, "worker": 2},
    {"cpu_millis": 1000, "memory_mib": 1, "worker": 1, "other_worker": 1},
    {"cpu_millis": 1000, "memory_mib": 1, "GPU": 1},
])
def test_policy_rejects_profiles_incompatible_with_worker_task_options(per_slot):
    from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy

    with pytest.raises(ValueError):
        DispatchResourcePolicy.from_mapping({
            "capacity": {"cpu_millis": 5000, "memory_mib": 1000, "worker": 4, "other_worker": 1, "GPU": 1},
            "per_slot": per_slot,
            "max_slots_per_driver": 4,
        })
