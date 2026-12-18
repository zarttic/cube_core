from types import SimpleNamespace

import pytest

from cube_split.jobs.ray_capacity import RayCapacity, RayCapacityNode, RayCapacityPoll, read_ray_capacity, task_capacity


def node(name, state, total, available=None):
    return SimpleNamespace(
        node_id=name,
        node_status=state,
        total_resources=lambda: total,
        available_resources=lambda: total if available is None else available,
    )


def test_capacity_requires_cpu_and_slot_on_same_healthy_node():
    slot = "cube_worker_slot"
    eligible = node("matching", "RUNNING", {"CPU": 8, slot: 2}, {"CPU": 5, slot: 0})
    status = SimpleNamespace(
        active_nodes=[
            eligible,
            node("unlabelled", "RUNNING", {"CPU": 12}),
            node("draining", "DRAINING", {"CPU": 40, slot: 40}),
            node("dead", "DEAD", {"CPU": 40, slot: 40}),
            node("no-cpu", "RUNNING", {slot: 40}),
        ],
        idle_nodes=[eligible, node("new", "IDLE", {"CPU": 2, slot: 4})],
        resource_demands=SimpleNamespace(
            ray_task_actor_demand=[SimpleNamespace(bundles_by_count=[SimpleNamespace(count=3)])]
        ),
    )
    assert task_capacity(status, {"num_cpus": 1, "resources": {slot: 1}}) == RayCapacity(10, 7, 4, 2, 3, (RayCapacityNode("matching", "", 2, 0), RayCapacityNode("new", "", 2, 2)))
    assert task_capacity(status, {"num_cpus": 1, "resources": {"wrong": 1}}).total_slots == 0


def test_poll_uses_bounded_probe_recovers_and_respects_ceiling_during_growth():
    now = [0.0]
    observations = iter([RayCapacity(0, 0, 0, 0, 1), RayCapacity(9, 0, 9, 0, 2)])
    poll = RayCapacityPoll(lambda: next(observations), interval=2, unavailable_timeout=8, clock=lambda: now[0])
    assert poll.budget(4) == 1
    now[0] = 1
    assert poll.budget(4) == 1
    assert poll.refreshes == 1
    now[0] = 2
    assert poll.budget(4) == 4  # All CPUs are busy, not absent.
    assert poll.refreshes == 2
    assert poll.budget(2) == 2


@pytest.mark.parametrize("failure", [True, False])
def test_poll_no_eligible_or_unknown_capacity_is_bounded(failure):
    now = [0.0]

    def read():
        if failure:
            raise TimeoutError("GCS not available")
        return RayCapacity(0, 0, 0, 0, 1)

    poll = RayCapacityPoll(read, interval=2, unavailable_timeout=4, clock=lambda: now[0])
    assert poll.budget(4) == 1
    now[0] = 3
    assert poll.budget(4) == 1
    now[0] = 4
    with pytest.raises(TimeoutError, match="status unavailable" if failure else "no eligible"):
        poll.budget(4)


def test_confirmed_scale_down_invalidates_last_budget_even_if_status_then_fails():
    now = [0.0]

    def sample():
        if now[0] == 0:
            return RayCapacity(8, 8, 8, 8, 0)
        if now[0] == 2:
            return RayCapacity(0, 0, 0, 0, 1)
        raise TimeoutError("temporary GCS outage")

    poll = RayCapacityPoll(sample, interval=2, unavailable_timeout=10, clock=lambda: now[0])
    assert poll.budget(8) == 8
    now[0] = 2
    assert poll.budget(8) == 1
    now[0] = 4
    assert poll.budget(8) == 1


def test_worker_progress_resets_the_capacity_outage_deadline():
    now = [0.0]

    def unavailable():
        raise TimeoutError("GCS unavailable")

    poll = RayCapacityPoll(unavailable, interval=2, unavailable_timeout=5, clock=lambda: now[0])
    assert poll.budget(4) == 1
    now[0] = 4
    poll.record_progress()
    now[0] = 6
    assert poll.budget(4) == 1
    now[0] = 9
    with pytest.raises(TimeoutError, match="status unavailable"):
        poll.budget(4)


def test_planning_without_pending_work_does_not_start_the_deadline():
    now = [0.0]
    poll = RayCapacityPoll(
        lambda: RayCapacity(0, 0, 0, 0, 0),
        interval=2, unavailable_timeout=5, clock=lambda: now[0],
    )
    assert poll.budget(4, pending=False) == 1
    now[0] = 300
    assert poll.budget(4, pending=False) == 1
    assert poll.budget(4, pending=True) == 1
    now[0] = 305
    with pytest.raises(TimeoutError, match="no eligible"):
        poll.budget(4, pending=True)

def test_ray_255_reply_uses_existing_client_with_a_one_second_rpc_timeout():
    from ray.core.generated.autoscaler_pb2 import GetClusterStatusReply, NodeStatus

    reply = GetClusterStatusReply()
    for i, mode in enumerate([NodeStatus.RUNNING, NodeStatus.IDLE, NodeStatus.DRAINING]):
        row = reply.cluster_resource_state.node_states.add()
        row.node_id = bytes([i + 1]) * 28
        row.status = mode
        row.node_ip_address = f"192.0.2.{i+10}"
        row.total_resources.update({"CPU": 2, "slot": 1})
        row.available_resources.update({"CPU": 2, "slot": 1})

    def get_status(*, timeout_s):
        assert timeout_s == 1
        return reply.SerializeToString()

    client = SimpleNamespace(get_cluster_status=get_status)
    context = SimpleNamespace(worker=SimpleNamespace(gcs_client=client))
    ray = SimpleNamespace(get_runtime_context=lambda: context)
    result = read_ray_capacity(ray, {"resources": {"slot": 1}})
    assert (result.total_cpu, result.available_cpu, result.total_slots, result.available_slots) == (4, 4, 2, 2)
    assert [node.ip_address for node in result.nodes] == ["192.0.2.10", "192.0.2.11"]
