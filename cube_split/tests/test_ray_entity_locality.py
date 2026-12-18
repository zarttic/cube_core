from ipaddress import ip_network

from cube_split.jobs.ray_capacity import RayCapacity, RayCapacityNode
from cube_split.jobs.ray_entity_locality import preferred_target


def capacity(*nodes):
    return RayCapacity(3, 2, 3, 2, 0, nodes)


def test_free_near_capacity_then_spill_without_pinning_unschedulable_work():
    options = (ip_network("192.0.2.0/24"),)
    near = RayCapacityNode("near", "192.0.2.1", 1, 1)
    remote = RayCapacityNode("new", "198.51.100.1", 1, 1)
    bias = capacity(near, remote)
    assert preferred_target(bias, options, ()) == ("near", "near")
    assert preferred_target(bias, options, ("near",)) == ("new", "spill")
    assert preferred_target(bias, options, ("near", "new")) is None
    assert preferred_target(None, options, ("near",)) is None


def test_stale_hint_does_not_persist_if_node_disappears_or_capacity_changes():
    options = (ip_network("2001:db8::/32"),)
    near_busy = RayCapacityNode("near", "2001:db8::1%net0", 1, 0)
    far_new = RayCapacityNode("new", "203.0.113.9", 1, 1)
    assert preferred_target(capacity(near_busy, far_new), options, ("old",)) == ("new", "spill")
    assert preferred_target(capacity(far_new), options, ()) is None
    assert preferred_target(capacity(near_busy, far_new), (), ()) is None


def test_externally_busy_near_node_spends_only_sampled_free_slots():
    options = (ip_network("192.0.2.0/24"),)
    near = RayCapacityNode("near", "192.0.2.1", 8, 2)
    remote = RayCapacityNode("far", "198.51.100.1", 4, 4)
    nodes = capacity(near, remote)
    assert preferred_target(nodes, options, ("near",)) == ("near", "near")
    assert preferred_target(nodes, options, ("near", "near")) == ("far", "spill")
