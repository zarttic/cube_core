"""Optional ISEA4H locality hints; do not turn hints into capacity reservations."""

from __future__ import annotations

import ipaddress
from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Literal

from cube_split.jobs.ray_capacity import RayCapacity

_Network = ipaddress.IPv4Network | ipaddress.IPv6Network


def preferred_target(
    capacity: RayCapacity | None,
    networks: Sequence[_Network],
    active_hints: Iterable[str],
) -> tuple[str, Literal["near", "spill"]] | None:
    """Prefer free eligible neighbors; spill or leave demand visible to Ray."""
    if capacity is None or not networks:
        return None
    hints = Counter(active_hints)
    prepared: list[tuple[str, bool, int]] = []
    matched = False
    for node in capacity.nodes:
        try:
            ip = ipaddress.ip_address(node.ip_address.split("%", 1)[0])
        except ValueError:
            continue
        near = any(item.version == ip.version and ip in item for item in networks)
        matched = matched or near
        # Conservatively subtract live hints; Ray's snapshot might already
        # reflect some placements, so this may spill early but cannot pin an
        # entire queue to a slot that this driver has already hinted.
        free = min(node.available_slots, node.total_slots) - hints[node.node_id]
        if free > 0:
            prepared.append((node.node_id, near, free))
    if not matched or not prepared:
        return None
    node_id, near, _ = min(prepared, key=lambda item: (not item[1], -item[2], item[0]))
    return node_id, "near" if near else "spill"
