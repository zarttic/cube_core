from dataclasses import replace
from datetime import UTC, datetime, timedelta

from cube_web.services.dispatch_fairness import DispatchCandidate, compatible_microbatch, next_candidate

NOW = datetime(2026, 1, 1, 12, tzinfo=UTC)


def task(key, owner, *, kind="logical", priority=1, age=10, **kw):
    return DispatchCandidate(key, owner, kind, priority, NOW - timedelta(seconds=age), **kw)


def pick(candidates, **override):
    opts = {
        "now": NOW, "owner_active": {}, "class_active": {}, "owner_last_turn": {},
        "per_owner_limit": 2, "class_limits": {"logical": 4, "entity": 3},
        "class_soft_shares": {"logical": 2, "entity": 1}, "promotion_seconds": 60,
    }
    opts.update(override)
    return next_candidate(candidates, **opts)


def test_small_owner_without_old_turn_gets_a_slot_and_large_keeps_progress():
    large = task("large", "big", age=24)
    small = task("small", "small", age=3)
    assert pick([large, small], owner_last_turn={"big": NOW}) == small
    assert pick([large, small], owner_active={"small": 2}) == large


def test_aging_does_not_starve_low_priority_even_over_class_soft_share():
    old = task("old", "a", priority=0, age=130)
    new = task("new", "b", priority=2, kind="entity")
    assert pick([old, new], class_active={"logical": 2}, owner_last_turn={"a": NOW}) == old
    assert pick([old, new], class_active={"logical": 4}) == new


def test_class_share_is_borrowable_when_no_competing_feasible_class():
    logical = task("logical", "a")
    entity = task("entity", "b", kind="entity")
    assert pick([logical, entity], class_active={"logical": 2}) == entity
    assert pick([logical], class_active={"logical": 2}) == logical


def test_microbatch_never_crosses_principal_authority_or_output_contract():
    anchor = task("a", "owner", authorization_fingerprint="acl", execution_fingerprint="grid:no-retry")
    allowed = replace(anchor, task_id="b", estimated_cost=2)
    wrong_owner = replace(anchor, task_id="c", owner="other")
    wrong_scope = replace(anchor, task_id="d", authorization_fingerprint="revised-acl")
    wrong_version = replace(anchor, task_id="e", execution_fingerprint="grid:quality-retry")
    no_scope = replace(anchor, task_id="f", authorization_fingerprint=None)
    different_kind = replace(anchor, task_id="g", work_class="quality")
    tasks = [wrong_scope, wrong_owner, allowed, allowed, wrong_version, no_scope, different_kind]
    assert compatible_microbatch(anchor, tasks, max_members=3, max_cost=3) == (anchor, allowed)
    assert compatible_microbatch(anchor, tasks, max_members=3, max_cost=2) == (anchor,)
    assert compatible_microbatch(no_scope, tasks, max_members=3, max_cost=8) == (no_scope,)
