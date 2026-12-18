"""Opt-in joint singleton/group poller; DB budget remains the only admission authority."""
from __future__ import annotations

import logging
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING

from cube_web.services.microbatch_group_poller import MicrobatchGroupPoller
from cube_web.services.microbatch_group_store import GroupLease, MicrobatchGroupStore
from cube_web.services.partition_dispatch_store import _active_resource_rows, _capacity, _select_fair_new
from cube_web.services.partition_dispatcher import DispatchStep

if TYPE_CHECKING:
    from cube_web.services.dispatch_fairness import DispatchFairnessPolicy
    from cube_web.services.dispatch_resource_budget import DispatchResourcePolicy
    from cube_web.services.microbatch_immutable_source import MinioImmutableSources, SourceVersion
    from cube_web.services.microbatch_ray_transport import RayMicrobatchTransport
    from cube_web.services.partition_dispatcher import PartitionDispatcher
    from cube_web.services.partition_job_store import PostgresPartitionJobStore
    from cube_web.services.partition_workflow import PartitionWorkflowService

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GroupOffer:
    task_id: str
    asset_uri: str
    checksum: str
    dataset_id: str
    cost: int


class MixedPartitionDispatcher:
    def __init__(
        self, singleton: PartitionDispatcher, attempts: PostgresPartitionJobStore,
        workflow: PartitionWorkflowService, ray: RayMicrobatchTransport, sources: MinioImmutableSources, *,
        resource: DispatchResourcePolicy, fairness: DispatchFairnessPolicy,
        max_active: int, lease: int, recheck: int, max_cost: int, allow_fresh: Callable[[], bool] | None = None,
        drain_groups: bool = False,
    ) -> None:
        if not 1 <= max_cost <= 640_000:
            raise ValueError("logical group cost budget is outside its supported range")
        self._singleton = singleton
        self._attempts = attempts
        self._ray = ray
        self._sources = sources
        self._resource = resource
        self._fairness = fairness
        self._max_active = max_active
        self._lease = lease
        self._max_cost = max_cost
        self._allow_fresh = allow_fresh or (lambda: True)
        self._drain_groups = drain_groups
        self._store = MicrobatchGroupStore(attempts)
        self._poller = MicrobatchGroupPoller(
            self._store, ray, verify_launch=self._verify_launch,
            reconcile_member=workflow.reconcile_deferred_terminal, recheck_seconds=recheck,
        )
        self._group_turn = True
        self._prefer_existing_group = True

    def step(self) -> DispatchStep | None:
        # Alternate lanes regardless of success. Neither a stream of fresh
        # groups nor singleton reconciliations can starve the other lane.
        group_turn = self._group_turn
        self._group_turn = not self._group_turn
        first, second = (self._group_tick, self._singleton.step) if group_turn else (
            self._singleton.step, self._group_tick,
        )
        result = first()
        return result if result is not None else second()

    def _group_tick(self) -> DispatchStep | None:
        existing_first = self._prefer_existing_group
        self._prefer_existing_group = not self._prefer_existing_group
        if existing_first:
            held = self._reclaim()
            if held is None:
                held = self._admit()
        else:
            held = self._admit()
            if held is None:
                held = self._reclaim()
        if held is None:
            return None
        result = self._poller.run(held)
        # Both share the standalone dispatch worker's logging/tick format.
        return DispatchStep(result.group_id, result.outcome)

    def _reclaim(self) -> GroupLease | None:
        return self._store.reclaim(lease_seconds=self._lease, ray_target_fingerprint=self._ray.target_fingerprint)

    def _admit(self) -> GroupLease | None:
        if self._drain_groups or not self._allow_fresh():
            return None
        offered = self._offer()
        if len(offered) < 2:
            return None
        try:
            self._ray.check_session()
        except Exception as exc:
            logger.warning("dispatch.group_preflight_rejected error_type=%s", type(exc).__name__)
            return None
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="group-source") as pool:
            checked = list(pool.map(lambda row: self._sources.verify(row.asset_uri, row.checksum), offered))
        attested: dict[str, SourceVersion] = {}
        selected = []
        cost = 0
        for i, (row, receipt) in enumerate(zip(offered, checked, strict=True)):
            if receipt is None or cost + row.cost > self._max_cost:
                if i == 0:
                    return None  # Never bypass current fair head.
                continue
            attested[row.asset_uri] = receipt
            selected.append(row.task_id)
            cost += row.cost
        if len(selected) < 2:
            return None
        return self._store.reserve(
            tuple(selected), profile=self._sources.policy.profile, verified_sources=attested,
            resource_policy=self._resource, fairness_policy=self._fairness,
            max_cost=self._max_cost, max_active=self._max_active, lease_seconds=self._lease,
            ray_target_fingerprint=self._ray.target_fingerprint,
        )

    def _offer(self) -> tuple[GroupOffer, ...]:
        # Advisory only. Never do network I/O while holding database locks.
        # The eventual allocation reselects the same fair head atomically.
        self._store.ensure_schema()
        with self._attempts._connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT resource_policy,fairness_policy FROM partition_dispatch_control WHERE singleton=TRUE")
            existing, existing_fairness = cur.fetchone()
            available, _ = _capacity(
                _active_resource_rows(cur), max_active=self._max_active,
                configured=self._resource.snapshot(max_active_drivers=self._max_active), existing=existing,
                fairness=self._fairness.snapshot(), existing_fairness=existing_fairness, policy=self._resource,
            )
            if not available:
                return ()
            head = _select_fair_new(cur, self._fairness)
            if head is None:
                return ()
            cur.execute(
                """
                SELECT e.task_id,e.asset_uri,e.checksum,e.dataset_id,e.cost
                FROM partition_dispatch_microbatch_eligibility e
                JOIN partition_dispatch_microbatch_eligibility parent ON parent.task_id=%s
                    AND (e.owner,e.authority,e.execution,e.catalog_scope)=
                        (parent.owner,parent.authority,parent.execution,parent.catalog_scope)
                JOIN partition_dispatch_queue q ON q.task_id=e.task_id
                JOIN partition_job_attempts a ON a.task_id=e.task_id AND a.requested_by=e.owner
                JOIN partition_runs r ON r.partition_run_id=a.batch_id AND r.attributes ->> 'task_id'=e.task_id
                WHERE e.expires_at > clock_timestamp() AND q.reserved_at IS NULL AND q.released_at IS NULL
                    AND q.next_check_at<=clock_timestamp() AND a.status='queued' AND r.status='queued'
                    AND NOT EXISTS (SELECT 1 FROM partition_dispatch_microbatch_members prior WHERE prior.task_id=e.task_id)
                ORDER BY (e.task_id=%s) DESC,q.created_at,q.task_id
                LIMIT 16
                """,
                (head.task_id, head.task_id),
            )
            rows = cur.fetchall()
        if not rows or rows[0][0] != head.task_id:
            return ()
        seen_datasets, seen_sources = set(), set()
        items = []
        for raw in rows:
            row = GroupOffer(*raw)
            if row.dataset_id in seen_datasets or row.asset_uri in seen_sources:
                continue
            seen_datasets.add(row.dataset_id)
            seen_sources.add(row.asset_uri)
            items.append(row)
            if len(items) == 4:
                break
        return tuple(items)

    def _verify_launch(self, group: GroupLease) -> bool:
        if self._drain_groups or not self._allow_fresh():
            return False
        with self._attempts._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT e.task_id,e.asset_uri,e.checksum
                FROM partition_dispatch_microbatch_members m
                JOIN partition_dispatch_microbatch_eligibility e ON e.task_id=m.task_id
                WHERE m.group_id=%s AND e.expires_at > clock_timestamp()
                ORDER BY m.ordinal
                """,
                (group.group_id,),
            )
            rows = cur.fetchall()
        if tuple(row[0] for row in rows) != group.task_ids:
            return False
        inputs = [(uri, checksum, version) for (_, uri, checksum), version in zip(rows, group.source_versions, strict=True)]
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="group-launch") as pool:
            checks = list(pool.map(lambda item: self._sources.verify(item[0], item[1], version_id=item[2]), inputs))
        return all(
            receipt is not None and (receipt.realm, receipt.uri, receipt.checksum, receipt.version_id)
            == (group.source_realm, uri, checksum, version)
            for (uri, checksum, version), receipt in zip(inputs, checks, strict=True)
        )
