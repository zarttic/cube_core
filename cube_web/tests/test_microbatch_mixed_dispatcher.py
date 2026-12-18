from types import SimpleNamespace

from test_microbatch_group_store import RAY_TARGET, _due, _fixtures, _rows
from test_partition_dispatch_fairness import RESOURCES, _fair
from test_partition_dispatch_store import attempts as attempts
from test_partition_microbatch import PROFILE

from cube_web.services.microbatch_mixed_dispatcher import MixedPartitionDispatcher
from cube_web.services.partition_dispatcher import DispatchStep


def _dispatcher(attempts, fixtures, *, immutable=True):
    harness, tasks, peer, proofs = fixtures

    class Ray:
        target_fingerprint = RAY_TARGET
        submissions = []

        def check_session(self):
            return None

        def lookup(self, lease):
            return None

        def submit(self, lease):
            self.submissions.append(lease)
            return lease.submission_id

    class Sources:
        policy = SimpleNamespace(profile=PROFILE)
        versions_checked = []

        def verify(self, uri, checksum, *, version_id=None):
            if not immutable:
                return None
            result = proofs[uri]
            assert result.checksum == checksum
            if version_id is not None:
                assert version_id == result.version_id
                self.versions_checked.append(version_id)
            return result

    singleton = SimpleNamespace(step=lambda: DispatchStep(peer, "submitted"))
    _, workflow = harness.web()
    ray, sources = Ray(), Sources()
    return MixedPartitionDispatcher(
        singleton, attempts, workflow, ray, sources, resource=RESOURCES,
        fairness=_fair(owner=1), max_active=2, lease=90, recheck=3, max_cost=80,
    ), ray, sources


def test_opt_in_groups_only_same_authority_and_yields_to_singleton(attempts, monkeypatch):
    fixtures = _fixtures(attempts, monkeypatch, other=True)
    _, tasks, peer, _ = fixtures
    mixed, ray, sources = _dispatcher(attempts, fixtures)
    assert mixed.step().outcome == "submitted"
    group, = ray.submissions
    assert group.task_ids == tasks and peer not in group.task_ids
    assert set(sources.versions_checked) == set(group.source_versions)
    assert mixed.step() == DispatchStep(peer, "submitted")
    assert len(ray.submissions) == 1
    assert _rows(attempts)[2][:4] == (peer, None, False, None)
    _due(attempts, group)
    state = mixed.step()
    assert state.task_id == group.group_id and state.outcome == "confirmed_remote_missing"
    assert len(ray.submissions) == 1  # no replay after positive submit ack and absent GET


def test_failed_immutable_proof_leaves_the_whole_offer_on_singleton_path(attempts, monkeypatch):
    fixtures = _fixtures(attempts, monkeypatch, other=True)
    peer = fixtures[2]
    mixed, ray, _ = _dispatcher(attempts, fixtures, immutable=False)
    assert mixed.step() == DispatchStep(peer, "submitted")
    assert ray.submissions == []
    assert all(row[1] is None for row in _rows(attempts))
