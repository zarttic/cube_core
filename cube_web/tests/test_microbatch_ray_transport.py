from dataclasses import dataclass
from types import SimpleNamespace

import pytest
import requests
from cube_split.jobs.dispatch_limits import DISPATCH_SLOT_ENV, DISPATCH_WORKER_RESOURCE_ENV

from cube_web.services.microbatch_ray_transport import RayMicrobatchTransport, group_ray_fingerprint

_ADDRESS = "https://private-ray.invalid"
_SESSION = "session_2026-12-19_03-01-02_295223_1"
_INCARNATION = "d" * 64
_TOKEN = "secret-per-incarnation-" + "1" * 32
_V = SimpleNamespace(status_code=200, json=lambda: {"session_name": _SESSION, "ray_version": "2.55.1"})


class FakeHttp:
    def __init__(self, *results):
        self.results = iter(results)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        result = next(self.results)
        if isinstance(result, Exception):
            raise result
        return result


@dataclass
class Group:
    group_id = "microbatch-db-id"
    submission_id = "partition-microbatch-db-id"
    slot_grant = 2
    slot_resource = "cube.worker"
    ray_target_fingerprint = group_ray_fingerprint(_ADDRESS, _SESSION, _INCARNATION)

    def manifest_fingerprint(self):
        return "a" * 64


def _adapter(*results):
    http = FakeHttp(*results)
    return RayMicrobatchTransport(_ADDRESS, _SESSION, _INCARNATION, bearer_token=_TOKEN, http=http), http


def test_in_cluster_request_address_can_use_pinned_public_fingerprint_address():
    internal = "https://cube-ray-next-jobs-proxy.cube.svc.cluster.local:8443"
    group = Group()
    response = SimpleNamespace(status_code=200, json=lambda: {"submission_id": group.submission_id})
    http = FakeHttp(_V, response, _V)
    ray = RayMicrobatchTransport(
        internal, _SESSION, _INCARNATION, bearer_token=_TOKEN, http=http,
        fingerprint_address=_ADDRESS,
    )
    assert ray.address == internal and ray.fingerprint_address == _ADDRESS
    assert ray.target_fingerprint == group.ray_target_fingerprint
    assert ray.submit(group) == group.submission_id
    assert all(url.startswith(internal) for _, url, _ in http.calls)
    runtime = http.calls[1][2]["json"]["runtime_env"]["env_vars"]
    assert runtime["CUBE_GROUP_RAY_FINGERPRINT_ADDRESS"] == _ADDRESS


def test_group_submission_uses_same_pinned_session_without_forwarding_secret():
    group = Group()
    response = SimpleNamespace(status_code=200, json=lambda: {"submission_id": group.submission_id})
    ray, http = _adapter(_V, response, _V)
    assert ray.submit(group) == group.submission_id
    assert not http.trust_env
    assert [(method, url) for method, url, _ in http.calls] == [
        ("GET", f"{_ADDRESS}/api/version"), ("POST", f"{_ADDRESS}/api/jobs/"), ("GET", f"{_ADDRESS}/api/version"),
    ]
    for _, _, kwargs in http.calls:
        assert kwargs["allow_redirects"] is False
        assert kwargs["verify"] is True
        assert kwargs["headers"]["Authorization"] == f"Bearer {_TOKEN}"
    job = http.calls[1][2]["json"]
    assert job["entrypoint_num_cpus"] == 0
    assert group.group_id in job["entrypoint"] and group.manifest_fingerprint() in job["entrypoint"]
    assert job["runtime_env"]["env_vars"][DISPATCH_SLOT_ENV] == "2"
    assert job["runtime_env"]["env_vars"][DISPATCH_WORKER_RESOURCE_ENV] == "cube.worker"
    assert _TOKEN not in str(job)
    assert job["metadata"]["cube_group_target"] == group.ray_target_fingerprint
    assert job["runtime_env"]["env_vars"]["CUBE_GROUP_RAY_FINGERPRINT_ADDRESS"] == _ADDRESS


def test_incarnation_session_and_protected_token_are_not_optional():
    assert group_ray_fingerprint(_ADDRESS, _SESSION, "b" * 64) != Group.ray_target_fingerprint
    for address in ("http://private-ray.invalid", _ADDRESS + "/", _ADDRESS + "?target=other", "https://key@host"):
        with pytest.raises(ValueError):
            group_ray_fingerprint(address, _SESSION, _INCARNATION)
    with pytest.raises(ValueError):
        RayMicrobatchTransport(_ADDRESS, _SESSION, _INCARNATION, bearer_token="")


@pytest.mark.parametrize(
    "session",
    [
        "session_2026-12-19_03-01-02_295223_1",
        "session_2027_01248",
        "session_abc-DEF_123",
    ],
)
def test_supported_ray_sessions_are_accepted(session):
    transport = RayMicrobatchTransport(_ADDRESS, session, _INCARNATION, bearer_token=_TOKEN, http=FakeHttp())
    assert transport.session_name == session
    assert len(transport.target_fingerprint) == 64


@pytest.mark.parametrize(
    "session",
    [
        "session_",
        "session_bad.name",
        "session_bad/slash",
        "session_bad space",
        "session_bad:name",
        "session_bad\nname",
        "other_2026-12-19_03-01-02_295223_1",
        "session_2026-12-19_03-01-02_295223_1\n",
    ],
)
def test_unsupported_session_names_are_rejected(session):
    with pytest.raises(ValueError):
        group_ray_fingerprint(_ADDRESS, session, _INCARNATION)
    with pytest.raises(ValueError):
        RayMicrobatchTransport(_ADDRESS, session, _INCARNATION, bearer_token=_TOKEN, http=FakeHttp())


def test_session_change_and_ambiguous_post_never_confirm_or_repeat():
    group = Group()
    wrong = SimpleNamespace(status_code=200, json=lambda: {"session_name": "session_other", "ray_version": "2.55.1"})
    response = SimpleNamespace(status_code=200, json=lambda: {"submission_id": group.submission_id})
    ray, http = _adapter(_V, response, wrong)
    with pytest.raises(RuntimeError, match="session changed"):
        ray.submit(group)
    assert [method for method, _, _ in http.calls].count("POST") == 1
    ray, http = _adapter(wrong)
    with pytest.raises(RuntimeError):
        ray.submit(group)
    assert len(http.calls) == 1
    ray, http = _adapter(_V, requests.ReadTimeout("upstream timed out"))
    with pytest.raises(RuntimeError, match="not proven"):
        ray.submit(group)
    assert len(http.calls) == 2


def test_lookup_requires_full_exact_actual_job_receipt():
    group = Group()
    payload = {"status": "SUCCEEDED", "type": "SUBMISSION", "submission_id": group.submission_id}
    response = SimpleNamespace(status_code=200, json=lambda: payload)
    ray, _ = _adapter(_V, response, _V)
    payload["metadata"] = ray._expected_metadata(group)
    assert ray.lookup(group).status == "SUCCEEDED"
    for field, bad in (("status", "RAN"), ("type", "DRIVER"), ("submission_id", "another-id")):
        original = payload[field]
        payload[field] = bad
        with pytest.raises(RuntimeError):
            _adapter(_V, response, _V)[0].lookup(group)
        payload[field] = original
    payload["metadata"]["cube_group_manifest"] = "b" * 64
    with pytest.raises(RuntimeError, match="metadata"):
        _adapter(_V, response, _V)[0].lookup(group)


def test_proxy_or_other_jobs_missing_do_not_count_as_exact_absence():
    group = Group()
    for response in (
        SimpleNamespace(status_code=404, text="404 Not Found"),
        SimpleNamespace(status_code=404, text="Job other does not exist"),
        SimpleNamespace(status_code=302, text=""),
    ):
        with pytest.raises(RuntimeError):
            _adapter(_V, response, _V)[0].lookup(group)
    absent = SimpleNamespace(status_code=404, text=f"Job {group.submission_id} does not exist")
    assert _adapter(_V, absent, _V)[0].lookup(group) is None
