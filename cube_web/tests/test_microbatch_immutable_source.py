from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from minio.datatypes import Object
from minio.retention import Retention

from cube_web.services.microbatch_immutable_source import ImmutableSourcePolicy, MinioImmutableSources
from cube_web.services.partition_microbatch import MicrobatchProfile

_NOW = datetime(2027, 1, 1, tzinfo=UTC)
_SHA = "a" * 64
_PROFILE = MicrobatchProfile("imagery", "epoch1", "https://issuer.invalid", "cube", "tenant1")
_KEY = f"put-once/v1/{_SHA}.tif"
_URI = f"s3://imagery/{_KEY}"
_RECORD = Object("imagery", _KEY, etag="multipart-2", size=300, version_id="version-1",
                 metadata={"X-Amz-Meta-Checksum-Sha256": _SHA})


class FakeStore:
    def __init__(self, current=(_RECORD, _RECORD), pinned=_RECORD, retention=None):
        self.current = iter(current)
        self.pinned = pinned
        self.retention = retention or Retention("COMPLIANCE", _NOW + timedelta(days=8))
        self.calls = []

    def stat_object(self, bucket, key, *, version_id=None):
        self.calls.append(("head", bucket, key, version_id))
        value = next(self.current) if version_id is None else self.pinned
        if isinstance(value, Exception):
            raise value
        return value

    def get_object_retention(self, bucket, key, *, version_id):
        self.calls.append(("retention", bucket, key, version_id))
        return self.retention


def _provider(client):
    return MinioImmutableSources(client, ImmutableSourcePolicy(_PROFILE, "put-once/v1", "f" * 64))


def test_exact_current_version_digest_and_compliance_retention_are_attested():
    client = FakeStore()
    result = _provider(client).verify(_URI, _SHA, now=_NOW)
    assert result and result.matches(profile=_PROFILE, uri=_URI, checksum=_SHA)
    assert result.version_id == "version-1"
    assert client.calls == [
        ("head", "imagery", _KEY, None), ("head", "imagery", _KEY, result.version_id),
        ("retention", "imagery", _KEY, result.version_id), ("head", "imagery", _KEY, None),
    ]


@pytest.mark.parametrize("uri", [
    f"{_URI}?versionId=version-1", f"{_URI}#part", _URI.replace("imagery", "other"),
    _URI.replace("/v1/", "/../v1/"), _URI.replace("/v1/", "/%76%31/"),
    _URI.replace(".tif", ".TIF"), _URI.replace("s3://", "https://"), f"{_URI}/",
])
def test_aliases_and_uncontrolled_names_are_not_consulted(uri):
    client = FakeStore()
    assert _provider(client).verify(uri, _SHA, now=_NOW) is None
    assert not client.calls


@pytest.mark.parametrize("bad", [
    replace(_RECORD, version_id="null"), replace(_RECORD, version_id=None),
    replace(_RECORD, metadata={}), replace(_RECORD, is_delete_marker=True),
    replace(_RECORD, size=0), replace(_RECORD, object_name="someone-elses-cog"),
    replace(_RECORD, metadata={"x-amz-meta-checksum-sha256": _SHA, "checksum-sha256": "b" * 64}),
])
def test_unverified_sources_never_group(bad):
    assert _provider(FakeStore(current=(bad, bad))).verify(_URI, _SHA, now=_NOW) is None


def test_pinned_head_and_a_second_current_head_cannot_silently_change():
    assert _provider(FakeStore(pinned=replace(_RECORD, etag="other"))).verify(_URI, _SHA, now=_NOW) is None
    assert _provider(FakeStore(current=(_RECORD, replace(_RECORD, version_id="version-2")))).verify(
        _URI, _SHA, now=_NOW,
    ) is None
    assert _provider(FakeStore()).verify(_URI, _SHA, version_id="previous", now=_NOW) is None


def test_near_expiry_governance_and_storage_fail_closed():
    for retention in (
        Retention("GOVERNANCE", _NOW + timedelta(days=100)),
        Retention("COMPLIANCE", _NOW + timedelta(days=7)),
        SimpleNamespace(mode="COMPLIANCE", retain_until_date=datetime(2030, 1, 1)),
    ):
        assert _provider(FakeStore(retention=retention)).verify(_URI, _SHA, now=_NOW) is None
    assert _provider(FakeStore(current=(OSError("unavailable"),))).verify(_URI, _SHA, now=_NOW) is None


def test_protected_endpoint_and_policy_are_explicit():
    with pytest.raises(ValueError, match="write-once"):
        ImmutableSourcePolicy(_PROFILE, "put-once/../", "f" * 64)
    with pytest.raises(ValueError, match="write-once"):
        ImmutableSourcePolicy(_PROFILE, "put-once/v1", "")
    valid = _provider(FakeStore()).policy
    for endpoint in ("http://minio.invalid", "minio.invalid:99999", "user@minio.invalid"):
        with pytest.raises(ValueError, match="TLS"):
            MinioImmutableSources.connect(valid, endpoint=endpoint, access_key="reader", secret_key="secret")


def test_group_cannot_attest_same_named_bucket_in_other_storage(monkeypatch):
    for name, value in {
        "CUBE_WEB_MICROBATCH_CAPTURE": "1",
        "CUBE_WEB_MICROBATCH_SOURCE_BUCKET": "imagery",
        "CUBE_WEB_MICROBATCH_EXECUTION_EPOCH": "epoch1",
        "CUBE_WEB_MICROBATCH_ISSUER": "https://issuer.invalid",
        "CUBE_WEB_MICROBATCH_AUDIENCE": "cube",
        "CUBE_WEB_MICROBATCH_TENANT": "tenant1",
        "CUBE_GROUP_SOURCE_MINIO_ENDPOINT": "proof.invalid",
        "CUBE_WEB_MINIO_ENDPOINT": "readers.invalid",
        "CUBE_WEB_MINIO_SECURE": "1",
    }.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match="share the TLS MinIO namespace"):
        MinioImmutableSources.from_env()
