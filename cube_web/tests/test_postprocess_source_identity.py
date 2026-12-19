import json
import logging
from types import SimpleNamespace

import pytest

from cube_web.jobs.postprocess_source_identity import SourceIdentity, assert_no_inherited_write_credentials, canonical_source_key
from cube_web.services.postprocess_log_safety import protect_postprocess_sdk_logs
from cube_web.services.postprocess_mailbox import MailboxError


def _profile(monkeypatch, tmp_path):
    token = tmp_path / "projected.jwt"
    token.write_text("example.jwt.signature")
    for key, value in {
        "ENDPOINT": "https://source.example.test:9000", "BUCKET": "source",
        "PREFIX": "isolated/quality", "TOKEN_FILE": str(token), "ROLE_ARN": "readonly:quality",
    }.items():
        monkeypatch.setenv(f"CUBE_POSTPROCESS_SOURCE_MINIO_{key}", value)


def test_only_projected_workload_identity_grants_the_source_prefix(monkeypatch, tmp_path):
    import minio
    import minio.credentials

    _profile(monkeypatch, tmp_path)
    cells = {}

    def create_provider(**kwargs):
        cells["identity"] = kwargs
        return SimpleNamespace(retrieve=lambda: None)

    def create_client(host, **kwargs):
        cells["client"] = host, kwargs
        return object()

    monkeypatch.setattr(minio.credentials, "WebIdentityProvider", create_provider)
    monkeypatch.setattr(minio, "Minio", create_client)
    identity = SourceIdentity.from_worker_env()
    identity.open_reader()
    assert cells["identity"]["sts_endpoint"] == "https://source.example.test:9000"
    assert cells["identity"]["jwt_provider_func"]() == {"access_token": "example.jwt.signature"}
    assert json.loads(cells["identity"]["policy"])["Statement"] == [{
        "Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::source/isolated/quality/*"],
    }]
    assert cells["client"][1]["secure"] and cells["client"][1]["region"] == "us-east-1"
    assert "secret_key" not in cells["client"][1]
    assert identity.object_key("s3://source/isolated/quality/example.tif") == "isolated/quality/example.tif"
    with pytest.raises(MailboxError, match="source scope"):
        identity.object_key("s3://source/isolated/quality-unrelated/example.tif")
    monkeypatch.setenv("CUBE_POSTPROCESS_SOURCE_MINIO_ENDPOINT", "http://source.example.test")
    with pytest.raises(MailboxError, match="workload identity"):
        SourceIdentity.from_worker_env()


@pytest.mark.parametrize("name", [
    "CUBE_WEB_MINIO_ACCESS_KEY", "CUBE_WEB_MINIO_SECRET_KEY", "CUBE_MINIO_ACCESS_KEY",
    "CUBE_MINIO_SECRET_KEY", "accessKey", "secretKey", "MINIO_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY",
    "CUBE_POSTPROCESS_SOURCE_MINIO_ACCESS_KEY", "CUBE_POSTPROCESS_SOURCE_MINIO_SECRET_KEY",
])
def test_runtime_rejects_inherited_db_or_source_access_key(monkeypatch, name):
    monkeypatch.setenv("CUBE_WEB_POSTGRES_DSN", "not-an-actual-secret")
    with pytest.raises(MailboxError, match="SQL settings"):
        assert_no_inherited_write_credentials()
    monkeypatch.delenv("CUBE_WEB_POSTGRES_DSN")
    monkeypatch.setenv(name, "not-an-actual-secret")
    with pytest.raises(MailboxError, match="long-lived"):
        assert_no_inherited_write_credentials()


def test_job_request_and_sts_bearer_values_are_filtered_even_at_debug(caplog):
    logger_names = (
        "ray",
        "ray.dashboard.modules.dashboard_sdk",
        "ray.dashboard.modules.job.sdk",
        "urllib3.connectionpool",
    )
    saved = {
        name: (
            logging.getLogger(name).level,
            logging.getLogger(name).propagate,
            logging.getLogger(name).disabled,
            list(logging.getLogger(name).filters),
            list(logging.getLogger(name).handlers),
        )
        for name in logger_names
    }
    try:
        # Importing Ray configures its parent logger at INFO/non-propagating and
        # may copy pytest's capture handlers. Route DEBUG through the real
        # logger hierarchy once, then restore every setting/filter/handler.
        ray_logger = logging.getLogger("ray")
        ray_logger.setLevel(logging.DEBUG)
        ray_logger.propagate = True
        ray_logger.handlers[:] = []
        for name in (
            "ray.dashboard.modules.dashboard_sdk",
            "ray.dashboard.modules.job.sdk",
            "urllib3.connectionpool",
        ):
            logger = logging.getLogger(name)
            logger.setLevel(logging.NOTSET)
            logger.handlers[:] = []
        protect_postprocess_sdk_logs()
        with caplog.at_level(logging.DEBUG):
            logging.getLogger("ray.dashboard.modules.dashboard_sdk").debug("ready")
            logging.getLogger("ray.dashboard.modules.dashboard_sdk").debug("POST env={'CUBE_POSTPROCESS_INPUT_URL':'test'}")
            logging.getLogger("urllib3.connectionpool").debug("POST /?WebIdentityToken=test")
        assert [record.getMessage() for record in caplog.records] == ["ready"]
        assert [record.name for record in caplog.records] == ["ray.dashboard.modules.dashboard_sdk"]
        assert all("CUBE_POSTPROCESS_INPUT_URL" not in record.getMessage() for record in caplog.records)
        assert all("WebIdentityToken" not in record.getMessage() for record in caplog.records)
    finally:
        for name, (level, propagate, disabled, filters, handlers) in saved.items():
            logger = logging.getLogger(name)
            logger.setLevel(level)
            logger.propagate = propagate
            logger.disabled = disabled
            logger.filters[:] = filters
            logger.handlers[:] = handlers


@pytest.mark.parametrize("path", [
    "isolated/quality/%61.tif", "isolated/quality/../a", "isolated/quality/./a", "isolated/quality//a",
    "isolated/quality/a?t=b", "isolated/quality/a#ref", "isolated/quality/.", "isolated/quality/ ",
])
def test_noncanonical_source_path_is_not_eligible_for_direct_read(path):
    with pytest.raises(MailboxError, match="canonical"):
        canonical_source_key(f"s3://source/{path}", "source", "isolated/quality")


def test_private_ray_requests_disable_ambient_credentials_redirects_and_pin_incarnation():
    from cube_web.services.postprocess_ray_transport import pinned_postprocess_client

    calls = []

    class HTTPS:
        trust_env = True

        def request(self, method, url, **kwargs):
            calls.append((method, url, kwargs))
            if url.endswith("/api/version"):
                return SimpleNamespace(status_code=200, json=lambda: {
                    "session_name": self.session, "ray_version": "2.55.0",
                })
            return SimpleNamespace(status_code=307, json=lambda: {"location": "https://wrong.example.test/"})

        session = "session_2026-12-19_03-01-02_295223_1"

    http = HTTPS()
    client, target = pinned_postprocess_client(
        "https://ray.example.test", expected_session=http.session,
        incarnation_id="a" * 64, bearer_token="a" * 24, http=http,
    )
    assert http.trust_env is False and target != "https://ray.example.test"
    with pytest.raises(RuntimeError, match="not confirmed"):
        client.submit_job(submission_id="myjob", runtime_env={"env_vars": {"CUBE_POSTPROCESS_INPUT_URL": "test"}})
    assert [method for method, *_ in calls] == ["GET", "POST", "GET"]
    assert all(kw["allow_redirects"] is False and kw["verify"] is True for _, _, kw in calls)
    assert all(url.startswith("https://ray.example.test/") for _, url, _ in calls)
    calls.clear()
    http.session = "session_replaced"
    with pytest.raises(RuntimeError, match="session changed"):
        client.submit_job(submission_id="myjob", runtime_env={})
    assert [method for method, *_ in calls] == ["GET"]


@pytest.mark.parametrize("session", [
    "session_bad.name", "session_bad/name", "session_bad name", "session_bad:name",
    "other_2026-12-19_03-01-02_295223_1", "session_..",
])
def test_private_ray_transport_rejects_invalid_session_ids(session):
    from cube_web.services.postprocess_ray_transport import pinned_postprocess_client

    with pytest.raises(ValueError, match="session name|canonical|pinned"):
        pinned_postprocess_client("https://ray.example.test", expected_session=session,
                                  incarnation_id="a" * 64, bearer_token="a" * 24)
