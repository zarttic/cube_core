"""Authenticate signed test-only JWTs in ASGI and use an isolated PostgreSQL."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_deferred_scene_admission import Harness, _seed_target
from test_partition_dispatch_store import _FakeRayJobs
from test_partition_dispatch_store import attempts as attempts

from cube_web.routes.auth import require_auth_for_api
from cube_web.services.partition_dispatcher import PartitionDispatcher
from cube_web.services.partition_job_store import PostgresPartitionJobStore
from cube_web.services.partition_microbatch import (
    MicrobatchProfile,
    _normalized_wgs84_coverage,
    propose_microbatch,
)

ISSUER = "https://isolated-auth.invalid"
AUDIENCE = "isolated-cubecore"
SECRET = "fixture-only-do-not-use-in-deployment"
TENANT = "fixture-tenant"
PROFILE = MicrobatchProfile("fixture", "fixture-v1", ISSUER, AUDIENCE, TENANT)


def _signed(*, secret=SECRET, **changes):
    claims = {
        "username": "analyst-a",
        "sub": "stable-a",
        "iss": ISSUER,
        "aud": AUDIENCE,
        "role": "ADMIN",
        "tenant_id": TENANT,
        "authorization_version": "fixture-acl-v1",
        "exp": int(time.time()) + 120,
        **changes,
    }

    def base(value):
        return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=")

    signing = base({"alg": "HS256"}) + b"." + base(claims)
    signature = base64.urlsafe_b64encode(hmac.new(secret.encode(), signing, hashlib.sha256).digest()).rstrip(b"=")
    return {"Authorization": f"Bearer {(signing + b'.' + signature).decode()}"}


def _auth_web(h, monkeypatch):
    for key, value in {
        "CUBE_WEB_AUTH_REQUIRED": "1", "CUBE_WEB_AUTH_JWT_SECRET_KEY": SECRET,
        "CUBE_WEB_AUTH_JWT_ALGORITHM": "HS256", "CUBE_WEB_DISPATCH_ADMISSION_LIMIT": "20",
        "CUBE_WEB_MICROBATCH_CAPTURE": "1", "CUBE_WEB_MICROBATCH_ISSUER": ISSUER,
        "CUBE_WEB_MICROBATCH_AUDIENCE": AUDIENCE, "CUBE_WEB_MICROBATCH_SOURCE_BUCKET": "fixture",
        "CUBE_WEB_MICROBATCH_EXECUTION_EPOCH": "fixture-v1", "CUBE_WEB_MICROBATCH_TENANT": TENANT,
    }.items():
        monkeypatch.setenv(key, value)
    web, _ = h.web()
    web.app.user_middleware.clear()  # replace the general test Actor shim with actual signed JWT middleware
    web.app.middleware("http")(require_auth_for_api)
    return web


def _target(attempts, name, *, worker=1, level=4):
    request = _seed_target(attempts, name)
    uri = f"s3://fixture/{name}.tif"
    checksum = hashlib.sha256(name.encode()).hexdigest()
    with attempts._connect() as conn:
        conn.execute("UPDATE scene_assets SET cog_uri = %s, checksum = %s WHERE asset_id = %s",
                     (uri, checksum, f"asset-{name}"))
    request["worker_container_limit"] = worker
    request["datasets"][0]["partition"]["requested_grid_level"] = level
    return request


def _submit(web, request, headers=None):
    response = web.post("/v1/partition/runs", json=request, headers=headers or _signed())
    assert response.status_code == 202, response.text
    return response.json()["task_id"]


def _relation_exists(conn, name: str) -> bool:
    return bool(conn.execute(
        "SELECT count(*) FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = current_schema() AND c.relname = %s",
        (name,),
    ).fetchone()[0])


def _eligible(attempts):
    with attempts._connect() as conn:
        if not _relation_exists(conn, "partition_dispatch_microbatch_eligibility"):
            return []
        return conn.execute(
            "SELECT task_id,owner,authority FROM partition_dispatch_microbatch_eligibility ORDER BY task_id",
        ).fetchall()


def test_same_signed_subject_catalog_and_contract_form_stable_plan_not_dispatch(attempts, monkeypatch):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        b = _submit(web, _target(attempts, "second"))
    rows = _eligible(attempts)
    assert len(rows) == 2 and {item[1] for item in rows} == {"analyst-a"}
    assert len({item[2] for item in rows}) == 1
    assert rows[0][2] not in ("stable-a", "fixture-acl-v1")

    def propose(ids):
        return propose_microbatch(PostgresPartitionJobStore(attempts.dsn), ids, profile=PROFILE, max_cost=80)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, restarted = pool.map(propose, [(a, b), (b, a)])
    assert first == restarted and first.task_ids == (a, b) and first.total_cost == 80
    assert first.submission_id.startswith("partition-microbatch-")
    assert first.submission_id not in (a, b)
    with attempts._connect() as conn:
        assert conn.execute("SELECT count(*) FROM partition_dispatch_microbatch_plans").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM partition_dispatch_queue WHERE reserved_at IS NOT NULL").fetchone() == (0,)
    assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=79) is None

    # The current dispatcher has no callable feature that consumes a plan.
    ray = _FakeRayJobs()
    dispatcher = PartitionDispatcher(attempts, ray, max_active=2, lease_seconds=90, recheck_seconds=30)
    assert dispatcher.step().task_id == a
    assert dispatcher.step().task_id == b
    assert ray.submissions == [a, b] and first.submission_id not in ray.remote
    assert propose((a, b)) is None


@pytest.mark.parametrize(
    "claim_changes",
    [
        {"sub": "stable-b"}, {"authorization_version": "fixture-acl-v2"},
        {"authorization_version": None}, {"aud": "wrong"}, {"iss": "https://wrong.invalid"},
        {"username": None}, {"aud": [AUDIENCE, "other"]}, {"tenant_id": "same-issuer-other-tenant"}, {"tenant_id": None}, {"nbf": 4102444800}, {"nbf": "bad"},
    ],
)
def test_different_or_unattested_authority_never_groups(attempts, monkeypatch, claim_changes):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        b = _submit(web, _target(attempts, "second"), _signed(**claim_changes))
    assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=100) is None
    assert attempts.get_attempt(b)["status"] == "queued"


def test_default_admission_and_unsigned_or_injected_identity_do_not_capture(attempts, monkeypatch):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        payload = _target(attempts, "signed")
        assert web.post("/v1/partition/runs", json=payload, headers=_signed(secret="wrong")).status_code == 401
        spoofed = {**payload, "sub": "spoofed", "authorization_version": "spoofed"}
        assert web.post("/v1/partition/runs", json=spoofed, headers=_signed()).status_code == 422
        monkeypatch.delenv("CUBE_WEB_MICROBATCH_CAPTURE")
        admitted = _submit(web, payload)
    assert _eligible(attempts) == []
    with attempts._connect() as conn:
        assert not _relation_exists(conn, "partition_dispatch_microbatch_plans")
    assert attempts.get_attempt(admitted)["status"] == "queued"


def test_different_catalog_visibility_or_execution_contract_never_groups(attempts, monkeypatch):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        b = _submit(web, _target(attempts, "second", worker=2))
        third = _target(attempts, "third")
        with attempts._connect() as conn:
            conn.execute("INSERT INTO dataset_role_restrictions (dataset_id,role,created_by) VALUES ('third','NORMAL','fixture')")
        c = _submit(web, third)
        d = _submit(web, _target(attempts, "fourth", level=9))
    assert len(_eligible(attempts)) == 3  # too many cells: singleton
    for peer in (b, c, d):
        assert propose_microbatch(attempts, (a, peer), profile=PROFILE, max_cost=100) is None


@pytest.mark.parametrize(
    "edit",
    [
        "UPDATE scene_assets SET cog_uri = 's3://fixture/changed.tif' WHERE asset_id = 'asset-second'",
        "UPDATE scene_assets SET checksum = repeat('0',64) WHERE asset_id = 'asset-second'",
        "UPDATE scene_bands SET display_order = 12 WHERE asset_id = 'asset-second'",
        "INSERT INTO dataset_role_restrictions (dataset_id,role,created_by) VALUES ('second','NORMAL','fixture')",
        "UPDATE partition_dispatch_microbatch_eligibility SET expires_at = clock_timestamp() - interval '1 second' "
        "WHERE dataset_id = 'second'",
    ],
)
def test_revalidate_scope_source_and_expiry_before_replaying_proposal(attempts, monkeypatch, edit):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        b = _submit(web, _target(attempts, "second"))
    original = propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=100)
    assert original is not None
    with attempts._connect() as conn:
        conn.execute(edit)
    assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=100) is None
    assert attempts.get_attempt(b)["status"] == "queued"


def test_cancelled_member_cannot_be_planned_does_not_cancel_peer(attempts, monkeypatch):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        b = _submit(web, _target(attempts, "second"))
        assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=80) is not None
        response = web.post(f"/v1/partition/tasks/{a}/cancel", headers=_signed())
        assert response.status_code == 200 and response.json()["status"] == "cancelled"
    assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=80) is None
    assert attempts.get_attempt(b)["status"] == "queued"



def test_changed_execution_epoch_cannot_consume_prior_attestation(attempts, monkeypatch):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        b = _submit(web, _target(attempts, "second"))
    assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=100)
    updated = MicrobatchProfile("fixture", "fixture-v2", ISSUER, AUDIENCE, TENANT)
    assert propose_microbatch(attempts, (a, b), profile=updated, max_cost=100) is None


GF1_UTM_CRS = "EPSG:32649"
GF1_UTM_BOUNDS = (600000.0, 3690232.0, 709808.0, 3800040.0)
GF1_WGS84_BOUNDS = (112.0746793656048, 33.330827616846975, 113.28030961702235, 34.33683708661102)
GF1_FIRST_BBOX = (110.99977768505015, 35.148822716730535, 112.22025106763134, 36.14489841312975)
GF1_SECOND_BBOX = (113.194729348988, 35.107143691307954, 114.44050744601586, 36.12428425495987)


def test_projected_utm_coverage_is_normalized_without_rewriting_source():
    assert _normalized_wgs84_coverage(GF1_UTM_CRS, GF1_UTM_BOUNDS) == pytest.approx(
        GF1_WGS84_BOUNDS, abs=1e-9,
    )
    assert _normalized_wgs84_coverage(GF1_UTM_CRS, GF1_WGS84_BOUNDS) == GF1_WGS84_BOUNDS
    assert _normalized_wgs84_coverage("CRS:84", GF1_WGS84_BOUNDS) == GF1_WGS84_BOUNDS
    assert _normalized_wgs84_coverage(GF1_UTM_CRS, (600000.0, 3690232.0, 600000.0, 3800040.0)) is None
    assert _normalized_wgs84_coverage(GF1_UTM_CRS, (5000000.0, 3690232.0, 5000000.0, 3800040.0)) is None
    assert _normalized_wgs84_coverage("not-a-crs", GF1_WGS84_BOUNDS) is None
    assert _normalized_wgs84_coverage("EPSG:4326", (100.0, 20.0, 101.0, 21.0)) == (100.0, 20.0, 101.0, 21.0)


def test_projected_utm_sources_preserve_native_crs_and_group_with_normalized_coverage(attempts, monkeypatch):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        first = _target(attempts, "first")
        second = _target(attempts, "second")
        with attempts._connect() as conn:
            for name, bbox in (("first", GF1_FIRST_BBOX), ("second", GF1_SECOND_BBOX)):
                conn.execute(
                    "UPDATE scene_assets SET crs = %s, bbox = %s::jsonb WHERE asset_id = %s",
                    (GF1_UTM_CRS, json.dumps(list(bbox)), f"asset-{name}"),
                )
        a = _submit(web, first)
        b = _submit(web, second)
    assert len(_eligible(attempts)) == 2
    with attempts._connect() as conn:
        stored = conn.execute(
            "SELECT payload->'datasets'->0->'assets'->0->>'crs', "
            "payload->'datasets'->0->'assets'->0->'bbox' "
            "FROM partition_job_attempts WHERE task_id = %s",
            (a,),
        ).fetchone()
    assert stored == (GF1_UTM_CRS, list(GF1_FIRST_BBOX))
    plan = propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=96)
    assert plan is not None and plan.task_ids == (a, b) and plan.total_cost == 96


@pytest.mark.parametrize("uri", ["s3://fixture/first.tif", "s3://fixture/%66irst.tif", "s3://fixture//first.tif"])
def test_different_targets_sharing_same_object_uri_never_group(attempts, monkeypatch, uri):
    fixture = Harness(attempts, monkeypatch)
    with _auth_web(fixture, monkeypatch) as web:
        a = _submit(web, _target(attempts, "first"))
        other = _target(attempts, "second")
        with attempts._connect() as conn:
            conn.execute(
                "UPDATE scene_assets SET cog_uri = %s WHERE asset_id = 'asset-second'", (uri,)
            )
        b = _submit(web, other)
    assert len(_eligible(attempts)) == (2 if uri == "s3://fixture/first.tif" else 1)
    assert propose_microbatch(attempts, (a, b), profile=PROFILE, max_cost=100) is None
