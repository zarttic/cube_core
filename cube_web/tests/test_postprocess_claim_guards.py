"""Exact domain claim and receipt checks against the real isolated schemas."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from uuid import uuid4

import pytest
from test_partition_dispatch_store import _batch, _enqueue
from test_partition_dispatch_store import attempts as attempts
from test_postprocess_dispatch import MANIFEST, POLICY, TARGET, _receipt

from cube_web.services.postprocess_claim_guards import ingest_raster_claim, quality_readability_claim
from cube_web.services.postprocess_dispatch_store import PostprocessDispatchStore, PostprocessDomainClaim
from cube_web.services.quality_repository import QualityLease
from cube_web.services.scene_domain_schema import schema_statements


def _quality_fixture(attempts, *, status="running"):
    _batch(attempts, 1)
    _enqueue(attempts, 1)
    run_id = uuid4()
    with attempts._connect() as conn:
        conn.execute(
            """
            INSERT INTO partition_datasets (dataset_id,batch_id,dataset_code,dataset_title,data_type,grid_type,
                requested_grid_level,requested_grid_level_name,partition_method,cover_mode,partition_status,partition_completed_at)
            VALUES ('partition','batch-1','partition-code','partition test','optical','isea4h',2,'2','logical','intersect','completed',now())
            """
        )
        conn.execute(
            """
            INSERT INTO partition_output_versions (dataset_id,output_version,task_id,grid_type,requested_grid_level,
                requested_grid_level_name,partition_method,status,object_prefix,completed_at)
            VALUES ('partition','v1','partition-test-1','isea4h',2,'2','logical','completed','s3://unused-test/v1',now())
            """
        )
        conn.execute(
            """
            INSERT INTO partition_quality_runs (quality_run_id,dataset_id,output_version,quality_sequence,trigger,
                requested_by,rule_set_version,rule_snapshot,status,attempt_count,claimed_by,claimed_at,result_complete)
            VALUES (%s,'partition','v1',1,'manual','alice','rules',
                '[{"code":"asset_readability","implementation_version":"v-test"}]'::jsonb,%s,1,'q-worker',now(),%s)
            """,
            (run_id, status, status != "running"),
        )
        conn.execute(
            """
            UPDATE partition_datasets SET current_output_version = 'v1', current_quality_run_id = %s, quality_status = %s
            WHERE dataset_id = 'partition'
            """,
            (run_id, status),
        )
    return QualityLease(run_id, "q-worker", 1)


def _quality_claim(quality_lease, **kwargs):
    return quality_readability_claim(quality_lease, **{
        "dataset_id": "partition", "output_version": "v1", "rule_version": "v-test", "data_type": "optical",
        "requested_by": "alice", **kwargs,
    })


def _reserve(store, claim):
    return store.reserve(
        claim.key, owner=claim.owner, target=TARGET, manifest_sha256=MANIFEST,
        desired_slots=1, max_active=8, lease_seconds=90, policy=POLICY, claim_is_current=claim,
    )


@pytest.mark.parametrize("wrong", [
    {"requested_by": "system"}, {"output_version": "older"}, {"rule_version": "old"}, {"data_type": "radar"},
])
def test_quality_rejects_wrong_principal_version_rule_or_data_type(attempts, wrong):
    quality_lease = _quality_fixture(attempts)
    store = PostprocessDispatchStore(attempts)
    assert not _reserve(store, _quality_claim(quality_lease, **wrong))
    assert _reserve(store, _quality_claim(quality_lease))


def test_quality_result_is_usable_only_during_the_same_current_run_and_claim(attempts):
    from psycopg.errors import LockNotAvailable

    quality_lease = _quality_fixture(attempts)
    claim = _quality_claim(quality_lease)
    store = PostprocessDispatchStore(attempts)
    lease = _reserve(store, claim)
    assert lease and store.start_submission(lease, claim_is_current=claim)
    with attempts._connect() as conn, conn.cursor() as cur:
        assert not store.accepts_successful_result(cur, lease, claim=claim)  # no terminal evidence yet
    assert store.settle(lease, _receipt(lease, "SUCCEEDED"))
    with attempts._connect() as conn, conn.cursor() as cur:
        assert store.accepts_successful_result(cur, lease, claim=claim)
        with pytest.raises(LockNotAvailable), attempts._connect() as racing:
            racing.execute("SET LOCAL lock_timeout = '50ms'")
            racing.execute("UPDATE partition_quality_runs SET attempt_count = 2 WHERE quality_run_id = %s", (quality_lease.quality_run_id,))
    with attempts._connect() as conn:
        conn.execute("UPDATE partition_quality_runs SET attempt_count=2, claimed_at=now() WHERE quality_run_id=%s",
                     (quality_lease.quality_run_id,))
    assert store.get_settlement(lease).status == "SUCCEEDED"  # receipt persists, but permission is not transferable
    with attempts._connect() as conn, conn.cursor() as cur:
        assert not store.accepts_successful_result(cur, lease, claim=claim)
        assert not store.accepts_successful_result(cur, replace(lease, manifest_sha256="a" * 64), claim=claim)
    next_claim = _quality_claim(replace(quality_lease, attempt_count=2))
    with pytest.raises(ValueError, match="identity and owner"):
        store.start_submission(lease, claim_is_current=next_claim)
    assert _reserve(store, next_claim)


def test_quality_lease_freshness_rechecked_at_submission(attempts):
    quality_lease = _quality_fixture(attempts)
    store = PostprocessDispatchStore(attempts)
    claim = _quality_claim(quality_lease)
    lease = _reserve(store, claim)
    with attempts._connect() as conn:
        conn.execute("UPDATE partition_quality_runs SET claimed_at=now()-interval '6 minutes'")
    assert not store.start_submission(lease, claim_is_current=claim)
    assert store.request_cancel(lease.key) and store.release_unsubmitted(lease)


def test_submission_rechecks_claim_after_a_wait_on_the_reservation_row(attempts):
    quality_lease = _quality_fixture(attempts)
    store = PostprocessDispatchStore(attempts)
    claim = _quality_claim(quality_lease)
    lease = _reserve(store, claim)
    entered = Event()
    checked = Event()

    def verify(cur):
        checked.set()
        return claim(cur)

    def start():
        entered.set()
        return store.start_submission(lease, claim_is_current=replace(claim, verify=verify))

    with ThreadPoolExecutor(max_workers=1) as actors:
        with attempts._connect() as lock_keeper:
            lock_keeper.execute("SELECT submission_id FROM postprocess_dispatch_reservation FOR UPDATE")
            result = actors.submit(start)
            assert entered.wait(timeout=3)
            assert not checked.wait(timeout=0.25)
            with attempts._connect() as conn:
                conn.execute("SET LOCAL lock_timeout = '200ms'")
                conn.execute("UPDATE partition_quality_runs SET claimed_at=now()-interval '6 minutes'")
        assert not result.result(timeout=3)
    assert checked.is_set()


def _ingest_fixture(attempts):
    quality = _quality_fixture(attempts, status="warn")
    with attempts._connect() as conn:
        for sql in schema_statements():
            conn.execute(sql)
        conn.execute(
            """
            INSERT INTO datasets (dataset_id,dataset_code,dataset_title,data_type) VALUES ('catalog','catalog-code','catalog test','optical');
            INSERT INTO scenes (scene_id,dataset_id,scene_key,identity_key,source_uri)
                VALUES ('s1','catalog','s1-key','s1-ident','s3://unused-test/s1');
            INSERT INTO partition_runs (partition_run_id,status) VALUES ('p1','completed');
            INSERT INTO ingest_runs (ingest_run_id,partition_run_id,dataset_id,status,requested_by)
                VALUES ('i1','p1','catalog','running','bob');
            INSERT INTO partition_data_unit_grid_status (dataset_id,scene_id,band_unit_id,grid_type,grid_level,
                partition_run_id,partition_status,quality_status,ingest_status,output_version)
                VALUES ('catalog','s1','b1','isea4h',2,'p1','completed','warn','running','v1');
            """
        )
        conn.execute(
            """
            INSERT INTO ingest_run_scenes (ingest_run_id,scene_id,partition_run_id,output_version,band_unit_ids,status,
                idempotency_key,provenance,attempt_count)
            VALUES ('i1','s1','p1','v1','["b1"]'::jsonb,'running','i1-s1',
                    jsonb_build_object('ingest_claim_token','test-claim','quality_run_id',%s::text),1)
            """,
            (quality.quality_run_id,),
        )
    return quality.quality_run_id


def _ingest_claim(*, requested_by="bob", claim_token="test-claim", band="b1", snapshot_band=None):
    return ingest_raster_claim(
        {
            "output": {"dataset_id": "partition", "output_version": "v1"},
            "dataset": {"dataset_id": "catalog"},
            "scene_assets": [{"asset_id": "asset1", "scene_id": "s1"}],
            "indexes": [{"source_asset_id": "asset1", "band_unit_id": snapshot_band or band}],
        },
        claimed_item={"ingest_run_id": "i1", "dataset_id": "catalog", "scene_id": "s1", "band_unit_ids": [band], "output_version": "v1"},
        claim_token=claim_token, requested_by=requested_by,
    )


def test_ingest_requires_warning_approval_real_owner_live_exact_band_and_claim(attempts):
    quality_run = _ingest_fixture(attempts)
    store = PostprocessDispatchStore(attempts)
    claim = _ingest_claim()
    assert not _reserve(store, claim)  # a warn without its exact approval is not eligible
    with attempts._connect() as conn:
        conn.execute(
            """
            INSERT INTO partition_quality_warn_approvals
              (approval_id,dataset_id,output_version,quality_run_id,rule_set_version,approved_by,approved_at,reason)
            VALUES (%s,'partition','v1',%s,'rules','approver',now(),'approved for test')
            """,
            (uuid4(), quality_run),
        )
    assert not _reserve(store, _ingest_claim(requested_by="alice"))
    assert not _reserve(store, _ingest_claim(claim_token="old-claim"))
    assert not _reserve(store, _ingest_claim(snapshot_band="other-band"))
    assert not _reserve(store, _ingest_claim(band="unclaimed-band"))
    lease = _reserve(store, claim)
    assert lease and store.start_submission(lease, claim_is_current=claim)
    assert store.settle(lease, _receipt(lease, "SUCCEEDED"))
    with attempts._connect() as conn, conn.cursor() as cur:
        assert store.accepts_successful_result(cur, lease, claim=claim)
    with attempts._connect() as conn:
        conn.execute("UPDATE partition_data_unit_grid_status SET quality_status='fail' WHERE band_unit_id='b1'")
    with attempts._connect() as conn, conn.cursor() as cur:
        assert not store.accepts_successful_result(cur, lease, claim=claim)


def test_guard_for_other_business_or_principal_cannot_authorize_submit(attempts):
    lease = _quality_fixture(attempts)
    claim = _quality_claim(lease)
    store = PostprocessDispatchStore(attempts)
    reservation = _reserve(store, claim)
    with pytest.raises(ValueError, match="identity and owner"):
        store.start_submission(reservation, claim_is_current=PostprocessDomainClaim(claim.key, "another-user", claim.verify))
