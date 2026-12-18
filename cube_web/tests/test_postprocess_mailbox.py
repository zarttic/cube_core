import hashlib
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from cube_web.jobs import postprocess_readonly_job as worker
from cube_web.services import postprocess_launcher as launcher
from cube_web.services.postprocess_mailbox import (
    MailboxCapabilities,
    MailboxError,
    PostprocessManifest,
    result_bytes,
    verify_result,
)
from cube_web.services.postprocess_manifests import raster_manifest, readability_manifest

HOST = "worker-objects.example.test"
JOB = "postprocess-example"
IDENTITY = "1" * 64
ADDRESS = "http://127.0.0.1:8265"


def capabilities():
    return MailboxCapabilities(HOST, f"https://{HOST}/private/input?sig=i", f"https://{HOST}/private/output?sig=o")


def quality():
    return readability_manifest(
        identity=IDENTITY, run_id="q1", dataset_id="ds", output_version="v1", rule_version="1.0.0",
        data_type="optical", ordinal=2, scoped_rows=[{
            "source_asset_id": "a", "dataset_id": "ds", "output_version": "v1", "cog_uri": "s3://cube/input.tif",
            "source_format": "cog", "checksum": "a" * 64, "private_note": "must stay out",
        }],
    )


@pytest.mark.parametrize("result_capability", [
    "http://worker-objects.example.test/private/output?sig=o",
    "https://evil.example.test/private/output?sig=o",
    "https://user:password@worker-objects.example.test/private/output?sig=o",
    "https://worker-objects.example.test/private/input?sig=write",
    "https://worker-objects.example.test/private/output?sig=o#secret",
    "https://worker-objects.example.test/private/%69nput?sig=write",
    "https://worker-objects.example.test/private//output?sig=write",
])
def test_capabilities_must_be_separate_on_the_exact_https_endpoint(result_capability):
    with pytest.raises(MailboxError):
        MailboxCapabilities(HOST, f"https://{HOST}/private/input?sig=i", result_capability)


def test_readability_direct_worker_echoes_exact_manifest_and_strips_unneeded_fields(monkeypatch):
    for field in ("ENDPOINT", "ACCESS_KEY", "SECRET_KEY", "BUCKET"):
        monkeypatch.setenv(f"CUBE_POSTPROCESS_SOURCE_MINIO_{field}", "cube" if field == "BUCKET" else "fixture")
    manifest = quality()
    assert b"private_note" not in manifest.to_bytes()
    monkeypatch.setattr(worker, "QualityObjectReader",
                        lambda **kw: SimpleNamespace(inspect=lambda *_a, **_k: None))
    saved = []
    mailbox = SimpleNamespace(read_input=manifest.to_bytes, write_result=saved.append)
    worker.run(mailbox, kind="quality", identity=IDENTITY, submission_id=JOB, digest=manifest.sha256())
    assert len(saved) == 1
    assert verify_result(saved[0], manifest=manifest, submission_id=JOB, confirmed_ray_status="SUCCEEDED") == {
        "run_id": "q1", "dataset_id": "ds", "ordinal": 2, "rule_version": "1.0.0", "findings": [],
    }
    with pytest.raises(MailboxError, match="verified Ray Job"):
        verify_result(saved[0], manifest=manifest, submission_id=JOB, confirmed_ray_status="STOPPED")
    with pytest.raises(MailboxError, match="reserved input or Job"):
        verify_result(saved[0], manifest=manifest, submission_id="another-job", confirmed_ray_status="SUCCEEDED")
    with pytest.raises(MailboxError, match="reserved digest"):
        worker.run(mailbox, kind="quality", identity=IDENTITY, submission_id=JOB, digest="a" * 64)


def test_raster_direct_worker_prepares_geometry_without_a_ray_child_or_sql_call():
    row = {"dataset_id": "output", "output_version": "v1", "source_asset_id": "a", "band_code": "B1",
           "grid_type": "geohash", "grid_level": 3, "space_code": "cell", "time_bucket": "20260101",
           "st_code": "cell-20260101", "cog_uri": "s3://cube/source.tif",
           "value_ref_uri": "s3://cube/source.tif#window=0,0,5,5", "cell_bbox": [0, 0, 1, 1],
           "cell_geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]}}
    manifest = raster_manifest({
        "dataset": {"dataset_id": "target", "data_type": "optical"},
        "output": {"dataset_id": "output", "output_version": "v1", "status": "completed", "partition_method": "logical"},
        "scene_assets": [{"asset_id": "a", "scene_id": "s", "acquisition_time": datetime(2026, 1, 1, tzinfo=UTC)}],
        "indexes": [row],
    }, identity=IDENTITY, dataset_id="target", output_dataset_id="output", output_version="v1",
       job_id="i1", scene_ids=("s",), entity=False)
    parsed = PostprocessManifest.verify(manifest.to_bytes(), expected_sha256=manifest.sha256(),
                                       kind="ingest", identity=IDENTITY)
    output = worker.compute(parsed)
    assert output["output_dataset_id"] == "output" and output["job_id"] == "i1"
    assert len(output["rows"]["raw"]) == len(output["rows"]["cube"]) == 1
    assert output["rows"]["raw"][0]["acq_time"] == "2026-01-01T00:00:00+00:00"
    from cube_web.services.postprocess_results import decode_postprocess_result
    assert decode_postprocess_result(parsed, output).dataset_id == "target"
    output["rows"]["cube"][0]["cube_version"] = "wrong"
    with pytest.raises(MailboxError, match="exact grid key"):
        decode_postprocess_result(parsed, output)
    output["rows"]["cube"][0]["cube_version"] = "v1"
    output["rows"]["cube"][0]["space_code"] = "unassigned-grid"
    with pytest.raises(MailboxError, match="exact grid key"):
        decode_postprocess_result(parsed, output)
    output["rows"]["cube"][0]["space_code"] = "cell"
    output["rows"]["raw"][0]["raw_cog_uri"] = "s3://cube/unassigned.tif"
    with pytest.raises(MailboxError, match="input scope"):
        decode_postprocess_result(parsed, output)


def test_launcher_requests_real_cpu_and_slot_with_no_db_settings(monkeypatch):
    manifest = quality()
    options = []
    monkeypatch.setattr(launcher, "_job_client", lambda address: SimpleNamespace(
        submit_job=lambda **kwargs: options.append((address, kwargs)) or JOB))
    lease = SimpleNamespace(
        submission_id=JOB, target_fingerprint=hashlib.sha256(ADDRESS.encode()).hexdigest(),
        slot_grant=1, slot_resource="readonly_worker", job_metadata=lambda: {
            "cube_job_kind": "quality", "cube_postprocess_identity": IDENTITY,
            "cube_dispatch_slot_grant": "1", "cube_dispatch_slot_resource": "readonly_worker",
            "cube_postprocess_manifest_sha256": manifest.sha256(),
        },
    )
    assert launcher.submit_direct_postprocess(lease, address=ADDRESS, manifest=manifest, mailbox=capabilities()) == JOB
    _, captured = options[0]
    assert captured["entrypoint_num_cpus"] == 1
    assert captured["entrypoint_resources"] == {"readonly_worker": 1}
    assert "CUBE_WEB_POSTGRES_DSN" not in captured["runtime_env"]["env_vars"]
    lease.slot_grant = 2
    with pytest.raises(MailboxError, match="one-slot permit"):
        launcher.submit_direct_postprocess(lease, address=ADDRESS, manifest=manifest, mailbox=capabilities())
    assert len(options) == 1


def test_coordinator_does_not_fetch_mailbox_on_ambiguous_or_nonterminal_job(monkeypatch):
    from cube_web.services import postprocess_mailbox as module

    manifest = quality()
    cap = capabilities()
    saved = result_bytes(manifest=manifest, submission_id=JOB, result={
        "run_id": "q1", "dataset_id": "ds", "ordinal": 2, "rule_version": "1.0.0", "findings": [],
    })
    calls = []

    class Store:
        def __init__(self, actual):
            assert actual == cap

        def read_result_for_coordinator(self, url):
            calls.append(url)
            return saved

    monkeypatch.setattr(module, "HttpsMailbox", Store)
    lease = SimpleNamespace(submission_id=JOB, slot_grant=1, job_metadata=lambda: {
        "cube_job_kind": "quality", "cube_postprocess_identity": IDENTITY,
        "cube_postprocess_manifest_sha256": manifest.sha256(),
    })
    url = f"https://{HOST}/private/output?sig=get"
    for returned in ("RUNNING", "STOPPED"):
        with pytest.raises(MailboxError, match="Ray Job success"):
            launcher.collect_direct_postprocess(
                lease, receipt=SimpleNamespace(status=lambda _lease: returned),
                manifest=manifest, mailbox=cap, signed_get_url=url,
            )
    assert calls == []
    result = launcher.collect_direct_postprocess(
        lease, receipt=SimpleNamespace(status=lambda given: "SUCCEEDED" if given is lease else "FAILED"),
        manifest=manifest, mailbox=cap, signed_get_url=url,
    )
    assert result == [] and calls == [url]


def test_staging_writes_only_immutable_input_and_keeps_coordinator_get_private():
    from cube_web.services.postprocess_mailbox import stage_mailbox

    calls = []
    manifest = quality()

    def sign(bucket, key, *, expires):
        assert bucket == "isolated-mailbox" and expires.total_seconds() == 900
        return f"https://{HOST}/{bucket}/{key}?private=read"

    def put(bucket, key, data, size, *, content_type):
        assert content_type == "application/json"
        calls.append((bucket, key, data.read(size)))

    client = SimpleNamespace(presigned_get_object=sign,
                             presigned_put_object=lambda *a, **kw: sign(*a, **kw).replace("read", "write"),
                             put_object=put)
    staged = stage_mailbox(client, host=HOST, bucket="isolated-mailbox", prefix="isolated/postprocess",
                           manifest=manifest, submission_id=JOB, capability_ttl_seconds=900)
    assert calls == [("isolated-mailbox", f"isolated/postprocess/{JOB}/{manifest.sha256()}/input.json",
                      manifest.to_bytes())]
    assert staged.coordinator_get not in staged.worker_caps.env().values()
    assert all("SECRET" not in key for key in staged.worker_caps.env())


def test_staging_refuses_invalid_signed_target_before_writing_any_object():
    from cube_web.services.postprocess_mailbox import stage_mailbox

    client = SimpleNamespace(
        presigned_get_object=lambda *_a, **_kw: "https://another.example.test/input?sig=secret",
        presigned_put_object=lambda *_a, **_kw: f"https://{HOST}/result?sig=secret",
        put_object=lambda *_a, **_kw: pytest.fail("unknown host must not stage input"),
    )
    with pytest.raises(MailboxError) as error:
        stage_mailbox(client, host=HOST, bucket="isolated-mailbox", prefix="isolated",
                      manifest=quality(), submission_id=JOB, capability_ttl_seconds=900)
    assert "sig=secret" not in str(error.value)

def test_quality_direct_worker_demands_explicit_reader_prerequisite(monkeypatch):
    monkeypatch.delenv("CUBE_POSTPROCESS_SOURCE_MINIO_ENDPOINT", raising=False)
    manifest = quality()
    with pytest.raises(MailboxError, match="explicit isolated read-only"):
        worker.compute(manifest)
