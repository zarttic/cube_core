"""Direct one-slot Ray Job. No nested tasks, DB access, or publication."""

from __future__ import annotations

import os
import sys
from dataclasses import asdict
from typing import Any

from cube_split.ingest.ray_ingest_prepare import _prepare_worker, build_raster_preparation

from cube_web.jobs.postprocess_source_identity import SourceIdentity, assert_no_inherited_write_credentials
from cube_web.services.postprocess_log_safety import protect_postprocess_sdk_logs
from cube_web.services.postprocess_mailbox import (
    HttpsMailbox,
    MailboxCapabilities,
    MailboxError,
    PostprocessManifest,
    result_bytes,
)
from cube_web.services.ray_quality_compute import ReadabilityShard, _portable_asset_rows, _readability_on_worker


def _text(value: Any) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 192:
        raise MailboxError("invalid scoped work field")
    return value


def compute(manifest: PostprocessManifest) -> dict[str, Any]:
    """Execute only identified read-side rules and raster calculation."""
    work = manifest.work
    if manifest.kind == "quality":
        identity = SourceIdentity.from_worker_env()
        if set(work) != {"run_id", "dataset_id", "rule_version", "data_type", "ordinal", "rows"}:
            raise MailboxError("malformed quality work")
        ordinal = work["ordinal"]
        source = work["rows"]
        dataset_id = _text(work["dataset_id"])
        if (type(ordinal) is not int or not 0 <= ordinal < 256
                or not isinstance(source, list) or not 1 <= len(source) <= 64
                or any(not isinstance(row, dict) or row.get("dataset_id") != dataset_id
                       or row.get("output_version") != manifest.output_version for row in source)):
            raise MailboxError("quality Worker's rows do not match its assigned dataset/version")
        portable = _portable_asset_rows(source)
        for row in portable:
            for field in ("cog_uri", "source_uri"):
                if row.get(field):
                    identity.object_key(row[field])
        payload = ReadabilityShard(
            _text(work["run_id"]), dataset_id, manifest.output_version, _text(work["rule_version"]),
            ordinal, _text(work["data_type"]), tuple(portable),
        )
        reader = identity.open_reader()
        _, findings = _readability_on_worker(payload, object_reader=reader)
        if reader.transport_failed:
            raise MailboxError("isolated source storage access failed; no quality findings were published")
        return {"run_id": payload.run_id, "dataset_id": dataset_id, "ordinal": ordinal,
                "rule_version": payload.rule_version, "findings": [asdict(finding) for finding in findings]}
    if set(work) != {"dataset_id", "output_dataset_id", "job_id", "scene_ids", "entity", "snapshot"}:
        raise MailboxError("malformed raster preparation work")
    if type(work["entity"]) is not bool or not isinstance(work["scene_ids"], list) or not isinstance(work["snapshot"], dict):
        raise MailboxError("raster Worker input must carry exact scenes and an immutable snapshot")
    preparation = build_raster_preparation(
        work["snapshot"], dataset_id=_text(work["dataset_id"]), output_dataset_id=_text(work["output_dataset_id"]),
        output_version=manifest.output_version, job_id=_text(work["job_id"]),
        scene_ids=tuple(_text(scene) for scene in work["scene_ids"]), entity=work["entity"],
    )
    dataset, output_dataset, _, job, rows = _prepare_worker(preparation)
    return {"dataset_id": dataset, "output_dataset_id": output_dataset, "job_id": job, "rows": asdict(rows)}


def run(mailbox, *, kind: str, identity: str, submission_id: str, digest: str) -> None:
    manifest = PostprocessManifest.verify(mailbox.read_input(), expected_sha256=digest, kind=kind, identity=identity)
    result = compute(manifest)
    mailbox.write_result(result_bytes(manifest=manifest, submission_id=submission_id, result=result))


def main() -> int:
    try:
        protect_postprocess_sdk_logs()
        assert_no_inherited_write_credentials()
        caps = MailboxCapabilities(
            os.environ["CUBE_POSTPROCESS_MAILBOX_HOST"], os.environ["CUBE_POSTPROCESS_INPUT_URL"],
            os.environ["CUBE_POSTPROCESS_RESULT_URL"],
        )
        run(HttpsMailbox(caps), kind=os.environ["CUBE_POSTPROCESS_KIND"],
            identity=os.environ["CUBE_POSTPROCESS_IDENTITY"], submission_id=os.environ["CUBE_POSTPROCESS_SUBMISSION_ID"],
            digest=os.environ["CUBE_POSTPROCESS_MANIFEST_SHA256"])
    except Exception as exc:
        # Signed URLs/URIs and result contents are not allowed in Job logs.
        print(f"Postprocessing Worker failed ({type(exc).__name__})", file=sys.stderr)
        return 1
    print("Read-only computation result written")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
