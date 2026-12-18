"""Prepare a direct Ray Job submission from a consumed postprocess permit."""

from __future__ import annotations

import hashlib
from typing import Any

from cube_web.services.postprocess_mailbox import MailboxCapabilities, MailboxError, PostprocessManifest, _require_id
from cube_web.services.postprocess_results import decode_postprocess_result
from cube_web.services.ray_job_submitter import _call_job_client, _job_client


def submit_direct_postprocess(
    lease: Any, *, address: str, manifest: PostprocessManifest, mailbox: MailboxCapabilities,
) -> str:
    """Bind exact permit identity, input digest, and real entrypoint resources.

    Invoke ONLY via PostprocessDispatcher.submit after starting the unique
    permit. The target image must already contain the same qualified Worker
    code; no source package or external credential/SQL settings are sent.
    """
    metadata = lease.job_metadata()
    digest = manifest.sha256()
    if (
        lease.target_fingerprint != hashlib.sha256(address.encode()).hexdigest()
        or type(lease.slot_grant) is not int or lease.slot_grant != 1
        or metadata.get("cube_dispatch_slot_grant") != "1"
        or metadata.get("cube_dispatch_slot_resource") != lease.slot_resource
        or not lease.slot_resource or lease.slot_resource in {"CPU", "GPU", "memory", "object_store_memory"}
        or metadata.get("cube_job_kind") != manifest.kind
        or metadata.get("cube_postprocess_identity") != manifest.business_identity
        or metadata.get("cube_postprocess_manifest_sha256") != digest
    ):
        raise MailboxError("direct launcher does not match its one-slot permit or input")
    _require_id(lease.submission_id)
    env_vars = {
        **mailbox.env(),
        "CUBE_POSTPROCESS_KIND": manifest.kind,
        "CUBE_POSTPROCESS_IDENTITY": manifest.business_identity,
        "CUBE_POSTPROCESS_SUBMISSION_ID": lease.submission_id,
        "CUBE_POSTPROCESS_MANIFEST_SHA256": digest,
    }

    def post():
        return _job_client(address).submit_job(
            entrypoint="python3.11 -m cube_web.jobs.postprocess_readonly_job",
            submission_id=lease.submission_id,
            entrypoint_num_cpus=1,
            entrypoint_resources={lease.slot_resource: 1},
            runtime_env={"env_vars": env_vars},
            metadata=metadata,
        )

    return str(_call_job_client("postprocess submit", lease.submission_id, post))


def collect_direct_postprocess(
    lease: Any, *, receipt: Any, manifest: PostprocessManifest, mailbox: MailboxCapabilities, signed_get_url: str,
) -> Any:
    """Only the coordinator reads a result capability after exact Job GET proof."""
    from cube_web.services.postprocess_mailbox import HttpsMailbox, verify_result

    metadata = lease.job_metadata()
    if (
        lease.slot_grant != 1 or metadata.get("cube_postprocess_manifest_sha256") != manifest.sha256()
        or metadata.get("cube_postprocess_identity") != manifest.business_identity
        or metadata.get("cube_job_kind") != manifest.kind
    ):
        raise MailboxError("direct result does not match the reserved one-slot input")
    status = receipt.status(lease)
    if status != "SUCCEEDED":
        raise MailboxError("cannot fetch results before exact Ray Job success")
    data = HttpsMailbox(mailbox).read_result_for_coordinator(signed_get_url)
    result = verify_result(data, manifest=manifest, submission_id=lease.submission_id, confirmed_ray_status=status)
    return decode_postprocess_result(manifest, result)
