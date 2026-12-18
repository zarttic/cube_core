"""Explicit Ray worker entrypoint for an already reserved logical group."""
from __future__ import annotations

import argparse
import os
import re
from typing import Protocol

from cube_split.logging_config import configure_logging, logging_context, ray_logging_level

from cube_web.jobs.partition_batch_job import _execute_task
from cube_web.services.microbatch_group_runner import GroupDriverBlocked, GroupMemberExecution, run_group_members
from cube_web.services.microbatch_group_store import MicrobatchGroupStore
from cube_web.services.partition_job_store import PostgresPartitionJobStore, get_partition_job_store


class VerifiedVersion(Protocol):
    version_id: str
    realm: str
    uri: str
    checksum: str


class VersionVerifier(Protocol):
    def verify(self, uri: str, checksum: str, *, version_id: str) -> VerifiedVersion | None: ...


def execute_persisted_group(
    store: PostgresPartitionJobStore,
    *,
    group_id: str,
    submission_id: str,
    target_fingerprint: str,
    manifest_fingerprint: str,
    immutable_sources: VersionVerifier,
) -> tuple[str, ...]:
    groups = MicrobatchGroupStore(store)
    manifest = groups.driver_manifest(
        group_id=group_id, submission_id=submission_id, ray_target_fingerprint=target_fingerprint,
        manifest_fingerprint=manifest_fingerprint,
    )
    if manifest is None:
        raise GroupDriverBlocked("no matching issued group Driver manifest")

    def verify(member: GroupMemberExecution) -> bool:
        observed = immutable_sources.verify(
            member.source_uri, member.source_checksum, version_id=member.source_version,
        )
        return observed is not None and (
            observed.realm, observed.uri, observed.checksum, observed.version_id,
        ) == (member.source_realm, member.source_uri, member.source_checksum, member.source_version)

    return run_group_members(
        groups, manifest, verify_member_input=verify,
        execute_member=lambda member: _execute_task(member.task_id, group_member=member, bound_store=store),
    )


def build_source_verifier() -> VersionVerifier:
    # Lazy import: singleton drivers do not require the stricter MinIO config.
    from cube_web.services.microbatch_immutable_source import MinioImmutableSources

    return MinioImmutableSources.from_env()


def verify_driver_target(expected: str) -> None:
    from cube_web.services.microbatch_ray_transport import configured_group_ray_transport

    transport = configured_group_ray_transport()
    if transport.target_fingerprint != expected:
        raise GroupDriverBlocked("configured Ray target does not match the group launch identity")
    transport.check_session()


def verify_local_ray_session(expected_session: str) -> None:
    """Before any member runs, verify the actual connected Ray 2.55 worker session."""
    import ray

    if not expected_session or not re.fullmatch(r"2\.55\.\d+", ray.__version__):
        raise GroupDriverBlocked("the group Driver requires its pinned Ray 2.55 session")
    initialized_here = not ray.is_initialized()
    try:
        if initialized_here:
            # Ray's API prefers the ambient RAY_ADDRESS even over address=auto;
            # constrain this Driver to the local head bootstrap information.
            os.environ["RAY_ADDRESS"] = "auto"
            ray.init(address="auto", include_dashboard=False, logging_level=ray_logging_level())
        from ray._private import worker

        if getattr(worker.global_worker.node, "session_name", None) != expected_session:
            raise GroupDriverBlocked("actual connected Ray worker session does not match the pinned group session")
    except Exception as exc:
        if initialized_here and ray.is_initialized():
            ray.shutdown()  # Disconnect this group Driver; does not stop its external cluster.
        if isinstance(exc, GroupDriverBlocked):
            raise
        raise GroupDriverBlocked("could not verify the local Ray worker session") from None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--submission-id", required=True)
    parser.add_argument("--manifest-fingerprint", required=True)
    args = parser.parse_args(argv)
    if os.environ.get("CUBE_WEB_MICROBATCH_RUNNER") != "1":
        parser.error("logical microbatch Driver must be explicitly enabled by its Ray launcher")
    target = os.environ.get("CUBE_GROUP_RAY_TARGET_FINGERPRINT", "")
    if len(target) != 64 or not os.environ.get("CUBE_WEB_POSTGRES_DSN") or os.environ.get("CUBE_WEB_RAY_ADDRESS") != "auto":
        parser.error("protected Ray target, local Ray address and database settings are required")
    configure_logging(service="cube-web-ray-microbatch-driver")
    verify_driver_target(target)
    verify_local_ray_session(os.environ.get("CUBE_GROUP_RAY_EXPECTED_SESSION", ""))
    store = get_partition_job_store()
    if not isinstance(store, PostgresPartitionJobStore):
        raise GroupDriverBlocked("group Driver requires the durable PostgreSQL attempt store")
    with logging_context(task_id=args.group_id, component="ray-microbatch-driver"):
        execute_persisted_group(
            store, group_id=args.group_id, submission_id=args.submission_id, target_fingerprint=target,
            manifest_fingerprint=args.manifest_fingerprint, immutable_sources=build_source_verifier(),
        )


if __name__ == "__main__":  # pragma: no cover - requires explicit isolated launcher config.
    main()
