"""Verify immutable logical references against a dedicated MinIO namespace.

Object Lock protects an existing version, not the current name. The approved
source deployment must separately enforce create-once keys and prohibit delete
markers for the entire useful life of the logical references.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from urllib3 import PoolManager, Timeout

from cube_web.services.partition_microbatch import MicrobatchProfile, configured_capture

_DIGEST = re.compile(r"[0-9a-f]{64}")
_SEGMENT = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_ENDPOINT = re.compile(r"[a-zA-Z0-9.-]+(?::[0-9]{1,5})?")
_VERSION = re.compile(r"[A-Za-z0-9_.-]{1,256}")


@dataclass(frozen=True)
class SourceVersion:
    """Observed exact current and retained version of one configured object."""

    realm: str
    uri: str
    checksum: str
    version_id: str

    def matches(self, *, profile: MicrobatchProfile, uri: str, checksum: str) -> bool:
        return (
            self.realm == profile.realm() and self.uri == uri and self.checksum == checksum
            and isinstance(self.version_id, str) and bool(_VERSION.fullmatch(self.version_id))
            and self.version_id.lower() != "null"
        )


@dataclass(frozen=True)
class ImmutableSourcePolicy:
    profile: MicrobatchProfile
    prefix: str
    verified_write_once_policy: str
    minimum_retention: timedelta = timedelta(days=7)

    def __post_init__(self) -> None:
        if (
            not isinstance(self.prefix, str)
            or not 1 <= len(self.prefix.split("/")) <= 8
            or any(p in {".", ".."} or not _SEGMENT.fullmatch(p) for p in self.prefix.split("/"))
            or not isinstance(self.verified_write_once_policy, str)
            or _DIGEST.fullmatch(self.verified_write_once_policy) is None
            or not timedelta(days=1) <= self.minimum_retention <= timedelta(days=3650)
        ):
            raise ValueError("microbatch requires a tested write-once prefix policy and retention")

    def key(self, uri: str, checksum: str) -> str | None:
        if not isinstance(checksum, str) or _DIGEST.fullmatch(checksum) is None:
            return None
        # No aliasing, traversal, encoded key, query overrides, or alternate
        # bucket. The COG ingestion identity is its full SHA-256, not the ETag.
        key = f"{self.prefix}/{checksum}.tif"
        return key if uri == f"s3://{self.profile.bucket}/{key}" else None


class MinioImmutableSources:
    def __init__(self, client: Any, policy: ImmutableSourcePolicy) -> None:
        self._client = client
        self.policy = policy

    @classmethod
    def from_env(cls) -> MinioImmutableSources:
        profile = configured_capture()
        if profile is None:
            raise ValueError("microbatch requires an explicit capture and source profile")
        from cube_split import runtime_config

        endpoint = os.environ.get("CUBE_GROUP_SOURCE_MINIO_ENDPOINT", "")
        reference_store = runtime_config.minio_settings()
        if not reference_store.secure or reference_store.endpoint.lower() != endpoint.lower():
            raise ValueError("group source evidence and logical reference readers must share the TLS MinIO namespace")
        return cls.connect(
            ImmutableSourcePolicy(
                profile, os.environ.get("CUBE_GROUP_SOURCE_PREFIX", ""),
                os.environ.get("CUBE_GROUP_SOURCE_POLICY_SHA256", ""),
            ),
            endpoint=endpoint,
            access_key=os.environ.get("CUBE_GROUP_SOURCE_MINIO_ACCESS_KEY", ""),
            secret_key=os.environ.get("CUBE_GROUP_SOURCE_MINIO_SECRET_KEY", ""),
            ca_bundle=os.environ.get("CUBE_GROUP_SOURCE_MINIO_CA_BUNDLE") or None,
        )

    @classmethod
    def connect(
        cls, policy: ImmutableSourcePolicy, *, endpoint: str, access_key: str, secret_key: str,
        ca_bundle: str | None = None,
    ) -> MinioImmutableSources:
        from minio import Minio

        if (
            not all((endpoint, access_key, secret_key)) or not _ENDPOINT.fullmatch(endpoint)
            or endpoint.startswith(".") or endpoint.endswith(".")
            or (":" in endpoint and not 0 < int(endpoint.rsplit(":", 1)[1]) <= 65535)
        ):
            raise ValueError("microbatch requires a dedicated read-only TLS MinIO endpoint")
        return cls(
            Minio(
                endpoint, access_key=access_key, secret_key=secret_key, secure=True,
                http_client=PoolManager(
                    cert_reqs="CERT_REQUIRED", ca_certs=ca_bundle,
                    timeout=Timeout(connect=4.0, read=8.0), retries=False,
                ),
            ),
            policy,
        )

    def verify(
        self, uri: str, checksum: str, *, version_id: str | None = None, now: datetime | None = None,
    ) -> SourceVersion | None:
        """Unknown, mutable, mismatched or shortly expiring references do not group."""
        key = self.policy.key(uri, checksum)
        if key is None:
            return None
        bucket = self.policy.profile.bucket
        now = datetime.now(UTC) if now is None else now
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("retain-until check requires timezone-aware UTC")
        try:
            current = self._client.stat_object(bucket, key)
            observed = getattr(current, "version_id", None)
            if (
                not isinstance(observed, str) or not _VERSION.fullmatch(observed) or observed.lower() == "null"
                or (version_id is not None and version_id != observed)
            ):
                return None
            identity = _stat_identity(current, bucket=bucket, key=key, checksum=checksum, version=observed)
            if identity is None:
                return None
            pinned = self._client.stat_object(bucket, key, version_id=observed)
            if _stat_identity(pinned, bucket=bucket, key=key, checksum=checksum, version=observed) != identity:
                return None
            retention = self._client.get_object_retention(bucket, key, version_id=observed)
            retain_until = getattr(retention, "retain_until_date", None)
            if (
                getattr(retention, "mode", None) != "COMPLIANCE" or not isinstance(retain_until, datetime)
                or retain_until.tzinfo is None or retain_until.utcoffset() is None
                or retain_until <= now + self.policy.minimum_retention
            ):
                return None
            # Close a change visible during verification as well; the policy,
            # not these reads, is what closes the intervals outside them.
            current = self._client.stat_object(bucket, key)
            if _stat_identity(current, bucket=bucket, key=key, checksum=checksum, version=observed) != identity:
                return None
        except Exception:
            # Never include store URL, credentials, or raw service responses.
            return None
        return SourceVersion(self.policy.profile.realm(), uri, checksum, observed)


def _stat_identity(
    stat: Any, *, bucket: str, key: str, checksum: str, version: str,
) -> tuple[str, int] | None:
    if (
        getattr(stat, "bucket_name", None) != bucket or getattr(stat, "object_name", None) != key
        or getattr(stat, "version_id", None) != version or getattr(stat, "is_delete_marker", False)
    ):
        return None
    size, etag = getattr(stat, "size", None), getattr(stat, "etag", None)
    if type(size) is not int or size <= 0 or not isinstance(etag, str) or not etag:
        return None
    metadata = getattr(stat, "metadata", None)
    if metadata is None or not hasattr(metadata, "items"):
        return None
    if any(
        isinstance(k, str) and k.lower() == "x-amz-delete-marker"
        and str(v).strip().lower() == "true" for k, v in metadata.items()
    ):
        return None
    digests = [
        v for k, v in metadata.items()
        if isinstance(k, str) and k.lower() in {"x-amz-meta-checksum-sha256", "checksum-sha256"}
    ]
    if not digests or any(v != checksum for v in digests):
        return None
    return etag, size
