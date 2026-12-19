"""Dedicated TLS, read-only source identity for direct readability Jobs."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from cube_web.services.postprocess_log_safety import protect_postprocess_sdk_logs
from cube_web.services.postprocess_mailbox import MailboxError
from cube_web.services.quality_object_reader import QualityObjectReader

_LONG_LIVED_ENV = (
    "POSTGRES_DSN", "DATABASE_URL", "PGPASSWORD", "CUBE_WEB_POSTGRES_DSN", "CUBE_WEB_MINIO_ACCESS_KEY",
    "CUBE_WEB_MINIO_SECRET_KEY", "CUBE_MINIO_ACCESS_KEY", "CUBE_MINIO_SECRET_KEY", "accessKey", "secretKey",
    "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD",
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "CUBE_POSTPROCESS_SOURCE_MINIO_ACCESS_KEY",
    "CUBE_POSTPROCESS_SOURCE_MINIO_SECRET_KEY",
)
_MAX_SOURCE_BYTES = 8 * 1024**3
_MAX_TOKEN_BYTES = 16 * 1024


def assert_no_inherited_write_credentials() -> None:
    if any(os.environ.get(key) for key in _LONG_LIVED_ENV):
        raise MailboxError("direct Worker must not inherit long-lived storage credentials or SQL settings")


def canonical_source_key(uri: str, bucket: str, prefix: str) -> str:
    """Accept only URIs whose Worker key exactly equals the legacy decoded key."""
    try:
        parsed = urlsplit(uri)
        key = parsed.path.removeprefix("/")
        segments = key.split("/")
        valid = (
            uri == f"s3://{bucket}/{key}" and parsed.scheme == "s3" and parsed.netloc == bucket
            and key.startswith(f"{prefix}/") and 1 <= len(key) <= 1024
            and all(part not in {".", ".."} and re.fullmatch(r"[A-Za-z0-9_.-]+", part) for part in segments)
        )
    except (TypeError, ValueError):
        valid = False
    if not valid:
        raise MailboxError("direct Worker's object is outside its canonical read-only source scope")
    return key


@dataclass(frozen=True)
class SourceIdentity:
    host: str
    bucket: str
    prefix: str
    token_file: Path
    role: str
    region: str

    @classmethod
    def from_worker_env(cls) -> SourceIdentity:
        env = "CUBE_POSTPROCESS_SOURCE_MINIO_"
        try:
            url = urlsplit(os.environ.get(env + "ENDPOINT", ""))
            bucket = os.environ.get(env + "BUCKET", "")
            prefix = os.environ.get(env + "PREFIX", "")
            token = Path(os.environ.get(env + "TOKEN_FILE", ""))
            role = os.environ.get(env + "ROLE_ARN", "")
            region = os.environ.get(env + "REGION", "us-east-1")
            valid = (
                url.scheme == "https" and url.hostname is not None and not (
                    url.username or url.password or url.query or url.fragment or url.path not in ("", "/")
                )
                and (url.port is None or 1 <= url.port <= 65535)
                and not any(ch.isspace() or ch == "\\" for ch in url.netloc)
                and re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket)
                and re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", prefix)
                and re.fullmatch(r"[a-z0-9-]{1,64}", region)
                and token.is_absolute() and bool(role.strip())
            )
        except ValueError:
            valid = False
        if not valid:
            raise MailboxError("direct Worker needs explicit isolated read-only source workload identity")
        return cls(url.netloc, bucket, prefix, token, role, region)

    def object_key(self, uri: str) -> str:
        return canonical_source_key(uri, self.bucket, self.prefix)

    def _projected_jwt(self) -> dict[str, str]:
        try:
            with self.token_file.open("rb") as stream:
                raw = stream.read(_MAX_TOKEN_BYTES + 1)
            token = raw.decode().strip()
        except (OSError, UnicodeError):
            raise MailboxError("projected read-only source token unavailable") from None
        if len(raw) > _MAX_TOKEN_BYTES or re.fullmatch(r"[\w-]+\.[\w-]+\.[\w-]+", token, flags=re.ASCII) is None:
            raise MailboxError("invalid projected read-only source token")
        return {"access_token": token}

    def open_reader(self) -> DirectSourceReader:
        from minio import Minio
        from minio.credentials import WebIdentityProvider
        from urllib3 import PoolManager, Timeout

        protect_postprocess_sdk_logs()
        http = PoolManager(timeout=Timeout(connect=5, read=20), retries=False, cert_reqs="CERT_REQUIRED")
        role = WebIdentityProvider(
            jwt_provider_func=self._projected_jwt, sts_endpoint=f"https://{self.host}",
            role_arn=self.role, role_session_name="cube-quality-readonly", duration_seconds=900, http_client=http,
            policy=json.dumps({
                "Version": "2012-10-17", "Statement": [{
                    "Effect": "Allow", "Action": ["s3:GetObject"],
                    "Resource": [f"arn:aws:s3:::{self.bucket}/{self.prefix}/*"],
                }],
            }),
        )
        try:
            role.retrieve()  # Do not turn an STS outage into a scientific asset finding.
            # Pin the S3 signing region; the STS policy does not allow a
            # separate bucket-location request or any listing operation.
            client = Minio(self.host, credentials=role, secure=True, region=self.region, http_client=http)
        except Exception:
            raise MailboxError("could not initialize short-lived read-only source identity") from None
        return DirectSourceReader(self, client)


class DirectSourceReader(QualityObjectReader):
    def __init__(self, identity: SourceIdentity, client) -> None:
        super().__init__()
        self._identity = identity
        self._client = client
        self.transport_failed = False

    def inspect(self, uri: str, source_format: str, **kwargs):
        from minio.error import S3Error

        key = self._identity.object_key(uri)
        with TemporaryDirectory(prefix="cube-source-readonly-") as directory:
            path = Path(directory) / "object"
            response = None
            try:
                response = self._client.get_object(self._identity.bucket, key)
                total = 0
                with path.open("wb") as target:
                    for chunk in response.stream(1024 * 1024):
                        total += len(chunk)
                        if total > _MAX_SOURCE_BYTES:
                            raise MailboxError("source object exceeds its direct Worker byte cap")
                        target.write(chunk)
            except Exception as exc:
                if not isinstance(exc, S3Error) or exc.code not in {"NoSuchKey", "NoSuchObject", "NoSuchVersion"}:
                    self.transport_failed = True
                # Underlying client exceptions may contain bearer URLs.
                raise MailboxError("direct Worker source read did not complete") from None
            finally:
                if response is not None:
                    response.close()
                    response.release_conn()
            return super().inspect(str(path), source_format, **kwargs)
