"""Bounded HTTPS capability mailbox for direct read-only postprocess Ray Jobs.

No database credentials, result writes to business tables, or live launch is
performed here. The controller must own an exact shared one-slot reservation.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

_MAX_INPUT_BYTES = 16 * 1024 * 1024
_MAX_RESULT_BYTES = 32 * 1024 * 1024
_DIGEST = re.compile(r"[0-9a-f]{64}")
_JOB_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,191}")


class MailboxError(RuntimeError):
    """A redacted transport, envelope, identity, or size failure."""


def _canonical(payload: dict[str, Any], limit: int) -> bytes:
    try:
        data = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    except (TypeError, ValueError, UnicodeError) as exc:
        raise MailboxError("mailbox payload is not canonical JSON") from exc
    if len(data) > limit:
        raise MailboxError("mailbox payload exceeds its byte envelope")
    return data


def _parse(data: bytes, limit: int) -> dict[str, Any]:
    if len(data) > limit:
        raise MailboxError("mailbox payload exceeds its byte envelope")
    try:
        value = json.loads(data.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeError):
        raise MailboxError("invalid mailbox JSON") from None
    if not isinstance(value, dict):
        raise MailboxError("mailbox payload must be an object")
    # Reject noncanonical encodings including duplicate keys, NaN and Infinity.
    if _canonical(value, limit) != data:
        raise MailboxError("mailbox payload does not have the canonical encoding")
    return value


def _require_digest(value: str) -> None:
    if not isinstance(value, str) or _DIGEST.fullmatch(value) is None:
        raise MailboxError("invalid mailbox digest")


def _require_id(value: str) -> None:
    if not isinstance(value, str) or _JOB_ID.fullmatch(value) is None:
        raise MailboxError("invalid mailbox Job identity")


@dataclass(frozen=True, repr=False)
class MailboxCapabilities:
    host: str
    input_url: str
    result_url: str

    def __post_init__(self) -> None:
        for url in (self.input_url, self.result_url):
            _verify_url(url, self.host)
        if urlsplit(self.input_url).path == urlsplit(self.result_url).path:
            raise MailboxError("input and result capabilities must use distinct objects")

    def env(self) -> dict[str, str]:
        return {
            "CUBE_POSTPROCESS_MAILBOX_HOST": self.host,
            "CUBE_POSTPROCESS_INPUT_URL": self.input_url,
            "CUBE_POSTPROCESS_RESULT_URL": self.result_url,
        }


def _verify_url(url: str, host: str) -> None:
    if not isinstance(url, str) or not isinstance(host, str) or not host or "@" in host:
        raise MailboxError("invalid mailbox endpoint")
    try:
        parsed = urlsplit(url)
        approved = (
            parsed.scheme == "https" and parsed.netloc.lower() == host.lower() and bool(parsed.hostname)
            and not parsed.username and not parsed.password and not parsed.fragment
            and parsed.path.startswith("/") and len(parsed.path) > 1 and bool(parsed.query)
            and all(part not in {".", ".."} and re.fullmatch(r"[A-Za-z0-9_.-]+", part)
                    for part in parsed.path.split("/")[1:])
            and not any(ord(ch) < 33 or ch == "\\" for ch in url)
        )
    except ValueError:
        approved = False
    if not approved:
        raise MailboxError("mailbox requires a scoped HTTPS capability on its configured endpoint")


class _RejectRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class HttpsMailbox:
    """Same endpoint, no redirects; bounded read and fixed-size upload only."""

    def __init__(self, capabilities: MailboxCapabilities) -> None:
        self._caps = capabilities
        self._opener = build_opener(ProxyHandler({}), _RejectRedirect())

    def read_input(self) -> bytes:
        return self._read(self._caps.input_url, _MAX_INPUT_BYTES)

    def read_result_for_coordinator(self, signed_get_url: str) -> bytes:
        _verify_url(signed_get_url, self._caps.host)
        if urlsplit(signed_get_url).path != urlsplit(self._caps.result_url).path:
            raise MailboxError("result read capability targets a different object")
        return self._read(signed_get_url, _MAX_RESULT_BYTES)

    def write_result(self, data: bytes) -> None:
        if len(data) > _MAX_RESULT_BYTES:
            raise MailboxError("mailbox result exceeds its byte envelope")
        req = Request(self._caps.result_url, data=data, method="PUT",
                      headers={"Content-Type": "application/json"})
        try:
            with self._opener.open(req, timeout=15) as response:
                if not 200 <= response.status < 300:
                    raise MailboxError("mailbox upload not confirmed")
        except Exception:
            raise MailboxError("mailbox result upload was not confirmed") from None

    def _read(self, url: str, limit: int) -> bytes:
        try:
            with self._opener.open(Request(url, method="GET"), timeout=15) as response:
                data = response.read(limit + 1)
        except Exception:
            raise MailboxError("mailbox download failed") from None
        if len(data) > limit:
            raise MailboxError("mailbox download exceeds its byte envelope")
        return data


@dataclass(frozen=True)
class PostprocessManifest:
    kind: str
    business_identity: str
    output_version: str
    work: dict[str, Any]

    def __post_init__(self) -> None:
        if self.kind not in ("quality", "ingest") or not isinstance(self.work, dict):
            raise MailboxError("unsupported read-only work")
        _require_digest(self.business_identity)
        if not isinstance(self.output_version, str) or not 0 < len(self.output_version) <= 192:
            raise MailboxError("missing or malformed output version")

    def to_bytes(self) -> bytes:
        return _canonical({
            "schema_version": 1, "kind": self.kind, "identity": self.business_identity,
            "output_version": self.output_version, "work": self.work,
        }, _MAX_INPUT_BYTES)

    def sha256(self) -> str:
        return hashlib.sha256(self.to_bytes()).hexdigest()

    @classmethod
    def verify(cls, data: bytes, *, expected_sha256: str, kind: str, identity: str) -> PostprocessManifest:
        _require_digest(expected_sha256)
        if hashlib.sha256(data).hexdigest() != expected_sha256:
            raise MailboxError("mailbox input does not match its reserved digest")
        value = _parse(data, _MAX_INPUT_BYTES)
        if (
            set(value) != {"schema_version", "kind", "identity", "output_version", "work"}
            or type(value["schema_version"]) is not int or value["schema_version"] != 1
            or value["kind"] != kind or value["identity"] != identity
        ):
            raise MailboxError("mailbox input does not match its reserved identity")
        return cls(kind, identity, value["output_version"], value["work"])


def result_bytes(
    *, manifest: PostprocessManifest, submission_id: str, result: dict[str, Any],
) -> bytes:
    _require_id(submission_id)
    if not isinstance(result, dict):
        raise MailboxError("mailbox result must be an object")
    return _canonical({
        "schema_version": 1, "kind": manifest.kind, "identity": manifest.business_identity,
        "output_version": manifest.output_version, "input_sha256": manifest.sha256(),
        "submission_id": submission_id, "result": result,
    }, _MAX_RESULT_BYTES)


def verify_result(
    data: bytes, *, manifest: PostprocessManifest, submission_id: str, confirmed_ray_status: str,
) -> dict[str, Any]:
    """Read a result only after matching Ray Jobs identity returned SUCCEEDED."""
    if confirmed_ray_status != "SUCCEEDED":
        raise MailboxError("no result may be consumed before verified Ray Job success")
    value = _parse(data, _MAX_RESULT_BYTES)
    result = value.get("result")
    # Compare the canonical signed work identity, not fields borrowed from the result.
    if not isinstance(result, dict) or result_bytes(manifest=manifest, submission_id=submission_id, result=result) != data:
        raise MailboxError("mailbox result does not match its reserved input or Job")
    return result


@dataclass(frozen=True, repr=False)
class PreparedMailbox:
    worker_caps: MailboxCapabilities
    coordinator_get: str
    input_sha256: str


def stage_mailbox(
    client: Any, *, host: str, bucket: str, prefix: str, manifest: PostprocessManifest,
    submission_id: str, capability_ttl_seconds: int,
) -> PreparedMailbox:
    """Create job-scoped capabilities and write only the immutable input object.

    The caller chooses an isolated mailbox bucket/prefix and injects a client
    already authorized there. This helper never receives or serializes its
    access key. Lifecycle/retention is operator-managed; no recursive cleanup.
    """
    from datetime import timedelta
    from io import BytesIO

    _require_id(submission_id)
    if (
        not isinstance(bucket, str) or re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket) is None
        or not isinstance(prefix, str) or re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", prefix) is None
        or type(capability_ttl_seconds) is not int or not 60 <= capability_ttl_seconds <= 7200
    ):
        raise MailboxError("invalid mailbox bucket, prefix, or capability TTL")
    body = manifest.to_bytes()
    digest = hashlib.sha256(body).hexdigest()
    root = f"{prefix}/{submission_id}/{digest}"
    input_key, result_key = f"{root}/input.json", f"{root}/result.json"
    ttl = timedelta(seconds=capability_ttl_seconds)
    try:
        caps = MailboxCapabilities(
            host,
            client.presigned_get_object(bucket, input_key, expires=ttl),
            client.presigned_put_object(bucket, result_key, expires=ttl),
        )
        get_result = client.presigned_get_object(bucket, result_key, expires=ttl)
        _verify_url(get_result, host)
        if urlsplit(get_result).path != urlsplit(caps.result_url).path:
            raise MailboxError("coordinator's result capability targets a different object")
        client.put_object(bucket, input_key, BytesIO(body), len(body), content_type="application/json")
    except Exception:
        raise MailboxError("could not stage exact scoped mailbox capabilities and input") from None
    return PreparedMailbox(caps, get_result, digest)
