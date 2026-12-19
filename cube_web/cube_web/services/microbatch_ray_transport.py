"""Exact private Ray 2.55 Jobs API transport for durable logical groups only."""
from __future__ import annotations

import os
import re
from hashlib import sha256
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlsplit

import requests
from cube_split.jobs.dispatch_limits import DISPATCH_SLOT_ENV, DISPATCH_WORKER_RESOURCE_ENV

if TYPE_CHECKING:
    from cube_web.services.microbatch_group_store import GroupJobReceipt, GroupLease

_SESSION = re.compile(r"session_[A-Za-z0-9_-]{3,192}")
_IDENTIFIER = re.compile(r"[a-zA-Z0-9_-]{1,160}")
_SHA = re.compile(r"[0-9a-f]{64}")
_CLOSE_VERSION = re.compile(r"2\.55\.\d+")


def group_ray_fingerprint(address: str, session_name: str, incarnation_id: str) -> str:
    try:
        parsed = urlsplit(address)
        valid = (
            parsed.scheme == "https" and parsed.hostname and not parsed.username and not parsed.password
            and not parsed.path and not parsed.query and not parsed.fragment
            and address == f"https://{parsed.netloc.lower()}"
            and not any(c.isspace() or ord(c) < 32 or c == "\\" for c in address)
            and (parsed.port is None or parsed.port > 0)
        )
    except (TypeError, ValueError):
        valid = False
    if (
        not valid or not isinstance(session_name, str) or not _SESSION.fullmatch(session_name)
        or not isinstance(incarnation_id, str) or not _SHA.fullmatch(incarnation_id)
    ):
        raise ValueError("logical group requires canonical private HTTPS Ray API and pinned session name")
    return sha256(f"cube-group-ray-2.55\n{address}\n{session_name}\n{incarnation_id}".encode()).hexdigest()


class RayMicrobatchTransport:
    def __init__(
        self, address: str, session_name: str, incarnation_id: str, *,
        bearer_token: str, http: Any | None = None, ca_bundle: str | None = None,
        fingerprint_address: str | None = None,
    ) -> None:
        if not isinstance(bearer_token, str) or not re.fullmatch(r"[!-~]{24,1024}", bearer_token):
            raise ValueError("logical group requires the protected private Ray bearer token")
        target_address = address if fingerprint_address is None else fingerprint_address
        request_fingerprint = group_ray_fingerprint(address, session_name, incarnation_id)
        self.address = address
        self.fingerprint_address = target_address
        self.session_name = session_name
        self.target_fingerprint = (
            request_fingerprint if target_address == address
            else group_ray_fingerprint(target_address, session_name, incarnation_id)
        )
        self._http = http if http is not None else requests.Session()
        # No ambient credentials, redirect, or proxy fallback to another Dashboard.
        self._http.trust_env = False
        self._ca_bundle = ca_bundle or True
        self._bearer_token = bearer_token

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        try:
            return self._http.request(
                method, f"{self.address}{path}", timeout=(4.0, 12.0),
                allow_redirects=False, verify=self._ca_bundle, **kwargs,
                headers={"Authorization": f"Bearer {self._bearer_token}", "Cache-Control": "no-store"},
            )
        except requests.RequestException:
            # The state machine treats transport errors as ambiguous; do not replay POST.
            raise RuntimeError("private Ray group request was not proven") from None

    def check_session(self) -> None:
        response = self._request("GET", "/api/version")
        if response.status_code != 200:
            raise RuntimeError("private Ray session could not be verified")
        data = response.json()
        if (
            not isinstance(data, dict) or data.get("session_name") != self.session_name
            or not isinstance(data.get("ray_version"), str) or not _CLOSE_VERSION.fullmatch(data["ray_version"])
        ):
            raise RuntimeError("private Ray session changed or is not Ray 2.55")

    def _expected_metadata(self, group: GroupLease) -> dict[str, str]:
        if (
            group.ray_target_fingerprint != self.target_fingerprint
            or not _IDENTIFIER.fullmatch(group.group_id) or not _IDENTIFIER.fullmatch(group.submission_id)
            or not _SHA.fullmatch(group.manifest_fingerprint())
        ):
            raise ValueError("logical group lease does not match the configured Ray session")
        return {
            "cube_job_kind": "partition_microbatch",
            "cube_group_id": group.group_id,
            "cube_group_manifest": group.manifest_fingerprint(),
            "cube_group_session": self.session_name,
            "cube_group_target": self.target_fingerprint,
            "cube_dispatch_slot_grant": str(group.slot_grant),
            "cube_dispatch_slot_resource": group.slot_resource,
        }

    def lookup(self, group: GroupLease) -> GroupJobReceipt | None:
        from cube_web.services.microbatch_group_store import GroupJobReceipt

        expected = self._expected_metadata(group)
        self.check_session()
        response = self._request(
            "GET", f"/api/jobs/{quote(group.submission_id, safe='')}",
        )
        self.check_session()
        if response.status_code == 404 and response.text.strip() == f"Job {group.submission_id} does not exist":
            return None
        if response.status_code != 200:
            raise RuntimeError("private Ray group lookup did not return an exact Job record")
        body = response.json()
        metadata = body.get("metadata") if isinstance(body, dict) else None
        if not isinstance(metadata, dict) or any(metadata.get(k) != v for k, v in expected.items()):
            raise RuntimeError("private Ray group lookup returned unexpected Job metadata")
        receipt = GroupJobReceipt(
            ray_target_fingerprint=metadata["cube_group_target"],
            group_id=metadata["cube_group_id"],
            submission_id=body.get("submission_id"),
            manifest_fingerprint=metadata["cube_group_manifest"],
            status=body.get("status"),
            job_type=body.get("type"),
            job_kind=metadata["cube_job_kind"],
        )
        if not receipt.matches(group):
            raise RuntimeError("private Ray group lookup returned an unexpected Job identity")
        return receipt

    def submit(self, group: GroupLease) -> str:
        # Caller MUST hold the persisted one-shot start permit for this lease.
        metadata = self._expected_metadata(group)
        self.check_session()
        response = self._request(
            "POST", "/api/jobs/", json={
                "entrypoint": (
                    "python3.11 -m cube_web.jobs.partition_microbatch_job "
                    f"--group-id {group.group_id} --submission-id {group.submission_id} "
                    f"--manifest-fingerprint {metadata['cube_group_manifest']}"
                ),
                "submission_id": group.submission_id,
                "entrypoint_num_cpus": 0,
                "runtime_env": {"env_vars": {
                    "CUBE_WEB_RAY_JOB_DRIVER": "1",
                    "CUBE_GROUP_RAY_EXPECTED_SESSION": self.session_name,
                    "CUBE_GROUP_RAY_TARGET_FINGERPRINT": self.target_fingerprint,
                    "CUBE_GROUP_RAY_FINGERPRINT_ADDRESS": self.fingerprint_address,
                    DISPATCH_SLOT_ENV: str(group.slot_grant),
                    DISPATCH_WORKER_RESOURCE_ENV: group.slot_resource,
                }},
                "metadata": metadata,
            },
        )
        self.check_session()
        if response.status_code != 200:
            raise RuntimeError("private Ray group submission was not confirmed")
        body = response.json()
        if not isinstance(body, dict) or body.get("submission_id") != group.submission_id:
            raise RuntimeError("private Ray group submission returned an unexpected Job ID")
        return body["submission_id"]

def configured_group_ray_transport() -> RayMicrobatchTransport:
    """Protected, non-user-controlled configuration shared by poller and driver.

    The private ingress must authenticate this per-incarnation token and be
    bound to one upstream for the lifetime of already-admitted reservations.
    Ray's session name adds a mismatch check but is not itself authentication.
    """
    return RayMicrobatchTransport(
        os.environ.get("CUBE_GROUP_RAY_ADDRESS", ""), os.environ.get("CUBE_GROUP_RAY_EXPECTED_SESSION", ""),
        os.environ.get("CUBE_GROUP_RAY_INCARNATION_ID", ""),
        bearer_token=os.environ.get("CUBE_GROUP_RAY_BEARER_TOKEN", ""),
        ca_bundle=os.environ.get("CUBE_GROUP_RAY_CA_BUNDLE") or None,
        fingerprint_address=os.environ.get("CUBE_GROUP_RAY_FINGERPRINT_ADDRESS") or None,
    )


class PinnedSingletonJobClient:
    """Minimal Ray client used when singleton and group share the protected lane.

    Reuses the existing singleton submitter's job manifest/runtime env. Enforces
    the same authenticated target on both lanes and never logs submission JSON.
    """

    def __init__(self, transport: RayMicrobatchTransport) -> None:
        self.transport = transport

    def for_address(self, address: str) -> PinnedSingletonJobClient:
        if address != self.transport.address:
            raise ValueError("singleton must use the same pinned private Ray target")
        return self

    def _do_request(self, method: str, path: str, **kwargs: Any) -> Any:
        self.transport.check_session()
        response = self.transport._request(method, path, **kwargs)
        self.transport.check_session()
        return response

    def submit_job(self, **kwargs: Any) -> str:
        result = self._do_request("POST", "/api/jobs/", json=kwargs)
        if result.status_code != 200:
            raise RuntimeError("private singleton submission was not confirmed")
        payload = result.json()
        if not isinstance(payload, dict) or payload.get("submission_id") != kwargs.get("submission_id"):
            raise RuntimeError("private singleton submission returned an unexpected Job ID")
        return payload["submission_id"]

    def get_job_status(self, submission_id: str) -> str:
        result = self._do_request("GET", f"/api/jobs/{quote(submission_id, safe='')}")
        if result.status_code != 200:
            raise RuntimeError("private singleton lookup did not confirm the Job")
        payload = result.json()
        if (
            not isinstance(payload, dict) or payload.get("type") != "SUBMISSION"
            or payload.get("submission_id") != submission_id
            or payload.get("status") not in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "STOPPED")
        ):
            raise RuntimeError("private singleton lookup returned an unexpected Job")
        return payload["status"]

    def stop_job(self, submission_id: str) -> bool:
        result = self._do_request("POST", f"/api/jobs/{quote(submission_id, safe='')}/stop")
        if result.status_code != 200:
            raise RuntimeError("private singleton stop was not acknowledged")
        payload = result.json()
        return isinstance(payload, dict) and payload.get("stopped") is True
