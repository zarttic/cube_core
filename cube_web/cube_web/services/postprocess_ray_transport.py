"""Pin capability-bearing Ray Jobs calls to one private HTTPS incarnation."""

from __future__ import annotations

from threading import local
from typing import Any

import requests

from cube_web.services.microbatch_ray_transport import PinnedSingletonJobClient, RayMicrobatchTransport


class _ThreadLocalHTTPS:
    """Requests sessions are per thread, with no ambient credentials or proxy."""

    trust_env = False

    def __init__(self) -> None:
        self._local = local()

    def request(self, *args: Any, **kwargs: Any) -> Any:
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.trust_env = False
            self._local.session = session
        return session.request(*args, **kwargs)


def pinned_postprocess_client(
    address: str,
    *,
    expected_session: str,
    incarnation_id: str,
    bearer_token: str,
    ca_bundle: str | None = None,
    http: Any | None = None,
) -> tuple[PinnedSingletonJobClient, str]:
    # Same hardened, body-safe authenticated transport as the durable
    # partition group lane. Its control-plane token is not a Job environment
    # variable and the private proxy must bind it to one cluster incarnation.
    protected = RayMicrobatchTransport(
        address, expected_session, incarnation_id, bearer_token=bearer_token,
        http=http if http is not None else _ThreadLocalHTTPS(), ca_bundle=ca_bundle,
    )
    return PinnedSingletonJobClient(protected), f"private-postprocess-{protected.target_fingerprint}"
