"""Thread-safe bounded cache for reusable MinIO clients.

Each caller passes its own ``minio_cls=Minio`` symbol so unit tests that
monkeypatch ``minio.Minio`` or ``<module>.Minio`` stay completely isolated.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Any

_MAX_CACHE_SIZE = 16
_CACHE_LOCK = threading.Lock()
_CLIENT_CACHE: OrderedDict[tuple[int, str, str, str, bool], tuple[Any, Any]] = OrderedDict()


def get_minio_client(
    endpoint: str,
    access_key: str,
    secret_key: str,
    secure: bool = False,
    *,
    minio_cls: Any = None,
) -> Any:
    """Return a cached MinIO client for the given credentials and class identity."""
    if minio_cls is None:
        from minio import Minio

        minio_cls = Minio

    key = (id(minio_cls), str(endpoint), str(access_key), str(secret_key), bool(secure))
    with _CACHE_LOCK:
        entry = _CLIENT_CACHE.get(key)
        if entry is not None and entry[0] is minio_cls:
            _CLIENT_CACHE.move_to_end(key)
            return entry[1]

    client = minio_cls(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=secure,
    )
    with _CACHE_LOCK:
        existing = _CLIENT_CACHE.get(key)
        if existing is not None and existing[0] is minio_cls:
            _CLIENT_CACHE.move_to_end(key)
            return existing[1]
        _CLIENT_CACHE[key] = (minio_cls, client)
        _CLIENT_CACHE.move_to_end(key)
        while len(_CLIENT_CACHE) > _MAX_CACHE_SIZE:
            _CLIENT_CACHE.popitem(last=False)
    return client


def clear_minio_client_cache() -> None:
    """Clear cached MinIO client instances (primarily for tests)."""
    with _CACHE_LOCK:
        _CLIENT_CACHE.clear()
