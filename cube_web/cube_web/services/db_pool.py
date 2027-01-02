from __future__ import annotations

import queue
import threading
import time
from typing import Any

from cube_split import runtime_config

# Chunk staging writers use multiple independent transactions. Keep enough
# connections for their bounded concurrency while preserving a small warm pool.
_DEFAULT_MIN_SIZE = 1


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = runtime_config.env_text(name)
    if raw:
        try:
            return max(minimum, int(raw))
        except ValueError:
            pass
    return default


def _default_max_size() -> int:
    return _env_int("CUBE_WEB_PG_POOL_SIZE", 8)


def _acquire_timeout_seconds() -> float:
    return float(_env_int("CUBE_WEB_PG_POOL_ACQUIRE_TIMEOUT_SECONDS", 30))


def _connect_timeout_seconds() -> int:
    return _env_int("CUBE_WEB_PG_POOL_CONNECT_TIMEOUT_SECONDS", 10, minimum=1)


def _max_lifetime_seconds() -> float:
    return float(_env_int("CUBE_WEB_PG_POOL_MAX_LIFETIME_SECONDS", 1800, minimum=0))


def _max_idle_seconds() -> float:
    return float(_env_int("CUBE_WEB_PG_POOL_MAX_IDLE_SECONDS", 300, minimum=0))


def _ping_idle_seconds() -> float:
    return float(_env_int("CUBE_WEB_PG_POOL_PING_IDLE_SECONDS", 30, minimum=0))


def _ping_connection(conn: Any) -> bool:
    """Validate an idle connection with SELECT 1, tolerating minimal mocks."""
    cursor_fn = getattr(conn, "cursor", None)
    if cursor_fn is None:
        return True
    try:
        with cursor_fn() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
    except AttributeError:
        return True
    except BaseException:
        return False
    rollback = getattr(conn, "rollback", None)
    if callable(rollback):
        try:
            rollback()
        except BaseException:
            return False
    return True


def _unpack_pool_entry(item: Any, now: float) -> tuple[Any, float, float]:
    if isinstance(item, tuple) and len(item) == 3:
        return item
    return item, now, now


class _PostgresPool:
    """Minimal thread-safe PostgreSQL/OpenGauss connection pool.

    Lazily initialized — the pool is created on first connection request.
    All stores with the same DSN share one pool.
    """

    _pools: dict[str, "_PostgresPool"] = {}
    _pools_lock = threading.Lock()

    def __init__(self, dsn: str, min_size: int = 1, max_size: int = 8):
        if min_size < 0:
            raise ValueError("min_size must be non-negative")
        if max_size < 1:
            raise ValueError("max_size must be positive")
        if min_size > max_size:
            raise ValueError("min_size must not exceed max_size")
        self._dsn = dsn
        self._min_size = min_size
        self._max_size = max_size
        self._queue: queue.Queue[Any] = queue.Queue()
        self._created = 0
        self._conn_created_at: dict[int, float] = {}
        self._lock = threading.Lock()

    def _new_conn(self):
        import psycopg

        timeout = _connect_timeout_seconds()
        try:
            return psycopg.connect(self._dsn, client_encoding="UTF8", connect_timeout=timeout)
        except TypeError:
            return psycopg.connect(self._dsn, client_encoding="UTF8")

    def _reserve_slot(self) -> bool:
        with self._lock:
            if self._created >= self._max_size:
                return False
            self._created += 1
            return True

    def _decrement_created(self, conn: Any = None) -> None:
        with self._lock:
            if conn is not None:
                self._conn_created_at.pop(id(conn), None)
            self._created -= 1

    def _track_created_at(self, conn: Any, created_at: float) -> float:
        with self._lock:
            self._conn_created_at[id(conn)] = created_at
        return created_at

    def _create_tracked(self):
        """Create a connection after reserving a slot, rolling it back on failure."""
        try:
            conn = self._new_conn()
        except BaseException:
            self._decrement_created()
            raise
        if getattr(conn, "closed", False):
            self._discard(conn)
            raise RuntimeError("database connection was closed during creation")
        self._track_created_at(conn, time.monotonic())
        return conn

    def _ensure_min_size(self) -> None:
        """Lazily warm the configured minimum without holding the DSN registry lock."""
        while True:
            with self._lock:
                if self._created >= self._min_size:
                    return
                self._created += 1
            conn = self._create_tracked()
            now = self._conn_created_at.get(id(conn), time.monotonic())
            self._queue.put((conn, now, now))

    def _discard(self, conn) -> None:
        try:
            conn.close()
        except BaseException:
            pass
        self._decrement_created(conn)

    def _acquire(self):
        self._ensure_min_size()
        while True:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                if self._reserve_slot():
                    return self._create_tracked()
                timeout = _acquire_timeout_seconds()
                try:
                    item = self._queue.get(timeout=timeout)
                except queue.Empty:
                    # A slot may have been discarded while this borrower waited.
                    if self._reserve_slot():
                        return self._create_tracked()
                    try:
                        item = self._queue.get_nowait()
                    except queue.Empty:
                        raise RuntimeError(
                            f"Timed out acquiring a database connection after {timeout:.0f}s "
                            f"(pool max_size={self._max_size}, dsn pool exhausted)"
                        ) from None
            now = time.monotonic()
            conn, created_at, last_used_at = _unpack_pool_entry(item, now)
            if getattr(conn, "closed", False):
                self._discard(conn)
                continue
            max_lifetime = _max_lifetime_seconds()
            if max_lifetime > 0 and (now - created_at) >= max_lifetime:
                self._discard(conn)
                continue
            max_idle = _max_idle_seconds()
            idle_for = now - last_used_at
            if max_idle > 0 and idle_for >= max_idle:
                self._discard(conn)
                continue
            ping_idle = _ping_idle_seconds()
            if ping_idle > 0 and idle_for >= ping_idle and not _ping_connection(conn):
                self._discard(conn)
                continue
            self._track_created_at(conn, created_at)
            return conn

    def _release(self, conn, created_at: float | None = None):
        if getattr(conn, "closed", False):
            self._discard(conn)
            return
        now = time.monotonic()
        if created_at is None:
            with self._lock:
                created_at = self._conn_created_at.get(id(conn), now)
        max_lifetime = _max_lifetime_seconds()
        if max_lifetime > 0 and (now - created_at) >= max_lifetime:
            self._discard(conn)
            return
        self._queue.put((conn, created_at, now))

    def close(self) -> None:
        """Close all idle pooled connections cleanly."""
        while True:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                break
            conn, _, _ = _unpack_pool_entry(item, time.monotonic())
            self._discard(conn)

    def connection(self):
        return _PoolContext(self)

    @classmethod
    def close_all(cls) -> None:
        """Close idle connections across all registered DSN pools."""
        with cls._pools_lock:
            pools = list(cls._pools.values())
            cls._pools.clear()
        for pool in pools:
            pool.close()

    @classmethod
    def for_dsn(cls, dsn: str, min_size: int = _DEFAULT_MIN_SIZE, max_size: int | None = None) -> "_PostgresPool":
        with cls._pools_lock:
            pool = cls._pools.get(dsn)
            if pool is None:
                pool = cls(dsn, min_size=min_size, max_size=max_size if max_size is not None else _default_max_size())
                cls._pools[dsn] = pool
            return pool


class _PoolContext:
    __slots__ = ("_pool", "_conn")

    def __init__(self, pool: _PostgresPool):
        self._pool = pool
        self._conn = None

    def __enter__(self):
        self._conn = self._pool._acquire()
        return self._conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        conn = self._conn
        self._conn = None
        if conn is None:
            return False
        if exc_type is not None:
            try:
                conn.rollback()
            except BaseException:
                self._pool._discard(conn)
            else:
                self._pool._release(conn)
            return False
        try:
            conn.commit()
        except BaseException:
            try:
                conn.rollback()
            except BaseException:
                pass
            self._pool._discard(conn)
            raise
        self._pool._release(conn)
        return False
