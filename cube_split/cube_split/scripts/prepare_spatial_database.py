#!/usr/bin/env python3
"""Inspect or explicitly enable PostGIS for a target database.

Never creates extensions by default and never targets a database implicitly:
``--execute`` additionally requires ``--confirm-database`` to equal the
server-reported ``current_database()``.  Use this on an isolated/target
database before running ingest; production extension changes require explicit
operator authorization.
"""

from __future__ import annotations

import argparse
import json
from typing import Any

from cube_split.ingest.spatial_capability import (
    create_postgis_extension,
    inspect_spatial_capability,
)
from cube_split.runtime_config import postgres_dsn


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-dsn", default=postgres_dsn())
    parser.add_argument(
        "--execute",
        action="store_true",
        help="enable the postgis extension only after --confirm-database matches",
    )
    parser.add_argument(
        "--confirm-database",
        default="",
        help="requester must confirm the exact target database name used with --execute",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.postgres_dsn:
        raise ValueError("PostgreSQL DSN is required (--postgres-dsn or CUBE_WEB_POSTGRES_DSN)")
    try:
        import psycopg
    except ModuleNotFoundError as exc:  # pragma: no cover - deployment dependency guard
        raise RuntimeError("spatial database preparation requires psycopg") from exc

    with psycopg.connect(args.postgres_dsn, client_encoding="UTF8") as connection:
        report = inspect_spatial_capability(connection)
        mode = "preview"
        if args.execute and not report["ready"]:
            if not args.confirm_database or args.confirm_database != report["database"]:
                raise RuntimeError(
                    "--execute requires --confirm-database matching current_database(): "
                    f"{report['database']!r}"
                )
            if not report["postgis_available"]:
                raise RuntimeError(
                    "PostGIS extension is not available in the server extension directory; "
                    "install it on an isolated/target database first (the application does not install packages)"
                )
            try:
                create_postgis_extension(connection)
            except Exception as exc:
                raise RuntimeError(
                    "failed to enable postgis on the confirmed database; connect as a database "
                    "administrator/initial user (on openGauss, CREATE EXTENSION must be run by the "
                    "initial user, for example omm via local socket) and retry: "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
            report = inspect_spatial_capability(connection)
            mode = "execute"
        elif args.execute:
            mode = "execute"
        payload: dict[str, Any] = {"mode": mode, "execute": bool(args.execute), **report}
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        return 0 if report["ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
