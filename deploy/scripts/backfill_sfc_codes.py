#!/usr/bin/env python3
"""Safe batched backfill of 64-bit / 128-bit Morton & Hilbert SFC columns in openGauss.

Reads CUBE_WEB_POSTGRES_DSN from .cube_web.env (or --dsn / env var) and updates
only rows whose SFC columns are currently NULL, using COPY -> TEMP TABLE ->
single set-based UPDATE per batch to keep lock time and WAL pressure minimal.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path
from typing import Any

# Ensure local packages are importable when run directly.
REPO_ROOT = Path(__file__).resolve().parents[2]
for sub in ("cube_encoder", "cube_split", "cube_web"):
    p = str(REPO_ROOT / sub)
    if p not in sys.path:
        sys.path.insert(0, p)

import psycopg  # noqa: E402

from grid_core.app.core.enums import GridType  # noqa: E402
from grid_core.app.engines.registry import GridEngineRegistry  # noqa: E402
from grid_core.app.models.grid_address import GridAddress  # noqa: E402
from grid_core.app.utils.sfc_code import safe_encode_all_sfc_codes  # noqa: E402


def load_dsn(env_file: Path, cli_dsn: str | None) -> str:
    if cli_dsn:
        return cli_dsn
    if os.environ.get("CUBE_WEB_POSTGRES_DSN"):
        return os.environ["CUBE_WEB_POSTGRES_DSN"].strip()
    if env_file.exists():
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if line.startswith("CUBE_WEB_POSTGRES_DSN="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise RuntimeError(f"CUBE_WEB_POSTGRES_DSN not found in {env_file} or environment")


def _apply_batch_update_bigint(
    conn: Any,
    table: str,
    rows: list[tuple[int, int, int, str, str]],
) -> int:
    if not rows:
        return 0
    tmp = f"tmp_sfc_bf_{table}"
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {tmp}")
        cur.execute(
            f"""
            CREATE TEMP TABLE {tmp} (
              id BIGINT NOT NULL,
              morton_code_64 NUMERIC(20, 0),
              hilbert_code_64 NUMERIC(20, 0),
              morton_code_128 VARCHAR(32),
              hilbert_code_128 VARCHAR(32)
            )
            """
        )
        with cur.copy(
            f"COPY {tmp} (id, morton_code_64, hilbert_code_64, morton_code_128, hilbert_code_128) FROM STDIN"
        ) as cp:
            for item in rows:
                cp.write_row(item)
        cur.execute(
            f"""
            UPDATE {table} AS target
               SET morton_code_64 = src.morton_code_64,
                   hilbert_code_64 = src.hilbert_code_64,
                   morton_code_128 = src.morton_code_128,
                   hilbert_code_128 = src.hilbert_code_128
              FROM {tmp} AS src
             WHERE target.id = src.id
               AND target.hilbert_code_64 IS NULL
            """
        )
        updated = cur.rowcount
        cur.execute(f"DROP TABLE IF EXISTS {tmp}")
    conn.commit()
    return int(updated)


def _apply_batch_update_text_pk(
    conn: Any,
    table: str,
    pk_col: str,
    rows: list[tuple[str, int, int, str, str]],
) -> int:
    if not rows:
        return 0
    tmp = f"tmp_sfc_bf_{table}"
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {tmp}")
        cur.execute(
            f"""
            CREATE TEMP TABLE {tmp} (
              pk TEXT NOT NULL,
              morton_code_64 NUMERIC(20, 0),
              hilbert_code_64 NUMERIC(20, 0),
              morton_code_128 VARCHAR(32),
              hilbert_code_128 VARCHAR(32)
            )
            """
        )
        with cur.copy(
            f"COPY {tmp} (pk, morton_code_64, hilbert_code_64, morton_code_128, hilbert_code_128) FROM STDIN"
        ) as cp:
            for item in rows:
                cp.write_row(item)
        cur.execute(
            f"""
            UPDATE {table} AS target
               SET morton_code_64 = src.morton_code_64,
                   hilbert_code_64 = src.hilbert_code_64,
                   morton_code_128 = src.morton_code_128,
                   hilbert_code_128 = src.hilbert_code_128
              FROM {tmp} AS src
             WHERE target.{pk_col} = src.pk
               AND target.hilbert_code_64 IS NULL
            """
        )
        updated = cur.rowcount
        cur.execute(f"DROP TABLE IF EXISTS {tmp}")
    conn.commit()
    return int(updated)


def backfill_cube_cell_fact(conn: Any, batch_size: int = 5000) -> dict[str, Any]:
    t0 = time.monotonic()
    last_id = 0
    total_updated = 0
    total_skipped = 0
    batches = 0
    while True:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, grid_type, grid_level, time_bucket,
                       cell_min_lon, cell_min_lat, cell_max_lon, cell_max_lat
                  FROM rs_cube_cell_fact
                 WHERE id > %s AND hilbert_code_64 IS NULL
                 ORDER BY id ASC
                 LIMIT %s
                """,
                (last_id, batch_size),
            )
            fetched = cur.fetchall()
        if not fetched:
            break
        payload: list[tuple[int, int, int, str, str]] = []
        for row_id, grid_type, grid_level, time_bucket, min_lon, min_lat, max_lon, max_lat in fetched:
            last_id = int(row_id)
            center_lon = (float(min_lon) + float(max_lon)) * 0.5
            center_lat = (float(min_lat) + float(max_lat)) * 0.5
            m64, h64, m128, h128 = safe_encode_all_sfc_codes(
                center_lon, center_lat, time_bucket, grid_type, grid_level, time_granularity="day"
            )
            if m64 is None or h64 is None or m128 is None or h128 is None:
                total_skipped += 1
                continue
            payload.append((last_id, m64, h64, m128, h128))
        total_updated += _apply_batch_update_bigint(conn, "rs_cube_cell_fact", payload)
        batches += 1
        if batches % 5 == 0:
            print(f"[rs_cube_cell_fact] updated={total_updated} last_id={last_id} elapsed={time.monotonic()-t0:.2f}s", flush=True)
    elapsed = time.monotonic() - t0
    print(f"[rs_cube_cell_fact] DONE updated={total_updated} skipped={total_skipped} elapsed={elapsed:.2f}s", flush=True)
    return {"table": "rs_cube_cell_fact", "updated": total_updated, "skipped": total_skipped, "elapsed_sec": round(elapsed, 2)}


def backfill_carbon_observation_fact(conn: Any, batch_size: int = 10000) -> dict[str, Any]:
    t0 = time.monotonic()
    last_id = 0
    total_updated = 0
    total_skipped = 0
    batches = 0
    while True:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, grid_type, grid_level, acq_time, time_bucket, center_lon, center_lat
                  FROM rs_carbon_observation_fact
                 WHERE id > %s AND hilbert_code_64 IS NULL
                 ORDER BY id ASC
                 LIMIT %s
                """,
                (last_id, batch_size),
            )
            fetched = cur.fetchall()
        if not fetched:
            break
        payload: list[tuple[int, int, int, str, str]] = []
        for row_id, grid_type, grid_level, acq_time, time_bucket, lon, lat in fetched:
            last_id = int(row_id)
            ts = acq_time if acq_time is not None else time_bucket
            m64, h64, m128, h128 = safe_encode_all_sfc_codes(
                lon, lat, ts, grid_type, grid_level, time_granularity="second"
            )
            if m64 is None or h64 is None or m128 is None or h128 is None:
                total_skipped += 1
                continue
            payload.append((last_id, m64, h64, m128, h128))
        total_updated += _apply_batch_update_bigint(conn, "rs_carbon_observation_fact", payload)
        batches += 1
        if batches % 5 == 0:
            print(f"[rs_carbon_observation_fact] updated={total_updated} last_id={last_id} elapsed={time.monotonic()-t0:.2f}s", flush=True)
    elapsed = time.monotonic() - t0
    print(f"[rs_carbon_observation_fact] DONE updated={total_updated} skipped={total_skipped} elapsed={elapsed:.2f}s", flush=True)
    return {"table": "rs_carbon_observation_fact", "updated": total_updated, "skipped": total_skipped, "elapsed_sec": round(elapsed, 2)}


def backfill_partition_indexes(
    conn: Any,
    limit: int = 20000,
    batch_size: int = 5000,
) -> dict[str, Any]:
    if limit == 0:
        return {"table": "partition_indexes", "updated": 0, "skipped": 0, "elapsed_sec": 0.0}
    t0 = time.monotonic()
    registry = GridEngineRegistry()
    center_cache: dict[tuple[str, int, str, str | None], tuple[float, float] | None] = {}

    def resolve_center(grid_type: str, grid_level: int, space_code: str, topology_code: str | None) -> tuple[float, float] | None:
        key = (grid_type, grid_level, space_code, topology_code)
        if key in center_cache:
            return center_cache[key]
        try:
            engine = registry.get_engine(GridType(grid_type))
            addr = GridAddress(
                grid_type=grid_type,
                grid_level=grid_level,
                space_code=space_code,
                topology_code=topology_code,
            )
            c = engine.code_to_center(addr)
            val = (float(c[0]), float(c[1]))
        except Exception:
            val = None
        center_cache[key] = val
        return val

    last_pk: str | None = None
    total_updated = 0
    total_skipped = 0
    remaining = limit if limit > 0 else None
    batches = 0

    while True:
        take = batch_size if remaining is None else min(batch_size, remaining)
        if take <= 0:
            break
        with conn.cursor() as cur:
            if last_pk is None:
                cur.execute(
                    """
                    SELECT output_id, grid_type, grid_level, space_code, topology_code,
                           acquisition_time, time_bucket
                      FROM partition_indexes
                     WHERE hilbert_code_64 IS NULL
                     ORDER BY output_id ASC
                     LIMIT %s
                    """,
                    (take,),
                )
            else:
                cur.execute(
                    """
                    SELECT output_id, grid_type, grid_level, space_code, topology_code,
                           acquisition_time, time_bucket
                      FROM partition_indexes
                     WHERE output_id > %s AND hilbert_code_64 IS NULL
                     ORDER BY output_id ASC
                     LIMIT %s
                    """,
                    (last_pk, take),
                )
            fetched = cur.fetchall()
        if not fetched:
            break

        payload: list[tuple[str, int, int, str, str]] = []
        for output_id, grid_type, grid_level, space_code, topology_code, acq_time, time_bucket in fetched:
            last_pk = str(output_id)
            center = resolve_center(str(grid_type), int(grid_level), str(space_code), topology_code)
            if center is None:
                total_skipped += 1
                continue
            ts = acq_time if acq_time is not None else time_bucket
            m64, h64, m128, h128 = safe_encode_all_sfc_codes(
                center[0], center[1], ts, grid_type, int(grid_level), time_granularity="day"
            )
            if m64 is None or h64 is None or m128 is None or h128 is None:
                total_skipped += 1
                continue
            payload.append((last_pk, m64, h64, m128, h128))
        total_updated += _apply_batch_update_text_pk(conn, "partition_indexes", "output_id", payload)
        if remaining is not None:
            remaining -= len(fetched)
        batches += 1
        if batches % 4 == 0:
            print(
                f"[partition_indexes] updated={total_updated} cache_size={len(center_cache)} elapsed={time.monotonic()-t0:.2f}s",
                flush=True,
            )

    elapsed = time.monotonic() - t0
    print(
        f"[partition_indexes] DONE updated={total_updated} skipped={total_skipped} cache_size={len(center_cache)} elapsed={elapsed:.2f}s",
        flush=True,
    )
    return {
        "table": "partition_indexes",
        "updated": total_updated,
        "skipped": total_skipped,
        "cache_size": len(center_cache),
        "elapsed_sec": round(elapsed, 2),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backfill Morton/Hilbert 64-bit & 128-bit SFC codes in openGauss")
    parser.add_argument("--env-file", default=str(REPO_ROOT / ".cube_web.env"), help="Path to .cube_web.env")
    parser.add_argument("--dsn", default=None, help="Explicit openGauss DSN override")
    parser.add_argument("--cube-batch-size", type=int, default=5000)
    parser.add_argument("--carbon-batch-size", type=int, default=10000)
    parser.add_argument("--partition-indexes-limit", type=int, default=20000, help="Max partition_indexes rows to backfill (0=skip, -1=all)")
    parser.add_argument("--partition-indexes-batch-size", type=int, default=5000)
    parser.add_argument(
        "--tables",
        nargs="+",
        default=["rs_cube_cell_fact", "rs_carbon_observation_fact", "partition_indexes"],
        choices=["rs_cube_cell_fact", "rs_carbon_observation_fact", "partition_indexes"],
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    dsn = load_dsn(Path(args.env_file), args.dsn)
    results = []
    with psycopg.connect(dsn, connect_timeout=15) as conn:
        if "rs_cube_cell_fact" in args.tables:
            results.append(backfill_cube_cell_fact(conn, batch_size=args.cube_batch_size))
        if "rs_carbon_observation_fact" in args.tables:
            results.append(backfill_carbon_observation_fact(conn, batch_size=args.carbon_batch_size))
        if "partition_indexes" in args.tables:
            results.append(
                backfill_partition_indexes(
                    conn,
                    limit=args.partition_indexes_limit,
                    batch_size=args.partition_indexes_batch_size,
                )
            )
    print("=== BACKFILL SUMMARY ===", results, flush=True)


if __name__ == "__main__":
    main()
