#!/usr/bin/env python3
"""在 PostgreSQL 上安装 cube_project 的分区/场景域数据库结构。

来源：项目原生安装脚本 cube_web/scripts/migrate_scene_domain.py，
仅针对 PostgreSQL 的约束自动命名规则做兼容修复：
PostgreSQL 会把列级行内 CHECK 自动命名为 <表>_<列>_check，
与 DDL 中显式同名的 CONSTRAINT 冲突，此处自动去掉重复的行内 CHECK（语义不变）。
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for p in (ROOT / "cube_encoder", ROOT / "cube_split", ROOT / "cube_web"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import psycopg
from cube_split import runtime_config
from cube_web.services import partition_domain_schema as pds
from cube_web.services import scene_domain_schema as sds

REPAIRS: list[str] = []


def _strip_inline_check(stmt: str, conname: str, table: str) -> str | None:
    """删除与显式约束同名的行内 CHECK。"""
    prefix = f"{table}_"
    suffix = "_check"
    if not (conname.startswith(prefix) and conname.endswith(suffix)):
        return None
    col = conname[len(prefix):-len(suffix)]
    # 定位列定义片段：以列名开头，到下一个顶层逗号
    pattern = re.compile(r"(\n\s*" + re.escape(col) + r"\s)")
    m = pattern.search(stmt)
    if not m:
        return None
    start = m.start()
    depth = 0
    end = start
    for i in range(start + 1, len(stmt)):
        ch = stmt[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            end = i
            break
    else:
        end = len(stmt)
    segment = stmt[start:end]
    # 删除该片段内第一个 CHECK (...) 子句（括号配平）
    cm = re.search(r"\bCHECK\s*\(", segment)
    if not cm:
        return None
    i = cm.end() - 1
    depth = 0
    j = i
    while j < len(segment):
        if segment[j] == "(":
            depth += 1
        elif segment[j] == ")":
            depth -= 1
            if depth == 0:
                j += 1
                break
        j += 1
    new_segment = segment[:cm.start()] + segment[j:]
    new_segment = re.sub(r"\s{2,}", " ", new_segment)
    return stmt[:start] + new_segment + stmt[end:]


def _table_of(stmt: str) -> str:
    m = re.search(r"CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+([a-zA-Z0-9_\.]+)", stmt, re.I)
    return (m.group(1).split(".")[-1] if m else "")


def run_statements(connection, statements, label: str) -> None:
    for idx, stmt in enumerate(statements):
        table = _table_of(stmt)
        for _attempt in range(6):
            try:
                with connection.transaction():   # 已有事务时创建 SAVEPOINT
                    connection.execute(stmt)
                break
            except psycopg.errors.DuplicateObject as exc:
                msg = str(exc)
                m = re.search(r'constraint "([^"]+)" already exists', msg)
                if not m or not table:
                    raise
                fixed = _strip_inline_check(stmt, m.group(1), table)
                if fixed is None or fixed == stmt:
                    raise
                stmt = fixed
                REPAIRS.append(f"{label}[{idx}] 去重行内约束 {m.group(1)}")
        connection.commit()
    print(f"{label}: 执行 {len(statements)} 条语句，修复 {len(REPAIRS)} 处")


def main() -> int:
    dsn = runtime_config.require_postgres_dsn()
    with psycopg.connect(dsn, client_encoding="UTF8") as conn:
        # 1) 调度器基础表 + 分区域（复用项目自身的 install 流程，只替换 apply_schema）
        from cube_web.services.partition_job_store import PostgresPartitionJobStore

        def patched_apply_schema(connection, _orig=pds.apply_schema):
            run_statements(connection, pds.schema_statements(), "partition_domain")

        pds.apply_schema = patched_apply_schema  # type: ignore[assignment]
        try:
            PostgresPartitionJobStore(dsn).ensure_schema()
            print("scheduler + partition domain: OK")
        finally:
            pds.apply_schema = pds.apply_schema  # type: ignore[assignment]

        # 2) 场景域
        with psycopg.connect(dsn, client_encoding="UTF8") as conn2:
            run_statements(conn2, sds.schema_statements(), "scene_domain")
            sds.backfill_scene_resolution_metadata(conn2, commit=False)
            sds.backfill_scene_band_unit_ids(conn2, commit=False)
            sds.split_legacy_ingest_band_units(conn2, commit=False)
            sds.backfill_partition_grid_status(conn2, commit=False)
            sds.backfill_partition_run_merge_keys(conn2, commit=False)
            sds.record_scene_domain_install(conn2, {})
            conn2.commit()
            print("scene domain: OK")

        with psycopg.connect(dsn, client_encoding="UTF8") as conn3:
            pds.assert_schema_version(conn3)
            print("partition domain schema version: OK")

    print("=== 兼容修复清单 ===")
    for item in REPAIRS:
        print(" -", item)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
