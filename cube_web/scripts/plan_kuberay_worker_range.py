#!/usr/bin/env python3
"""Read a RayCluster snapshot and print an unapplied #51 plan (no network)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from cube_web.acceptance.kuberay_plan import PlanError, plan_worker_range


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--group", required=True)
    parser.add_argument("--minimum", required=True, type=int)
    parser.add_argument("--maximum", required=True, type=int)
    parser.add_argument("--idle-seconds", required=True, type=int)
    parser.add_argument("--approved-group-pod-limit", required=True, type=int)
    parser.add_argument("--require-resource", action="append", required=True)
    parser.add_argument("--patch-only", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = plan_worker_range(
            json.loads(args.snapshot.read_text(encoding="utf-8")),
            namespace=args.namespace, name=args.name, group=args.group,
            minimum=args.minimum, maximum=args.maximum, idle_seconds=args.idle_seconds,
            approved_group_pod_limit=args.approved_group_pod_limit,
            required_resources=tuple(args.require_resource),
        )
    except (PlanError, OSError, UnicodeError, json.JSONDecodeError) as exc:
        print(f"No patch generated: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result["patch"] if args.patch_only else result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
