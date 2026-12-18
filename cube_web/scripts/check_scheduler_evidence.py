#!/usr/bin/env python3
"""Check a locally recorded #56 scheduler trace without using any network."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from cube_web.acceptance.scheduler_evidence import EvidenceError, read_evidence


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args(argv)
    try:
        result = read_evidence(args.evidence)
    except (EvidenceError, OSError, UnicodeError, json.JSONDecodeError) as exc:
        print(f"Invalid or incomplete evidence: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["observed_load_gates_pass"] and result["observed_independent_gates_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
