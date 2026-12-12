#!/usr/bin/env python3
"""Bounded delete of original Silver/Gold parts after compact (ADR 0022)."""
from __future__ import annotations

import argparse
import os
import sys

_SPARK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_ROOT)

from common.compact_apply import partition_abs  # noqa: E402
from common.paths import lake_root  # noqa: E402
from common.retain import MAX_FILES_DEFAULT, delete_files, eligible_originals, plan_deletes  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Dry-run or apply bounded deletion of original part-NNNN after compact."
    )
    parser.add_argument("--hdfs-root", default="/hdfs")
    parser.add_argument("--path-prefix", default="pravaha")
    parser.add_argument("--layer", required=True, choices=["silver", "gold"])
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--ingest-date", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--max-files", type=int, default=MAX_FILES_DEFAULT)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Delete eligible originals (default is dry-run)",
    )
    args = parser.parse_args()
    if args.layer not in ("silver", "gold"):
        print("retention refuses bronze/raw; layer must be silver or gold", file=sys.stderr)
        sys.exit(2)

    prefix = lake_root(args.path_prefix)
    part = partition_abs(args.hdfs_root, prefix, args.layer, args.dataset, args.ingest_date.strip())
    eligible = eligible_originals(part)
    planned = plan_deletes(part, max_files=args.max_files)
    deleted = 0
    if args.apply:
        deleted = delete_files(planned)

    print(f"run_id={args.run_id}")
    print(f"path_prefix={prefix}")
    print(f"layer={args.layer}")
    print(f"dataset={args.dataset}")
    print(f"ingest_date={args.ingest_date.strip()}")
    print(f"partition={part}")
    print(f"eligible_count={len(eligible)}")
    print(f"planned_count={len(planned)}")
    print(f"max_files={args.max_files}")
    print(f"apply={'true' if args.apply else 'false'}")
    print(f"files_deleted={deleted}")
    print(f"idempotent_skip={'true' if not eligible else 'false'}")
    for path in planned:
        print(f"target={os.path.basename(path)}")
    if not os.path.isdir(part):
        print(f"partition missing: {part}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
