#!/usr/bin/env python3
"""Phase 4 slice 7: inventory Silver/Gold Parquet sizes. Does not compact (ADR 0016)."""
from __future__ import annotations

import argparse
import os
import sys

_SPARK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_ROOT)

from common.compact_inventory import DEFAULT_SMALL_FILE_BYTES, collect_stats  # noqa: E402
from common.paths import lake_root  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description="Inventory Silver/Gold part files (no rewrite).")
    parser.add_argument("--hdfs-root", default="/hdfs")
    parser.add_argument("--path-prefix", default="pravaha")
    parser.add_argument(
        "--layer",
        default="all",
        choices=["all", "silver", "gold"],
        help="Lake layer to scan",
    )
    parser.add_argument(
        "--small-file-bytes",
        type=int,
        default=DEFAULT_SMALL_FILE_BYTES,
        help="Files smaller than this count as small (default 1 MiB)",
    )
    parser.add_argument("--run-id", default="", help="Optional Cadence/Spark run id (printed only)")
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Not used here; compact rewrite is osm/compact_apply.py (ADR 0022)",
    )
    args = parser.parse_args()
    if args.apply:
        print("use compact_apply.py for bounded rewrite (ADR 0022); inventory only", file=sys.stderr)
        sys.exit(2)

    prefix = lake_root(args.path_prefix)
    layers = ("silver", "gold") if args.layer == "all" else (args.layer,)
    rows = collect_stats(
        args.hdfs_root, prefix, layers=layers, small_threshold=args.small_file_bytes
    )
    print(f"path_prefix={prefix}")
    if args.run_id:
        print(f"run_id={args.run_id}")
    print(f"layers={','.join(layers)}")
    print(f"small_file_threshold_bytes={args.small_file_bytes}")
    print(f"partition_count={len(rows)}")
    file_count = sum(r.file_count for r in rows)
    small = sum(r.small_file_count for r in rows)
    total = sum(r.total_bytes for r in rows)
    print(f"file_count={file_count}")
    print(f"small_file_count={small}")
    print(f"total_bytes={total}")
    for r in rows:
        print(
            f"partition layer={r.layer} dataset={r.dataset} ingest_date={r.ingest_date} "
            f"file_count={r.file_count} total_bytes={r.total_bytes} avg_bytes={r.avg_bytes} "
            f"small_file_count={r.small_file_count}"
        )
    if file_count == 0:
        print("no silver/gold parquet found; run bronze→silver (and silver→gold) first", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
