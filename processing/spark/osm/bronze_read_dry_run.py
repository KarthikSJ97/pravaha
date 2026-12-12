#!/usr/bin/env python3
"""Phase 4 slice 2: count committed Bronze envelope NDJSON via Spark (local mode)."""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession


def bronze_glob(hdfs_root: str, path_prefix: str) -> str:
    root = hdfs_root.rstrip("/")
    prefix = path_prefix.strip("/") if path_prefix.strip() else "pravaha"
    return f"{root}/{prefix}/normalized/osm/ingest_date=*/batch-*.ndjson"


def main() -> None:
    parser = argparse.ArgumentParser(description="Read Bronze OSM NDJSON batches (dry run).")
    parser.add_argument("--hdfs-root", default="/hdfs", help="HDFS dev volume mount")
    parser.add_argument(
        "--path-prefix",
        default="pravaha",
        help="Lake path prefix (e.g. pravaha or pravaha/replay/run_id=scenario-baseline)",
    )
    args = parser.parse_args()
    glob_path = bronze_glob(args.hdfs_root, args.path_prefix)

    spark = (
        SparkSession.builder.appName("pravaha-bronze-read-dry-run")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        df = spark.read.json(glob_path)
        count = df.count()
        print(f"bronze_glob={glob_path}")
        print(f"bronze_record_count={count}")
        if count == 0:
            print(
                "no bronze records found; land data with osm-hdfs-sink or replay chain first",
                file=sys.stderr,
            )
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()