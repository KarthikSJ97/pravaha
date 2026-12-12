#!/usr/bin/env python3
"""Sample Spark SQL over Gold osm event_counts (Phase 4 slice 5)."""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import SparkSession

_SPARK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_ROOT)

from common.paths import gold_osm_glob, lake_root  # noqa: E402

QUERY = """
SELECT
  ingest_date,
  entity_type,
  operation,
  SUM(event_count) AS event_count,
  SUM(distinct_entity_count) AS distinct_entity_count_sum
FROM osm_event_counts
GROUP BY ingest_date, entity_type, operation
ORDER BY ingest_date, event_count DESC, entity_type, operation
"""


def main() -> None:
    parser = argparse.ArgumentParser(description="Query Gold OSM event_counts.")
    parser.add_argument("--hdfs-root", default="/hdfs")
    parser.add_argument("--path-prefix", default="pravaha")
    parser.add_argument("--ingest-date", default="", help="Optional YYYY-MM-DD; default all dates")
    args = parser.parse_args()

    glob_path = gold_osm_glob(args.hdfs_root, lake_root(args.path_prefix), "event_counts", args.ingest_date)
    spark = (
        SparkSession.builder.appName("pravaha-gold-event-counts-query")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        df = spark.read.parquet(glob_path)
        df.createOrReplaceTempView("osm_event_counts")
        print(f"gold_glob={glob_path}")
        print(f"gold_query_path={glob_path}")
        result = spark.sql(QUERY)
        result.show(50, truncate=False)
        print(f"gold_query_rows={result.count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()