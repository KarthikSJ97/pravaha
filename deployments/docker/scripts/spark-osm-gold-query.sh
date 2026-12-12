#!/usr/bin/env bash
# Sample Spark SQL over Gold osm event_counts.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
HDFS_ROOT="${SPARK_HDFS_ROOT:-/hdfs}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
INGEST_DATE="${INGEST_DATE:-}"
COMPOSE=(docker compose -f compose.yaml -f compose.spark.yaml --profile spark)
"${COMPOSE[@]}" up -d spark-dev spark-history

ARGS=(--hdfs-root "${HDFS_ROOT}" --path-prefix "${PATH_PREFIX}")
if [[ -n "${INGEST_DATE}" ]]; then
  ARGS+=(--ingest-date "${INGEST_DATE}")
fi

"${COMPOSE[@]}" run --rm --no-deps \
  --entrypoint /opt/spark/bin/spark-submit \
  spark-dev \
  --master "local[2]" \
  --name gold-query \
  "/opt/pravaha/processing/spark/osm/query_gold_event_counts.py" \
  "${ARGS[@]}"
