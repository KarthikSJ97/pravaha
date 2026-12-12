#!/usr/bin/env bash
# Spark local-mode OSM silver→gold event_counts on the hdfs-data volume.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
HDFS_ROOT="${SPARK_HDFS_ROOT:-/hdfs}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
INGEST_DATE="${INGEST_DATE:?INGEST_DATE is required (YYYY-MM-DD)}"
JOB_ID="${JOB_ID:-osm-silver-to-gold}"
RUN_ID="${RUN_ID:?RUN_ID is required}"
COMPOSE=(docker compose -f compose.yaml -f compose.spark.yaml --profile spark)
"${COMPOSE[@]}" up -d spark-dev spark-history

"${COMPOSE[@]}" run --rm --no-deps \
  --entrypoint /opt/spark/bin/spark-submit \
  spark-dev \
  --master "local[2]" \
  --name "${JOB_ID}-${RUN_ID}" \
  "/opt/pravaha/processing/spark/osm/silver_to_gold.py" \
  --hdfs-root "${HDFS_ROOT}" \
  --path-prefix "${PATH_PREFIX}" \
  --ingest-date "${INGEST_DATE}" \
  --job-id "${JOB_ID}" \
  --run-id "${RUN_ID}"
