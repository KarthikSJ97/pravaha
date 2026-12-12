#!/usr/bin/env bash
# Bounded compact of one Silver/Gold partition (ADR 0016 / 0022).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
HDFS_ROOT="${SPARK_HDFS_ROOT:-/hdfs}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
LAYER="${LAYER:?LAYER is required (silver|gold)}"
DATASET="${DATASET:?DATASET is required}"
INGEST_DATE="${INGEST_DATE:?INGEST_DATE is required (YYYY-MM-DD)}"
RUN_ID="${RUN_ID:?RUN_ID is required}"
JOB_ID="${JOB_ID:-osm-compact-apply}"
COMPOSE=(docker compose -f compose.yaml -f compose.spark.yaml --profile spark)
"${COMPOSE[@]}" up -d spark-dev spark-history

"${COMPOSE[@]}" run --rm --no-deps \
  --entrypoint /opt/spark/bin/spark-submit \
  spark-dev \
  --master "local[2]" \
  --name "${JOB_ID}-${RUN_ID}" \
  "/opt/pravaha/processing/spark/osm/compact_apply.py" \
  --hdfs-root "${HDFS_ROOT}" \
  --path-prefix "${PATH_PREFIX}" \
  --layer "${LAYER}" \
  --dataset "${DATASET}" \
  --ingest-date "${INGEST_DATE}" \
  --job-id "${JOB_ID}" \
  --run-id "${RUN_ID}"
