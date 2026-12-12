#!/usr/bin/env bash
# Bounded retention dry-run (default) or delete of original parts after compact.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
HDFS_ROOT="${SPARK_HDFS_ROOT:-/hdfs}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
LAYER="${LAYER:?LAYER is required (silver|gold)}"
DATASET="${DATASET:?DATASET is required}"
INGEST_DATE="${INGEST_DATE:?INGEST_DATE is required (YYYY-MM-DD)}"
RUN_ID="${RUN_ID:?RUN_ID is required}"
MAX_FILES="${MAX_FILES:-32}"
COMPOSE=(docker compose -f compose.yaml -f compose.spark.yaml --profile spark)
"${COMPOSE[@]}" up -d spark-dev

APPLY_FLAG=()
if [[ "${APPLY:-false}" == "true" ]]; then
  APPLY_FLAG=(--apply)
fi

"${COMPOSE[@]}" run --rm --no-deps \
  --entrypoint python3 \
  spark-dev \
  "/opt/pravaha/processing/spark/osm/retain_delete.py" \
  --hdfs-root "${HDFS_ROOT}" \
  --path-prefix "${PATH_PREFIX}" \
  --layer "${LAYER}" \
  --dataset "${DATASET}" \
  --ingest-date "${INGEST_DATE}" \
  --run-id "${RUN_ID}" \
  --max-files "${MAX_FILES}" \
  ${APPLY_FLAG[@]+"${APPLY_FLAG[@]}"}
