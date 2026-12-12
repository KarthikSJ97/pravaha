#!/usr/bin/env bash
# Spark local-mode read of Bronze NDJSON on the hdfs-data volume.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
HDFS_ROOT="${SPARK_HDFS_ROOT:-/hdfs}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
COMPOSE=(docker compose -f compose.yaml -f compose.spark.yaml --profile spark)
"${COMPOSE[@]}" up -d spark-dev spark-history

"${COMPOSE[@]}" run --rm --no-deps \
  --entrypoint /opt/spark/bin/spark-submit \
  spark-dev \
  --master "local[2]" \
  --name bronze-read-dry-run \
  "/opt/pravaha/processing/spark/osm/bronze_read_dry_run.py" \
  --hdfs-root "${HDFS_ROOT}" \
  --path-prefix "${PATH_PREFIX}"