#!/usr/bin/env bash
# Inventory Silver/Gold Parquet sizes on hdfs-data (no compact rewrite; ADR 0016).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
HDFS_ROOT="${SPARK_HDFS_ROOT:-/hdfs}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
LAYER="${LAYER:-all}"
COMPOSE=(docker compose -f compose.yaml -f compose.spark.yaml --profile spark)
"${COMPOSE[@]}" up -d spark-dev

"${COMPOSE[@]}" run --rm --no-deps \
  --entrypoint python3 \
  spark-dev \
  "/opt/pravaha/processing/spark/osm/compact_inventory.py" \
  --hdfs-root "${HDFS_ROOT}" \
  --path-prefix "${PATH_PREFIX}" \
  --layer "${LAYER}"
