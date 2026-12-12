#!/usr/bin/env bash
# Destructive: removes named Compose volumes for the dev profile (including
# optional HDFS / Spark / Cadence / query volumes).
set -euo pipefail
if [[ "${PRAVAHA_CONFIRM_DESTROY:-}" != "yes" ]]; then
  echo "Refusing to delete volumes. Re-run with PRAVAHA_CONFIRM_DESTROY=yes" >&2
  exit 1
fi
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose \
  -f compose.yaml \
  -f compose.hdfs.yaml \
  -f compose.spark.yaml \
  -f compose.cadence.yaml \
  -f compose.query.yaml \
  --profile hdfs --profile spark --profile cadence --profile query --profile replay \
  down -v
echo "Dev profile volumes removed."
