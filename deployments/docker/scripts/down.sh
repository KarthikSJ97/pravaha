#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose \
  -f compose.yaml \
  -f compose.hdfs.yaml \
  -f compose.spark.yaml \
  -f compose.cadence.yaml \
  --profile hdfs --profile spark --profile cadence \
  down "$@"
