#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
bash scripts/up.sh
docker compose -f compose.yaml --profile replay up -d --build \
  osm-normalizer-replay osm-hdfs-sink-replay \
  github-normalizer-replay github-hdfs-sink-replay "$@"