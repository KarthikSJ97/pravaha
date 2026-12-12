#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO="$(cd "$ROOT/../.." && pwd)"
mkdir -p \
  "$REPO/data/snapshots" \
  "$REPO/data/quarantine/osm/raw" \
  "$REPO/data/quarantine/github/raw"
cd "$ROOT"
docker compose -f compose.yaml up -d --build "$@"