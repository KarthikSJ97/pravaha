#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
bash scripts/up.sh
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence up -d "$@"
