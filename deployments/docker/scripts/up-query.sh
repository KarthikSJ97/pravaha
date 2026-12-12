#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
bash scripts/up.sh
bash scripts/trino-write-password-db.sh
docker compose -f compose.yaml -f compose.query.yaml --profile query up -d --build "$@"
