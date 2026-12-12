#!/usr/bin/env bash
# Run the Trino CLI against the query-profile coordinator (Phase 6).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
env_val() {
  local key=$1
  if [[ -f .env ]]; then
    local line
    line=$(grep -E "^${key}=" .env 2>/dev/null | head -1 || true)
    [[ -n "$line" ]] && echo "${line#*=}"
  fi
}
TRINO_USER="${TRINO_USER:-$(env_val TRINO_USER)}"
TRINO_USER="${TRINO_USER:-trino}"
TRINO_PASSWORD="${TRINO_PASSWORD:-$(env_val TRINO_PASSWORD)}"
TRINO_PASSWORD="${TRINO_PASSWORD:-change-me}"
exec docker compose -f compose.yaml -f compose.query.yaml --profile query exec -T \
  -e TRINO_PASSWORD="${TRINO_PASSWORD}" trino \
  trino --server https://127.0.0.1:8443 --insecure --user "${TRINO_USER}" --password "$@"