#!/usr/bin/env bash
# SHOW CATALOGS on the query-profile Trino coordinator (Phase 6 slice 1).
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
docker compose -f compose.yaml -f compose.query.yaml --profile query exec -T trino \
  trino --server https://127.0.0.1:8443 --insecure --user "${TRINO_USER}" --password --execute 'SHOW CATALOGS'
