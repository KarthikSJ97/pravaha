#!/usr/bin/env bash
# SHOW CATALOGS on the query-profile Trino coordinator (Phase 6 slice 1).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
exec bash scripts/query-trino.sh --execute 'SHOW CATALOGS'
