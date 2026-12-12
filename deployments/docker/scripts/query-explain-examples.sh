#!/usr/bin/env bash
# EXPLAIN all Trino example queries (Phase 6 slice 4).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
INGEST_DATE="${INGEST_DATE:-2026-12-12}"
export INGEST_DATE
for f in queries/trino/*.sql; do
  bash scripts/query-sql-file.sh "${f#queries/}" --explain
done