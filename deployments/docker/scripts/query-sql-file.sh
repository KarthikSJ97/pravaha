#!/usr/bin/env bash
# Run a Trino SQL file from deployments/docker/queries/ (Phase 6 slice 4).
# Usage: INGEST_DATE=2026-12-12 bash query-sql-file.sh trino/01_gold_counts_by_type.sql [--explain]
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
REL="${1:?sql file under queries/ (e.g. trino/01_gold_counts_by_type.sql)}"
MODE="${2:-}"
INGEST_DATE="${INGEST_DATE:-2026-12-12}"
FILE="queries/${REL}"
[[ -f "$FILE" ]] || { echo "missing $FILE" >&2; exit 1; }
SQL="$(sed "s/__INGEST_DATE__/${INGEST_DATE}/g" "$FILE" \
  | grep -v '^[[:space:]]*--' \
  | tr '\n' ' ' \
  | sed -e 's/[[:space:]]\+/ /g' -e 's/^ //' -e 's/ $//' -e 's/;$//')"
if [[ "$MODE" == "--explain" ]]; then
  SQL="EXPLAIN (FORMAT TEXT) ${SQL}"
else
  SQL="${SQL};"
fi
echo "# ${REL}"
bash scripts/query-trino.sh --execute "$SQL"