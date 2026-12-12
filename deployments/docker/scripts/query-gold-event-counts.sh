#!/usr/bin/env bash
# Sample Trino SQL over registered Gold osm_event_counts (Phase 6 slice 2).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
INGEST_DATE="${INGEST_DATE:-}"
SQL='SELECT ingest_date, entity_type, operation, SUM(event_count) AS event_count
FROM hive.gold.osm_event_counts'
if [[ -n "${INGEST_DATE}" ]]; then
  SQL="${SQL}
WHERE ingest_date = '${INGEST_DATE}'"
fi
SQL="${SQL}
GROUP BY ingest_date, entity_type, operation
ORDER BY ingest_date, event_count DESC
LIMIT 20"
bash scripts/query-trino.sh --execute "$SQL"