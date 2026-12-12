#!/usr/bin/env bash
# Sample Trino SQL over registered Silver osm_normalized_events (Phase 6 slice 3).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
INGEST_DATE="${INGEST_DATE:-}"
if [[ -z "${INGEST_DATE}" ]]; then
  echo "INGEST_DATE is required (one partition per query)" >&2
  exit 1
fi
SQL="SELECT ingest_date, source, entity_type, operation, entity_id, source_event_id, ingested_at
FROM hive.silver.osm_normalized_events
WHERE ingest_date = '${INGEST_DATE}'
ORDER BY ingested_at
LIMIT 20"
bash scripts/query-trino.sh --execute "$SQL"