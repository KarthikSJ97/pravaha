#!/usr/bin/env bash
# List ingest_date partitions for hive.silver.osm_normalized_events (Phase 6 slice 3).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
bash scripts/query-trino.sh --execute 'SELECT * FROM hive.silver."osm_normalized_events$partitions" ORDER BY ingest_date'