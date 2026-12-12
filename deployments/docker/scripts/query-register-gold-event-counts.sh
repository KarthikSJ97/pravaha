#!/usr/bin/env bash
# Register Gold osm_event_counts as hive.gold.osm_event_counts (Phase 6 slice 2).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export QUERY_SCHEMA=gold
export QUERY_TABLE=osm_event_counts
export LAKE_REL_PATH=gold/osm/event_counts
export COLUMN_DDL='  source varchar,
  entity_type varchar,
  operation varchar,
  event_count bigint,
  distinct_entity_count bigint,
  min_event_time varchar,
  max_event_time varchar,
  min_ingested_at varchar,
  max_ingested_at varchar,
  ingest_date varchar'
exec bash scripts/query-register-external-partitioned.sh