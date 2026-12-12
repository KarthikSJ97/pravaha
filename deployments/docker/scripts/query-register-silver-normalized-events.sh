#!/usr/bin/env bash
# Register Silver osm_normalized_events as hive.silver.osm_normalized_events (Phase 6 slice 3).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export QUERY_SCHEMA=silver
export QUERY_TABLE=osm_normalized_events
export LAKE_REL_PATH=silver/osm/normalized_events
export COLUMN_DDL='  schema_version bigint,
  source varchar,
  source_event_id varchar,
  source_cursor varchar,
  entity_type varchar,
  entity_id varchar,
  operation varchar,
  ingested_at varchar,
  payload_format varchar,
  replay_run_id varchar,
  payload row(
    change_action varchar,
    object_id varchar,
    object_version varchar,
    primitive varchar,
    raw_xml varchar,
    replication_sequence bigint,
    tags row(amenity varchar)
  ),
  ingest_date varchar'
exec bash scripts/query-register-external-partitioned.sh