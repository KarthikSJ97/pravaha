#!/usr/bin/env bash
# Register Gold osm_event_counts as hive.gold.osm_event_counts (Phase 6 slice 2).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
PATH_PREFIX="${PATH_PREFIX#/}"
PATH_PREFIX="${PATH_PREFIX%/}"
# Hadoop file:// URIs cannot contain '=' outside standard partition dir names;
# hard-link Parquet into a Hive table root under _query_roots/ (same volume).
LINK_NAME="$(printf '%s' "$PATH_PREFIX" | tr '/=' '__')"
LAKE_ROOT="/storage/datalake"
TARGET_GOLD="${LAKE_ROOT}/${PATH_PREFIX}/gold/osm/event_counts"
TABLE_ROOT="${LAKE_ROOT}/_query_roots/${LINK_NAME}/gold/osm/event_counts"
EXTERNAL_LOC="file://${TABLE_ROOT}"
run_sql() {
  bash scripts/query-trino.sh --execute "$1"
}
partition_specs="$(docker compose -f compose.yaml -f compose.query.yaml --profile query exec -T trino \
  sh -c "for d in '${TARGET_GOLD}'/ingest_date=*; do [ -d \"\$d\" ] || continue; basename \"\$d\"; done" | tr -d '\r')"
if [[ -z "${partition_specs}" ]]; then
  echo "No Gold partitions under ${TARGET_GOLD}" >&2
  exit 1
fi
docker compose -f compose.yaml -f compose.query.yaml --profile query exec -T trino \
  sh -c "
    set -eu
    rm -rf '${TABLE_ROOT}'
    while IFS= read -r part; do
      [ -n \"\$part\" ] || continue
      src='${TARGET_GOLD}/'\"\$part\"
      dest='${TABLE_ROOT}/'\"\$part\"
      mkdir -p \"\$dest\"
      for f in \"\$src\"/*.parquet; do
        [ -f \"\$f\" ] || continue
        ln \"\$f\" \"\$dest/\"
      done
    done <<'PARTS'
${partition_specs}
PARTS
  "
echo "path_prefix=${PATH_PREFIX}"
echo "table_root=${TABLE_ROOT}"
echo "external_location=${EXTERNAL_LOC}"
run_sql 'CREATE SCHEMA IF NOT EXISTS hive.gold'
run_sql 'DROP TABLE IF EXISTS hive.gold.osm_event_counts'
run_sql "CREATE TABLE hive.gold.osm_event_counts (
  source varchar,
  entity_type varchar,
  operation varchar,
  event_count bigint,
  distinct_entity_count bigint,
  min_event_time varchar,
  max_event_time varchar,
  min_ingested_at varchar,
  max_ingested_at varchar,
  ingest_date varchar
)
WITH (
  format = 'PARQUET',
  partitioned_by = ARRAY['ingest_date'],
  external_location = '${EXTERNAL_LOC}'
)"
run_sql "CALL hive.system.sync_partition_metadata('gold', 'osm_event_counts', 'ADD')"