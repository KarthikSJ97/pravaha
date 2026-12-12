#!/usr/bin/env bash
# Hard-link lake Parquet into a Hive external table root and register partitions (Phase 6).
# Requires: QUERY_SCHEMA, QUERY_TABLE, LAKE_REL_PATH, COLUMN_DDL (CREATE TABLE column list).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
: "${QUERY_SCHEMA:?QUERY_SCHEMA required}"
: "${QUERY_TABLE:?QUERY_TABLE required}"
: "${LAKE_REL_PATH:?LAKE_REL_PATH required}"
: "${COLUMN_DDL:?COLUMN_DDL required}"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
PATH_PREFIX="${PATH_PREFIX#/}"
PATH_PREFIX="${PATH_PREFIX%/}"
LINK_NAME="$(printf '%s' "$PATH_PREFIX" | tr '/=' '__')"
LAKE_ROOT="/storage/datalake"
TARGET_DIR="${LAKE_ROOT}/${PATH_PREFIX}/${LAKE_REL_PATH}"
TABLE_ROOT="${LAKE_ROOT}/_query_roots/${LINK_NAME}/${LAKE_REL_PATH}"
EXTERNAL_LOC="file://${TABLE_ROOT}"
FULL_TABLE="hive.${QUERY_SCHEMA}.${QUERY_TABLE}"
run_sql() {
  bash scripts/query-trino.sh --execute "$1"
}
partition_specs="$(docker compose -f compose.yaml -f compose.query.yaml --profile query exec -T trino \
  sh -c "for d in '${TARGET_DIR}'/ingest_date=*; do [ -d \"\$d\" ] || continue; basename \"\$d\"; done" | tr -d '\r')"
if [[ -z "${partition_specs}" ]]; then
  echo "No partitions under ${TARGET_DIR}" >&2
  exit 1
fi
docker compose -f compose.yaml -f compose.query.yaml --profile query exec -T trino \
  sh -c "
    set -eu
    rm -rf '${TABLE_ROOT}'
    while IFS= read -r part; do
      [ -n \"\$part\" ] || continue
      src='${TARGET_DIR}/'\"\$part\"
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
echo "table=${FULL_TABLE}"
echo "table_root=${TABLE_ROOT}"
echo "external_location=${EXTERNAL_LOC}"
run_sql "CREATE SCHEMA IF NOT EXISTS hive.${QUERY_SCHEMA}"
run_sql "DROP TABLE IF EXISTS ${FULL_TABLE}"
run_sql "CREATE TABLE ${FULL_TABLE} (
${COLUMN_DDL}
)
WITH (
  format = 'PARQUET',
  partitioned_by = ARRAY['ingest_date'],
  external_location = '${EXTERNAL_LOC}'
)"
run_sql "CALL hive.system.sync_partition_metadata('${QUERY_SCHEMA}', '${QUERY_TABLE}', 'ADD')"