#!/usr/bin/env bash
# Materialize spark-etl manifests/checkpoints to CSV and register hive.ops.* (Phase 6 slice 5).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PATH_PREFIX="${PATH_PREFIX:-pravaha}"
PATH_PREFIX="${PATH_PREFIX#/}"
PATH_PREFIX="${PATH_PREFIX%/}"
LINK_NAME="$(printf '%s' "$PATH_PREFIX" | tr '/=' '__')"
LAKE_HDFS="/hdfs"
LAKE_TRINO="/storage/datalake"
OUT_HDFS="${LAKE_HDFS}/_query_roots/${LINK_NAME}/ops"
OUT_TRINO="${LAKE_TRINO}/_query_roots/${LINK_NAME}/ops"
run_sql() {
  bash scripts/query-trino.sh --execute "$1"
}
docker compose -f compose.yaml -f compose.spark.yaml --profile spark run --rm --no-deps \
  -v "${ROOT}/scripts/materialize-etl-lineage.py:/materialize-etl-lineage.py:ro" \
  spark-dev python3 /materialize-etl-lineage.py \
  --lake-root "${LAKE_HDFS}" \
  --path-prefix "${PATH_PREFIX}" \
  --out-base "${OUT_HDFS}"
echo "path_prefix=${PATH_PREFIX}"
echo "ops_root=${OUT_TRINO}"
run_sql 'CREATE SCHEMA IF NOT EXISTS hive.ops'
run_sql 'DROP TABLE IF EXISTS hive.ops.spark_etl_runs'
run_sql "CREATE TABLE hive.ops.spark_etl_runs (
  job_id varchar,
  run_id varchar,
  status varchar,
  transformation_version varchar,
  started_at varchar,
  finished_at varchar,
  input_layer varchar,
  output_layer varchar,
  output_dataset varchar,
  output_data_path varchar,
  ingest_date varchar,
  path_prefix varchar,
  input_records varchar,
  accepted varchar,
  rejected varchar,
  quarantined varchar,
  notes varchar,
  manifest_relpath varchar
)
WITH (
  format = 'CSV',
  skip_header_line_count = 1,
  external_location = 'file://${OUT_TRINO}/spark_etl_runs'
)"
run_sql 'DROP TABLE IF EXISTS hive.ops.spark_etl_checkpoint_outputs'
run_sql "CREATE TABLE hive.ops.spark_etl_checkpoint_outputs (
  job_id varchar,
  dataset varchar,
  transformation_version varchar,
  ingest_date varchar,
  part_id varchar,
  run_id varchar,
  data_path varchar,
  committed_at varchar,
  input_records varchar,
  accepted varchar,
  rejected varchar,
  quarantined varchar,
  checkpoint_relpath varchar
)
WITH (
  format = 'CSV',
  skip_header_line_count = 1,
  external_location = 'file://${OUT_TRINO}/spark_etl_checkpoint_outputs'
)"