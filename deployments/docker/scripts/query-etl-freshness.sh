#!/usr/bin/env bash
# Latest committed spark-etl run per output dataset (Phase 6 slice 5).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
INGEST_DATE="${INGEST_DATE:-2026-12-12}"
SQL="SELECT
  output_layer,
  output_dataset,
  ingest_date,
  MAX(finished_at) AS last_finished_at,
  COUNT(*) AS committed_runs
FROM hive.ops.spark_etl_runs
WHERE status = 'committed'
  AND ingest_date = '${INGEST_DATE}'
GROUP BY output_layer, output_dataset, ingest_date
ORDER BY output_layer, output_dataset"
bash scripts/query-trino.sh --execute "$SQL"