-- Ops: latest committed spark-etl run time per output dataset (from manifests).
-- Table: hive.ops.spark_etl_runs (make query-register-etl-lineage).

SELECT
  output_layer,
  output_dataset,
  ingest_date,
  MAX(finished_at) AS last_finished_at,
  COUNT(*) AS committed_run_count
FROM hive.ops.spark_etl_runs
WHERE status = 'committed'
  AND ingest_date = '__INGEST_DATE__'
GROUP BY output_layer, output_dataset, ingest_date
ORDER BY output_layer, output_dataset;