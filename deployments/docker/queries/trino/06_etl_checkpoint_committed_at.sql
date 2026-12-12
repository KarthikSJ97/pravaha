-- Ops: partition freshness from processing checkpoint committed_at (ADR 0015).
-- Table: hive.ops.spark_etl_checkpoint_outputs

SELECT
  job_id,
  dataset,
  ingest_date,
  MAX(committed_at) AS last_committed_at,
  COUNT(*) AS output_parts
FROM hive.ops.spark_etl_checkpoint_outputs
WHERE ingest_date = '__INGEST_DATE__'
GROUP BY job_id, dataset, ingest_date
ORDER BY job_id, dataset;