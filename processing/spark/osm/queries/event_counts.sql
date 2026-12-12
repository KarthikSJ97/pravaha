-- Sample query: OSM Gold event_counts (entity_type × operation per ingest_date).
-- Path: <hdfs_root>/<prefix>/gold/osm/event_counts/ingest_date=*/part-*.parquet
--
-- Spark:
--   df = spark.read.parquet("/hdfs/pravaha/gold/osm/event_counts/ingest_date=*/part-*.parquet")
--   df.createOrReplaceTempView("osm_event_counts")

SELECT
  ingest_date,
  entity_type,
  operation,
  SUM(event_count) AS event_count
FROM osm_event_counts
GROUP BY ingest_date, entity_type, operation
ORDER BY ingest_date, event_count DESC, entity_type, operation;
