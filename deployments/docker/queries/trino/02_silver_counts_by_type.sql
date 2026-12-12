-- Silver: envelope row counts by primitive type and operation (one partition).
-- Tables: hive.silver.osm_normalized_events

SELECT
  ingest_date,
  entity_type,
  operation,
  COUNT(*) AS event_count
FROM hive.silver.osm_normalized_events
WHERE ingest_date = '__INGEST_DATE__'
GROUP BY ingest_date, entity_type, operation
ORDER BY event_count DESC, entity_type, operation;