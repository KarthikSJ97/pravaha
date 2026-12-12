-- Gold: entity_type × operation totals for one ingest_date (sum across Gold parts).
-- Tables: hive.gold.osm_event_counts
-- Replace __INGEST_DATE__ before run (make query-examples sets it).

SELECT
  ingest_date,
  entity_type,
  operation,
  SUM(event_count) AS event_count
FROM hive.gold.osm_event_counts
WHERE ingest_date = '__INGEST_DATE__'
GROUP BY ingest_date, entity_type, operation
ORDER BY event_count DESC, entity_type, operation;