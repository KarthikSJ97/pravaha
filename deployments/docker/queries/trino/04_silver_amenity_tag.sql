-- Silver: rows where OSM payload carries an amenity tag (replay fixture dependent).
-- Demonstrates struct field access; may return zero rows on other datasets.

SELECT
  ingest_date,
  entity_type,
  entity_id,
  operation,
  payload.tags.amenity AS amenity
FROM hive.silver.osm_normalized_events
WHERE ingest_date = '__INGEST_DATE__'
  AND payload.tags.amenity IS NOT NULL
ORDER BY entity_id
LIMIT 20;