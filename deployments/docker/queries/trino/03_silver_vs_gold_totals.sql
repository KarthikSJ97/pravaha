-- Compare Silver row count vs Gold summed event_count for one ingest_date.
-- Gold may exceed Silver when multiple Gold parts exist (sum event_count across parts).

SELECT
  '__INGEST_DATE__' AS ingest_date,
  (SELECT COUNT(*)
   FROM hive.silver.osm_normalized_events
   WHERE ingest_date = '__INGEST_DATE__') AS silver_envelope_rows,
  (SELECT COALESCE(SUM(event_count), 0)
   FROM hive.gold.osm_event_counts
   WHERE ingest_date = '__INGEST_DATE__') AS gold_event_count_sum;