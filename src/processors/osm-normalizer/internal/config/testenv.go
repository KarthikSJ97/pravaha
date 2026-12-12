package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

// SetTestEnv applies OSM normalizer PRAVAHA_* variables for unit tests.
func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_INGESTION_MODE", "live")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_RAW_TOPIC", kafkatopics.OSMRawReplication)
	t.Setenv("PRAVAHA_OSM_NORMALIZED_TOPIC", kafkatopics.OSMNormalizedEvents)
	t.Setenv("PRAVAHA_OSM_NORMALIZER_CONSUMER_GROUP", "pravaha-osm-normalizer-test")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_WORKER_ENABLED", "pravaha_osm_normalizer_worker_enabled")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_RAW_MESSAGES_TOTAL", "pravaha_osm_normalizer_raw_messages_total")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_EVENTS_PUBLISHED_TOTAL", "pravaha_osm_normalizer_events_published_total")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_PUBLISH_ERRORS_TOTAL", "pravaha_osm_normalizer_publish_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_PARSE_ERRORS_TOTAL", "pravaha_osm_normalizer_parse_errors_total")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_KAFKA_CLIENT_ID", "osm-normalizer")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_KAFKA_REQUIRED_ACKS", "1")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_CHECKPOINT_PATH", "")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_CHECKPOINT_SKIP_TOTAL", "pravaha_osm_normalizer_checkpoint_skip_total")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_CHECKPOINT_ERRORS_TOTAL", "pravaha_osm_normalizer_checkpoint_errors_total")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_QUARANTINE_PATH", "")
	t.Setenv("PRAVAHA_QUARANTINE_MAX_PAYLOAD_BYTES", "1048576")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_QUARANTINE_TOTAL", "pravaha_osm_normalizer_quarantine_total")
}