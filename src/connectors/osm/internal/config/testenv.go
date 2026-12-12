package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// SetTestEnv applies OSM connector PRAVAHA_* variables for unit tests.
func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_OSM_RAW_TOPIC", "pravaha.osm.raw.replication")
	t.Setenv("PRAVAHA_OSM_POLL_INTERVAL", "60s")
	t.Setenv("PRAVAHA_OSM_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_METRIC_OSM_WORKER_ENABLED", "pravaha_osm_worker_enabled")
	t.Setenv("PRAVAHA_OSM_REPLICATION_BASE_URL", "")
	t.Setenv("PRAVAHA_OSM_HTTP_TIMEOUT", "30s")
	t.Setenv("PRAVAHA_OSM_FETCH_MAX_ATTEMPTS", "5")
	t.Setenv("PRAVAHA_OSM_FETCH_RETRY_BASE_DELAY", "1s")
	t.Setenv("PRAVAHA_OSM_REPLICATION_MAX_BATCH", "32")
	t.Setenv("PRAVAHA_OSM_REPLICATION_TAIL_ON_START", "true")
	t.Setenv("PRAVAHA_OSM_REPLICATION_START_SEQUENCE", "")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_LAST_SEQUENCE", "pravaha_osm_replication_last_sequence")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_FETCH_TOTAL", "pravaha_osm_replication_fetch_total")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_FETCH_ERRORS_TOTAL", "pravaha_osm_replication_fetch_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_REPLICATION_GAP_TOTAL", "pravaha_osm_replication_gap_total")
	t.Setenv("PRAVAHA_OSM_CHECKPOINT_PATH", "")
	t.Setenv("PRAVAHA_OSM_KAFKA_CLIENT_ID", "osm-connector-test")
	t.Setenv("PRAVAHA_OSM_KAFKA_REQUIRED_ACKS", "1")
	t.Setenv("PRAVAHA_METRIC_OSM_KAFKA_PUBLISH_TOTAL", "pravaha_osm_kafka_publish_total")
	t.Setenv("PRAVAHA_METRIC_OSM_KAFKA_PUBLISH_ERRORS_TOTAL", "pravaha_osm_kafka_publish_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_CHECKPOINT_SEQUENCE", "pravaha_osm_checkpoint_sequence")
}