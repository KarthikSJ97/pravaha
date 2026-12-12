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
	t.Setenv("PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC", "pravaha.osm.raw.snapshot")
	t.Setenv("PRAVAHA_OSM_SNAPSHOT_JOB_MODE", "")
	t.Setenv("PRAVAHA_OSM_SNAPSHOT_SOURCE_URL", "")
	t.Setenv("PRAVAHA_OSM_SNAPSHOT_DATA_PATH", "")
	t.Setenv("PRAVAHA_OSM_SNAPSHOT_MANIFEST_PATH", "")
	t.Setenv("PRAVAHA_OSM_SNAPSHOT_GEOGRAPHIC_SCOPE", "")
	t.Setenv("PRAVAHA_OSM_SNAPSHOT_SKIP_IF_PRESENT", "true")
	t.Setenv("PRAVAHA_OSM_BOOTSTRAP_ALIGNMENT_PATH", "")
	t.Setenv("PRAVAHA_OSM_BOOTSTRAP_REPLICATION_SEQUENCE", "")
	t.Setenv("PRAVAHA_OSM_BOOTSTRAP_REPLICATION_STATE_TIMESTAMP", "")
	t.Setenv("PRAVAHA_OSM_BOOTSTRAP_VERIFIED", "false")
	t.Setenv("PRAVAHA_OSM_BOOTSTRAP_NOTES", "")
	t.Setenv("PRAVAHA_OSM_BOOTSTRAP_APPLY_ON_DOWNLOAD", "false")
	t.Setenv("PRAVAHA_METRIC_OSM_SNAPSHOT_DOWNLOAD_TOTAL", "pravaha_osm_snapshot_download_total")
	t.Setenv("PRAVAHA_METRIC_OSM_SNAPSHOT_DOWNLOAD_ERRORS_TOTAL", "pravaha_osm_snapshot_download_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_SNAPSHOT_DOWNLOAD_BYTES", "pravaha_osm_snapshot_download_bytes")
	t.Setenv("PRAVAHA_METRIC_OSM_BOOTSTRAP_ALIGNED", "pravaha_osm_bootstrap_aligned")
}