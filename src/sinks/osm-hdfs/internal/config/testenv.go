package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_INGESTION_MODE", "live")
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_NORMALIZED_TOPIC", kafkatopics.OSMNormalizedEvents)
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_CONSUMER_GROUP", "pravaha-osm-hdfs-sink-test")
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_HDFS_DEV_ROOT", "/hdfs")
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_BATCH_MAX_RECORDS", "1000")
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_BATCH_MAX_BYTES", "4194304")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_WORKER_ENABLED", "pravaha_osm_hdfs_sink_worker_enabled")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_BATCHES_COMMITTED_TOTAL", "pravaha_osm_hdfs_sink_batches_committed_total")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_RECORDS_COMMITTED_TOTAL", "pravaha_osm_hdfs_sink_records_committed_total")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_LAND_ERRORS_TOTAL", "pravaha_osm_hdfs_sink_land_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_CONSUME_ERRORS_TOTAL", "pravaha_osm_hdfs_sink_consume_errors_total")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_MANIFESTS_COMMITTED_TOTAL", "pravaha_osm_hdfs_sink_manifests_committed_total")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_CHECKPOINT_SKIP_TOTAL", "pravaha_osm_hdfs_sink_checkpoint_skip_total")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_CHECKPOINT_ERRORS_TOTAL", "pravaha_osm_hdfs_sink_checkpoint_errors_total")
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_CHECKPOINT_PATH", "")
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_QUARANTINE_PATH", "")
	t.Setenv("PRAVAHA_QUARANTINE_MAX_PAYLOAD_BYTES", "1048576")
	t.Setenv("PRAVAHA_METRIC_OSM_HDFS_SINK_QUARANTINE_TOTAL", "pravaha_osm_hdfs_sink_quarantine_total")
	t.Setenv("PRAVAHA_SERVICE_NAME", "osm-hdfs-sink")
	t.Setenv("PRAVAHA_HTTP_ADDR", ":8080")
}