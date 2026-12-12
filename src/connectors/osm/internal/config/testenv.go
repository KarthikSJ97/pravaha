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
}