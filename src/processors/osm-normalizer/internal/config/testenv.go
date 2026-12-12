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
	t.Setenv("PRAVAHA_OSM_NORMALIZER_RAW_TOPIC", kafkatopics.OSMRawReplication)
	t.Setenv("PRAVAHA_OSM_NORMALIZED_TOPIC", kafkatopics.OSMNormalizedEvents)
	t.Setenv("PRAVAHA_OSM_NORMALIZER_CONSUMER_GROUP", "pravaha-osm-normalizer-test")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_WORKER_ENABLED", "pravaha_osm_normalizer_worker_enabled")
	t.Setenv("PRAVAHA_METRIC_OSM_NORMALIZER_RAW_MESSAGES_TOTAL", "pravaha_osm_normalizer_raw_messages_total")
}