package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_SERVICE_NAME", "cadence-worker")
	t.Setenv("PRAVAHA_HTTP_ADDR", ":8080")
	t.Setenv("PRAVAHA_CADENCE_HOST", "localhost")
	t.Setenv("PRAVAHA_CADENCE_PORT", "17933")
	t.Setenv("PRAVAHA_CADENCE_DOMAIN", "pravaha")
	t.Setenv("PRAVAHA_CADENCE_TASK_LIST", "pravaha-lifecycle")
	t.Setenv("PRAVAHA_CADENCE_CLIENT_NAME", "pravaha-cadence-worker")
	t.Setenv("PRAVAHA_CADENCE_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_CADENCE_MAX_CONCURRENT_ACTIVITIES", "10")
	t.Setenv("PRAVAHA_METRIC_CADENCE_WORKER_ENABLED", "pravaha_cadence_worker_enabled")
}
