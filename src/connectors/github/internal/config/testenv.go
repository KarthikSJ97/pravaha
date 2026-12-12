package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

// SetTestEnv applies GitHub connector PRAVAHA_* variables for unit tests.
func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_GITHUB_RAW_EVENTS_TOPIC", kafkatopics.GitHubRawEvents)
	t.Setenv("PRAVAHA_GITHUB_POLL_INTERVAL", "300s")
	t.Setenv("PRAVAHA_GITHUB_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_METRIC_GITHUB_WORKER_ENABLED", "pravaha_github_worker_enabled")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_BASE_URL", "")
	t.Setenv("PRAVAHA_GITHUB_HTTP_TIMEOUT", "120s")
	t.Setenv("PRAVAHA_GITHUB_CHECKPOINT_PATH", "")
}