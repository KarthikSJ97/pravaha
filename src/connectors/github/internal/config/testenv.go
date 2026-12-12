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
	t.Setenv("PRAVAHA_GITHUB_FETCH_MAX_ATTEMPTS", "5")
	t.Setenv("PRAVAHA_GITHUB_FETCH_RETRY_BASE_DELAY", "1s")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_MAX_BATCH", "1")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_TAIL_ON_START", "true")
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_START_HOUR", "")
	t.Setenv("PRAVAHA_METRIC_GITHUB_ARCHIVE_FETCH_TOTAL", "pravaha_github_archive_fetch_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_ARCHIVE_FETCH_ERRORS_TOTAL", "pravaha_github_archive_fetch_errors_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_ARCHIVE_LAST_COMPLETED_UNIX", "pravaha_github_archive_last_completed_unix")
	t.Setenv("PRAVAHA_GITHUB_KAFKA_CLIENT_ID", "github-connector-test")
	t.Setenv("PRAVAHA_GITHUB_KAFKA_REQUIRED_ACKS", "1")
	t.Setenv("PRAVAHA_METRIC_GITHUB_KAFKA_EVENTS_PUBLISHED_TOTAL", "pravaha_github_kafka_events_published_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_KAFKA_PUBLISH_ERRORS_TOTAL", "pravaha_github_kafka_publish_errors_total")
}
