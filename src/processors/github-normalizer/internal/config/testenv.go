package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

// SetTestEnv applies GitHub normalizer PRAVAHA_* variables for unit tests.
func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_RAW_TOPIC", kafkatopics.GitHubRawEvents)
	t.Setenv("PRAVAHA_GITHUB_NORMALIZED_TOPIC", kafkatopics.GitHubNormalizedEvents)
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_CONSUMER_GROUP", "pravaha-github-normalizer-test")
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_WORKER_ENABLED", "pravaha_github_normalizer_worker_enabled")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_RAW_MESSAGES_TOTAL", "pravaha_github_normalizer_raw_messages_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_EVENTS_PUBLISHED_TOTAL", "pravaha_github_normalizer_events_published_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_PUBLISH_ERRORS_TOTAL", "pravaha_github_normalizer_publish_errors_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_PARSE_ERRORS_TOTAL", "pravaha_github_normalizer_parse_errors_total")
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_KAFKA_CLIENT_ID", "github-normalizer-test")
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_KAFKA_REQUIRED_ACKS", "1")
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_CHECKPOINT_PATH", "")
	t.Setenv("PRAVAHA_GITHUB_NORMALIZER_QUARANTINE_PATH", "")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_CHECKPOINT_SKIP_TOTAL", "pravaha_github_normalizer_checkpoint_skip_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_CHECKPOINT_ERRORS_TOTAL", "pravaha_github_normalizer_checkpoint_errors_total")
	t.Setenv("PRAVAHA_METRIC_GITHUB_NORMALIZER_QUARANTINE_TOTAL", "pravaha_github_normalizer_quarantine_total")
	t.Setenv("PRAVAHA_QUARANTINE_MAX_PAYLOAD_BYTES", "1048576")
}
