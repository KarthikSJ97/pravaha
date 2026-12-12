package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_REPLAY_RUN_ID", "test-run")
	t.Setenv("PRAVAHA_REPLAY_DATASET_MANIFEST_PATH", "/tmp/manifest.json")
	t.Setenv("PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_REPLAY_MESSAGES_PER_SECOND", "10")
	t.Setenv("PRAVAHA_REPLAY_SPEED_MULTIPLIER", "1")
	t.Setenv("PRAVAHA_REPLAY_TOPIC_PARTITIONS", "6")
	t.Setenv("PRAVAHA_REPLAY_TOPIC_REPLICATION_FACTOR", "1")
	t.Setenv("PRAVAHA_REPLAY_KAFKA_REQUIRED_ACKS", "1")
	t.Setenv("PRAVAHA_REPLAY_KAFKA_CLIENT_ID", "replay-runner-test")
	t.Setenv("PRAVAHA_METRIC_REPLAY_RUNNER_WORKER_ENABLED", "pravaha_replay_runner_worker_enabled")
	t.Setenv("PRAVAHA_METRIC_REPLAY_RUNNER_MESSAGES_PUBLISHED_TOTAL", "pravaha_replay_runner_messages_published_total")
	t.Setenv("PRAVAHA_METRIC_REPLAY_RUNNER_PUBLISH_ERRORS_TOTAL", "pravaha_replay_runner_publish_errors_total")
	t.Setenv("PRAVAHA_SERVICE_NAME", "replay-runner")
	t.Setenv("PRAVAHA_HTTP_ADDR", ":8080")
}