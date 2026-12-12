package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

// SetTestEnv applies GitHub HDFS sink PRAVAHA_* variables for unit tests.
func SetTestEnv(t *testing.T) {
	t.Helper()
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_WORKER_ENABLED", "false")
	t.Setenv("PRAVAHA_HDFS_DEV_ROOT", "/tmp/hdfs-test")
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_BATCH_MAX_RECORDS", "100")
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_BATCH_MAX_BYTES", "1048576")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_WORKER_ENABLED", "pravaha_github_hdfs_sink_worker_enabled")
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_NORMALIZED_TOPIC", kafkatopics.GitHubNormalizedEvents)
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_NORMALIZED_CONSUMER_GROUP", "pravaha-github-hdfs-sink-normalized-test")
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_RAW_TOPIC", kafkatopics.GitHubRawEvents)
	t.Setenv("PRAVAHA_GITHUB_HDFS_SINK_RAW_CONSUMER_GROUP", "pravaha-github-hdfs-sink-raw-test")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_BATCHES_COMMITTED_TOTAL", "norm_batches")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_MANIFESTS_COMMITTED_TOTAL", "norm_manifests")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_RECORDS_COMMITTED_TOTAL", "norm_records")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_LAND_ERRORS_TOTAL", "norm_land_err")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_CONSUME_ERRORS_TOTAL", "norm_consume_err")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_CHECKPOINT_SKIP_TOTAL", "norm_ckpt_skip")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_CHECKPOINT_ERRORS_TOTAL", "norm_ckpt_err")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_NORMALIZED_QUARANTINE_TOTAL", "norm_quarantine")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_BATCHES_COMMITTED_TOTAL", "raw_batches")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_MANIFESTS_COMMITTED_TOTAL", "raw_manifests")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_RECORDS_COMMITTED_TOTAL", "raw_records")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_LAND_ERRORS_TOTAL", "raw_land_err")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_CONSUME_ERRORS_TOTAL", "raw_consume_err")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_CHECKPOINT_SKIP_TOTAL", "raw_ckpt_skip")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_CHECKPOINT_ERRORS_TOTAL", "raw_ckpt_err")
	t.Setenv("PRAVAHA_METRIC_GITHUB_HDFS_SINK_RAW_QUARANTINE_TOTAL", "raw_quarantine")
	t.Setenv("PRAVAHA_QUARANTINE_MAX_PAYLOAD_BYTES", "1048576")
}