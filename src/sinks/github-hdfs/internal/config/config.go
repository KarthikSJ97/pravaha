package config

import (
	"errors"
	"strconv"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// StreamMetrics names Prometheus counters for one landing stream.
type StreamMetrics struct {
	BatchesCommitted      string
	ManifestsCommitted    string
	RecordsCommitted      string
	LandErrorsTotal       string
	ConsumeErrorsTotal    string
	CheckpointSkipTotal   string
	CheckpointErrorsTotal string
	QuarantineTotal       string
}

// StreamConfig is one Kafka→HDFS consumer (normalized or raw).
type StreamConfig struct {
	Topic          string
	ConsumerGroup  string
	CheckpointPath string
	QuarantinePath string
	Metrics        StreamMetrics
}

// Config for the GitHub HDFS sink (prefix PRAVAHA_).
type Config struct {
	config.Common

	WorkerEnabled     bool
	HDFSDevRoot       string
	BatchMaxRecords   int
	BatchMaxBytes     int
	QuarantineMaxBytes int

	WorkerEnabledMetric string
	HDFSPathPrefix      string

	Normalized StreamConfig
	Raw        StreamConfig

	IngestionMode string
	ReplayRunID   string
}

// Load reads GitHub HDFS sink settings from the environment.
func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}
	workerEnabled, err := config.RequireBool("GITHUB_HDFS_SINK_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	root, err := config.RequireEnv("HDFS_DEV_ROOT")
	if err != nil {
		return Config{}, err
	}
	maxRec, err := requireInt("GITHUB_HDFS_SINK_BATCH_MAX_RECORDS")
	if err != nil {
		return Config{}, err
	}
	maxBytes, err := requireInt("GITHUB_HDFS_SINK_BATCH_MAX_BYTES")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_GITHUB_HDFS_SINK_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	maxQuarantine, err := requireInt("QUARANTINE_MAX_PAYLOAD_BYTES")
	if err != nil {
		return Config{}, err
	}

	norm, err := loadStream(
		"GITHUB_HDFS_SINK_NORMALIZED_TOPIC",
		"GITHUB_HDFS_SINK_NORMALIZED_CONSUMER_GROUP",
		"GITHUB_HDFS_SINK_NORMALIZED_CHECKPOINT_PATH",
		"GITHUB_HDFS_SINK_NORMALIZED_QUARANTINE_PATH",
		"METRIC_GITHUB_HDFS_SINK_NORMALIZED",
	)
	if err != nil {
		return Config{}, err
	}
	raw, err := loadStream(
		"GITHUB_HDFS_SINK_RAW_TOPIC",
		"GITHUB_HDFS_SINK_RAW_CONSUMER_GROUP",
		"GITHUB_HDFS_SINK_RAW_CHECKPOINT_PATH",
		"GITHUB_HDFS_SINK_RAW_QUARANTINE_PATH",
		"METRIC_GITHUB_HDFS_SINK_RAW",
	)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:              common,
		WorkerEnabled:       workerEnabled,
		HDFSDevRoot:         root,
		BatchMaxRecords:     maxRec,
		BatchMaxBytes:       maxBytes,
		QuarantineMaxBytes:  maxQuarantine,
		WorkerEnabledMetric: metricWorker,
		HDFSPathPrefix:      strings.TrimSpace(config.EnvOptional("GITHUB_HDFS_SINK_PATH_PREFIX")),
		Normalized:          norm,
		Raw:                 raw,
	}
	if err := applyIngestionProfile(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func loadStream(topicKey, groupKey, ckptKey, quarantineKey, metricPrefix string) (StreamConfig, error) {
	topic, err := config.RequireEnv(topicKey)
	if err != nil {
		return StreamConfig{}, err
	}
	group, err := config.RequireEnv(groupKey)
	if err != nil {
		return StreamConfig{}, err
	}
	metrics, err := loadStreamMetrics(metricPrefix)
	if err != nil {
		return StreamConfig{}, err
	}
	return StreamConfig{
		Topic:          topic,
		ConsumerGroup:  group,
		CheckpointPath: strings.TrimSpace(config.EnvOptional(ckptKey)),
		QuarantinePath: strings.TrimSpace(config.EnvOptional(quarantineKey)),
		Metrics:        metrics,
	}, nil
}

func loadStreamMetrics(prefix string) (StreamMetrics, error) {
	req := func(suffix string) (string, error) {
		return config.RequireEnv(prefix + suffix)
	}
	batches, err := req("_BATCHES_COMMITTED_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	manifests, err := req("_MANIFESTS_COMMITTED_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	records, err := req("_RECORDS_COMMITTED_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	landErr, err := req("_LAND_ERRORS_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	consumeErr, err := req("_CONSUME_ERRORS_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	ckptSkip, err := req("_CHECKPOINT_SKIP_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	ckptErr, err := req("_CHECKPOINT_ERRORS_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	quarantine, err := req("_QUARANTINE_TOTAL")
	if err != nil {
		return StreamMetrics{}, err
	}
	return StreamMetrics{
		BatchesCommitted:      batches,
		ManifestsCommitted:    manifests,
		RecordsCommitted:      records,
		LandErrorsTotal:       landErr,
		ConsumeErrorsTotal:    consumeErr,
		CheckpointSkipTotal:   ckptSkip,
		CheckpointErrorsTotal: ckptErr,
		QuarantineTotal:       quarantine,
	}, nil
}

// WorkerConfigOK validates settings when the consume loop is enabled.
func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required when GITHUB_HDFS_SINK_WORKER_ENABLED=true")
	}
	if strings.TrimSpace(c.HDFSDevRoot) == "" {
		return errors.New("HDFS_DEV_ROOT is required when worker enabled")
	}
	for _, s := range []struct {
		name string
		sc   StreamConfig
	}{
		{"normalized", c.Normalized},
		{"raw", c.Raw},
	} {
		if s.sc.CheckpointPath == "" {
			return errors.New("GITHUB_HDFS_SINK_" + strings.ToUpper(s.name) + "_CHECKPOINT_PATH is required when worker enabled")
		}
		if s.sc.QuarantinePath == "" {
			return errors.New("GITHUB_HDFS_SINK_" + strings.ToUpper(s.name) + "_QUARANTINE_PATH is required when worker enabled")
		}
	}
	return nil
}

func requireInt(key string) (int, error) {
	v, err := config.RequireEnv(key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, err
	}
	return n, nil
}