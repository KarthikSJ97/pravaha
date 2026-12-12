package config

import (
	"errors"
	"strconv"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// Config for the OSM normalized HDFS sink (prefix PRAVAHA_).
type Config struct {
	config.Common

	NormalizedTopic   string
	ConsumerGroup     string
	WorkerEnabled     bool
	HDFSDevRoot       string
	BatchMaxRecords   int
	BatchMaxBytes     int
	CheckpointPath            string
	QuarantinePath            string
	QuarantineMaxPayloadBytes int

	WorkerEnabledMetric           string
	MetricBatchesCommitted        string
	MetricManifestsCommitted      string
	MetricRecordsCommitted        string
	MetricLandErrorsTotal         string
	MetricConsumeErrorsTotal      string
	MetricCheckpointSkipTotal     string
	MetricCheckpointErrorsTotal string
	MetricQuarantineTotal string

	IngestionMode  string
	ReplayRunID    string
	HDFSPathPrefix string
}

func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}
	topic, err := config.RequireEnv("OSM_HDFS_SINK_NORMALIZED_TOPIC")
	if err != nil {
		return Config{}, err
	}
	group, err := config.RequireEnv("OSM_HDFS_SINK_CONSUMER_GROUP")
	if err != nil {
		return Config{}, err
	}
	workerEnabled, err := config.RequireBool("OSM_HDFS_SINK_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	root, err := config.RequireEnv("HDFS_DEV_ROOT")
	if err != nil {
		return Config{}, err
	}
	maxRec, err := requireInt("OSM_HDFS_SINK_BATCH_MAX_RECORDS")
	if err != nil {
		return Config{}, err
	}
	maxBytes, err := requireInt("OSM_HDFS_SINK_BATCH_MAX_BYTES")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	metricBatches, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_BATCHES_COMMITTED_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricRecords, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_RECORDS_COMMITTED_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricLandErr, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_LAND_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricConsumeErr, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_CONSUME_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricManifests, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_MANIFESTS_COMMITTED_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricCkptSkip, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_CHECKPOINT_SKIP_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricCkptErr, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_CHECKPOINT_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	checkpointPath := strings.TrimSpace(config.EnvOptional("OSM_HDFS_SINK_CHECKPOINT_PATH"))
	metricQuarantine, err := config.RequireEnv("METRIC_OSM_HDFS_SINK_QUARANTINE_TOTAL")
	if err != nil {
		return Config{}, err
	}
	maxQuarantinePayload, err := requireInt("QUARANTINE_MAX_PAYLOAD_BYTES")
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:                   common,
		NormalizedTopic:          topic,
		ConsumerGroup:            group,
		WorkerEnabled:            workerEnabled,
		HDFSDevRoot:              root,
		BatchMaxRecords:          maxRec,
		BatchMaxBytes:               maxBytes,
		CheckpointPath:            checkpointPath,
		QuarantinePath:            strings.TrimSpace(config.EnvOptional("OSM_HDFS_SINK_QUARANTINE_PATH")),
		QuarantineMaxPayloadBytes: maxQuarantinePayload,
		WorkerEnabledMetric:       metricWorker,
		MetricBatchesCommitted:      metricBatches,
		MetricManifestsCommitted:    metricManifests,
		MetricRecordsCommitted:      metricRecords,
		MetricLandErrorsTotal:       metricLandErr,
		MetricConsumeErrorsTotal:    metricConsumeErr,
		MetricCheckpointSkipTotal:   metricCkptSkip,
		MetricCheckpointErrorsTotal: metricCkptErr,
		MetricQuarantineTotal:       metricQuarantine,
	}
	if err := applyIngestionProfile(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required when OSM_HDFS_SINK_WORKER_ENABLED=true")
	}
	if strings.TrimSpace(c.HDFSDevRoot) == "" {
		return errors.New("HDFS_DEV_ROOT is required when worker enabled")
	}
	if c.CheckpointPath == "" {
		return errors.New("OSM_HDFS_SINK_CHECKPOINT_PATH is required when OSM_HDFS_SINK_WORKER_ENABLED=true")
	}
	if c.QuarantinePath == "" {
		return errors.New("OSM_HDFS_SINK_QUARANTINE_PATH is required when OSM_HDFS_SINK_WORKER_ENABLED=true")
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