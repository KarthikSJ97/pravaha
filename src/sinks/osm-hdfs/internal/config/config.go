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

	WorkerEnabledMetric      string
	MetricBatchesCommitted   string
	MetricRecordsCommitted   string
	MetricLandErrorsTotal    string
	MetricConsumeErrorsTotal string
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

	return Config{
		Common:                   common,
		NormalizedTopic:          topic,
		ConsumerGroup:            group,
		WorkerEnabled:            workerEnabled,
		HDFSDevRoot:              root,
		BatchMaxRecords:          maxRec,
		BatchMaxBytes:            maxBytes,
		WorkerEnabledMetric:      metricWorker,
		MetricBatchesCommitted:   metricBatches,
		MetricRecordsCommitted:   metricRecords,
		MetricLandErrorsTotal:    metricLandErr,
		MetricConsumeErrorsTotal: metricConsumeErr,
	}, nil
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