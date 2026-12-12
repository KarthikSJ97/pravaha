package config

import (
	"errors"
	"strconv"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// Config is the GitHub normalizer process configuration (prefix PRAVAHA_).
type Config struct {
	config.Common

	RawInputTopic      string
	NormalizedOutTopic string
	ConsumerGroup      string
	WorkerEnabled      bool

	WorkerEnabledMetric    string
	MetricRawMessagesTotal string

	KafkaClientID              string
	KafkaRequiredAcks          string
	MetricEventsPublishedTotal string
	MetricPublishErrorsTotal   string
	MetricParseErrorsTotal     string

	CheckpointPath              string
	QuarantinePath              string
	QuarantineMaxPayloadBytes   int
	MetricCheckpointSkipTotal   string
	MetricCheckpointErrorsTotal string
	MetricQuarantineTotal       string

	IngestionMode string
	ReplayRunID   string
}

// Load reads GitHub normalizer settings from the environment.
func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}
	rawIn, err := config.RequireEnv("GITHUB_NORMALIZER_RAW_TOPIC")
	if err != nil {
		return Config{}, err
	}
	normOut, err := config.RequireEnv("GITHUB_NORMALIZED_TOPIC")
	if err != nil {
		return Config{}, err
	}
	group, err := config.RequireEnv("GITHUB_NORMALIZER_CONSUMER_GROUP")
	if err != nil {
		return Config{}, err
	}
	workerEnabled, err := config.RequireBool("GITHUB_NORMALIZER_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	metricRaw, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_RAW_MESSAGES_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricEvents, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_EVENTS_PUBLISHED_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricPubErr, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_PUBLISH_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricParseErr, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_PARSE_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	kafkaClientID, err := config.RequireEnv("GITHUB_NORMALIZER_KAFKA_CLIENT_ID")
	if err != nil {
		return Config{}, err
	}
	kafkaAcks, err := config.RequireEnv("GITHUB_NORMALIZER_KAFKA_REQUIRED_ACKS")
	if err != nil {
		return Config{}, err
	}
	if _, err := ParseKafkaRequiredAcks(kafkaAcks); err != nil {
		return Config{}, err
	}
	metricCkptSkip, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_CHECKPOINT_SKIP_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricCkptErr, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_CHECKPOINT_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricQuarantine, err := config.RequireEnv("METRIC_GITHUB_NORMALIZER_QUARANTINE_TOTAL")
	if err != nil {
		return Config{}, err
	}
	maxQuarantinePayload, err := requireInt("QUARANTINE_MAX_PAYLOAD_BYTES")
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:                      common,
		RawInputTopic:               rawIn,
		NormalizedOutTopic:          normOut,
		ConsumerGroup:               group,
		WorkerEnabled:               workerEnabled,
		WorkerEnabledMetric:         metricWorker,
		MetricRawMessagesTotal:      metricRaw,
		MetricEventsPublishedTotal:  metricEvents,
		MetricPublishErrorsTotal:    metricPubErr,
		MetricParseErrorsTotal:      metricParseErr,
		KafkaClientID:               kafkaClientID,
		KafkaRequiredAcks:           kafkaAcks,
		CheckpointPath:              strings.TrimSpace(config.EnvOptional("GITHUB_NORMALIZER_CHECKPOINT_PATH")),
		QuarantinePath:              strings.TrimSpace(config.EnvOptional("GITHUB_NORMALIZER_QUARANTINE_PATH")),
		QuarantineMaxPayloadBytes:   maxQuarantinePayload,
		MetricCheckpointSkipTotal:   metricCkptSkip,
		MetricCheckpointErrorsTotal: metricCkptErr,
		MetricQuarantineTotal:       metricQuarantine,
	}
	if err := applyIngestionProfile(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// WorkerConfigOK validates settings when the consume loop is enabled.
func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required when GITHUB_NORMALIZER_WORKER_ENABLED=true")
	}
	if c.RawInputTopic == "" {
		return errors.New("GITHUB_NORMALIZER_RAW_TOPIC is required when worker enabled")
	}
	if c.ConsumerGroup == "" {
		return errors.New("GITHUB_NORMALIZER_CONSUMER_GROUP is required when worker enabled")
	}
	if c.NormalizedOutTopic == "" {
		return errors.New("GITHUB_NORMALIZED_TOPIC is required when worker enabled")
	}
	if c.CheckpointPath == "" {
		return errors.New("GITHUB_NORMALIZER_CHECKPOINT_PATH is required when GITHUB_NORMALIZER_WORKER_ENABLED=true")
	}
	if c.QuarantinePath == "" {
		return errors.New("GITHUB_NORMALIZER_QUARANTINE_PATH is required when GITHUB_NORMALIZER_WORKER_ENABLED=true")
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
