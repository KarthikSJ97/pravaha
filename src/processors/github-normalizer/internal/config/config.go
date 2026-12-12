package config

import (
	"errors"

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

	return Config{
		Common:                 common,
		RawInputTopic:          rawIn,
		NormalizedOutTopic:     normOut,
		ConsumerGroup:          group,
		WorkerEnabled:          workerEnabled,
		WorkerEnabledMetric:    metricWorker,
		MetricRawMessagesTotal: metricRaw,
	}, nil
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
	return nil
}
