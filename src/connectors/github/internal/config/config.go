package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// Config is the GitHub connector process configuration (prefix PRAVAHA_).
type Config struct {
	config.Common

	ArchiveBaseURL string
	RawTopic       string
	WorkerEnabled  bool
	PollInterval   time.Duration

	WorkerEnabledMetric string
	HTTPTimeout         time.Duration
	CheckpointPath      string
}

// Load reads GitHub connector settings from the environment.
func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}

	rawTopic, err := config.RequireEnv("GITHUB_RAW_EVENTS_TOPIC")
	if err != nil {
		return Config{}, err
	}
	pollInterval, err := config.RequireDuration("GITHUB_POLL_INTERVAL")
	if err != nil {
		return Config{}, err
	}
	workerEnabled, err := config.RequireBool("GITHUB_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_GITHUB_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	httpTimeout, err := config.RequireDuration("GITHUB_HTTP_TIMEOUT")
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:              common,
		ArchiveBaseURL:      strings.TrimRight(strings.TrimSpace(config.EnvOptional("GITHUB_ARCHIVE_BASE_URL")), "/"),
		RawTopic:            rawTopic,
		WorkerEnabled:       workerEnabled,
		PollInterval:        pollInterval,
		WorkerEnabledMetric: metricWorker,
		HTTPTimeout:         httpTimeout,
		CheckpointPath:      strings.TrimSpace(config.EnvOptional("GITHUB_CHECKPOINT_PATH")),
	}

	if cfg.PollInterval <= 0 {
		return Config{}, errors.New("GITHUB_POLL_INTERVAL must be positive")
	}
	if cfg.HTTPTimeout <= 0 {
		return Config{}, errors.New("GITHUB_HTTP_TIMEOUT must be positive")
	}
	if cfg.ArchiveBaseURL != "" {
		if _, err := url.ParseRequestURI(cfg.ArchiveBaseURL); err != nil {
			return Config{}, fmt.Errorf("GITHUB_ARCHIVE_BASE_URL: %w", err)
		}
	}
	return cfg, nil
}

// WorkerConfigOK is required when the ingestion worker is enabled.
func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if c.ArchiveBaseURL == "" {
		return errors.New("GITHUB_ARCHIVE_BASE_URL is required when GITHUB_WORKER_ENABLED=true")
	}
	if c.CheckpointPath == "" {
		return errors.New("GITHUB_CHECKPOINT_PATH is required when GITHUB_WORKER_ENABLED=true")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required when GITHUB_WORKER_ENABLED=true")
	}
	return nil
}