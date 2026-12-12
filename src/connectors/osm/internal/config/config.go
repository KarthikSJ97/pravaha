package config

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// Config is the OSM connector process configuration (prefix PRAVAHA_).
type Config struct {
	config.Common

	ReplicationBaseURL  string
	RawTopic            string
	WorkerEnabled       bool
	PollInterval        time.Duration
	WorkerEnabledMetric string
}

func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}

	rawTopic, err := config.RequireEnv("OSM_RAW_TOPIC")
	if err != nil {
		return Config{}, err
	}
	pollInterval, err := config.RequireDuration("OSM_POLL_INTERVAL")
	if err != nil {
		return Config{}, err
	}
	workerEnabled, err := config.RequireBool("OSM_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_OSM_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:              common,
		ReplicationBaseURL:  config.EnvOptional("OSM_REPLICATION_BASE_URL"),
		RawTopic:            rawTopic,
		WorkerEnabled:       workerEnabled,
		PollInterval:        pollInterval,
		WorkerEnabledMetric: metricWorker,
	}

	if cfg.PollInterval <= 0 {
		return Config{}, errors.New("OSM_POLL_INTERVAL must be positive")
	}
	if cfg.ReplicationBaseURL != "" {
		if _, err := url.ParseRequestURI(cfg.ReplicationBaseURL); err != nil {
			return Config{}, fmt.Errorf("OSM_REPLICATION_BASE_URL: %w", err)
		}
	}
	return cfg, nil
}

// WorkerConfigOK is required when the ingestion worker is enabled (slice 3+ fetches).
func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if c.ReplicationBaseURL == "" {
		return errors.New("OSM_REPLICATION_BASE_URL is required when OSM_WORKER_ENABLED=true")
	}
	return nil
}