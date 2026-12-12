package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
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

	FetchMaxAttempts    int
	FetchRetryBaseDelay time.Duration
	ArchiveMaxBatch     int
	ArchiveTailOnStart  bool
	ArchiveStartHour    *archivehour.Hour

	MetricArchiveFetchTotal        string
	MetricArchiveFetchErrorsTotal  string
	MetricArchiveLastCompletedUnix string

	KafkaClientID                   string
	KafkaRequiredAcks               string
	MetricKafkaEventsPublishedTotal string
	MetricKafkaPublishErrorsTotal   string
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
	fetchAttempts, err := requireInt("GITHUB_FETCH_MAX_ATTEMPTS")
	if err != nil {
		return Config{}, err
	}
	fetchBaseDelay, err := config.RequireDuration("GITHUB_FETCH_RETRY_BASE_DELAY")
	if err != nil {
		return Config{}, err
	}
	maxBatch, err := requireInt("GITHUB_ARCHIVE_MAX_BATCH")
	if err != nil {
		return Config{}, err
	}
	tailOnStart, err := config.RequireBool("GITHUB_ARCHIVE_TAIL_ON_START")
	if err != nil {
		return Config{}, err
	}
	metricFetch, err := config.RequireEnv("METRIC_GITHUB_ARCHIVE_FETCH_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricFetchErr, err := config.RequireEnv("METRIC_GITHUB_ARCHIVE_FETCH_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricLastHour, err := config.RequireEnv("METRIC_GITHUB_ARCHIVE_LAST_COMPLETED_UNIX")
	if err != nil {
		return Config{}, err
	}
	kafkaClientID, err := config.RequireEnv("GITHUB_KAFKA_CLIENT_ID")
	if err != nil {
		return Config{}, err
	}
	kafkaAcks, err := config.RequireEnv("GITHUB_KAFKA_REQUIRED_ACKS")
	if err != nil {
		return Config{}, err
	}
	if _, err := ParseKafkaRequiredAcks(kafkaAcks); err != nil {
		return Config{}, err
	}
	metricEvents, err := config.RequireEnv("METRIC_GITHUB_KAFKA_EVENTS_PUBLISHED_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricPublishErr, err := config.RequireEnv("METRIC_GITHUB_KAFKA_PUBLISH_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:                          common,
		ArchiveBaseURL:                  strings.TrimRight(strings.TrimSpace(config.EnvOptional("GITHUB_ARCHIVE_BASE_URL")), "/"),
		RawTopic:                        rawTopic,
		WorkerEnabled:                   workerEnabled,
		PollInterval:                    pollInterval,
		WorkerEnabledMetric:             metricWorker,
		HTTPTimeout:                     httpTimeout,
		CheckpointPath:                  strings.TrimSpace(config.EnvOptional("GITHUB_CHECKPOINT_PATH")),
		FetchMaxAttempts:                fetchAttempts,
		FetchRetryBaseDelay:             fetchBaseDelay,
		ArchiveMaxBatch:                 maxBatch,
		ArchiveTailOnStart:              tailOnStart,
		MetricArchiveFetchTotal:         metricFetch,
		MetricArchiveFetchErrorsTotal:   metricFetchErr,
		MetricArchiveLastCompletedUnix:  metricLastHour,
		KafkaClientID:                   kafkaClientID,
		KafkaRequiredAcks:               kafkaAcks,
		MetricKafkaEventsPublishedTotal: metricEvents,
		MetricKafkaPublishErrorsTotal:   metricPublishErr,
	}

	startHour, err := optionalArchiveHour("GITHUB_ARCHIVE_START_HOUR")
	if err != nil {
		return Config{}, err
	}
	cfg.ArchiveStartHour = startHour

	if cfg.PollInterval <= 0 {
		return Config{}, errors.New("GITHUB_POLL_INTERVAL must be positive")
	}
	if cfg.HTTPTimeout <= 0 {
		return Config{}, errors.New("GITHUB_HTTP_TIMEOUT must be positive")
	}
	if cfg.FetchMaxAttempts < 1 {
		return Config{}, errors.New("GITHUB_FETCH_MAX_ATTEMPTS must be >= 1")
	}
	if cfg.FetchRetryBaseDelay <= 0 {
		return Config{}, errors.New("GITHUB_FETCH_RETRY_BASE_DELAY must be positive")
	}
	if cfg.ArchiveMaxBatch < 1 {
		return Config{}, errors.New("GITHUB_ARCHIVE_MAX_BATCH must be >= 1")
	}
	if !cfg.ArchiveTailOnStart && cfg.ArchiveStartHour == nil {
		return Config{}, errors.New("GITHUB_ARCHIVE_START_HOUR is required when GITHUB_ARCHIVE_TAIL_ON_START=false")
	}
	if cfg.ArchiveBaseURL != "" {
		if _, err := url.ParseRequestURI(cfg.ArchiveBaseURL); err != nil {
			return Config{}, fmt.Errorf("GITHUB_ARCHIVE_BASE_URL: %w", err)
		}
	}
	return cfg, nil
}

func requireInt(key string) (int, error) {
	v, err := config.RequireEnv(key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("PRAVAHA_%s: %w", key, err)
	}
	return n, nil
}

func optionalArchiveHour(key string) (*archivehour.Hour, error) {
	v := strings.TrimSpace(config.EnvOptional(key))
	if v == "" {
		return nil, nil
	}
	h, err := archivehour.Parse(v)
	if err != nil {
		return nil, fmt.Errorf("PRAVAHA_%s: %w", key, err)
	}
	return &h, nil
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
