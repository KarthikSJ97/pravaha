package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

// Config is the OSM connector process configuration (prefix PRAVAHA_).
type Config struct {
	config.Common

	ReplicationBaseURL string
	RawTopic           string
	WorkerEnabled      bool
	PollInterval       time.Duration
	WorkerEnabledMetric string

	HTTPTimeout            time.Duration
	FetchMaxAttempts       int
	FetchRetryBaseDelay    time.Duration
	ReplicationMaxBatch    int
	ReplicationTailOnStart bool
	ReplicationStartSequence *int64

	MetricReplicationLastSequence    string
	MetricReplicationFetchTotal      string
	MetricReplicationFetchErrorsTotal string
	MetricReplicationGapTotal         string

	CheckpointPath                string
	KafkaClientID                 string
	KafkaRequiredAcks             string
	MetricKafkaPublishTotal       string
	MetricKafkaPublishErrorsTotal string
	MetricCheckpointSequence      string

	SnapshotRawTopic string
	SnapshotJobMode  string

	SnapshotSourceURL       string
	SnapshotDataPath        string
	SnapshotManifestPath    string
	SnapshotGeographicScope string
	SnapshotSkipIfPresent   bool

	BootstrapAlignmentPath        string
	BootstrapReplicationSequence  *int64
	BootstrapReplicationStateTS   string
	BootstrapVerified             bool
	BootstrapNotes                string
	BootstrapApplyOnDownload      bool

	MetricSnapshotDownloadTotal       string
	MetricSnapshotDownloadErrorsTotal string
	MetricSnapshotDownloadBytes       string
	MetricBootstrapAligned            string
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
	httpTimeout, err := config.RequireDuration("OSM_HTTP_TIMEOUT")
	if err != nil {
		return Config{}, err
	}
	fetchAttempts, err := requireInt("OSM_FETCH_MAX_ATTEMPTS")
	if err != nil {
		return Config{}, err
	}
	fetchBaseDelay, err := config.RequireDuration("OSM_FETCH_RETRY_BASE_DELAY")
	if err != nil {
		return Config{}, err
	}
	maxBatch, err := requireInt("OSM_REPLICATION_MAX_BATCH")
	if err != nil {
		return Config{}, err
	}
	tailOnStart, err := config.RequireBool("OSM_REPLICATION_TAIL_ON_START")
	if err != nil {
		return Config{}, err
	}
	metricLastSeq, err := config.RequireEnv("METRIC_OSM_REPLICATION_LAST_SEQUENCE")
	if err != nil {
		return Config{}, err
	}
	metricFetch, err := config.RequireEnv("METRIC_OSM_REPLICATION_FETCH_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricFetchErr, err := config.RequireEnv("METRIC_OSM_REPLICATION_FETCH_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricGap, err := config.RequireEnv("METRIC_OSM_REPLICATION_GAP_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricPublish, err := config.RequireEnv("METRIC_OSM_KAFKA_PUBLISH_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricPublishErr, err := config.RequireEnv("METRIC_OSM_KAFKA_PUBLISH_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricCheckpoint, err := config.RequireEnv("METRIC_OSM_CHECKPOINT_SEQUENCE")
	if err != nil {
		return Config{}, err
	}
	kafkaClientID, err := config.RequireEnv("OSM_KAFKA_CLIENT_ID")
	if err != nil {
		return Config{}, err
	}
	kafkaAcks, err := config.RequireEnv("OSM_KAFKA_REQUIRED_ACKS")
	if err != nil {
		return Config{}, err
	}
	if _, err := ParseKafkaRequiredAcks(kafkaAcks); err != nil {
		return Config{}, err
	}
	snapshotTopic, err := config.RequireEnv("OSM_RAW_SNAPSHOT_TOPIC")
	if err != nil {
		return Config{}, err
	}
	metricSnapDL, err := config.RequireEnv("METRIC_OSM_SNAPSHOT_DOWNLOAD_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricSnapDLErr, err := config.RequireEnv("METRIC_OSM_SNAPSHOT_DOWNLOAD_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricSnapBytes, err := config.RequireEnv("METRIC_OSM_SNAPSHOT_DOWNLOAD_BYTES")
	if err != nil {
		return Config{}, err
	}
	metricBootstrap, err := config.RequireEnv("METRIC_OSM_BOOTSTRAP_ALIGNED")
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Common:                       common,
		ReplicationBaseURL:         strings.TrimSpace(config.EnvOptional("OSM_REPLICATION_BASE_URL")),
		RawTopic:                     rawTopic,
		WorkerEnabled:                workerEnabled,
		PollInterval:                 pollInterval,
		WorkerEnabledMetric:          metricWorker,
		HTTPTimeout:                  httpTimeout,
		FetchMaxAttempts:             fetchAttempts,
		FetchRetryBaseDelay:          fetchBaseDelay,
		ReplicationMaxBatch:          maxBatch,
		ReplicationTailOnStart:       tailOnStart,
		MetricReplicationLastSequence:     metricLastSeq,
		MetricReplicationFetchTotal:       metricFetch,
		MetricReplicationFetchErrorsTotal: metricFetchErr,
		MetricReplicationGapTotal:         metricGap,
		CheckpointPath:                    strings.TrimSpace(config.EnvOptional("OSM_CHECKPOINT_PATH")),
		KafkaClientID:                     kafkaClientID,
		KafkaRequiredAcks:                 kafkaAcks,
		MetricKafkaPublishTotal:           metricPublish,
		MetricKafkaPublishErrorsTotal:     metricPublishErr,
		MetricCheckpointSequence:          metricCheckpoint,
		SnapshotRawTopic:                  snapshotTopic,
		SnapshotJobMode:                   strings.ToLower(strings.TrimSpace(config.EnvOptional("OSM_SNAPSHOT_JOB_MODE"))),
		SnapshotSourceURL:                 strings.TrimSpace(config.EnvOptional("OSM_SNAPSHOT_SOURCE_URL")),
		SnapshotDataPath:                  strings.TrimSpace(config.EnvOptional("OSM_SNAPSHOT_DATA_PATH")),
		SnapshotManifestPath:              strings.TrimSpace(config.EnvOptional("OSM_SNAPSHOT_MANIFEST_PATH")),
		SnapshotGeographicScope:           strings.TrimSpace(config.EnvOptional("OSM_SNAPSHOT_GEOGRAPHIC_SCOPE")),
		BootstrapAlignmentPath:            strings.TrimSpace(config.EnvOptional("OSM_BOOTSTRAP_ALIGNMENT_PATH")),
		BootstrapReplicationStateTS:       strings.TrimSpace(config.EnvOptional("OSM_BOOTSTRAP_REPLICATION_STATE_TIMESTAMP")),
		BootstrapNotes:                    strings.TrimSpace(config.EnvOptional("OSM_BOOTSTRAP_NOTES")),
		MetricSnapshotDownloadTotal:       metricSnapDL,
		MetricSnapshotDownloadErrorsTotal: metricSnapDLErr,
		MetricSnapshotDownloadBytes:       metricSnapBytes,
		MetricBootstrapAligned:            metricBootstrap,
	}

	skipIfPresent, err := config.RequireBool("OSM_SNAPSHOT_SKIP_IF_PRESENT")
	if err != nil {
		return Config{}, err
	}
	cfg.SnapshotSkipIfPresent = skipIfPresent

	bootstrapVerified, err := config.RequireBool("OSM_BOOTSTRAP_VERIFIED")
	if err != nil {
		return Config{}, err
	}
	cfg.BootstrapVerified = bootstrapVerified

	applyOnDL, err := config.RequireBool("OSM_BOOTSTRAP_APPLY_ON_DOWNLOAD")
	if err != nil {
		return Config{}, err
	}
	cfg.BootstrapApplyOnDownload = applyOnDL

	startSeq, err := optionalInt64("OSM_REPLICATION_START_SEQUENCE")
	if err != nil {
		return Config{}, err
	}
	cfg.ReplicationStartSequence = startSeq

	bootstrapSeq, err := optionalInt64("OSM_BOOTSTRAP_REPLICATION_SEQUENCE")
	if err != nil {
		return Config{}, err
	}
	cfg.BootstrapReplicationSequence = bootstrapSeq

	if cfg.SnapshotJobMode != "" && cfg.SnapshotJobMode != "download" && cfg.SnapshotJobMode != "align" {
		return Config{}, fmt.Errorf("OSM_SNAPSHOT_JOB_MODE must be download, align, or empty")
	}
	if cfg.SnapshotSourceURL != "" {
		if _, err := url.ParseRequestURI(cfg.SnapshotSourceURL); err != nil {
			return Config{}, fmt.Errorf("OSM_SNAPSHOT_SOURCE_URL: %w", err)
		}
	}

	if cfg.PollInterval <= 0 {
		return Config{}, errors.New("OSM_POLL_INTERVAL must be positive")
	}
	if cfg.HTTPTimeout <= 0 {
		return Config{}, errors.New("OSM_HTTP_TIMEOUT must be positive")
	}
	if cfg.FetchMaxAttempts < 1 {
		return Config{}, errors.New("OSM_FETCH_MAX_ATTEMPTS must be >= 1")
	}
	if cfg.FetchRetryBaseDelay <= 0 {
		return Config{}, errors.New("OSM_FETCH_RETRY_BASE_DELAY must be positive")
	}
	if cfg.ReplicationMaxBatch < 1 {
		return Config{}, errors.New("OSM_REPLICATION_MAX_BATCH must be >= 1")
	}
	if cfg.ReplicationBaseURL != "" {
		if _, err := url.ParseRequestURI(cfg.ReplicationBaseURL); err != nil {
			return Config{}, fmt.Errorf("OSM_REPLICATION_BASE_URL: %w", err)
		}
	}
	if !cfg.ReplicationTailOnStart && cfg.ReplicationStartSequence == nil {
		return Config{}, errors.New("OSM_REPLICATION_START_SEQUENCE is required when OSM_REPLICATION_TAIL_ON_START=false")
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

func optionalInt64(key string) (*int64, error) {
	v := strings.TrimSpace(config.EnvOptional(key))
	if v == "" {
		return nil, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("PRAVAHA_%s: %w", key, err)
	}
	return &n, nil
}

// WorkerConfigOK is required when the ingestion worker is enabled.
func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if c.ReplicationBaseURL == "" {
		return errors.New("OSM_REPLICATION_BASE_URL is required when OSM_WORKER_ENABLED=true")
	}
	if c.CheckpointPath == "" {
		return errors.New("OSM_CHECKPOINT_PATH is required when OSM_WORKER_ENABLED=true")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required when OSM_WORKER_ENABLED=true")
	}
	return nil
}

// SnapshotJobConfigOK validates one-shot download job settings.
func (c Config) SnapshotJobConfigOK() error {
	if c.SnapshotSourceURL == "" {
		return errors.New("OSM_SNAPSHOT_SOURCE_URL is required for download job")
	}
	if c.SnapshotDataPath == "" || c.SnapshotManifestPath == "" {
		return errors.New("OSM_SNAPSHOT_DATA_PATH and OSM_SNAPSHOT_MANIFEST_PATH are required for download job")
	}
	if c.SnapshotGeographicScope == "" {
		return errors.New("OSM_SNAPSHOT_GEOGRAPHIC_SCOPE is required for download job")
	}
	if c.BootstrapApplyOnDownload {
		if err := c.BootstrapAlignConfigOK(); err != nil {
			return err
		}
	}
	return nil
}

// BootstrapAlignConfigOK validates alignment / checkpoint seeding settings.
func (c Config) BootstrapAlignConfigOK() error {
	if c.SnapshotManifestPath == "" {
		return errors.New("OSM_SNAPSHOT_MANIFEST_PATH is required for bootstrap align")
	}
	if c.CheckpointPath == "" {
		return errors.New("OSM_CHECKPOINT_PATH is required for bootstrap align")
	}
	if c.BootstrapAlignmentPath == "" {
		return errors.New("OSM_BOOTSTRAP_ALIGNMENT_PATH is required for bootstrap align")
	}
	if c.BootstrapReplicationSequence == nil {
		return errors.New("OSM_BOOTSTRAP_REPLICATION_SEQUENCE is required for bootstrap align")
	}
	return nil
}