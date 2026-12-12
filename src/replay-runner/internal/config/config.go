package config

import (
	"errors"
	"strconv"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

type Config struct {
	config.Common

	RunID              string
	DatasetManifest    string
	WorkerEnabled      bool
	MessagesPerSecond  float64
	SpeedMultiplier    float64
	TopicPartitions    int
	KafkaRequiredAcks  string
	KafkaClientID      string
	ReplicationFactor  int

	WorkerEnabledMetric      string
	MetricMessagesPublished  string
	MetricPublishErrorsTotal string
}

func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}
	runID, err := config.RequireEnv("REPLAY_RUN_ID")
	if err != nil {
		return Config{}, err
	}
	dataset, err := config.RequireEnv("REPLAY_DATASET_MANIFEST_PATH")
	if err != nil {
		return Config{}, err
	}
	worker, err := config.RequireBool("REPLAY_RUNNER_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	mps, err := requireFloat("REPLAY_MESSAGES_PER_SECOND")
	if err != nil {
		return Config{}, err
	}
	mult, err := requireFloat("REPLAY_SPEED_MULTIPLIER")
	if err != nil {
		return Config{}, err
	}
	partitions, err := requireInt("REPLAY_TOPIC_PARTITIONS")
	if err != nil {
		return Config{}, err
	}
	rf, err := requireInt("REPLAY_TOPIC_REPLICATION_FACTOR")
	if err != nil {
		return Config{}, err
	}
	acks, err := config.RequireEnv("REPLAY_KAFKA_REQUIRED_ACKS")
	if err != nil {
		return Config{}, err
	}
	if _, err := ParseKafkaRequiredAcks(acks); err != nil {
		return Config{}, err
	}
	clientID, err := config.RequireEnv("REPLAY_KAFKA_CLIENT_ID")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_REPLAY_RUNNER_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	metricPub, err := config.RequireEnv("METRIC_REPLAY_RUNNER_MESSAGES_PUBLISHED_TOTAL")
	if err != nil {
		return Config{}, err
	}
	metricErr, err := config.RequireEnv("METRIC_REPLAY_RUNNER_PUBLISH_ERRORS_TOTAL")
	if err != nil {
		return Config{}, err
	}

	return Config{
		Common:                   common,
		RunID:                    strings.TrimSpace(runID),
		DatasetManifest:          strings.TrimSpace(dataset),
		WorkerEnabled:              worker,
		MessagesPerSecond:        mps,
		SpeedMultiplier:          mult,
		TopicPartitions:          partitions,
		KafkaRequiredAcks:        acks,
		KafkaClientID:            clientID,
		ReplicationFactor:        rf,
		WorkerEnabledMetric:      metricWorker,
		MetricMessagesPublished:  metricPub,
		MetricPublishErrorsTotal: metricErr,
	}, nil
}

func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required when REPLAY_RUNNER_WORKER_ENABLED=true")
	}
	if c.RunID == "" {
		return errors.New("REPLAY_RUN_ID is required when worker enabled")
	}
	if c.DatasetManifest == "" {
		return errors.New("REPLAY_DATASET_MANIFEST_PATH is required when worker enabled")
	}
	if c.MessagesPerSecond <= 0 || c.SpeedMultiplier <= 0 {
		return errors.New("REPLAY_MESSAGES_PER_SECOND and REPLAY_SPEED_MULTIPLIER must be positive")
	}
	return nil
}

func requireInt(key string) (int, error) {
	v, err := config.RequireEnv(key)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(v)
}

func requireFloat(key string) (float64, error) {
	v, err := config.RequireEnv(key)
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(v, 64)
}