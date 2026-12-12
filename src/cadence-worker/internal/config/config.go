package config

import (
	"errors"
	"strconv"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/cadence"
	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

const defaultMaxConcurrentActivities = 10

// Config for the Cadence worker process (prefix PRAVAHA_).
type Config struct {
	config.Common

	Host                    string
	Port                    int
	Domain                  string
	TaskList                string
	ClientName              string
	WorkerEnabled           bool
	MaxConcurrentActivities int
	WorkerEnabledMetric     string

	ReplayTopicPartitions   int
	ReplayReplicationFactor int
	ReplayKafkaClientID     string
	ReplayKafkaRequiredAcks string

	SparkSubmitURL string
	SparkHDFSRoot  string
}

func Load() (Config, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return Config{}, err
	}
	host, err := config.RequireEnv("CADENCE_HOST")
	if err != nil {
		return Config{}, err
	}
	port, err := requirePort("CADENCE_PORT")
	if err != nil {
		return Config{}, err
	}
	domain, err := config.RequireEnv("CADENCE_DOMAIN")
	if err != nil {
		return Config{}, err
	}
	taskList, err := config.RequireEnv("CADENCE_TASK_LIST")
	if err != nil {
		return Config{}, err
	}
	clientName, err := config.RequireEnv("CADENCE_CLIENT_NAME")
	if err != nil {
		return Config{}, err
	}
	worker, err := config.RequireBool("CADENCE_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	maxAct, err := requirePositiveInt("CADENCE_MAX_CONCURRENT_ACTIVITIES")
	if err != nil {
		return Config{}, err
	}
	metricWorker, err := config.RequireEnv("METRIC_CADENCE_WORKER_ENABLED")
	if err != nil {
		return Config{}, err
	}
	return Config{
		Common:                  common,
		Host:                    strings.TrimSpace(host),
		Port:                    port,
		Domain:                  strings.TrimSpace(domain),
		TaskList:                strings.TrimSpace(taskList),
		ClientName:              strings.TrimSpace(clientName),
		WorkerEnabled:           worker,
		MaxConcurrentActivities: maxAct,
		WorkerEnabledMetric:     metricWorker,
		ReplayTopicPartitions:   optionalInt("REPLAY_TOPIC_PARTITIONS", 6),
		ReplayReplicationFactor: optionalInt("REPLAY_TOPIC_REPLICATION_FACTOR", 1),
		ReplayKafkaClientID:     optionalString("REPLAY_KAFKA_CLIENT_ID", "cadence-worker"),
		ReplayKafkaRequiredAcks: optionalString("REPLAY_KAFKA_REQUIRED_ACKS", "1"),
		SparkSubmitURL:          optionalString("SPARK_SUBMIT_URL", "http://spark-dev:18089"),
		SparkHDFSRoot:           optionalString("SPARK_HDFS_ROOT", "/hdfs"),
	}, nil
}

func optionalString(key, def string) string {
	v := strings.TrimSpace(config.EnvOptional(key))
	if v == "" {
		return def
	}
	return v
}

func optionalInt(key string, def int) int {
	v := strings.TrimSpace(config.EnvOptional(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func (c Config) DialConfig() cadence.DialConfig {
	return cadence.DialConfig{
		Host:       c.Host,
		Port:       c.Port,
		ClientName: c.ClientName,
		Domain:     c.Domain,
	}
}

func (c Config) WorkerConfigOK() error {
	if !c.WorkerEnabled {
		return nil
	}
	if c.Host == "" || c.Port <= 0 {
		return errors.New("CADENCE_HOST and CADENCE_PORT are required when CADENCE_WORKER_ENABLED=true")
	}
	if c.Domain == "" || c.TaskList == "" {
		return errors.New("CADENCE_DOMAIN and CADENCE_TASK_LIST are required when worker enabled")
	}
	return nil
}

func requirePort(key string) (int, error) {
	v, err := config.RequireEnv(key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, err
	}
	if n <= 0 || n > 65535 {
		return 0, errors.New("CADENCE_PORT must be 1-65535")
	}
	return n, nil
}

func requirePositiveInt(key string) (int, error) {
	v, err := config.RequireEnv(key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, err
	}
	if n <= 0 {
		return defaultMaxConcurrentActivities, nil
	}
	return n, nil
}
