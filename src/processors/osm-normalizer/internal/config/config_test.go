package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

func TestLoadTestEnv(t *testing.T) {
	SetTestEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerEnabled {
		t.Fatal("worker should default off in tests")
	}
}

func TestWorkerRequiresBrokers(t *testing.T) {
	cfg := Config{WorkerEnabled: true, RawInputTopic: "x", ConsumerGroup: "g", CheckpointPath: "/tmp/c.json"}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected error")
	}
}

func TestWorkerRequiresCheckpointPath(t *testing.T) {
	cfg := Config{
		Common:         config.Common{KafkaBrokers: []string{"kafka:9092"}},
		WorkerEnabled:  true,
		RawInputTopic:  "x",
		ConsumerGroup:  "g",
		CheckpointPath: "",
	}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected error")
	}
}