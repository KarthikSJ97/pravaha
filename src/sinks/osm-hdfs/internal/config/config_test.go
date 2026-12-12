package config

import "testing"

func TestLoadTestEnv(t *testing.T) {
	SetTestEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerEnabled {
		t.Fatal("worker off in tests")
	}
}

func TestWorkerRequiresBrokers(t *testing.T) {
	cfg := Config{
		WorkerEnabled:  true,
		HDFSDevRoot:    "/hdfs",
		CheckpointPath: "/hdfs/pravaha/metadata/checkpoints/osm-hdfs-sink.checkpoint.json",
	}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected brokers error")
	}
}

func TestWorkerRequiresCheckpoint(t *testing.T) {
	cfg := Config{
		WorkerEnabled: true,
		HDFSDevRoot:   "/hdfs",
	}
	cfg.KafkaBrokers = []string{"kafka:9092"}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected checkpoint error")
	}
}