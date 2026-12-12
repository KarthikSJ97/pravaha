package config

import "testing"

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
	cfg := Config{WorkerEnabled: true, RawInputTopic: "x", ConsumerGroup: "g"}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected error")
	}
}