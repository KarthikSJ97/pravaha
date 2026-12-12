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