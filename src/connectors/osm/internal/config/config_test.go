package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	SetTestEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ServiceName != "test-service" {
		t.Fatalf("service: %q", cfg.ServiceName)
	}
	if cfg.WorkerEnabled {
		t.Fatal("worker should be off in test env")
	}
	if cfg.RawTopic != "pravaha.osm.raw.replication" {
		t.Fatalf("topic: %q", cfg.RawTopic)
	}
}

func TestWorkerEnabledRequiresReplicationURL(t *testing.T) {
	cfg := Config{
		WorkerEnabled: true,
		PollInterval:  time.Minute,
	}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected error")
	}
}

func TestInvalidReplicationURL(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_OSM_REPLICATION_BASE_URL", "not a url")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
}