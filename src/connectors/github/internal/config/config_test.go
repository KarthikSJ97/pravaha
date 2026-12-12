package config

import (
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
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
	if cfg.RawTopic != kafkatopics.GitHubRawEvents {
		t.Fatalf("topic: %q", cfg.RawTopic)
	}
}

func TestWorkerEnabledRequiresArchiveURL(t *testing.T) {
	cfg := Config{
		WorkerEnabled: true,
		PollInterval:  time.Minute,
	}
	if err := cfg.WorkerConfigOK(); err == nil {
		t.Fatal("expected error")
	}
}

func TestInvalidArchiveURL(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_GITHUB_ARCHIVE_BASE_URL", "not a url")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
}
