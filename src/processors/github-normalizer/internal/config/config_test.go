package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

func TestLoadDefaults(t *testing.T) {
	SetTestEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RawInputTopic != kafkatopics.GitHubRawEvents {
		t.Fatalf("raw: %q", cfg.RawInputTopic)
	}
	if cfg.NormalizedOutTopic != kafkatopics.GitHubNormalizedEvents {
		t.Fatalf("norm: %q", cfg.NormalizedOutTopic)
	}
	if cfg.WorkerEnabled {
		t.Fatal("worker should be off")
	}
}
