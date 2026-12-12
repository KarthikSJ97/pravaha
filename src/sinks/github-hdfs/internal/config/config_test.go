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
	if cfg.Normalized.Topic != kafkatopics.GitHubNormalizedEvents {
		t.Fatalf("norm topic: %q", cfg.Normalized.Topic)
	}
	if cfg.Raw.Topic != kafkatopics.GitHubRawEvents {
		t.Fatalf("raw topic: %q", cfg.Raw.Topic)
	}
}