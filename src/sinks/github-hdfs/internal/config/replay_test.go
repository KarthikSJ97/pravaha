package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

func TestReplayProfileGitHubHDFSSink(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_INGESTION_MODE", "replay")
	t.Setenv("PRAVAHA_REPLAY_RUN_ID", "dev-smoke-1")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IngestionMode != replay.ModeReplay {
		t.Fatalf("mode %q", cfg.IngestionMode)
	}
	if cfg.HDFSPathPrefix != "pravaha/replay/run_id=dev-smoke-1" {
		t.Fatal(cfg.HDFSPathPrefix)
	}
	if cfg.Normalized.Topic != "pravaha.replay.dev-smoke-1.github.normalized.events" {
		t.Fatal(cfg.Normalized.Topic)
	}
	if cfg.Raw.Topic != "pravaha.replay.dev-smoke-1.github.raw.events" {
		t.Fatal(cfg.Raw.Topic)
	}
}