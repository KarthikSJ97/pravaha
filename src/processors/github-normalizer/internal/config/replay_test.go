package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

func TestReplayProfileGitHub(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_INGESTION_MODE", "replay")
	t.Setenv("PRAVAHA_REPLAY_RUN_ID", "dev-smoke-1")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IngestionMode != replay.ModeReplay || cfg.ReplayRunID != "dev-smoke-1" {
		t.Fatalf("ingestion: mode=%q run_id=%q", cfg.IngestionMode, cfg.ReplayRunID)
	}
	if cfg.RawInputTopic != "pravaha.replay.dev-smoke-1.github.raw.events" {
		t.Fatal(cfg.RawInputTopic)
	}
	if cfg.NormalizedOutTopic != "pravaha.replay.dev-smoke-1.github.normalized.events" {
		t.Fatal(cfg.NormalizedOutTopic)
	}
}