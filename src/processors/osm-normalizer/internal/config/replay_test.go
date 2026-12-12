package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

func TestLoadReplayProfileOverrides(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_INGESTION_MODE", replay.ModeReplay)
	t.Setenv("PRAVAHA_REPLAY_RUN_ID", "dev-smoke-1")
	t.Setenv("PRAVAHA_OSM_NORMALIZER_CHECKPOINT_PATH", "/var/lib/pravaha/live.checkpoint.json")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IngestionMode != replay.ModeReplay || cfg.ReplayRunID != "dev-smoke-1" {
		t.Fatalf("ingestion: mode=%q run_id=%q", cfg.IngestionMode, cfg.ReplayRunID)
	}
	wantRaw := "pravaha.replay.dev-smoke-1.osm.raw.replication"
	wantNorm := "pravaha.replay.dev-smoke-1.osm.normalized.events"
	if cfg.RawInputTopic != wantRaw || cfg.NormalizedOutTopic != wantNorm {
		t.Fatalf("topics raw=%q norm=%q", cfg.RawInputTopic, cfg.NormalizedOutTopic)
	}
	if cfg.ConsumerGroup != "pravaha-osm-normalizer-test-replay-dev-smoke-1" {
		t.Fatalf("group %q", cfg.ConsumerGroup)
	}
	if cfg.CheckpointPath != "/var/lib/pravaha/replay/dev-smoke-1/osm-parser.checkpoint.json" {
		t.Fatalf("checkpoint %q", cfg.CheckpointPath)
	}
}

func TestLoadLiveKeepsTopics(t *testing.T) {
	SetTestEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RawInputTopic != kafkatopics.OSMRawReplication {
		t.Fatalf("raw %q", cfg.RawInputTopic)
	}
}