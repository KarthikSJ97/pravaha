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
	t.Setenv("PRAVAHA_OSM_HDFS_SINK_CHECKPOINT_PATH", "/hdfs/pravaha/live.checkpoint.json")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IngestionMode != replay.ModeReplay {
		t.Fatalf("mode %q", cfg.IngestionMode)
	}
	wantTopic := "pravaha.replay.dev-smoke-1.osm.normalized.events"
	if cfg.NormalizedTopic != wantTopic {
		t.Fatalf("topic %q", cfg.NormalizedTopic)
	}
	if cfg.HDFSPathPrefix != "pravaha/replay/run_id=dev-smoke-1" {
		t.Fatalf("prefix %q", cfg.HDFSPathPrefix)
	}
	wantCkpt := "/hdfs/pravaha/replay/run_id=dev-smoke-1/metadata/checkpoints/osm-hdfs-sink.checkpoint.json"
	if cfg.CheckpointPath != wantCkpt {
		t.Fatalf("checkpoint %q", cfg.CheckpointPath)
	}
}

func TestLoadLiveKeepsTopic(t *testing.T) {
	SetTestEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NormalizedTopic != kafkatopics.OSMNormalizedEvents {
		t.Fatalf("topic %q", cfg.NormalizedTopic)
	}
	if cfg.HDFSPathPrefix != "" {
		t.Fatalf("prefix %q", cfg.HDFSPathPrefix)
	}
}