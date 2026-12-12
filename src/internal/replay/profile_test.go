package replay

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
)

func TestProfileReplayPaths(t *testing.T) {
	t.Setenv("PRAVAHA_INGESTION_MODE", "replay")
	t.Setenv("PRAVAHA_REPLAY_RUN_ID", "dev-smoke-1")
	p, err := LoadProfile()
	if err != nil {
		t.Fatal(err)
	}
	if g := p.ConsumerGroup("pravaha-osm-normalizer"); g != "pravaha-osm-normalizer-replay-dev-smoke-1" {
		t.Fatal(g)
	}
	raw, norm, err := p.NormalizerTopics()
	if err != nil || raw != "pravaha.replay.dev-smoke-1.osm.raw.replication" {
		t.Fatalf("%q %v", raw, err)
	}
	if norm != "pravaha.replay.dev-smoke-1.osm.normalized.events" {
		t.Fatal(norm)
	}
	ckpt := p.HDFSSinkCheckpointPath("/hdfs")
	if !stringsHasPrefix(ckpt, "/hdfs/pravaha/replay/run_id=dev-smoke-1/") {
		t.Fatal(ckpt)
	}
}

func TestProfileReplayGitHubPaths(t *testing.T) {
	t.Setenv("PRAVAHA_INGESTION_MODE", "replay")
	t.Setenv("PRAVAHA_REPLAY_RUN_ID", "dev-smoke-1")
	p, err := LoadProfile()
	if err != nil {
		t.Fatal(err)
	}
	raw, norm, err := p.GitHubNormalizerTopics()
	if err != nil || raw != "pravaha.replay.dev-smoke-1.github.raw.events" {
		t.Fatalf("%q %v", raw, err)
	}
	if norm != "pravaha.replay.dev-smoke-1.github.normalized.events" {
		t.Fatal(norm)
	}
}

func TestProfileLiveDefault(t *testing.T) {
	config.SetTestEnv(t)
	t.Setenv("PRAVAHA_INGESTION_MODE", "")
	p, err := LoadProfile()
	if err != nil {
		t.Fatal(err)
	}
	if p.Mode != ModeLive {
		t.Fatal(p.Mode)
	}
}

func stringsHasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}