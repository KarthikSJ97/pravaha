package v1

import "testing"

func TestNewReplayManifestGitHub(t *testing.T) {
	m, err := NewManifestForSource("dev-smoke-1", ModeReplay, "benchmarks/datasets/github/dev-smoke-1", "github")
	if err != nil {
		t.Fatal(err)
	}
	if m.RawTopic != "pravaha.replay.dev-smoke-1.github.raw.events" {
		t.Fatal(m.RawTopic)
	}
	if m.NormalizedTopic != "pravaha.replay.dev-smoke-1.github.normalized.events" {
		t.Fatal(m.NormalizedTopic)
	}
}

func TestNewReplayManifest(t *testing.T) {
	m, err := NewManifest("dev-smoke-1", ModeReplay, "benchmarks/datasets/osm/sample")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if m.RawTopic != "pravaha.replay.dev-smoke-1.osm.raw.replication" {
		t.Fatal(m.RawTopic)
	}
	if m.HDFSRootPrefix != "pravaha/replay/run_id=dev-smoke-1" {
		t.Fatal(m.HDFSRootPrefix)
	}
}