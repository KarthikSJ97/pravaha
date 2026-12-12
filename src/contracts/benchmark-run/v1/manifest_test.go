package v1

import "testing"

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