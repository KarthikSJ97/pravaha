package replay

import "testing"

func TestValidateRunID(t *testing.T) {
	for _, id := range []string{"dev-smoke-1", "run2026", "a-b-c"} {
		if err := ValidateRunID(id); err != nil {
			t.Fatalf("%q: %v", id, err)
		}
	}
	for _, id := range []string{"", "ab", "Bad-Run", "run_with_underscore"} {
		if err := ValidateRunID(id); err == nil {
			t.Fatalf("expected error for %q", id)
		}
	}
}

func TestTopics(t *testing.T) {
	raw, err := RawReplicationTopic("dev-smoke-1")
	if err != nil {
		t.Fatal(err)
	}
	want := "pravaha.replay.dev-smoke-1.osm.raw.replication"
	if raw != want {
		t.Fatalf("got %q", raw)
	}
	norm, err := NormalizedEventsTopic("dev-smoke-1")
	if err != nil {
		t.Fatal(err)
	}
	if norm != "pravaha.replay.dev-smoke-1.osm.normalized.events" {
		t.Fatal(norm)
	}
	prefix, err := HDFSRootPrefix("dev-smoke-1")
	if err != nil {
		t.Fatal(err)
	}
	if prefix != "pravaha/replay/run_id=dev-smoke-1" {
		t.Fatal(prefix)
	}
}