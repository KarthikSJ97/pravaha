package bootstrap

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/snapshot"
)

func TestApplyCheckpointSeedsAndRefusesRollback(t *testing.T) {
	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	last, err := ApplyCheckpoint(store, 100)
	if err != nil || last != 99 {
		t.Fatalf("seed: last=%d err=%v", last, err)
	}
	if _, err := ApplyCheckpoint(store, 50); err == nil {
		t.Fatal("expected rollback refusal")
	}
	last2, err := ApplyCheckpoint(store, 100)
	if err != nil || last2 != 99 {
		t.Fatalf("idempotent: last=%d err=%v", last2, err)
	}
}

func TestBuildAlignmentVerifiedClaim(t *testing.T) {
	m := snapshot.NewManifest("Karnataka", "http://example/pbf", "/data/pbf", "abc", 10, time.Unix(0, 0))
	a := BuildAlignment(m, "http://repl", 42, "2025-01-01T00:00:00Z", true, "")
	if a.ContinuityClaim != ClaimVerifiedProcedure || a.ReplicationSequenceStart != 42 {
		t.Fatalf("%+v", a)
	}
}