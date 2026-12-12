package replaywf

import (
	"path/filepath"
	"testing"
)

func TestPlan(t *testing.T) {
	path := filepath.Join("testdata", "manifest.json")
	got, err := Plan(Input{RunID: "dev-smoke-1", DatasetManifestPath: path})
	if err != nil {
		t.Fatal(err)
	}
	if got.RawTopic != "pravaha.replay.dev-smoke-1.osm.raw.replication" {
		t.Fatalf("raw topic %q", got.RawTopic)
	}
	if got.NormalizedTopic != "pravaha.replay.dev-smoke-1.osm.normalized.events" {
		t.Fatalf("normalized %q", got.NormalizedTopic)
	}
	if got.HDFSRootPrefix != "pravaha/replay/run_id=dev-smoke-1" {
		t.Fatalf("hdfs %q", got.HDFSRootPrefix)
	}
	if got.UnitCount != 1 || got.DatasetID != "replaywf-testdata" {
		t.Fatalf("units=%d dataset=%q", got.UnitCount, got.DatasetID)
	}
	if WorkflowID(got.RunID) != "pravaha/replay/dev-smoke-1" {
		t.Fatalf("workflow id %q", WorkflowID(got.RunID))
	}
}

func TestPlanRejectsBadRunID(t *testing.T) {
	_, err := Plan(Input{RunID: "NOPE", DatasetManifestPath: "testdata/manifest.json"})
	if err == nil {
		t.Fatal("expected invalid run_id")
	}
}

func TestPlanRequiresManifest(t *testing.T) {
	_, err := Plan(Input{RunID: "dev-smoke-1"})
	if err == nil {
		t.Fatal("expected missing manifest")
	}
}
