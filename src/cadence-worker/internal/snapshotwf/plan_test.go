package snapshotwf

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

func TestPlanDefaultRegion(t *testing.T) {
	got, err := Plan(Input{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Region != DefaultRegion {
		t.Fatalf("region %q", got.Region)
	}
	if got.SnapshotTopic != kafkatopics.OSMRawSnapshot {
		t.Fatalf("topic %q", got.SnapshotTopic)
	}
	if WorkflowID(got.Region) != "pravaha/snapshot/karnataka" {
		t.Fatalf("id %s", WorkflowID(got.Region))
	}
}

func TestPlanRejectsBadRegion(t *testing.T) {
	if _, err := Plan(Input{Region: "NO"}); err == nil {
		t.Fatal("expected error")
	}
}

func TestCheckMissingIsNotError(t *testing.T) {
	planned, err := Plan(Input{Region: "karnataka"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Check(Input{ManifestPath: filepath.Join(t.TempDir(), "nope.json")}, planned)
	if err != nil {
		t.Fatal(err)
	}
	if got.Present {
		t.Fatal("expected present=false")
	}
}

func TestCheckReadsManifest(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "karnataka.manifest.json")
	if err := os.WriteFile(path, []byte(`{"geographic_scope":"Karnataka","payload_format":"osm.pbf"}`), 0o640); err != nil {
		t.Fatal(err)
	}
	planned, _ := Plan(Input{Region: "karnataka"})
	got, err := Check(Input{ManifestPath: path}, planned)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Present || got.GeographicScope != "Karnataka" {
		t.Fatalf("%+v", got)
	}
}
