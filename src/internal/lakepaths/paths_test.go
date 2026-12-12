package lakepaths

import "testing"

func TestBronzePathsMatchPhase2(t *testing.T) {
	data := BronzeNormalizedOSMDataPath("", "2026-12-12", "abc123")
	if data != "pravaha/normalized/osm/ingest_date=2026-12-12/batch-abc123.ndjson" {
		t.Fatal(data)
	}
	manifest := BronzeNormalizedOSMManifestPath("", "abc123")
	if manifest != "pravaha/metadata/manifests/normalized/osm/abc123.manifest.json" {
		t.Fatal(manifest)
	}
}

func TestReplayPrefix(t *testing.T) {
	prefix := "pravaha/replay/run_id=dev-1"
	p := SilverOSMDataPath(prefix, "events", "2026-12-12", "0001")
	want := "pravaha/replay/run_id=dev-1/silver/osm/events/ingest_date=2026-12-12/part-0001.parquet"
	if p != want {
		t.Fatal(p)
	}
}