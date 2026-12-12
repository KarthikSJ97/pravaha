package lakepaths

import "testing"

func TestBronzeGitHubPaths(t *testing.T) {
	data := BronzeNormalizedGitHubDataPath("", "2026-12-12", "abc")
	if data != "pravaha/normalized/github/ingest_date=2026-12-12/batch-abc.ndjson" {
		t.Fatal(data)
	}
	raw := BronzeRawGitHubEventsDataPath("", "2026-12-12", "abc")
	if raw != "pravaha/raw/github/events/ingest_date=2026-12-12/batch-abc.ndjson" {
		t.Fatal(raw)
	}
}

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

func TestGoldOSMDataPath(t *testing.T) {
	got := GoldOSMDataPath("", "event_counts", "2026-12-12", "0001")
	want := "pravaha/gold/osm/event_counts/ingest_date=2026-12-12/part-0001.parquet"
	if got != want {
		t.Fatal(got)
	}
}

func TestSparkETLCheckpointPath(t *testing.T) {
	got := SparkETLCheckpointPath("", "osm-bronze-to-silver")
	want := "pravaha/metadata/checkpoints/spark-etl/osm-bronze-to-silver.checkpoint.json"
	if got != want {
		t.Fatal(got)
	}
	replay := SparkETLCheckpointPath("pravaha/replay/run_id=dev-1", "osm-bronze-to-silver")
	if replay != "pravaha/replay/run_id=dev-1/metadata/checkpoints/spark-etl/osm-bronze-to-silver.checkpoint.json" {
		t.Fatal(replay)
	}
}

func TestSparkETLQualityReportPath(t *testing.T) {
	got := SparkETLQualityReportPath("", "osm-bronze-to-silver", "run-1")
	want := "pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/run-1.dq.json"
	if got != want {
		t.Fatal(got)
	}
}
