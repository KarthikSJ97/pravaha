package v1

import (
	"os"
	"path/filepath"
	"testing"
)

func sample() Report {
	return Report{
		SchemaVersion:         1,
		JobID:                 "osm-bronze-to-silver",
		RunID:                 "run-1",
		TransformationVersion: "v0",
		GeneratedAt:           "2026-12-12T12:00:00Z",
		Status:                "committed",
		DurationMS:            1500,
		ETLManifestPath:       "pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/run-1.manifest.json",
		IngestDate:            "2026-12-12",
		InputLayer:            "bronze",
		OutputLayer:           "silver",
		OutputDataset:         "normalized_events",
		OutputDataPath:        "pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
		Counts:                Counts{InputRecords: 18, Accepted: 3, Rejected: 15},
		Metrics: Metrics{
			SparkThroughputRecordsPerSec: 12,
			DuplicateRate:                15.0 / 18.0,
			OutputBytes:                  5910,
			OutputFileCount:              1,
		},
		Quality: Quality{
			Passed: true,
			Checks: []Check{{Name: "count_reconcile", Passed: true}},
		},
	}
}

func TestReportValidate(t *testing.T) {
	r := sample()
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestReportRequiresChecks(t *testing.T) {
	r := sample()
	r.Quality.Checks = nil
	if err := r.Validate(); err == nil {
		t.Fatal("expected empty checks error")
	}
}

func TestWriteFileRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.dq.json")
	if err := WriteFile(path, sample()); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("empty report")
	}
	got, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Quality.Passed || got.Counts.InputRecords != 18 {
		t.Fatalf("%+v", got)
	}
}
