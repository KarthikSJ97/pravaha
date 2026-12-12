package v1

import (
	"testing"
	"time"
)

func TestManifestValidate(t *testing.T) {
	now := time.Now().UTC()
	m := Manifest{
		SchemaVersion:         1,
		JobID:                 "osm-bronze-to-silver",
		RunID:                 "run-20261212T120000Z",
		TransformationVersion: "v0",
		Status:                StatusCommitted,
		StartedAt:             now,
		Input: InputSpec{
			Layer:                 "bronze",
			Source:                "osm",
			EnvelopeSchemaVersion: 1,
			BatchIDs:              []string{"deadbeef"},
		},
		Output: OutputSpec{
			Layer:    "silver",
			Dataset:  "normalized_events",
			DataPath: "pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
		},
		Counts: Counts{InputRecords: 10, Accepted: 10},
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestLoadFileRoundTrip(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	m := Manifest{
		SchemaVersion:         1,
		JobID:                 "osm-bronze-to-silver",
		RunID:                 "run-20261212T120000Z",
		TransformationVersion: "v0",
		Status:                StatusCommitted,
		StartedAt:             now,
		Input: InputSpec{
			Layer:                 "bronze",
			Source:                "osm",
			EnvelopeSchemaVersion: 1,
			BatchIDs:              []string{"deadbeef"},
		},
		Output: OutputSpec{
			Layer:    "silver",
			Dataset:  "normalized_events",
			DataPath: "pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
		},
		Counts: Counts{InputRecords: 10, Accepted: 10},
	}
	path := t.TempDir() + "/run.manifest.json"
	if err := WriteFile(path, m); err != nil {
		t.Fatal(err)
	}
	got, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.RunID != m.RunID || got.Counts.InputRecords != 10 {
		t.Fatalf("%+v", got)
	}
}
