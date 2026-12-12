package v1

import (
	"os"
	"path/filepath"
	"testing"
)

func sample() Checkpoint {
	return Checkpoint{
		SchemaVersion:         1,
		JobID:                 "osm-bronze-to-silver",
		Dataset:               "normalized_events",
		TransformationVersion: "v0",
		Partitions: map[string]Partition{
			"2026-12-12": {
				IngestDate: "2026-12-12",
				BatchIDs:   []string{"aaa", "bbb"},
				Outputs: []Output{{
					PartID:      "0001",
					RunID:       "run-1",
					DataPath:    "pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
					CommittedAt: "2026-12-12T12:00:00Z",
					BatchIDs:    []string{"aaa", "bbb"},
					Counts:      Counts{InputRecords: 18, Accepted: 3, Rejected: 15},
				}},
			},
		},
	}
}

func TestCheckpointValidate(t *testing.T) {
	c := sample()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointRejectsKeyMismatch(t *testing.T) {
	c := sample()
	p := c.Partitions["2026-12-12"]
	delete(c.Partitions, "2026-12-12")
	c.Partitions["other"] = p
	if err := c.Validate(); err == nil {
		t.Fatal("expected key mismatch error")
	}
}

func TestWriteFileRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "job.checkpoint.json")
	c := sample()
	if err := WriteFile(path, c); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("empty checkpoint")
	}
}
