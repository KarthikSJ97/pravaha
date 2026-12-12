package reconcilwf

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	dqv1 "github.com/KarthikSJ97/pravaha/src/contracts/spark-etl-dq-report/v1"
	etlv1 "github.com/KarthikSJ97/pravaha/src/contracts/spark-etl-run/v1"
)

func writeLake(t *testing.T, root string, dqPassed bool, sinkCount uint64) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	etl := etlv1.Manifest{
		SchemaVersion:         1,
		JobID:                 JobBronzeToSilver,
		RunID:                 "run-1",
		TransformationVersion: "v0",
		Status:                etlv1.StatusCommitted,
		StartedAt:             now,
		Input: etlv1.InputSpec{
			Layer:    "bronze",
			Source:   "osm",
			BatchIDs: []string{"deadbeef"},
		},
		Output: etlv1.OutputSpec{
			Layer:    "silver",
			Dataset:  "normalized_events",
			DataPath: "pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
		},
		Counts: etlv1.Counts{InputRecords: 18, Accepted: 3, Rejected: 15},
	}
	etlRel := "pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/run-1.manifest.json"
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(etlRel)), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := etlv1.WriteFile(filepath.Join(root, etlRel), etl); err != nil {
		t.Fatal(err)
	}
	dq := dqv1.Report{
		SchemaVersion:         1,
		JobID:                 JobBronzeToSilver,
		RunID:                 "run-1",
		TransformationVersion: "v0",
		GeneratedAt:           "2026-12-12T12:00:00Z",
		Status:                "committed",
		ETLManifestPath:       etlRel,
		IngestDate:            "2026-12-12",
		InputLayer:            "bronze",
		OutputLayer:           "silver",
		OutputDataset:         "normalized_events",
		OutputDataPath:        etl.Output.DataPath,
		Counts:                dqv1.Counts{InputRecords: 18, Accepted: 3, Rejected: 15},
		Quality: dqv1.Quality{
			Passed: dqPassed,
			Checks: []dqv1.Check{{Name: "count_reconcile", Passed: dqPassed}},
		},
	}
	dqRel := "pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/run-1.dq.json"
	if err := dqv1.WriteFile(filepath.Join(root, dqRel), dq); err != nil {
		t.Fatal(err)
	}
	sinkRel := "pravaha/metadata/manifests/normalized/osm/deadbeef.manifest.json"
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(sinkRel)), 0o750); err != nil {
		t.Fatal(err)
	}
	sink := []byte(`{
  "schema_version": 1,
  "batch_id": "deadbeef",
  "source_topic": "pravaha.osm.normalized.events",
  "committed_at": "2026-12-12T10:00:00Z",
  "envelope_schema_version": 1,
  "record_count": ` + strconv.FormatUint(sinkCount, 10) + `,
  "data_path": "pravaha/normalized/osm/ingest_date=2026-12-12/batch-deadbeef.ndjson",
  "data_bytes": 100,
  "data_sha256_hex": "aa",
  "offset_ranges": [{"partition":0,"first_offset":0,"last_offset":17}]
}`)
	if err := os.WriteFile(filepath.Join(root, sinkRel), sink, 0o640); err != nil {
		t.Fatal(err)
	}
}

func TestCheckPass(t *testing.T) {
	root := t.TempDir()
	writeLake(t, root, true, 18)
	planned, err := Plan(Input{RunID: "run-1", IngestDate: "2026-12-12", Jobs: []string{JobBronzeToSilver}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Evaluate(root, planned)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Passed || !got.Jobs[0].Passed || got.Jobs[0].SinkRecordCount != 18 {
		t.Fatalf("%+v", got)
	}
}

func TestCheckDQFailCompletes(t *testing.T) {
	root := t.TempDir()
	writeLake(t, root, false, 18)
	planned, err := Plan(Input{RunID: "run-1", IngestDate: "2026-12-12", Jobs: []string{JobBronzeToSilver}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Evaluate(root, planned)
	if err != nil {
		t.Fatal(err)
	}
	if got.Passed {
		t.Fatal("expected passed=false")
	}
}

func TestCheckSinkMismatch(t *testing.T) {
	root := t.TempDir()
	writeLake(t, root, true, 99)
	planned, err := Plan(Input{RunID: "run-1", IngestDate: "2026-12-12", Jobs: []string{JobBronzeToSilver}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Evaluate(root, planned)
	if err != nil {
		t.Fatal(err)
	}
	if got.Passed {
		t.Fatal("expected sink mismatch")
	}
	found := false
	for _, c := range got.Jobs[0].Checks {
		if c.Name == "sink_input_match" && !c.Passed {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing sink check %+v", got.Jobs[0].Checks)
	}
}

func TestCheckMissingETL(t *testing.T) {
	planned, err := Plan(Input{RunID: "run-1", IngestDate: "2026-12-12", Jobs: []string{JobBronzeToSilver}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Evaluate(t.TempDir(), planned); err == nil {
		t.Fatal("expected missing file error")
	}
}
