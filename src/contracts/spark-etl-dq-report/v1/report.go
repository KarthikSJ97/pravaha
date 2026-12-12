package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const schemaVersion = 1

// Report is a Spark ETL data-quality and metrics artifact (Phase 4 slice 6).
// It is written alongside the spark-etl-run manifest for the same job_id/run_id.
type Report struct {
	SchemaVersion         int     `json:"schema_version"`
	JobID                 string  `json:"job_id"`
	RunID                 string  `json:"run_id"`
	TransformationVersion string  `json:"transformation_version"`
	GeneratedAt           string  `json:"generated_at"`
	Status                string  `json:"status"`
	IdempotentSkip        bool    `json:"idempotent_skip"`
	DurationMS            int64   `json:"duration_ms"`
	ETLManifestPath       string  `json:"etl_manifest_path"`
	IngestDate            string  `json:"ingest_date,omitempty"`
	InputLayer            string  `json:"input_layer"`
	OutputLayer           string  `json:"output_layer"`
	OutputDataset         string  `json:"output_dataset"`
	OutputDataPath        string  `json:"output_data_path"`
	Counts                Counts  `json:"counts"`
	Metrics               Metrics `json:"metrics"`
	Quality               Quality `json:"quality"`
	Notes                 string  `json:"notes,omitempty"`
}

// Counts mirrors spark-etl-run v1 reconciliation fields.
type Counts struct {
	InputRecords uint64 `json:"input_records"`
	Accepted     uint64 `json:"accepted"`
	Rejected     uint64 `json:"rejected"`
	Quarantined  uint64 `json:"quarantined"`
}

// Metrics are Spark-side rates (not ingestion Kafka rates).
type Metrics struct {
	SparkThroughputRecordsPerSec float64 `json:"spark_throughput_records_per_sec"`
	DuplicateRate                float64 `json:"duplicate_rate"`
	QuarantineRate               float64 `json:"quarantine_rate"`
	OutputBytes                  uint64  `json:"output_bytes"`
	OutputFileCount              uint64  `json:"output_file_count"`
}

// Quality is the pass/fail rollup of named checks.
type Quality struct {
	Passed bool    `json:"passed"`
	Checks []Check `json:"checks"`
}

// Check is one named data-quality assertion.
type Check struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

func (r Report) Validate() error {
	if r.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported spark-etl dq-report schema %d", r.SchemaVersion)
	}
	if strings.TrimSpace(r.JobID) == "" || strings.TrimSpace(r.RunID) == "" {
		return fmt.Errorf("job_id and run_id are required")
	}
	if strings.TrimSpace(r.TransformationVersion) == "" {
		return fmt.Errorf("transformation_version is required")
	}
	if strings.TrimSpace(r.ETLManifestPath) == "" {
		return fmt.Errorf("etl_manifest_path is required")
	}
	if strings.TrimSpace(r.InputLayer) == "" || strings.TrimSpace(r.OutputLayer) == "" {
		return fmt.Errorf("input_layer and output_layer are required")
	}
	if r.OutputLayer != "silver" && r.OutputLayer != "gold" {
		return fmt.Errorf("output_layer must be silver or gold")
	}
	if len(r.Quality.Checks) == 0 {
		return fmt.Errorf("quality.checks must not be empty")
	}
	return nil
}

func WriteFile(path string, r Report) error {
	if err := r.Validate(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// LoadFile reads and validates a spark-etl dq-report v1 document.
func LoadFile(path string) (Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Report{}, err
	}
	var r Report
	if err := json.Unmarshal(data, &r); err != nil {
		return Report{}, fmt.Errorf("decode spark-etl dq-report: %w", err)
	}
	if err := r.Validate(); err != nil {
		return Report{}, err
	}
	return r, nil
}
