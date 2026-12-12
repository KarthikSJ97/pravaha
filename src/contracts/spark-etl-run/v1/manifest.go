package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

const schemaVersion = 1

// Status of a Spark ETL run commit.
type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusCommitted Status = "committed"
	StatusFailed    Status = "failed"
)

// Manifest records one bounded Spark ETL execution (Phase 4 contract).
type Manifest struct {
	SchemaVersion         int        `json:"schema_version"`
	JobID                 string     `json:"job_id"`
	RunID                 string     `json:"run_id"`
	TransformationVersion string     `json:"transformation_version"`
	Status                Status     `json:"status"`
	StartedAt             time.Time  `json:"started_at"`
	FinishedAt            *time.Time `json:"finished_at,omitempty"`
	Input                 InputSpec  `json:"input"`
	Output                OutputSpec `json:"output"`
	Counts                Counts     `json:"counts"`
	Notes                 string     `json:"notes,omitempty"`
}

// InputSpec references committed Bronze (or Silver) inputs — manifests and/or batch IDs.
type InputSpec struct {
	Layer                 string   `json:"layer"`
	Source                string   `json:"source"`
	EnvelopeSchemaVersion int      `json:"envelope_schema_version,omitempty"`
	BatchIDs              []string `json:"batch_ids,omitempty"`
	BronzeManifestPaths   []string `json:"bronze_manifest_paths,omitempty"`
	HDFSPathPrefix        string   `json:"hdfs_path_prefix,omitempty"`
}

// OutputSpec is the target Silver or Gold location for this run.
type OutputSpec struct {
	Layer        string `json:"layer"`
	Dataset      string `json:"dataset"`
	DataPath     string `json:"data_path"`
	ManifestPath string `json:"manifest_path,omitempty"`
}

// Counts supports reconciliation (accepted + rejected + quarantined ≈ input).
type Counts struct {
	InputRecords uint64 `json:"input_records"`
	Accepted     uint64 `json:"accepted"`
	Rejected     uint64 `json:"rejected"`
	Quarantined  uint64 `json:"quarantined"`
}

func (m Manifest) Validate() error {
	if m.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported spark-etl manifest schema %d", m.SchemaVersion)
	}
	if strings.TrimSpace(m.JobID) == "" || strings.TrimSpace(m.RunID) == "" {
		return fmt.Errorf("job_id and run_id are required")
	}
	if strings.TrimSpace(m.TransformationVersion) == "" {
		return fmt.Errorf("transformation_version is required")
	}
	switch m.Status {
	case StatusPending, StatusRunning, StatusCommitted, StatusFailed:
	default:
		return fmt.Errorf("invalid status %q", m.Status)
	}
	if m.Input.Layer == "" || m.Input.Source == "" {
		return fmt.Errorf("input.layer and input.source are required")
	}
	if len(m.Input.BatchIDs) == 0 && len(m.Input.BronzeManifestPaths) == 0 {
		return fmt.Errorf("input requires batch_ids or bronze_manifest_paths")
	}
	if m.Output.Layer == "" || m.Output.Dataset == "" || m.Output.DataPath == "" {
		return fmt.Errorf("output.layer, dataset, and data_path are required")
	}
	if m.Output.Layer != "silver" && m.Output.Layer != "gold" {
		return fmt.Errorf("output.layer must be silver or gold")
	}
	return nil
}

func WriteFile(path string, m Manifest) error {
	if err := m.Validate(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// LoadFile reads and validates a spark-etl-run v1 manifest.
func LoadFile(path string) (Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("decode spark-etl-run: %w", err)
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}
