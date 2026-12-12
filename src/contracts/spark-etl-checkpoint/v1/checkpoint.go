package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const schemaVersion = 1

// Checkpoint is the curated processing cursor for one Spark job (Phase 4 slice 4).
type Checkpoint struct {
	SchemaVersion         int                  `json:"schema_version"`
	JobID                 string               `json:"job_id"`
	Dataset               string               `json:"dataset"`
	TransformationVersion string               `json:"transformation_version"`
	Partitions            map[string]Partition `json:"partitions"`
}

// Partition is the last Bronze input range committed for one ingest_date.
type Partition struct {
	IngestDate string   `json:"ingest_date"`
	BatchIDs   []string `json:"batch_ids"`
	Outputs    []Output `json:"outputs"`
}

// Output is one Silver (or Gold) part published for a partition.
type Output struct {
	PartID      string   `json:"part_id"`
	RunID       string   `json:"run_id"`
	DataPath    string   `json:"data_path"`
	CommittedAt string   `json:"committed_at"`
	BatchIDs    []string `json:"batch_ids,omitempty"`
	Counts      Counts   `json:"counts"`
}

// Counts mirrors spark-etl-run v1 reconciliation fields.
type Counts struct {
	InputRecords uint64 `json:"input_records"`
	Accepted     uint64 `json:"accepted"`
	Rejected     uint64 `json:"rejected"`
	Quarantined  uint64 `json:"quarantined"`
}

func (c Checkpoint) Validate() error {
	if c.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported spark-etl checkpoint schema %d", c.SchemaVersion)
	}
	if strings.TrimSpace(c.JobID) == "" {
		return fmt.Errorf("job_id is required")
	}
	if strings.TrimSpace(c.Dataset) == "" {
		return fmt.Errorf("dataset is required")
	}
	if strings.TrimSpace(c.TransformationVersion) == "" {
		return fmt.Errorf("transformation_version is required")
	}
	for key, p := range c.Partitions {
		if strings.TrimSpace(p.IngestDate) == "" {
			return fmt.Errorf("partition %q missing ingest_date", key)
		}
		if key != p.IngestDate {
			return fmt.Errorf("partition key %q must equal ingest_date %q", key, p.IngestDate)
		}
		if len(p.BatchIDs) == 0 {
			return fmt.Errorf("partition %s requires batch_ids", p.IngestDate)
		}
		if len(p.Outputs) == 0 {
			return fmt.Errorf("partition %s requires at least one output", p.IngestDate)
		}
		for i, o := range p.Outputs {
			if strings.TrimSpace(o.PartID) == "" || strings.TrimSpace(o.RunID) == "" || strings.TrimSpace(o.DataPath) == "" {
				return fmt.Errorf("partition %s output %d needs part_id, run_id, data_path", p.IngestDate, i)
			}
		}
	}
	return nil
}

func WriteFile(path string, c Checkpoint) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if c.Partitions == nil {
		c.Partitions = map[string]Partition{}
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
