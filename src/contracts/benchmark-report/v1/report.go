package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

const schemaVersion = 1

// Report is a reconciliation-oriented benchmark result (Phase 3 slice 5).
type Report struct {
	SchemaVersion  int              `json:"schema_version"`
	GeneratedAt    time.Time        `json:"generated_at"`
	Run            RunRef           `json:"run"`
	Dataset        DatasetSummary   `json:"dataset"`
	Metrics        MetricsSnapshot  `json:"metrics"`
	Reconciliation Reconciliation   `json:"reconciliation"`
	Scenario       string           `json:"scenario,omitempty"`
	ReplayTuning   *ReplayTuning    `json:"replay_tuning,omitempty"`
	Recovery       *RecoveryOutcome `json:"recovery,omitempty"`
	Environment    map[string]string `json:"environment,omitempty"`
}

// ReplayTuning records runner pacing for the benchmark.
type ReplayTuning struct {
	MessagesPerSecond float64 `json:"messages_per_second"`
	SpeedMultiplier   float64 `json:"speed_multiplier"`
}

// RecoveryOutcome documents backlog drain checks (recovery scenario).
type RecoveryOutcome struct {
	PausedService    string `json:"paused_service"`
	PublishWhilePaused bool `json:"publish_while_paused"`
	BacklogDrained   bool   `json:"backlog_drained"`
	Notes            string `json:"notes,omitempty"`
}

type RunRef struct {
	RunID           string `json:"run_id"`
	Mode            string `json:"mode"`
	Source          string `json:"source,omitempty"` // osm or github
	ManifestPath    string `json:"run_manifest_path"`
	RawTopic        string `json:"raw_topic"`
	NormalizedTopic string `json:"normalized_topic,omitempty"`
	HDFSRootPrefix  string `json:"hdfs_root_prefix,omitempty"`
}

type DatasetSummary struct {
	Ref       string `json:"ref"`
	UnitCount int    `json:"unit_count"`
}

// MetricsSnapshot holds replay-scoped counter totals at report time.
type MetricsSnapshot struct {
	RunnerMessagesPublished uint64 `json:"runner_messages_published"`
	RunnerPublishErrors     uint64 `json:"runner_publish_errors"`
	NormalizerRawMessages   uint64 `json:"normalizer_raw_messages"`
	NormalizerEventsPublished uint64 `json:"normalizer_events_published"`
	NormalizerParseErrors     uint64 `json:"normalizer_parse_errors"`
	NormalizerQuarantine      uint64 `json:"normalizer_quarantine"`
	HDFSBatchesCommitted    uint64 `json:"hdfs_batches_committed"`
	HDFSRecordsCommitted    uint64 `json:"hdfs_records_committed"`
	HDFSLandErrors          uint64 `json:"hdfs_land_errors"`
	HDFSQuarantine          uint64 `json:"hdfs_quarantine"`
}

type Reconciliation struct {
	DatasetUnits       int    `json:"dataset_units"`
	RunnerPublished    uint64 `json:"runner_published"`
	HDFSRecordsCommitted uint64 `json:"hdfs_records_committed"`
	PipelineComplete   bool   `json:"pipeline_complete"`
	Notes              string `json:"notes,omitempty"`
}

func (r Report) Validate() error {
	if r.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported report schema %d", r.SchemaVersion)
	}
	if r.Run.RunID == "" {
		return fmt.Errorf("run.run_id is required")
	}
	if r.Dataset.Ref == "" {
		return fmt.Errorf("dataset.ref is required")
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