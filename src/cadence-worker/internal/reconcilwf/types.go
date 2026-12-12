package reconcilwf

const (
	WorkflowName = "ReconcileWorkflow"
	PlanName     = "ReconcilePlan"
	CheckName    = "ReconcileCheck"

	JobBronzeToSilver = "osm-bronze-to-silver"
	JobSilverToGold   = "osm-silver-to-gold"
)

// Input is the Cadence workflow argument (JSON).
type Input struct {
	RunID      string   `json:"run_id"`
	IngestDate string   `json:"ingest_date"`
	PathPrefix string   `json:"path_prefix,omitempty"`
	Jobs       []string `json:"jobs,omitempty"`
	HDFSRoot   string   `json:"hdfs_root,omitempty"`
}

// Check is one named assertion (lake metadata, not Spark execution).
type Check struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

// JobResult is reconciliation for one Spark job_id.
type JobResult struct {
	JobID             string  `json:"job_id"`
	ETLManifestPath   string  `json:"etl_manifest_path"`
	DQReportPath      string  `json:"dq_report_path"`
	SinkRecordCount   uint64  `json:"sink_record_count,omitempty"`
	SparkInputRecords uint64  `json:"spark_input_records,omitempty"`
	Passed            bool    `json:"passed"`
	Checks            []Check `json:"checks"`
}

// Result is the workflow/activity output.
type Result struct {
	RunID      string      `json:"run_id"`
	IngestDate string      `json:"ingest_date"`
	PathPrefix string      `json:"path_prefix"`
	Jobs       []JobResult `json:"jobs"`
	Passed     bool        `json:"passed"`
}

// WorkflowID is the deterministic Cadence id for a Spark run's reconcile.
func WorkflowID(runID string) string {
	return "pravaha/reconcile/" + runID
}
