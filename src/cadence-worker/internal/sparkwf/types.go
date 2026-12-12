package sparkwf

const (
	WorkflowName = "SparkETLWorkflow"
	PlanName     = "SparkPlan"
	SubmitName   = "SparkSubmit"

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

// JobResult is one spark-submit outcome.
type JobResult struct {
	JobID          string   `json:"job_id"`
	Script         string   `json:"script"`
	CheckpointPath string   `json:"checkpoint_path"`
	ManifestPath   string   `json:"manifest_path"`
	IdempotentSkip bool     `json:"idempotent_skip"`
	ExitCode       int      `json:"exit_code"`
	Summary        []string `json:"summary,omitempty"`
}

// Result is the workflow/activity output.
type Result struct {
	RunID      string      `json:"run_id"`
	IngestDate string      `json:"ingest_date"`
	PathPrefix string      `json:"path_prefix"`
	Jobs       []JobResult `json:"jobs"`
}

// SubmitInput is SparkSubmit's argument (one job).
type SubmitInput struct {
	RunID      string `json:"run_id"`
	IngestDate string `json:"ingest_date"`
	PathPrefix string `json:"path_prefix"`
	HDFSRoot   string `json:"hdfs_root"`
	JobID      string `json:"job_id"`
}

// WorkflowID is the deterministic Cadence id for a Spark ETL run.
func WorkflowID(runID string) string {
	return "pravaha/spark-etl/" + runID
}

func ScriptForJob(jobID string) (string, error) {
	switch jobID {
	case JobBronzeToSilver:
		return "/opt/pravaha/processing/spark/osm/bronze_to_silver.py", nil
	case JobSilverToGold:
		return "/opt/pravaha/processing/spark/osm/silver_to_gold.py", nil
	default:
		return "", errUnknownJob(jobID)
	}
}
