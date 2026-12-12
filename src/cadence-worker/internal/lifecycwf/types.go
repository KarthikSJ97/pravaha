package lifecycwf

const (
	CompactWorkflowName   = "CompactWorkflow"
	RetentionWorkflowName = "RetentionWorkflow"
	SubmitName            = "LifecycleSubmit"

	JobInventory = "osm-compact-inventory"
	JobApply     = "osm-compact-apply"
	JobRetain    = "osm-retention-delete"
)

// Input is shared by compact and retention workflows.
type Input struct {
	RunID      string `json:"run_id"`
	PathPrefix string `json:"path_prefix,omitempty"`
	HDFSRoot   string `json:"hdfs_root,omitempty"`
	Layer      string `json:"layer,omitempty"`
	Dataset    string `json:"dataset,omitempty"`
	IngestDate string `json:"ingest_date,omitempty"`
	Apply      bool   `json:"apply,omitempty"`
	MaxFiles   int    `json:"max_files,omitempty"`
}

// JobResult is one gateway job outcome.
type JobResult struct {
	JobID          string   `json:"job_id"`
	IdempotentSkip bool     `json:"idempotent_skip"`
	ExitCode       int      `json:"exit_code"`
	Summary        []string `json:"summary,omitempty"`
}

// Result is the workflow output.
type Result struct {
	RunID      string      `json:"run_id"`
	PathPrefix string      `json:"path_prefix"`
	Layer      string      `json:"layer,omitempty"`
	Dataset    string      `json:"dataset,omitempty"`
	IngestDate string      `json:"ingest_date,omitempty"`
	Apply      bool        `json:"apply"`
	Jobs       []JobResult `json:"jobs"`
}

func CompactWorkflowID(runID string) string {
	return "pravaha/compact/" + runID
}

func RetentionWorkflowID(runID string) string {
	return "pravaha/retention/" + runID
}
