package replaywf

const (
	WorkflowName = "ReplayWorkflow"
	PlanName     = "ReplayPlan"
	PublishName  = "ReplayPublish"
)

// Input is the Cadence workflow argument (JSON).
type Input struct {
	RunID               string  `json:"run_id"`
	DatasetManifestPath string  `json:"dataset_manifest_path"`
	MessagesPerSecond   float64 `json:"messages_per_second,omitempty"`
	SpeedMultiplier     float64 `json:"speed_multiplier,omitempty"`
	TopicPartitions     int     `json:"topic_partitions,omitempty"`
	ReplicationFactor   int     `json:"replication_factor,omitempty"`
}

// Result is the workflow/activity output (isolation names + counts).
type Result struct {
	RunID           string `json:"run_id"`
	DatasetID       string `json:"dataset_id,omitempty"`
	RawTopic        string `json:"raw_topic"`
	NormalizedTopic string `json:"normalized_topic"`
	HDFSRootPrefix  string `json:"hdfs_root_prefix"`
	UnitCount       int    `json:"unit_count"`
	UnitsPublished  int    `json:"units_published"`
	IdempotentSkip  bool   `json:"idempotent_skip,omitempty"`
}

// WorkflowID is the deterministic Cadence id for a replay run.
func WorkflowID(runID string) string {
	return "pravaha/replay/" + runID
}
