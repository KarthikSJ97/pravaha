package snapshotwf

const (
	WorkflowName  = "SnapshotWorkflow"
	PlanName      = "SnapshotPlan"
	CheckName     = "SnapshotCheck"
	DefaultRegion = "karnataka"
)

// Input is the Cadence workflow argument (JSON).
type Input struct {
	Region       string `json:"region,omitempty"`
	ManifestPath string `json:"manifest_path,omitempty"`
}

// Result is planned bootstrap contract + optional on-disk presence.
type Result struct {
	Region               string `json:"region"`
	SnapshotTopic        string `json:"snapshot_topic"`
	ExpectedManifestPath string `json:"expected_manifest_path"`
	ExpectedAlignPath    string `json:"expected_alignment_path"`
	Present              bool   `json:"present"`
	GeographicScope      string `json:"geographic_scope,omitempty"`
	PayloadFormat        string `json:"payload_format,omitempty"`
}

func WorkflowID(region string) string {
	return "pravaha/snapshot/" + region
}
