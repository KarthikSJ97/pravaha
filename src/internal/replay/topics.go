package replay

import "fmt"

// Topic names for an isolated replay run (ADR 0013).
const (
	segmentReplay = "replay"
	segmentOSM    = "osm"
)

func prefix(runID string) (string, error) {
	if err := ValidateRunID(runID); err != nil {
		return "", err
	}
	return fmt.Sprintf("pravaha.%s.%s", segmentReplay, runID), nil
}

// RawReplicationTopic returns the replay raw replication topic for runID.
func RawReplicationTopic(runID string) (string, error) {
	p, err := prefix(runID)
	if err != nil {
		return "", err
	}
	return p + ".osm.raw.replication", nil
}

// NormalizedEventsTopic returns the replay normalized topic for runID.
func NormalizedEventsTopic(runID string) (string, error) {
	p, err := prefix(runID)
	if err != nil {
		return "", err
	}
	return p + ".osm.normalized.events", nil
}

// HDFSRootPrefix returns the lake path prefix for replay landings.
func HDFSRootPrefix(runID string) (string, error) {
	if err := ValidateRunID(runID); err != nil {
		return "", err
	}
	return fmt.Sprintf("pravaha/replay/run_id=%s", runID), nil
}