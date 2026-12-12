package bootstrap

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/snapshot"
)

// Alignment records a verified replication join point for a snapshot (ADR 0006).
type Alignment struct {
	SchemaVersion              int       `json:"schema_version"`
	SnapshotSHA256             string    `json:"snapshot_sha256_hex"`
	SnapshotDownloadedAt       time.Time `json:"snapshot_downloaded_at"`
	ReplicationBaseURL         string    `json:"replication_base_url"`
	ReplicationSequenceStart   int64     `json:"replication_sequence_start"`
	ReplicationStateTimestamp  string    `json:"replication_state_timestamp,omitempty"`
	AlignedAt                  time.Time `json:"aligned_at"`
	ContinuityClaim            string    `json:"continuity_claim"`
	Notes                      string    `json:"notes,omitempty"`
}

const alignmentSchemaVersion = 1

// Continuity statuses.
const (
	ClaimVerifiedProcedure = "verified_procedure"
	ClaimNotVerified       = "not_verified"
)

// ApplyCheckpoint seeds the source checkpoint to last accepted sequence (start-1).
// Refuses to move an existing checkpoint backwards.
func ApplyCheckpoint(store checkpoint.Store, firstReplicationSequence int64) (int64, error) {
	if firstReplicationSequence < 1 {
		return 0, fmt.Errorf("replication_sequence_start must be >= 1")
	}
	lastAccepted := firstReplicationSequence - 1
	existing, found, err := store.Load()
	if err != nil {
		return 0, err
	}
	if found && existing > lastAccepted {
		return 0, fmt.Errorf("checkpoint already at %d; refusing to seed for start %d", existing, firstReplicationSequence)
	}
	if found && existing == lastAccepted {
		return lastAccepted, nil
	}
	if err := store.Save(lastAccepted); err != nil {
		return 0, err
	}
	return lastAccepted, nil
}

func WriteAlignment(path string, a Alignment) error {
	if a.SchemaVersion == 0 {
		return fmt.Errorf("invalid alignment")
	}
	data, err := json.MarshalIndent(a, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func BuildAlignment(m snapshot.Manifest, replicationBaseURL string, seqStart int64, stateTS string, verified bool, notes string) Alignment {
	claim := ClaimNotVerified
	if verified {
		claim = ClaimVerifiedProcedure
	}
	return Alignment{
		SchemaVersion:             alignmentSchemaVersion,
		SnapshotSHA256:            m.SHA256,
		SnapshotDownloadedAt:      m.DownloadedAt,
		ReplicationBaseURL:        replicationBaseURL,
		ReplicationSequenceStart:  seqStart,
		ReplicationStateTimestamp: stateTS,
		AlignedAt:                 time.Now().UTC(),
		ContinuityClaim:           claim,
		Notes:                     notes,
	}
}