package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

const schemaVersion = 1

// Mode distinguishes live measurement from accelerated replay.
type Mode string

const (
	ModeLive   Mode = "live"
	ModeReplay Mode = "replay"
)

// Manifest describes a reproducible benchmark or replay run (Phase 3).
type Manifest struct {
	SchemaVersion int       `json:"schema_version"`
	RunID         string    `json:"run_id"`
	Mode          Mode      `json:"mode"`
	CreatedAt     time.Time `json:"created_at"`
	DatasetRef    string    `json:"dataset_ref,omitempty"`
	Notes         string    `json:"notes,omitempty"`
	RawTopic      string    `json:"raw_topic"`
	NormalizedTopic string  `json:"normalized_topic,omitempty"`
	HDFSRootPrefix string   `json:"hdfs_root_prefix,omitempty"`
}

func NewManifest(runID string, mode Mode, datasetRef string) (Manifest, error) {
	if mode != ModeLive && mode != ModeReplay {
		return Manifest{}, fmt.Errorf("invalid benchmark mode %q", mode)
	}
	m := Manifest{
		SchemaVersion: schemaVersion,
		RunID:         runID,
		Mode:          mode,
		CreatedAt:     time.Now().UTC(),
		DatasetRef:    datasetRef,
	}
	switch mode {
	case ModeLive:
		if err := replay.ValidateRunID(runID); err != nil {
			return Manifest{}, err
		}
		m.RawTopic = kafkatopics.OSMRawReplication
	case ModeReplay:
		raw, err := replay.RawReplicationTopic(runID)
		if err != nil {
			return Manifest{}, err
		}
		m.RawTopic = raw
		norm, err := replay.NormalizedEventsTopic(runID)
		if err != nil {
			return Manifest{}, err
		}
		hdfs, err := replay.HDFSRootPrefix(runID)
		if err != nil {
			return Manifest{}, err
		}
		m.NormalizedTopic = norm
		m.HDFSRootPrefix = hdfs
	default:
		return Manifest{}, fmt.Errorf("invalid benchmark mode %q", mode)
	}
	return m, nil
}

func (m Manifest) Validate() error {
	if m.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported benchmark manifest schema %d", m.SchemaVersion)
	}
	if err := replay.ValidateRunID(m.RunID); err != nil {
		return err
	}
	if m.Mode != ModeLive && m.Mode != ModeReplay {
		return fmt.Errorf("invalid mode %q", m.Mode)
	}
	if m.RawTopic == "" {
		return fmt.Errorf("raw_topic is required")
	}
	if m.Mode == ModeReplay && (m.NormalizedTopic == "" || m.HDFSRootPrefix == "") {
		return fmt.Errorf("replay manifest requires normalized_topic and hdfs_root_prefix")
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