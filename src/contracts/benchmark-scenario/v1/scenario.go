package v1

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

const schemaVersion = 1

// Scenario describes a repeatable Phase 3 benchmark profile (baseline / burst / recovery).
type Scenario struct {
	SchemaVersion            int            `json:"schema_version"`
	ID                       string         `json:"id"`
	Title                    string         `json:"title"`
	Description              string         `json:"description,omitempty"`
	RunID                    string         `json:"run_id"`
	DatasetRef               string         `json:"dataset_ref"`
	DatasetManifestContainer string         `json:"dataset_manifest_container"`
	ReplayMessagesPerSecond  float64        `json:"replay_messages_per_second"`
	ReplaySpeedMultiplier    float64        `json:"replay_speed_multiplier"`
	WaitSecondsAfterPublish  int            `json:"wait_seconds_after_publish"`
	Recovery                 *RecoverySteps `json:"recovery,omitempty"`
}

type RecoverySteps struct {
	PauseContainer      string `json:"pause_container"`
	PauseSeconds        int    `json:"pause_seconds"`
	PublishWhilePaused  bool   `json:"publish_while_paused"`
	DrainWaitSeconds    int    `json:"drain_wait_seconds"`
}

func LoadFile(path string) (Scenario, error) {
	path = filepath.Clean(path)
	data, err := os.ReadFile(path)
	if err != nil {
		return Scenario{}, err
	}
	var s Scenario
	if err := json.Unmarshal(data, &s); err != nil {
		return Scenario{}, fmt.Errorf("decode scenario: %w", err)
	}
	if err := s.Validate(); err != nil {
		return Scenario{}, err
	}
	return s, nil
}

func (s Scenario) Validate() error {
	if s.SchemaVersion != schemaVersion {
		return fmt.Errorf("unsupported scenario schema %d", s.SchemaVersion)
	}
	if s.ID == "" || s.RunID == "" {
		return fmt.Errorf("id and run_id are required")
	}
	if s.DatasetRef == "" || s.DatasetManifestContainer == "" {
		return fmt.Errorf("dataset_ref and dataset_manifest_container are required")
	}
	if s.ReplayMessagesPerSecond <= 0 || s.ReplaySpeedMultiplier <= 0 {
		return fmt.Errorf("replay rate and speed multiplier must be positive")
	}
	if s.WaitSecondsAfterPublish < 0 {
		return fmt.Errorf("wait_seconds_after_publish must be >= 0")
	}
	if s.Recovery != nil {
		if s.Recovery.PauseContainer == "" || s.Recovery.PauseSeconds < 0 {
			return fmt.Errorf("recovery pause_container required and pause_seconds >= 0")
		}
		if s.Recovery.DrainWaitSeconds <= 0 {
			return fmt.Errorf("recovery drain_wait_seconds must be positive")
		}
	}
	return nil
}