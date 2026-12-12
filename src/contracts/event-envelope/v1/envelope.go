package v1

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const SchemaVersion = 1

// Envelope is the v1 logical event wrapper. Source-specific semantics live in payload and extensions.
type Envelope struct {
	SchemaVersion  int             `json:"schema_version"`
	Source         string          `json:"source"`
	SourceEventID  string          `json:"source_event_id"`
	SourceCursor   string          `json:"source_cursor,omitempty"`
	EventTime      *time.Time      `json:"event_time,omitempty"`
	IngestedAt     time.Time       `json:"ingested_at"`
	EntityType     string          `json:"entity_type,omitempty"`
	EntityID       string          `json:"entity_id,omitempty"`
	Operation      string          `json:"operation,omitempty"`
	PayloadFormat  string          `json:"payload_format"`
	Payload        json.RawMessage `json:"payload"`
	ReplayRunID    *string         `json:"replay_run_id"`
	Extensions     map[string]any  `json:"extensions,omitempty"`
}

// Validate checks required fields and version without asserting source-specific payload shape.
func (e *Envelope) Validate() error {
	if e.SchemaVersion != SchemaVersion {
		return fmt.Errorf("schema_version: want %d, got %d", SchemaVersion, e.SchemaVersion)
	}
	if e.Source == "" {
		return errors.New("source is required")
	}
	if e.SourceEventID == "" {
		return errors.New("source_event_id is required")
	}
	if e.IngestedAt.IsZero() {
		return errors.New("ingested_at is required")
	}
	if e.PayloadFormat == "" {
		return errors.New("payload_format is required")
	}
	if len(e.Payload) == 0 {
		return errors.New("payload is required")
	}
	return nil
}