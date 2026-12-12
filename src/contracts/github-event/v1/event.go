package v1

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Event is one GH Archive JSON line (raw Kafka value on pravaha.github.raw.events).
type Event struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Actor     json.RawMessage `json:"actor"`
	Repo      json.RawMessage `json:"repo"`
	Payload   json.RawMessage `json:"payload"`
	Public    *bool           `json:"public"`
	CreatedAt string          `json:"created_at"`
	Org       json.RawMessage `json:"org,omitempty"`
}

// Validate checks fields required before envelope mapping (slice 6+).
func (e *Event) Validate() error {
	if strings.TrimSpace(e.ID) == "" {
		return errors.New("id is required")
	}
	if strings.TrimSpace(e.Type) == "" {
		return errors.New("type is required")
	}
	if strings.TrimSpace(e.CreatedAt) == "" {
		return errors.New("created_at is required")
	}
	if _, err := time.Parse(time.RFC3339, e.CreatedAt); err != nil {
		return fmt.Errorf("created_at: %w", err)
	}
	if len(e.Actor) == 0 || !json.Valid(e.Actor) {
		return errors.New("actor is required")
	}
	if len(e.Repo) == 0 || !json.Valid(e.Repo) {
		return errors.New("repo is required")
	}
	if len(e.Payload) == 0 || !json.Valid(e.Payload) {
		return errors.New("payload is required")
	}
	return nil
}

// Parse decodes and validates a raw Kafka message value.
func Parse(raw []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(raw, &e); err != nil {
		return Event{}, fmt.Errorf("decode github event: %w", err)
	}
	if err := e.Validate(); err != nil {
		return Event{}, err
	}
	return e, nil
}
