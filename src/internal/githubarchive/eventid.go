// Package githubarchive shares GH Archive JSON helpers for connector and replay-runner.
package githubarchive

import (
	"encoding/json"
	"fmt"
	"strconv"
)

// EventID extracts the GitHub event id from a GH Archive JSON line.
func EventID(line []byte) (string, error) {
	var top struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(line, &top); err != nil {
		return "", fmt.Errorf("decode event id: %w", err)
	}
	if len(top.ID) == 0 || string(top.ID) == "null" {
		return "", fmt.Errorf("event missing id")
	}
	var asString string
	if err := json.Unmarshal(top.ID, &asString); err == nil && asString != "" {
		return asString, nil
	}
	var asNumber float64
	if err := json.Unmarshal(top.ID, &asNumber); err == nil {
		return strconv.FormatInt(int64(asNumber), 10), nil
	}
	return "", fmt.Errorf("unsupported event id type")
}

// SourceUnitID returns the pravaha source unit identifier for headers and keys.
func SourceUnitID(eventID string) string {
	return "github:event:" + eventID
}