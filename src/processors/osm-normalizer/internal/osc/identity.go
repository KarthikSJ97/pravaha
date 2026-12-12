package osc

import (
	"fmt"
	"strings"
)

// SourceEventID is a deterministic logical identity per PROJECT_CONTEXT §3.1.
func SourceEventID(replicationSequence int64, ch Change) string {
	return fmt.Sprintf("osm:%d:%s:%s:v%s:%s",
		replicationSequence,
		ch.Type,
		ch.ID,
		ch.Version,
		strings.ToLower(ch.Action),
	)
}

// SourceCursor marks replication progress metadata for the diff unit.
func SourceCursor(replicationSequence int64) string {
	return fmt.Sprintf("replication:%d", replicationSequence)
}