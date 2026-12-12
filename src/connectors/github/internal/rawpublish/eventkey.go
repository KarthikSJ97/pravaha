package rawpublish

import (
	"github.com/KarthikSJ97/pravaha/src/internal/githubarchive"
)

// EventID extracts the GitHub event id from a GH Archive JSON line.
func EventID(line []byte) (string, error) {
	return githubarchive.EventID(line)
}

// SourceUnitID returns the pravaha source unit identifier for headers and keys.
func SourceUnitID(eventID string) string {
	return githubarchive.SourceUnitID(eventID)
}