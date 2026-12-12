package replay

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	minRunIDLen = 3
	maxRunIDLen = 64
)

var runIDPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{1,62}[a-z0-9])?$`)

// ValidateRunID checks replay_run_id before embedding in topic or path names.
func ValidateRunID(runID string) error {
	runID = strings.TrimSpace(runID)
	if len(runID) < minRunIDLen || len(runID) > maxRunIDLen {
		return fmt.Errorf("replay run_id length must be %d-%d characters", minRunIDLen, maxRunIDLen)
	}
	if !runIDPattern.MatchString(runID) {
		return fmt.Errorf("replay run_id %q: use lowercase letters, digits, and hyphens only", runID)
	}
	return nil
}