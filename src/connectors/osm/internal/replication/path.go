package replication

import "fmt"

// DiffObjectPath returns the relative path for a planet replication change file.
// Layout: DDD/DDD/DDD.osc.gz (minute/hour replication feeds on planet.openstreetmap.org).
func DiffObjectPath(sequence int64) string {
	if sequence < 0 {
		return ""
	}
	return fmt.Sprintf("%03d/%03d/%03d.osc.gz", sequence/1_000_000, (sequence/1_000)%1_000, sequence%1_000)
}