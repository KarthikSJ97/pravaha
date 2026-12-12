// Package kafkatopics defines canonical Kafka topic names (ADR 0004).
package kafkatopics

import "strings"

const (
	// OSMRawReplication carries replication diff / change file payloads (opaque bytes).
	OSMRawReplication = "pravaha.osm.raw.replication"
	// OSMRawSnapshot is reserved for snapshot chunk payloads (connector slice 2+).
	OSMRawSnapshot = "pravaha.osm.raw.snapshot"
	// OSMNormalizedEvents carries envelope v1 JSON from the OSM normalizer (Phase 2).
	OSMNormalizedEvents = "pravaha.osm.normalized.events"
)

// DevDefaults match deployments/docker/config/kafka/init-topics.sh.
const (
	DevReplicationPartitions = 6
	DevSnapshotPartitions    = 6
)

// All returns every defined topic constant (for tests and init scripts).
func All() []string {
	return []string{OSMRawReplication, OSMRawSnapshot, OSMNormalizedEvents}
}

// IsPravahaTopic reports whether name follows the platform prefix.
func IsPravahaTopic(name string) bool {
	return strings.HasPrefix(name, "pravaha.")
}