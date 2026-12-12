#!/usr/bin/env bash
# Create Phase 1 raw topics (ADR 0004). Idempotent via --if-not-exists.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
PARTITIONS="${PRAVAHA_OSM_RAW_PARTITIONS:-6}"
RF="${PRAVAHA_KAFKA_REPLICATION_FACTOR:-1}"

create() {
  local topic=$1
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$PARTITIONS" \
    --replication-factor "$RF"
  echo "topic ready: $topic (partitions=$PARTITIONS rf=$RF)"
}

# Must stay in sync with src/internal/kafkatopics/topics.go
create "pravaha.osm.raw.replication"
create "pravaha.osm.raw.snapshot"

echo "kafka topic init complete"