#!/usr/bin/env bash
# Create dev Kafka topics (ADR 0004, 0008, 0025). Values from PRAVAHA_* / KAFKA_BOOTSTRAP in .env.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:?KAFKA_BOOTSTRAP is required}"
RF="${PRAVAHA_KAFKA_REPLICATION_FACTOR:?PRAVAHA_KAFKA_REPLICATION_FACTOR is required}"

create() {
  local topic=$1
  local partitions=$2
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor "$RF"
  echo "topic ready: $topic (partitions=$partitions rf=$RF)"
}

PARTITIONS="${PRAVAHA_OSM_RAW_PARTITIONS:?PRAVAHA_OSM_RAW_PARTITIONS is required}"
create "${PRAVAHA_OSM_RAW_TOPIC:?PRAVAHA_OSM_RAW_TOPIC is required}" "$PARTITIONS"
create "${PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC:?PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC is required}" "$PARTITIONS"

PARTITIONS_NORM="${PRAVAHA_OSM_NORMALIZED_PARTITIONS:?PRAVAHA_OSM_NORMALIZED_PARTITIONS is required}"
create "${PRAVAHA_OSM_NORMALIZED_TOPIC:?PRAVAHA_OSM_NORMALIZED_TOPIC is required}" "$PARTITIONS_NORM"

PARTITIONS_GH_RAW="${PRAVAHA_GITHUB_RAW_PARTITIONS:?PRAVAHA_GITHUB_RAW_PARTITIONS is required}"
create "${PRAVAHA_GITHUB_RAW_EVENTS_TOPIC:?PRAVAHA_GITHUB_RAW_EVENTS_TOPIC is required}" "$PARTITIONS_GH_RAW"

PARTITIONS_GH_NORM="${PRAVAHA_GITHUB_NORMALIZED_PARTITIONS:?PRAVAHA_GITHUB_NORMALIZED_PARTITIONS is required}"
create "${PRAVAHA_GITHUB_NORMALIZED_TOPIC:?PRAVAHA_GITHUB_NORMALIZED_TOPIC is required}" "$PARTITIONS_GH_NORM"

echo "kafka topic init complete"