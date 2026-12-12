#!/usr/bin/env bash
# Create Phase 1 raw topics (ADR 0004). Values from PRAVAHA_* / KAFKA_BOOTSTRAP in .env.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:?KAFKA_BOOTSTRAP is required}"
PARTITIONS="${PRAVAHA_OSM_RAW_PARTITIONS:?PRAVAHA_OSM_RAW_PARTITIONS is required}"
RF="${PRAVAHA_KAFKA_REPLICATION_FACTOR:?PRAVAHA_KAFKA_REPLICATION_FACTOR is required}"
TOPIC_REPLICATION="${PRAVAHA_OSM_RAW_TOPIC:?PRAVAHA_OSM_RAW_TOPIC is required}"
TOPIC_SNAPSHOT="${PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC:?PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC is required}"
TOPIC_NORMALIZED="${PRAVAHA_OSM_NORMALIZED_TOPIC:?PRAVAHA_OSM_NORMALIZED_TOPIC is required}"
PARTITIONS_NORM="${PRAVAHA_OSM_NORMALIZED_PARTITIONS:?PRAVAHA_OSM_NORMALIZED_PARTITIONS is required}"

create() {
  local topic=$1
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$PARTITIONS" \
    --replication-factor "$RF"
  echo "topic ready: $topic (partitions=$PARTITIONS rf=$RF)"
}

create "$TOPIC_REPLICATION"
create "$TOPIC_SNAPSHOT"

/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic "$TOPIC_NORMALIZED" \
  --partitions "$PARTITIONS_NORM" \
  --replication-factor "$RF"
echo "topic ready: $TOPIC_NORMALIZED (partitions=$PARTITIONS_NORM rf=$RF)"

echo "kafka topic init complete"