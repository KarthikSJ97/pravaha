#!/usr/bin/env bash
# Poll replay worker metrics until HDFS has committed records for run_id (or timeout).
set -euo pipefail
RUN_ID="${1:-}"
if [[ -z "${RUN_ID}" ]]; then
  echo "usage: wait-replay-pipeline.sh <run_id> [timeout_seconds]" >&2
  exit 2
fi
TIMEOUT="${2:-120}"
RUNNER_PORT="${PRAVAHA_REPLAY_RUNNER_HOST_PORT:-18085}"
NORM_PORT="${PRAVAHA_OSM_NORMALIZER_REPLAY_HOST_PORT:-18093}"
SINK_PORT="${PRAVAHA_OSM_HDFS_SINK_REPLAY_HOST_PORT:-18086}"

metric_total() {
  local port="$1"
  local name="$2"
  curl -sf "http://127.0.0.1:${port}/metrics" 2>/dev/null \
    | grep "${name}" \
    | grep "replay_run_id=\"${RUN_ID}\"" \
    | awk '{print $NF}' \
    | tail -1
}

end=$((SECONDS + TIMEOUT))
echo "Waiting for replay pipeline run_id=${RUN_ID} (timeout ${TIMEOUT}s)..."
while (( SECONDS < end )); do
  hdfs="$(metric_total "${SINK_PORT}" "pravaha_osm_hdfs_sink_records_committed_total")"
  norm="$(metric_total "${NORM_PORT}" "pravaha_osm_normalizer_events_published_total")"
  runner="$(metric_total "${RUNNER_PORT}" "pravaha_replay_runner_messages_published_total")"
  hdfs="${hdfs:-0}"
  norm="${norm:-0}"
  runner="${runner:-0}"
  echo "  runner=${runner} normalizer_events=${norm} hdfs_records=${hdfs}"
  if awk -v h="${hdfs}" 'BEGIN { exit !(h+0 > 0) }'; then
    echo "Pipeline landed on HDFS."
    exit 0
  fi
  sleep 3
done
echo "Timed out waiting for hdfs_records_committed > 0 (run_id=${RUN_ID})." >&2
exit 1