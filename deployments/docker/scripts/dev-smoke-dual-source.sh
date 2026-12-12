#!/usr/bin/env bash
# Phase 7 slice 9: OSM + GitHub live services healthy together with source metrics.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

bash scripts/up.sh

check_readyz() {
  local name="$1"
  local url="$2"
  if curl -sf "${url}" >/dev/null; then
    echo "OK  ${name} ${url}"
  else
    echo "FAIL ${name} ${url}" >&2
    return 1
  fi
}

OSM_CONN_PORT="${PRAVAHA_OSM_CONNECTOR_HOST_PORT:-18082}"
GH_CONN_PORT="${PRAVAHA_GITHUB_CONNECTOR_HOST_PORT:-18094}"
OSM_NORM_PORT="${PRAVAHA_OSM_NORMALIZER_HOST_PORT:-18083}"
GH_NORM_PORT="${PRAVAHA_GITHUB_NORMALIZER_HOST_PORT:-18095}"
OSM_SINK_PORT="${PRAVAHA_OSM_HDFS_SINK_HOST_PORT:-18084}"
GH_SINK_PORT="${PRAVAHA_GITHUB_HDFS_SINK_HOST_PORT:-18096}"

check_readyz "osm-connector" "http://localhost:${OSM_CONN_PORT}/readyz"
check_readyz "github-connector" "http://localhost:${GH_CONN_PORT}/readyz"
check_readyz "osm-normalizer" "http://localhost:${OSM_NORM_PORT}/readyz"
check_readyz "github-normalizer" "http://localhost:${GH_NORM_PORT}/readyz"
check_readyz "osm-hdfs-sink" "http://localhost:${OSM_SINK_PORT}/readyz"
check_readyz "github-hdfs-sink" "http://localhost:${GH_SINK_PORT}/readyz"

echo "--- source labels (live ingestion_mode) ---"
curl -sf "http://localhost:${OSM_CONN_PORT}/metrics" | grep -m1 'source="osm"' || {
  echo "missing source=osm on osm-connector" >&2
  exit 1
}
curl -sf "http://localhost:${GH_CONN_PORT}/metrics" | grep -m1 'source="github"' || {
  echo "missing source=github on github-connector" >&2
  exit 1
}
curl -sf "http://localhost:${OSM_NORM_PORT}/metrics" | grep -m1 'source="osm"' || exit 1
curl -sf "http://localhost:${GH_NORM_PORT}/metrics" | grep -m1 'source="github"' || exit 1

echo "Dual-source dev smoke passed."