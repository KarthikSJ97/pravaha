#!/bin/sh
# Prepare /var/lib/pravaha (named volume or host bind mount under repo data/).
set -euo pipefail
mkdir -p \
  /var/lib/pravaha/snapshots \
  /var/lib/pravaha/quarantine/osm/raw \
  /var/lib/pravaha/quarantine/github/raw
chown -R 65532:65532 /var/lib/pravaha 2>/dev/null || true
# Bind mounts from the host: keep checkpoints/snapshots writable by nonroot in the container.
chmod -R a+rwX /var/lib/pravaha 2>/dev/null || true
exec su-exec 65532:65532 "$@"