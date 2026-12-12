#!/bin/sh
# Ensure shared volume /var/lib/pravaha is writable by nonroot (UID 65532).
set -euo pipefail
mkdir -p /var/lib/pravaha
chown -R 65532:65532 /var/lib/pravaha
exec su-exec 65532:65532 "$@"