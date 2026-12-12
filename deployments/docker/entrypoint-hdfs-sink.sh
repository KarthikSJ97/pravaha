#!/bin/sh
# Ensure HDFS dev landing dir is writable by nonroot (UID 65532).
set -euo pipefail
root="${PRAVAHA_HDFS_DEV_ROOT:-/hdfs}"
mkdir -p "$root"
chown -R 65532:65532 "$root"
exec su-exec 65532:65532 "$@"