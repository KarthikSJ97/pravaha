# Phase 2 crash and replay checks (slice 6)

Manual procedures complement automated tests in `src/sinks/osm-hdfs/internal/commit/`.
Use the development Compose profile with workers enabled.

## Replay / idempotency (no duplicate committed batch)

1. Note a manifest `batch_id` and `offset_ranges` under
   `/hdfs/pravaha/metadata/manifests/normalized/osm/`.
2. Stop `osm-hdfs-sink` with the consumer group **inactive** (only one replica).
3. Reset the sink consumer group offset backward **within a batch** you can afford to
   re-read (test topic or clone), or rely on automated `commit_test` idempotency.
4. Start `osm-hdfs-sink` and confirm **no second NDJSON file** for the same `batch_id`
   and `pravaha_osm_hdfs_sink_manifests_committed_total` does not double for that range.

Automated coverage:

```bash
go test -race -count=1 ./src/sinks/osm-hdfs/internal/commit/...
```

## Crash after NDJSON rename, before manifest

1. While landing is active, `docker compose stop osm-hdfs-sink` during heavy ingest.
2. Inspect `/hdfs/pravaha/normalized/osm/` for `batch-*.ndjson` without a sibling manifest.
3. Restart the sink; finalize should **write the missing manifest** and advance checkpoint
   (`TestFinalizeRecoversAfterDataWithoutManifest`).

## Crash after manifest, before Kafka commit

Kafka may redeliver the offset range. Finalize must hit the existing manifest path,
skip rewriting NDJSON, update checkpoint, and commit (`Skipped: true` in logs).

## Quarantine visibility

Malformed raw (normalizer) and invalid normalized JSON (hdfs sink) must not block the
partition:

```bash
# After injecting bad payload (test only), list quarantine:
docker compose -f deployments/docker/compose.yaml exec osm-normalizer \
  find /var/lib/pravaha/quarantine/osm/raw -name '*.json' | head
docker compose -f deployments/docker/compose.yaml exec osm-hdfs-sink \
  find /hdfs/pravaha/quarantine/osm/normalized -name '*.json' | head
curl -s http://localhost:18083/metrics | grep quarantine
curl -s http://localhost:18084/metrics | grep quarantine
```

See [ADR 0012](../architecture/adr/0012-osm-quarantine-phase2.md).