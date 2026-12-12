# Ingestion observability (source labels)

Phase 7 adds a bounded Prometheus label `source` (`osm` | `github`) on live and replay
ingest workers (connectors, normalizers, HDFS sinks). `ingestion_mode` and `replay_run_id`
from Phase 3 still apply on pipeline workers.

## Live stack

After `make dev-up`, scrape endpoints expose labels on every counter/gauge:

```bash
curl -s http://localhost:18082/metrics | grep 'source="osm"'
curl -s http://localhost:18094/metrics | grep 'source="github"'
curl -s http://localhost:18083/metrics | grep 'source="osm"'
curl -s http://localhost:18095/metrics | grep 'source="github"'
```

Concurrent smoke (both connectors + pipeline skeleton healthy):

```bash
make dev-smoke-dual-source
```

## PromQL examples

Normalized throughput by source (live only):

```promql
sum by (source) (
  rate(pravaha_osm_normalizer_events_published_total{ingestion_mode="live"}[5m])
  or rate(pravaha_github_normalizer_events_published_total{ingestion_mode="live"}[5m])
)
```

Live vs replay for one source:

```promql
sum by (ingestion_mode) (
  rate(pravaha_github_normalizer_events_published_total{source="github"}[5m])
)
```

HDFS landing (OSM single stream; GitHub raw + normalized):

```promql
sum by (source) (
  rate(pravaha_osm_hdfs_sink_records_committed_total{ingestion_mode="live"}[5m])
  or rate(pravaha_github_hdfs_sink_normalized_records_committed_total{ingestion_mode="live"}[5m])
)
```

## Grafana

- URL: http://localhost:13000 (user `admin`, password from `GRAFANA_ADMIN_PASSWORD` in `.env`)
- Datasource: Prometheus at `http://prometheus:9090` (provisioned on container start)
- Dashboard: **Pravaha ingestion by source** (`uid=pravaha-ingestion-source`), folder **Pravaha**

Panels use the same expressions as above. Replay workers appear when `make dev-up-replay` is
running (`ingestion_mode="replay"`, `source` still `osm` or `github`).

See also [benchmarking.md](benchmarking.md) for replay-only queries.