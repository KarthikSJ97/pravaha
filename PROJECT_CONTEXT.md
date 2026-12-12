# Pravaha — Distributed Event Ingestion & Data Processing Platform

## Canonical Project Context for Development and Cursor

**Project name:** Pravaha (प्रवाह)  
**Tagline:** Data in motion. Intelligence at scale.

**Document status:** Project baseline / living specification\
**Primary objective:** Demonstrate high-throughput event ingestion,
reliable distributed processing, fault recovery, and queryable data
storage.\
**Initial sources:** OpenStreetMap (OSM), followed by GitHub public
events.\
**AI/LLM:** Explicitly out of scope for the initial phases.

------------------------------------------------------------------------

# 1. Project vision

Build a source-agnostic distributed data platform that can ingest large
volumes of genuine events, buffer them durably, process them reliably,
store them in a data lake, and expose the resulting datasets for
analytical queries.

The project is primarily an engineering showcase. It should demonstrate
real distributed-systems and data-engineering capabilities rather than
simply deploying a collection of popular technologies.

The platform must be able to:

1.  Ingest data from independent external sources.
2.  Handle both bulk snapshots and continuous/incremental event feeds.
3.  Sustain configurable ingestion rates measured in events/second and
    events/minute.
4.  Buffer bursts without losing events.
5.  Apply backpressure when downstream components cannot keep up.
6.  Recover from process, broker, and storage failures.
7.  Handle retries and duplicate delivery safely.
8.  Preserve source ordering where the source provides an ordering
    mechanism.
9.  Persist raw and normalized data in HDFS.
10. Process data in distributed batches using Spark where the workload
    justifies it.
11. Orchestrate long-running data workflows using Cadence.
12. Make curated datasets queryable through Hive Metastore and
    Presto-compatible SQL.
13. Provide measurable evidence of throughput, correctness, latency, and
    recovery.

The platform should later support more sources without requiring a
redesign of the shared ingestion infrastructure.

## What success means

A successful project is not merely a pipeline that moves messages from
Kafka to HDFS.

It must demonstrate, with repeatable tests and recorded metrics, that:

-   Events accepted at the ingestion boundary are accounted for
    downstream.
-   Duplicate delivery does not silently create duplicate logical
    records in curated outputs.
-   A restart does not cause an unaccounted gap in source checkpoints.
-   A failed HDFS write does not cause Kafka offsets to be committed
    prematurely.
-   A slow consumer creates observable lag and backpressure rather than
    silent data loss.
-   Reprocessing a committed input range is safe and deterministic.
-   The system's throughput limits and bottlenecks can be identified
    from measurements.

------------------------------------------------------------------------

# 2. Scope and non-goals

## In scope

-   OSM current-state snapshot ingestion.
-   OSM forward replication ingestion.
-   OSM replication-diff parsing and normalization.
-   GitHub public event ingestion as a second source.
-   Kafka-based durable buffering.
-   HDFS raw and curated data storage.
-   Explicit Spark ETL pipelines with Bronze, Silver, and Gold data layers.
-   Full-stack containerized development and distributed-test environments using Docker/Compose.
-   Distributed batch processing with Spark.
-   Cadence workflows for bulk jobs, backfills, reconciliation,
    compaction, and recovery.
-   Hive Metastore and Presto-compatible analytics.
-   Metrics, dashboards, benchmark tooling, and failure testing.
-   Reusable source connector and ingestion abstractions.

## Explicitly out of scope initially

-   Building a Google Maps competitor.
-   User-facing geographic search or navigation.
-   Collecting every historical OSM revision indefinitely.
-   Keeping every raw event forever.
-   LLM/RAG/Text-to-SQL integration.
-   Generating fake business events to inflate benchmark results.
-   Claiming exactly-once delivery across unrelated systems without a
    demonstrated transactional design.
-   Adding technologies solely to make the architecture look impressive.

AI can be considered after the ingestion and data platform is stable.

------------------------------------------------------------------------

# 3. Initial data sources

## 3.1 OpenStreetMap --- first source

OSM is the first source because it provides real geographic data, an
initial dataset, and an incremental replication mechanism.

OSM data contains: - Nodes - Ways - Relations - Tags and metadata -
Create, modify, and delete operations in replication diffs

### Initial data strategy

Use a current-state regional extract for the initial bootstrap. Start
with Karnataka as the initial geographic scope, subject to the
availability and correctness of the chosen extract.

Then consume OSM forward replication diffs from a recorded replication
sequence.

The snapshot and replication stream must be aligned. Record the
snapshot's source timestamp and replication sequence where available. Do
not assume that an arbitrary regional extract and an independently
selected replication sequence form a consistent starting point.

If the selected extract does not expose sufficient replication metadata,
document and implement a reconciliation/bootstrap procedure before
claiming gap-free snapshot-to-stream continuity.

### Important geographic correctness rule

Do not filter changes only by the changed node's current
latitude/longitude.

That approach can miss: - Ways whose geometry changes because one of
their nodes changes. - Relations that reference ways or other
relations. - Objects crossing the regional boundary. - Deletions where
the deleted object's previous geometry is needed. - Objects whose
membership changes affect a regional feature.

The first ingestion benchmark may measure raw diff parsing and
approximate filtering separately. The production regional dataset must
use a correctness-aware spatial extraction strategy and clearly document
its limitations.

### OSM event identity and ordering

Use a stable identity for each primitive change. A candidate logical
identity is:

`source + replication_sequence + object_type + object_id + object_version + operation`

Validate that this identity is unique for the actual source format
before relying on it.

Keep the replication sequence as source progress metadata. Preserve the
original source payload or a durable reference to it so that parsing and
normalization can be audited.

The OSM replication sequence is a source cursor; it is not the same
thing as a Kafka offset.

## 3.2 GitHub public events --- second source

GitHub is the second source to prove that the platform is not
OSM-specific.

Use a genuine public event source such as GitHub Archive or another
supported public event feed. Confirm the selected source's current
availability, terms, schema, access constraints, and historical
retention before implementation.

GitHub event data has a different shape and collection pattern from
OSM: - Event records are already discrete events. - Collection may be
based on time-based archive files or a live feed. - Event identifiers
and timestamps must be retained. - The source's coverage and omissions
must be documented.

Do not assume GitHub's public event feed represents all GitHub activity.
It is a public event dataset with source-specific coverage limitations.

## 3.3 Genuine data versus stress-test data

Use genuine source payloads for the primary benchmark.

There are two distinct benchmark modes:

**Live mode** - Consume events as they become available from the
source. - Report the actual observed source rate. - Do not accelerate or
extrapolate this rate.

**Replay mode** - Replay a captured, genuine source dataset at a
configurable rate. - Replay can be accelerated to test system
capacity. - Preserve source event content and identity. - Use an
isolated benchmark namespace, topic, or run identifier so replay cannot
corrupt live ingestion or current-state data. - Report replay throughput
separately from live throughput.

Do not describe accelerated replay throughput as the natural rate of the
source.

If synthetic protocol-level load is ever introduced, label it clearly as
synthetic and keep it separate from genuine-data benchmark results. It
is not required for the initial project.

------------------------------------------------------------------------

# 4. High-level architecture

``` text
                         EXTERNAL DATA SOURCES
                 +----------------+  +------------------+
                 | OpenStreetMap  |  | GitHub public    |
                 | Snapshot       |  | event archives   |
                 | Replication    |  | / event feed     |
                 +-------+--------+  +---------+--------+
                         |                     |
                 +-------v--------+  +---------v--------+
                 | OSM connector  |  | GitHub connector |
                 | Go             |  | Go               |
                 +-------+--------+  +---------+--------+
                         |                     |
                         +----------+----------+
                                    |
                           +--------v--------+
                           | Kafka           |
                           | Durable buffer  |
                           | Source topics   |
                           +--------+--------+
                                    |
                    +---------------+----------------+
                    |                                |
           +--------v---------+             +--------v---------+
           | Raw archive sink |             | Parse / normalize|
           | Java + Hadoop    |             | source-specific  |
           | client           |             | consumers        |
           +--------+---------+             +--------+---------+
                    |                                |
                    |                       +--------v--------+
                    |                       | Normalized Kafka|
                    |                       | topics           |
                    |                       +--------+--------+
                    |                                |
                    |                       +--------v--------+
                    |                       | Curated sink    |
                    |                       | Java + Hadoop    |
                    |                       | client           |
                    |                       +--------+--------+
                    |                                |
                    +---------------+----------------+
                                    |
                              +-----v-----+
                              | HDFS      |
                              | Raw       |
                              | Normalized|
                              | Curated   |
                              +-----+-----+
                                    |
                           +--------v--------+
                           | Spark           |
                           | Batch processing|
                           | Validation      |
                           | Aggregations    |
                           +--------+--------+
                                    |
                           +--------v--------+
                           | Hive Metastore  |
                           +--------+--------+
                                    |
                           +--------v--------+
                           | Presto-compatible|
                           | query engine    |
                           +-----------------+

              Cadence orchestrates bulk and lifecycle workflows.
              Prometheus + Grafana observe the complete pipeline.
```

This is a logical architecture, not a requirement to deploy every
component in the first milestone.

------------------------------------------------------------------------

# 5. Technology choices and responsibilities

Use each technology for a specific reason. Revisit a choice if
implementation or benchmarks show it is unnecessary or unsuitable.

  -----------------------------------------------------------------------
  Technology              Responsibility          Why it belongs
  ----------------------- ----------------------- -----------------------
  Go                      Source connectors and   Efficient concurrent
                          ingestion services      I/O, explicit control
                                                  over polling, parsing,
                                                  batching, and producer
                                                  behavior

  Apache Kafka            Durable event buffer    Burst absorption,
                          and decoupling          partitioned
                                                  parallelism, replay
                                                  within retention,
                                                  consumer lag visibility

  Java                    HDFS writer/sink where  Mature Hadoop
                          native Hadoop client    filesystem APIs and
                          support is useful       predictable integration

  HDFS                    Distributed data lake   Durable storage for
                                                  raw, normalized, and
                                                  curated datasets

  Apache Spark            Distributed bulk        Snapshot
                          processing              transformations,
                                                  validation, large
                                                  backfills, joins,
                                                  aggregation, compaction

  Cadence                 Workflow orchestration  Durable orchestration
                                                  of long-running
                                                  snapshot, backfill,
                                                  reconciliation,
                                                  compaction, and
                                                  recovery workflows

  Hive Metastore          Table and schema        Catalog for lake
                          metadata                datasets

  Presto-compatible       SQL analytics           Query curated data
  engine                                          without building a
                                                  custom query service

  Prometheus              Metrics collection      Throughput, latency,
                                                  lag, errors, and
                                                  resource monitoring

  Grafana                 Dashboards              Operational visibility
                                                  and benchmark reporting
  -----------------------------------------------------------------------

### Spark ETL is an explicit platform capability

Pravaha must demonstrate a complete, observable ETL lifecycle using Apache Spark. ETL is not an incidental implementation detail or merely a future query-preparation step. The source connectors perform source extraction and durable ingestion; Spark performs distributed transformations and loads validated outputs into curated HDFS datasets.

Use a lakehouse-style logical layering convention on HDFS (without implying a particular table format):

- **Bronze / Raw:** Source-faithful payloads and ingestion metadata, written by the ingestion path. Preserve provenance and enough metadata to audit and replay within the configured retention window.
- **Silver / Normalized:** Spark-processed, schema-validated, typed, normalized and deduplicated records. Preserve source identity, event time, ingestion time, source cursor, schema version and quality status.
- **Gold / Curated:** Query-oriented datasets, domain enrichments, aggregates and analytical outputs designed around actual query use cases.

The ETL stages should explicitly cover:

1. **Extract/read:** Read bounded, committed input ranges from Bronze HDFS data (and snapshot inputs where applicable).
2. **Transform:** Parse and validate schemas; normalize source-specific records; handle duplicates and malformed records; enrich where justified; apply source-specific business rules; aggregate or join where useful.
3. **Load/write:** Write Silver and Gold outputs to deterministic, versioned HDFS locations with manifests and a safe publish/commit step.
4. **Reconcile:** Compare input, accepted, rejected/quarantined and output counts, plus stable identities/checksums where appropriate.

OSM examples include parsing nodes/ways/relations, preserving references and tags, validating object relationships, and producing feature and regional aggregates. GitHub examples include normalizing event and repository fields, validating actor/repository references where available, and aggregating activity by event type, repository or language. Do not flatten away source semantics merely to force both sources into identical schemas.

Spark should process bounded batches, snapshots, backfills, joins, aggregations and compaction. Do not launch a Spark job per individual event. Cadence may orchestrate Spark jobs, but Spark owns distributed execution.

### Full-stack containerization is a project requirement

All services required to run, test and demonstrate the platform must have reproducible container-based deployment definitions. This includes Pravaha Go services and the supporting infrastructure. Docker Compose is the standard local integration environment; it is not itself a claim of production-grade orchestration.

The containerized stack should cover, as applicable to the active phase:

- Pravaha connectors, normalizers, sinks, replay tools and Cadence workers (built from project Dockerfiles).
- Kafka broker(s) and their required controller/metadata configuration.
- HDFS NameNode and DataNode(s), with persistent volumes for state.
- Spark master/worker services or the selected Spark deployment mode, with executor connectivity configured correctly.
- Cadence services and required persistence dependencies (including PostgreSQL or the selected supported database).
- Hive Metastore and its backing database.
- Presto-compatible query coordinator and workers.
- Prometheus and Grafana for metrics and dashboards.

Maintain at least two Compose configurations or profiles:

- **Development profile:** smallest practical single-machine topology for feature development and integration tests.
- **Distributed-test profile:** multiple broker/worker/DataNode instances where useful to test partitioning, replication, parallelism, node loss and recovery.

Use health checks, dependency-aware startup, named networks, persistent volumes, resource limits where practical, environment-based configuration, and secrets outside source control. Pin and document compatible image versions. Provide clean startup, shutdown and reset instructions; make destructive volume deletion explicit.

Do not equate multiple containers with a production cluster. Configure Kafka replication/quorums, HDFS replication, Spark executor resources and service discovery deliberately. A single laptop may not have enough resources to run the full distributed profile; document minimum resource expectations and allow components to be started by profile. Kubernetes/Helm may be added later as a deployment target, but is not required for the first implementation.

### Important responsibility boundaries

-   Kafka is the streaming buffer. HDFS is the durable analytical data
    lake.
-   Spark is not automatically required for every incoming event. Use it
    for distributed batch workloads and transformations that benefit
    from it.
-   Cadence should not create one workflow per event. Use it for
    long-running jobs and lifecycle operations.
-   HDFS is not an operational key-value database. Do not use it as if
    it supported efficient per-event in-place updates.
-   The source connector should not own analytical transformations.
-   The query engine should read curated datasets, not become part of
    the ingestion critical path.

### Technology selection notes

-   Use a Kafka-compatible broker only if it satisfies the project's
    durability, partitioning, and operational requirements. Keep the
    initial deployment simple.
-   Choose a Presto-compatible engine based on current compatibility and
    maintenance needs. Trino is a reasonable candidate; document the
    exact choice rather than using the names interchangeably.
-   Avoid introducing Schema Registry, Kubernetes, service mesh, or
    additional databases until a concrete requirement exists.
-   Keep local development possible with Docker Compose or an equivalent
    lightweight environment. A multi-node benchmark environment can be
    added separately.

### Docker deployment layout

Keep deployment assets under `deployments/docker/` (or the equivalent agreed repository location), including:

- `compose.yaml` for the development topology.
- `compose.distributed.yaml` or Compose profiles for multi-node testing.
- Per-service Dockerfiles for Pravaha applications and workers.
- Versioned service configuration templates and initialization scripts.
- Health checks, named volumes, networks and documented resource settings.
- `make` or script targets for build, up, down, logs, status, test and safe reset.

The Compose stack must be introduced incrementally. A service should be added when its implementation phase needs it; do not require every future component to be running before the first ingestion milestone.

------------------------------------------------------------------------

# 6. Data flow

## 6.1 Snapshot/bootstrap flow

1.  Start a Cadence workflow for a named source and snapshot.
2.  Download the selected OSM regional snapshot.
3.  Record source URL, retrieval time, checksum, extract scope, and
    available source sequence/timestamp metadata.
4.  Store the unmodified snapshot in the HDFS raw zone.
5.  Run Spark to parse, validate, normalize, and transform the snapshot.
6.  Write the normalized bootstrap dataset to a versioned HDFS location.
7.  Validate counts, schema, object references, and spatial scope.
8.  Publish the bootstrap version as the active baseline only after
    validation succeeds.
9.  Establish the incremental replication starting point using verified
    source metadata and reconciliation rules.

Do not expose a partially written snapshot as the active dataset.

## 6.2 Incremental event flow

1.  Connector fetches the next source unit (for OSM, a replication
    diff).
2.  Validate source sequence, timestamp, response integrity, and
    expected format.
3.  Publish the source payload or source unit to its Kafka raw topic.
4.  Wait for Kafka acknowledgement according to the configured
    durability policy.
5.  Advance the source checkpoint only after the durable publish
    acknowledgement.
6.  A source-specific parser consumes the raw source topic.
7.  Expand source units into normalized logical events.
8.  Validate required fields and schema version.
9.  Publish normalized events to the normalized topic.
10. A sink consumes normalized events in batches.
11. Write immutable files to HDFS.
12. Commit Kafka consumer offsets only after the corresponding HDFS
    batch is durably finalized.
13. Spark later processes committed HDFS ranges into curated datasets.

For OSM, one replication diff can contain multiple primitive changes.
Report both source units/diffs and expanded logical object-change
events. Do not count one diff as one OSM object event.

## 6.3 GitHub event flow

1.  Connector discovers the next archive file or source page/window.
2.  Fetch and validate the source payload.
3.  Publish source records to a GitHub raw topic or publish the original
    archive plus parsed events, depending on the chosen ingestion
    design.
4.  Normalize each event into the common envelope while retaining
    GitHub-specific fields.
5.  Persist raw and normalized records.
6.  Track archive/time-window progress independently of Kafka offsets.

Do not force GitHub's cursor semantics into OSM's replication-sequence
model. The framework should provide common checkpoint interfaces while
each connector implements source-specific checkpoint behavior.

------------------------------------------------------------------------

# 7. Common event envelope

The shared framework should define a versioned envelope. Source-specific
payloads remain source-specific.

Candidate fields:

``` json
{
  "schema_version": 1,
  "source": "osm",
  "source_event_id": "stable-source-specific-identity",
  "source_cursor": "source-specific-progress-marker",
  "event_time": "source-event-time-if-available",
  "ingested_at": "platform-ingestion-time",
  "entity_type": "node",
  "entity_id": "12345",
  "operation": "modify",
  "payload_format": "source-specific-format",
  "payload": "source-specific-data-or-reference",
  "replay_run_id": null
}
```

This is a conceptual schema, not a final serialization choice.

Requirements: - Version the envelope. - Preserve source-specific
identity and cursor values. - Distinguish source event time from
platform ingestion time. - Do not assume every source has an entity
type, operation, or cursor with identical semantics. - Use optional
fields or source-specific extensions where necessary. - Preserve the
original payload or a durable reference to it. - Define deterministic
serialization and identity rules. - Validate schema compatibility in CI
before changing the contract.

A binary schema format such as Protobuf or Avro may be appropriate for
the Kafka path. Choose one and document the compatibility strategy
before implementing multiple serializers.

------------------------------------------------------------------------

# 8. Correctness and delivery guarantees

Correctness is a first-class requirement. Do not claim global
exactly-once processing unless it is actually proven across every
boundary.

## 8.1 Delivery semantics

Assume at-least-once delivery across service boundaries unless a
specific transactional mechanism proves otherwise.

Design for: - Duplicate source fetches. - Duplicate Kafka delivery. -
Consumer restarts. - Reprocessing after a failed HDFS commit. - Partial
batch failures. - Out-of-order arrival across partitions. - Source
retries and unavailable source intervals.

## 8.2 Stable identity and idempotency

Every normalized event must have a deterministic logical identity.

For OSM, derive it from source sequence and primitive-change identity,
after validating the source's version and operation semantics.

For GitHub, use the source event ID where the selected feed provides
one. If not, define and document a deterministic fallback identity.

Deduplication must be scoped correctly: - Within a source's normal
ingestion history. - Within a replay run or isolated benchmark
namespace. - Within a curated processing batch.

Do not let one benchmark replay suppress events in another replay run.

## 8.3 Checkpoint boundaries

Keep distinct checkpoints for distinct responsibilities:

1.  **Source checkpoint:** last source unit durably accepted by Kafka.
2.  **Parser checkpoint:** last raw Kafka offset range successfully
    transformed and published to the normalized topic.
3.  **HDFS sink checkpoint:** last normalized Kafka offset range durably
    committed to HDFS.
4.  **Curated processing checkpoint:** last input range successfully
    committed to curated output.

Do not collapse these into one global checkpoint.

## 8.4 HDFS sink commit protocol

A recommended initial protocol:

1.  Consume a bounded batch from one Kafka partition.
2.  Determine the exact topic, partition, and offset range.
3.  Write to a temporary HDFS path.
4.  Flush and close the file.
5.  Validate file metadata and record count.
6.  Atomically rename the temporary path to a deterministic committed
    path where the filesystem supports the required semantics.
7.  Write or finalize a commit manifest containing source topic,
    partition, offset range, record count, schema version, and checksum.
8.  Commit Kafka offsets only after the HDFS output is finalized.

A crash after HDFS finalization but before Kafka offset commit may cause
the same input range to be delivered again. The deterministic output
identity and commit manifest must make this retry safe.

Verify the actual atomicity and rename behavior of the chosen HDFS
deployment. Do not assume object-store semantics and HDFS semantics are
interchangeable.

## 8.5 Ordering

Kafka ordering is guaranteed within a partition, not across all
partitions.

Choose keys deliberately: - For OSM, an object-identity key can preserve
ordering for changes to the same object. - Do not claim global ordering
across nodes, ways, and relations. - Source sequence metadata must
remain available for reconciliation. - If a downstream operation
requires dependency-aware ordering, implement and test it explicitly.

## 8.6 Data quality and reconciliation

Track: - Source units fetched. - Source units accepted by Kafka. -
Source sequence gaps. - Logical events parsed. - Parse failures. -
Invalid schema records. - Duplicate identities. - Normalized events
published. - HDFS committed records. - HDFS committed offset ranges. -
Curated records. - Dead-letter records.

For every benchmark run, provide a reconciliation report. The sum of
successful records, explicitly rejected records, and quarantined records
should account for all records entering the measured stage.

Never silently drop malformed records.

------------------------------------------------------------------------

# 9. HDFS data layout and retention

Use separate zones with explicit contracts.

``` text
/data-lake/
  raw/
    osm/
      snapshot/
      replication/
    github/
      archive/

  normalized/
    osm/
      event_date=YYYY-MM-DD/
    github/
      event_date=YYYY-MM-DD/

  curated/
    osm/
      current_state/
      aggregates/
    github/
      events/
      aggregates/

  quarantine/
    osm/
    github/

  metadata/
    manifests/
    checkpoints/
    benchmark_runs/
```

The exact partition layout should be validated against query patterns
and file sizes.

## Retention policy

The project does not need to retain every raw event forever.

Proposed policy: - Keep the initial source snapshot and its metadata. -
Keep raw incremental data for a configurable, bounded retention
window. - Keep normalized event history for a configurable, bounded
retention window. - Keep current-state and curated analytical outputs
according to their usefulness. - Keep benchmark input datasets and
benchmark reports needed to reproduce published results. - Document when
raw data expires and which reprocessing capabilities are consequently
lost.

Do not delete raw data before downstream processing and validation have
completed.

## Small-file management

Avoid creating one HDFS file per event or per tiny batch.

Use bounded writer batches and file rolling based on configurable size
and/or time thresholds. Record: - File count. - Average file size. -
Small-file count. - Files per partition. - Compaction duration.

Spark compaction should be a controlled workflow, not an unbounded
recurring job.

------------------------------------------------------------------------

# 10. Throughput and performance measurement

This project must be measurement-driven.

## 10.1 Metrics

Measure each stage independently.

  -----------------------------------------------------------------------
  Metric                              Meaning
  ----------------------------------- -----------------------------------
  Source units/sec                    Diffs, archive files, or pages
                                      fetched per second

  Logical events/sec                  Individual source events or object
                                      changes accepted

  Logical events/min                  Logical events accepted over a
                                      one-minute window

  Ingest bytes/sec                    Payload bytes accepted at the
                                      ingestion boundary

  Kafka produce rate                  Records and bytes successfully
                                      acknowledged by Kafka

  Kafka consume rate                  Records and bytes read by each
                                      consumer group

  Consumer lag                        Pending Kafka records/offset
                                      distance

  Parse throughput                    Source records transformed into
                                      normalized events per second

  HDFS write throughput               Committed records and bytes per
                                      second

  Spark throughput                    Input records/bytes processed per
                                      second

  End-to-end latency                  Source event time or first-seen
                                      time to durable HDFS commit

  Processing latency                  HDFS commit to curated availability

  Error rate                          Retries, failures, parse errors,
                                      and quarantined records

  Duplicate rate                      Repeated logical identities
                                      detected

  Recovery time                       Time from failure/restart to normal
                                      processing

  Data loss/gap count                 Unaccounted source records or
                                      sequence gaps
  -----------------------------------------------------------------------

Report p50, p95, and p99 latency where the sample size supports
meaningful percentiles.

Events/minute is a derived rate: report the measurement window and
calculation. Do not mix a one-minute peak with a long-run average.

## 10.2 Benchmark modes

Maintain separate benchmark reports for:

1.  Live source ingestion.
2.  Genuine-data accelerated replay.
3.  Bulk snapshot ingestion.
4.  Spark batch processing.
5.  Failure and recovery tests.

For replay benchmarks, record: - Dataset/source and exact time range. -
Number of source units. - Number of logical events. - Total bytes. -
Replay speed multiplier or configured target. - Hardware and cluster
configuration. - Kafka topic/partition count. - Producer and consumer
configuration. - HDFS replication and storage configuration. - Warm-up
period and measurement duration. - Whether the system reached steady
state. - Whether backlog was drained after replay stopped.

Do not compare benchmark numbers from different hardware/configurations
as if they were directly equivalent.

## 10.3 Throughput profiles

Define benchmark profiles only after collecting a baseline.

Example profile names: - `baseline` - `sustained` - `burst` - `recovery`

The configured target rates are test inputs, not claims about
source-native rates. Choose numeric targets after measuring the real
dataset and available hardware.

A benchmark is successful only if it reports both throughput and
correctness. A high rate with missing or duplicated records is a failed
benchmark.

## 10.4 Bottleneck investigation

When throughput plateaus, inspect: - Connector fetch and parse CPU. -
Kafka producer batching and compression. - Broker disk, network,
partitions, and ISR health. - Consumer batch size and processing time. -
HDFS write latency and file rolling. - JVM heap and garbage
collection. - Network throughput. - Spark shuffle, executor utilization,
and skew. - Backpressure and consumer lag.

Change one relevant variable at a time and retain benchmark results for
comparison.

------------------------------------------------------------------------

# 11. Observability

Expose Prometheus metrics from each service and create Grafana
dashboards.

Minimum dashboards:

## Ingestion overview

-   Events/sec and events/min by source.
-   Bytes/sec by source.
-   Source cursor/sequence progress.
-   Source fetch failures.
-   Time since last successful source fetch.

## Kafka

-   Produce rate.
-   Consume rate.
-   Consumer lag.
-   Partition distribution.
-   Broker availability and under-replicated partitions where
    applicable.
-   Retry and publish failures.

## Processing

-   Parse throughput.
-   Processing duration.
-   Batch size.
-   Validation failures.
-   Dead-letter count.
-   Duplicate count.

## HDFS

-   Committed records and bytes.
-   Write latency.
-   File count and average file size.
-   Failed writes.
-   Pending/uncommitted batches.

## End-to-end health

-   Source-to-Kafka delay.
-   Kafka-to-HDFS delay.
-   HDFS-to-curated delay.
-   Last committed source cursor.
-   Reconciliation status.

Metrics must use bounded-cardinality labels. Do not use event IDs,
object IDs, or arbitrary user/source payload values as Prometheus
labels.

------------------------------------------------------------------------

# 12. Cadence workflow responsibilities

Cadence is for durable orchestration of work that spans multiple
operations or can take a long time.

Good candidates: - OSM snapshot bootstrap. - GitHub archive backfill. -
Regional extract rebuild. - Spark transformation jobs. - Data validation
and reconciliation. - HDFS compaction. - Retention cleanup. - Replay
benchmark orchestration. - Recovery and reprocessing of a known source
range.

Do not create a Cadence workflow for every individual event. Kafka and
the streaming consumers handle the high-volume event path.

Workflows should be: - Idempotent where possible. - Retry-aware. -
Observable. - Versioned when workflow behavior changes. - Safe to resume
after worker restarts. - Explicit about their input range and output
version.

Cadence should orchestrate Spark jobs, not replace Spark's distributed
execution engine.

------------------------------------------------------------------------

# 13. Project phases and exit criteria

Build incrementally. Do not begin with the full architecture running at
once.

## Phase 0 --- Repository and engineering foundation

**Goal:** Establish conventions and a reproducible local development
environment.

Deliverables: - Pravaha monorepo or clearly documented multi-repository
decision. - Architecture decision records (ADRs). - Docker Compose
development profile and a documented distributed-test profile. -
Container build definitions for Pravaha services and pinned/configured
infrastructure images. - Persistent volumes, networks, health checks,
configuration and startup/shutdown scripts. - Configuration and
secret-handling conventions. - Structured logging. - Health and
readiness endpoints. - CI build, lint, and unit-test workflows. -
Initial event envelope proposal. - Local development guide.

Exit criteria: - A new developer can build and start the active-phase
environment from documented steps. - Services can be built and tested
independently. - Container health and readiness are observable. -
Persistent data survives normal container restarts. - The distributed
test profile documents which failure and replication scenarios it can
actually validate. -
Configuration is not hard-coded. - Architecture decisions and trade-offs
are recorded.

## Phase 1 --- OSM ingestion foundation

**Goal:** Fetch genuine OSM data and deliver it reliably to Kafka.

Deliverables: - OSM snapshot downloader. - OSM replication reader. -
Source sequence/checkpoint management. - Replication-diff integrity
validation. - Raw Kafka topic. - Source metrics. - Configurable polling
and batching. - Retry and backoff behavior. - Unit and integration
tests.

Exit criteria: - Can bootstrap from a documented snapshot and establish
a verified incremental starting point. - Can consume a sequence of
replication diffs without silently skipping a sequence. - Restarting the
connector does not create an unaccounted source gap. - Duplicate
publication is safe and detectable. - Live rate is measured, not
assumed.

## Phase 2 --- Normalization and durable HDFS landing

**Goal:** Convert source units into logical events and persist them
correctly.

Deliverables: - OSM diff parser. - Versioned common event envelope. -
Normalized Kafka topic. - HDFS raw/normalized sink. - Deterministic file
and batch commit protocol. - Offset management. - Dead-letter/quarantine
handling. - Commit manifests. - HDFS write metrics.

Exit criteria: - A committed Kafka offset range maps to a verifiable
HDFS output range. - Crash tests around file write, rename, manifest,
and offset commit do not cause silent loss. - Replaying an input range
does not create duplicate committed output. - Malformed input is visible
and accounted for. - Record counts and checksums reconcile.

## Phase 3 --- Genuine-data replay and throughput benchmarks

**Goal:** Demonstrate measurable high-rate ingestion using genuine
source payloads.

Deliverables: - Replay runner with configurable rate and speed
multiplier. - Isolated replay topics/checkpoints/output namespace. -
Benchmark dataset manifest. - Repeatable benchmark scripts. -
Prometheus/Grafana dashboards. - Benchmark report format. - Baseline,
sustained, burst, and recovery test scenarios.

Exit criteria: - Can report live and replay rates separately. - Reports
events/sec, events/min, bytes/sec, latency, lag, and error counts. -
Reports the hardware and configuration used. - Can demonstrate the
backlog draining after a replay burst. - Reconciliation proves the
measured input is accounted for. - No benchmark claim is made without a
reproducible run.

## Phase 4 --- Distributed processing with Spark

**Goal:** Use Spark for workloads that benefit from distributed batch
processing.

Deliverables: - Explicit Bronze/Raw, Silver/Normalized and Gold/Curated
HDFS data-layer conventions. - Spark ETL jobs that read bounded,
committed Bronze inputs, transform them, and publish Silver/Gold outputs.
- OSM snapshot parsing and normalization, including node/way/relation
semantics and reference validation. - Schema validation, malformed-row
quarantine, deduplication and source-specific normalization. - Useful
OSM enrichments, regional/feature aggregations and query-oriented Gold
datasets. - Input/output manifests, deterministic output paths and safe
publish/commit behavior. - Incremental processing by committed input
range or watermark. - Compaction and small-file controls. - Spark
metrics, data-quality reports and reproducible ETL benchmarks.

The ETL contract must identify each job's input range, source/schema
version, transformation version, output location, accepted/rejected
counts and commit status. A retry must not expose partial output or
silently double-count a previously committed range.

Exit criteria: - Spark can execute the documented Extract/Read,
Transform, Load and Reconcile stages on a genuine dataset reproducibly.
- Silver and Gold outputs are queryable and have documented schemas and
partitioning. - Failed jobs can be retried without corrupting or
publishing partial committed output. - Duplicate and malformed-record
behavior is tested and visible. - Input, rejected and output counts
reconcile under documented filtering rules. - Query-friendly file sizes
and partitioning are measured. - Spark throughput and end-to-end
HDFS-to-curated latency are reported separately from ingestion rates.

## Phase 5 --- Cadence orchestration

**Goal:** Orchestrate long-running data lifecycle jobs durably.

Deliverables: - Snapshot workflow. - Backfill/replay workflow. - Spark
job workflow. - Validation/reconciliation workflow. - Compaction
workflow. - Retention workflow. - Workflow visibility and failure tests.

Exit criteria: - Worker restart does not lose workflow progress. - Retry
behavior is tested. - Workflow inputs and output versions are
traceable. - Cadence is not used as the per-event transport.

## Phase 6 --- Query layer

**Goal:** Make curated data useful through SQL.

Deliverables: - Hive Metastore integration. - Presto-compatible query
engine. - Table definitions for OSM datasets. - Query examples and
explain plans. - Data freshness and lineage metadata.

Example queries: - Count mapped objects by type and region. - Count
features by OSM tags/categories. - Find recently modified objects in the
retained event window. - Compare curated current-state counts across
snapshot versions. - Inspect event ingestion rates by source and time
window.

Exit criteria: - Queries return results from HDFS-backed curated
tables. - Table schema and partition definitions are reproducible. -
Query performance and freshness are documented.

## Phase 7 --- GitHub source onboarding

**Goal:** Prove the shared platform supports a structurally different
event source.

Deliverables: - GitHub public event connector. - Source-specific
checkpoint implementation. - GitHub event schema and normalization. -
GitHub Kafka topics. - Raw and normalized HDFS datasets. -
Source-specific validation and replay benchmark. - Shared ingestion
dashboards with source labels.

Exit criteria: - GitHub ingestion reuses shared infrastructure without
forcing OSM-specific assumptions into the common framework. - GitHub and
OSM can operate concurrently. - Each source has independent checkpoints,
retries, and correctness reports. - Comparative throughput reports
clearly describe each source and dataset.

## Phase 8 --- Optional AI query interface

**Not part of the initial delivery.**

Possible future design: - Open-weight LLM served locally or through an
inference server. - Tool-calling or Text-to-SQL for structured HDFS
tables through Presto. - RAG only for unstructured documentation or
metadata where semantic retrieval is useful. - SQL allowlists, query
validation, limits, timeouts, and read-only access. - Answers grounded
in query results, dataset versions, and source lineage.

Do not embed every structured event into a vector database merely to
make it searchable by an LLM.

------------------------------------------------------------------------

# 14. Suggested repository structure

Start with a modular structure. Adjust it when real implementation needs
emerge.

``` text
pravaha/
  README.md
  PROJECT_CONTEXT.md
  docs/
    architecture/
      overview.md
      data-flow.md
      correctness.md
      adr/
    operations/
      local-development.md
      deployment.md
      benchmarking.md
    benchmarks/
      reports/

  contracts/
    event-envelope/
    schemas/

  connectors/
    osm/
      cmd/
      internal/
      tests/
    github/
      cmd/
      internal/
      tests/

  services/
    event-normalizer/
    hdfs-sink/
    replay-runner/

  processing/
    spark/
      osm/
      github/
      common/

  orchestration/
    cadence/
      workflows/
      activities/

  deployments/
    docker/
      compose.yaml
      compose.distributed.yaml
      config/
      scripts/
    kubernetes/       # future deployment target, not initial requirement
  infrastructure/
    kafka/
    hdfs/
    spark/
    cadence/
    metastore/
    query-engine/
    monitoring/

  benchmarks/
    datasets/
    configs/
    scripts/

  tools/
    local-dev/
    data-validation/
```

Avoid creating empty packages for every future component. Introduce
modules when their first real implementation is ready.

------------------------------------------------------------------------

# 15. Testing strategy

Testing must cover correctness and failure behavior, not just happy-path
throughput.

## Unit tests

-   Source cursor parsing.
-   Event identity generation.
-   Schema validation.
-   OSM diff parsing.
-   Retry/backoff logic.
-   Batch boundary calculations.
-   Partition-key selection.
-   Checkpoint advancement rules.

## Integration tests

-   Connector to Kafka.
-   Raw topic to normalizer.
-   Normalizer to normalized topic.
-   Kafka sink to HDFS.
-   Spark Bronze-to-Silver ETL, including schema validation, malformed-record quarantine and deduplication.
-   Spark Silver-to-Gold transformations, aggregations and deterministic output publishing.
-   Spark retry after partial task/job failure, verifying no partial output is exposed and committed ranges are not double-counted.
-   Hive Metastore and query engine integration.

## Failure-injection tests

-   Kill connector after source fetch but before Kafka acknowledgement.
-   Kill connector after Kafka acknowledgement but before source
    checkpoint persistence.
-   Kill normalizer after consuming but before publishing normalized
    output.
-   Kill HDFS sink during file write.
-   Kill HDFS sink after final rename but before Kafka offset commit.
-   Restart Kafka consumers with pending messages.
-   Make HDFS temporarily unavailable.
-   Make the source unavailable or return malformed data.
-   Restart Cadence workers during a workflow.
-   Fail a Spark job after partial task completion.

For each test, specify expected replay, checkpoint, output, and
reconciliation behavior.

## Data correctness tests

-   No unaccounted source sequence gaps.
-   Stable event identity.
-   Duplicate detection.
-   Schema compatibility.
-   Valid source timestamps.
-   Valid object references where applicable.
-   Record-count reconciliation.
-   Checksums for immutable input/output artifacts.

------------------------------------------------------------------------

# 16. Security, licensing, and operational hygiene

-   Respect each source's terms, attribution requirements, rate limits,
    and access policies.
-   Review OSM's applicable attribution and ODbL obligations before
    publishing derived datasets.
-   Review GitHub Archive/source terms and GitHub public data policies
    before redistributing datasets.
-   Do not commit credentials or access tokens.
-   Use least-privilege service accounts.
-   Keep secrets outside source control.
-   Record source provenance and dataset version metadata.
-   Make retention and deletion behavior explicit.
-   Do not expose internal HDFS or Kafka endpoints publicly.

This project is a technical platform; public data availability does not
remove licensing or attribution obligations.

------------------------------------------------------------------------

# 17. Architecture decision records

Create an ADR before making decisions that are expensive to reverse.

At minimum, record decisions for: 1. Repository layout. 2. Kafka
distribution and deployment topology. 3. Event serialization and schema
compatibility. 4. Topic naming and partitioning strategy. 5. Source
checkpoint persistence. 6. HDFS file format and commit protocol. 7.
Raw-data retention. 8. Spark execution mode. 9. Cadence deployment and
workflow boundaries. 10. Hive Metastore and Presto-compatible query
engine. 11. Benchmark hardware and repeatability. 12. OSM
snapshot/replication alignment strategy.

Each ADR should include: - Context/problem. - Options considered. -
Decision. - Consequences and trade-offs. - How the decision can be
revisited.

------------------------------------------------------------------------

# 18. Engineering principles and constraints

These rules apply to all implementation work.

1.  Correctness before throughput optimization.
2.  Measure before tuning.
3.  Never invent source volume, benchmark results, or performance
    claims.
4.  Separate live source rates from accelerated replay rates.
5.  Use genuine source data for the primary benchmark.
6.  Keep source-specific behavior inside source connectors or
    source-specific processing.
7.  Keep the shared event contract minimal and versioned.
8.  Treat Kafka offsets, source cursors, and processing checkpoints as
    different concepts.
9.  Design for at-least-once delivery and idempotent processing.
10. Do not claim end-to-end exactly-once semantics without proof.
11. Do not commit consumer offsets before durable downstream output is
    finalized.
12. Do not use HDFS as an online mutable database.
13. Avoid tiny HDFS files.
14. Do not run Spark or Cadence per individual event.
15. Do not add technologies without a workload-based justification.
16. Do not store all raw events indefinitely by default.
17. Keep benchmark runs reproducible and isolated from live data.
18. Every pipeline stage must expose health, throughput, latency, and
    error metrics.
19. Every important data transformation must have tests and a documented
    input/output contract.
20. Prefer small, reviewable changes over large speculative
    implementations.

------------------------------------------------------------------------

# 19. Definition of done for any feature

A feature is not complete merely because the code compiles.

Before calling a feature complete, verify:

-   Requirements and scope are clear.
-   Interfaces and schemas are documented.
-   Configuration is externalized.
-   Unit tests cover normal and edge cases.
-   Integration tests cover relevant service boundaries.
-   Retry and failure behavior are understood.
-   Checkpoint and idempotency behavior are safe.
-   Metrics and structured logs are present.
-   No secrets or machine-specific paths are committed.
-   Documentation and local run instructions are updated.
-   Existing tests still pass.
-   Any performance claim is backed by a reproducible benchmark.

------------------------------------------------------------------------

# 20. Reusable Cursor instructions

Use the following instructions whenever starting a new implementation
task. Keep `PROJECT_CONTEXT.md` attached or included in Cursor's project
context.

## Cursor project-level instructions

You are working on **Pravaha**, a distributed event ingestion and data processing platform.

Treat `PROJECT_CONTEXT.md` as the canonical project specification. Read
the relevant sections before proposing or changing implementation.

### Required behavior

1.  Understand the existing repository and implementation before
    editing.
2.  Do not assume a component exists because it appears in the target
    architecture.
3.  Do not implement future phases unless the task explicitly asks for
    them.
4.  Follow the existing language, package, naming, testing, and
    error-handling conventions.
5.  Keep source-specific logic separate from shared ingestion
    infrastructure.
6.  Preserve checkpoint, ordering, idempotency, and delivery guarantees.
7.  Never commit Kafka offsets before the corresponding durable output
    is finalized.
8.  Never advance a source checkpoint before the source unit has been
    durably accepted by the next boundary.
9.  Do not claim exactly-once processing without proving the full
    boundary behavior.
10. Add metrics and structured logs for new pipeline stages.
11. Add unit and integration tests, including relevant failure cases.
12. Do not invent data rates, dataset sizes, benchmark results, or
    source capabilities.
13. Do not add dependencies or infrastructure without explaining why
    they are needed.
14. Prefer the smallest correct implementation that fits the current
    phase.
15. If a requirement conflicts with the existing architecture or
    correctness guarantees, explain the conflict before coding.

### Before making changes

-   Summarize the current implementation relevant to the task.
-   Identify the files and interfaces likely to change.
-   State the intended data flow.
-   Identify failure modes and checkpoint implications.
-   Propose a small implementation plan.
-   Call out assumptions that need confirmation.

For a small, unambiguous change, keep this analysis concise and proceed.
Do not ask unnecessary questions.

### While implementing

-   Make incremental changes.
-   Reuse existing abstractions where appropriate.
-   Avoid speculative frameworks and unnecessary abstraction.
-   Keep functions focused and error handling explicit.
-   Do not swallow errors.
-   Do not silently discard malformed events.
-   Keep schemas backward-compatible or document the migration.
-   Add tests alongside implementation.

### After implementing

Report: 1. What changed. 2. Important design decisions. 3. Correctness
and failure behavior. 4. Tests run and their results. 5. Configuration
or infrastructure changes. 6. Known limitations and follow-up work.

Do not state that tests passed unless they were actually run.

## Task prompt template

Copy this block and fill in the task when asking Cursor to implement a
feature:

``` text
Read PROJECT_CONTEXT.md first and treat it as the canonical project specification.

Current phase:
[Specify phase]

Task:
[Describe the exact feature or bug]

Expected behavior:
[Describe observable behavior and acceptance criteria]

Constraints:
- Preserve the platform's delivery, checkpoint, ordering, and idempotency guarantees.
- Do not implement future phases unless explicitly requested.
- Do not invent source capabilities or performance numbers.
- Follow existing repository conventions.
- Add appropriate tests, metrics, and documentation.

Before coding:
1. Inspect the existing implementation.
2. Identify the relevant files and interfaces.
3. Explain the proposed change and its failure/retry behavior.
4. Identify any assumptions or design conflicts.

Then implement the smallest correct solution, run relevant tests, and report the actual results.
```

------------------------------------------------------------------------

# 21. First implementation sequence

Do not attempt to build the whole architecture in one pass.

The recommended first tasks are:

1.  Create the `pravaha` repository and add this project context.
2.  Write an architecture overview and the first ADRs.
3.  Set up the Docker Compose development environment, beginning with Kafka and then adding the remaining infrastructure services incrementally.
4.  Implement a small Go source-connector skeleton with configuration,
    health, metrics, and graceful shutdown.
5.  Implement the OSM replication reader and source checkpoint rules.
6.  Publish validated source units to Kafka.
7.  Add a consumer that parses OSM diffs into logical primitive-change
    events.
8.  Add the normalized topic and stable event identity.
9.  Implement the HDFS sink with deterministic batch commits and offset
    safety.
10. Add failure-injection tests before optimizing throughput.
11. Build the genuine-data replay runner and benchmark dashboard.
12. Establish a measured ingestion baseline. Then implement the Spark ETL phase and Cadence orchestration in their planned order.

The order is intentional: first prove reliable ingestion and durable
landing. Then add distributed processing and orchestration where they
provide real value.

------------------------------------------------------------------------

# 22. Project north star

The project's central demonstration should be:

> Given a genuine dataset from an external source, the platform can
> ingest and normalize events at a measured rate, absorb bursts through
> Kafka, persist the data reliably to HDFS, recover from injected
> failures without unaccounted loss, and produce a reconciliation report
> proving what happened.

Everything else---including Spark, Cadence, SQL analytics, a second
source, and eventually AI---should strengthen that demonstration rather
than distract from it.
