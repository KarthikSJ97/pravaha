.PHONY: build build-osm build-github build-github-normalizer build-github-hdfs-sink build-osm-normalizer build-osm-hdfs-sink build-replay-runner build-cadence-worker build-all test vet lint sync-env docker-build dev-up dev-up-hdfs dev-up-replay dev-up-spark dev-up-cadence dev-up-query query-show-catalogs query-register-gold-event-counts query-gold-event-counts query-register-silver-normalized-events query-silver-partitions query-silver-normalized-events query-examples query-explain-examples query-register-etl-lineage query-etl-freshness cadence-domain-describe cadence-tasklist-describe cadence-ping cadence-snapshot cadence-replay cadence-spark cadence-reconcile cadence-compact cadence-retention cadence-resume-probe dev-down dev-status dev-logs dev-reset-volumes osm-snapshot-download osm-bootstrap-align replay-print-topics replay-smoke replay-chain-smoke benchmark-replay-dry-run benchmark-replay-report benchmark-scenario benchmark-scenarios spark-etl-print-paths spark-bronze-dry-run spark-osm-bronze-to-silver spark-etl-checkpoint-unit spark-osm-silver-to-gold spark-osm-gold-query spark-osm-compact-inventory spark-osm-compact-apply spark-osm-retain

GO ?= go
DOCKER_DIR := deployments/docker

build:
	$(GO) build -o bin/platform ./src

build-osm:
	$(GO) build -o bin/osm-connector ./src/connectors/osm

build-github:
	$(GO) build -o bin/github-connector ./src/connectors/github

build-osm-normalizer:
	$(GO) build -o bin/osm-normalizer ./src/processors/osm-normalizer

build-github-normalizer:
	$(GO) build -o bin/github-normalizer ./src/processors/github-normalizer

build-github-hdfs-sink:
	$(GO) build -o bin/github-hdfs-sink ./src/sinks/github-hdfs

build-osm-hdfs-sink:
	$(GO) build -o bin/osm-hdfs-sink ./src/sinks/osm-hdfs

build-replay-runner:
	$(GO) build -o bin/replay-runner ./src/replay-runner

build-cadence-worker:
	$(GO) build -o bin/cadence-worker ./src/cadence-worker

build-all: build build-osm build-github build-github-normalizer build-github-hdfs-sink build-osm-normalizer build-osm-hdfs-sink build-replay-runner build-cadence-worker

test:
	$(GO) test ./src/...

vet:
	$(GO) vet ./src/...

lint:
	golangci-lint run ./src/...

sync-env:
	bash $(DOCKER_DIR)/scripts/sync-env.sh

docker-build:
	docker compose -f $(DOCKER_DIR)/compose.yaml build platform

dev-up:
	bash $(DOCKER_DIR)/scripts/up.sh

dev-smoke-dual-source:
	bash $(DOCKER_DIR)/scripts/dev-smoke-dual-source.sh

dev-up-hdfs:
	bash $(DOCKER_DIR)/scripts/up-hdfs.sh

dev-up-replay:
	bash $(DOCKER_DIR)/scripts/up-replay.sh

dev-up-spark:
	bash $(DOCKER_DIR)/scripts/up-spark.sh

dev-up-cadence:
	bash $(DOCKER_DIR)/scripts/up-cadence.sh

dev-up-query:
	bash $(DOCKER_DIR)/scripts/up-query.sh

query-show-catalogs:
	bash $(DOCKER_DIR)/scripts/query-show-catalogs.sh

# Usage: make query-register-gold-event-counts [PATH_PREFIX=pravaha/replay/run_id=scenario-baseline]
query-register-gold-event-counts:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	bash $(DOCKER_DIR)/scripts/query-register-gold-event-counts.sh

# Usage: make query-gold-event-counts [INGEST_DATE=2026-12-12]
query-gold-event-counts:
	INGEST_DATE="$(INGEST_DATE)" \
	bash $(DOCKER_DIR)/scripts/query-gold-event-counts.sh

# Usage: make query-register-silver-normalized-events [PATH_PREFIX=pravaha/replay/run_id=scenario-baseline]
query-register-silver-normalized-events:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	bash $(DOCKER_DIR)/scripts/query-register-silver-normalized-events.sh

query-silver-partitions:
	bash $(DOCKER_DIR)/scripts/query-silver-partitions.sh

# Usage: make query-silver-normalized-events INGEST_DATE=2026-12-12
query-silver-normalized-events:
	INGEST_DATE="$(INGEST_DATE)" \
	bash $(DOCKER_DIR)/scripts/query-silver-normalized-events.sh

# Usage: make query-examples [INGEST_DATE=2026-12-12]
query-examples:
	INGEST_DATE="$(or $(INGEST_DATE),2026-12-12)" \
	bash $(DOCKER_DIR)/scripts/query-examples.sh

# Usage: make query-explain-examples [INGEST_DATE=2026-12-12]
query-explain-examples:
	INGEST_DATE="$(or $(INGEST_DATE),2026-12-12)" \
	bash $(DOCKER_DIR)/scripts/query-explain-examples.sh

# Usage: make query-register-etl-lineage [PATH_PREFIX=pravaha/replay/run_id=scenario-baseline]
query-register-etl-lineage:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	bash $(DOCKER_DIR)/scripts/query-register-etl-lineage.sh

# Usage: make query-etl-freshness [INGEST_DATE=2026-12-12]
query-etl-freshness:
	INGEST_DATE="$(or $(INGEST_DATE),2026-12-12)" \
	bash $(DOCKER_DIR)/scripts/query-etl-freshness.sh

cadence-domain-describe:
	bash $(DOCKER_DIR)/scripts/cadence-domain-describe.sh

cadence-tasklist-describe:
	bash $(DOCKER_DIR)/scripts/cadence-tasklist-describe.sh

cadence-ping:
	bash $(DOCKER_DIR)/scripts/cadence-ping.sh

# Usage: make cadence-snapshot [REGION=karnataka]
cadence-snapshot:
	REGION="$(or $(REGION),karnataka)" \
	bash $(DOCKER_DIR)/scripts/cadence-snapshot.sh

# Usage: make cadence-resume-probe [RESUME_ID=slice8-1]
cadence-resume-probe:
	RESUME_ID="$(or $(RESUME_ID),slice8-1)" \
	bash $(DOCKER_DIR)/scripts/cadence-resume-probe.sh

# Usage: make cadence-replay [RUN_ID=dev-smoke-1]
cadence-replay:
	bash $(DOCKER_DIR)/scripts/cadence-replay.sh

# Usage: make cadence-spark INGEST_DATE=2026-12-12 [RUN_ID=cadence-spark-1] [PATH_PREFIX=pravaha]
cadence-spark:
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	INGEST_DATE="$(INGEST_DATE)" \
	RUN_ID="$(or $(RUN_ID),cadence-spark-1)" \
	bash $(DOCKER_DIR)/scripts/cadence-spark.sh

# Usage: make cadence-reconcile INGEST_DATE=2026-12-12 [RUN_ID=cadence-spark-1] [PATH_PREFIX=pravaha]
cadence-reconcile:
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	INGEST_DATE="$(INGEST_DATE)" \
	RUN_ID="$(or $(RUN_ID),cadence-spark-1)" \
	bash $(DOCKER_DIR)/scripts/cadence-reconcile.sh

# Usage: make cadence-compact [RUN_ID=cadence-compact-1] [PATH_PREFIX=pravaha] [LAYER=all]
# Apply: make cadence-compact APPLY=true LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 RUN_ID=cadence-compact-b
cadence-compact:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	LAYER="$(or $(LAYER),all)" \
	DATASET="$(DATASET)" \
	INGEST_DATE="$(INGEST_DATE)" \
	APPLY="$(or $(APPLY),false)" \
	RUN_ID="$(or $(RUN_ID),cadence-compact-1)" \
	bash $(DOCKER_DIR)/scripts/cadence-compact.sh

# Usage: make cadence-retention LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 [APPLY=false]
cadence-retention:
	@test -n "$(LAYER)" || (echo "LAYER is required (silver|gold)" >&2; exit 2)
	@test -n "$(DATASET)" || (echo "DATASET is required" >&2; exit 2)
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	LAYER="$(LAYER)" \
	DATASET="$(DATASET)" \
	INGEST_DATE="$(INGEST_DATE)" \
	APPLY="$(or $(APPLY),false)" \
	MAX_FILES="$(or $(MAX_FILES),32)" \
	RUN_ID="$(or $(RUN_ID),cadence-retain-1)" \
	bash $(DOCKER_DIR)/scripts/cadence-retention.sh

dev-down:
	bash $(DOCKER_DIR)/scripts/down.sh

dev-status:
	bash $(DOCKER_DIR)/scripts/status.sh

dev-logs:
	docker compose -f $(DOCKER_DIR)/compose.yaml logs -f --tail=200

dev-reset-volumes:
	PRAVAHA_CONFIRM_DESTROY=yes bash $(DOCKER_DIR)/scripts/reset-volumes.sh

osm-snapshot-download:
	bash $(DOCKER_DIR)/scripts/osm-snapshot-job.sh download

osm-bootstrap-align:
	bash $(DOCKER_DIR)/scripts/osm-snapshot-job.sh align

# Usage: make replay-print-topics RUN_ID=dev-smoke-1 [MODE=replay]
replay-print-topics:
	@test -n "$(RUN_ID)" || (echo "RUN_ID is required, e.g. make replay-print-topics RUN_ID=dev-smoke-1" >&2; exit 2)
	$(GO) run ./src/tools/replay-print-topics -run-id "$(RUN_ID)" -mode "$(or $(MODE),replay)" -source "$(or $(SOURCE),osm)"

replay-smoke:
	bash $(DOCKER_DIR)/scripts/replay-smoke.sh

replay-chain-smoke:
	bash $(DOCKER_DIR)/scripts/replay-chain-smoke.sh

replay-github-chain-smoke:
	bash $(DOCKER_DIR)/scripts/replay-github-chain-smoke.sh

# Usage: make benchmark-replay-dry-run [RUN_ID=dev-smoke-1] [BENCHMARK_SKIP_RUN=true]
benchmark-replay-dry-run:
	bash benchmarks/scripts/replay-dry-run.sh

# Usage: make benchmark-github-replay-dry-run [RUN_ID=dev-smoke-1] [BENCHMARK_SKIP_RUN=true]
benchmark-github-replay-dry-run:
	bash benchmarks/scripts/github-replay-dry-run.sh

# Usage: make benchmark-replay-compare RUN_ID=dev-smoke-1
benchmark-replay-compare:
	bash benchmarks/scripts/compare-replay-sources.sh

# Collect report only (stack must be up): make benchmark-replay-report RUN_ID=dev-smoke-1 REPORT_OUT=benchmarks/reports/foo.json
benchmark-replay-report:
	@test -n "$(RUN_ID)" || (echo "RUN_ID is required" >&2; exit 2)
	@test -n "$(REPORT_OUT)" || (echo "REPORT_OUT is required" >&2; exit 2)
	$(GO) run ./src/tools/benchmark-replay-report -run-id "$(RUN_ID)" -report-out "$(REPORT_OUT)"

benchmark-scenario:
	@test -n "$(SCENARIO)" || (echo "SCENARIO is required (baseline|burst|recovery)" >&2; exit 2)
	bash benchmarks/scripts/run-scenario.sh "$(SCENARIO)"

benchmark-scenarios:
	$(MAKE) benchmark-scenario SCENARIO=baseline
	$(MAKE) benchmark-scenario SCENARIO=burst
	$(MAKE) benchmark-scenario SCENARIO=recovery

spark-etl-print-paths:
	$(GO) run ./src/tools/spark-etl-print-paths \
		-path-prefix "$(or $(PATH_PREFIX),)" \
		-job-id "$(or $(JOB_ID),osm-bronze-to-silver)" \
		-run-id "$(or $(RUN_ID),example-run)" \
		-batch-id "$(or $(BATCH_ID),examplebatch)"

spark-etl-checkpoint-unit:
	PYTHONPATH=processing/spark python3 -m unittest common.test_checkpoint common.test_dq_report common.test_compact_inventory common.test_compact_apply common.test_retain common.test_submit_server -v

spark-bronze-dry-run:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" bash $(DOCKER_DIR)/scripts/spark-bronze-dry-run.sh

# Usage: make spark-osm-bronze-to-silver INGEST_DATE=2026-12-12 RUN_ID=dev-silver-1 [PATH_PREFIX=pravaha]
spark-osm-bronze-to-silver:
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	@test -n "$(RUN_ID)" || (echo "RUN_ID is required" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	INGEST_DATE="$(INGEST_DATE)" \
	RUN_ID="$(RUN_ID)" \
	JOB_ID="$(or $(JOB_ID),osm-bronze-to-silver)" \
	bash $(DOCKER_DIR)/scripts/spark-osm-bronze-to-silver.sh

# Usage: make spark-osm-silver-to-gold INGEST_DATE=2026-12-12 RUN_ID=dev-gold-1 [PATH_PREFIX=pravaha]
spark-osm-silver-to-gold:
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	@test -n "$(RUN_ID)" || (echo "RUN_ID is required" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	INGEST_DATE="$(INGEST_DATE)" \
	RUN_ID="$(RUN_ID)" \
	JOB_ID="$(or $(JOB_ID),osm-silver-to-gold)" \
	bash $(DOCKER_DIR)/scripts/spark-osm-silver-to-gold.sh

# Usage: make spark-osm-gold-query [PATH_PREFIX=pravaha] [INGEST_DATE=2026-12-12]
spark-osm-gold-query:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	INGEST_DATE="$(INGEST_DATE)" \
	bash $(DOCKER_DIR)/scripts/spark-osm-gold-query.sh

# Usage: make spark-osm-compact-inventory [PATH_PREFIX=pravaha] [LAYER=all|silver|gold]
spark-osm-compact-inventory:
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	LAYER="$(or $(LAYER),all)" \
	bash $(DOCKER_DIR)/scripts/spark-osm-compact-inventory.sh

# Usage: make spark-osm-compact-apply LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 RUN_ID=compact-1
spark-osm-compact-apply:
	@test -n "$(LAYER)" || (echo "LAYER is required (silver|gold)" >&2; exit 2)
	@test -n "$(DATASET)" || (echo "DATASET is required" >&2; exit 2)
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	@test -n "$(RUN_ID)" || (echo "RUN_ID is required" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	LAYER="$(LAYER)" \
	DATASET="$(DATASET)" \
	INGEST_DATE="$(INGEST_DATE)" \
	RUN_ID="$(RUN_ID)" \
	bash $(DOCKER_DIR)/scripts/spark-osm-compact-apply.sh

# Usage: make spark-osm-retain LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 RUN_ID=retain-1 [APPLY=false]
spark-osm-retain:
	@test -n "$(LAYER)" || (echo "LAYER is required (silver|gold)" >&2; exit 2)
	@test -n "$(DATASET)" || (echo "DATASET is required" >&2; exit 2)
	@test -n "$(INGEST_DATE)" || (echo "INGEST_DATE is required (YYYY-MM-DD)" >&2; exit 2)
	@test -n "$(RUN_ID)" || (echo "RUN_ID is required" >&2; exit 2)
	PATH_PREFIX="$(or $(PATH_PREFIX),pravaha)" \
	LAYER="$(LAYER)" \
	DATASET="$(DATASET)" \
	INGEST_DATE="$(INGEST_DATE)" \
	RUN_ID="$(RUN_ID)" \
	APPLY="$(or $(APPLY),false)" \
	bash $(DOCKER_DIR)/scripts/spark-osm-retain.sh