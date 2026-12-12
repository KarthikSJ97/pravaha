#!/usr/bin/env python3
"""OSM Silver normalized_events → Gold event_counts (entity_type × operation)."""
from __future__ import annotations

import argparse
import glob
import os
import shutil
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

_SPARK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_ROOT)

from common.checkpoint import (  # noqa: E402
    Counts as CkCounts,
    OutputRef,
    load_checkpoint,
    now_iso,
    plan_action,
    upsert_partition,
    write_checkpoint_file,
)
from common.dq_report import QualityReport, write_quality_report  # noqa: E402
from common.manifest import Counts, Manifest, write_manifest_file  # noqa: E402
from common.paths import (  # noqa: E402
    gold_osm_data_rel,
    gold_osm_partition_rel,
    lake_root,
    silver_osm_glob,
    spark_etl_checkpoint_rel,
    spark_etl_dq_report_rel,
    spark_etl_manifest_rel,
)

SILVER_DATASET = "normalized_events"
GOLD_DATASET = "event_counts"
TRANSFORMATION_VERSION = "v0"
DEFAULT_PART_ID = "0001"


def _list_part_ids(partition_abs: str) -> list[str]:
    ids: list[str] = []
    for path in sorted(glob.glob(os.path.join(partition_abs, "part-*.parquet"))):
        name = os.path.basename(path)
        if name.startswith("part-") and name.endswith(".parquet"):
            ids.append(name[len("part-") : -len(".parquet")])
    return ids


def _gold_has_data(partition_abs: str) -> bool:
    return bool(_list_part_ids(partition_abs))


def _next_part_id(partition_abs: str, requested: str) -> str:
    dest = os.path.join(partition_abs, f"part-{requested}.parquet")
    if not os.path.isfile(dest):
        return requested
    nums = []
    for stem in _list_part_ids(partition_abs):
        try:
            nums.append(int(stem))
        except ValueError:
            continue
    nxt = (max(nums) + 1) if nums else 1
    return f"{nxt:04d}"


def _finalize_single_parquet(staging_dir: str, dest_file: str) -> str:
    if os.path.isfile(dest_file):
        shutil.rmtree(staging_dir, ignore_errors=True)
        return "preserved"
    os.makedirs(os.path.dirname(dest_file), exist_ok=True)
    parts = sorted(glob.glob(os.path.join(staging_dir, "part-*.parquet")))
    if not parts:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise RuntimeError(f"no parquet part files under {staging_dir}")
    shutil.move(parts[0], dest_file)
    for extra in parts[1:]:
        os.remove(extra)
    shutil.rmtree(staging_dir, ignore_errors=True)
    return "written"


def _print_summary(
    *,
    silver_glob: str,
    part_ids: list[str],
    input_count: int,
    gold_rows: int,
    gold_data_rel: str,
    manifest_rel: str,
    checkpoint_rel: str,
    dq_report_rel: str,
    idempotent_skip: bool,
    gold_write: str,
) -> None:
    print(f"silver_glob={silver_glob}")
    print(f"silver_part_ids={','.join(part_ids)}")
    print(f"input_records={input_count}")
    print(f"accepted={input_count}")
    print(f"rejected_duplicates=0")
    print(f"quarantined=0")
    print(f"gold_rows={gold_rows}")
    print(f"gold_data_path={gold_data_rel}")
    print(f"spark_etl_manifest={manifest_rel}")
    print(f"spark_etl_checkpoint={checkpoint_rel}")
    print(f"spark_etl_dq_report={dq_report_rel}")
    print(f"idempotent_skip={'true' if idempotent_skip else 'false'}")
    print(f"gold_write={gold_write}")


def aggregate_event_counts(silver_df, ingest_date: str):
    has_event_time = "event_time" in silver_df.columns
    has_entity_id = "entity_id" in silver_df.columns
    df = silver_df.withColumn("entity_type", F.coalesce(F.col("entity_type"), F.lit("_unknown"))).withColumn(
        "operation", F.coalesce(F.col("operation"), F.lit("_unknown"))
    )
    aggs = [
        F.count(F.lit(1)).alias("event_count"),
        F.min("ingested_at").alias("min_ingested_at"),
        F.max("ingested_at").alias("max_ingested_at"),
    ]
    if has_entity_id:
        aggs.append(F.countDistinct("entity_id").alias("distinct_entity_count"))
    if has_event_time:
        aggs.extend(
            [
                F.min("event_time").alias("min_event_time"),
                F.max("event_time").alias("max_event_time"),
            ]
        )
    out = df.groupBy("entity_type", "operation").agg(*aggs)
    if not has_entity_id:
        out = out.withColumn("distinct_entity_count", F.lit(None).cast("long"))
    if not has_event_time:
        out = out.withColumn("min_event_time", F.lit(None).cast("string")).withColumn(
            "max_event_time", F.lit(None).cast("string")
        )
    return (
        out.withColumn("ingest_date", F.lit(ingest_date))
        .withColumn("source", F.lit("osm"))
        .select(
            "ingest_date",
            "source",
            "entity_type",
            "operation",
            "event_count",
            "distinct_entity_count",
            "min_event_time",
            "max_event_time",
            "min_ingested_at",
            "max_ingested_at",
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="OSM Silver→Gold event_counts ETL.")
    parser.add_argument("--hdfs-root", default="/hdfs")
    parser.add_argument("--path-prefix", default="pravaha")
    parser.add_argument("--ingest-date", required=True)
    parser.add_argument("--job-id", default="osm-silver-to-gold")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--part-id", default=DEFAULT_PART_ID)
    args = parser.parse_args()

    hdfs_root = args.hdfs_root.rstrip("/")
    path_prefix = lake_root(args.path_prefix)
    ingest_date = args.ingest_date.strip()
    silver_glob = silver_osm_glob(hdfs_root, path_prefix, SILVER_DATASET, ingest_date)
    silver_partition_abs = f"{hdfs_root}/{path_prefix}/silver/osm/{SILVER_DATASET}/ingest_date={ingest_date}"
    gold_partition_rel = gold_osm_partition_rel(path_prefix, GOLD_DATASET, ingest_date)
    gold_partition_abs = f"{hdfs_root}/{gold_partition_rel}"
    manifest_rel = spark_etl_manifest_rel(path_prefix, args.job_id, args.run_id)
    dq_rel = spark_etl_dq_report_rel(path_prefix, args.job_id, args.run_id)
    checkpoint_rel = spark_etl_checkpoint_rel(path_prefix, args.job_id)
    manifest_abs = f"{hdfs_root}/{manifest_rel}"
    dq_abs = f"{hdfs_root}/{dq_rel}"
    checkpoint_abs = f"{hdfs_root}/{checkpoint_rel}"
    staging_parquet = f"{gold_partition_abs}/_staging_run_id={args.run_id}"

    started = datetime.now(timezone.utc)
    part_ids = _list_part_ids(silver_partition_abs)
    ck = load_checkpoint(checkpoint_abs, args.job_id, GOLD_DATASET, TRANSFORMATION_VERSION)

    def write_run_manifest(*, status: str, gold_data_rel: str, counts: Counts, notes: str, used_ids: list[str]) -> None:
        m = Manifest(
            job_id=args.job_id,
            run_id=args.run_id,
            transformation_version=TRANSFORMATION_VERSION,
            status=status,
            started_at=started,
            input_layer="silver",
            input_source="osm",
            batch_ids=used_ids,
            bronze_manifest_paths=[],
            hdfs_path_prefix=path_prefix,
            output_layer="gold",
            output_dataset=GOLD_DATASET,
            output_data_path=gold_data_rel,
            counts=counts,
            finished_at=datetime.now(timezone.utc),
            notes=notes,
        )
        write_manifest_file(manifest_abs, m)

    def emit_dq(
        *,
        status: str,
        gold_data_rel: str,
        counts: Counts,
        notes: str,
        idempotent_skip: bool,
    ) -> None:
        write_quality_report(
            dq_abs,
            QualityReport(
                job_id=args.job_id,
                run_id=args.run_id,
                transformation_version=TRANSFORMATION_VERSION,
                status=status,
                etl_manifest_path=manifest_rel,
                input_layer="silver",
                output_layer="gold",
                output_dataset=GOLD_DATASET,
                output_data_path=gold_data_rel,
                started_at=started,
                finished_at=datetime.now(timezone.utc),
                input_records=counts.input_records,
                accepted=counts.accepted,
                rejected=counts.rejected,
                quarantined=counts.quarantined,
                ingest_date=ingest_date,
                idempotent_skip=idempotent_skip,
                notes=notes,
                output_abs=f"{hdfs_root}/{gold_data_rel}",
            ),
        )

    def fail(message: str, used_ids: list[str] | None = None) -> None:
        shutil.rmtree(staging_parquet, ignore_errors=True)
        rel = gold_osm_data_rel(path_prefix, GOLD_DATASET, ingest_date, args.part_id)
        try:
            write_run_manifest(
                status="failed",
                gold_data_rel=rel,
                counts=Counts(),
                notes=message,
                used_ids=used_ids if used_ids is not None else part_ids,
            )
            emit_dq(status="failed", gold_data_rel=rel, counts=Counts(), notes=message, idempotent_skip=False)
        except OSError:
            pass
        print(message, file=sys.stderr)
        sys.exit(1)

    if not part_ids:
        fail(f"no silver parquet at {silver_glob}")

    gold_exists = _gold_has_data(gold_partition_abs)
    try:
        action, read_ids = plan_action(ck, ingest_date, part_ids, gold_exists, TRANSFORMATION_VERSION)
    except ValueError as exc:
        fail(str(exc))

    if action == "skip":
        tot = ck.total_counts(ingest_date)
        data_rel = ck.latest_data_path(ingest_date) or gold_osm_data_rel(
            path_prefix, GOLD_DATASET, ingest_date, args.part_id
        )
        prior = ck.partition(ingest_date)
        prior_run = prior.outputs[-1].run_id if prior and prior.outputs else ""
        notes = (
            f"idempotent_skip: ingest_date={ingest_date} already committed"
            + (f" by run_id={prior_run}" if prior_run else "")
        )
        skip_counts = Counts(
            input_records=tot.input_records,
            accepted=tot.accepted,
            rejected=tot.rejected,
            quarantined=tot.quarantined,
        )
        if not os.path.isfile(manifest_abs):
            write_run_manifest(
                status="committed",
                gold_data_rel=data_rel,
                counts=skip_counts,
                notes=notes,
                used_ids=sorted(ck.committed_batch_ids(ingest_date)) or part_ids,
            )
        emit_dq(
            status="committed",
            gold_data_rel=data_rel,
            counts=skip_counts,
            notes=notes,
            idempotent_skip=True,
        )
        _print_summary(
            silver_glob=silver_glob,
            part_ids=part_ids,
            input_count=tot.input_records,
            gold_rows=0,
            gold_data_rel=data_rel,
            manifest_rel=manifest_rel,
            checkpoint_rel=checkpoint_rel,
            dq_report_rel=dq_rel,
            idempotent_skip=True,
            gold_write="skipped",
        )
        return

    spark = (
        SparkSession.builder.appName(f"pravaha-{args.job_id}")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        read_paths = [
            f"{silver_partition_abs}/part-{pid}.parquet" for pid in read_ids
        ]
        silver_df = spark.read.parquet(*read_paths)
        input_count = silver_df.count()
        if input_count == 0:
            fail("silver parquet matched but zero records", read_ids)

        gold_df = aggregate_event_counts(silver_df, ingest_date)
        gold_rows = gold_df.count()

        committed_ids = ck.committed_batch_ids(ingest_date)
        incremental = bool(committed_ids) and set(read_ids).isdisjoint(committed_ids)
        part_id = args.part_id
        if incremental:
            part_id = _next_part_id(gold_partition_abs, args.part_id)
        gold_data_rel = gold_osm_data_rel(path_prefix, GOLD_DATASET, ingest_date, part_id)
        gold_file_abs = f"{hdfs_root}/{gold_data_rel}"
        gold_write = "none"

        if gold_rows > 0:
            if os.path.isfile(gold_file_abs):
                gold_write = "preserved"
            else:
                if os.path.exists(staging_parquet):
                    shutil.rmtree(staging_parquet, ignore_errors=True)
                gold_df.coalesce(1).write.mode("overwrite").parquet(staging_parquet)
                gold_write = _finalize_single_parquet(staging_parquet, gold_file_abs)

        notes = f"gold_rows={gold_rows}"
        if gold_write == "preserved":
            notes += "; existing_gold_preserved: did not overwrite committed parquet"

        commit_counts = Counts(input_records=input_count, accepted=input_count)
        write_run_manifest(
            status="committed",
            gold_data_rel=gold_data_rel,
            counts=commit_counts,
            notes=notes,
            used_ids=read_ids,
        )
        emit_dq(
            status="committed",
            gold_data_rel=gold_data_rel,
            counts=commit_counts,
            notes=notes,
            idempotent_skip=False,
        )
        upsert_partition(
            ck,
            ingest_date,
            read_ids,
            OutputRef(
                part_id=part_id,
                run_id=args.run_id,
                data_path=gold_data_rel,
                committed_at=now_iso(),
                batch_ids=read_ids,
                counts=CkCounts(input_records=input_count, accepted=input_count),
            ),
        )
        ck.job_id = args.job_id
        ck.dataset = GOLD_DATASET
        ck.transformation_version = TRANSFORMATION_VERSION
        write_checkpoint_file(checkpoint_abs, ck)

        _print_summary(
            silver_glob=silver_glob,
            part_ids=read_ids,
            input_count=input_count,
            gold_rows=gold_rows,
            gold_data_rel=gold_data_rel,
            manifest_rel=manifest_rel,
            checkpoint_rel=checkpoint_rel,
            dq_report_rel=dq_rel,
            idempotent_skip=False,
            gold_write=gold_write,
        )
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001
        fail(str(exc), read_ids)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()