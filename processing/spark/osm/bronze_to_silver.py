#!/usr/bin/env python3
"""OSM Bronze envelope NDJSON → Silver Parquet (validate, quarantine, idempotent commit)."""
from __future__ import annotations

import argparse
import glob
import os
import shutil
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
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
from common.envelope import envelope_valid_expr, quarantine_reason_expr  # noqa: E402
from common.manifest import Counts, Manifest, write_manifest_file  # noqa: E402
from common.paths import (  # noqa: E402
    batch_id_from_path,
    bronze_manifest_rel,
    bronze_osm_batch_rel,
    bronze_osm_glob,
    lake_root,
    silver_osm_data_rel,
    silver_osm_partition_rel,
    silver_quarantine_rel,
    spark_etl_checkpoint_rel,
    spark_etl_dq_report_rel,
    spark_etl_manifest_rel,
)

DATASET = "normalized_events"
TRANSFORMATION_VERSION = "v0"
DEFAULT_PART_ID = "0001"


def _list_batch_ids(hdfs_root: str, path_prefix: str, ingest_date: str) -> list[str]:
    pattern = bronze_osm_glob(hdfs_root, path_prefix, ingest_date)
    ids: list[str] = []
    for path in sorted(glob.glob(pattern)):
        bid = batch_id_from_path(path)
        if bid:
            ids.append(bid)
    return ids


def _silver_partition_has_data(partition_abs: str) -> bool:
    if not os.path.isdir(partition_abs):
        return os.path.isfile(partition_abs)
    return bool(glob.glob(os.path.join(partition_abs, "part-*.parquet")))


def _next_part_id(partition_abs: str, requested: str) -> str:
    existing = []
    for path in glob.glob(os.path.join(partition_abs, "part-*.parquet")):
        name = os.path.basename(path)
        # part-0001.parquet
        stem = name[len("part-") : -len(".parquet")]
        existing.append(stem)
    dest = os.path.join(partition_abs, f"part-{requested}.parquet")
    if not os.path.isfile(dest):
        return requested
    nums = []
    for stem in existing:
        try:
            nums.append(int(stem))
        except ValueError:
            continue
    nxt = (max(nums) + 1) if nums else 1
    return f"{nxt:04d}"


def _finalize_single_parquet(staging_dir: str, dest_file: str) -> str:
    """Promote staging to dest. Never overwrites an existing committed file."""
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
    for crc in glob.glob(dest_file + ".crc") + glob.glob(os.path.dirname(dest_file) + "/.*.crc"):
        try:
            os.remove(crc)
        except OSError:
            pass
    return "written"


def _print_summary(
    *,
    bronze_glob: str,
    batch_ids: list[str],
    input_count: int,
    accepted: int,
    rejected: int,
    quarantined: int,
    silver_data_rel: str,
    quarantine_rel: str,
    manifest_rel: str,
    checkpoint_rel: str,
    dq_report_rel: str,
    idempotent_skip: bool,
    silver_write: str,
) -> None:
    print(f"bronze_glob={bronze_glob}")
    print(f"batch_ids={','.join(batch_ids)}")
    print(f"input_records={input_count}")
    print(f"accepted={accepted}")
    print(f"rejected_duplicates={rejected}")
    print(f"quarantined={quarantined}")
    print(f"silver_data_path={silver_data_rel}")
    print(f"quarantine_path={quarantine_rel if quarantined else ''}")
    print(f"spark_etl_manifest={manifest_rel}")
    print(f"spark_etl_checkpoint={checkpoint_rel}")
    print(f"spark_etl_dq_report={dq_report_rel}")
    print(f"idempotent_skip={'true' if idempotent_skip else 'false'}")
    print(f"silver_write={silver_write}")


def main() -> None:
    parser = argparse.ArgumentParser(description="OSM Bronze→Silver ETL (envelope v1, idempotent).")
    parser.add_argument("--hdfs-root", default="/hdfs", help="HDFS dev volume mount")
    parser.add_argument("--path-prefix", default="pravaha", help="Lake prefix (ADR 0013 replay namespaces)")
    parser.add_argument("--ingest-date", required=True, help="Bronze/Silver ingest_date partition YYYY-MM-DD")
    parser.add_argument("--job-id", default="osm-bronze-to-silver")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--part-id", default=DEFAULT_PART_ID, help="Preferred Silver part id (never overwrites)")
    args = parser.parse_args()

    hdfs_root = args.hdfs_root.rstrip("/")
    path_prefix = lake_root(args.path_prefix)
    ingest_date = args.ingest_date.strip()
    bronze_glob = bronze_osm_glob(hdfs_root, path_prefix, ingest_date)
    batch_ids = _list_batch_ids(hdfs_root, path_prefix, ingest_date)

    started = datetime.now(timezone.utc)
    silver_partition_rel = silver_osm_partition_rel(path_prefix, DATASET, ingest_date)
    quarantine_rel = silver_quarantine_rel(path_prefix, args.job_id, args.run_id)
    manifest_rel = spark_etl_manifest_rel(path_prefix, args.job_id, args.run_id)
    dq_rel = spark_etl_dq_report_rel(path_prefix, args.job_id, args.run_id)
    checkpoint_rel = spark_etl_checkpoint_rel(path_prefix, args.job_id)

    partition_abs = f"{hdfs_root}/{silver_partition_rel}"
    quarantine_dir_abs = f"{hdfs_root}/{quarantine_rel}"
    manifest_abs = f"{hdfs_root}/{manifest_rel}"
    dq_abs = f"{hdfs_root}/{dq_rel}"
    checkpoint_abs = f"{hdfs_root}/{checkpoint_rel}"
    staging_parquet = f"{hdfs_root}/{silver_partition_rel}/_staging_run_id={args.run_id}"

    ck = load_checkpoint(checkpoint_abs, args.job_id, DATASET, TRANSFORMATION_VERSION)

    def write_run_manifest(
        *,
        status: str,
        silver_data_rel: str,
        counts: Counts,
        notes: str,
        used_batch_ids: list[str],
    ) -> None:
        m = Manifest(
            job_id=args.job_id,
            run_id=args.run_id,
            transformation_version=TRANSFORMATION_VERSION,
            status=status,
            started_at=started,
            input_layer="bronze",
            input_source="osm",
            batch_ids=used_batch_ids,
            bronze_manifest_paths=[bronze_manifest_rel(path_prefix, b) for b in used_batch_ids],
            hdfs_path_prefix=path_prefix,
            output_dataset=DATASET,
            output_data_path=silver_data_rel,
            counts=counts,
            finished_at=datetime.now(timezone.utc),
            notes=notes,
        )
        write_manifest_file(manifest_abs, m)

    def emit_dq(
        *,
        status: str,
        silver_data_rel: str,
        counts: Counts,
        notes: str,
        idempotent_skip: bool,
    ) -> None:
        abs_out = f"{hdfs_root}/{silver_data_rel}"
        write_quality_report(
            dq_abs,
            QualityReport(
                job_id=args.job_id,
                run_id=args.run_id,
                transformation_version=TRANSFORMATION_VERSION,
                status=status,
                etl_manifest_path=manifest_rel,
                input_layer="bronze",
                output_layer="silver",
                output_dataset=DATASET,
                output_data_path=silver_data_rel,
                started_at=started,
                finished_at=datetime.now(timezone.utc),
                input_records=counts.input_records,
                accepted=counts.accepted,
                rejected=counts.rejected,
                quarantined=counts.quarantined,
                ingest_date=ingest_date,
                idempotent_skip=idempotent_skip,
                notes=notes,
                output_abs=abs_out,
            ),
        )

    def fail(message: str, used_batch_ids: list[str] | None = None) -> None:
        shutil.rmtree(staging_parquet, ignore_errors=True)
        rel = silver_osm_data_rel(path_prefix, DATASET, ingest_date, args.part_id)
        try:
            write_run_manifest(
                status="failed",
                silver_data_rel=rel,
                counts=Counts(),
                notes=message,
                used_batch_ids=used_batch_ids if used_batch_ids is not None else batch_ids,
            )
            emit_dq(status="failed", silver_data_rel=rel, counts=Counts(), notes=message, idempotent_skip=False)
        except OSError:
            pass
        print(message, file=sys.stderr)
        sys.exit(1)

    if not batch_ids:
        fail(f"no bronze batches at {bronze_glob}")

    silver_exists = _silver_partition_has_data(partition_abs)
    try:
        action, read_ids = plan_action(ck, ingest_date, batch_ids, silver_exists, TRANSFORMATION_VERSION)
    except ValueError as exc:
        fail(str(exc))

    if action == "skip":
        tot = ck.total_counts(ingest_date)
        data_rel = ck.latest_data_path(ingest_date) or silver_osm_data_rel(
            path_prefix, DATASET, ingest_date, args.part_id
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
        if os.path.isfile(manifest_abs):
            # Same run_id already recorded; do not rewrite a committed manifest.
            pass
        else:
            write_run_manifest(
                status="committed",
                silver_data_rel=data_rel,
                counts=skip_counts,
                notes=notes,
                used_batch_ids=sorted(ck.committed_batch_ids(ingest_date)) or batch_ids,
            )
        emit_dq(
            status="committed",
            silver_data_rel=data_rel,
            counts=skip_counts,
            notes=notes,
            idempotent_skip=True,
        )
        _print_summary(
            bronze_glob=bronze_glob,
            batch_ids=batch_ids,
            input_count=tot.input_records,
            accepted=tot.accepted,
            rejected=tot.rejected,
            quarantined=tot.quarantined,
            silver_data_rel=data_rel,
            quarantine_rel="",
            manifest_rel=manifest_rel,
            checkpoint_rel=checkpoint_rel,
            dq_report_rel=dq_rel,
            idempotent_skip=True,
            silver_write="skipped",
        )
        return

    spark = (
        SparkSession.builder.appName(f"pravaha-{args.job_id}")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        read_paths = [
            f"{hdfs_root}/{bronze_osm_batch_rel(path_prefix, ingest_date, bid)}" for bid in read_ids
        ]
        raw = spark.read.json(read_paths)
        input_count = raw.count()
        if input_count == 0:
            fail("bronze files matched but zero JSON records", read_ids)

        valid = envelope_valid_expr()
        with_reason = raw.withColumn("_valid", valid).withColumn(
            "_reject_reason", F.when(~valid, quarantine_reason_expr()).otherwise(F.lit(None))
        )

        invalid = with_reason.filter(~F.col("_valid"))
        valid_df = with_reason.filter(F.col("_valid")).drop("_valid", "_reject_reason")

        quarantine_count = invalid.count()

        w = Window.partitionBy("source", "source_event_id").orderBy(
            F.col("ingested_at").desc(), F.col("source_event_id")
        )
        ranked = valid_df.withColumn("_rn", F.row_number().over(w))
        accepted_df = ranked.filter(F.col("_rn") == 1).drop("_rn")
        duplicate_count = valid_df.count() - accepted_df.count()
        accepted_count = accepted_df.count()

        if quarantine_count > 0:
            os.makedirs(quarantine_dir_abs, exist_ok=True)
            quarantine_out = f"{quarantine_dir_abs}/rejected.ndjson"
            (
                invalid.drop("_valid")
                .coalesce(1)
                .write.mode("overwrite")
                .json(quarantine_out + "_spark")
            )
            spark_part = sorted(glob.glob(os.path.join(quarantine_out + "_spark", "part-*.json")))
            if spark_part:
                shutil.move(spark_part[0], quarantine_out)
                shutil.rmtree(quarantine_out + "_spark", ignore_errors=True)

        committed_ids = ck.committed_batch_ids(ingest_date)
        incremental = bool(committed_ids) and set(read_ids).isdisjoint(committed_ids)
        part_id = args.part_id
        if incremental:
            part_id = _next_part_id(partition_abs, args.part_id)
        silver_data_rel = silver_osm_data_rel(path_prefix, DATASET, ingest_date, part_id)
        silver_file_abs = f"{hdfs_root}/{silver_data_rel}"
        silver_write = "none"

        if accepted_count > 0:
            if os.path.isfile(silver_file_abs):
                silver_write = "preserved"
            else:
                if os.path.exists(staging_parquet):
                    shutil.rmtree(staging_parquet, ignore_errors=True)
                accepted_df.coalesce(1).write.mode("overwrite").parquet(staging_parquet)
                silver_write = _finalize_single_parquet(staging_parquet, silver_file_abs)

        total_out = accepted_count + duplicate_count + quarantine_count
        if total_out != input_count:
            fail(
                f"count mismatch: input={input_count} accepted+rejected+quarantined={total_out}",
                read_ids,
            )

        notes = ""
        if silver_write == "preserved":
            notes = "existing_silver_preserved: did not overwrite committed parquet"

        commit_counts = Counts(
            input_records=input_count,
            accepted=accepted_count,
            rejected=duplicate_count,
            quarantined=quarantine_count,
        )
        write_run_manifest(
            status="committed",
            silver_data_rel=silver_data_rel,
            counts=commit_counts,
            notes=notes,
            used_batch_ids=read_ids,
        )
        emit_dq(
            status="committed",
            silver_data_rel=silver_data_rel,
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
                data_path=silver_data_rel,
                committed_at=now_iso(),
                batch_ids=read_ids,
                counts=CkCounts(
                    input_records=input_count,
                    accepted=accepted_count,
                    rejected=duplicate_count,
                    quarantined=quarantine_count,
                ),
            ),
        )
        ck.job_id = args.job_id
        ck.dataset = DATASET
        ck.transformation_version = TRANSFORMATION_VERSION
        write_checkpoint_file(checkpoint_abs, ck)

        _print_summary(
            bronze_glob=bronze_glob,
            batch_ids=read_ids,
            input_count=input_count,
            accepted=accepted_count,
            rejected=duplicate_count,
            quarantined=quarantine_count,
            silver_data_rel=silver_data_rel,
            quarantine_rel=quarantine_rel,
            manifest_rel=manifest_rel,
            checkpoint_rel=checkpoint_rel,
            dq_report_rel=dq_rel,
            idempotent_skip=False,
            silver_write=silver_write,
        )
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 — surface failure in manifest + exit code
        fail(str(exc), read_ids)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()