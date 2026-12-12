#!/usr/bin/env python3
"""Bounded compact of one Silver/Gold ingest_date partition (ADR 0016 / 0022)."""
from __future__ import annotations

import argparse
import os
import shutil
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession

_SPARK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_ROOT)

from common.compact_apply import (  # noqa: E402
    COMPACTED_NAME,
    compacted_abs,
    list_original_parts,
    partition_abs,
    plan_action,
    promote_staged,
)
from common.dq_report import QualityReport, write_quality_report  # noqa: E402
from common.manifest import Counts, Manifest, write_manifest_file  # noqa: E402
from common.paths import lake_root, spark_etl_dq_report_rel, spark_etl_manifest_rel  # noqa: E402

TRANSFORMATION_VERSION = "v0"
JOB_ID_DEFAULT = "osm-compact-apply"


def _print_summary(
    *,
    layer: str,
    dataset: str,
    ingest_date: str,
    original_count: int,
    input_records: int,
    dest_rel: str,
    manifest_rel: str,
    dq_rel: str,
    idempotent_skip: bool,
    compact_write: str,
) -> None:
    print(f"layer={layer}")
    print(f"dataset={dataset}")
    print(f"ingest_date={ingest_date}")
    print(f"original_part_count={original_count}")
    print(f"input_records={input_records}")
    print(f"accepted={input_records}")
    print(f"rejected=0")
    print(f"quarantined=0")
    print(f"compacted_path={dest_rel}")
    print(f"spark_etl_manifest={manifest_rel}")
    print(f"spark_etl_dq_report={dq_rel}")
    print(f"idempotent_skip={'true' if idempotent_skip else 'false'}")
    print(f"compact_write={compact_write}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Compact one Silver/Gold partition (bounded).")
    parser.add_argument("--hdfs-root", default="/hdfs")
    parser.add_argument("--path-prefix", default="pravaha")
    parser.add_argument("--layer", required=True, choices=["silver", "gold"])
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--ingest-date", required=True)
    parser.add_argument("--job-id", default=JOB_ID_DEFAULT)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    path_prefix = lake_root(args.path_prefix)
    ingest_date = args.ingest_date.strip()
    part = partition_abs(args.hdfs_root, path_prefix, args.layer, args.dataset, ingest_date)
    dest = compacted_abs(part)
    dest_rel = f"{path_prefix}/{args.layer}/osm/{args.dataset}/ingest_date={ingest_date}/{COMPACTED_NAME}"
    manifest_rel = spark_etl_manifest_rel(path_prefix, args.job_id, args.run_id)
    dq_rel = spark_etl_dq_report_rel(path_prefix, args.job_id, args.run_id)
    manifest_abs = f"{args.hdfs_root.rstrip('/')}/{manifest_rel}"
    dq_abs = f"{args.hdfs_root.rstrip('/')}/{dq_rel}"
    originals = list_original_parts(part)
    started = datetime.now(timezone.utc)
    action = plan_action(part)

    def write_run(*, status: str, counts: Counts, notes: str) -> None:
        m = Manifest(
            job_id=args.job_id,
            run_id=args.run_id,
            transformation_version=TRANSFORMATION_VERSION,
            status=status,
            started_at=started,
            input_layer=args.layer,
            input_source="osm",
            batch_ids=[os.path.basename(p) for p in originals] or [COMPACTED_NAME],
            bronze_manifest_paths=[],
            hdfs_path_prefix=path_prefix,
            output_layer=args.layer,
            output_dataset=args.dataset,
            output_data_path=dest_rel,
            counts=counts,
            finished_at=datetime.now(timezone.utc),
            notes=notes,
        )
        write_manifest_file(manifest_abs, m)

    def emit_dq(*, status: str, counts: Counts, notes: str, skip: bool, output_abs: str) -> None:
        write_quality_report(
            dq_abs,
            QualityReport(
                job_id=args.job_id,
                run_id=args.run_id,
                transformation_version=TRANSFORMATION_VERSION,
                status=status,
                etl_manifest_path=manifest_rel,
                input_layer=args.layer,
                output_layer=args.layer,
                output_dataset=args.dataset,
                output_data_path=dest_rel,
                started_at=started,
                finished_at=datetime.now(timezone.utc),
                input_records=counts.input_records,
                accepted=counts.accepted,
                rejected=counts.rejected,
                quarantined=counts.quarantined,
                ingest_date=ingest_date,
                idempotent_skip=skip,
                notes=notes,
                output_abs=output_abs,
            ),
        )

    if action == "empty":
        print(f"no original part-NNNN.parquet under {part}", file=sys.stderr)
        sys.exit(1)

    if action == "skip":
        notes = f"idempotent_skip: {COMPACTED_NAME} already present"
        counts = Counts(input_records=0, accepted=0)
        if not os.path.isfile(manifest_abs):
            write_run(status="committed", counts=counts, notes=notes)
        emit_dq(status="committed", counts=counts, notes=notes, skip=True, output_abs=dest)
        _print_summary(
            layer=args.layer,
            dataset=args.dataset,
            ingest_date=ingest_date,
            original_count=len(originals),
            input_records=0,
            dest_rel=dest_rel,
            manifest_rel=manifest_rel,
            dq_rel=dq_rel,
            idempotent_skip=True,
            compact_write="skipped",
        )
        return

    staging = os.path.join(part, f"_compact_run_id={args.run_id}")
    shutil.rmtree(staging, ignore_errors=True)
    spark = (
        SparkSession.builder.appName(f"pravaha-{args.job_id}")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        df = spark.read.parquet(*originals)
        n = df.count()
        df.coalesce(1).write.mode("overwrite").parquet(staging)
        written = promote_staged(staging, dest)
        counts = Counts(input_records=n, accepted=n)
        notes = f"compacted {len(originals)} original parts into {COMPACTED_NAME}"
        write_run(status="committed", counts=counts, notes=notes)
        emit_dq(status="committed", counts=counts, notes=notes, skip=False, output_abs=dest)
        _print_summary(
            layer=args.layer,
            dataset=args.dataset,
            ingest_date=ingest_date,
            original_count=len(originals),
            input_records=n,
            dest_rel=dest_rel,
            manifest_rel=manifest_rel,
            dq_rel=dq_rel,
            idempotent_skip=False,
            compact_write=written,
        )
    finally:
        spark.stop()
        shutil.rmtree(staging, ignore_errors=True)


if __name__ == "__main__":
    main()
