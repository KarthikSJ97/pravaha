#!/usr/bin/env python3
"""Phase 4 slice 3: OSM Bronze envelope NDJSON → Silver Parquet with validation and quarantine."""
from __future__ import annotations

import argparse
import glob
import os
import shutil
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# Allow imports from processing/spark/common when submitted as a script path.
_SPARK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_ROOT)

from common.envelope import envelope_valid_expr, quarantine_reason_expr  # noqa: E402
from common.manifest import Counts, Manifest, write_manifest_file  # noqa: E402
from common.paths import (  # noqa: E402
    batch_id_from_path,
    bronze_manifest_rel,
    bronze_osm_glob,
    lake_root,
    silver_osm_data_rel,
    silver_osm_partition_rel,
    silver_quarantine_rel,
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


def _finalize_single_parquet(staging_dir: str, dest_file: str) -> None:
    os.makedirs(os.path.dirname(dest_file), exist_ok=True)
    parts = sorted(glob.glob(os.path.join(staging_dir, "part-*.parquet")))
    if not parts:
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


def main() -> None:
    parser = argparse.ArgumentParser(description="OSM Bronze→Silver ETL (envelope v1).")
    parser.add_argument("--hdfs-root", default="/hdfs", help="HDFS dev volume mount")
    parser.add_argument("--path-prefix", default="pravaha", help="Lake prefix (ADR 0013 replay namespaces)")
    parser.add_argument("--ingest-date", required=True, help="Bronze/Silver ingest_date partition YYYY-MM-DD")
    parser.add_argument("--job-id", default="osm-bronze-to-silver")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--part-id", default=DEFAULT_PART_ID, help="Silver part id for deterministic filename")
    args = parser.parse_args()

    hdfs_root = args.hdfs_root.rstrip("/")
    path_prefix = lake_root(args.path_prefix)
    ingest_date = args.ingest_date.strip()
    bronze_glob = bronze_osm_glob(hdfs_root, path_prefix, ingest_date)
    batch_ids = _list_batch_ids(hdfs_root, path_prefix, ingest_date)

    started = datetime.now(timezone.utc)
    silver_data_rel = silver_osm_data_rel(path_prefix, DATASET, ingest_date, args.part_id)
    silver_partition_rel = silver_osm_partition_rel(path_prefix, DATASET, ingest_date)
    quarantine_rel = silver_quarantine_rel(path_prefix, args.job_id, args.run_id)
    manifest_rel = spark_etl_manifest_rel(path_prefix, args.job_id, args.run_id)

    silver_file_abs = f"{hdfs_root}/{silver_data_rel}"
    quarantine_dir_abs = f"{hdfs_root}/{quarantine_rel}"
    manifest_abs = f"{hdfs_root}/{manifest_rel}"
    staging_parquet = f"{hdfs_root}/{silver_partition_rel}/_staging_run_id={args.run_id}"

    def fail(message: str) -> None:
        m = Manifest(
            job_id=args.job_id,
            run_id=args.run_id,
            transformation_version=TRANSFORMATION_VERSION,
            status="failed",
            started_at=started,
            input_layer="bronze",
            input_source="osm",
            batch_ids=batch_ids,
            bronze_manifest_paths=[bronze_manifest_rel(path_prefix, b) for b in batch_ids],
            hdfs_path_prefix=path_prefix,
            output_dataset=DATASET,
            output_data_path=silver_data_rel,
            finished_at=datetime.now(timezone.utc),
            notes=message,
        )
        try:
            write_manifest_file(manifest_abs, m)
        except OSError:
            pass
        print(message, file=sys.stderr)
        sys.exit(1)

    spark = (
        SparkSession.builder.appName(f"pravaha-{args.job_id}")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        if not batch_ids:
            fail(f"no bronze batches at {bronze_glob}")

        raw = spark.read.json(bronze_glob)
        input_count = raw.count()
        if input_count == 0:
            fail("bronze glob matched files but zero JSON records")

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

        if accepted_count > 0:
            if os.path.exists(staging_parquet):
                shutil.rmtree(staging_parquet, ignore_errors=True)
            accepted_df.coalesce(1).write.mode("overwrite").parquet(staging_parquet)
            _finalize_single_parquet(staging_parquet, silver_file_abs)
        elif os.path.isfile(silver_file_abs):
            os.remove(silver_file_abs)

        total_out = accepted_count + duplicate_count + quarantine_count
        if total_out != input_count:
            fail(
                f"count mismatch: input={input_count} accepted+rejected+quarantined={total_out}"
            )

        manifest = Manifest(
            job_id=args.job_id,
            run_id=args.run_id,
            transformation_version=TRANSFORMATION_VERSION,
            status="committed",
            started_at=started,
            input_layer="bronze",
            input_source="osm",
            batch_ids=batch_ids,
            bronze_manifest_paths=[bronze_manifest_rel(path_prefix, b) for b in batch_ids],
            hdfs_path_prefix=path_prefix,
            output_dataset=DATASET,
            output_data_path=silver_data_rel,
            counts=Counts(
                input_records=input_count,
                accepted=accepted_count,
                rejected=duplicate_count,
                quarantined=quarantine_count,
            ),
            finished_at=datetime.now(timezone.utc),
        )
        write_manifest_file(manifest_abs, manifest)

        print(f"bronze_glob={bronze_glob}")
        print(f"batch_ids={','.join(batch_ids)}")
        print(f"input_records={input_count}")
        print(f"accepted={accepted_count}")
        print(f"rejected_duplicates={duplicate_count}")
        print(f"quarantined={quarantine_count}")
        print(f"silver_data_path={silver_data_rel}")
        print(f"quarantine_path={quarantine_rel if quarantine_count else ''}")
        print(f"spark_etl_manifest={manifest_rel}")
    except Exception as exc:  # noqa: BLE001 — surface failure in manifest + exit code
        fail(str(exc))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()