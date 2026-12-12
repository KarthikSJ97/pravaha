"""Lake path helpers aligned with src/internal/lakepaths (ADR 0014)."""
from __future__ import annotations


def lake_root(path_prefix: str) -> str:
    p = (path_prefix or "").strip().strip("/")
    return p if p else "pravaha"


def bronze_osm_glob(hdfs_root: str, path_prefix: str, ingest_date: str) -> str:
    root = hdfs_root.rstrip("/")
    prefix = lake_root(path_prefix)
    date_part = ingest_date.strip() if ingest_date.strip() else "*"
    return f"{root}/{prefix}/normalized/osm/ingest_date={date_part}/batch-*.ndjson"


def silver_osm_data_rel(path_prefix: str, dataset: str, ingest_date: str, part_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/silver/osm/{dataset}/ingest_date={ingest_date}/part-{part_id}.parquet"


def silver_osm_partition_rel(path_prefix: str, dataset: str, ingest_date: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/silver/osm/{dataset}/ingest_date={ingest_date}"


def spark_etl_manifest_rel(path_prefix: str, job_id: str, run_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/metadata/manifests/spark-etl/{job_id}/{run_id}.manifest.json"


def spark_etl_dq_report_rel(path_prefix: str, job_id: str, run_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/metadata/manifests/spark-etl/{job_id}/{run_id}.dq.json"


def spark_etl_checkpoint_rel(path_prefix: str, job_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/metadata/checkpoints/spark-etl/{job_id}.checkpoint.json"


def gold_osm_data_rel(path_prefix: str, dataset: str, ingest_date: str, part_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/gold/osm/{dataset}/ingest_date={ingest_date}/part-{part_id}.parquet"


def gold_osm_partition_rel(path_prefix: str, dataset: str, ingest_date: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/gold/osm/{dataset}/ingest_date={ingest_date}"


def gold_osm_glob(hdfs_root: str, path_prefix: str, dataset: str, ingest_date: str = "") -> str:
    root = hdfs_root.rstrip("/")
    prefix = lake_root(path_prefix)
    date_part = ingest_date.strip() if ingest_date.strip() else "*"
    return f"{root}/{prefix}/gold/osm/{dataset}/ingest_date={date_part}/part-*.parquet"


def silver_osm_glob(hdfs_root: str, path_prefix: str, dataset: str, ingest_date: str) -> str:
    root = hdfs_root.rstrip("/")
    prefix = lake_root(path_prefix)
    date_part = ingest_date.strip() if ingest_date.strip() else "*"
    return f"{root}/{prefix}/silver/osm/{dataset}/ingest_date={date_part}/part-*.parquet"


def bronze_osm_batch_rel(path_prefix: str, ingest_date: str, batch_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/normalized/osm/ingest_date={ingest_date}/batch-{batch_id}.ndjson"


def silver_quarantine_rel(path_prefix: str, job_id: str, run_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/quarantine/silver/osm/{job_id}/run_id={run_id}"


def bronze_manifest_rel(path_prefix: str, batch_id: str) -> str:
    root = lake_root(path_prefix)
    return f"{root}/metadata/manifests/normalized/osm/{batch_id}.manifest.json"


def batch_id_from_path(path: str) -> str | None:
    name = path.rsplit("/", maxsplit=1)[-1]
    if not name.startswith("batch-") or not name.endswith(".ndjson"):
        return None
    return name[len("batch-") : -len(".ndjson")]