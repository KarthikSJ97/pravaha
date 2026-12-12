#!/usr/bin/env python3
"""Flatten spark-etl manifests and checkpoint outputs to CSV for Trino (Phase 6 slice 5)."""
from __future__ import annotations

import argparse
import csv
import json
import re
from pathlib import Path

INGEST_RE = re.compile(r"ingest_date=([^/]+)")


def ingest_from_path(data_path: str) -> str:
    m = INGEST_RE.search(data_path or "")
    return m.group(1) if m else ""


def main() -> None:
    parser = argparse.ArgumentParser(description="Materialize ETL lineage CSV under _query_roots/ops.")
    parser.add_argument("--lake-root", default="/hdfs", help="Lake mount (hdfs-data)")
    parser.add_argument("--path-prefix", required=True)
    parser.add_argument("--out-base", required=True, help="e.g. /hdfs/_query_roots/<link>/ops")
    args = parser.parse_args()
    prefix = args.path_prefix.strip().strip("/")
    lake = Path(args.lake_root.rstrip("/"))
    base = Path(args.out_base)
    manifest_glob = lake / prefix / "metadata/manifests/spark-etl"
    checkpoint_glob = lake / prefix / "metadata/checkpoints/spark-etl"

    runs_dir = base / "spark_etl_runs"
    ck_dir = base / "spark_etl_checkpoint_outputs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    ck_dir.mkdir(parents=True, exist_ok=True)

    run_fields = [
        "job_id",
        "run_id",
        "status",
        "transformation_version",
        "started_at",
        "finished_at",
        "input_layer",
        "output_layer",
        "output_dataset",
        "output_data_path",
        "ingest_date",
        "path_prefix",
        "input_records",
        "accepted",
        "rejected",
        "quarantined",
        "notes",
        "manifest_relpath",
    ]
    ck_fields = [
        "job_id",
        "dataset",
        "transformation_version",
        "ingest_date",
        "part_id",
        "run_id",
        "data_path",
        "committed_at",
        "input_records",
        "accepted",
        "rejected",
        "quarantined",
        "checkpoint_relpath",
    ]

    with (runs_dir / "runs.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=run_fields)
        w.writeheader()
        if manifest_glob.is_dir():
            for path in sorted(manifest_glob.glob("*/*.manifest.json")):
                rel = path.relative_to(lake).as_posix()
                with path.open(encoding="utf-8") as mf:
                    m = json.load(mf)
                outp = m.get("output") or {}
                counts = m.get("counts") or {}
                inp = m.get("input") or {}
                data_path = outp.get("data_path") or ""
                w.writerow(
                    {
                        "job_id": m.get("job_id", ""),
                        "run_id": m.get("run_id", ""),
                        "status": m.get("status", ""),
                        "transformation_version": m.get("transformation_version", ""),
                        "started_at": m.get("started_at", ""),
                        "finished_at": m.get("finished_at") or "",
                        "input_layer": inp.get("layer", ""),
                        "output_layer": outp.get("layer", ""),
                        "output_dataset": outp.get("dataset", ""),
                        "output_data_path": data_path,
                        "ingest_date": ingest_from_path(data_path),
                        "path_prefix": prefix,
                        "input_records": counts.get("input_records", ""),
                        "accepted": counts.get("accepted", ""),
                        "rejected": counts.get("rejected", ""),
                        "quarantined": counts.get("quarantined", ""),
                        "notes": m.get("notes", ""),
                        "manifest_relpath": rel,
                    }
                )

    with (ck_dir / "outputs.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=ck_fields)
        w.writeheader()
        if checkpoint_glob.is_dir():
            for path in sorted(checkpoint_glob.glob("*.checkpoint.json")):
                rel = path.relative_to(lake).as_posix()
                with path.open(encoding="utf-8") as cf:
                    c = json.load(cf)
                job_id = c.get("job_id", "")
                dataset = c.get("dataset", "")
                version = c.get("transformation_version", "")
                for part in (c.get("partitions") or {}).values():
                    ingest_date = part.get("ingest_date", "")
                    for out in part.get("outputs") or []:
                        cnt = out.get("counts") or {}
                        w.writerow(
                            {
                                "job_id": job_id,
                                "dataset": dataset,
                                "transformation_version": version,
                                "ingest_date": ingest_date,
                                "part_id": out.get("part_id", ""),
                                "run_id": out.get("run_id", ""),
                                "data_path": out.get("data_path", ""),
                                "committed_at": out.get("committed_at", ""),
                                "input_records": cnt.get("input_records", ""),
                                "accepted": cnt.get("accepted", ""),
                                "rejected": cnt.get("rejected", ""),
                                "quarantined": cnt.get("quarantined", ""),
                                "checkpoint_relpath": rel,
                            }
                        )

    print(f"runs_csv={runs_dir / 'runs.csv'}")
    print(f"checkpoint_outputs_csv={ck_dir / 'outputs.csv'}")


if __name__ == "__main__":
    main()