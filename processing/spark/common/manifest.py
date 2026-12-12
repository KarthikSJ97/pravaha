"""Spark ETL run manifest v1 writer (src/contracts/spark-etl-run/v1)."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Counts:
    input_records: int = 0
    accepted: int = 0
    rejected: int = 0
    quarantined: int = 0


@dataclass
class Manifest:
    job_id: str
    run_id: str
    transformation_version: str
    status: str
    started_at: datetime
    input_layer: str
    input_source: str
    batch_ids: list[str]
    bronze_manifest_paths: list[str]
    hdfs_path_prefix: str
    output_dataset: str
    output_data_path: str
    output_layer: str = "silver"
    output_manifest_path: str = ""
    counts: Counts = field(default_factory=Counts)
    finished_at: datetime | None = None
    notes: str = ""

    def to_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "schema_version": 1,
            "job_id": self.job_id,
            "run_id": self.run_id,
            "transformation_version": self.transformation_version,
            "status": self.status,
            "started_at": _iso(self.started_at),
            "input": {
                "layer": self.input_layer,
                "source": self.input_source,
                "envelope_schema_version": 1,
                "batch_ids": self.batch_ids,
                "bronze_manifest_paths": self.bronze_manifest_paths,
                "hdfs_path_prefix": self.hdfs_path_prefix,
            },
            "output": {
                "layer": self.output_layer,
                "dataset": self.output_dataset,
                "data_path": self.output_data_path,
            },
            "counts": {
                "input_records": self.counts.input_records,
                "accepted": self.counts.accepted,
                "rejected": self.counts.rejected,
                "quarantined": self.counts.quarantined,
            },
        }
        if self.output_manifest_path:
            body["output"]["manifest_path"] = self.output_manifest_path
        if self.finished_at is not None:
            body["finished_at"] = _iso(self.finished_at)
        if self.notes:
            body["notes"] = self.notes
        return body


def write_manifest_file(abs_path: str, manifest: Manifest) -> None:
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)
    data = json.dumps(manifest.to_dict(), indent=2) + "\n"
    tmp = abs_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(data)
    os.replace(tmp, abs_path)