"""Spark ETL data-quality report (src/contracts/spark-etl-dq-report/v1)."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Check:
    name: str
    passed: bool
    detail: str = ""


@dataclass
class QualityReport:
    job_id: str
    run_id: str
    transformation_version: str
    status: str
    etl_manifest_path: str
    input_layer: str
    output_layer: str
    output_dataset: str
    output_data_path: str
    started_at: datetime
    input_records: int = 0
    accepted: int = 0
    rejected: int = 0
    quarantined: int = 0
    ingest_date: str = ""
    idempotent_skip: bool = False
    notes: str = ""
    output_abs: str = ""
    finished_at: datetime | None = None
    extra_checks: list[Check] = field(default_factory=list)

    def duration_ms(self) -> int:
        end = self.finished_at or datetime.now(timezone.utc)
        start = self.started_at
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        if end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        return max(0, int((end - start).total_seconds() * 1000))

    def output_bytes(self) -> int:
        if self.output_abs and os.path.isfile(self.output_abs):
            return os.path.getsize(self.output_abs)
        return 0

    def output_file_count(self) -> int:
        return 1 if self.output_abs and os.path.isfile(self.output_abs) else 0

    def build_checks(self) -> list[Check]:
        accounted = self.accepted + self.rejected + self.quarantined
        recon_ok = accounted == self.input_records
        checks = [
            Check(
                name="job_status",
                passed=self.status == "committed",
                detail=f"status={self.status}",
            ),
            Check(
                name="count_reconcile",
                passed=recon_ok,
                detail=f"accepted+rejected+quarantined={accounted} input={self.input_records}",
            ),
            Check(
                name="output_present",
                passed=self.idempotent_skip or self.status != "committed" or self.output_file_count() > 0,
                detail="" if self.output_file_count() or self.status != "committed" else "committed output missing",
            ),
            Check(
                name="counts_non_negative",
                passed=min(self.input_records, self.accepted, self.rejected, self.quarantined) >= 0,
            ),
        ]
        checks.extend(self.extra_checks)
        return checks

    def to_dict(self) -> dict[str, Any]:
        duration = self.duration_ms()
        inp = self.input_records
        throughput = (inp / (duration / 1000.0)) if duration > 0 else 0.0
        dup_rate = (self.rejected / inp) if inp > 0 else 0.0
        q_rate = (self.quarantined / inp) if inp > 0 else 0.0
        checks = self.build_checks()
        body: dict[str, Any] = {
            "schema_version": 1,
            "job_id": self.job_id,
            "run_id": self.run_id,
            "transformation_version": self.transformation_version,
            "generated_at": _iso(self.finished_at or datetime.now(timezone.utc)),
            "status": self.status,
            "idempotent_skip": self.idempotent_skip,
            "duration_ms": duration,
            "etl_manifest_path": self.etl_manifest_path,
            "input_layer": self.input_layer,
            "output_layer": self.output_layer,
            "output_dataset": self.output_dataset,
            "output_data_path": self.output_data_path,
            "counts": {
                "input_records": self.input_records,
                "accepted": self.accepted,
                "rejected": self.rejected,
                "quarantined": self.quarantined,
            },
            "metrics": {
                "spark_throughput_records_per_sec": round(throughput, 4),
                "duplicate_rate": round(dup_rate, 4),
                "quarantine_rate": round(q_rate, 4),
                "output_bytes": self.output_bytes(),
                "output_file_count": self.output_file_count(),
            },
            "quality": {
                "passed": all(c.passed for c in checks),
                "checks": [
                    {"name": c.name, "passed": c.passed, **({"detail": c.detail} if c.detail else {})}
                    for c in checks
                ],
            },
        }
        if self.ingest_date:
            body["ingest_date"] = self.ingest_date
        if self.notes:
            body["notes"] = self.notes
        return body


def write_quality_report(abs_path: str, report: QualityReport) -> None:
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)
    data = json.dumps(report.to_dict(), indent=2) + "\n"
    tmp = abs_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(data)
    os.replace(tmp, abs_path)
