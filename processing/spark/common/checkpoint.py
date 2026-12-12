"""Curated processing checkpoint (src/contracts/spark-etl-checkpoint/v1, ADR 0015)."""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal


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

    def add(self, other: Counts) -> Counts:
        return Counts(
            input_records=self.input_records + other.input_records,
            accepted=self.accepted + other.accepted,
            rejected=self.rejected + other.rejected,
            quarantined=self.quarantined + other.quarantined,
        )


@dataclass
class OutputRef:
    part_id: str
    run_id: str
    data_path: str
    committed_at: str
    batch_ids: list[str] = field(default_factory=list)
    counts: Counts = field(default_factory=Counts)


@dataclass
class PartitionState:
    ingest_date: str
    batch_ids: list[str]
    outputs: list[OutputRef]


@dataclass
class Checkpoint:
    job_id: str
    dataset: str
    transformation_version: str
    partitions: dict[str, PartitionState] = field(default_factory=dict)
    schema_version: int = 1

    def partition(self, ingest_date: str) -> PartitionState | None:
        return self.partitions.get(ingest_date)

    def committed_batch_ids(self, ingest_date: str) -> set[str]:
        part = self.partition(ingest_date)
        if part is None:
            return set()
        return set(part.batch_ids)

    def total_counts(self, ingest_date: str) -> Counts:
        part = self.partition(ingest_date)
        if part is None:
            return Counts()
        total = Counts()
        for out in part.outputs:
            total = total.add(out.counts)
        return total

    def latest_data_path(self, ingest_date: str) -> str:
        part = self.partition(ingest_date)
        if part is None or not part.outputs:
            return ""
        return part.outputs[-1].data_path

    def to_dict(self) -> dict[str, Any]:
        parts: dict[str, Any] = {}
        for key, p in self.partitions.items():
            parts[key] = {
                "ingest_date": p.ingest_date,
                "batch_ids": list(p.batch_ids),
                "outputs": [
                    {
                        "part_id": o.part_id,
                        "run_id": o.run_id,
                        "data_path": o.data_path,
                        "committed_at": o.committed_at,
                        "batch_ids": list(o.batch_ids),
                        "counts": asdict(o.counts),
                    }
                    for o in p.outputs
                ],
            }
        return {
            "schema_version": self.schema_version,
            "job_id": self.job_id,
            "dataset": self.dataset,
            "transformation_version": self.transformation_version,
            "partitions": parts,
        }


Action = Literal["skip", "process"]


def plan_action(
    ck: Checkpoint,
    ingest_date: str,
    batch_ids: list[str],
    silver_exists: bool,
    transformation_version: str,
) -> tuple[Action, list[str]]:
    """Return (action, bronze batch_ids to read). Raises ValueError on conflict."""
    if ck.transformation_version and ck.transformation_version != transformation_version:
        if ck.partitions:
            raise ValueError(
                f"transformation_version mismatch: checkpoint={ck.transformation_version} "
                f"job={transformation_version}"
            )
    committed = ck.committed_batch_ids(ingest_date)
    current = set(batch_ids)
    if not current:
        raise ValueError("no bronze batch_ids")
    if not committed:
        return "process", sorted(current)
    if committed == current:
        if silver_exists:
            return "skip", []
        return "process", sorted(current)
    if committed < current:
        return "process", sorted(current - committed)
    if current < committed:
        if silver_exists:
            return "skip", []
        return "process", sorted(current)
    raise ValueError(
        f"checkpoint batch_ids incomparable with bronze for ingest_date={ingest_date}"
    )


def load_checkpoint(abs_path: str, job_id: str, dataset: str, transformation_version: str) -> Checkpoint:
    if not os.path.isfile(abs_path):
        return Checkpoint(
            job_id=job_id,
            dataset=dataset,
            transformation_version=transformation_version,
        )
    with open(abs_path, encoding="utf-8") as fh:
        raw = json.load(fh)
    if int(raw.get("schema_version", 0)) != 1:
        raise ValueError(f"unsupported spark-etl checkpoint schema {raw.get('schema_version')}")
    parts: dict[str, PartitionState] = {}
    for key, p in (raw.get("partitions") or {}).items():
        outputs = []
        for o in p.get("outputs") or []:
            c = o.get("counts") or {}
            outputs.append(
                OutputRef(
                    part_id=o["part_id"],
                    run_id=o["run_id"],
                    data_path=o["data_path"],
                    committed_at=o.get("committed_at", ""),
                    batch_ids=list(o.get("batch_ids") or []),
                    counts=Counts(
                        input_records=int(c.get("input_records") or 0),
                        accepted=int(c.get("accepted") or 0),
                        rejected=int(c.get("rejected") or 0),
                        quarantined=int(c.get("quarantined") or 0),
                    ),
                )
            )
        parts[key] = PartitionState(
            ingest_date=p["ingest_date"],
            batch_ids=list(p.get("batch_ids") or []),
            outputs=outputs,
        )
    return Checkpoint(
        schema_version=1,
        job_id=raw.get("job_id") or job_id,
        dataset=raw.get("dataset") or dataset,
        transformation_version=raw.get("transformation_version") or transformation_version,
        partitions=parts,
    )


def upsert_partition(
    ck: Checkpoint,
    ingest_date: str,
    all_batch_ids: list[str],
    output: OutputRef,
) -> Checkpoint:
    part = ck.partition(ingest_date)
    if part is None:
        part = PartitionState(ingest_date=ingest_date, batch_ids=[], outputs=[])
        ck.partitions[ingest_date] = part
    merged = sorted(set(part.batch_ids) | set(all_batch_ids) | set(output.batch_ids))
    part.batch_ids = merged
    part.outputs.append(output)
    return ck


def write_checkpoint_file(abs_path: str, ck: Checkpoint) -> None:
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)
    data = json.dumps(ck.to_dict(), indent=2) + "\n"
    tmp = abs_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(data)
    os.replace(tmp, abs_path)


def now_iso() -> str:
    return _iso(datetime.now(timezone.utc))