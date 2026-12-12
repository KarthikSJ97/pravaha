"""Unit tests for processing checkpoint plan/load (no Spark)."""
from __future__ import annotations

import os
import tempfile
import unittest

from common.checkpoint import (
    Checkpoint,
    Counts,
    OutputRef,
    load_checkpoint,
    plan_action,
    upsert_partition,
    write_checkpoint_file,
)


def _ck() -> Checkpoint:
    ck = Checkpoint(
        job_id="osm-bronze-to-silver",
        dataset="normalized_events",
        transformation_version="v0",
    )
    upsert_partition(
        ck,
        "2026-12-12",
        ["aaa", "bbb"],
        OutputRef(
            part_id="0001",
            run_id="r1",
            data_path="pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
            committed_at="2026-12-12T12:00:00Z",
            batch_ids=["aaa", "bbb"],
            counts=Counts(input_records=10, accepted=8, rejected=2),
        ),
    )
    return ck


class PlanActionTest(unittest.TestCase):
    def test_skip_when_same_range_and_silver_exists(self) -> None:
        action, batches = plan_action(_ck(), "2026-12-12", ["bbb", "aaa"], True, "v0")
        self.assertEqual(action, "skip")
        self.assertEqual(batches, [])

    def test_reprocess_when_silver_missing(self) -> None:
        action, batches = plan_action(_ck(), "2026-12-12", ["aaa", "bbb"], False, "v0")
        self.assertEqual(action, "process")
        self.assertEqual(batches, ["aaa", "bbb"])

    def test_incremental_new_batches(self) -> None:
        action, batches = plan_action(_ck(), "2026-12-12", ["aaa", "bbb", "ccc"], True, "v0")
        self.assertEqual(action, "process")
        self.assertEqual(batches, ["ccc"])

    def test_empty_checkpoint_processes_all(self) -> None:
        empty = Checkpoint(job_id="j", dataset="d", transformation_version="v0")
        action, batches = plan_action(empty, "2026-12-12", ["z", "a"], False, "v0")
        self.assertEqual(action, "process")
        self.assertEqual(batches, ["a", "z"])

    def test_version_mismatch(self) -> None:
        with self.assertRaises(ValueError):
            plan_action(_ck(), "2026-12-12", ["aaa", "bbb"], True, "v1")

    def test_round_trip_file(self) -> None:
        ck = _ck()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "job.checkpoint.json")
            write_checkpoint_file(path, ck)
            loaded = load_checkpoint(path, "osm-bronze-to-silver", "normalized_events", "v0")
            self.assertEqual(loaded.committed_batch_ids("2026-12-12"), {"aaa", "bbb"})
            self.assertEqual(loaded.total_counts("2026-12-12").accepted, 8)


if __name__ == "__main__":
    unittest.main()