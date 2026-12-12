"""Unit tests for compact apply helpers (no Spark)."""
from __future__ import annotations

import os
import tempfile
import unittest

from common.compact_apply import (
    COMPACTED_NAME,
    compacted_abs,
    list_original_parts,
    partition_abs,
    plan_action,
    promote_staged,
)


class CompactApplyTest(unittest.TestCase):
    def test_partition_abs(self) -> None:
        p = partition_abs("/hdfs", "pravaha", "gold", "event_counts", "2026-12-12")
        self.assertEqual(p, "/hdfs/pravaha/gold/osm/event_counts/ingest_date=2026-12-12")

    def test_plan_empty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(plan_action(tmp), "empty")

    def test_plan_write_then_skip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "part-0001.parquet"), "wb") as fh:
                fh.write(b"a")
            self.assertEqual(plan_action(tmp), "write")
            self.assertEqual(list_original_parts(tmp), [os.path.join(tmp, "part-0001.parquet")])
            with open(os.path.join(tmp, COMPACTED_NAME), "wb") as fh:
                fh.write(b"b")
            self.assertEqual(plan_action(tmp), "skip")

    def test_promote_never_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            staging = os.path.join(tmp, "_staging")
            os.makedirs(staging)
            with open(os.path.join(staging, "part-00000.parquet"), "wb") as fh:
                fh.write(b"new")
            dest = os.path.join(tmp, COMPACTED_NAME)
            with open(dest, "wb") as fh:
                fh.write(b"old")
            self.assertEqual(promote_staged(staging, dest), "preserved")
            with open(dest, "rb") as fh:
                self.assertEqual(fh.read(), b"old")

    def test_compacted_abs(self) -> None:
        self.assertTrue(compacted_abs("/p").endswith(COMPACTED_NAME))


if __name__ == "__main__":
    unittest.main()
