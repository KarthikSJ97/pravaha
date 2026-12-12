"""Unit tests for compact inventory helpers (no Spark, no lake)."""
from __future__ import annotations

import os
import tempfile
import unittest

from common.compact_inventory import (
    collect_stats,
    is_small,
    parse_partition_path,
)


class CompactInventoryTest(unittest.TestCase):
    def test_parse_silver_path(self) -> None:
        p = "/hdfs/pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet"
        self.assertEqual(parse_partition_path(p), ("silver", "normalized_events", "2026-12-12"))

    def test_parse_gold_replay_path(self) -> None:
        p = (
            "/hdfs/pravaha/replay/run_id=x/gold/osm/event_counts/"
            "ingest_date=2026-12-12/part-0001.parquet"
        )
        self.assertEqual(parse_partition_path(p), ("gold", "event_counts", "2026-12-12"))

    def test_parse_rejects_bronze(self) -> None:
        p = "/hdfs/pravaha/normalized/osm/ingest_date=2026-12-12/batch-abc.ndjson"
        self.assertIsNone(parse_partition_path(p))

    def test_is_small(self) -> None:
        self.assertTrue(is_small(100, 1024))
        self.assertFalse(is_small(2048, 1024))

    def test_collect_stats(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            part = os.path.join(
                tmp, "pravaha", "silver", "osm", "normalized_events", "ingest_date=2026-12-12"
            )
            os.makedirs(part)
            f = os.path.join(part, "part-0001.parquet")
            with open(f, "wb") as fh:
                fh.write(b"x" * 10)
            rows = collect_stats(tmp, "pravaha", layers=("silver",), small_threshold=100)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].file_count, 1)
            self.assertEqual(rows[0].total_bytes, 10)
            self.assertEqual(rows[0].small_file_count, 1)
            self.assertEqual(rows[0].avg_bytes, 10)


if __name__ == "__main__":
    unittest.main()
