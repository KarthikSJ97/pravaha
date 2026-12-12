"""Unit tests for bounded retention helpers (no Spark)."""
from __future__ import annotations

import os
import tempfile
import unittest

from common.compact_apply import COMPACTED_NAME
from common.retain import delete_files, eligible_originals, plan_deletes


class RetainTest(unittest.TestCase):
    def test_no_compacted_not_eligible(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "part-0001.parquet"), "wb") as fh:
                fh.write(b"a")
            self.assertEqual(eligible_originals(tmp), [])

    def test_eligible_and_bound(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "part-0001.parquet"), "wb") as fh:
                fh.write(b"a")
            with open(os.path.join(tmp, "part-0002.parquet"), "wb") as fh:
                fh.write(b"b")
            with open(os.path.join(tmp, COMPACTED_NAME), "wb") as fh:
                fh.write(b"c")
            got = plan_deletes(tmp, max_files=1)
            self.assertEqual(len(got), 1)
            self.assertTrue(got[0].endswith("part-0001.parquet"))

    def test_delete_dry_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "part-0001.parquet")
            with open(p, "wb") as fh:
                fh.write(b"a")
            with open(os.path.join(tmp, COMPACTED_NAME), "wb") as fh:
                fh.write(b"c")
            n = delete_files(plan_deletes(tmp, max_files=32))
            self.assertEqual(n, 1)
            self.assertFalse(os.path.isfile(p))
            self.assertTrue(os.path.isfile(os.path.join(tmp, COMPACTED_NAME)))


if __name__ == "__main__":
    unittest.main()
