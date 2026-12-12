"""Unit tests for Spark ETL data-quality report (no Spark)."""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from datetime import datetime, timezone

from common.dq_report import QualityReport, write_quality_report


def _report(**kwargs) -> QualityReport:
    base = dict(
        job_id="osm-bronze-to-silver",
        run_id="r1",
        transformation_version="v0",
        status="committed",
        etl_manifest_path="pravaha/metadata/manifests/spark-etl/osm-bronze-to-silver/r1.manifest.json",
        input_layer="bronze",
        output_layer="silver",
        output_dataset="normalized_events",
        output_data_path="pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet",
        started_at=datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc),
        finished_at=datetime(2026, 12, 12, 12, 0, 2, tzinfo=timezone.utc),
        input_records=18,
        accepted=3,
        rejected=15,
        quarantined=0,
        ingest_date="2026-12-12",
    )
    base.update(kwargs)
    return QualityReport(**base)


class DQReportTest(unittest.TestCase):
    def test_reconcile_pass(self) -> None:
        r = _report()
        names = {c.name: c.passed for c in r.build_checks()}
        self.assertTrue(names["count_reconcile"])
        self.assertTrue(names["job_status"])

    def test_reconcile_fail(self) -> None:
        r = _report(accepted=1)
        names = {c.name: c.passed for c in r.build_checks()}
        self.assertFalse(names["count_reconcile"])
        self.assertFalse(r.to_dict()["quality"]["passed"])

    def test_rates_and_throughput(self) -> None:
        body = _report().to_dict()
        self.assertEqual(body["duration_ms"], 2000)
        self.assertEqual(body["metrics"]["spark_throughput_records_per_sec"], 9.0)
        self.assertEqual(body["metrics"]["duplicate_rate"], 0.8333)
        self.assertEqual(body["metrics"]["quarantine_rate"], 0.0)

    def test_skip_output_present_without_file(self) -> None:
        r = _report(idempotent_skip=True, output_abs="/no/such/file.parquet")
        names = {c.name: c.passed for c in r.build_checks()}
        self.assertTrue(names["output_present"])

    def test_write_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dest = os.path.join(tmp, "out.parquet")
            with open(dest, "wb") as fh:
                fh.write(b"pq")
            path = os.path.join(tmp, "r1.dq.json")
            write_quality_report(path, _report(output_abs=dest))
            with open(path, encoding="utf-8") as fh:
                body = json.loads(fh.read())
            self.assertEqual(body["schema_version"], 1)
            self.assertEqual(body["metrics"]["output_bytes"], 2)
            self.assertTrue(body["quality"]["passed"])


if __name__ == "__main__":
    unittest.main()
