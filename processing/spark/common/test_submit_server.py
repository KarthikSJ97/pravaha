"""Unit tests for the Compose spark-submit gateway (no Spark)."""
from __future__ import annotations

import json
import subprocess
import threading
import unittest
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from common import submit_server


class ParseSkipTest(unittest.TestCase):
    def test_true_line(self):
        self.assertTrue(submit_server.parse_idempotent_skip("foo\nidempotent_skip=true\n"))

    def test_false_line(self):
        self.assertFalse(submit_server.parse_idempotent_skip("idempotent_skip=false\n"))

    def test_substring_not_enough(self):
        self.assertFalse(submit_server.parse_idempotent_skip("notes=idempotent_skip=true extra"))


class ArgvTest(unittest.TestCase):
    def test_bronze(self):
        argv = submit_server.build_spark_argv(
            "osm-bronze-to-silver",
            hdfs_root="/hdfs",
            path_prefix="pravaha",
            ingest_date="2026-12-12",
            run_id="r1",
            spark_submit="/opt/spark/bin/spark-submit",
            master="local[2]",
        )
        self.assertEqual(argv[0], "/opt/spark/bin/spark-submit")
        self.assertIn("/opt/pravaha/processing/spark/osm/bronze_to_silver.py", argv)
        self.assertIn("--name", argv)
        self.assertIn("osm-bronze-to-silver-r1", argv)

    def test_inventory(self):
        argv = submit_server.build_job_argv(
            "osm-compact-inventory",
            {"path_prefix": "pravaha", "layer": "gold", "run_id": "c1"},
            spark_submit="spark-submit",
            master="local[2]",
        )
        self.assertEqual(argv[0], "python3")
        self.assertIn("--layer", argv)
        self.assertIn("gold", argv)

    def test_unknown(self):
        with self.assertRaises(ValueError):
            submit_server.build_spark_argv(
                "nope",
                hdfs_root="/hdfs",
                path_prefix="pravaha",
                ingest_date="2026-12-12",
                run_id="r1",
                spark_submit="spark-submit",
                master="local[2]",
            )


class HTTPTest(unittest.TestCase):
    def setUp(self):
        self._prev = submit_server._runner
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), submit_server.Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.httpd.server_address[:2]
        self.base = f"http://{host}:{port}"

    def tearDown(self):
        submit_server._runner = self._prev
        self.httpd.shutdown()
        self.httpd.server_close()

    def _post(self, body: dict):
        req = Request(
            self.base + "/v1/spark-submit",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_healthz(self):
        with urlopen(self.base + "/healthz", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertTrue(json.loads(resp.read().decode("utf-8"))["ok"])

    def test_submit_skip(self):
        captured = {}

        def fake(argv):
            captured["argv"] = argv
            return subprocess.CompletedProcess(
                argv, 0, stdout="idempotent_skip=true\nsilver_write=skipped\n", stderr=""
            )

        submit_server._runner = fake
        status, body = self._post(
            {
                "job_id": "osm-bronze-to-silver",
                "path_prefix": "pravaha",
                "ingest_date": "2026-12-12",
                "run_id": "slice5-b",
            }
        )
        self.assertEqual(status, 200)
        self.assertTrue(body["idempotent_skip"])
        self.assertEqual(body["exit_code"], 0)
        self.assertIn("idempotent_skip=true", body["summary"])
        self.assertIn("--run-id", captured["argv"])
        self.assertIn("slice5-b", captured["argv"])

    def test_unknown_job(self):
        req = Request(
            self.base + "/v1/spark-submit",
            data=json.dumps({"job_id": "nope", "path_prefix": "p", "ingest_date": "d", "run_id": "r"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with self.assertRaises(HTTPError) as ctx:
            urlopen(req, timeout=5)
        self.assertEqual(ctx.exception.code, 400)


if __name__ == "__main__":
    unittest.main()
