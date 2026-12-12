#!/usr/bin/env python3
"""Compose-only HTTP gateway: Cadence POSTs, Spark still runs spark-submit (ADR 0020)."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Optional
from urllib.parse import urlparse

JOB_SCRIPTS = {
    "osm-bronze-to-silver": "/opt/pravaha/processing/spark/osm/bronze_to_silver.py",
    "osm-silver-to-gold": "/opt/pravaha/processing/spark/osm/silver_to_gold.py",
}

SparkRunner = Callable[[list[str]], subprocess.CompletedProcess]


def parse_idempotent_skip(*chunks: str) -> bool:
    text = "\n".join(chunks)
    for line in text.splitlines():
        if line.strip() == "idempotent_skip=true":
            return True
    return False


def extract_summary(stdout: str, limit: int = 32) -> list[str]:
    out: list[str] = []
    for line in stdout.splitlines():
        s = line.strip()
        if not s or "=" not in s:
            continue
        key = s.split("=", 1)[0]
        if " " in key or not key.replace("_", "").isalnum():
            continue
        out.append(s)
        if len(out) >= limit:
            break
    return out


def build_spark_argv(
    job_id: str,
    *,
    hdfs_root: str,
    path_prefix: str,
    ingest_date: str,
    run_id: str,
    spark_submit: str,
    master: str,
) -> list[str]:
    script = JOB_SCRIPTS.get(job_id)
    if not script:
        raise ValueError(f"unknown job_id {job_id!r}")
    return [
        spark_submit,
        "--master",
        master,
        script,
        "--hdfs-root",
        hdfs_root,
        "--path-prefix",
        path_prefix,
        "--ingest-date",
        ingest_date,
        "--job-id",
        job_id,
        "--run-id",
        run_id,
    ]


def default_runner(argv: list[str]) -> subprocess.CompletedProcess:
    timeout = int(os.environ.get("SPARK_SUBMIT_TIMEOUT_SEC", "1700"))
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout)


_lock = threading.Lock()
_runner: SparkRunner = default_runner


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _json(self, code: int, body: dict) -> None:
        payload = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if path in ("/healthz", "/readyz"):
            self._json(200, {"ok": True})
            return
        self._json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if path != "/v1/spark-submit":
            self._json(404, {"error": "not found"})
            return
        try:
            n = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._json(400, {"error": "invalid content-length"})
            return
        raw = self.rfile.read(n) if n else b"{}"
        try:
            body = json.loads(raw.decode("utf-8") or "{}")
        except json.JSONDecodeError:
            self._json(400, {"error": "invalid json"})
            return
        if not isinstance(body, dict):
            self._json(400, {"error": "json object required"})
            return
        job_id = str(body.get("job_id") or "").strip()
        hdfs_root = str(body.get("hdfs_root") or "/hdfs").strip()
        path_prefix = str(body.get("path_prefix") or "").strip()
        ingest_date = str(body.get("ingest_date") or "").strip()
        run_id = str(body.get("run_id") or "").strip()
        if job_id not in JOB_SCRIPTS:
            self._json(400, {"error": f"unknown job_id {job_id!r}"})
            return
        if not path_prefix or not ingest_date or not run_id:
            self._json(400, {"error": "path_prefix, ingest_date, and run_id are required"})
            return
        argv = build_spark_argv(
            job_id,
            hdfs_root=hdfs_root,
            path_prefix=path_prefix,
            ingest_date=ingest_date,
            run_id=run_id,
            spark_submit=os.environ.get("SPARK_SUBMIT", "/opt/spark/bin/spark-submit"),
            master=os.environ.get("SPARK_MASTER", "local[2]"),
        )
        with _lock:
            try:
                proc = _runner(argv)
            except subprocess.TimeoutExpired:
                self._json(500, {"error": "spark-submit timed out", "exit_code": -1})
                return
            stdout = proc.stdout or ""
            stderr = proc.stderr or ""
            skip = parse_idempotent_skip(stdout, stderr)
            result = {
                "exit_code": proc.returncode,
                "idempotent_skip": skip,
                "summary": extract_summary(stdout),
            }
            if proc.returncode != 0:
                tail = (stderr or stdout)[-2000:]
                result["error"] = tail
                self._json(500, result)
                return
            self._json(200, result)


def serve(bind: Optional[str] = None) -> None:
    bind = bind or os.environ.get("SPARK_SUBMIT_BIND", "0.0.0.0:18089")
    host, _, port_s = bind.rpartition(":")
    if not host:
        host = "0.0.0.0"
    httpd = ThreadingHTTPServer((host, int(port_s)), Handler)
    print(f"spark submit gateway listening on {host}:{port_s}", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    serve()
