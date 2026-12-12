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
    "osm-compact-inventory": "/opt/pravaha/processing/spark/osm/compact_inventory.py",
    "osm-compact-apply": "/opt/pravaha/processing/spark/osm/compact_apply.py",
    "osm-retention-delete": "/opt/pravaha/processing/spark/osm/retain_delete.py",
}

_ETL_JOBS = frozenset({"osm-bronze-to-silver", "osm-silver-to-gold"})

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


def spark_submit_head(spark_submit: str, master: str, name: str) -> list[str]:
    return [spark_submit, "--master", master, "--name", name]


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
    name = job_id if not run_id else f"{job_id}-{run_id}"
    return spark_submit_head(spark_submit, master, name) + [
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


def build_job_argv(
    job_id: str,
    body: dict,
    *,
    spark_submit: str,
    master: str,
) -> list[str]:
    script = JOB_SCRIPTS.get(job_id)
    if not script:
        raise ValueError(f"unknown job_id {job_id!r}")
    hdfs_root = str(body.get("hdfs_root") or "/hdfs").strip()
    path_prefix = str(body.get("path_prefix") or "").strip()
    ingest_date = str(body.get("ingest_date") or "").strip()
    run_id = str(body.get("run_id") or "").strip()
    if job_id in _ETL_JOBS:
        return build_spark_argv(
            job_id,
            hdfs_root=hdfs_root,
            path_prefix=path_prefix,
            ingest_date=ingest_date,
            run_id=run_id,
            spark_submit=spark_submit,
            master=master,
        )
    if job_id == "osm-compact-inventory":
        argv = [
            "python3",
            script,
            "--hdfs-root",
            hdfs_root,
            "--path-prefix",
            path_prefix,
            "--layer",
            str(body.get("layer") or "all").strip() or "all",
        ]
        if run_id:
            argv += ["--run-id", run_id]
        return argv
    if job_id == "osm-compact-apply":
        name = job_id if not run_id else f"{job_id}-{run_id}"
        return spark_submit_head(spark_submit, master, name) + [
            script,
            "--hdfs-root",
            hdfs_root,
            "--path-prefix",
            path_prefix,
            "--layer",
            str(body.get("layer") or "").strip(),
            "--dataset",
            str(body.get("dataset") or "").strip(),
            "--ingest-date",
            ingest_date,
            "--job-id",
            job_id,
            "--run-id",
            run_id,
        ]
    if job_id == "osm-retention-delete":
        argv = [
            "python3",
            script,
            "--hdfs-root",
            hdfs_root,
            "--path-prefix",
            path_prefix,
            "--layer",
            str(body.get("layer") or "").strip(),
            "--dataset",
            str(body.get("dataset") or "").strip(),
            "--ingest-date",
            ingest_date,
            "--run-id",
            run_id,
            "--max-files",
            str(int(body.get("max_files") or 32)),
        ]
        if body.get("apply") is True or str(body.get("apply") or "").lower() in ("true", "1", "yes"):
            argv.append("--apply")
        return argv
    raise ValueError(f"unknown job_id {job_id!r}")


def _required_fields(job_id: str, body: dict) -> str | None:
    path_prefix = str(body.get("path_prefix") or "").strip()
    ingest_date = str(body.get("ingest_date") or "").strip()
    run_id = str(body.get("run_id") or "").strip()
    if not path_prefix:
        return "path_prefix is required"
    if job_id == "osm-compact-inventory":
        return None
    if not ingest_date or not run_id:
        return "ingest_date and run_id are required"
    if job_id in ("osm-compact-apply", "osm-retention-delete"):
        layer = str(body.get("layer") or "").strip()
        dataset = str(body.get("dataset") or "").strip()
        if layer not in ("silver", "gold") or not dataset:
            return "layer (silver|gold) and dataset are required"
    return None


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
        if job_id not in JOB_SCRIPTS:
            self._json(400, {"error": f"unknown job_id {job_id!r}"})
            return
        missing = _required_fields(job_id, body)
        if missing:
            self._json(400, {"error": missing})
            return
        argv = build_job_argv(
            job_id,
            body,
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
