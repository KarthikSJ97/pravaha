"""Bounded Silver/Gold compact helpers (ADR 0016 / 0022). No Spark import."""
from __future__ import annotations

import glob
import os
import re
import shutil

COMPACTED_NAME = "part-compacted-0001.parquet"
_ORIGINAL_RE = re.compile(r"^part-\d+\.parquet$")


def partition_abs(hdfs_root: str, path_prefix: str, layer: str, dataset: str, ingest_date: str) -> str:
    root = hdfs_root.rstrip("/")
    prefix = path_prefix.strip().strip("/") or "pravaha"
    return f"{root}/{prefix}/{layer}/osm/{dataset}/ingest_date={ingest_date}"


def compacted_abs(partition: str) -> str:
    return os.path.join(partition, COMPACTED_NAME)


def list_original_parts(partition: str) -> list[str]:
    if not os.path.isdir(partition):
        return []
    out: list[str] = []
    for path in sorted(glob.glob(os.path.join(partition, "part-*.parquet"))):
        if _ORIGINAL_RE.match(os.path.basename(path)):
            out.append(path)
    return out


def plan_action(partition: str) -> str:
    """skip | write | empty."""
    if os.path.isfile(compacted_abs(partition)):
        return "skip"
    if not list_original_parts(partition):
        return "empty"
    return "write"


def promote_staged(staging_dir: str, dest_file: str) -> str:
    """Promote one Spark part file. Never overwrites dest."""
    if os.path.isfile(dest_file):
        shutil.rmtree(staging_dir, ignore_errors=True)
        return "preserved"
    os.makedirs(os.path.dirname(dest_file), exist_ok=True)
    parts = sorted(glob.glob(os.path.join(staging_dir, "part-*.parquet")))
    if not parts:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise RuntimeError(f"no parquet part files under {staging_dir}")
    shutil.move(parts[0], dest_file)
    for extra in parts[1:]:
        os.remove(extra)
    shutil.rmtree(staging_dir, ignore_errors=True)
    for crc in glob.glob(dest_file + ".crc") + glob.glob(os.path.dirname(dest_file) + "/.*.crc"):
        try:
            os.remove(crc)
        except OSError:
            pass
    return "written"
