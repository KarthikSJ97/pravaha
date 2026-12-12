"""Silver/Gold small-file inventory (ADR 0016). No rewrite."""
from __future__ import annotations

import glob
import os
from dataclasses import dataclass

DEFAULT_SMALL_FILE_BYTES = 1 * 1024 * 1024  # 1 MiB


@dataclass
class PartitionStats:
    layer: str
    dataset: str
    ingest_date: str
    file_count: int
    total_bytes: int
    small_file_count: int
    paths: list[str]

    @property
    def avg_bytes(self) -> int:
        if self.file_count == 0:
            return 0
        return self.total_bytes // self.file_count


def is_small(size: int, threshold: int = DEFAULT_SMALL_FILE_BYTES) -> bool:
    return size < threshold


def parse_partition_path(rel_or_abs: str) -> tuple[str, str, str] | None:
    """Extract (layer, dataset, ingest_date) from a part-*.parquet path."""
    norm = rel_or_abs.replace("\\", "/")
    parts = norm.strip("/").split("/")
    # .../{silver|gold}/osm/<dataset>/ingest_date=YYYY-MM-DD/part-*.parquet
    try:
        file_idx = len(parts) - 1
        if not parts[file_idx].startswith("part-") or not parts[file_idx].endswith(".parquet"):
            return None
        date_seg = parts[file_idx - 1]
        dataset = parts[file_idx - 2]
        osm = parts[file_idx - 3]
        layer = parts[file_idx - 4]
        if osm != "osm" or layer not in ("silver", "gold"):
            return None
        if not date_seg.startswith("ingest_date="):
            return None
        return layer, dataset, date_seg.split("=", 1)[1]
    except (IndexError, ValueError):
        return None


def collect_stats(
    hdfs_root: str,
    path_prefix: str,
    *,
    layers: tuple[str, ...],
    small_threshold: int = DEFAULT_SMALL_FILE_BYTES,
) -> list[PartitionStats]:
    root = hdfs_root.rstrip("/")
    prefix = path_prefix.strip().strip("/") or "pravaha"
    grouped: dict[tuple[str, str, str], list[str]] = {}
    for layer in layers:
        pattern = f"{root}/{prefix}/{layer}/osm/*/ingest_date=*/part-*.parquet"
        for path in glob.glob(pattern):
            parsed = parse_partition_path(path)
            if parsed is None:
                continue
            grouped.setdefault(parsed, []).append(path)
    stats: list[PartitionStats] = []
    for (layer, dataset, ingest_date), files in sorted(grouped.items()):
        sizes = [os.path.getsize(p) for p in files]
        stats.append(
            PartitionStats(
                layer=layer,
                dataset=dataset,
                ingest_date=ingest_date,
                file_count=len(files),
                total_bytes=sum(sizes),
                small_file_count=sum(1 for s in sizes if is_small(s, small_threshold)),
                paths=sorted(files),
            )
        )
    return stats
