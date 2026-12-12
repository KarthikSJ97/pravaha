"""Bounded retention of original Silver/Gold parts after compact (ADR 0022)."""
from __future__ import annotations

import glob
import os
import re

from common.compact_apply import list_original_parts

_COMPACTED_RE = re.compile(r"^part-compacted-.*\.parquet$")
MAX_FILES_DEFAULT = 32


def list_compacted_parts(partition: str) -> list[str]:
    if not os.path.isdir(partition):
        return []
    out: list[str] = []
    for path in sorted(glob.glob(os.path.join(partition, "part-*.parquet"))):
        if _COMPACTED_RE.match(os.path.basename(path)):
            out.append(path)
    return out


def eligible_originals(partition: str) -> list[str]:
    """Original part-NNNN files only when a compacted replacement exists."""
    if not list_compacted_parts(partition):
        return []
    return list_original_parts(partition)


def plan_deletes(partition: str, max_files: int = MAX_FILES_DEFAULT) -> list[str]:
    if max_files <= 0:
        return []
    return eligible_originals(partition)[:max_files]


def delete_files(paths: list[str]) -> int:
    n = 0
    for path in paths:
        try:
            os.remove(path)
            n += 1
        except OSError:
            continue
        for crc in (path + ".crc", os.path.join(os.path.dirname(path), "." + os.path.basename(path) + ".crc")):
            try:
                os.remove(crc)
            except OSError:
                pass
    return n
