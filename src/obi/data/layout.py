"""Which files to read in the recorded data tree.

Layout: {root}/{table}/date=YYYY-MM-DD/hour=HH/ holds either
- one-minute part files written by the recorder (part-{flush_ns}-{n}.parquet), or
- one merged.parquet written by obi.data.merge, possibly with the part files still beside it
  (deletion off, or a crash between rename and delete).

Rule: if merged.parquet exists, read ONLY it. It is renamed into place only after it was verified to hold
exactly the rows of the parts (same count, same checksum), so any parts still there are duplicates.
"""
from __future__ import annotations

from pathlib import Path

MERGED_NAME = "merged.parquet"


def part_sort_key(path: Path) -> tuple[int, int]:
    """part-{flush_ns}-{n}.parquet -> (flush_ns, n): the order the recorder wrote them (= arrival order)."""
    _, flush_ns, n = path.name.removesuffix(".parquet").split("-")
    return int(flush_ns), int(n)


def part_files(hour_dir: Path) -> list[Path]:
    return sorted(Path(hour_dir).glob("part-*.parquet"), key=part_sort_key)


def hour_files(hour_dir: Path) -> list[Path]:
    merged = Path(hour_dir) / MERGED_NAME
    return [merged] if merged.exists() else part_files(hour_dir)


def table_files(table_dir: Path) -> list[Path]:
    """Every file to read for one table, in date/hour order."""
    out: list[Path] = []
    for hour_dir in sorted(Path(table_dir).glob("date=*/hour=*")):
        out.extend(hour_files(hour_dir))
    return out
