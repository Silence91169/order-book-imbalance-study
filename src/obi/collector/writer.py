"""Buffer rows in memory; write them to partitioned Parquet files.

Layout: {root}/{table}/date=YYYY-MM-DD/hour=HH/part-{flush_ns}-{n}.parquet (UTC; Hive-style, so Polars can filter
on date/hour without opening files).

Crash safety: each file is first written as `.tmp`, then renamed. A rename within one folder is atomic, so a
reader sees either no file or a complete one, never a half-written file.

Threading: `take_all()` runs on the event-loop thread (swapping lists is instant). `write_all()` does the slow part
(building Arrow arrays, compressing) and is meant to run in a worker thread via asyncio.to_thread, so the
websocket readers are never blocked by disk work.
"""
from __future__ import annotations

import gzip
import json
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .schema import TABLES, TableSpec

NS_PER_HOUR = 3_600 * 1_000_000_000


class ParquetSink:
    def __init__(self, root: Path, zstd_level: int = 9) -> None:
        self.root = Path(root)
        self.zstd_level = zstd_level
        self.buffers: dict[str, list[tuple]] = {name: [] for name in TABLES}
        self._file_counter = 0

    # ---- event-loop side -------------------------------------------------------------------
    def add(self, table: str, row: tuple) -> None:
        self.buffers[table].append(row)

    def extend(self, table: str, rows: list[tuple]) -> None:
        self.buffers[table].extend(rows)

    def take_all(self) -> dict[str, list[tuple]]:
        """Hand the current buffers to the writer and start fresh, empty ones."""
        taken = self.buffers
        self.buffers = {name: [] for name in TABLES}
        return taken

    # ---- worker-thread side ----------------------------------------------------------------
    def write_all(self, taken: dict[str, list[tuple]], metadata: dict) -> list[tuple[Path, int, int]]:
        """Write every non-empty table. Returns (path, rows, bytes) for each file written."""
        written = []
        for name, rows in taken.items():
            if rows:
                written.extend(self.write_table(TABLES[name], rows, metadata))
        return written

    def write_table(self, spec: TableSpec, rows: list[tuple], metadata: dict) -> list[tuple[Path, int, int]]:
        # Split rows by UTC hour, so each file lives in exactly one date=/hour= folder.
        t_idx = spec.schema.get_field_index(spec.time_col)
        by_hour: dict[int, list[tuple]] = defaultdict(list)
        for r in rows:
            by_hour[(r[t_idx] * spec.time_col_unit) // NS_PER_HOUR].append(r)

        out = []
        flush_ns = time.time_ns()
        for hour_bucket, hour_rows in sorted(by_hour.items()):
            start = datetime.fromtimestamp(hour_bucket * 3600, tz=timezone.utc)
            folder = self.root / spec.name / f"date={start:%Y-%m-%d}" / f"hour={start:%H}"
            folder.mkdir(parents=True, exist_ok=True)
            self._file_counter += 1
            final = folder / f"part-{flush_ns}-{self._file_counter:06d}.parquet"
            tmp = final.with_suffix(".parquet.tmp")
            table = self._to_arrow(spec, hour_rows, metadata)
            pq.write_table(table, tmp, **self._write_options(spec))
            os.replace(tmp, final)  # atomic rename
            out.append((final, len(hour_rows), final.stat().st_size))
        return out

    @staticmethod
    def _to_arrow(spec: TableSpec, rows: list[tuple], metadata: dict) -> pa.Table:
        columns = list(zip(*rows))  # rows -> columns
        arrays = [pa.array(col, type=field.type) for col, field in zip(columns, spec.schema)]
        schema = spec.schema.with_metadata({b"obi": json.dumps(metadata).encode()})
        return pa.Table.from_arrays(arrays, schema=schema)

    def _write_options(self, spec: TableSpec) -> dict:
        return parquet_write_options(spec, self.zstd_level)


def parquet_write_options(spec: TableSpec, zstd_level: int) -> dict:
    """Parquet settings per table (E001/E004). Shared by the recorder and the merge tool."""
    opts: dict = dict(compression="zstd", compression_level=zstd_level)
    if spec.delta_encode:
        ints = [f.name for f in spec.schema if pa.types.is_integer(f.type)]
        strings = [f.name for f in spec.schema if pa.types.is_string(f.type)]
        # Delta encoding and dictionary encoding can't both apply to a column: dictionary only for strings.
        opts.update(use_dictionary=strings, column_encoding={c: "DELTA_BINARY_PACKED" for c in ints})
    return opts


class RawSampler:
    """Keep raw JSON for a short window after start and after each UTC midnight.

    Format matches hftbacktest's collector: one line per message, "<local_ns> <raw combined-stream JSON>",
    gzip-compressed. Used to cross-check our parser against the original bytes.
    """

    def __init__(self, root: Path, minutes: float, start_ns: int) -> None:
        self.root = Path(root)
        self.window_ns = int(minutes * 60 * 1e9)
        self.window_start = start_ns
        self.files: dict[str, object] = {}

    def _day_start(self, ns: int) -> int:
        day = 86_400 * 1_000_000_000
        return ns - ns % day

    def write(self, stream: str, local_ts: int, raw: str) -> None:
        if self.window_ns <= 0:
            return
        # A new UTC day opens a new window.
        if self._day_start(local_ts) > self.window_start:
            self.close()
            self.window_start = self._day_start(local_ts)
        if local_ts - self.window_start >= self.window_ns:
            self.close()
            return
        f = self.files.get(stream)
        if f is None:
            day = datetime.fromtimestamp(self.window_start / 1e9, tz=timezone.utc)
            folder = self.root / "raw_sample" / f"date={day:%Y-%m-%d}"
            folder.mkdir(parents=True, exist_ok=True)
            f = gzip.open(folder / f"{stream}-{self.window_start}.jsonl.gz", "at")
            self.files[stream] = f
        f.write(f"{local_ts} {raw}\n")

    def close(self) -> None:
        for f in self.files.values():
            f.close()
        self.files = {}
