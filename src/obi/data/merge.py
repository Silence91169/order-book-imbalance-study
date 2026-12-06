"""Merge each finished hour's one-minute part files into one merged.parquet per table (E004: about -24% disk).

Steps for one table-hour folder (date=D/hour=H):
1. Only dates D <= today - (keep_recent_days + 1), in UTC: finished days, and never the last two finished days.
   Skip the folder if the recorder left a part-*.tmp (that needs a human) or the parts disagree on schema/units.
2. Write merged.parquet.merging (a temporary name readers ignore). Rows are grouped by symbol; inside a symbol the
   recorder's arrival order is kept exactly (no re-sort by local_ts: a clock step could reorder depth messages).
3. Verify the temporary file *as read back from disk*: same row count, same schema and units, and the same content
   checksum as the parts (see content_checksum).
4. Rename to merged.parquet (atomic), fsync.
5. Delete the parts, only if deletion is enabled. Default: OFF.
On any failure: remove only our own temporary file, leave every original untouched, log it, go on.
Every step is logged as one JSON line in data/logs/merge.jsonl.

Deletion is enabled only by `delete_originals = true` in the [merge] section of config/recorder.toml. There is no
command-line switch for it. The launchd agent runs the recorder only; this tool runs only when started by hand.

Usage: uv run python -m obi.data.merge [--config config/recorder.toml] [--data-dir DIR] [--as-of YYYY-MM-DD]
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import tomllib
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from obi.collector.schema import TABLES, TableSpec
from obi.collector.writer import parquet_write_options

from .layout import MERGED_NAME, part_files

TMP_NAME = MERGED_NAME + ".merging"
ROW_GROUP_ROWS = 1_000_000
HASH_SEEDS = dict(seed=0)  # fixed, so both sides hash the same way (polars 2.2 takes one seed)


class VerificationError(Exception):
    """The merged file does not hold exactly the rows of the parts."""


@dataclass
class MergeLog:
    """Append-only JSON-lines log. Also prints each line."""
    path: Path | None
    records: list[dict] = field(default_factory=list)

    def __call__(self, action: str, **detail) -> None:
        rec = {"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "action": action, **detail}
        self.records.append(rec)
        line = json.dumps(rec, default=str)
        print(line, flush=True)
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.path, "a") as f:
                f.write(line + "\n")


# ---- checksum -------------------------------------------------------------------------------------------------
def row_hashes(table: pa.Table) -> np.ndarray:
    """One 64-bit hash per row over all columns (nulls included)."""
    if table.num_rows == 0:
        return np.empty(0, dtype="<u8")
    return pl.from_arrow(table).hash_rows(**HASH_SEEDS).to_numpy().astype("<u8")


def _mask(col: pa.ChunkedArray, key: str | None) -> pa.ChunkedArray:
    return pc.is_null(col) if key is None else pc.fill_null(pc.equal(col, key), False)


def _group_order(keys) -> list[str | None]:
    """Symbols in alphabetical order; rows without a symbol (some events) last."""
    return sorted(set(keys), key=lambda k: (k is None, k or ""))


def expected_checksum(parts: list[Path]) -> tuple[str, int, list[str | None]]:
    """Checksum of the rows the merged file must contain, in the order it must contain them.

    Each row is hashed; the hashes are arranged symbol by symbol, each symbol in part-file (arrival) order, and
    SHA-256 is taken over that sequence. A lost, extra, changed or reordered row changes the result.
    """
    per_key: dict[str | None, list[np.ndarray]] = {}
    for f in parts:
        t = pq.read_table(f)
        h = row_hashes(t)
        for key in pc.unique(t["symbol"]).to_pylist():
            per_key.setdefault(key, []).append(h[_mask(t["symbol"], key).to_numpy(zero_copy_only=False)])
    keys = _group_order(per_key)
    digest, n = hashlib.sha256(), 0
    for key in keys:
        for arr in per_key[key]:
            digest.update(arr.tobytes())
            n += len(arr)
    return digest.hexdigest(), n, keys


def file_checksum(path: Path) -> tuple[str, int]:
    """Checksum of a file's rows in the order they are stored (read back from disk)."""
    digest, n = hashlib.sha256(), 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=ROW_GROUP_ROWS):
        h = row_hashes(pa.Table.from_batches([batch]))
        digest.update(h.tobytes())
        n += len(h)
    return digest.hexdigest(), n


# ---- one hour -------------------------------------------------------------------------------------------------
def _fsync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_merged(spec: TableSpec, parts: list[Path], keys: list[str | None], out: Path,
                  metadata: dict[bytes, bytes], zstd_level: int) -> None:
    """Write one symbol at a time (keeps memory to one symbol-hour), each in arrival order."""
    schema = spec.schema.with_metadata(metadata)
    with pq.ParquetWriter(out, schema, **parquet_write_options(spec, zstd_level)) as w:
        for key in keys:
            pieces = []
            for f in parts:
                t = pq.read_table(f)
                pieces.append(t.filter(_mask(t["symbol"], key)))
            group = pa.concat_tables(pieces).cast(schema)  # filter keeps row order
            w.write_table(group, row_group_size=ROW_GROUP_ROWS)
    _fsync(out)


def verify(spec: TableSpec, path: Path, obi_meta: bytes | None, rows: int, checksum: str) -> None:
    pf = pq.ParquetFile(path)
    schema = pf.schema_arrow
    if not schema.remove_metadata().equals(spec.schema):
        raise VerificationError(f"schema differs: {schema}")
    if (schema.metadata or {}).get(b"obi") != obi_meta:
        raise VerificationError("obi metadata (units) differs")
    if pf.metadata.num_rows != rows:
        raise VerificationError(f"row count {pf.metadata.num_rows} != expected {rows}")
    got, n = file_checksum(path)
    if n != rows or got != checksum:
        raise VerificationError(f"checksum {got} != expected {checksum}")


def merge_hour(spec: TableSpec, hour_dir: Path, *, delete_originals: bool, zstd_level: int, log: MergeLog) -> str:
    """Returns a status: merged_kept, merged_deleted, already_merged, empty, skipped or failed."""
    where = dict(table=spec.name, folder=f"{hour_dir.parent.name}/{hour_dir.name}")
    merged, tmp = hour_dir / MERGED_NAME, hour_dir / TMP_NAME

    if tmp.exists():  # our own unverified output from a crashed run: never renamed, so never trusted
        tmp.unlink()
        log("removed_stale_merge_tmp", **where)
    writer_tmps = sorted(p.name for p in hour_dir.glob("*.tmp"))
    if writer_tmps:
        log("skipped_writer_tmp", **where, files=writer_tmps)
        return "skipped"
    parts = part_files(hour_dir)
    if not parts:
        return "already_merged" if merged.exists() else "empty"

    metas = set()
    for f in parts:
        s = pq.read_schema(f)
        if not s.remove_metadata().equals(spec.schema):
            log("skipped_schema_mismatch", **where, file=f.name)
            return "skipped"
        metas.add((s.metadata or {}).get(b"obi"))
    if len(metas) != 1:
        log("skipped_units_differ", **where, variants=len(metas))
        return "skipped"
    obi_meta = metas.pop()

    checksum, rows, keys = expected_checksum(parts)
    bytes_before = sum(f.stat().st_size for f in parts)

    if merged.exists():
        # An earlier run renamed it but did not delete (deletion was off, or it stopped in between): verify again.
        try:
            verify(spec, merged, obi_meta, rows, checksum)
        except VerificationError as exc:
            log("existing_merged_mismatch", **where, error=str(exc), parts=len(parts))
            return "failed"
        log("existing_merged_verified", **where, rows=rows, checksum=checksum, parts=len(parts))
    else:
        meta = {b"obi": obi_meta} if obi_meta is not None else {}
        meta[b"obi_merge"] = json.dumps({"source_files": [f.name for f in parts], "rows": rows}).encode()
        try:
            _write_merged(spec, parts, keys, tmp, meta, zstd_level)
            verify(spec, tmp, obi_meta, rows, checksum)
        except Exception as exc:
            tmp.unlink(missing_ok=True)  # only our temporary file; the originals were only read
            log("merge_failed", **where, error=repr(exc), parts=len(parts), rows=rows)
            return "failed"
        os.replace(tmp, merged)
        _fsync(hour_dir)
        log("merged", **where, parts=len(parts), rows=rows, checksum=checksum,
            bytes_before=bytes_before, bytes_after=merged.stat().st_size)

    if not delete_originals:
        log("kept_originals", **where, reason="deletion disabled", parts=len(parts))
        return "merged_kept"
    deleted = []
    try:
        for f in parts:
            f.unlink()
            deleted.append(f.name)
    except OSError as exc:
        log("delete_failed", **where, error=repr(exc), deleted=deleted)
        return "failed"
    _fsync(hour_dir)
    log("deleted_originals", **where, files=deleted, bytes_freed=bytes_before)
    return "merged_deleted"


# ---- whole tree -----------------------------------------------------------------------------------------------
def last_eligible_date(today: date, keep_recent_days: int) -> date:
    """today is unfinished; the keep_recent_days finished days before it are also left alone."""
    return today - timedelta(days=keep_recent_days + 1)


def merge_all(root: Path, today: date, *, delete_originals: bool = False, keep_recent_days: int = 2,
              zstd_level: int = 19, log: MergeLog) -> Counter:
    cutoff = last_eligible_date(today, keep_recent_days)
    log("run_start", root=str(root), today=today.isoformat(), last_eligible_date=cutoff.isoformat(),
        delete_originals=delete_originals)
    counts: Counter = Counter()
    for name, spec in TABLES.items():
        for date_dir in sorted((root / name).glob("date=*")):
            if date.fromisoformat(date_dir.name.removeprefix("date=")) > cutoff:
                continue
            for hour_dir in sorted(date_dir.glob("hour=*")):
                try:
                    status = merge_hour(spec, hour_dir, delete_originals=delete_originals,
                                        zstd_level=zstd_level, log=log)
                except Exception as exc:  # e.g. an unreadable part file: leave the folder as it is
                    log("hour_error", table=name, folder=f"{date_dir.name}/{hour_dir.name}", error=repr(exc))
                    status = "failed"
                counts[status] += 1
    log("run_end", counts=dict(counts))
    return counts


def load_settings(config_path: Path) -> dict:
    raw = tomllib.loads(Path(config_path).read_text())
    m = raw.get("merge", {})
    data_dir = Path(raw["recorder"]["data_dir"])
    if not data_dir.is_absolute():
        data_dir = Path(config_path).resolve().parent.parent / data_dir
    return dict(
        data_dir=data_dir,
        delete_originals=m.get("delete_originals", False) is True,  # anything but a literal true means off
        keep_recent_days=max(2, int(m.get("keep_recent_days", 2))),  # never fewer than two
        zstd_level=int(m.get("zstd_level", 19)),
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--config", default="config/recorder.toml")
    ap.add_argument("--data-dir", default=None, help="override data_dir (e.g. a copy for a trial run)")
    ap.add_argument("--as-of", default=None, help="pretend today is this UTC date (trial runs on old data)")
    args = ap.parse_args(argv)
    s = load_settings(Path(args.config))
    data_dir = Path(args.data_dir).resolve() if args.data_dir else s["data_dir"]
    today = date.fromisoformat(args.as_of) if args.as_of else datetime.now(timezone.utc).date()
    (data_dir / "logs").mkdir(parents=True, exist_ok=True)
    with open(data_dir / "logs" / "merge.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another merge is running; exiting", file=sys.stderr)
            return 2
        counts = merge_all(data_dir / "raw" / "binance_usdm", today, delete_originals=s["delete_originals"],
                           keep_recent_days=s["keep_recent_days"], zstd_level=s["zstd_level"],
                           log=MergeLog(data_dir / "logs" / "merge.jsonl"))
    return 1 if counts["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
