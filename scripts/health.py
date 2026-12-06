"""Recorder health report. Reads only counts, file sizes and the events table: no prices, no returns.
That keeps it allowed on validation/test-period data (CLAUDE.md rule 3).

Usage: uv run python scripts/health.py [--since 2026-12-06T00:00] [--data-dir data]
"""
from __future__ import annotations

import argparse
import json
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from obi.data.layout import table_files

TABLES = ["depth", "bookticker", "trades", "snapshots", "events"]


def partition_start(path: Path) -> datetime:
    date = next(p for p in path.parts if p.startswith("date="))[5:]
    hour = next(p for p in path.parts if p.startswith("hour="))[5:]
    return datetime.fromisoformat(f"{date}T{hour}:00+00:00")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--since", default=None, help="UTC, e.g. 2026-12-06T10:00 (hour partitions from then on)")
    args = ap.parse_args()
    root = Path(args.data_dir) / "raw" / "binance_usdm"
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc) if args.since else None
    since_hour = since.replace(minute=0, second=0, microsecond=0) if since else None

    print(f"== Storage ({root})")
    total_bytes = 0
    per_day = defaultdict(int)
    for t in TABLES:
        files = [f for f in table_files(root / t) if not since_hour or partition_start(f) >= since_hour]
        rows = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
        size = sum(f.stat().st_size for f in files)
        total_bytes += size
        for f in files:
            per_day[partition_start(f).date()] += f.stat().st_size
        by_symbol = ""
        if files and t != "events":
            syms = ds.dataset(files, format="parquet").to_table(columns=["symbol"]).column("symbol")
            counts = pc.value_counts(syms).to_pylist()
            by_symbol = "  " + ", ".join(f"{c['values']}={c['counts']:,}" for c in sorted(counts, key=lambda c: c["values"]))
        bpr = size / rows if rows else 0
        print(f"{t:11s} files={len(files):5d} rows={rows:12,d} MB={size / 1e6:9.1f} bytes/row={bpr:5.2f}{by_symbol}")
    raw = [f for f in (root / "raw_sample").rglob("*.jsonl.gz")]
    raw_mb = sum(f.stat().st_size for f in raw) / 1e6
    print(f"{'raw_sample':11s} files={len(raw):5d} MB={raw_mb:.1f}")
    print(f"TOTAL Parquet MB={total_bytes / 1e6:.1f}")
    for d, b in sorted(per_day.items()):
        print(f"  {d}: {b / 1e6:9.1f} MB")

    ev_files = [f for f in table_files(root / "events") if not since_hour or partition_start(f) >= since_hour]
    if not ev_files:
        return
    ev = ds.dataset(ev_files, format="parquet").to_table().to_pylist()
    if since:
        ev = [e for e in ev if e["local_ts"] >= since.timestamp() * 1e9]
    ev.sort(key=lambda e: e["local_ts"])
    kinds = Counter(e["kind"] for e in ev)
    print("\n== Events:", dict(kinds))
    first, last = ev[0]["local_ts"], ev[-1]["local_ts"]
    span_h = (last - first) / 3.6e12
    print(f"span: {datetime.fromtimestamp(first / 1e9, timezone.utc):%Y-%m-%d %H:%M:%S} -> "
          f"{datetime.fromtimestamp(last / 1e9, timezone.utc):%Y-%m-%d %H:%M:%S} UTC ({span_h:.2f} h)")

    def details(kind):
        return [(e["symbol"], json.loads(e["detail"])) for e in ev if e["kind"] == kind]

    disc = details("disconnect")
    print(f"reconnects: {len(disc)}", Counter(d["stream"] for _, d in disc))
    for _, d in disc:
        print(f"   {d['stream']} conn {d['conn_id']} lived {d['lived_s']} s: {d['error']}")
    gaps = details("gap")
    print(f"depth gaps: {len(gaps)}", Counter((s, d["reason"]) for s, d in gaps))
    jumps = details("trade_id_jump")
    print(f"trade id jumps: {len(jumps)}", Counter(s for s, _ in jumps))
    snaps = details("snapshot")
    print(f"snapshots: {len(snaps)}", Counter(d["reason"] for _, d in snaps),
          f"rtt ms median={statistics.median(d['rtt_ms'] for _, d in snaps):.0f}" if snaps else "")
    clocks = [d for _, d in details("clock")]
    if clocks:
        offs = [d["offset_ms"] for d in clocks]
        errs = [d.get("max_error_ms", d["rtt_ms"] / 2) for d in clocks]
        print(f"clock offset ms (server - local, best of {clocks[-1].get('n', 1)} samples): min={min(offs):.1f} "
              f"median={statistics.median(offs):.1f} max={max(offs):.1f} | error bound median ±{statistics.median(errs):.0f} ms")
    for _, d in details("bookticker_stopped"):
        print(f"LOW DISK step 1: bookTicker stopped at {d['free_gb']:.1f} GB free ({d['at']})")
    for _, d in details("disk_low"):
        print(f"LOW DISK floor: recorder stopped at {d['free_gb']:.1f} GB free ({d.get('at')})")
    errors = details("error")
    print(f"errors: {len(errors)}")
    for s, d in errors[:10]:
        print("  ", s, {k: v for k, v in d.items() if k != "raw"})
    stops = details("stop")
    if stops:
        totals = stops[-1][1]["totals"]
        msgs = {k: v for k, v in sorted(totals.items()) if k.startswith("msgs_")}
        print("\n== Message counts (last run):")
        for k, v in msgs.items():
            print(f"   {k:28s} {v:12,d}")
    healths = details("health")
    if healths:
        lags = defaultdict(list)
        for _, h in healths:
            for k, v in h["median_lag_ms"].items():
                lags[k].append(v)
        print("\n== Median receive lag (local - exchange E), ms, per-minute medians:")
        for k, v in lags.items():
            print(f"   {k:12s} min={min(v):.1f} median={statistics.median(v):.1f} max={max(v):.1f}")
        print("   flush ms max over run:", max(h["flush_ms_max"] for _, h in healths))
        print("   last health:", healths[-1][1])


if __name__ == "__main__":
    main()
