"""E004: how much does merging the small 60 s files shrink the data, and what do bookTicker options cost?

Reads the E003 1-hour recording (read-only), writes merged copies to OUT (never touches data/).
Usage: python measure.py <data/raw/binance_usdm> <OUT dir>
"""
import os, sys, time
import pyarrow as pa, pyarrow.compute as pc, pyarrow.dataset as ds, pyarrow.parquet as pq

SRC, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)


def load(table):
    files = sorted(f for f in (os.path.join(r, n) for r, _, ns in os.walk(f"{SRC}/{table}") for n in ns) if f.endswith(".parquet"))
    size = sum(os.path.getsize(f) for f in files)
    t = pa.concat_tables([pq.read_table(f) for f in files])  # file-name order == time order
    return t, size, len(files)


def opts(t, level, delta):
    o = dict(compression="zstd", compression_level=level, row_group_size=1_000_000)
    if delta:
        ints = [f.name for f in t.schema if pa.types.is_integer(f.type)]
        strs = [f.name for f in t.schema if pa.types.is_string(f.type)]
        o.update(use_dictionary=strs, column_encoding={c: "DELTA_BINARY_PACKED" for c in ints})
    return o


def write(t, name, level, delta):
    path = f"{OUT}/{name}.parquet"
    t0 = time.perf_counter()
    pq.write_table(t, path, **opts(t, level, delta))
    return os.path.getsize(path), time.perf_counter() - t0


def by_symbol(t):
    # Stable sort: rows of one symbol become adjacent; arrival order inside a symbol is kept.
    idx = pc.sort_indices(t, sort_keys=[("symbol", "ascending"), ("local_ts", "ascending")])
    return t.take(idx)


results = {}
for table, delta_default in (("depth", False), ("bookticker", True), ("trades", True)):
    t, size60, nfiles = load(table)
    print(f"\n== {table}: {t.num_rows:,} rows, {nfiles} files of 60 s = {size60/1e6:.1f} MB ({size60/t.num_rows:.2f} B/row)")
    variants = [
        ("merged, same settings", t, 9, delta_default),
        ("merged + sorted by symbol", by_symbol(t), 9, delta_default),
        ("merged + sorted + delta", by_symbol(t), 9, True),
        ("merged + sorted, no delta", by_symbol(t), 9, False),
        ("merged + sorted + delta, zstd-19", by_symbol(t), 19, True),
        ("merged + sorted, no delta, zstd-19", by_symbol(t), 19, False),
    ]
    best = None
    for label, tt, level, delta in variants:
        sz, secs = write(tt, f"{table}_{label.replace(' ', '_').replace(',', '').replace('+', '')}", level, delta)
        print(f"   {label:38s} {sz/1e6:7.1f} MB  {sz/t.num_rows:5.2f} B/row  {100*(1-sz/size60):5.1f}% smaller  write {secs:5.1f}s")
        if best is None or sz < best[1]:
            best = (label, sz)
    # per-symbol bytes in the best merged layout (for per-symbol scaling to 43 days)
    tt = by_symbol(t)
    per_sym = {}
    for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        part = tt.filter(pc.equal(tt["symbol"], s))
        level = 19
        delta = "delta" in best[0] and "no delta" not in best[0]
        per_sym[s] = write(part, f"{table}_{s}_best", level, delta)[0]
    results[table] = dict(size60=size60, best=best, per_sym=per_sym)
    print(f"   best: {best[0]}  per symbol MB: { {k: round(v/1e6, 1) for k, v in per_sym.items()} }")

# bookTicker sampled at 1 per second: the last update of each (symbol, exchange-second)
t, _, _ = load("bookticker")
sec = pc.divide(t["exch_ts"], 1000)
t = t.append_column("sec", sec)
g = t.group_by(["symbol", "sec"], use_threads=False).aggregate([("local_ts", "max")])
keep = pc.is_in(t["local_ts"], value_set=g["local_ts_max"])
sampled = by_symbol(t.filter(keep).drop_columns(["sec"]))
sz, _ = write(sampled, "bookticker_1s", 19, True)
per_sym_1s = {}
for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
    per_sym_1s[s] = write(sampled.filter(pc.equal(sampled["symbol"], s)), f"bookticker_1s_{s}", 19, True)[0]
print(f"\n== bookTicker 1/s sample: {sampled.num_rows:,} rows, {sz/1e6:.2f} MB, per symbol MB {{ {', '.join(f'{k}: {v/1e6:.2f}' for k, v in per_sym_1s.items())} }}")
results["bookticker_1s"] = dict(per_sym=per_sym_1s)

import json
json.dump(results, open(f"{OUT}/results.json", "w"), default=str, indent=1)
