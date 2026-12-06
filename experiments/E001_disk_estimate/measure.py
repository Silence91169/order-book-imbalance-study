# E001: capture N seconds of depth@100ms + bookTicker (/public) + aggTrade (/market) for 3 symbols,
# write Parquet with several compression settings, report bytes/row, MB/day and write time.
import asyncio, json, os, sys, time, ssl, urllib.request
import certifi, websockets, pyarrow as pa, pyarrow.parquet as pq

DUR = int(sys.argv[1]); OUT = sys.argv[2]; os.makedirs(OUT, exist_ok=True)
CTX = ssl.create_default_context(cafile=certifi.where())
SYMS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]

# Tick and lot sizes from exchangeInfo (PRICE_FILTER.tickSize, LOT_SIZE.stepSize)
info = json.load(urllib.request.urlopen("https://fapi.binance.com/fapi/v1/exchangeInfo", context=CTX))
TICK, LOT = {}, {}
for s in info["symbols"]:
    if s["symbol"] in SYMS:
        f = {x["filterType"]: x for x in s["filters"]}
        TICK[s["symbol"]] = float(f["PRICE_FILTER"]["tickSize"]); LOT[s["symbol"]] = float(f["LOT_SIZE"]["stepSize"])
print("tick", TICK, "lot", LOT)

PUB = "wss://fstream.binance.com/public/stream?streams=" + "/".join(
    [f"{s.lower()}@depth@100ms" for s in SYMS] + [f"{s.lower()}@bookTicker" for s in SYMS])
MKT = "wss://fstream.binance.com/market/stream?streams=" + "/".join(f"{s.lower()}@aggTrade" for s in SYMS)
rows = {"depth": [], "bookticker": [], "trades": []}

async def go(url):
    async with websockets.connect(url, ssl=CTX, max_size=2**22) as ws:
        t0 = time.time()
        while time.time() - t0 < DUR:
            raw = await ws.recv(); r = time.time_ns(); d = json.loads(raw)["data"]; e = d["e"]
            if e == "depthUpdate":
                for side, key in ((0, "b"), (1, "a")):
                    for p, q in d[key]:
                        rows["depth"].append((r, d["E"], d["T"], d["s"], d["U"], d["u"], d["pu"], side, p, q))
            elif e == "bookTicker":
                rows["bookticker"].append((r, d["E"], d["T"], d["s"], d["u"], d["b"], d["B"], d["a"], d["A"]))
            elif e == "aggTrade":
                rows["trades"].append((r, d["E"], d["T"], d["s"], d["a"], d["f"], d["l"], d["p"], d["q"], d["m"]))

async def main(): await asyncio.gather(go(PUB), go(MKT))
asyncio.run(main())

COLS = {
 "depth": ("local_ts exch_ts trans_ts symbol U u pu side price qty".split(), {"price": "p", "qty": "q"}),
 "bookticker": ("local_ts exch_ts trans_ts symbol u bid_px bid_qty ask_px ask_qty".split(),
                {"bid_px": "p", "bid_qty": "q", "ask_px": "p", "ask_qty": "q"}),
 "trades": ("local_ts exch_ts trans_ts symbol agg_id first_id last_id price qty buyer_is_maker".split(),
            {"price": "p", "qty": "q"}),
}
def table(name, as_ticks):
    names, num = COLS[name]; cols = list(zip(*rows[name])); sym = cols[names.index("symbol")]; out = {}
    for n, c in zip(names, cols):
        if n == "symbol": out[n] = pa.array(c).dictionary_encode()
        elif n == "side": out[n] = pa.array(c, pa.int8())
        elif n == "buyer_is_maker": out[n] = pa.array(c, pa.bool_())
        elif n in num:
            if as_ticks:  # integer ticks / lots: exact, and integers compress better than floats
                unit = TICK if num[n] == "p" else LOT
                out[n] = pa.array([round(float(v) / unit[s]) for v, s in zip(c, sym)], pa.int64())
            else: out[n] = pa.array([float(v) for v in c], pa.float64())
        else: out[n] = pa.array(c, pa.int64())
    return pa.table(out)

VARIANTS = [  # (label, as_ticks, compression, level, delta-encode int columns)
 ("f64 zstd-default", False, "zstd", None, False),
 ("f64 zstd-9",       False, "zstd", 9,    False),
 ("f64 zstd-19",      False, "zstd", 19,   False),
 ("int zstd-9",       True,  "zstd", 9,    False),
 ("int zstd-9 +delta",True,  "zstd", 9,    True),
 ("int zstd-19+delta",True,  "zstd", 19,   True),
]
for name in rows:
    n = len(rows[name])
    for label, ticks, comp, lvl, delta in VARIANTS:
        t = table(name, ticks); f = f"{OUT}/{name}_{label.replace(' ','_')}.parquet"
        kw = dict(compression=comp, compression_level=lvl)
        if delta:
            ints = [c for c in t.column_names if pa.types.is_int64(t.schema.field(c).type)]
            kw.update(use_dictionary=["symbol"], column_encoding={c: "DELTA_BINARY_PACKED" for c in ints})
        t0 = time.perf_counter(); pq.write_table(t, f, **kw); wt = time.perf_counter() - t0
        sz = os.path.getsize(f)
        print(f"{name:10s} {label:18s} rows/s={n/DUR:7.1f} B/row={sz/n:6.2f} MB/day={sz/DUR*86400/1e6:7.0f} write={wt*1000:6.0f}ms")
