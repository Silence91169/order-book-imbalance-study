# Throwaway network probe: connect to Binance USD-M public/market routes, count msgs and bytes.
import asyncio, json, sys, time, ssl, certifi, websockets
CTX = ssl.create_default_context(cafile=certifi.where())
DUR = int(sys.argv[1]) if len(sys.argv) > 1 else 60
SYMS = ["btcusdt", "ethusdt", "solusdt"]
URLS = {
  "public_depth": "wss://fstream.binance.com/public/stream?streams=" + "/".join(f"{s}@depth@100ms" for s in SYMS),
  "market_aggtrade": "wss://fstream.binance.com/market/stream?streams=" + "/".join(f"{s}@aggTrade" for s in SYMS),
  "legacy_stream": "wss://fstream.binance.com/stream?streams=btcusdt@depth@100ms",
}
async def run(name, url):
    stats = {}; levels = {}; gaps = {}; last_u = {}
    try:
        async with websockets.connect(url, ssl=CTX, open_timeout=10, max_size=2**22) as ws:
            t0 = time.time()
            while time.time() - t0 < DUR:
                try: raw = await asyncio.wait_for(ws.recv(), timeout=5)
                except asyncio.TimeoutError: continue
                m = json.loads(raw); d = m["data"]; s = d["s"]
                c = stats.setdefault(s, [0, 0]); c[0] += 1; c[1] += len(raw)
                if d["e"] == "depthUpdate":
                    levels[s] = levels.get(s, 0) + len(d["b"]) + len(d["a"])
                    if s in last_u and d["pu"] != last_u[s]: gaps[s] = gaps.get(s, 0) + 1
                    last_u[s] = d["u"]
        for s, (n, b) in stats.items():
            print(f"{name:16s} {s:8s} msgs/s={n/DUR:7.2f} KB/s={b/DUR/1024:7.2f} level_updates/s={levels.get(s,0)/DUR:8.1f} pu_gaps={gaps.get(s,0)}")
        if not stats: print(f"{name:16s} connected but received no data in {DUR}s")
    except Exception as e:
        print(f"{name:16s} FAILED: {type(e).__name__}: {e}")
async def main(): await asyncio.gather(*(run(n, u) for n, u in URLS.items()))
asyncio.run(main())
