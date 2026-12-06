"""E004 part 2: scale the measured hour to 43 days, per symbol.

Proxy: storage per day scales with the number of trades (Binance kline field 8). We assume depth and bookTicker
volume move with trading activity; checked only roughly so far.
r_s = (mean trades per day in a window) / (trades in our recorded hour * 24), for each symbol.
Expected = last 30 days' mean day. High end = busiest 43-day stretch of the last 365 days.
"""
import json, ssl, sys, urllib.request
from datetime import datetime, timezone
import certifi

ctx = ssl.create_default_context(cafile=certifi.where())
get = lambda u: json.load(urllib.request.urlopen(u, context=ctx))
start = int(datetime(2026, 12, 5, 22, 35, tzinfo=timezone.utc).timestamp() * 1000)
end = start + 3600 * 1000 - 1
res = json.load(open(sys.argv[1]))
DAYS = 43
ratios = {}
for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
    hour = sum(int(k[8]) for k in get(f"https://fapi.binance.com/fapi/v1/klines?symbol={s}&interval=1m&startTime={start}&endTime={end}&limit=60"))
    daily = [int(k[8]) for k in get(f"https://fapi.binance.com/fapi/v1/klines?symbol={s}&interval=1d&limit=366")][:-1]  # closed days
    last30 = sum(daily[-30:]) / 30
    roll = max(sum(daily[i:i + DAYS]) / DAYS for i in range(len(daily) - DAYS + 1))
    # High end = the larger of the two (for BTC the last 30 days *are* the busiest stretch of the year).
    ratios[s] = (last30 / (hour * 24), max(roll, last30) / (hour * 24))
    print(f"{s}: recorded hour {hour:,} trades | mean day last 30d {last30:,.0f} | busiest 43-day mean (365d) {roll:,.0f} "
          f"| r_expected={ratios[s][0]:.2f} r_high={ratios[s][1]:.2f}")

MB = 1e6
UNMERGED = {"depth": 64.9 / 56.7, "bookticker": 51.7 / 33.0, "trades": 4.8 / 2.5}  # 60 s files vs merged (E004)
MERGED = True
def per_day(table_key, which):  # GB/day for one table under expected (0) or high (1) scaling
    k = 1.0 if MERGED else UNMERGED[table_key]
    return k * sum(res[table_key]["per_sym"][s] * 24 * ratios[s][which] for s in ratios) / 1e9
for MERGED in (True, False):
    print('\n#### ' + ('MERGED daily files (sorted by symbol, zstd-19)' if MERGED else 'NOT merged (60 s files as written)'))
    fixed = (5 + 5 + 21.4) * MB / 1e9   # snapshots + events + raw sample per day (raw is an upper bound)
    core = {w: per_day("depth", w) + per_day("trades", w) + fixed for w in (0, 1)}
    bt_full = {w: per_day("bookticker", w) for w in (0, 1)}
    bt_btc = {w: (1.0 if MERGED else UNMERGED['bookticker']) * res["bookticker"]["per_sym"]["BTCUSDT"] * 24 * ratios["BTCUSDT"][w] / 1e9 for w in (0, 1)}
    bt_1s = {w: sum(res["bookticker_1s"]["per_sym"].values()) * 24 / 1e9 for w in (0, 1)}  # fixed rate: 1 row/s/symbol
    print(f"\n{'option':34s} {'GB/day exp':>10s} {'GB/day high':>11s} {'43 d exp':>9s} {'43 d high':>9s}")
    for name, bt in (("bookTicker all, full speed", bt_full), ("(a) bookTicker BTCUSDT only", bt_btc),
                     ("(b) bookTicker all, 1/s", bt_1s), ("(c) bookTicker off", {0: 0, 1: 0})):
        d = {w: core[w] + bt[w] for w in (0, 1)}
        print(f"{name:34s} {d[0]:10.2f} {d[1]:11.2f} {d[0]*DAYS:9.1f} {d[1]*DAYS:9.1f}")
    print(f"\n(depth+trades+fixed alone: {core[0]:.2f} / {core[1]:.2f} GB/day)")
