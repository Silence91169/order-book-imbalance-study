# Experiment log

Every experiment, including failures. Newest last.

## E000: Network probe and disk-size measurement (2026-12-05 ~22:00 UTC)
- **Question:** Is the Binance USD-M public feed reachable from this network? How much disk does a day of data take?
- **Code:** `experiments/E000_network_probe/probe.py` (rates, gaps) and `size.py` (2-min capture → Parquet).
- **Result 1 (failure):** every websocket failed with `SSLCertVerificationError: self-signed certificate in certificate chain`.
  Cause: python.org Python 3.13 has an empty `etc/openssl` cert folder (the chain itself is genuine DigiCert, checked with openssl).
  Fix: `ssl.create_default_context(cafile=certifi.where())`.
- **Result 2:** with the fix, `/public` depth@100ms and `/market` aggTrade both work. 0 `pu` gaps in 60 s.
  Legacy `/stream` URL also still answered, though the docs say it was decommissioned on 2026-04-23. Not used.
- **Rates (60 s):** level updates/s: BTC 2975, ETH 1876, SOL 374. Depth msgs ~9.8/s per symbol. aggTrade 111 rows/s in total.
- **Size (120 s, long format):** depth 4.61 B/row zstd (5.03 snappy) → 2.07 GB/day; trades 20.9 B/row zstd → 0.20 GB/day.
  Raw JSON would be ~11.8 GB/day.
- **Caveat:** Saturday night, a quiet hour. Busy-period volume is likely 2-3x. Re-measure on recorder day 1.

## E001: Hugging Face futures check, bookTicker size, compression settings (2026-12-05 ~22:10 UTC)
- **Question 1:** Does `Goooddy/crypto-lob-stream` have `binance_futures` depth/trades/snapshots for Sep-Nov 2026?
- **Result 1 (negative):** no. The file listing from the HF API (`/tree/main/{depth,trades,snapshots}?recursive=true`, commit `2b8c544a`,
  lastModified 2026-09-01) has only `{depth,trades,snapshots}/binance/{BTC,ETH,SOL}USDT/2026-0{6,7,8}.parquet`.
  The README declares `*_binance_futures` configs "from 2026-09-01", but no such files exist.
  The `binance` data is **spot**: snapshot `last_update_id` ~9.8e10 matches spot's current ~1.05e11, not futures' ~1.2e13.
  → Development window moved to Dec 2026 (see CLAUDE.md rule 3).
- **Question 2:** disk use with bookTicker added, and how much stronger compression helps.
- **Code:** `experiments/E001_disk_estimate/measure.py` (180 s capture, 6 Parquet variants).
- **Result 2 (bytes/row, zstd-9 unless noted):**
  depth 4.67 (f64, default level) → 4.25 (f64) → **4.10 (int ticks)**; delta encoding is *worse* for depth (4.42).
  bookTicker 15.86 → 14.44 → **8.13 (int ticks + delta)**. Trades 22.1 → **12.96 (int + delta)**.
  zstd-19 saves only 1-5% more and costs 3-10x the write time. Rejected.
- **Result 3:** prices/qtys are exact multiples of tick/lot (max error 5e-10 ticks, i.e. float noise), so integer ticks are safe.
  Ticks from exchangeInfo: BTC 0.1/0.001, ETH 0.01/0.001, SOL 0.01/0.01.
- **Correction to E000:** I called E000's hour "quiet". That was wrong. 1h klines (field 8 = number of trades, last 30 days) show the
  sampled hour at 3.9x (BTC), 3.0x (ETH) and 1.6x (SOL) the median hour. Average day ≈ 0.44-0.82x the sample rate;
  busiest day in 30 days ≈ 2.0-2.3x. The depth rate also varied between samples: 5,188 vs 3,248 rows/s, 10 min apart.

## E002: Recorder smoke tests against live Binance (2026-12-05 22:29 and 22:33 UTC, 120 s + 90 s)
- **Question:** does the task 1 recorder work end to end on the real feed?
- **Result 1 (failure → fix):** every SOLUSDT REST snapshot was rejected: `NotAMultipleError('49.8160 is not a multiple of 0.01')`.
  exchangeInfo for SOLUSDT: tickSize 0.0100 but **pricePrecision 4**. The level is a real 1.00 SOL bid 12% below mid,
  most likely placed before a tick-size change and still resting. So E001's "every value is a multiple of the tick"
  held for the streamed data, but **not for the full book**. Worse, a cancel of that order (`49.8160 → 0`) would have made
  the stream parser drop a whole depth message.
  Fix: integers are now in units of 10^-pricePrecision / 10^-quantityPrecision (BTC 0.01/0.001, ETH 0.01/0.001,
  SOL 0.0001/0.01). tick/lot sizes are still stored in file metadata. Schema version 2, columns renamed `*_int`.
  Regression test added. Also: parse errors are no longer retried (4 identical failures was pointless), and close_timeout
  is 2 s (shutdown had taken 10 s).
- **Result 2:** 1 `trade_id_jump` per run (SOL in run 1, BTC in run 2), each skipping exactly one trade ID, with no depth gap
  and no reconnect. Probably a trade type left out of aggTrade (RPI?). Kept as a diagnostic; quantify in task 4.
- **Result 3 (after fix):** 0 errors, 0 depth gaps, 3/3 snapshots OK, ~1,050 msgs/s, bytes/row depth 4.29, bookTicker 7.81,
  trades 13.9 (matches E001). Median receive lag (local − E) 68-76 ms. Clock offset server−local +26 to +34 ms
  (RTT ~200 ms, so ±100 ms uncertainty).

## E003: First 1-hour recording (2026-12-05 22:35:04 → 23:35:06 UTC, `data/raw/binance_usdm`)
- **Run:** `scripts/run_recorder.sh --duration-seconds 3600` (caffeinate active), exit 0. Report: `scripts/health.py`.
- **Messages:** depthUpdate BTC 35,279 / ETH 35,183 / SOL 34,168 (≈9.5-9.8/s; < 10/s because 100 ms windows
  with no change send nothing. The pu chain had no breaks, so nothing was lost). bookTicker 3.26M / 2.26M / 0.53M.
  aggTrade 218k / 96k / 11k. ~1,680 msgs/s at the end.
- **Integrity:** 0 depth gaps (pu), 0 reconnects, 0 parse errors, 12/12 snapshots OK (3 connect + 9 periodic).
- **trade_id_jump:** 36 (BTC 16, SOL 16, ETH 4), **every one skips exactly 1 trade ID**, with no depth gap and no reconnect.
  Consistent with single trades left out of aggTrade (RPI?), not loss. Open question for task 4.
- **Latency:** median local−E: depth 69.5 ms, bookTicker 77.7, aggTrade 79.6 (stable minute to minute).
  REST round trips are slow and erratic: snapshot RTT 225-1,877 ms.
- **Clock check is noisy:** offset (server−local) estimates ranged 20-404 ms, and they **track the RTT**
  (20 ms @ 216 ms RTT … 404 ms @ 947 ms RTT), i.e. asymmetric delay, not real drift. The steady local−E lag argues the
  clock is fine (true offset probably ≈ +20-30 ms). To fix: take several samples and keep the lowest-RTT one.
- **Disk:** 121.8 MB Parquet/hour (depth 64.9, bookTicker 51.7, trades 4.8, snapshots 0.2, events 0.2) + raw sample 21.4 MB
  (10-min window, once a day). Bytes/row: depth 4.15, bookTicker 8.54, trades 14.8.
  This hour was 1.3-2.7x the 30-day median hour by trade count; 30-day mean day ≈ 0.65-1.06 × (this hour × 24).
  → **≈1.9-3.1 GB/day average, ~107 GB (range 82-133 GB) for 43 days**, above the plan's 100 GB budget.
  Busiest-day equivalent ≈ 3x this hour ≈ 9 GB/day.

## E004: Merging small files and bookTicker options (2026-12-06, on the E003 hour)
- **Question:** how much does merging the 61 one-minute files per table into one file shrink the data, and what do
  bookTicker options cost? Target: 43-day high end < 85 GB without thinning depth or trades.
- **Code:** `experiments/E004_compaction/measure.py` (reads `data/` read-only, writes copies to scratch),
  `scale.py` (per-symbol scaling from Binance klines).
- **Merge results (MB per hour):** depth 64.9 → 56.7 (sort by symbol + no delta + zstd-19; delta encoding *hurts* depth
  even sorted), bookTicker 51.7 → 33.0 (sort + delta + zstd-19), trades 4.8 → 2.5. Total −24%. Merging *without*
  sorting saves only 0.5-6%: the gain comes from putting one symbol's rows next to each other.
- **Scaling:** trades in the exact recorded minutes (1m klines) vs daily klines. r = mean day / (hour × 24):
  expected (last 30 d) BTC 0.53, ETH 0.72, SOL 0.97. High (busiest 43 d in 365 d, or last 30 d if larger) BTC 0.53,
  ETH 1.02, SOL 1.20. For BTC the last 30 days *are* the year's busiest stretch. My first version took the
  rolling max alone and understated BTC: fixed.
- **Why E003's 82-133 GB was too high:** it scaled every symbol by the worst ratio. BTC, the largest stream, is the
  *least* busy relative to our sample hour.
- **43-day high end:** full bookTicker 77 GB merged / 101 GB unmerged; BTC-only 58 / 72; 1/s sampled 50 / 58; off 50 / 58.
- **bookTicker 1/s:** the last update per symbol per exchange-second → 10,800 rows/h, 0.16 MB/h: negligible.
- **Caveat:** one hour of data; the bytes-scale-with-trades assumption needs checking after a few full days.

## E005: Clock-offset fix check (2026-12-06 14:48 UTC, 90 s live run)
- **Problem (from E003):** one-shot offset estimates tracked the round trip (20 ms @ 216 ms … 404 ms @ 947 ms).
- **Fix:** 5 samples, keep the minimum-RTT one, report error bound RTT/2 + 1 ms. Tests: `tests/collector/test_clock.py`
  (simulated lopsided delays; the naive average is off by more than 20 ms, the min-RTT pick by less than 1 ms).
  Mutation check: making the code pick the *slowest* sample fails 2 of 3 tests. Ditto for disabling the bookTicker skip.
- **Live:** RTTs 212, 207, 205, 210, 209 ms → offset **+23.7 ms ± 103 ms**, consistent with E003's one fast sample (+20 ms).
- **Gotcha hit while mutation-testing:** stale `__pycache__` (same file size, same-second mtime) kept running the mutated
  code after the restore. Cleared caches → 36/36 pass.

## E006: Merge tool trial on a copy of the E003 hour (2026-12-06 19:05 UTC)
- **Question:** does `obi.data.merge` reproduce E004's saving, keep every row, and keep originals when deletion is off?
- **Code:** `src/obi/data/merge.py`, `src/obi/data/layout.py`; tests `tests/data/test_merge.py` (17, all pass; 53 in total).
  Mutation check: skipping the checksum, ignoring the deletion switch, keeping a bad temp file, and touching recent days
  each make at least one test fail.
- **Setup:** `data/raw/binance_usdm` copied to scratch (247 files); `--as-of 2026-12-08` so 2026-12-05 is eligible.
  The real `data/` was not touched (no merged.parquet there, size unchanged: 140,244 KB).
- **Run 1 (shipped config, deletion off):** 10 table-hours merged and verified, 247 parts kept, exit 0, 17 s,
  peak memory 0.98 GB (the 10.3M-row depth hour is the largest).
  depth 64.9 → 56.8 MB (−12%), bookTicker 51.7 → 33.0 (−36%), trades 4.8 → 2.5 (−48%), snapshots 0.2 → 0.1,
  events 0.2 → 0.0. **Total 121.8 → 92.5 MB (−24%)**, matching E004 (which sorted by symbol + local_ts;
  keeping arrival order inside a symbol costs nothing measurable).
- **health.py on the copy** (parts still present): counts only the merged files, 15,639,391 depth rows, same as before.
- **Run 2 (copy only, deletion on):** 10 existing merges re-verified, then 247 parts deleted (121.8 MB). Run 3: 10 already merged.
- **Gotcha:** Polars 2.2 `hash_rows` takes one `seed` (older versions took four). Also, a test built a table with
  `from_pylist` on tuples, which silently gives all-null rows; the checksum test caught it.
- **Not yet done:** deletion on real data (owner approval pending). Memory on a busier hour is likely ~2 GB; fine on 8 GB.
