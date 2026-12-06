# Task 1 plan: the data recorder (status: approved and built; recorder awaiting install by the owner; merge deletion OFF pending review)

## 0. What we checked from your network (2026-12-05 22:00-22:15 UTC; experiments E000, E001)

| Check | Result |
|---|---|
| REST `fapi.binance.com` ping/time/depth | OK, ~0.5 s round trip |
| WS `wss://fstream.binance.com/public/stream` (depth@100ms + bookTicker) | OK once TLS was fixed |
| WS `wss://fstream.binance.com/market/stream` (aggTrade) | OK |
| Python TLS | **Failed by default**: python.org Python has an empty cert folder. Fix: certifi context |
| Sequence gaps (`pu` != previous `u`) in 2 min | 0 for all three symbols |

Measured rates (one sample hour, which was a **busy** hour: 1.6-3.9x the 30-day median hour by trade count):
depth 3,250-5,190 level-updates/s for all 3 symbols together (about 9.8 messages/s per symbol, one per 100 ms),
bookTicker ~1,030 rows/s, aggTrade 50-110 rows/s.

## 1. The concepts in simple words

**Snapshot + diffs.** Binance does not stream the whole order book. It sends *diffs*: "price 43653.5 bid
now has quantity 1.474" (an absolute new quantity; 0 means delete the level). To know the full book you
download one *snapshot* over REST (the top 1000 levels per side, stamped with `lastUpdateId`), then apply
every diff after it in order.

**Sequence numbers and gaps.** Each diff message carries `U` (first update id), `u` (last update id) and
`pu` (the `u` of the previous message). If a message's `pu` is not the previous message's `u`, something
was lost: a **gap**. The book is then wrong from that point on, and the official fix is to take a new snapshot.

**The recorder does not build the book.** It records *raw facts* (every diff, every trade, every snapshot,
every gap and reconnect) and leaves reconstruction to task 3. Why: if the book builder has a bug we can re-run
it, but we can never re-record the past. The recorder still checks `pu` live, because a gap must trigger a
fresh snapshot *right away* or the data after it cannot be used.

**Two clocks.** Every row gets `exch_ts` (Binance's event time `E`, plus transaction time `T`) and `local_ts`
(when our machine received it, in nanoseconds). The research needs both:
- Rule 1 (no look-ahead): a signal may only use rows whose `local_ts` is at or before decision time.
- Latency model: hftbacktest requires `local_ts > exch_ts` and uses `local_ts - exch_ts` as feed latency.
  hftbacktest's own Binance collector stores exactly this: local ns timestamp + raw message.

## 2. Design

### Connections (from the Binance docs, 2026 routing)
- Connection A: `wss://fstream.binance.com/public/stream?streams=` 6 streams: `{btc,eth,sol}usdt@depth@100ms`
  and `{btc,eth,sol}usdt@bookTicker`
- Connection B: `wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade/solusdt@aggTrade`
- Why `@depth@100ms`: the fastest documented diff speed (100/250/500 ms). OBI signals fade in seconds, so speed matters.
- Why `bookTicker`: real-time best bid/ask with its own update id `u`. Two uses: (1) task 3 checks that the
  rebuilt book's top level matches it, which is a free correctness test; (2) it has finer timing than the 100 ms diffs,
  and L1 imbalance needs only the top level. Like depth, it excludes RPI orders, so the two should agree.
- Why `aggTrade`: the docs list no raw `@trade` stream for USD-M. aggTrade merges fills at the same price and
  side, and gives `m` (was the buyer the maker?), which tells us the aggressor side.
- Legacy URLs (`/stream` without a route) still answered in our probe, but the docs say they were
  decommissioned on 2026-04-23. We use only the documented routes.

### Snapshots
- `GET /fapi/v1/depth?symbol=X&limit=1000` (weight 20). Taken: (a) after each (re)connect, (b) after each gap,
  (c) every 15 min as a checkpoint so the book builder can restart mid-day and check its own correctness.
- Weight budget: 3 symbols × 4/hour × 20 = 240 weight/hour, tiny next to the per-minute limit.
- The order follows the docs: open the stream, *buffer* diffs, then fetch the snapshot. We record both;
  aligning them (drop `u < lastUpdateId`, first event must cover `lastUpdateId`) is task 3's job.

### Gap detection (per symbol)
- Keep the last `u`. On each depth message: if `pu != last_u`, write a `gap` event row
  (symbol, expected, got, local_ts), then schedule a resnapshot. No early message is dropped.
- A reconnect counts as a gap for every symbol on that connection (`reason="reconnect"`).

### Connection health
- Reconnects use the `websockets` reconnect iterator (`async for ws in connect(...)`): exponential backoff,
  capped at 60 s, on network errors and 5xx responses.
- Pings: Binance pings every 3 min and drops us if we don't pong within 10 min. `websockets` answers pings
  automatically. Its own keepalive (ping every 20 s) also catches dead connections faster.
- 24 h limit: Binance cuts every connection at 24 h. v1 handles this as an ordinary reconnect (a few seconds
  of gap, logged). An option for later is to open a second connection before the cut and hand over.
- Clock check (fixed after E003): every 10 min, 5 requests to `GET /fapi/v1/time`, 0.2 s apart. **Keep the one
  with the shortest round trip.** Offset = server time − midpoint of that request, error bound = RTT/2 + 1 ms.
  Why: the old single request assumed the trip out and back took equal time. When one direction was slow (a queue),
  the midpoint was wrong, so the "offset" just tracked the round trip (20 ms at 216 ms RTT, 404 ms at 947 ms RTT).
  The fastest exchange has the least room for that lopsidedness (NTP uses the same idea). Every sample's RTT is logged.

### Storage (Parquet)
> **Changed during build (E002):** the unit is now 10^-pricePrecision / 10^-quantityPrecision, not the tick/lot,
> because a real SOL order sits off the 0.01 tick grid (49.8160). Columns are named `*_int`. Read the text below with that change in mind.

**Prices and quantities as integers.** Binance sends decimal strings ("43653.50"). We store
`price_ticks = price / tickSize` and `qty_lots = qty / stepSize` as int64, parsed straight from the string with
no float step. Why: (1) exact. The order book uses price as a dictionary key, and floats like 0.1+0.2 break equality.
(2) Smaller: bookTicker shrank from 14.4 to 8.1 bytes/row. E001 checked that every captured value is an exact multiple.
Tick/lot come from `GET /fapi/v1/exchangeInfo` (BTC 0.1/0.001, ETH 0.01/0.001, SOL 0.01/0.01). They are written into
**every file's Parquet metadata** and re-checked every hour. If one changes, an `events` row is written and new files use
the new value. A value that isn't an exact multiple is logged as an error, not silently rounded.

Long format, one row per price-level update:

`depth`: `local_ts`(i64 ns), `exch_ts`(E, i64 ms), `trans_ts`(T), `symbol`(dict), `U`, `u`, `pu`(i64),
`side`(i8: 0=bid, 1=ask), `price_ticks`(i64), `qty_lots`(i64), `conn_id`(i32)
`bookticker`: `local_ts`, `exch_ts`, `trans_ts`, `symbol`, `u`, `bid_ticks`, `bid_lots`, `ask_ticks`, `ask_lots`, `conn_id`
`trades`: `local_ts`, `exch_ts`, `trans_ts`, `symbol`, `agg_id`, `first_id`, `last_id`, `price_ticks`, `qty_lots`,
`nq_lots`, `buyer_is_maker`(bool)
`snapshots`: `local_ts`, `exch_ts`, `trans_ts`, `symbol`, `last_update_id`, `side`, `price_ticks`, `qty_lots`, `reason`
`events`: `local_ts`, `kind`(connect/disconnect/gap/snapshot/clock/exchange_info/error), `symbol`, `detail`(JSON string)

**Compression (measured in E001):** zstd level 9 for all tables. Delta encoding for the integer columns of
`bookticker` and `trades` (consecutive rows have close values, so storing differences is small), but **not** for
`depth`, where it measured worse (levels jump around the book). zstd-19 was rejected: 1-5% smaller but 3-10x slower.

Layout: `data/raw/binance_usdm/{table}/date=YYYY-MM-DD/hour=HH/part-{n}.parquet`
- The recorder flushes from memory every 60 s, and each flush is written to a `.tmp` file and then renamed.
  A crash therefore loses at most 60 s, and never leaves a half-written file that looks valid.
- Parquet writing runs in a background thread so it can't stall the websocket reader.
- A daily job (task 2) merges the small 60 s files into one file per table/day, which also compresses better.
- Why not store raw JSON? It's 4-5x bigger (raw JSON measured at 9.8 GB/day), and Parquet loads directly
  into Polars. To guard against parser bugs, the recorder *also* saves the first 10 minutes of each day as
  raw gzipped JSON lines (hftbacktest's collector format), so the two can be compared.

### Disk use, recording 2026-12-06 → 2027-01-17 (43 days): measured in E003/E004
Basis: the 1-hour recording (E003), merged and re-compressed in E004, then scaled **per symbol** by trade counts
(Binance klines: the exact recorded minutes vs the last 30 days' mean day = expected; vs the busiest 43-day stretch
of the past year = high end). Assumption: depth/bookTicker volume rises with trade count (checked on one hour only).

**Merging the 60 s files into one file per table and hour** (grouped by symbol, arrival order kept; zstd-19, since
it runs offline). Measured in E004, reproduced by the merge tool in E006:

| table | 60 s files | merged | saving |
|---|---|---|---|
| depth | 64.9 MB/h (4.15 B/row) | 56.7 MB/h (3.63 B/row) | −13% |
| bookTicker | 51.7 MB/h (8.54 B/row) | 33.0 MB/h (5.45 B/row) | −36% |
| trades | 4.8 MB/h (14.8 B/row) | 2.5 MB/h (7.6 B/row) | −49% |
| **total** | 121.4 MB/h | 92.2 MB/h | **−24%** |

Most of the gain is the sort: one symbol's rows become neighbours, so consecutive values are close and compress well.

**43-day totals (GB; depth and trades always full):**

| bookTicker option | merged, expected | merged, high | not merged, expected | not merged, high |
|---|---|---|---|---|
| all 3 symbols, full speed | 63 | **77** | 83 | **101** |
| (a) BTCUSDT only | 50 | 58 | 62 | 72 |
| (b) all 3, one update per second | 41 | 50 | 48 | 58 |
| (c) off | 41 | 50 | 48 | 58 |

Target is a high end under 85 GB. Full bookTicker meets it only with merging; (a), (b) and (c) meet it either way.
Merging means writing the merged file, checking it holds exactly the same rows, then **removing the 60 s files**.
Owner's decision (2026-12-06): merging yes, but deletion stays OFF until the owner approves its tests (see "Merge tool").
Overheads already included: snapshots, events, raw sample (~31 MB/day). Not included: the 137 MB E003 test hour,
and about one day of not-yet-merged files (~2 GB at any time) if merging is used.

### Merge tool (`src/obi/data/merge.py`, run by hand only; built 2026-12-06, E006)
Per table-hour folder `date=D/hour=H`:
1. Only finished UTC days, never the last two: `D <= today - 3` (`keep_recent_days = 2`, cannot be set lower).
   A folder with a recorder `part-*.tmp`, or parts whose schema or units (`obi` metadata) differ, is skipped and logged.
2. Write `merged.parquet.merging`. Rows grouped by symbol (alphabetical, rows without symbol last); inside a symbol the
   recorder's arrival order is kept. No re-sort by `local_ts`: a wall-clock step could reorder depth messages.
3. Verify the file **read back from disk**: same schema, same units, same row count, same content checksum.
   Checksum: a 64-bit hash of every row (all columns, nulls included), arranged in the expected order, then SHA-256 over
   that sequence. A lost, extra, changed or reordered row changes it. (The row hash is Polars `hash_rows`, stable within
   one Polars version; both sides are always computed in the same run, so that is enough.)
4. Rename to `merged.parquet` (atomic), fsync.
5. Delete the parts **only if** `[merge] delete_originals = true` in `config/recorder.toml` (shipped: `false`; only a
   literal `true` counts; no command-line switch). If `merged.parquet` already exists from an earlier run, it is verified
   again before any delete; a mismatch deletes nothing.
On any failure only our own temporary file is removed; originals are untouched. Every step is one JSON line in
`data/logs/merge.jsonl`. A lock file stops two merges running at once.

**Reader rule** (`src/obi/data/layout.py`, used by `scripts/health.py` and later by the loader): if `merged.parquet`
exists in a folder, read only it; parts still beside it are verified duplicates. While deletion is off, merged hours
take extra disk (parts + merged ≈ 1.76x), so the tool should not be run on the real data until deletion is approved.

Tests (`tests/data/test_merge.py`, 17): normal path with deletion off and on; **failing verification** (dropped,
swapped, changed and duplicated row: the originals stay byte-identical even with deletion on); writer crash; recent days
untouched; recorder tmp; differing units; re-run re-verifies before deleting; stale merge tmp; events without symbol;
checksum sensitivity; the shipped config keeps deletion off.

```sh
uv run python -m obi.data.merge                       # real data; today's UTC date; deletion as in config (off)
uv run python -m obi.data.merge --data-dir COPY --as-of 2026-12-08   # trial run on a copy
```

### Low-disk order (checked at startup and every 60 s)
| free disk | action |
|---|---|
| ≥ 30 GB (`bookticker_stop_free_gb`) | record everything |
| < 30 GB | **stop storing bookTicker** (the stream stays connected because it shares the depth connection: dropping it would break the depth chain). Depth + trades continue. Event `bookticker_stopped`. Stays off until restart. |
| < 15 GB (`min_free_gb`, the floor) | **stop everything**, final flush, exit 0 (launchd does not restart). Event `disk_low`. At startup below 15 GB it refuses to start. |

The recorder never deletes a file. Tests: `tests/collector/test_disk_policy.py` (startup in the warning band, the order
bookTicker → floor, files intact after a low-disk stop).

### Keeping it running on the Mac
- `caffeinate -i -s` wraps the recorder: no idle sleep, and no system sleep while on AC power.
  **Keep the Mac plugged in and the lid open** (closing the lid sleeps a laptop with no external display).
- A launchd agent (`~/Library/LaunchAgents/…plist`, `KeepAlive=true`) restarts the recorder if it crashes and
  starts it after login. Turn off automatic macOS update installs for December.
- Health log every 60 s: messages/s per stream, gaps, reconnects, `local_ts - exch_ts` median, disk free.
  `scripts/health.py` prints a summary of today's counts **only**. That keeps it within rule 3.

### Tests (pytest)
1. Message parsing: a depth/aggTrade JSON fixture produces the right rows and types; price strings round-trip.
2. Gap detector: continuous `pu` gives no gap; a missing message gives one gap event; a reconnect resets state.
3. Writer: a flush creates the right partition path, `.tmp` → rename is atomic, and the schema matches.
4. Rotation: rows that cross an hour boundary land in the right partitions (UTC).
5. Reconnect: a local fake websocket server drops the connection, and we see reconnect + resnapshot + gap events.
6. Disk guard: when free space is below the threshold (faked), writing stops cleanly.

### Files (built)
`pyproject.toml`, `config/recorder.toml`, `src/obi/collector/{config,units,schema,messages,sequence,writer,recorder,__main__}.py`,
`scripts/run_recorder.sh`, `scripts/com.obi.recorder.plist`, `scripts/health.py`, `tests/collector/` (36 tests).
Merge: `src/obi/data/{layout,merge}.py`, `tests/data/test_merge.py` (17 tests). 53 tests in total.

### Running it (the owner installs it)
```sh
# 1. Install and start (RunAtLoad starts it immediately)
cp ~/Projects/obi-study/scripts/com.obi.recorder.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.obi.recorder.plist

# 2. Check it is running (state = running, a pid), and watch the log
launchctl print gui/$(id -u)/com.obi.recorder | grep -E "state|pid =|last exit code"
tail -f ~/Projects/obi-study/data/logs/recorder.log

# 3. Daily health report (counts only, allowed on any period)
cd ~/Projects/obi-study && uv run python scripts/health.py --since 2026-12-06T00:00

# 4. Stop it (SIGTERM -> final flush -> exit 0) and remove the agent
launchctl bootout gui/$(id -u)/com.obi.recorder
rm ~/Library/LaunchAgents/com.obi.recorder.plist
```
Checklist: Mac plugged in, lid open; automatic macOS update *installs* off for Dec-Jan; after a reboot the agent
starts only once you log in.

## 3. Decisions

Settled (2026-12-06):
- **Data windows:** the HF dataset has no futures files (E001), so: dev 2026-12-06 → 12-27, validation 12-28 → 01-03,
  freeze 01-04, final test 01-04 → 01-17 (2027), recording until 2027-01-17 23:59:59 UTC. No February.
- **bookTicker:** recorded in full, all three symbols.
- **Compression:** integers in precision units (E002), zstd-9, delta encoding for bookTicker/trades only.
- **Storage:** no external SSD; `data/` in the project, 15 GB floor, bookTicker stops below 30 GB.
- **Merging:** yes, per table-hour, verified; deletion of the parts OFF until the owner approves the merge tests.

Open:
- **Approve merge deletion** (flip `delete_originals` in config and in `test_shipped_config_keeps_deletion_off`).
  Without it the 43-day high end is about 101 GB, and the 30 GB step would stop bookTicker partway.
