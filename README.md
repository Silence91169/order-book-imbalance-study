# Does order-book imbalance survive trading costs?

[![tests](https://github.com/Silence91169/order-book-imbalance-study/actions/workflows/tests.yml/badge.svg)](https://github.com/Silence91169/order-book-imbalance-study/actions/workflows/tests.yml)

Can order-book imbalance on Binance USD-M futures (BTCUSDT, ETHUSDT, SOLUSDT) be traded profitably once fees,
latency and queue position are included?

## Result

Pending. The final test covers 2027-01-04 to 2027-01-17 (UTC) and runs once, after the settings are frozen on
2027-01-04. No result is reported before then.

## Why it exists

Order-book imbalance (more resting size on the bid than on the ask, or the reverse) is a well-known short-term
signal. A signal that predicts the next price move can still lose money after the spread, exchange fees, the delay
between seeing the book and reaching the exchange, and waiting in the queue for a limit order to fill. This project
measures how much of the signal is left after those costs, on data recorded for this study.

It is also a learning project: every part is written to be explained and defended line by line.

## How it works

1. **Recorder** (built): records the live order book updates, best bid/ask and trades to Parquet, with REST
   snapshots to rebuild the full book.
2. **Book builder**: replays snapshot plus updates and detects missing updates.
3. **Signal study**: how well imbalance predicts the next price move, and how fast that fades.
4. **Models**: imbalance threshold baseline, logistic regression, LightGBM.
5. **Backtest**: hftbacktest, with profit split into spread, adverse price moves and fees.
6. **Report**: results, break-even fee per coin, limitations.

Recorder details (see `docs/PLAN_task1_recorder.md`):

- Every update is checked against the previous one with Binance's sequence numbers (`pu` must equal the previous
  `u`). A break, or a reconnect, triggers a fresh snapshot. Background: `docs/concepts/orderbook_sync.md`.
- Each row has two clocks: the exchange event time and the local receive time. The local time decides what a
  model was allowed to know at any moment.
- Prices and quantities are stored as exact integers (units of 10^-pricePrecision and 10^-quantityPrecision),
  never as floats.
- The local clock is compared with Binance's every 10 minutes, using the fastest of 5 requests.
- Disk safety: below 30 GB free it stops saving bookTicker; below 15 GB it stops. It never deletes data.

## Data

Recorded by this project from Binance USD-M public streams. No API keys, no authenticated endpoints.

| Stream | Content |
|---|---|
| `depth@100ms` | order book updates, every 100 ms |
| `bookTicker` | best bid and ask, every change |
| `aggTrade` | trades |
| REST `/fapi/v1/depth` (1000 levels) | snapshot on connect, after any gap, and every 15 minutes |

Periods (UTC, inclusive, by exchange timestamp):

| Period | Dates |
|---|---|
| Development | 2026-12-06 to 2026-12-27 |
| Validation | 2026-12-28 to 2027-01-03 |
| Freeze | 2027-01-04 |
| Final test | 2027-01-04 to 2027-01-17 |

From the first 1-hour test recording (2026-12-05, `experiments/LOG.md`, E003): 0 sequence gaps, 0 reconnects,
12 of 12 snapshots OK, median receive delay after the exchange timestamp 69.5 ms for order book updates, 121.8 MB
of Parquet per hour before merging and 92.5 MB after (E006).

The recorded data is not in this repository (it is tens of GB). A public Hugging Face dataset was checked first and
had no futures data (E001).

## Research rules

1. No look-ahead: a prediction uses only data available at that moment, judged by local receive time.
2. Time-ordered splits, never shuffled.
3. The final test is untouched until the freeze and runs once. Before then only recorder health checks (counts,
   gaps, disk use, reconnects) may read validation or test data. The data loader (next task) will enforce this.
4. Every profit figure includes fees and latency.
5. Every experiment is logged in `experiments/LOG.md`, including failures.

## Run it yourself

Requires macOS or Linux, Python 3.13 and [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run pytest                                   # tests

# record for one hour into data/
uv run python -m obi.collector --config config/recorder.toml --duration-seconds 3600

# health report: counts, gaps, reconnects, disk use
uv run python scripts/health.py
```

All settings are in `config/recorder.toml`. To run the recorder for weeks on a Mac, see "Running it" in
`docs/PLAN_task1_recorder.md` (`scripts/com.obi.recorder.plist` holds absolute paths: edit them for your machine).

## Results

Filled in after the final test. Break-even fee is the round-trip fee at which the strategy's net profit is zero.

| Coin | Break-even fee (taker) | Break-even fee (maker) | Notes |
|---|---|---|---|
| BTCUSDT | | | |
| ETHUSDT | | | |
| SOLUSDT | | | |

## Limitations

- One exchange, three coins, 43 days of recording (2026-12-06 to 2027-01-17).
- The whole sample falls over Christmas and New Year, when trading is often thinner, so development, validation
  and test may see different market conditions.
- Latency is measured from one home connection. REST round trips ranged from 225 to 1,877 ms in E003; a
  colocated trader would see far less.
- Queue position for limit orders is modelled, not observed.
- The development window opened at 2026-12-06 00:00 UTC, before the long-running recorder was installed, so
  its first hours are missing.
- Some trade IDs are skipped in the trade stream (36 single-ID skips in the 1-hour test, E003). Cause not yet
  confirmed.

## Roadmap

| Task | Status |
|---|---|
| Recorder | built, tested |
| Merge of hourly files (verified) | built, tested; deletion of originals off pending review |
| Data loader with period guard | next |
| Book builder and data-quality report | planned |
| Signal study | planned |
| Labels and models | planned |
| Backtest and break-even fees | planned |
| Freeze, final test, report | 2027-01-04 and 2027-01-18 |
| Phase 2: C++ order book with pybind11 | later |

Full list: `docs/ROADMAP.md`.

## Disclaimer

Research and education only. This is not financial advice and not a trading system. It places no orders and uses
no real money. Results on past data do not predict future results.

## License

MIT, see `LICENSE`.
