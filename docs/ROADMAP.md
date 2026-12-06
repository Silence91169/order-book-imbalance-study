# Roadmap: folder structure and task list

## Folder structure (proposed)

```
obi-study/
├── CLAUDE.md                 # rules and working style
├── pyproject.toml            # uv-managed deps, pytest config
├── config/
│   └── recorder.toml         # symbols, streams, flush interval, data dir
├── src/obi/
│   ├── collector/            # Task 1: websocket client, snapshots, gap check, Parquet writer
│   ├── book/                 # Task 3: order book + replay + gap handling
│   ├── data/                 # loaders; the period guard (dev / validation / test)
│   ├── features/             # imbalance definitions, other features
│   ├── labels/               # future mid-price moves at several horizons
│   ├── models/               # baseline, logistic, LightGBM, walk-forward CV
│   ├── backtest/             # conversion to hftbacktest format, strategies, PnL decomposition
│   └── report/               # figures and tables
├── scripts/                  # run_recorder.sh, launchd plist, health check
├── tests/                    # pytest; mirrors src/obi/
├── notebooks/                # exploration, development data only
├── experiments/
│   ├── LOG.md                # every experiment, including failures
│   └── E###_name/            # code/config/output for each experiment
├── docs/                     # plans, decisions, freeze document
├── reports/                  # final report + figures
└── data/                     # never in version control
    ├── raw/binance_usdm/     # recorder output (Hive-style partitions)
    ├── interim/              # rebuilt books, features
    └── logs/                 # recorder logs
```

Design choices:
- `src/` layout keeps imports honest: tests run against the installed package, not loose files.
- `src/obi/data/` has one loader that knows the periods in CLAUDE.md rule 3. Dates >= 2026-12-28 need
  `OBI_ALLOW_VALIDATION=1`. Dates >= 2027-01-04 need `OBI_FINAL_TEST=1` **and** an existing `docs/FREEZE.md`.
  Rule 3 is then enforced by code, not by memory.

## Task list

| # | Task | Output |
|---|------|--------|
| 0 | Project setup: uv, pyproject, pytest, certifi fix | Empty package, passing test run |
| 1 | **Recorder** (depth diffs, trades, snapshots, gaps, Parquet, keep-awake) | Running 24/7, health log |
| 2 | Data loader + period guard (dev / validation / test), daily file compaction | `data/` module + tests |
| 3 | Book builder: replay snapshot + diffs, detect gaps, check against snapshots | `book/` + tests, gap report |
| 4 | Data-quality report on development data | Coverage, gaps, latency (local_ts - exch_ts) |
| 5 | Signal study: L1 and multi-level OBI, horizons, information coefficient (IC), decay | Plots + experiment log entries |
| 6 | Labels and cost-aware targets (does a move cover the spread and fees?) | `labels/` + tests |
| 7 | Models: OBI threshold baseline vs logistic vs LightGBM, walk-forward splits | Comparison table |
| 8 | hftbacktest conversion + sanity backtest (check the rebuilt book matches) | `.npz` files, validation |
| 9 | Strategies: taker (cross the spread) vs maker (post with a queue model); latency sweeps | PnL split into spread / adverse move / fees |
| 10 | Break-even fee per symbol and sensitivity to latency/queue model | Tables |
| 11 | **Freeze** on 2027-01-04: write `docs/FREEZE.md` (all settings + code hash). Final test (Jan 4-17) runs **once**, on 2027-01-18 | Final numbers |
| 12 | Report: results, break-even fees, limitations | `reports/` |
| P2 | Phase 2: C++ order book + pybind11, benchmarked against the Python book | Later |

## Calendar (fixed by the data windows in CLAUDE.md rule 3)

| Dates | Recording | Work |
|---|---|---|
| Dec 6-7 | **start ASAP**: every hour of delay shrinks the dev set | Tasks 0-1 |
| Dec 8-14 | dev | Tasks 2-4 on the dev days recorded so far |
| Dec 15-21 | dev | Tasks 5-6 |
| Dec 22-27 | dev (last day Dec 27) | Tasks 7-8 |
| Dec 28-Jan 3 | validation | Tasks 9-10, developed on dev data only |
| Jan 4 | test starts | Run the chosen settings on validation **once**, then write FREEZE.md |
| Jan 4-17 | test | Don't touch test data. Draft the report, or start Phase 2 (C++ book, which never reads test data) |
| Jan 18 | stop recorder | Task 11: final test, run once. Task 12: finish the report |

Risks: it is tight (tasks 2-10 in about 4 weeks), and Christmas/New Year is a thin-liquidity period, so dev,
validation and test may be in different market conditions. The report must state this as a limitation.
