# CLAUDE.md: Does order-book imbalance survive trading costs?

## Who this is for
The owner is a second-year CS student preparing for Summer 2027 quant internship interviews.
They must be able to understand and defend every line of code and every design choice.
Clear, simple explanations matter more than clever code.

## Goal
Test whether order-book imbalance (OBI) on Binance USD-M futures (BTCUSDT, ETHUSDT, SOLUSDT)
can be traded profitably after fees, latency and queue position.
This is a simulation only: no live trading, no API keys, no real money, no authenticated endpoints.

## Pipeline (v1)
1. Collector: record live order book updates and trades to Parquet.
2. Book builder: rebuild the order book and detect missing updates.
3. Signal study: how well imbalance predicts the next price move, and how fast it fades.
4. Models: imbalance baseline vs logistic regression vs LightGBM.
5. Backtester: hftbacktest, with profit split into spread, adverse price moves and fees.
6. Report: results, break-even fee per symbol, limitations.

Phase 2 (later): C++ order book exposed to Python with pybind11.

## Stack
Python, websockets, Polars/NumPy, Parquet, pytest, scikit-learn, LightGBM, hftbacktest, matplotlib.
Data: our own recording of Binance USD-M futures (depth@100ms diffs, bookTicker, aggTrade, REST snapshots).
Hugging Face `Goooddy/crypto-lob-stream` was checked (experiment E001). It has no futures files, only
Binance spot for Jun-Aug 2026, so it is **not used in v1**.

## Out of scope for v1
Web dashboard, a custom backtesting engine, deep learning, NSE data.

## Research rules (non-negotiable)
1. **No look-ahead.** A prediction uses only data available at that moment
   (use the local receive timestamp, not only the exchange timestamp, to decide what was "available").
2. **Time-ordered splits.** Train/test splits follow time order, never random shuffling.
3. **Untouched final test.** Periods are in UTC, inclusive, split by **exchange timestamp**:
   | Period | Dates | Use |
   |---|---|---|
   | Development | 2026-12-06 → 2026-12-27 | Explore, build features, fit models |
   | Validation | 2026-12-28 → 2027-01-03 | Choose settings and models. No refitting on it by trial and error |
   | Freeze | 2027-01-04 | Write `docs/FREEZE.md` (all settings + code hash) **before** any test data is read |
   | Final test | 2027-01-04 → 2027-01-17 | Run once, after the freeze. Report whatever comes out |
   - Recording runs until 2027-01-17 23:59:59 UTC. Do not use February 2027 or any data after the test window.
   - Before their window opens (validation) or before the freeze (test), the only allowed checks are
     recorder health checks (message counts, gaps, disk use, reconnects). No prices, returns, imbalance or model output.
   - The data loader enforces this: validation dates need an explicit flag; test dates also need `docs/FREEZE.md` to exist.
   - Why the original Sep-Nov plan changed: no Sep-Nov futures L2 data was available (E001).
4. **Costs always included.** Every profit figure includes fees and latency.
5. **Log every experiment**, including failures, in `experiments/LOG.md`.
6. **Never run any git command.** The owner handles version control.

## How to work with the owner
- Work on one task at a time, then stop for the owner's review.
- Before writing code, explain the concept and the design choice in simple words.
- Write tests for core logic (pytest).
- Check the official docs for APIs and data formats; don't guess. Cite the doc page used.
- Never write code for a task until the owner has approved its plan.

## Website rules (task for later, do not build now)
A project website is not part of v1 (see "Out of scope"). These rules apply when it is built.

Never use:
- corporate gradients
- cheap-looking buttons
- fake reviews, fake metrics, fake customer counters
- vague hero text
- emoji icons
- over-the-top scroll animations, cursor animation
- AI-generated photos
- AI-sounding copy

All numbers on the site must come from our own logged experiments (`experiments/LOG.md`). No em dashes.

**Launch gate.** Nothing is called ready until all of these are done and the owner has checked them:
- [ ] custom domain connected
- [ ] favicon added
- [ ] "Made with AI" tag removed
- [ ] privacy policy page
- [ ] terms and conditions page

Before calling any site task finished:
1. Open the built site and check every page and every link.
2. List each launch-gate item with how it was verified.
3. Privacy and terms are written in plain words for a research page, and the owner is told they are
   **drafts to read before publishing**.

## Environment notes
- macOS, python.org Python 3.13, `uv` for environments.
- python.org Python ships without trusted certificates, so the default TLS fails with
  "self-signed certificate in certificate chain". Always pass `ssl.create_default_context(cafile=certifi.where())`
  (or run "Install Certificates.command" once).
- Binance USD-M websocket routes (since the 2026 change notice): depth and bookTicker are on
  `wss://fstream.binance.com/public/...`, aggTrade is on `wss://fstream.binance.com/market/...`.
- Prices and quantities are stored as exact integers in units of 10^-pricePrecision / 10^-quantityPrecision
  (not ticks: resting orders can sit off the current tick grid, see E002). Units and tick/lot sizes are saved in
  each Parquet file's metadata under key "obi".

## Key docs
- Binance USD-M websocket streams: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams
- Local order book how-to: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly
- hftbacktest data format: https://hftbacktest.readthedocs.io/en/latest/data.html
- websockets client: https://websockets.readthedocs.io/en/stable/reference/asyncio/client.html
