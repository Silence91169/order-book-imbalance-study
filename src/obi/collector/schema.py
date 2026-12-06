"""Parquet table schemas. Every row has two clocks:

- local_ts (ns): when *our* machine received the message. Needed for "what was known at time t" (no look-ahead)
  and for feed latency (local_ts - exch_ts) in hftbacktest.
- exch_ts (ms): Binance event time `E`. trans_ts (ms): Binance transaction time `T`.

Prices/quantities (*_int columns) are integers in units of 10^-pricePrecision / 10^-quantityPrecision.
Each file's metadata (key "obi") holds price_unit, qty_unit, tick_size and lot_size per symbol.
"""
from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

SCHEMA_VERSION = "2"  # 2: integers in precision units, not ticks (E002)
BID, ASK = 0, 1


@dataclass(frozen=True)
class TableSpec:
    name: str
    schema: pa.Schema
    time_col: str        # column used to choose the date=/hour= partition
    time_col_unit: int   # nanoseconds per unit of time_col (ms -> 1_000_000, ns -> 1)
    delta_encode: bool   # DELTA_BINARY_PACKED on int64 columns (helps bookTicker/trades, hurts depth: E001)


DEPTH = TableSpec(
    "depth",
    pa.schema([
        ("local_ts", pa.int64()),
        ("exch_ts", pa.int64()),               # E
        ("trans_ts", pa.int64()),              # T
        ("symbol", pa.string()),
        ("first_update_id", pa.int64()),       # U
        ("final_update_id", pa.int64()),       # u
        ("prev_final_update_id", pa.int64()),  # pu
        ("side", pa.int8()),                   # 0 = bid, 1 = ask
        ("price_int", pa.int64()),
        ("qty_int", pa.int64()),              # absolute new quantity; 0 = remove level
        ("conn_id", pa.int32()),
    ]),
    "exch_ts", 1_000_000, False,
)

BOOKTICKER = TableSpec(
    "bookticker",
    pa.schema([
        ("local_ts", pa.int64()),
        ("exch_ts", pa.int64()),
        ("trans_ts", pa.int64()),
        ("symbol", pa.string()),
        ("update_id", pa.int64()),             # u (same ID space as depth)
        ("bid_price_int", pa.int64()),
        ("bid_qty_int", pa.int64()),
        ("ask_price_int", pa.int64()),
        ("ask_qty_int", pa.int64()),
        ("conn_id", pa.int32()),
    ]),
    "exch_ts", 1_000_000, True,
)

TRADES = TableSpec(
    "trades",
    pa.schema([
        ("local_ts", pa.int64()),
        ("exch_ts", pa.int64()),
        ("trans_ts", pa.int64()),              # T: trade time
        ("symbol", pa.string()),
        ("agg_id", pa.int64()),                # a
        ("first_trade_id", pa.int64()),        # f
        ("last_trade_id", pa.int64()),         # l
        ("price_int", pa.int64()),
        ("qty_int", pa.int64()),              # q: all trades
        ("nq_int", pa.int64()),               # nq: excluding RPI trades (nullable)
        ("buyer_is_maker", pa.bool_()),        # m: True -> the seller was the aggressor
        ("conn_id", pa.int32()),
    ]),
    "exch_ts", 1_000_000, True,
)

SNAPSHOTS = TableSpec(
    "snapshots",
    pa.schema([
        ("local_ts", pa.int64()),              # when the REST response arrived
        ("request_ts", pa.int64()),            # when we sent the request (ns)
        ("exch_ts", pa.int64()),               # E
        ("trans_ts", pa.int64()),              # T
        ("symbol", pa.string()),
        ("last_update_id", pa.int64()),
        ("side", pa.int8()),
        ("price_int", pa.int64()),
        ("qty_int", pa.int64()),
        ("reason", pa.string()),               # connect / gap / periodic
    ]),
    "exch_ts", 1_000_000, False,
)

EVENTS = TableSpec(
    "events",
    pa.schema([
        ("local_ts", pa.int64()),
        ("kind", pa.string()),                 # start, stop, connect, disconnect, gap, trade_id_jump, snapshot, ...
        ("symbol", pa.string()),               # nullable
        ("detail", pa.string()),               # JSON
    ]),
    "local_ts", 1, False,
)

TABLES: dict[str, TableSpec] = {t.name: t for t in (DEPTH, BOOKTICKER, TRADES, SNAPSHOTS, EVENTS)}
