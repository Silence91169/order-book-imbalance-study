"""Turn Binance JSON payloads into row tuples, in the column order of schema.py.

Field names are from the Binance USD-M docs (Diff Book Depth, Individual Symbol Book Ticker,
Aggregate Trade streams, and GET /fapi/v1/depth).
"""
from __future__ import annotations

from .schema import ASK, BID
from .units import Instrument, to_units


def depth_rows(d: dict, local_ts: int, conn_id: int, inst: Instrument) -> list[tuple]:
    """One depthUpdate message -> one row per changed price level."""
    head = (local_ts, d["E"], d["T"], d["s"], d["U"], d["u"], d["pu"])
    rows = []
    for side, key in ((BID, "b"), (ASK, "a")):
        for price, qty in d[key]:
            rows.append(head + (side, to_units(price, inst.price_unit), to_units(qty, inst.qty_unit), conn_id))
    return rows


def bookticker_row(d: dict, local_ts: int, conn_id: int, inst: Instrument) -> tuple:
    return (
        local_ts, d["E"], d["T"], d["s"], d["u"],
        to_units(d["b"], inst.price_unit), to_units(d["B"], inst.qty_unit),
        to_units(d["a"], inst.price_unit), to_units(d["A"], inst.qty_unit),
        conn_id,
    )


def trade_row(d: dict, local_ts: int, conn_id: int, inst: Instrument) -> tuple:
    nq = d.get("nq")  # added by Binance on 2025-12-31; keep nullable in case it is ever absent
    return (
        local_ts, d["E"], d["T"], d["s"], d["a"], d["f"], d["l"],
        to_units(d["p"], inst.price_unit), to_units(d["q"], inst.qty_unit),
        None if nq is None else to_units(nq, inst.qty_unit),
        bool(d["m"]), conn_id,
    )


def snapshot_rows(snap: dict, symbol: str, request_ts: int, local_ts: int, reason: str,
                  inst: Instrument) -> list[tuple]:
    """GET /fapi/v1/depth response -> one row per level."""
    head = (local_ts, request_ts, snap["E"], snap["T"], symbol, snap["lastUpdateId"])
    rows = []
    for side, key in ((BID, "bids"), (ASK, "asks")):
        for price, qty in snap[key]:
            rows.append(head + (side, to_units(price, inst.price_unit), to_units(qty, inst.qty_unit), reason))
    return rows
