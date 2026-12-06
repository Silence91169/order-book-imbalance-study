"""Shared fixtures: realistic payloads with the field names from the Binance USD-M docs."""
from decimal import Decimal

import pytest

from obi.collector.units import Instrument

# price_unit, qty_unit (from pricePrecision 2 / quantityPrecision 3), tick_size, lot_size
BTC = Instrument("BTCUSDT", Decimal("0.01"), Decimal("0.001"), Decimal("0.1"), Decimal("0.001"))


@pytest.fixture
def btc():
    return BTC


def depth_msg(U, u, pu, bids=(("43653.50", "1.474"),), asks=(("43653.60", "0"),), E=1796508027062, s="BTCUSDT"):
    return {"e": "depthUpdate", "E": E, "T": E - 4, "s": s, "U": U, "u": u, "pu": pu,
            "b": [list(x) for x in bids], "a": [list(x) for x in asks]}


def exchange_info(symbols=("BTCUSDT",)):
    # (tickSize, stepSize, pricePrecision, quantityPrecision) as seen live on 2026-12-05
    sizes = {"BTCUSDT": ("0.10", "0.001", 2, 3), "ETHUSDT": ("0.01", "0.001", 2, 3), "SOLUSDT": ("0.0100", "0.01", 4, 2)}
    return {"symbols": [
        {"symbol": s, "pricePrecision": sizes[s][2], "quantityPrecision": sizes[s][3], "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": sizes[s][0]},
            {"filterType": "LOT_SIZE", "stepSize": sizes[s][1]},
        ]} for s in symbols]}
