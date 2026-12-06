"""Exact conversion of Binance decimal strings to integers.

Why integers: the order book uses price as a dictionary key. Floats can't represent most decimals exactly
(0.1 + 0.2 != 0.3), so two equal prices could fail to match.

Which unit: 10^-pricePrecision (and 10^-quantityPrecision) from exchangeInfo, i.e. the number of decimals Binance
prints. NOT the tick size: the smoke test (E002) found a resting SOLUSDT order at 49.8160 while tickSize is 0.01
(an old order from before a tick change). Every printed value fits the precision unit exactly; not every value
fits the tick. Example: BTCUSDT pricePrecision 2 -> "43653.50" is stored as 4365350.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


class NotAMultipleError(ValueError):
    """A value has more decimals than its unit allows. Should never happen, so we never round it away."""


@dataclass(frozen=True)
class Instrument:
    symbol: str
    price_unit: Decimal  # 10^-pricePrecision: the unit stored prices are counted in
    qty_unit: Decimal    # 10^-quantityPrecision: the unit stored quantities are counted in
    tick_size: Decimal   # PRICE_FILTER.tickSize (minimum price step for *new* orders), kept for later tasks
    lot_size: Decimal    # LOT_SIZE.stepSize, kept for later tasks


def to_units(value: str, unit: Decimal) -> int:
    """'43653.50' with unit Decimal('0.01') -> 4365350. Raises NotAMultipleError if not exact."""
    q = Decimal(value) / unit
    i = int(q)
    if q != i:
        raise NotAMultipleError(f"{value} is not a multiple of {unit}")
    return i


def parse_exchange_info(info: dict, symbols: tuple[str, ...]) -> dict[str, Instrument]:
    """Extract units and tick/lot sizes for our symbols from GET /fapi/v1/exchangeInfo."""
    out: dict[str, Instrument] = {}
    for s in info["symbols"]:
        if s["symbol"] in symbols:
            filters = {f["filterType"]: f for f in s["filters"]}
            inst = Instrument(
                symbol=s["symbol"],
                price_unit=Decimal(1).scaleb(-int(s["pricePrecision"])),
                qty_unit=Decimal(1).scaleb(-int(s["quantityPrecision"])),
                tick_size=Decimal(filters["PRICE_FILTER"]["tickSize"]).normalize(),
                lot_size=Decimal(filters["LOT_SIZE"]["stepSize"]).normalize(),
            )
            # Sanity: the tick must be a whole number of price units (else our unit is too coarse).
            to_units(format(inst.tick_size, "f"), inst.price_unit)
            to_units(format(inst.lot_size, "f"), inst.qty_unit)
            out[s["symbol"]] = inst
    missing = set(symbols) - set(out)
    if missing:
        raise ValueError(f"exchangeInfo has no entry for {sorted(missing)}")
    return out
