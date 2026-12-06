from decimal import Decimal

import pytest

from obi.collector.units import NotAMultipleError, parse_exchange_info, to_units

from .conftest import exchange_info


@pytest.mark.parametrize("value,unit,expected", [
    ("43653.50", "0.1", 436535),
    ("43653.5", "0.1", 436535),        # trailing zeros don't matter
    ("0.001", "0.001", 1),
    ("1.474", "0.001", 1474),
    ("0", "0.001", 0),                 # quantity 0 = remove level
    ("0.00000000", "0.01", 0),
    ("3184.27", "0.01", 318427),
    ("0.3", "0.1", 3),                 # 0.1 + 0.2 style float traps don't exist with Decimal
    ("49.8160", "0.0001", 498160),     # real SOLUSDT resting order that is off the 0.01 tick grid (E002)
])
def test_to_units_exact(value, unit, expected):
    assert to_units(value, Decimal(unit)) == expected


def test_to_units_refuses_to_round():
    with pytest.raises(NotAMultipleError):
        to_units("43653.55", Decimal("0.1"))


def test_parse_exchange_info_units_and_sizes():
    inst = parse_exchange_info(exchange_info(("BTCUSDT", "SOLUSDT")), ("BTCUSDT", "SOLUSDT"))
    assert inst["BTCUSDT"].price_unit == Decimal("0.01") and inst["BTCUSDT"].tick_size == Decimal("0.1")
    sol = inst["SOLUSDT"]
    assert format(sol.price_unit, "f") == "0.0001"            # from pricePrecision 4
    assert format(sol.tick_size, "f") == "0.01"               # "0.0100" normalized
    assert format(sol.qty_unit, "f") == "0.01"


def test_off_tick_snapshot_level_is_stored_exactly():
    sol = parse_exchange_info(exchange_info(("SOLUSDT",)), ("SOLUSDT",))["SOLUSDT"]
    assert to_units("49.8160", sol.price_unit) == 498160       # with tick units this raised NotAMultipleError


def test_parse_exchange_info_missing_symbol():
    with pytest.raises(ValueError, match="ETHUSDT"):
        parse_exchange_info(exchange_info(("BTCUSDT",)), ("BTCUSDT", "ETHUSDT"))
