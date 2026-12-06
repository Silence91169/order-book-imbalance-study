from obi.collector.messages import bookticker_row, depth_rows, snapshot_rows, trade_row
from obi.collector.schema import ASK, BID, BOOKTICKER, DEPTH, SNAPSHOTS, TRADES

from .conftest import depth_msg


def test_depth_rows_one_row_per_level(btc):
    d = depth_msg(157, 160, 149, bids=(("43653.50", "1.474"), ("43653.40", "0.004")), asks=(("43653.60", "0"),))
    rows = depth_rows(d, local_ts=123, conn_id=7, inst=btc)
    assert len(rows) == 3
    assert all(len(r) == len(DEPTH.schema) for r in rows)
    assert rows[0] == (123, d["E"], d["T"], "BTCUSDT", 157, 160, 149, BID, 4365350, 1474, 7)  # price unit 0.01
    assert rows[2][7:10] == (ASK, 4365360, 0)   # qty 0 kept: it means "remove this level"


def test_bookticker_row(btc):
    d = {"e": "bookTicker", "u": 400900217, "E": 1568014460893, "T": 1568014460891, "s": "BTCUSDT",
         "b": "25.3", "B": "31.210", "a": "25.4", "A": "40.660"}
    r = bookticker_row(d, 5, 1, btc)
    assert len(r) == len(BOOKTICKER.schema)
    assert r == (5, 1568014460893, 1568014460891, "BTCUSDT", 400900217, 2530, 31210, 2540, 40660, 1)


def test_trade_row_with_and_without_nq(btc):
    d = {"e": "aggTrade", "E": 123456789, "s": "BTCUSDT", "a": 5933014, "p": "0.1", "q": "123.000",
         "nq": "100.000", "f": 100, "l": 105, "T": 123456785, "m": True}
    r = trade_row(d, 9, 2, btc)
    assert len(r) == len(TRADES.schema)
    assert r == (9, 123456789, 123456785, "BTCUSDT", 5933014, 100, 105, 10, 123000, 100000, True, 2)
    del d["nq"]
    assert trade_row(d, 9, 2, btc)[9] is None


def test_snapshot_rows(btc):
    snap = {"lastUpdateId": 1027024, "E": 1589436922972, "T": 1589436922959,
            "bids": [["4.00000000", "431.000"]], "asks": [["4.1", "12.000"]]}
    rows = snapshot_rows(snap, "BTCUSDT", request_ts=1, local_ts=2, reason="connect", inst=btc)
    assert len(rows) == 2 and all(len(r) == len(SNAPSHOTS.schema) for r in rows)
    assert rows[0] == (2, 1, 1589436922972, 1589436922959, "BTCUSDT", 1027024, BID, 400, 431000, "connect")
    assert rows[1][6:9] == (ASK, 410, 12000)
