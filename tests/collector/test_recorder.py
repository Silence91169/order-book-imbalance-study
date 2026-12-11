"""End-to-end tests of the recorder against a local fake Binance (websocket server + fake REST)."""
import asyncio
import json
import time
from pathlib import Path

import pyarrow.dataset as ds
from websockets.asyncio.server import serve

from obi.collector.config import load_config
from obi.collector.recorder import GB, Recorder

from .conftest import depth_msg, exchange_info

CONFIG = Path(__file__).parents[2] / "config" / "recorder.toml"


def make_cfg(tmp_path, port, **extra):
    return load_config(
        CONFIG, data_dir=tmp_path, symbols=("BTCUSDT",),
        public_ws=f"ws://127.0.0.1:{port}/public/stream", market_ws=f"ws://127.0.0.1:{port}/market/stream",
        rest="http://fake", flush_seconds=0.3, health_seconds=0.3, snapshot_min_spacing_seconds=0,
        reconnect_base_delay_seconds=0.05, raw_sample_minutes=1, **extra,
    )


class FakeRest:
    def __init__(self):
        self.calls = []

    def __call__(self, url):
        self.calls.append(url)
        if "exchangeInfo" in url:
            return exchange_info(("BTCUSDT",))
        if "/fapi/v1/time" in url:
            return {"serverTime": int(time.time() * 1000)}
        if "/fapi/v1/depth" in url:
            return {"lastUpdateId": 158, "E": 1, "T": 1, "bids": [["100.0", "1.000"]], "asks": [["100.1", "2.000"]]}
        raise AssertionError(url)


def wrap(stream, data):
    return json.dumps({"stream": stream, "data": data})


def read(tmp_path, table):
    path = tmp_path / "raw" / "binance_usdm" / table
    return ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pylist() if path.exists() else []


def test_reconnect_gap_and_snapshots(tmp_path):
    public_connections = 0

    async def handler(ws):
        nonlocal public_connections
        if ws.request.path.startswith("/public"):
            public_connections += 1
            s = "btcusdt@depth@100ms"
            if public_connections == 1:
                await ws.send(wrap(s, depth_msg(157, 160, 149)))
                await asyncio.sleep(0.3)                                  # let the connect snapshot finish
                await ws.send(wrap(s, depth_msg(161, 170, 160)))          # OK
                await ws.send(wrap(s, depth_msg(181, 190, 175)))          # gap: 171-175 missing
                await asyncio.sleep(0.3)
                return                                                    # server drops the connection
            await ws.send(wrap(s, depth_msg(300, 310, 290)))              # after reconnect: fresh chain
            await ws.send(wrap(s, depth_msg(311, 320, 310)))
        else:
            await ws.send(wrap("btcusdt@aggTrade", {"e": "aggTrade", "E": 2, "s": "BTCUSDT", "a": 1, "p": "100.0",
                                                    "q": "0.005", "nq": "0.005", "f": 10, "l": 11, "T": 2, "m": False}))
        await ws.wait_closed()

    async def main():
        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rec = Recorder(make_cfg(tmp_path, port), fetch_json=FakeRest(), free_bytes=lambda: 500 * GB)
            return await rec.run(duration_s=2.5), rec

    reason, rec = asyncio.run(main())
    assert reason == "duration"

    events = read(tmp_path, "events")
    kinds = [e["kind"] for e in events]
    details = [(e["kind"], json.loads(e["detail"])) for e in events]
    assert kinds.count("connect") >= 3                     # public twice + market once
    assert kinds.count("disconnect") >= 1
    gaps = [d["reason"] for k, d in details if k == "gap"]
    assert sorted(gaps) == ["pu_mismatch", "reconnect"]
    snap_reasons = sorted(d["reason"] for k, d in details if k == "snapshot")
    assert snap_reasons == ["connect", "connect", "gap"]   # first connect, gap, after reconnect
    assert kinds[-1] == "stop"

    depth = read(tmp_path, "depth")
    assert len(depth) == 5 * 2                             # 5 messages x (1 bid + 1 ask)
    assert len({r["conn_id"] for r in depth}) == 2              # rows tagged with two different connections
    assert len(read(tmp_path, "snapshots")) == 3 * 2
    trades = read(tmp_path, "trades")
    assert len(trades) >= 1 and trades[0]["qty_int"] == 5
    assert list((tmp_path / "raw" / "binance_usdm" / "raw_sample").rglob("public-*.jsonl.gz"))
    assert rec.totals["depth_gaps_pu"] == 1 and rec.totals["depth_gaps_reconnect"] == 1


def test_refuses_to_start_when_disk_low(tmp_path):
    rest = FakeRest()
    rec = Recorder(make_cfg(tmp_path, 1), fetch_json=rest, free_bytes=lambda: 10 * GB)
    assert asyncio.run(rec.run(duration_s=5)) == "disk_low"
    assert rest.calls == []                                # never even contacted the exchange
    assert [e["kind"] for e in read(tmp_path, "events")] == ["disk_low"]


def test_stops_when_disk_runs_low_during_run(tmp_path):
    free = iter([500 * GB] + [10 * GB] * 100)              # fine at start, low at the first health check
    rec = Recorder(make_cfg(tmp_path, 1), fetch_json=FakeRest(), free_bytes=lambda: next(free))
    t0 = time.time()
    assert asyncio.run(rec.run(duration_s=30)) == "disk_low"
    assert time.time() - t0 < 5
    assert "disk_low" in [e["kind"] for e in read(tmp_path, "events")]


def test_required_background_task_failure_stops_the_recorder(tmp_path):
    rec = Recorder(
        make_cfg(tmp_path, 1),
        fetch_json=FakeRest(),
        free_bytes=lambda: 500 * GB,
    )

    async def broken_health_check():
        raise RuntimeError("simulated health failure")

    rec.health = broken_health_check
    started = time.monotonic()
    reason = asyncio.run(rec.run(duration_s=30))

    assert reason == "task_failed:health"
    assert time.monotonic() - started < 5
    failures = [e for e in read(tmp_path, "events") if e["kind"] == "task_failed"]
    assert len(failures) == 1
    detail = json.loads(failures[0]["detail"])
    assert detail["task"] == "health"
    assert "simulated health failure" in detail["error"]
