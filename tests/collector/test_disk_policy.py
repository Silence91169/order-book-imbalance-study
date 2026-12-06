"""Low-disk order: bookTicker stops first (warning level), depth + trades only at the 15 GB floor."""
import asyncio
import json

from websockets.asyncio.server import serve

from obi.collector.recorder import GB, Recorder

from .conftest import depth_msg
from .test_recorder import FakeRest, make_cfg, read, wrap


def book_ticker(i):
    return {"e": "bookTicker", "u": 1000 + i, "E": 1796508027062 + i, "T": 1796508027060 + i, "s": "BTCUSDT",
            "b": "43653.50", "B": "1.474", "a": "43653.60", "A": "0.022"}


async def streaming_handler(ws):
    """Fake /public: a continuous depth chain plus bookTicker, every 20 ms, until the client leaves."""
    if ws.request.path.startswith("/public"):
        u = 100
        for i in range(10_000):
            await ws.send(wrap("btcusdt@depth@100ms", depth_msg(u + 1, u + 10, u, E=1796508027062 + i)))
            await ws.send(wrap("btcusdt@bookTicker", book_ticker(i)))
            u += 10
            await asyncio.sleep(0.02)
    await ws.wait_closed()


def run(tmp_path, free_bytes, duration):
    async def main():
        async with serve(streaming_handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rec = Recorder(make_cfg(tmp_path, port), fetch_json=FakeRest(), free_bytes=free_bytes)
            return await rec.run(duration_s=duration), rec
    return asyncio.run(main())


def test_warning_level_at_startup_skips_bookticker_only(tmp_path):
    reason, rec = run(tmp_path, lambda: 20 * GB, duration=1.5)       # between floor (15) and warning (30)
    assert reason == "duration"
    kinds = [e["kind"] for e in read(tmp_path, "events")]
    assert "bookticker_stopped" in kinds and "disk_low" not in kinds
    assert read(tmp_path, "bookticker") == []                       # nothing stored
    assert len(read(tmp_path, "depth")) > 0                         # depth kept going
    assert rec.totals["bookticker_skipped"] > 0


def test_order_bookticker_first_then_everything_at_floor(tmp_path):
    calls = {"n": 0}

    def free():                    # startup: plenty; then the warning band for a while; then below the floor
        calls["n"] += 1
        return 500 * GB if calls["n"] == 1 else 20 * GB if calls["n"] <= 4 else 10 * GB

    reason, rec = run(tmp_path, free, duration=30)
    assert reason == "disk_low"
    events = sorted(read(tmp_path, "events"), key=lambda e: e["local_ts"])
    kinds = [e["kind"] for e in events]
    assert kinds.index("bookticker_stopped") < kinds.index("disk_low")
    t_bt_stop = next(e["local_ts"] for e in events if e["kind"] == "bookticker_stopped")
    t_floor = next(e["local_ts"] for e in events if e["kind"] == "disk_low")
    bt = read(tmp_path, "bookticker")
    depth = read(tmp_path, "depth")
    assert bt and max(r["local_ts"] for r in bt) < t_bt_stop        # bookTicker only before step 1
    assert any(t_bt_stop < r["local_ts"] < t_floor for r in depth)  # depth continued between step 1 and the floor
    assert rec.totals["depth_gaps_pu"] == 0


def test_nothing_is_deleted_when_disk_is_low(tmp_path):
    """Files written before the low-disk stop are all still there afterwards."""
    calls = {"n": 0}

    def free():
        calls["n"] += 1
        return 500 * GB if calls["n"] <= 3 else 10 * GB

    run(tmp_path, free, duration=30)
    files_after = sorted(p for p in tmp_path.rglob("*.parquet"))
    rows = sum(1 for _ in read(tmp_path, "depth"))
    assert files_after and rows > 0
    assert not list(tmp_path.rglob("*.tmp"))
