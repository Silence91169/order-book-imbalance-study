"""Clock offset: choose the fastest round trip, because its error bound (rtt/2) is the smallest."""
import asyncio

from obi.collector.recorder import GB, Recorder, best_clock_estimate

from .test_recorder import FakeRest, make_cfg, read

MS = 1_000_000  # ns per ms
TRUE_OFFSET_MS = 25.0   # Binance clock is 25 ms ahead of ours in this simulation


def sample(t0_ms, out_ms, back_ms):
    """We send at local t0; it takes out_ms to reach Binance, which stamps its own clock; back_ms to return."""
    server_ms = t0_ms + out_ms + TRUE_OFFSET_MS
    t1_ms = t0_ms + out_ms + back_ms
    return (int(t0_ms * MS), int(server_ms), int(t1_ms * MS))


def test_picks_fastest_round_trip_and_beats_naive_average():
    samples = [
        sample(0, 900, 50),       # request stuck in a queue: midpoint badly wrong (by -425 ms)
        sample(2000, 40, 40),     # fast and symmetric: exact
        sample(4000, 60, 700),    # reply stuck: wrong by +320 ms
        sample(6000, 80, 70),
    ]
    best = best_clock_estimate(samples)
    assert best["rtt_ms"] == 80
    assert abs(best["offset_ms"] - TRUE_OFFSET_MS) < 1
    naive = [s[1] - (s[0] + s[2]) / 2 / MS for s in samples]
    assert abs(sum(naive) / len(naive) - TRUE_OFFSET_MS) > 20       # the old one-shot method's kind of error


def test_error_bound_holds_even_when_lopsided():
    # Only lopsided samples available: the estimate is off, but never by more than the reported bound.
    for out, back in [(10, 300), (300, 10), (150, 150), (1, 999)]:
        best = best_clock_estimate([sample(0, out, back)])
        assert abs(best["offset_ms"] - TRUE_OFFSET_MS) <= best["max_error_ms"]


def test_recorder_clock_check_takes_several_samples(tmp_path):
    rest = FakeRest()
    rec = Recorder(make_cfg(tmp_path, 1, clock_samples=4, clock_sample_spacing_seconds=0.01),
                   fetch_json=rest, free_bytes=lambda: 500 * GB)

    async def main():
        await rec.check_clock()
        await rec.flush()

    asyncio.run(main())
    assert sum("/fapi/v1/time" in u for u in rest.calls) == 4
    import json
    clock = [json.loads(e["detail"]) for e in read(tmp_path, "events") if e["kind"] == "clock"]
    assert len(clock) == 1 and clock[0]["n"] == 4 and len(clock[0]["all_rtt_ms"]) == 4
    assert clock[0]["rtt_ms"] == min(clock[0]["all_rtt_ms"]) or abs(clock[0]["rtt_ms"] - min(clock[0]["all_rtt_ms"])) < 0.1
    assert abs(clock[0]["offset_ms"]) <= clock[0]["max_error_ms"] + 1   # fake server uses our own clock
