"""The recorder: two websocket connections, REST snapshots, sequence checks, periodic Parquet flushes.

Everything runs in one asyncio event loop (one thread). That's enough: ~1,100 messages/s is light work,
and only the Parquet compression is moved to a worker thread so it can't delay message timestamps.

Tasks running concurrently:
  public stream   depth@100ms + bookTicker            (reconnects with backoff)
  market stream   aggTrade                            (reconnects with backoff)
  snapshots       REST /fapi/v1/depth after connect, after a gap, every 15 min
  flusher         buffers -> Parquet every 60 s
  clock           local clock vs /fapi/v1/time every 10 min
  exchange info   tick/lot sizes every 60 min
  health          a log line + disk check every 60 s
  deadline        stop at end_utc or after --duration-seconds

Low-disk order (checked at start and every health tick). The recorder never deletes anything:
  free < bookticker_stop_free_gb (30 GB)  -> stop storing bookTicker; depth + trades continue
  free < min_free_gb (15 GB, the floor)   -> stop everything (exit 0, so launchd does not restart it)
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import shutil
import signal
import ssl
import statistics
import time
import urllib.request
from collections import Counter, defaultdict
from typing import Callable

import certifi
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from .config import Config
from .messages import bookticker_row, depth_rows, snapshot_rows, trade_row
from .schema import SCHEMA_VERSION
from .sequence import DepthSequence, Status, TradeSequence
from .units import Instrument, NotAMultipleError, parse_exchange_info
from .writer import ParquetSink, RawSampler

log = logging.getLogger("obi.recorder")

GB = 1024**3
MAX_BACKOFF_S = 60
HEALTHY_CONNECTION_S = 60  # a connection that lived this long resets the backoff


def make_ssl_context() -> ssl.SSLContext:
    # python.org Python ships no CA certificates; certifi's bundle is the trusted root list.
    return ssl.create_default_context(cafile=certifi.where())


def http_get_json(url: str, ssl_context: ssl.SSLContext | None, timeout: float = 10) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "obi-study-recorder"})
    with urllib.request.urlopen(req, timeout=timeout, context=ssl_context) as resp:
        return json.loads(resp.read())


def disk_free_bytes(path) -> int:
    return shutil.disk_usage(path).free


def best_clock_estimate(samples: list[tuple[int, int, int]]) -> dict:
    """Estimate (server clock - local clock) from several (t0_ns, server_ms, t1_ns) samples.

    One sample: we send at local time t0, the server stamps server_ms, we receive at t1. If the trip out and the trip
    back took equally long, the server stamped at the midpoint (t0 + t1) / 2, so offset = server_ms - midpoint.
    If the trips are lopsided (e.g. the reply sat in a queue), the midpoint is wrong, by at most half the round trip.
    So the error bound is rtt / 2, and the sample with the *smallest* round trip has the smallest possible error.
    (NTP uses the same minimum-delay idea.)
    """
    best = None
    for t0, server_ms, t1 in samples:
        rtt_ms = (t1 - t0) / 1e6
        offset_ms = server_ms - (t0 + t1) / 2 / 1e6
        if best is None or rtt_ms < best["rtt_ms"]:
            best = {"offset_ms": offset_ms, "rtt_ms": rtt_ms}
    best["max_error_ms"] = best["rtt_ms"] / 2 + 1  # + 1 ms: serverTime has millisecond resolution
    return best


class Recorder:
    def __init__(
        self,
        cfg: Config,
        *,
        fetch_json: Callable[[str], dict] | None = None,
        free_bytes: Callable[[], int] | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self.cfg = cfg
        self.ssl_context = ssl_context or make_ssl_context()
        # Injected in tests (fake REST, fake disk); real implementations by default.
        self.fetch_json = fetch_json or (lambda url: http_get_json(url, self.ssl_context))
        self.free_bytes = free_bytes or (lambda: disk_free_bytes(cfg.data_dir))

        self.root = cfg.data_dir / "raw" / "binance_usdm"
        self.sink = ParquetSink(self.root, cfg.zstd_level)
        self.raw = RawSampler(self.root, cfg.raw_sample_minutes, time.time_ns())
        self.instruments: dict[str, Instrument] = {}

        self.depth_seq = {s: DepthSequence() for s in cfg.symbols}
        self.trade_seq = {s: TradeSequence() for s in cfg.symbols}

        self.snapshot_queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue()
        self.snapshot_pending: set[str] = set()
        self.flush_lock = asyncio.Lock()
        self.stop_event = asyncio.Event()
        self.exit_reason: str | None = None
        self.conn_counter = 0

        # Counters: `totals` for the whole run, `window` reset at every health line.
        self.totals: Counter = Counter()
        self.window: Counter = Counter()
        self.lag_ms: dict[str, list[float]] = defaultdict(list)  # local receive time - exchange event time
        self.last_clock: dict | None = None  # latest best_clock_estimate() result
        self.bookticker_on = True            # switched off by the low-disk order; stays off until restart

    # ------------------------------------------------------------------ helpers
    def stop(self, reason: str) -> None:
        if not self.stop_event.is_set():
            self.exit_reason = reason
            log.info("stopping: %s", reason)
            self.stop_event.set()

    def count(self, key: str, n: int = 1) -> None:
        self.totals[key] += n
        self.window[key] += n

    def event(self, kind: str, symbol: str | None = None, **detail) -> None:
        self.sink.add("events", (time.time_ns(), kind, symbol, json.dumps(detail, default=str)))

    def file_metadata(self) -> dict:
        """Stored in every Parquet file, so each file says how to turn the *_int columns back into prices/quantities."""
        def per_symbol(attr):
            return {s: format(getattr(i, attr), "f") for s, i in self.instruments.items()}
        return {
            "schema_version": SCHEMA_VERSION,
            "price_unit": per_symbol("price_unit"),
            "qty_unit": per_symbol("qty_unit"),
            "tick_size": per_symbol("tick_size"),
            "lot_size": per_symbol("lot_size"),
        }

    async def sleep_or_stop(self, seconds: float) -> bool:
        """Sleep; return True early if the recorder is stopping."""
        try:
            await asyncio.wait_for(self.stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return False

    def task_done(self, task: asyncio.Task) -> None:
        """Stop the recorder if a required background task crashes.

        Without this supervision, a failed flusher, health check, snapshot
        worker, or stream task could disappear while ``run`` continued waiting
        until the research deadline.  That would make an incomplete recording
        look healthy.
        """
        if task.cancelled():
            return
        error = task.exception()
        if error is None or self.stop_event.is_set():
            return
        name = task.get_name()
        self.event("task_failed", None, task=name, error=repr(error))
        log.error("required task %s failed: %r", name, error)
        self.stop(f"task_failed:{name}")

    # ------------------------------------------------------------------ main
    async def run(self, duration_s: float | None = None) -> str:
        self.cfg.data_dir.mkdir(parents=True, exist_ok=True)
        free = self.free_bytes()
        if free < self.cfg.min_free_gb * GB:
            log.error("refusing to start: less than %.0f GB free", self.cfg.min_free_gb)
            self.event("disk_low", free_gb=free / GB, at="startup")
            await self.flush()
            return "disk_low"
        self.apply_disk_policy(free, at="startup")

        info = await asyncio.to_thread(self.fetch_json, f"{self.cfg.rest}/fapi/v1/exchangeInfo")
        self.instruments = parse_exchange_info(info, self.cfg.symbols)
        self.event("start", symbols=list(self.cfg.symbols), duration_s=duration_s,
                   end_utc=self.cfg.end_utc.isoformat(), **self.file_metadata())
        log.info("instruments: %s", self.file_metadata())

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop, f"signal {sig.name}")
            except (NotImplementedError, RuntimeError):  # not available in some test setups
                pass

        task_specs = [
            ("public_stream", self.stream_loop("public", self.cfg.public_url)),
            ("market_stream", self.stream_loop("market", self.cfg.market_url)),
            ("snapshot_worker", self.snapshot_worker()),
            ("snapshot_schedule", self.periodic(self.cfg.snapshot_every_minutes * 60, self.schedule_all_snapshots)),
            ("flusher", self.periodic(self.cfg.flush_seconds, self.flush)),
            ("clock", self.periodic(self.cfg.clock_check_minutes * 60, self.check_clock, run_now=True)),
            ("exchange_info", self.periodic(self.cfg.exchange_info_minutes * 60, self.refresh_exchange_info)),
            ("health", self.periodic(self.cfg.health_seconds, self.health)),
            ("deadline", self.deadline(duration_s)),
        ]
        tasks = [asyncio.create_task(coro, name=name) for name, coro in task_specs]
        for task in tasks:
            task.add_done_callback(self.task_done)
        await self.stop_event.wait()
        for t in tasks:
            t.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for r in results:
            if isinstance(r, Exception) and not isinstance(r, asyncio.CancelledError):
                log.error("task failed during shutdown: %r", r)
        self.event("stop", reason=self.exit_reason, totals=dict(self.totals))
        self.raw.close()
        await self.flush()
        log.info("stopped (%s). totals: %s", self.exit_reason, dict(self.totals))
        return self.exit_reason or "unknown"

    async def periodic(self, seconds: float, fn, run_now: bool = False) -> None:
        if run_now:
            await fn()
        while not await self.sleep_or_stop(seconds):
            await fn()

    async def deadline(self, duration_s: float | None) -> None:
        end = self.cfg.end_utc.timestamp()
        if duration_s is not None:
            end = min(end, time.time() + duration_s)
        while time.time() < end:
            if await self.sleep_or_stop(min(1.0, max(0.0, end - time.time()))):
                return
        self.stop("duration" if duration_s is not None and end < self.cfg.end_utc.timestamp() else "end_time")

    # ------------------------------------------------------------------ websocket streams
    async def stream_loop(self, name: str, url: str) -> None:
        """Connect, read until the connection drops, then reconnect with exponential backoff (1, 2, 4 ... 60 s)."""
        attempt = 0
        kwargs = {"ssl": self.ssl_context} if url.startswith("wss://") else {}
        while not self.stop_event.is_set():
            self.conn_counter += 1
            conn_id = self.conn_counter
            opened = None
            error = None
            try:
                # ping_interval: we also ping Binance every 20 s, so a dead connection is noticed quickly.
                # Binance's own pings (every 3 min) are answered automatically by the library.
                async with connect(url, open_timeout=10, ping_interval=20, ping_timeout=20, close_timeout=2,
                                   max_size=4 * 1024 * 1024, **kwargs) as ws:
                    opened = time.monotonic()
                    self.on_connect(name)
                    self.event("connect", None, stream=name, conn_id=conn_id, url=url)
                    log.info("%s connected (conn %d)", name, conn_id)
                    async for raw in ws:
                        local_ts = time.time_ns()  # take the timestamp before any other work
                        self.handle(name, raw, local_ts, conn_id)
                        if self.stop_event.is_set():
                            break
            except (OSError, TimeoutError, WebSocketException) as exc:
                error = repr(exc)
            if self.stop_event.is_set():
                break
            lived = None if opened is None else time.monotonic() - opened
            self.count(f"reconnects_{name}")
            self.event("disconnect", None, stream=name, conn_id=conn_id, error=error, lived_s=lived)
            log.warning("%s disconnected (conn %d, lived %s s): %s", name, conn_id,
                        None if lived is None else round(lived), error)
            attempt = 0 if (lived or 0) >= HEALTHY_CONNECTION_S else attempt + 1
            delay = min(MAX_BACKOFF_S, self.cfg.reconnect_base_delay_seconds * 2 ** max(0, attempt - 1))
            delay *= random.uniform(0.8, 1.2)  # jitter, so reconnects don't all fire at the same instant
            if await self.sleep_or_stop(delay):
                break

    def on_connect(self, name: str) -> None:
        """A new connection can't continue the old chain: reset the sequence trackers for its streams."""
        for s in self.cfg.symbols:
            if name == "public":
                if self.depth_seq[s].last_u is not None:
                    # We were mid-chain: the time between disconnect and now is a gap.
                    self.event("gap", s, stream="depth", reason="reconnect", last_u=self.depth_seq[s].last_u)
                    self.count("depth_gaps_reconnect")
                self.depth_seq[s].reset()
            else:
                self.trade_seq[s].reset()

    def handle(self, stream: str, raw: str, local_ts: int, conn_id: int) -> None:
        try:
            data = json.loads(raw)["data"]
            kind = data["e"]
            symbol = data["s"]
            if kind == "bookTicker" and not self.bookticker_on:
                # Low-disk step 1. We keep receiving (bookTicker shares the depth connection; reconnecting to drop
                # it would break the depth chain) but store nothing, not even the raw sample.
                self.count("bookticker_skipped")
                return
            self.raw.write(stream, local_ts, raw)
            inst = self.instruments[symbol]
            self.lag_ms[kind].append(local_ts / 1e6 - data["E"])
            if kind == "depthUpdate":
                self.on_depth(data, local_ts, conn_id, inst)
            elif kind == "bookTicker":
                self.sink.add("bookticker", bookticker_row(data, local_ts, conn_id, inst))
                self.count(f"rows_bookticker_{symbol}")
            elif kind == "aggTrade":
                self.on_trade(data, local_ts, conn_id, inst)
            else:
                self.event("unknown_message", symbol, raw=raw[:500])
            self.count(f"msgs_{kind}_{symbol}")
        except (KeyError, ValueError, TypeError, NotAMultipleError) as exc:
            # Never let one bad message kill the connection; keep the raw text for inspection.
            self.count("parse_errors")
            self.event("error", None, where="handle", error=repr(exc), raw=raw[:2000])  # raw text kept here
            log.error("could not handle message: %r", exc)

    def on_depth(self, d: dict, local_ts: int, conn_id: int, inst: Instrument) -> None:
        symbol = d["s"]
        rows = depth_rows(d, local_ts, conn_id, inst)
        self.sink.extend("depth", rows)
        self.count(f"rows_depth_{symbol}", len(rows))
        check = self.depth_seq[symbol].check(d["U"], d["u"], d["pu"])
        if check.status is Status.FIRST:
            # Stream is live and buffering into our rows: now it's safe to take the snapshot (docs' order).
            self.request_snapshot(symbol, "connect")
        elif check.status is Status.GAP:
            self.count("depth_gaps_pu")
            self.event("gap", symbol, stream="depth", reason="pu_mismatch",
                       expected_pu=check.expected, got_pu=check.got, u=d["u"])
            log.warning("depth gap %s: expected pu=%s got %s", symbol, check.expected, check.got)
            self.request_snapshot(symbol, "gap")
        elif check.status is Status.STALE:
            self.count("depth_stale")
            self.event("stale", symbol, stream="depth", last_u=check.expected, got_u=check.got)

    def on_trade(self, d: dict, local_ts: int, conn_id: int, inst: Instrument) -> None:
        symbol = d["s"]
        self.sink.add("trades", trade_row(d, local_ts, conn_id, inst))
        self.count(f"rows_trades_{symbol}")
        check = self.trade_seq[symbol].check(d["f"], d["l"])
        if check.status is Status.GAP:
            self.count("trade_id_jumps")
            self.event("trade_id_jump", symbol, expected_f=check.expected, got_f=check.got)
        elif check.status is Status.STALE:
            self.count("trade_stale")
            self.event("stale", symbol, stream="trades", expected_f=check.expected, got_f=check.got)

    # ------------------------------------------------------------------ snapshots
    def request_snapshot(self, symbol: str, reason: str) -> None:
        if symbol not in self.snapshot_pending:  # one queued request per symbol is enough
            self.snapshot_pending.add(symbol)
            self.snapshot_queue.put_nowait((symbol, reason))

    async def schedule_all_snapshots(self) -> None:
        for s in self.cfg.symbols:
            self.request_snapshot(s, "periodic")

    async def snapshot_worker(self) -> None:
        while True:
            symbol, reason = await self.snapshot_queue.get()
            self.snapshot_pending.discard(symbol)
            await self.take_snapshot(symbol, reason)
            await asyncio.sleep(self.cfg.snapshot_min_spacing_seconds)

    async def take_snapshot(self, symbol: str, reason: str) -> None:
        url = f"{self.cfg.rest}/fapi/v1/depth?symbol={symbol}&limit={self.cfg.snapshot_limit}"
        for attempt, wait in enumerate((2, 10, 30, None), start=1):
            request_ts = time.time_ns()
            try:
                snap = await asyncio.to_thread(self.fetch_json, url)
                break
            except Exception as exc:  # network error, HTTP 429/418 (rate limit), bad JSON: retry, then give up
                self.count("snapshot_errors")
                self.event("error", symbol, where="snapshot_fetch", attempt=attempt, error=repr(exc))
                log.error("snapshot %s attempt %d failed: %r", symbol, attempt, exc)
                if wait is None or await self.sleep_or_stop(wait):
                    return
        local_ts = time.time_ns()
        try:
            rows = snapshot_rows(snap, symbol, request_ts, local_ts, reason, self.instruments[symbol])
        except (KeyError, ValueError, TypeError, NotAMultipleError) as exc:
            # Retrying won't fix a parse problem: record it (with the raw snapshot) and move on.
            self.count("snapshot_errors")
            self.event("error", symbol, where="snapshot_parse", error=repr(exc), raw=json.dumps(snap)[:200_000])
            log.error("snapshot %s could not be parsed: %r", symbol, exc)
            return
        self.sink.extend("snapshots", rows)
        self.count("snapshots")
        self.event("snapshot", symbol, reason=reason, last_update_id=snap["lastUpdateId"],
                   levels=len(rows), rtt_ms=(local_ts - request_ts) / 1e6)

    # ------------------------------------------------------------------ periodic jobs
    async def flush(self) -> None:
        async with self.flush_lock:
            taken = self.sink.take_all()
            metadata = self.file_metadata()
            t0 = time.perf_counter()
            written = await asyncio.to_thread(self.sink.write_all, taken, metadata)
            self.count("bytes_written", sum(b for _, _, b in written))
            self.count("files_written", len(written))
            self.window["flush_ms_max"] = max(self.window["flush_ms_max"], int((time.perf_counter() - t0) * 1000))

    async def check_clock(self) -> None:
        """Several requests to /fapi/v1/time; keep the fastest (see best_clock_estimate).
        Positive offset -> our clock is behind Binance's."""
        samples = []
        for i in range(self.cfg.clock_samples):
            try:
                t0 = time.time_ns()
                server = (await asyncio.to_thread(self.fetch_json, f"{self.cfg.rest}/fapi/v1/time"))["serverTime"]
                t1 = time.time_ns()
                samples.append((t0, server, t1))
            except Exception as exc:
                self.event("error", None, where="clock", attempt=i + 1, error=repr(exc))
            if i + 1 < self.cfg.clock_samples and await self.sleep_or_stop(self.cfg.clock_sample_spacing_seconds):
                return
        if not samples:
            return
        best = best_clock_estimate(samples)
        all_rtt = [round((t1 - t0) / 1e6, 1) for t0, _, t1 in samples]
        self.event("clock", None, offset_ms=round(best["offset_ms"], 2), rtt_ms=round(best["rtt_ms"], 2),
                   max_error_ms=round(best["max_error_ms"], 2), n=len(samples), all_rtt_ms=all_rtt)
        self.last_clock = {k: round(v, 1) for k, v in best.items()}

    async def refresh_exchange_info(self) -> None:
        try:
            info = await asyncio.to_thread(self.fetch_json, f"{self.cfg.rest}/fapi/v1/exchangeInfo")
            new = parse_exchange_info(info, self.cfg.symbols)
        except Exception as exc:
            self.event("error", None, where="exchange_info", error=repr(exc))
            return
        if new != self.instruments:
            # Write everything parsed with the old sizes first, so each file's metadata matches its rows.
            old = self.file_metadata()
            await self.flush()
            self.instruments = new
            self.event("exchange_info_change", None, old=old, new=self.file_metadata())
            log.warning("tick/lot sizes changed: %s -> %s", old, self.file_metadata())

    async def health(self) -> None:
        free = self.free_bytes()
        lag = {k: round(statistics.median(v), 1) for k, v in self.lag_ms.items() if v}
        msgs = sum(v for k, v in self.window.items() if k.startswith("msgs_"))
        line = {
            "msgs_per_s": round(msgs / self.cfg.health_seconds, 1),
            "depth_gaps_pu": self.totals["depth_gaps_pu"],
            "depth_gaps_reconnect": self.totals["depth_gaps_reconnect"],
            "trade_id_jumps": self.totals["trade_id_jumps"],
            "reconnects": self.totals["reconnects_public"] + self.totals["reconnects_market"],
            "snapshots": self.totals["snapshots"],
            "parse_errors": self.totals["parse_errors"],
            "median_lag_ms": lag,
            "clock_offset_rtt_ms": self.last_clock,
            "flush_ms_max": self.window["flush_ms_max"],
            "mb_written": round(self.totals["bytes_written"] / 1e6, 1),
            "free_gb": round(free / GB, 1),
            "bookticker_on": self.bookticker_on,
        }
        log.info("health %s", json.dumps(line))
        self.event("health", None, **line)
        self.window = Counter()
        self.lag_ms = defaultdict(list)
        self.apply_disk_policy(free, at="run")

    def apply_disk_policy(self, free: int, at: str) -> None:
        """The low-disk order: bookTicker goes first, depth and trades only at the floor. Never deletes anything."""
        if free < self.cfg.min_free_gb * GB:
            self.event("disk_low", None, free_gb=free / GB, at=at)
            log.error("free disk %.1f GB < %.0f GB floor: stopping everything", free / GB, self.cfg.min_free_gb)
            self.stop("disk_low")
        elif free < self.cfg.bookticker_stop_free_gb * GB and self.bookticker_on:
            self.bookticker_on = False
            self.event("bookticker_stopped", None, free_gb=free / GB, at=at)
            log.warning("free disk %.1f GB < %.0f GB: bookTicker no longer stored; depth + trades continue",
                        free / GB, self.cfg.bookticker_stop_free_gb)
