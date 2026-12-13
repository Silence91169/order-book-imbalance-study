"""Load config/recorder.toml into a typed object."""
from __future__ import annotations

import tomllib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass(frozen=True)
class Config:
    data_dir: Path
    symbols: tuple[str, ...]
    depth_speed: str
    flush_seconds: float
    snapshot_every_minutes: float
    snapshot_limit: int
    snapshot_min_spacing_seconds: float
    clock_check_minutes: float
    clock_samples: int
    clock_sample_spacing_seconds: float
    exchange_info_minutes: float
    health_seconds: float
    bookticker_stop_free_gb: float
    min_free_gb: float
    raw_sample_minutes: float
    zstd_level: int
    reconnect_base_delay_seconds: float
    end_utc: datetime
    public_ws: str
    market_ws: str
    rest: str

    @property
    def public_url(self) -> str:
        """Combined stream URL: depth diffs + bookTicker for every symbol (both live on the /public route)."""
        streams = [f"{s.lower()}@depth@{self.depth_speed}" for s in self.symbols]
        streams += [f"{s.lower()}@bookTicker" for s in self.symbols]
        return f"{self.public_ws}?streams={'/'.join(streams)}"

    @property
    def market_url(self) -> str:
        """Combined stream URL: aggTrade for every symbol (lives on the /market route)."""
        streams = [f"{s.lower()}@aggTrade" for s in self.symbols]
        return f"{self.market_ws}?streams={'/'.join(streams)}"


def load_config(path: str | Path, **overrides) -> Config:
    """Read the TOML file. Relative data_dir is resolved against the project root (parent of config/).

    `overrides` replace individual fields; tests use this to shorten intervals.
    """
    path = Path(path).resolve()
    raw = tomllib.loads(path.read_text())
    rec, urls = raw["recorder"], raw["urls"]
    data_dir = Path(rec["data_dir"])
    if not data_dir.is_absolute():
        data_dir = path.parent.parent / data_dir
    fields = dict(
        data_dir=data_dir,
        symbols=tuple(rec["symbols"]),
        depth_speed=rec["depth_speed"],
        flush_seconds=float(rec["flush_seconds"]),
        snapshot_every_minutes=float(rec["snapshot_every_minutes"]),
        snapshot_limit=int(rec["snapshot_limit"]),
        snapshot_min_spacing_seconds=float(rec["snapshot_min_spacing_seconds"]),
        clock_check_minutes=float(rec["clock_check_minutes"]),
        clock_samples=int(rec["clock_samples"]),
        clock_sample_spacing_seconds=float(rec["clock_sample_spacing_seconds"]),
        exchange_info_minutes=float(rec["exchange_info_minutes"]),
        health_seconds=float(rec["health_seconds"]),
        bookticker_stop_free_gb=float(rec["bookticker_stop_free_gb"]),
        min_free_gb=float(rec["min_free_gb"]),
        raw_sample_minutes=float(rec["raw_sample_minutes"]),
        zstd_level=int(rec["zstd_level"]),
        reconnect_base_delay_seconds=float(rec["reconnect_base_delay_seconds"]),
        end_utc=datetime.fromisoformat(rec["end_utc"].replace("Z", "+00:00")),
        public_ws=urls["public_ws"],
        market_ws=urls["market_ws"],
        rest=urls["rest"],
    )
    fields.update(overrides)

    # A naive datetime is interpreted in the host's local timezone by
    # ``datetime.timestamp()``.  That would make the same recorder config stop
    # at different instants on machines in different timezones, which is
    # especially dangerous around the frozen final-test window.
    end_utc = fields["end_utc"]
    if end_utc.tzinfo is None or end_utc.utcoffset() is None:
        raise ValueError("end_utc must include a timezone (use a trailing Z for UTC)")
    fields["end_utc"] = end_utc.astimezone(timezone.utc)

    cfg = Config(**fields)
    if not cfg.symbols:
        raise ValueError("symbols must contain at least one market")
    if len(set(cfg.symbols)) != len(cfg.symbols):
        raise ValueError("symbols must not contain duplicates")
    if cfg.bookticker_stop_free_gb < cfg.min_free_gb:
        raise ValueError("bookticker_stop_free_gb must be >= min_free_gb (bookTicker is stopped first)")
    if cfg.clock_samples < 1:
        raise ValueError("clock_samples must be >= 1")
    positive = (
        "flush_seconds",
        "snapshot_every_minutes",
        "snapshot_limit",
        "clock_check_minutes",
        "exchange_info_minutes",
        "health_seconds",
        "bookticker_stop_free_gb",
        "min_free_gb",
        "reconnect_base_delay_seconds",
    )
    for name in positive:
        if getattr(cfg, name) <= 0:
            raise ValueError(f"{name} must be > 0")
    non_negative = ("snapshot_min_spacing_seconds", "clock_sample_spacing_seconds", "raw_sample_minutes")
    for name in non_negative:
        if getattr(cfg, name) < 0:
            raise ValueError(f"{name} must be >= 0")
    return cfg
