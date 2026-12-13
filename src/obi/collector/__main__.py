"""Command line: python -m obi.collector [--config config/recorder.toml] [--duration-seconds N]

Exit codes (used by launchd's KeepAlive/SuccessfulExit=false, which restarts only on non-zero):
  0  planned stop: end time reached, --duration-seconds elapsed, a signal (Ctrl-C), or the low-disk stop
  1  crash / startup failure -> launchd restarts it
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path
from logging.handlers import TimedRotatingFileHandler

from .config import load_config
from .recorder import Recorder


def exit_code(reason: str) -> int:
    """Return non-zero for an unplanned background-task failure."""
    return 1 if reason.startswith("task_failed:") else 0


def setup_logging(log_dir) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    fmt.converter = __import__("time").gmtime  # log times in UTC, like the data
    file_handler = TimedRotatingFileHandler(log_dir / "recorder.log", when="midnight", utc=True, backupCount=60)
    file_handler.setFormatter(fmt)
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    logging.basicConfig(level=logging.INFO, handlers=[file_handler, console])
    logging.getLogger("websockets").setLevel(logging.WARNING)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", default="config/recorder.toml")
    parser.add_argument("--duration-seconds", type=float, default=None, help="stop after N seconds (test runs)")
    parser.add_argument("--data-dir", default=None, help="override data_dir from the config (smoke tests)")
    args = parser.parse_args(argv)

    overrides = {"data_dir": Path(args.data_dir).resolve()} if args.data_dir else {}
    cfg = load_config(args.config, **overrides)
    setup_logging(cfg.data_dir / "logs")
    reason = asyncio.run(Recorder(cfg).run(duration_s=args.duration_seconds))
    logging.getLogger("obi.recorder").info("exit reason: %s", reason)
    return exit_code(reason)


if __name__ == "__main__":
    sys.exit(main())
