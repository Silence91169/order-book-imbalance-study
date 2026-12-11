"""Recorder configuration must be deterministic and safe before network work starts."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from obi.collector.config import load_config

CONFIG = Path(__file__).parents[2] / "config" / "recorder.toml"


def test_end_time_is_normalized_to_utc():
    india = timezone(timedelta(hours=5, minutes=30))
    cfg = load_config(CONFIG, end_utc=datetime(2027, 1, 18, 5, 29, 59, tzinfo=india))

    assert cfg.end_utc == datetime(2027, 1, 17, 23, 59, 59, tzinfo=timezone.utc)


def test_rejects_end_time_without_timezone():
    with pytest.raises(ValueError, match="end_utc must include a timezone"):
        load_config(CONFIG, end_utc=datetime(2027, 1, 17, 23, 59, 59))


@pytest.mark.parametrize("field", ["flush_seconds", "health_seconds", "reconnect_base_delay_seconds"])
def test_rejects_non_positive_intervals(field):
    with pytest.raises(ValueError, match=rf"{field} must be > 0"):
        load_config(CONFIG, **{field: 0})


def test_rejects_duplicate_symbols():
    with pytest.raises(ValueError, match="symbols must not contain duplicates"):
        load_config(CONFIG, symbols=("BTCUSDT", "BTCUSDT"))
