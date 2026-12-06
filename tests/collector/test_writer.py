import json
from datetime import datetime, timezone

import pyarrow.parquet as pq

from obi.collector.schema import BID, BOOKTICKER
from obi.collector.writer import ParquetSink, RawSampler


def ms(y, mo, d, h, mi=0, s=0):
    return int(datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc).timestamp() * 1000)


def depth_row(exch_ms, price=436535):
    return (exch_ms * 1_000_000 + 5_000_000, exch_ms, exch_ms - 2, "BTCUSDT", 1, 2, 0, BID, price, 1474, 1)


def test_rows_split_by_utc_hour_and_files_are_complete(tmp_path):
    sink = ParquetSink(tmp_path, zstd_level=9)
    sink.extend("depth", [depth_row(ms(2026, 12, 31, 23, 59, 59)), depth_row(ms(2027, 1, 1, 0, 0, 1))])
    written = sink.write_all(sink.take_all(), {"schema_version": "1", "tick_size": {"BTCUSDT": "0.1"}})
    paths = sorted(str(p.relative_to(tmp_path)) for p, _, _ in written)
    assert paths[0].startswith("depth/date=2026-12-31/hour=23/")
    assert paths[1].startswith("depth/date=2027-01-01/hour=00/")
    assert not list(tmp_path.rglob("*.tmp"))                    # atomic rename left no temp files
    t = pq.read_table(written[0][0])
    assert t.num_rows == 1 and t.column("price_int")[0].as_py() == 436535
    meta = json.loads(t.schema.metadata[b"obi"])
    assert meta["tick_size"]["BTCUSDT"] == "0.1"


def test_take_all_empties_buffers(tmp_path):
    sink = ParquetSink(tmp_path)
    sink.add("depth", depth_row(ms(2026, 12, 6, 10)))
    taken = sink.take_all()
    assert len(taken["depth"]) == 1 and sink.buffers["depth"] == []
    assert sink.write_all(sink.take_all(), {}) == []           # nothing buffered -> no files


def test_delta_encoded_table_roundtrips(tmp_path):
    sink = ParquetSink(tmp_path)
    t0 = ms(2026, 12, 6, 10)
    rows = [(t0 * 1_000_000 + i, t0 + i, t0 + i, "ETHUSDT", 1000 + i, 318427, 5, 318428, 7, 3) for i in range(100)]
    sink.extend("bookticker", rows)
    (path, n, _), = sink.write_all(sink.take_all(), {})
    back = pq.read_table(path)
    assert back.schema.remove_metadata() == BOOKTICKER.schema
    assert [tuple(r.values()) for r in back.to_pylist()] == rows


def test_raw_sampler_window(tmp_path):
    start = int(datetime(2026, 12, 6, 10, tzinfo=timezone.utc).timestamp() * 1e9)
    rs = RawSampler(tmp_path, minutes=10, start_ns=start)
    rs.write("public", start + 1, '{"a":1}')
    rs.write("public", start + 11 * 60 * 10**9, '{"a":2}')       # after the window: dropped
    next_day = int(datetime(2026, 12, 7, 0, 0, 1, tzinfo=timezone.utc).timestamp() * 1e9)
    rs.write("public", next_day, '{"a":3}')                       # new UTC day: new window
    rs.close()
    import gzip
    files = sorted(tmp_path.rglob("*.jsonl.gz"))
    assert len(files) == 2
    assert gzip.open(files[0], "rt").read() == f'{start + 1} {{"a":1}}\n'
    assert gzip.open(files[1], "rt").read() == f'{next_day} {{"a":3}}\n'
