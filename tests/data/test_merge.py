"""Merge tool: originals are never lost, deletion happens only after verification and only when enabled."""
from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from obi.collector.schema import EVENTS, TRADES
from obi.collector.writer import parquet_write_options
from obi.data import merge as M
from obi.data.layout import MERGED_NAME, hour_files, part_files

META = {"obi": json.dumps({"BTCUSDT": {"price_unit": "0.01", "qty_unit": "0.001"}})}
TODAY = date(2026, 12, 10)
OLD = "2026-12-05"  # <= TODAY - 3: eligible
SYMS = ("SOLUSDT", "BTCUSDT", "ETHUSDT")  # deliberately not alphabetical


def trade_rows(n: int, start: int) -> list[tuple]:
    rows = []
    for i in range(n):
        k = start + i
        # local_ts goes backwards at one point (a clock step): the merge must NOT re-sort by it.
        local = (k if i != 3 else k - 100) * 1_000_000
        rows.append((local, k, k, SYMS[i % 3], k, k, k, 100 + k, 1 + i, None if i % 5 == 0 else 1 + i, i % 2 == 0, 1))
    return rows


def write_part(hour_dir: Path, spec, rows, n: int, meta=META) -> Path:
    hour_dir.mkdir(parents=True, exist_ok=True)
    arrays = [pa.array(c, type=f.type) for c, f in zip(zip(*rows), spec.schema)]
    t = pa.Table.from_arrays(arrays, schema=spec.schema.with_metadata(meta))
    p = hour_dir / f"part-{1796510164990455000 + n * 60_000_000_000}-{n:06d}.parquet"
    pq.write_table(t, p, **parquet_write_options(spec, 9))
    return p


def make_hour(root: Path, d: str = OLD, h: str = "22", nfiles: int = 4, spec=TRADES) -> tuple[Path, list[Path]]:
    hd = root / spec.name / f"date={d}" / f"hour={h}"
    return hd, [write_part(hd, spec, trade_rows(30, k * 1000), k) for k in range(nfiles)]


def expected_rows(parts: list[Path]) -> list[dict]:
    """Independent of merge.py: all rows in file order, then grouped by symbol (stable)."""
    rows = pa.concat_tables([pq.read_table(p) for p in parts]).to_pylist()
    return sorted(rows, key=lambda r: (r["symbol"] is None, r["symbol"] or ""))  # sorted() is stable


def fingerprints(parts: list[Path]) -> dict[str, str]:
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in parts}


def run(root: Path, delete: bool = False, today: date = TODAY):
    log = M.MergeLog(root.parent / "merge.jsonl")
    return M.merge_all(root, today, delete_originals=delete, log=log), log


def actions(log: M.MergeLog) -> list[str]:
    return [r["action"] for r in log.records]


# ---- normal path ----------------------------------------------------------------------------------------------
def test_deletion_off_writes_verified_merge_and_keeps_every_original(tmp_path):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    before = fingerprints(parts)
    want = expected_rows(parts)

    counts, log = run(root, delete=False)

    assert counts["merged_kept"] == 1 and counts["failed"] == 0
    assert fingerprints(part_files(hd)) == before  # every original still there, byte for byte
    merged = pq.read_table(hd / MERGED_NAME)
    assert merged.to_pylist() == want  # grouped by symbol, arrival order kept (no local_ts re-sort)
    assert merged.schema.metadata[b"obi"] == META["obi"].encode()
    assert hour_files(hd) == [hd / MERGED_NAME]  # readers use the merged file only: no double counting
    assert "merged" in actions(log) and "kept_originals" in actions(log)
    assert not (hd / M.TMP_NAME).exists()


def test_deletion_on_removes_parts_only_after_verification(tmp_path):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    want = expected_rows(parts)

    counts, log = run(root, delete=True)

    assert counts["merged_deleted"] == 1
    assert part_files(hd) == []
    assert pq.read_table(hd / MERGED_NAME).to_pylist() == want
    acts = actions(log)
    assert acts.index("merged") < acts.index("deleted_originals")  # verify+rename before any delete
    assert sorted(next(r for r in log.records if r["action"] == "deleted_originals")["files"]) == sorted(before.name for before in parts)
    # the log file on disk has the same records
    assert len((tmp_path / "merge.jsonl").read_text().splitlines()) == len(log.records)


# ---- failing verification ------------------------------------------------------------------------------------
def _corrupt_writer(kind: str):
    """A merge writer with a bug: writes almost the right file."""
    def write(spec, parts, keys, out, metadata, zstd_level):
        rows = pa.concat_tables([pq.read_table(p) for p in parts]).to_pylist()
        rows.sort(key=lambda r: (r["symbol"] is None, r["symbol"] or ""))
        if kind == "drop_row":
            rows.pop(7)
        elif kind == "swap_rows":  # same rows, two of one symbol swapped
            rows[0], rows[1] = rows[1], rows[0]
        elif kind == "change_value":
            rows[5]["qty_int"] += 1
        elif kind == "duplicate_row":  # same count: one row replaced by a copy of its neighbour
            rows[9] = dict(rows[8])
        pq.write_table(pa.Table.from_pylist(rows, schema=spec.schema.with_metadata(metadata)), out)
    return write


@pytest.mark.parametrize("kind", ["drop_row", "swap_rows", "change_value", "duplicate_row"])
def test_failed_verification_leaves_originals_alone_even_with_deletion_on(tmp_path, monkeypatch, kind):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    before = fingerprints(parts)
    monkeypatch.setattr(M, "_write_merged", _corrupt_writer(kind))

    counts, log = run(root, delete=True)

    assert counts["failed"] == 1
    assert fingerprints(part_files(hd)) == before
    assert not (hd / MERGED_NAME).exists() and not (hd / M.TMP_NAME).exists()
    failure = next(r for r in log.records if r["action"] == "merge_failed")
    assert "VerificationError" in failure["error"]
    assert "deleted_originals" not in actions(log)


def test_writer_crash_leaves_originals_alone(tmp_path, monkeypatch):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    before = fingerprints(parts)

    def crash(spec, parts, keys, out, metadata, zstd_level):
        out.write_bytes(b"half a file")
        raise OSError("disk full")
    monkeypatch.setattr(M, "_write_merged", crash)

    counts, _ = run(root, delete=True)
    assert counts["failed"] == 1
    assert fingerprints(part_files(hd)) == before
    assert not (hd / M.TMP_NAME).exists()


# ---- what is eligible ----------------------------------------------------------------------------------------
def test_today_and_last_two_finished_days_are_never_touched(tmp_path):
    root = tmp_path / "raw"
    recent = {d: make_hour(root, d=d) for d in ("2026-12-10", "2026-12-09", "2026-12-08")}  # today, -1, -2
    old_hd, _ = make_hour(root, d="2026-12-07")  # today - 3

    counts, _ = run(root, delete=True, today=TODAY)

    assert counts["merged_deleted"] == 1
    assert (old_hd / MERGED_NAME).exists()
    for hd, parts in recent.values():
        assert part_files(hd) == parts and not (hd / MERGED_NAME).exists()


def test_keep_recent_days_cannot_be_set_below_two(tmp_path):
    cfg = tmp_path / "config" / "recorder.toml"
    cfg.parent.mkdir()
    cfg.write_text('[recorder]\ndata_dir = "data"\n[merge]\nkeep_recent_days = 0\ndelete_originals = "yes"\n')
    s = M.load_settings(cfg)
    assert s["keep_recent_days"] == 2
    assert s["delete_originals"] is False  # only a literal true enables deletion


def test_recorder_tmp_file_skips_the_hour(tmp_path):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    (hd / "part-1-000099.parquet.tmp").write_bytes(b"recorder was writing")
    counts, log = run(root, delete=True)
    assert counts["skipped"] == 1 and part_files(hd) == parts
    assert (hd / "part-1-000099.parquet.tmp").exists()
    assert "skipped_writer_tmp" in actions(log)


def test_parts_with_different_units_are_not_merged(tmp_path):
    root = tmp_path / "raw"
    hd, parts = make_hour(root, nfiles=2)
    write_part(hd, TRADES, trade_rows(5, 9000), 9, meta={"obi": json.dumps({"BTCUSDT": {"price_unit": "0.1"}})})
    counts, log = run(root, delete=True)
    assert counts["skipped"] == 1 and len(part_files(hd)) == 3
    assert "skipped_units_differ" in actions(log)


# ---- re-runs ---------------------------------------------------------------------------------------------------
def test_rerun_reverifies_before_deleting(tmp_path):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    run(root, delete=False)
    counts, log = run(root, delete=True)  # owner later enables deletion
    assert counts["merged_deleted"] == 1 and part_files(hd) == []
    assert actions(log).index("existing_merged_verified") < actions(log).index("deleted_originals")
    counts, _ = run(root, delete=True)
    assert counts == {"already_merged": 1}


def test_existing_merged_that_no_longer_matches_is_never_used_to_delete(tmp_path):
    root = tmp_path / "raw"
    hd, parts = make_hour(root)
    run(root, delete=False)
    extra = write_part(hd, TRADES, trade_rows(3, 50_000), 50)  # a part the merged file does not contain
    counts, log = run(root, delete=True)
    assert counts["failed"] == 1
    assert set(part_files(hd)) == set(parts) | {extra}
    assert "existing_merged_mismatch" in actions(log)


def test_stale_merge_tmp_from_a_crash_is_replaced(tmp_path):
    root = tmp_path / "raw"
    hd, _ = make_hour(root)
    (hd / M.TMP_NAME).write_bytes(b"left by a crashed merge")
    counts, log = run(root)
    assert counts["merged_kept"] == 1 and "removed_stale_merge_tmp" in actions(log)


def test_events_without_symbol_are_kept_and_go_last(tmp_path):
    root = tmp_path / "raw"
    hd = root / "events" / f"date={OLD}" / "hour=22"
    parts = [write_part(hd, EVENTS, [(k * 10 + i, "x", [None, "ETHUSDT", "BTCUSDT"][i % 3], "{}") for i in range(6)], k)
             for k in range(3)]
    want = expected_rows(parts)
    counts, _ = run(root, delete=True)
    got = pq.read_table(hd / MERGED_NAME).to_pylist()
    assert counts["merged_deleted"] == 1 and got == want and got[-1]["symbol"] is None


# ---- the checksum itself ---------------------------------------------------------------------------------------
def test_checksum_matches_only_identical_content_and_order(tmp_path):
    names = TRADES.schema.names
    rows = [dict(zip(names, r)) for r in trade_rows(10, 0)]
    def cs(rs):
        p = tmp_path / "x.parquet"
        pq.write_table(pa.Table.from_pylist(rs, schema=TRADES.schema), p)
        return M.file_checksum(p)[0]
    base = cs(rows)
    assert cs(rows) == base
    swapped = rows[:]; swapped[0], swapped[1] = swapped[1], swapped[0]
    changed = [dict(r) for r in rows]; changed[4]["nq_int"] = 999
    nulled = [dict(r) for r in rows]; nulled[1]["nq_int"] = None
    for variant in (swapped, changed, nulled, rows[:-1]):
        assert cs(variant) != base


# ---- the shipped configuration ---------------------------------------------------------------------------------
def test_shipped_config_keeps_deletion_off():
    """Flip together with config/recorder.toml once the owner approves deletion."""
    cfg = Path(__file__).resolve().parents[2] / "config" / "recorder.toml"
    assert M.load_settings(cfg)["delete_originals"] is False
