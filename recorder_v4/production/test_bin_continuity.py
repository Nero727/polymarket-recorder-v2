"""Fixtures for bin_continuity.py (rev 7 stage 1).  Offline.

Run: python -m pytest -q test_bin_continuity.py
"""
import gzip
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import bin_continuity as bc  # noqa: E402

HOUR = "2026101513"
T0 = 1792069200.0                                                  # 13:00 UTC


def chunk(root: Path, ns: str, ids, delay_ms=50.0, start=T0 + 100, step=0.5, extra_other=True) -> None:
    sd = root / ns / "session_S"
    sd.mkdir(parents=True, exist_ok=True)
    rows = []
    for k, i in enumerate(ids):
        t = start + k * step
        E = int(t * 1000 - delay_ms)
        rows.append({"st": "spot", "f": "BIN_TRADE", "e": 1, "o": k + 1, "t": t, "m": k, "k": "msg", "pt": "text",
                     "p": json.dumps({"e": "trade", "E": E, "s": "BTCUSDT", "t": i, "p": "1", "q": "1", "T": E - 2})})
    if extra_other:
        rows.append({"st": "spot", "f": "BIN", "e": 1, "o": 999, "t": start, "m": 0, "k": "msg", "pt": "text",
                     "p": json.dumps({"u": 1})})
    (sd / f"spot_S_{HOUR}_001.jsonl.gz").write_bytes(
        gzip.compress("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode()))


def test_a_continuous_hour_is_ok_and_reports_delays(tmp_path):
    chunk(tmp_path / "raw", "second", range(100, 200))
    r = bc.run(str(tmp_path / "raw"), HOUR, str(tmp_path / "out"))
    s = r["namespaces"]["second"]
    assert r["status"] == "OK" and s["missing"] == [] and s["trades"] == 100 and s["duplicates"] == 0
    assert s["delay_ms"]["p50"] == 50.0 and s["longest_receive_gap_s"] == 0.5


def test_missing_ids_are_found_including_across_the_hour_boundary(tmp_path):
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / "state.json").write_text(json.dumps({"second": {"last_id": 95, "hour": "2026101512"}}))
    chunk(tmp_path / "raw", "second", list(range(100, 150)) + list(range(153, 200)))
    r = bc.run(str(tmp_path / "raw"), HOUR, str(tmp_path / "out"))
    assert r["namespaces"]["second"]["missing"] == [[96, 99], [150, 152]] and r["status"] == "GAPS"


def test_ids_held_by_the_main_recorder_are_not_unresolved(tmp_path):
    chunk(tmp_path / "raw", "second", list(range(100, 250)) + list(range(253, 400)), step=1.0)
    chunk(tmp_path / "raw", "dev", range(100, 400), step=1.0)          # the gap lies away from the first/last minute
    r = bc.run(str(tmp_path / "raw"), HOUR, str(tmp_path / "out"))
    assert r["unresolved_ranges"] == [] and r["status"] == "OK"
    assert r["overlap"]["missing_in_second"] == 3 and r["overlap"]["missing_in_dev"] == 0


def test_backfill_covers_a_gap_with_aggregated_trades(tmp_path):
    chunk(tmp_path / "raw", "second", list(range(100, 150)) + list(range(153, 200)))
    calls = []

    def fake(url):
        calls.append(url)
        return 200, json.dumps([{"a": 1, "p": "1", "q": "2", "f": 149, "l": 151, "T": 1, "m": True},
                                {"a": 2, "p": "1", "q": "1", "f": 152, "l": 153, "T": 2, "m": False}])

    r = bc.run(str(tmp_path / "raw"), HOUR, str(tmp_path / "out"), do_backfill=True, get=fake)
    assert calls and "aggTrades?symbol=BTCUSDT" in calls[0]
    assert r["backfill"] == [{"range": [150, 152], "covered": True, "covered_ids": 3, "missing_ids": 3}]
    assert r["status"] == "OK"
    rows = [json.loads(x) for x in gzip.open(tmp_path / "out" / f"backfill_{HOUR}.jsonl.gz", "rt")]
    assert rows[0]["status"] == 200 and rows[0]["body_sha256"]


def test_a_failed_backfill_leaves_gaps(tmp_path):
    chunk(tmp_path / "raw", "second", list(range(100, 150)) + list(range(153, 200)))
    r = bc.run(str(tmp_path / "raw"), HOUR, str(tmp_path / "out"), do_backfill=True,
               get=lambda url: (_ for _ in ()).throw(OSError("network")))
    assert r["status"] == "GAPS" and r["backfill"][0]["covered"] is False
