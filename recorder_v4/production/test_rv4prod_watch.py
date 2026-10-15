"""Tests of the rev 7 disk guards in rv4prod_watch.py (QMS #118 R6).  Run: python -m pytest -q test_rv4prod_watch.py"""
import json, sys
from collections import namedtuple
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rv4prod_watch as W                                     # noqa: E402

GB = 1_000_000_000
Usage = namedtuple("Usage", "total used free")


def test_decide():
    assert W.decide(10 * GB, "active", "loaded", "active") == (False, False)
    assert W.decide(3 * GB, "active", "loaded", "active") == (False, True)
    assert W.decide(5 * GB, "active", "loaded", "active") == (False, True)          # stage 2: aux guard 6 GB
    assert W.decide(3 * GB, "active", None, None) == (False, True)          # failed aux query counts as running
    assert W.decide(3 * GB, "active", "not-found", "inactive") == (False, False)
    assert W.decide(3 * GB, "active", "loaded", "failed") == (False, False)
    assert W.decide(1 * GB, None, "loaded", "active") == (True, True)        # failed main query also stops
    assert W.decide(1 * GB, "inactive", "loaded", "inactive") == (False, False)


def test_main_queues_aux_without_waiting_and_then_stops_main(tmp_path, monkeypatch):
    calls, free = [], iter([1 * GB, 2 * GB])
    monkeypatch.setattr(W, "OUT", str(tmp_path))
    monkeypatch.setattr(W, "show", lambda unit, *k: {"LoadState": "loaded", "ActiveState": "active"})
    monkeypatch.setattr(W, "stop", lambda unit, block, timeout: calls.append((unit, block)) or 0)
    monkeypatch.setattr(W, "run", lambda cmd: "")
    monkeypatch.setattr(W.shutil, "disk_usage", lambda p: Usage(0, 0, next(free)))
    W.main()
    assert calls == [(W.AUX_UNIT, False), (W.UNIT, True)]
    rec = json.loads(next(tmp_path.glob("health_*.jsonl")).read_text())
    assert rec["guard"]["action"] == "disk_guard_stop" and rec["aux_guard"]["action"] == "aux_disk_guard_stop"
    assert rec["free_b"] == 1 * GB and rec["free_b_after"] == 2 * GB and "aux" in rec


def test_a_failing_aux_stop_never_skips_the_main_guard(tmp_path, monkeypatch):
    calls = []

    def stop(unit, block, timeout):
        calls.append(unit)
        return "error:TimeoutExpired" if unit == W.AUX_UNIT else 0
    monkeypatch.setattr(W, "OUT", str(tmp_path))
    monkeypatch.setattr(W, "show", lambda unit, *k: {})
    monkeypatch.setattr(W, "stop", stop)
    monkeypatch.setattr(W, "run", lambda cmd: "")
    monkeypatch.setattr(W.shutil, "disk_usage", lambda p: Usage(0, 0, 1 * GB))
    W.main()
    assert calls == [W.AUX_UNIT, W.UNIT]


def test_pmb_bytes_counts_only_the_backup_stream(tmp_path):
    d = tmp_path / "session_A"
    d.mkdir()
    (d / "pmb_A_2026101514_001.jsonl.gz").write_bytes(b"x" * 100)
    (d / "pmb_A_2026101514_001.ref.gz").write_bytes(b"x" * 10)
    (d / "spot_A_2026101514_001.jsonl.gz").write_bytes(b"x" * 1000)
    assert W.pmb_bytes(str(tmp_path)) == 110 and W.pmb_bytes(str(tmp_path / "missing")) is None
