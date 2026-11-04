"""Tests of legacy_prune.py (QMS #178 D3, R4).  Linux only (/proc and unlink through a directory descriptor): run on the
box, e.g. with the recorder's venv: python -m pytest -q test_legacy_prune.py
"""
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import legacy_prune as L  # noqa: E402
import pytest  # noqa: E402

pytestmark = pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="needs Linux /proc")

NOW = 1793548800 + 3 * 3600                                         # 2026-11-02 03:00 UTC
OLD = NOW - 30 * 3600


def mk(d, name, data=b"x" * 100, mtime=OLD):
    p = d / name
    p.write_bytes(data)
    os.utime(p, (mtime, mtime))
    return p


@pytest.fixture
def box(tmp_path):
    d = tmp_path / "raw_v4"
    d.mkdir()
    files = {
        "closed": mk(d, "recorder_1792650853_20261031.jsonl.gz"),
        "today": mk(d, "recorder_1792650853_20261102.jsonl.gz"),
        "live": mk(d, "recorder_1792650853_20261102.jsonl"),
        "task7": mk(d, "recorder_1790836080_20261003.jsonl.gz"),
        "young": mk(d, "recorder_1792650853_20261101.jsonl.gz", mtime=NOW - 3600),
        "other": mk(d, "notes_20261020.jsonl.gz"),
    }
    os.symlink(files["closed"], d / "recorder_1_20261030.jsonl.gz")
    hard = mk(d, "recorder_2_20261029.jsonl.gz")
    os.link(hard, tmp_path / "second_link")
    files["hardlinked"] = hard
    return d, files, L.Ledger(tmp_path / "ledger.jsonl")


def go(d, led, **kw):
    kw.setdefault("opened", lambda: set())
    return L.run(d, led, now=NOW, say=lambda *_: None, **kw)


def test_only_a_closed_old_regular_file_after_task7_is_discarded(box):
    d, f, led = box
    assert go(d, led) == 0
    assert not f["closed"].exists()
    assert all(f[k].exists() for k in ("today", "live", "task7", "young", "other", "hardlinked"))
    assert (d / "recorder_1_20261030.jsonl.gz").is_symlink()
    intent, done = led.lines()
    assert intent["step"] == "intent" and done["step"] == "done" and "irreversible discard" in intent["reason"]
    assert intent["size"] == 100 and len(intent["sha256"]) == 64


def test_186_an_ended_session_s_uncompressed_day_file_is_discarded_under_the_same_rules(box):
    """#186: a session that ended mid-day leaves recorder_<s>_<day>.jsonl, never gzipped by a midnight rotation."""
    d, f, led = box
    orphan = mk(d, "recorder_1792650853_20261031.jsonl")                  # NOW is 11-01 19:00 UTC: a past day
    young = mk(d, "recorder_1793567054_20261031.jsonl", mtime=NOW - 3600)
    held = mk(d, "recorder_1793567055_20261030.jsonl")
    with open(held, "rb"):
        assert L.run(d, led, now=NOW, say=lambda *_: None) == 0
    assert not orphan.exists() and young.exists() and held.exists() and f["live"].exists()   # today's: kept
    assert {x["path"] for x in led.lines() if x["step"] == "done"} >= {str(orphan)}


def test_a_file_a_process_holds_open_is_kept(box):
    d, f, led = box
    with open(f["closed"], "rb"):                                   # the real /proc inspection sees this descriptor
        assert L.run(d, led, now=NOW, say=lambda *_: None) == 0
    assert f["closed"].exists()


def test_a_failed_inspection_stops_everything(box):
    d, f, led = box

    def broken():
        raise L.Stop("cannot inspect /proc/1/fd")

    with pytest.raises(L.Stop):
        go(d, led, opened=broken)
    assert f["closed"].exists() and led.lines() == []


def test_a_file_changed_after_its_check_is_kept(box):
    d, f, led = box
    calls = []

    def opened():
        calls.append(1)
        if len(calls) == 2:                                         # just before the unlink
            with open(f["closed"], "ab") as fh:
                fh.write(b"more")
        return set()

    assert go(d, led, opened=opened) == 0
    assert f["closed"].exists() and led.lines() == []


def test_a_failed_ledger_write_deletes_nothing(box, monkeypatch):
    d, f, led = box
    monkeypatch.setattr(L.Ledger, "add", lambda self, rec: (_ for _ in ()).throw(OSError("ledger")))
    with pytest.raises(OSError):
        go(d, led)
    assert f["closed"].exists()


def test_an_intent_without_its_done_line_is_reconciled(box):
    d, f, led = box
    led.add({"step": "intent", "path": str(d / "recorder_9_20261025.jsonl.gz")})   # unlinked, done line lost
    go(d, led)
    assert led.open_intents() == [] and any(r.get("reconciled") for r in led.lines())


def test_dry_run_discards_nothing(box):
    d, f, led = box
    assert go(d, led, dry=True) == 0 and f["closed"].exists() and led.lines() == []


def test_a_failed_directory_sync_discards_nothing(box, monkeypatch):                      # #178r1-5
    d, f, _ = box
    led = L.Ledger(d.parent / "fresh" / "ledger.jsonl")
    monkeypatch.setattr(L, "fsync_dir", lambda p: (_ for _ in ()).throw(OSError("dir fsync")))
    with pytest.raises(OSError):
        go(d, led)
    assert f["closed"].exists()


def test_a_dry_run_creates_no_ledger(box):
    d, f, _ = box
    led = L.Ledger(d.parent / "dry" / "ledger.jsonl")
    assert go(d, led, dry=True) == 0 and not (d.parent / "dry").exists()


def test_a_retry_after_a_failed_ledger_sync_discards_nothing(box, monkeypatch):           # #178r2-1
    d, f, _ = box
    monkeypatch.setattr(L, "fsync_dir", lambda p: (_ for _ in ()).throw(OSError("dir fsync")))
    for _ in range(2):
        with pytest.raises(OSError):
            go(d, L.Ledger(d.parent / "led" / "ledger.jsonl"))
        assert f["closed"].exists()
