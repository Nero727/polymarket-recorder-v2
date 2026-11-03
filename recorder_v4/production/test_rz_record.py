"""Tests of rz_record.py (QMS #185 R2, R3): the interrupted-work inventory and the resize's identity, on stubbed
journals and a fixture tree.
Run: python -m pytest -q test_rz_record.py
"""
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rz_record as R  # noqa: E402

B = 1793638118.0                                         # the shutdown's start
OLD, NEW = "d2137d07", "e179f66e"


def j(t, msg, **kw):
    return {"__REALTIME_TIMESTAMP": str(int(t * 1e6)), "MESSAGE": msg, **kw}


def stub(monkeypatch, units=(), cron=(), recorder=None, started=None):
    def journal(boot, *args, keep=""):
        if "_PID=1" in args:
            return list(units)
        if "CRON" in args:
            return list(cron)
        if boot == NEW:
            return [j(started or B + 105, "Started recorder")]
        return list(recorder if recorder is not None else [j(B, "Stopping x"), j(B + 5, "x: Deactivated successfully."),
                                                             j(B + 5, "Stopped x.")])
    monkeypatch.setattr(R, "journal", journal)


@pytest.mark.parametrize("units, cron, hit", [
    ([j(B - 60, "Started a.", UNIT="rv4-seg-a.scope"), j(B - 10, "rv4-seg-a.scope: Deactivated successfully.",
                                                         UNIT="rv4-seg-a.scope")], [], False),
    ([j(B - 60, "Started a.", UNIT="rv4-seg-a.scope"), j(B + 3, "Stopped rv4-seg-a.scope.", UNIT="rv4-seg-a.scope")],
     [], True),                                                                 # stopped by the shutdown
    ([j(B + 2, "rv4-union-b.scope: Failed with result 'signal'.", UNIT="rv4-union-b.scope")], [], True),   # older
    ([j(B - 60, "Started c.", UNIT="run-rabc.scope")], [], True),               # never ended
    ([], [j(B - 30, "pam_unix(cron:session): session opened", _PID=7),
          j(B + 4, "pam_unix(cron:session): session closed", _PID=7)], True),  # a cron job cut by the shutdown
    ([], [j(B - 30, "pam_unix(cron:session): session opened", _PID=8),
          j(B - 29, "pam_unix(cron:session): session closed", _PID=8)], False),
    ([j(B - 120, "Starting w.", UNIT="rv4prod-watch.service"), j(B - 119, "Finished w.", UNIT="rv4prod-watch.service"),
      j(B - 1, "Starting w.", UNIT="rv4prod-watch.service")], [], True),        # a later activation, never ended
    ([], [j(B - 9000, "pam_unix(cron:session): session opened", _PID=9),
          j(B - 8999, "pam_unix(cron:session): session closed", _PID=9),
          j(B - 5, "pam_unix(cron:session): session opened", _PID=9)], True),   # a reused PID, the later one cut
])
def test_185_work_running_when_the_shutdown_began_is_interrupted(monkeypatch, units, cron, hit):
    stub(monkeypatch, units=units, cron=cron)
    c = {}
    R.interrupted(c, {"B": B, "old": OLD})
    assert c["interrupted_work"]["ok"] is (not hit)


def tree(tmp, monkeypatch, old_stop=B + 10, gate=(B, B + 10), new_anchor=B + 106):
    monkeypatch.setattr(R, "SB", tmp / "sb")
    monkeypatch.setattr(R, "RAW", tmp / "raw")
    monkeypatch.setattr(R, "STOPS", tmp / "stops")
    (tmp / "sb").mkdir()
    rows = [{"t": B - 60, "boot_id": OLD, "units": {"recorder_v4": {"sessions": ["dev/session_o1"]},
                                                     "recorder_v4_aux": {"sessions": ["second/session_o2"]}}},
            {"t": B + 200, "boot_id": NEW, "units": {"recorder_v4": {"sessions": ["dev/session_n1"]},
                                                      "recorder_v4_aux": {"sessions": ["second/session_n2"]}}},
            {"t": B - 9000, "boot_id": "other", "units": {"recorder_v4": {"sessions": ["dev/session_x"]}}}]
    (tmp / "sb" / "session_boot_20261102.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    for ns, o, n in (("dev", "o1", "n1"), ("second", "o2", "n2")):
        for s, m in ((o, {"stopped_wall": old_stop}), (n, {"anchor_wall": new_anchor})):
            (tmp / "raw" / ns / f"session_{s}").mkdir(parents=True)
            (tmp / "raw" / ns / f"session_{s}" / "session_manifest.json").write_text(json.dumps(m))
        (tmp / "stops" / ns / f"session_{o}").mkdir(parents=True)
        (tmp / "stops" / ns / f"session_{o}" / "gate.json").write_text(
            json.dumps({"pass": True, "stop_command_t": gate[0], "stopped_t": gate[1]}))
    monkeypatch.setattr(R, "boots_of", lambda: ({"boot_id": OLD, "last_entry": (B + 12) * 1e6},
                                                {"boot_id": NEW, "first_entry": (B + 100) * 1e6}))


ARGS = SimpleNamespace(old_main=None, old_aux=None, new_main=None, new_aux=None)


def test_185_the_resize_identity_is_joined_from_the_evidence(tmp_path, monkeypatch):
    tree(tmp_path, monkeypatch)
    stub(monkeypatch)
    c = {}
    idn = R.identity(c, ARGS)
    assert c["identity"]["ok"] and idn["olds"] == {"dev": "o1", "second": "o2"} and idn["B"] == B
    assert c["unit_dev"]["ok"] and c["unit_second"]["ok"]


@pytest.mark.parametrize("kw, args", [
    (dict(old_stop=B - 4000), ARGS),                                      # an unrelated, earlier clean stop
    (dict(gate=(B - 9000, B - 8990)), ARGS),                              # another stop's gate
    (dict(new_anchor=B + 50), ARGS),                                      # anchored before the new boot
    ({}, SimpleNamespace(old_main="x", old_aux=None, new_main=None, new_aux=None)),   # a session given that is not it
])
def test_185_unrelated_or_mismatched_evidence_cannot_satisfy_the_identity(tmp_path, monkeypatch, kw, args):
    tree(tmp_path, monkeypatch, **kw)
    stub(monkeypatch)
    c = {}
    R.identity(c, args)
    assert not c["identity"]["ok"] and c["identity"]["why"]


def test_185_a_failure_record_of_a_recorder_unit_fails_its_unit_check(tmp_path, monkeypatch):
    tree(tmp_path, monkeypatch)
    stub(monkeypatch, recorder=[j(B, "Stopping x"), j(B + 4, "x: Main process exited, code=exited, status=3/NOTIMPL"),
                                j(B + 5, "x: Failed with result 'exit-code'.")])
    c = {}
    R.identity(c, ARGS)
    assert not c["unit_dev"]["ok"] and c["unit_dev"]["failure_records"]
