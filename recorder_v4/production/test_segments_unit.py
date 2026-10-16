"""Tests of segments_unit.py (DESIGN_QUALITY_OPS.md section A; QMS #129 R1, R3).  Offline: a stand-in for the
approved segments.py that writes a configurable result, and a session directory with the three hours of chunks.

Run: python -m pytest -q test_segments_unit.py
"""
import calendar
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import segments_unit as U  # noqa: E402

import pytest  # noqa: E402

SID, H = "1792060000_aaaa0001", "2026101514"


@pytest.fixture(autouse=True)
def links(monkeypatch):
    """The box makes the view of symlinks; Windows needs a privilege for them, so the workstation tests copy."""
    if sys.platform == "win32":
        import shutil
        monkeypatch.setattr(U.os, "symlink", lambda src, dst: shutil.copyfile(src, dst))
H0 = calendar.timegm(time.strptime(H, "%Y%m%d%H"))
NOW = H0 + 3 * 3600

STUB = '''import json, sys
from pathlib import Path
cfg =json.loads(Path(__file__).with_name("stub.json").read_text())
if cfg.get("crash"):
    sys.exit(9)
view = Path(sys.argv[2])
assert all(p.is_file() for p in view.iterdir())
out = Path(sys.argv[4])
res = {"tool": "segments.py", "status": cfg.get("status", "OK"), "inputs": {"package": {}}, "inventory": {},
       "view": {"hours": sorted({n.split("_")[-2] for n in (p.name for p in view.iterdir()) if n.count("_") >= 3})},
       "outputs": {"segments_file": "out.segments.jsonl.gz"}, "windows": cfg["windows"]}
out.with_name("out.segments.jsonl.gz").write_bytes(b"seg")
Path(str(out) + ".json").write_text(json.dumps(res))
'''


def world(tmp_path, hours=("2026101513", "2026101514", "2026101515"), windows=None, crash=False, status="OK",
          part=False):
    sd = tmp_path / "raw" / f"session_{SID}"
    sd.mkdir(parents=True)
    for h in hours:
        (sd / f"pm_{SID}_{h}_001.jsonl.gz").write_bytes(b"x")
        (sd / f"pm_{SID}_{h}_001.manifest.json").write_text(json.dumps({"gz": f"pm_{SID}_{h}_001.jsonl.gz",
                                                                        "gz_sha256": "a" * 64}))
    if part:
        (sd / f"pm_{SID}_2026101515_002.jsonl.part").write_text("")
    (sd / "session_manifest.json").write_text("{}")
    stub = tmp_path / "segments_stub.py"
    stub.write_text(STUB)
    if windows is None:                                                # the view's windows, one beyond H on each side
        windows = [{"window_ts": w, "inside_view": True, "legs": [{"leg": "UP", "valid_unqualified_ns": 1}],
                    "unqualified_reasons": ["no G10 evidence"]} for w in range(H0 - 900, H0 + 4500, 900)]
    (tmp_path / "stub.json").write_text(json.dumps({"windows": windows, "crash": crash, "status": status}))
    return sd, stub


def run(tmp_path, **kw):
    sd, stub = world(tmp_path, **kw)
    st = U.unit(sd, H, tmp_path / "out", "PKG", str(stub), str(tmp_path / "reg.json"), now=NOW,
                clock=lambda: NOW)                  # a fixed clock: the launch rule must not depend on the hour of the test
    p = tmp_path / "out" / f"session_{SID}" / f"segments_{SID}_{H}.json"
    return st, (json.loads(p.read_text()) if p.exists() else None)


def test_only_the_windows_starting_in_the_hour_are_reported(tmp_path):
    st, r = run(tmp_path)
    assert st == "validated" and [w["window_ts"] for w in r["windows"]] == [H0, H0 + 900, H0 + 1800, H0 + 2700]
    assert all(w["status"] == "validated" and w["unqualified_reasons"] == ["no G10 evidence"] for w in r["windows"])
    assert r["segments"]["view"]["hours"] == ["2026101513", "2026101514", "2026101515"]
    assert r["segments_file"]["sha256"] and len(r["inputs"]) == 3 and r["tool_sha256"]
    sd = tmp_path / "raw" / f"session_{SID}"
    assert U.unit(sd, H, tmp_path / "out", "PKG", "x", None, now=NOW) == "exists"
    assert not list((tmp_path / "out").glob("segview_*"))                       # the view is removed


def test_failures_and_missing_context_are_unvalidated(tmp_path):
    st, r = run(tmp_path / "crash", crash=True)
    assert st == "unvalidated" and {w["reason"] for w in r["windows"]} == {"run failed"}
    st, r = run(tmp_path / "inv", status="FAILED")
    assert {w["reason"] for w in r["windows"]} == {"inventory incomplete"}
    st, r = run(tmp_path / "ctx", hours=("2026101514", "2026101515"))            # the session ran in 13, chunks gone
    assert st == "unvalidated" and r["windows"][0]["reason"].startswith("context hour missing")
    st, r = run(tmp_path / "edge", windows=[{"window_ts": H0, "inside_view": True}, {"window_ts": H0 + 900,
                                                                                      "inside_view": False}])
    reasons = [w.get("reason") for w in r["windows"]]
    assert st == "partly_unvalidated" and reasons == [None, "not inside the view", "not reported by segments",
                                                      "not reported by segments"]


def test_not_ready_before_the_next_hour_is_over_or_with_an_open_part(tmp_path):
    sd, stub = world(tmp_path / "a")
    assert U.unit(sd, H, tmp_path / "a" / "out", "PKG", str(stub), None, now=H0 + 2 * 3600) == "not_ready"
    sd, stub = world(tmp_path / "b", part=True)
    assert U.unit(sd, H, tmp_path / "b" / "out", "PKG", str(stub), None, now=NOW) == "not_ready"


def test_no_launch_inside_or_across_the_maintenance_window(tmp_path):
    day = calendar.timegm((2026, 10, 16, 0, 0, 0))
    assert not U.launch_allowed(day + 3600)                                          # 01:00: inside the window
    assert not U.launch_allowed(day + 23 * 3600 + 50 * 60)                           # 23:50: would cross midnight
    assert U.launch_allowed(day + 23 * 3600) and U.launch_allowed(day + 3 * 3600)   # 23:00 ends 23:42; 03:00
    sd, stub = world(tmp_path)
    late = lambda: day + 23 * 3600 + 50 * 60
    assert U.unit(sd, H, tmp_path / "out", "PKG", str(stub), None, now=NOW, clock=late) == "deferred"
    assert not (tmp_path / "out" / f"session_{SID}").exists()                        # nothing written, retried later
    try:
        U.unit(sd, H, tmp_path / "out", "PKG", str(stub), None, now=NOW, prefix=["sudo", "systemd-run"])
        raise AssertionError("a launcher without the run cap was accepted")
    except ValueError:
        pass
