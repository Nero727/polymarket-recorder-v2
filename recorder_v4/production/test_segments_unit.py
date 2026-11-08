"""Tests of segments_unit.py (DESIGN_QUALITY_OPS.md sections A, A5, A6; QMS #129 R1, #130, #133 R1, R2, #137).  Offline: stand-ins
for the approved segments.py and g10_bound.py, a session directory with the three hours of chunks, and a fake memory
reading (no systemd scope).

Run: python -m pytest -q test_segments_unit.py
"""
import calendar
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import segments_unit as U  # noqa: E402
import pytest  # noqa: E402

SID, H = "1792060000_aaaa0001", "2026101514"
H0 = calendar.timegm(time.strptime(H, "%Y%m%d%H"))
NOW = H0 + 3 * 3600
NO_SCOPE = lambda name, cap, max_s: []                                   # noqa: E731
FAST = lambda cmd, name, max_s, mem, on_stop: U.run_watched(cmd, name, max_s, mem, on_stop,  # noqa: E731
                                                            kill=lambda n: True, alive=lambda n: False, poll_s=0.05)


@pytest.fixture(autouse=True)
def links(monkeypatch):
    """The box makes the view of symlinks; Windows needs a privilege for them, so the workstation tests copy.  The
    free-disk reading is fixed, so no test depends on the host's disk."""
    if sys.platform == "win32":
        import shutil
        monkeypatch.setattr(U.os, "symlink", lambda src, dst: shutil.copyfile(src, dst))
    monkeypatch.setattr(U, "free_bytes", lambda p: 10 ** 12)


class Mem:
    """seg_refusals: how many segments admissions (cap SEG_CAP_MIB) are refused; `waiting` is set by the first refusal,
    and pressure_when_waiting is then reported (deterministic, unlike counting pressure calls)."""
    def __init__(self, available=4000, need=1000, pressure=None, seg_refusals=0, pressure_when_waiting=None):
        self.a, self.n, self.p = available, need, pressure
        self.seg_refusals, self.pw, self.waiting = seg_refusals, pressure_when_waiting, False

    def need(self, cap):
        if cap == U.SEG_CAP_MIB and self.seg_refusals:
            self.seg_refusals -= 1
            self.waiting = True
            return {"available_mib": 100, "need_mib": 900, "stage_cap_mib": cap}
        return {"available_mib": self.a, "need_mib": self.n, "stage_cap_mib": cap}

    def available(self):
        return self.a

    def pressure(self):
        if self.waiting and self.pw:
            return self.pw
        return self.p() if callable(self.p) else self.p

    def check(self):
        return self.pressure()


SEG = '''import json, sys
from pathlib import Path
cfg = json.loads(Path(__file__).with_name("stub.json").read_text())
if cfg.get("crash"):
    sys.exit(9)
view = Path(sys.argv[2])
assert all(p.is_file() for p in view.iterdir())
out = Path(sys.argv[4])
g10 = sys.argv[sys.argv.index("--g10-evidence") + 1] if "--g10-evidence" in sys.argv else None
res = {"tool": "segments.py", "status": cfg.get("status", "OK"), "inputs": {"package": {}}, "inventory": {},
       "view": {"g10_evidence": g10}, "outputs": {"segments_file": "out.segments.jsonl.gz"}, "windows": cfg["windows"]}
out.with_name("out.segments.jsonl.gz").write_bytes(b"seg")
Path(str(out) + ".json").write_text(json.dumps(res))
'''
G10 = '''import json, sys
from pathlib import Path
cfg = json.loads(Path(__file__).with_name("stub.json").read_text())
with open(Path(__file__).with_name("g10_runs"), "a") as fh:
    fh.write("x")
if cfg.get("touch"):
    with open(cfg["touch"], "ab") as fh:
        fh.write(b"changed")
if cfg.get("add"):
    Path(cfg["add"]).write_bytes(b"late")
if cfg.get("g10_fail"):
    sys.exit(1)
Path(sys.argv[3]).write_text(json.dumps({"binding": {}, "evidence": {"mismatches": []}}))
'''


def world(tmp_path, hours=("2026101513", "2026101514", "2026101515"), windows=None, crash=False, status="OK",
          part=False, g10_fail=False, touch=False, add=False):
    sd = tmp_path / "raw" / f"session_{SID}"
    sd.mkdir(parents=True)
    for h in hours:
        (sd / f"pm_{SID}_{h}_001.jsonl.gz").write_bytes(b"x")
        (sd / f"pm_{SID}_{h}_001.manifest.json").write_text(json.dumps({"gz": f"pm_{SID}_{h}_001.jsonl.gz",
                                                                        "gz_sha256": "a" * 64}))
    if part:
        (sd / f"pm_{SID}_2026101515_002.jsonl.part").write_text("")
    (sd / "session_manifest.json").write_text("{}")
    (tmp_path / "segments_stub.py").write_text(SEG)
    (tmp_path / "g10_stub.py").write_text(G10)
    if windows is None:                                                # the view's windows, one beyond H on each side
        windows = [{"window_ts": w, "inside_view": True, "legs": [{"leg": "UP", "valid_unqualified_ns": 1}],
                    "unqualified_reasons": ["no G10 evidence"]} for w in range(H0 - 900, H0 + 4500, 900)]
    (tmp_path / "stub.json").write_text(json.dumps({"windows": windows, "crash": crash, "status": status,
                                                    "g10_fail": g10_fail,
                                                    "touch": str(sd / f"pm_{SID}_{H}_001.jsonl.gz") if touch else None,
                                                    "add": str(sd / f"pm_{SID}_2026101515_002.jsonl.gz") if add else None}))
    return sd


def run(tmp_path, now=NOW, mem=None, g10=False, clock=None, alive=lambda n: False, **kw):
    sd = world(tmp_path, **kw)
    st = U.unit(sd, H, tmp_path / "out", "PKG", str(tmp_path / "segments_stub.py"), str(tmp_path / "reg.json"),
                now=now, clock=clock or (lambda: NOW), mem=mem or Mem(), launcher=NO_SCOPE, runner=FAST,
                g10_py=str(tmp_path / "g10_stub.py") if g10 else None, alive=alive, sleep=lambda s: None)
    p = tmp_path / "out" / f"session_{SID}" / f"segments_{SID}_{H}.json"
    return st, (json.loads(p.read_text()) if p.exists() else None)


def test_only_the_windows_starting_in_the_hour_are_reported(tmp_path):
    st, r = run(tmp_path)
    assert st == "validated" and [w["window_ts"] for w in r["windows"]] == [H0, H0 + 900, H0 + 1800, H0 + 2700]
    assert all(w["status"] == "validated" and w["unqualified_reasons"] == ["no G10 evidence"] for w in r["windows"])
    assert r["segments_file"]["sha256"] and len(r["inputs"]) == 3 and r["tool_sha256"] and r["admission"]
    sd = tmp_path / "raw" / f"session_{SID}"
    assert U.unit(sd, H, tmp_path / "out", "PKG", "x", None, now=NOW, mem=Mem(), launcher=NO_SCOPE, runner=FAST) == "exists"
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
    st, r = run(tmp_path / "a", now=H0 + 2 * 3600)
    assert st == "not_ready" and r is None
    st, r = run(tmp_path / "b", part=True)
    assert st == "not_ready" and r is None


def test_no_launch_inside_or_across_the_maintenance_window(tmp_path):
    day = calendar.timegm((2026, 10, 16, 0, 0, 0))
    assert not U.launch_allowed(day + 3600)                                          # 01:00: inside the window
    assert not U.launch_allowed(day + 23 * 3600 + 50 * 60)                           # 23:50: would cross midnight
    assert U.launch_allowed(day + 23 * 3600) and U.launch_allowed(day + 3 * 3600)
    assert not U.launch_allowed(day + 23 * 3600, U.RUN_MAX_S + U.G10_MAX_S)          # both stages: 70 min
    sd = world(tmp_path)
    late = lambda: day + 23 * 3600 + 50 * 60                                         # noqa: E731
    assert U.unit(sd, H, tmp_path / "out", "PKG", str(tmp_path / "segments_stub.py"), None, now=NOW, clock=late,
                  mem=Mem(), launcher=NO_SCOPE, runner=FAST) == "deferred"
    assert not (tmp_path / "out" / f"session_{SID}").exists()                        # nothing written, retried later
    cmd = U.scope_cmd("rv4-g10-x", 500, 1800)
    assert "MemoryMax=500M" in cmd and "MemorySwapMax=0" in cmd and "RuntimeMaxSec=1800" in cmd and "rv4-g10-x" in cmd


def test_g10_evidence_of_this_run_qualifies_and_a_failed_g10_gives_none(tmp_path):
    st, r = run(tmp_path / "ok", g10=True)
    assert r["g10"]["status"] == "evidence used" and r["segments"]["view"]["g10_evidence"].endswith("g10.json")
    assert (tmp_path / "ok" / "out" / f"session_{SID}" / f"segments_{SID}_{H}.g10.json").exists()
    assert r["g10"]["evidence_file"]["sha256"] and r["g10"]["admission"]
    st, r = run(tmp_path / "fail", g10=True, g10_fail=True)
    assert r["g10"]["status"] == "G10 run failed: 1" and r["segments"]["view"]["g10_evidence"] is None
    assert st == "validated" and not (tmp_path / "fail" / "out" / f"session_{SID}" / f"segments_{SID}_{H}.g10.json").exists()


def test_admission_defers_a_young_hour_and_an_old_hour_runs_without_g10(tmp_path):
    st, r = run(tmp_path / "young", g10=True, mem=Mem(available=800, need=1200))
    assert st == "deferred" and r is None
    st, r = run(tmp_path / "old", g10=True, mem=Mem(available=800, need=1200), now=H0 + 3600 + U.OLD_HOUR_S + 60)
    assert st == "deferred" and r is None                    # Q134-1: segments admission applies to every hour
    st, r = run(tmp_path / "last", g10=True, mem=Mem(available=800, need=1200), now=H0 + 3600 + U.LAST_CHANCE_S + 60)
    assert st == "unvalidated" and {w["reason"] for w in r["windows"]} == {"memory not admitted before the chunks age out"}
    assert r["g10"]["status"] == "G10 deferred: memory"


def test_pressure_stops_the_stage_and_switches_g10_off(tmp_path):
    st, r = run(tmp_path, g10=True, mem=Mem(pressure="recorder memory pressure some avg10 7.0 % >= 5.0 %"))
    flag = tmp_path / "out" / "G10_OFF"
    assert st == "deferred" and r is None and "pressure" in json.loads(flag.read_text())["reason"]
    sd = tmp_path / "raw" / f"session_{SID}"
    st = U.unit(sd, H, tmp_path / "out", "PKG", str(tmp_path / "segments_stub.py"), None, now=NOW, clock=lambda: NOW,
                mem=Mem(), launcher=NO_SCOPE, runner=FAST, g10_py=str(tmp_path / "g10_stub.py"))
    r = json.loads((tmp_path / "out" / f"session_{SID}" / f"segments_{SID}_{H}.json").read_text())
    assert st == "validated" and r["g10"]["enabled"] is False and r["g10"]["status"] == "G10 off (fallback C)"


def test_the_memory_budget_and_pressure_come_from_the_system_files(tmp_path):
    (tmp_path / "meminfo").write_text("MemTotal: 1950000 kB\nMemAvailable: 1024000 kB\n")
    cg = tmp_path / "cg"
    for d, mx, cur in (("recorder_v4.service", 552599552, 500 * 2 ** 20), ("recorder_v4_aux.service", 200 * 2 ** 20,
                                                                           150 * 2 ** 20),
                       ("run-u5.scope", 300 * 2 ** 20, 60 * 2 ** 20), ("session-1.scope", None, 10)):
        (cg / d).mkdir(parents=True)
        (cg / d / "memory.max").write_text("max\n" if mx is None else f"{mx}\n")
        (cg / d / "memory.current").write_text(f"{cur}\n")
    (cg / "recorder_v4.service" / "memory.pressure").write_text("some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n")
    m = U.Memory(tmp_path / "meminfo", cg)
    n = m.need(500)                                                                 # the login session: uncapped
    assert n["available_mib"] == 1000 and n["recorder_headroom_mib"] == 27 and n["aux_headroom_mib"] == 50
    assert n["running_scopes_headroom_mib"] == 240 and n["need_mib"] == 500 + 27 + 50 + 240 + U.HOST_RESERVE_MIB
    assert m.pressure() is None
    (cg / "recorder_v4.service" / "memory.pressure").write_text("some avg10=6.50 avg60=1.00 avg300=0.00 total=9\n")
    assert "6.5" in m.pressure()
    (tmp_path / "meminfo").write_text("MemAvailable: 200000 kB\n")
    assert "reserve" in m.pressure()


def test_a_scope_removed_while_being_read_is_vanished_but_an_unreadable_live_one_fails_closed(tmp_path, monkeypatch):
    """11-01 22:27: a union scope ending while need() read it raised OSError and latched G10_OFF."""
    import errno
    import shutil
    (tmp_path / "meminfo").write_text("MemAvailable: 1024000 kB\n")
    cg = tmp_path / "cg"

    def make(d):
        (cg / d).mkdir(parents=True, exist_ok=True)
        (cg / d / "memory.max").write_text(f"{300 * 2 ** 20}\n")
        (cg / d / "memory.current").write_text(f"{10 * 2 ** 20}\n")
    make("recorder_v4.service")
    make("rv4-union-1.scope")
    real, mode = Path.read_text, {"bad": "rv4-union-1.scope", "remove": True}

    def flaky(self, *a, **k):
        if self.parent.name == mode["bad"]:
            if mode["remove"]:
                shutil.rmtree(self.parent)
            raise OSError(errno.ENODEV, "No such device")
        return real(self, *a, **k)
    monkeypatch.setattr(Path, "read_text", flaky)
    monkeypatch.setattr(U.time, "sleep", lambda s: None)
    m = U.Memory(tmp_path / "meminfo", cg)
    n = m.need(0)                                                                   # removed while read: vanished
    assert n["running_scopes_headroom_mib"] == 0 and n["running_scopes"] == []
    make("rv4-union-1.scope")
    mode["remove"] = False                                                          # still there, unreadable
    with pytest.raises(U.TelemetryError, match="errno 19"):
        m.need(0)
    mode.update(bad="recorder_v4.service", remove=True)                             # required: never vanished
    with pytest.raises(U.TelemetryError):
        m.need(0)


def test_pressure_before_launch_starts_nothing(tmp_path):
    st, r = run(tmp_path, mem=Mem(pressure="MemAvailable 250 MiB below the 300 MiB reserve"))
    assert st == "deferred" and r is None and (tmp_path / "out" / "G10_OFF").exists()


def test_missing_or_invalid_telemetry_fails_closed(tmp_path):
    (tmp_path / "meminfo").write_text("MemAvailable: 2048000 kB\n")
    cg = tmp_path / "cg"
    cg.mkdir()
    m = U.Memory(tmp_path / "meminfo", cg)
    with pytest.raises(U.TelemetryError):
        m.need(400)                                                                 # no recorder cgroup
    (cg / "recorder_v4.service").mkdir()
    (cg / "recorder_v4.service" / "memory.max").write_text("max\n")
    (cg / "recorder_v4.service" / "memory.current").write_text("1\n")
    with pytest.raises(U.TelemetryError):
        m.need(400)                                                                 # an uncapped recorder
    assert m.check().startswith("telemetry unavailable")                            # no PSI file: stop, not pass
    (cg / "recorder_v4.service" / "memory.max").write_text("552599552\n")
    assert m.need(400)["aux_running"] is False                                      # a stopped aux unit is fine
    sd = world(tmp_path / "u")
    st = U.unit(sd, H, tmp_path / "u" / "out", "PKG", str(tmp_path / "u" / "segments_stub.py"), None, now=NOW,
                clock=lambda: NOW, mem=m, launcher=NO_SCOPE, runner=FAST)
    assert st == "deferred" and "telemetry" in (tmp_path / "u" / "out" / "G10_OFF").read_text()


def test_pressure_after_g10_stops_segments_before_launch(tmp_path):
    calls = []

    def later():                                                      # quiet while G10 runs, then pressure
        calls.append(1)
        return "recorder memory pressure some avg10 9.0 % >= 5.0 %" if len(calls) > 3 else None
    st, r = run(tmp_path, g10=True, mem=Mem(pressure=later))
    assert st == "deferred" and r is None and (tmp_path / "out" / "G10_OFF").exists()
    assert not list((tmp_path / "out").glob(f"session_{SID}/*.g10.json"))           # no evidence without a result


def test_the_fallback_is_written_before_the_kill_and_an_unconfirmed_stop_is_reported(tmp_path):
    flag, seen, calls = tmp_path / "G10_OFF", [], []

    def kill(name):
        seen.append(flag.exists())                                    # the flag must already exist at kill time
        return False                                                  # and a failed kill is reported, not ignored

    def soon():
        calls.append(1)
        return "pressure" if len(calls) > 1 else None                 # quiet at launch, then pressure
    cmd = [sys.executable, "-c", "import time; time.sleep(30)"]
    rc, err, why, gone = U.run_watched(cmd, "rv4-seg-x", 5, Mem(pressure=soon), lambda w: flag.write_text(w),
                                       kill=kill, alive=lambda n: True, poll_s=0.05, confirm_s=0.5)
    assert why == "pressure" and rc is None and gone is False and seen and all(seen)


def test_check_revalidates_limits_during_a_stage_and_rejects_bad_psi(tmp_path):
    (tmp_path / "meminfo").write_text("MemAvailable: 2048000 kB\n")
    cg = tmp_path / "cg"
    (cg / "recorder_v4.service").mkdir(parents=True)
    (cg / "recorder_v4.service" / "memory.max").write_text("552599552\n")
    (cg / "recorder_v4.service" / "memory.current").write_text("400000000\n")
    (cg / "recorder_v4.service" / "memory.pressure").write_text("some avg10=nan avg60=0.00 avg300=0.00 total=1\n")
    m = U.Memory(tmp_path / "meminfo", cg)
    assert "out of range" in m.check()                                              # NaN is not "no pressure"
    (cg / "recorder_v4.service" / "memory.pressure").write_text("some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n")
    assert m.check() is None
    (cg / "recorder_v4.service" / "memory.max").write_text("max\n")                # uncapped after admission
    assert m.check().startswith("telemetry unavailable")


def test_cleanup_runs_even_when_the_fallback_cannot_be_written(tmp_path):
    killed, calls = [], []

    def soon():
        calls.append(1)
        return "pressure" if len(calls) > 1 else None

    def broken(why):
        raise OSError("disk full")
    cmd = [sys.executable, "-c", "import time; time.sleep(30)"]
    rc, err, why, gone = U.run_watched(cmd, "rv4-seg-y", 5, Mem(pressure=soon), broken,
                                       kill=lambda n: killed.append(n) or True, alive=lambda n: False, poll_s=0.05)
    assert killed == ["rv4-seg-y"] and gone is False and "not persisted" in why      # cleaned up, yet blocks work


def test_every_window_carries_the_g10_status(tmp_path):
    st, r = run(tmp_path / "ctx", hours=("2026101514", "2026101515"))
    assert all("g10" in w for w in r["windows"]) and r["windows"][0]["g10"] == "G10 not configured"
    st, r = run(tmp_path / "g", g10=True, crash=True)                   # passed on, but no result: not "used"
    assert {w["g10"] for w in r["windows"]} == {"evidence passed; segments run failed"}


# ---------------------------------------------------------------- QMS #137: wait, logging, sweep
def decisions(base):
    p = base / "out" / "decisions.jsonl"
    return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []


def g10_runs(base):
    p = base / "g10_runs"
    return len(p.read_text()) if p.exists() else 0


def test_a_refusal_after_g10_waits_and_keeps_the_evidence(tmp_path):
    st, r = run(tmp_path, g10=True, mem=Mem(seg_refusals=3))
    assert st == "validated" and r["g10"]["status"] == "evidence used" and g10_runs(tmp_path) == 1
    assert r["segments"]["view"]["g10_evidence"].endswith("g10.json")                 # the same run's evidence
    d = {x["stage"] + ":" + x["outcome"]: x for x in decisions(tmp_path)}
    assert "admission_segments:waiting" in d and d["admission_segments:admitted_after_wait"]["waited_s"] == 3 * U.WAIT_POLL_S
    assert d["g10:evidence"]["wall_s"] >= 0 and d["result:validated"]["attempt"] == d["g10:evidence"]["attempt"]


def test_the_wait_is_bounded_and_then_defers_without_a_result(tmp_path):
    st, r = run(tmp_path, g10=True, mem=Mem(seg_refusals=float("inf")))
    assert st == "deferred" and r is None and not (tmp_path / "out" / "G10_OFF").exists()
    last = decisions(tmp_path)[-1]
    assert last["stage"] == "admission_segments" and last["outcome"] == "deferred"
    assert last["waited_s"] == U.WAIT_MAX_S and last["g10_discarded"] is True and last["admission"]["need_mib"] == 900
    st, r = run(tmp_path / "late", g10=True, mem=Mem(seg_refusals=float("inf")), now=H0 + 3600 + U.LAST_CHANCE_S + 60)
    assert st == "unvalidated" and {w["reason"] for w in r["windows"]} == {"memory not admitted before the chunks age out"}
    label = "evidence produced, not used (segments not admitted)"                 # #138 Q138-3: never "used"
    assert r["g10"]["status"] == label and {w["g10"] for w in r["windows"]} == {label}
    assert decisions(tmp_path / "late")[-1]["g10_discarded"] is True


def test_without_evidence_a_refusal_defers_at_once(tmp_path):
    st, r = run(tmp_path, g10=True, g10_fail=True, mem=Mem(seg_refusals=float("inf")))
    assert st == "deferred" and decisions(tmp_path)[-1]["waited_s"] == 0                # nothing kept: no wait


def test_pressure_or_the_cutoff_during_the_wait_ends_it(tmp_path):
    st, r = run(tmp_path / "p", g10=True, mem=Mem(seg_refusals=float("inf"),
                                                 pressure_when_waiting="recorder memory pressure some avg10 8.0 % >= 5.0 %"))
    assert st == "deferred" and r is None and (tmp_path / "p" / "out" / "G10_OFF").exists()
    last = decisions(tmp_path / "p")[-1]
    assert last["stage"] == "wait" and last["fallback"] == "G10_OFF written" and last["waited_s"] == U.WAIT_POLL_S
    m = Mem(seg_refusals=float("inf"))
    late = calendar.timegm((2026, 10, 15, 23, 50, 0))
    st, r = run(tmp_path / "c", g10=True, mem=m, clock=lambda: late if m.waiting else NOW)
    assert st == "deferred" and r is None and decisions(tmp_path / "c")[-1]["stage"] == "wait"
    assert not (tmp_path / "c" / "out" / "G10_OFF").exists()                           # a cutoff is no fallback


def test_changed_inputs_discard_the_evidence(tmp_path):
    st, r = run(tmp_path, g10=True, touch=True)
    last = decisions(tmp_path)[-1]
    assert st == "deferred" and r is None and last["stage"] == "inputs" and last["g10_discarded"] is True
    assert last["changed"] == [f"pm_{SID}_{H}_001.jsonl.gz"]
    assert not list((tmp_path / "out").glob(f"session_{SID}/*.g10.json"))
    st, r = run(tmp_path / "add", g10=True, add=True)                                # a chunk that appeared later
    last = decisions(tmp_path / "add")[-1]
    assert st == "deferred" and r is None and last["changed"] == [f"pm_{SID}_2026101515_002.jsonl.gz"]


def test_a_lingering_g10_scope_blocks_the_segments_stage(tmp_path, monkeypatch):
    monkeypatch.setattr(U, "SCOPE_GONE_S", 0)
    st, r = run(tmp_path, g10=True, alive=lambda n: n.startswith("rv4-g10-"))
    assert st == "deferred_scope_alive" and r is None and decisions(tmp_path)[-1]["stage"] == "g10_scope"


def test_low_disk_defers_before_any_stage(tmp_path, monkeypatch):
    monkeypatch.setattr(U, "free_bytes", lambda p: 10 ** 9)
    st, r = run(tmp_path, g10=True)
    assert st == "deferred" and r is None and g10_runs(tmp_path) == 0 and decisions(tmp_path)[-1]["stage"] == "disk"


def test_decisions_name_the_competing_scopes_and_the_log_is_bounded(tmp_path, monkeypatch):
    (tmp_path / "meminfo").write_text("MemAvailable: 1024000 kB\n")
    cg = tmp_path / "cg"
    for d, mx, cur in (("recorder_v4.service", 552599552, 500 * 2 ** 20), ("run-r1.scope", 300 * 2 ** 20, 20 * 2 ** 20),
                       ("run-r2.scope", 250 * 2 ** 20, 250 * 2 ** 20)):
        (cg / d).mkdir(parents=True)
        (cg / d / "memory.max").write_text(f"{mx}\n")
        (cg / d / "memory.current").write_text(f"{cur}\n")
    n = U.Memory(tmp_path / "meminfo", cg).need(400)
    assert n["running_scopes"] == [{"scope": "run-r1.scope", "headroom_mib": 280}] and n["running_scopes_headroom_mib"] == 280
    monkeypatch.setattr(U, "LOG_MAX_B", 300)
    for i in range(40):
        U.note(tmp_path / "o", {"stage": "x", "i": i, "pad": "y" * 40})
    files = sorted(p.name for p in (tmp_path / "o").iterdir())
    assert files == ["decisions.1.jsonl", "decisions.jsonl"]
    assert all(p.stat().st_size < 300 + 200 for p in (tmp_path / "o").iterdir())         # one rotation, bounded
    U.note(tmp_path / "nofile" / "x\0bad", {"stage": "y"})                              # a failing log is ignored


def test_the_sweep_records_hours_that_left_the_window(tmp_path):
    sd = world(tmp_path)                                                              # hours 13, 14, 15
    out = tmp_path / "out"
    p14 = out / f"session_{SID}" / f"segments_{SID}_2026101514.json"
    p14.parent.mkdir(parents=True)
    p14.write_text('{"status": "validated"}')
    end15 = calendar.timegm(time.strptime("2026101515", "%Y%m%d%H")) + 3600
    assert list(U.sweep(sd.parent, out, now=end15 + U.LOOKBACK_S - 60)) == [f"aged out session_{SID} 2026101513"]
    done = list(U.sweep(sd.parent, out, now=end15 + U.LOOKBACK_S + 60))
    assert done == [f"aged out session_{SID} 2026101515"] and json.loads(p14.read_text()) == {"status": "validated"}
    r = json.loads((out / f"session_{SID}" / f"segments_{SID}_2026101515.json").read_text())
    assert r["status"] == "unvalidated" and len(r["windows"]) == 4
    assert {w["reason"] for w in r["windows"]} == {
        "not validated within 20 h (backlog, repeated deferral, or before hourly validation started)"}
    assert {w["g10"] for w in r["windows"]} == {"no completed validation (aged out)"}      # no claim that G10 never ran
    assert list(U.sweep(sd.parent, out, now=end15 + U.LOOKBACK_S + 60)) == []          # written once
    assert [x["stage"] for x in decisions(tmp_path)] == ["sweep", "sweep"]


def seal_world(tmp_path, days):
    """days: {YYYYMMDD: [hours]} of session SID; the chunks themselves are already deleted from the box."""
    raw = tmp_path / "raw"
    (raw / f"session_{SID}").mkdir(parents=True)
    seals = tmp_path / "seal"
    seals.mkdir()
    for d, hours in days.items():
        (seals / f"{d}.json").write_text(json.dumps({"day": d, "sessions": {SID: {"chunks": [
            {"stream": "pm", "hour": h, "gz": f"pm_{h}"} for h in hours]}} if hours else {}}))
    return raw, seals, tmp_path / "out"


LATE = calendar.timegm((2026, 10, 25, 12, 0, 0))


def test_every_unaccounted_seal_is_traversed_until_each_hour_has_a_record(tmp_path):
    days = {"20261012": ["2026101210"], "20261013": [], "20261014": [], "20261015": [], "20261016": []}
    raw, seals, out = seal_world(tmp_path, days)
    want = tmp_path / ".heavy.want"
    want.write_text("1")
    kw = dict(now=LATE, seal_ns_dir=seals, max_days=2)
    assert list(U.sweep(raw, out, want=want, **kw)) == ["sweep stopped: a restore is waiting (the next run resumes)"]
    want.unlink()                                       # deferred: by now the hour's seal is the 5th newest
    paused = "sweep paused: 2 unaccounted day seals per run (the next run resumes)"
    assert list(U.sweep(raw, out, **kw)) == [f"aged out session_{SID} 2026101210", "day 20261012 accounted (1 session-hours)",
                                             "day 20261013 accounted (0 session-hours)", paused]
    assert list(U.sweep(raw, out, **kw)) == ["day 20261014 accounted (0 session-hours)",
                                             "day 20261015 accounted (0 session-hours)", paused]
    assert list(U.sweep(raw, out, **kw)) == ["day 20261016 accounted (0 session-hours)"]
    assert list(U.sweep(raw, out, **kw)) == []                                          # all accounted
    assert [x["hour"] for x in decisions(tmp_path) if x["stage"] == "sweep"] == ["2026101210"]   # exactly one record
    (seals / "20261013.json").write_text(json.dumps({"day": "20261013", "sessions": {SID: {"chunks": [
        {"stream": "pm", "hour": "2026101305", "gz": "x"}]}}}))                         # a changed seal: traversed again
    assert list(U.sweep(raw, out, **kw)) == [f"aged out session_{SID} 2026101305", "day 20261013 accounted (1 session-hours)"]


def test_a_day_with_hours_not_yet_due_stays_unaccounted(tmp_path):
    raw, seals, out = seal_world(tmp_path, {"20261017": ["2026101722", "2026101723"]})
    young = calendar.timegm((2026, 10, 18, 12, 0, 0))                                 # 23:00 ended 13 h ago
    assert list(U.sweep(raw, out, now=young, seal_ns_dir=seals)) == []
    assert not (out / ".swept" / "20261017.json").exists()
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals)) == [
        f"aged out session_{SID} 2026101722", f"aged out session_{SID} 2026101723", "day 20261017 accounted (2 session-hours)"]


def test_since_unreadable_seals_and_raw_hours(tmp_path):
    raw, seals, out = seal_world(tmp_path, {"20261014": ["2026101401"], "20261016": ["2026101601"]})
    (seals / "20261015.json").write_text("{broken")
    lines =list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, since="20261015"))
    assert lines[0].startswith("seal 20261015.json unreadable") and "never marked" in lines[0]
    assert lines[1:] == [f"aged out session_{SID} 2026101601", "day 20261016 accounted (1 session-hours)"]
    assert not (out / f"session_{SID}" / f"segments_{SID}_2026101401.json").exists()   # before --since: untouched
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, since="20261015"))[0].startswith("seal 20261015.json")
    (raw / f"session_{SID}" / f"pm_{SID}_2026101702_001.jsonl.gz").write_bytes(b"x")  # not sealed yet: from the box
    assert f"aged out session_{SID} 2026101702" in list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, since="20261016"))


def test_the_sweep_is_bounded_and_resumable(tmp_path, monkeypatch):
    raw, seals, out = seal_world(tmp_path, {"20261014": ["2026101401", "2026101402", "2026101403"]})
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, max_n=1)) == [
        f"aged out session_{SID} 2026101401", "sweep stopped: 1 records written (the next run resumes)"]
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, deadline=time.time() - 1)) == [
        "sweep stopped: the batch deadline (the next run resumes)"]                   # before any seal is parsed
    off = tmp_path / ".worker_off"
    off.write_text("")
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, off=off)) == [
        "sweep stopped: the worker is switched off (the next run resumes)"]
    monkeypatch.setattr(U, "free_bytes", lambda p: 10 ** 9)
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals))[0].startswith("sweep stopped: free disk")
    monkeypatch.setattr(U, "free_bytes", lambda p: 10 ** 12)
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals)) == [
        f"aged out session_{SID} 2026101402", f"aged out session_{SID} 2026101403",
        "day 20261014 accounted (3 session-hours)"]                                   # resumed, each hour once


def test_failing_seals_cannot_starve_a_later_valid_seal(tmp_path):
    raw, seals, out = seal_world(tmp_path, {"20261018": ["2026101804"]})            # its chunks are gone
    for d in ("20261016", "20261017"):
        (seals / f"{d}.json").write_text("{broken")                                    # two older malformed seals
    kw = dict(now=LATE, seal_ns_dir=seals, max_days=2)
    first = list(U.sweep(raw, out, **kw))
    assert [x.split()[1] for x in first[:2]] == ["20261016.json", "20261017.json"] and all("unreadable" in x for x in first[:2])
    second = list(U.sweep(raw, out, **kw))                                             # rotation: 18 gets its turn
    assert f"aged out session_{SID} 2026101804" in second and "day 20261018 accounted (1 session-hours)" in second
    for _ in range(4):
        list(U.sweep(raw, out, **kw))
    assert [x["hour"] for x in decisions(tmp_path) if x["stage"] == "sweep"] == ["2026101804"]   # exactly one record
    assert not (out / ".swept" / "20261016.json").exists() and not (out / ".swept" / "20261017.json").exists()
    (seals / "20261016.json").write_text(json.dumps({"day": "20261016", "sessions": {SID: {"chunks": [
        {"stream": "pm", "hour": "2026101607", "gz": "x"}]}}}))                         # repaired: retried, recorded
    lines = [x for _ in range(3) for x in U.sweep(raw, out, **kw)]
    assert lines.count(f"aged out session_{SID} 2026101607") == 1 and (out / ".swept" / "20261016.json").exists()
    assert sum("20261017.json unreadable" in x for x in lines) >= 1                    # still retried, still open


def test_a_changed_seal_of_the_same_size_and_mtime_is_opened_again(tmp_path):
    raw, seals, out = seal_world(tmp_path, {"20261018": ["2026101804"]})            # no chunks on the box
    p = seals / "20261018.json"
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals)) == [
        f"aged out session_{SID} 2026101804", "day 20261018 accounted (1 session-hours)"]
    before = p.stat()
    body = p.read_text()
    changed = body.replace("2026101804", "2026101805")
    assert len(changed) == len(body)
    p.write_text(changed)
    import os
    os.utime(p, ns=(before.st_atime_ns, before.st_mtime_ns))                         # same size, same mtime
    assert p.stat().st_size == before.st_size and p.stat().st_mtime_ns == before.st_mtime_ns
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals)) == [
        f"aged out session_{SID} 2026101805", "day 20261018 accounted (1 session-hours)"]   # content decides
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals)) == []
    assert [x["hour"] for x in decisions(tmp_path) if x["stage"] == "sweep"] == ["2026101804", "2026101805"]


def test_a_waiting_restore_stops_the_sweep_before_any_seal_is_hashed(tmp_path, monkeypatch):
    raw, seals, out = seal_world(tmp_path, {"20261016": ["2026101601"], "20261017": ["2026101701"]})
    assert len(list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals))) == 4             # both days marked accounted
    for d in ("20261016", "20261017"):                                               # then both seals change
        (seals / f"{d}.json").write_text((seals / f"{d}.json").read_text() + " ")
    hashed = []
    real = U.sha256_file
    monkeypatch.setattr(U, "sha256_file", lambda q: hashed.append(Path(q).name) or real(q))
    want = tmp_path / ".heavy.want"
    want.write_text("1")
    assert list(U.sweep(raw, out, now=LATE, seal_ns_dir=seals, want=want)) == [
        "sweep stopped: a restore is waiting (the next run resumes)"]
    assert hashed == []                                                             # no seal hashed after the request


def test_since_applies_to_hours_on_the_box_too(tmp_path):
    sd = world(tmp_path)                                                              # hours 2026101513..15
    later = calendar.timegm((2026, 10, 25, 0, 0, 0))
    assert list(U.sweep(sd.parent, tmp_path / "out", now=later, since="20261016")) == []
    assert len(list(U.sweep(sd.parent, tmp_path / "out", now=later, since="20261015"))) == 3


def test_a_lingering_segments_scope_blocks_further_work(tmp_path, monkeypatch):
    monkeypatch.setattr(U, "SCOPE_GONE_S", 0)
    st, r = run(tmp_path, g10=True, alive=lambda n: n.startswith("rv4-seg-"))
    last = decisions(tmp_path)[-1]
    assert st == "deferred_scope_alive" and r is None and last["stage"] == "segments_scope"
    assert last["g10_discarded"] is True


def test_every_decision_record_has_the_common_fields(tmp_path):
    run(tmp_path, g10=True, mem=Mem(seg_refusals=2))
    recs = decisions(tmp_path)
    core = {"utc", "session", "hour", "attempt", "stage", "outcome", "reason", "admission", "fallback", "waited_s",
            "wall_s", "g10_evidence_held", "g10_discarded", "unit_wall_s"}             # stages may add their own fields
    assert len(recs) >= 4 and all(core <= set(x) for x in recs)


def test_the_command_line_validates_one_named_session(tmp_path):
    import subprocess
    sd = world(tmp_path)
    base = [sys.executable, "-I", str(HERE / "segments_unit.py"), str(sd.parent), H, str(tmp_path / "out"), "PKG", "x"]
    assert subprocess.run(base, capture_output=True).returncode == 2                     # --session is required
    p = subprocess.run(base + ["--session", "session_9_nope"], capture_output=True, text=True)
    assert p.returncode == 0 and "no chunks of this hour" in p.stdout


# ---------------------------------------------------------------- the guarded G10 swap trial (QMS #144 R2-R4)
class TrialMem(Mem):
    def __init__(self, swap_free=2000, **kw):
        super().__init__(**kw)
        self.sf, self.caps = swap_free, []

    def need(self, cap):
        self.caps.append(cap)
        return super().need(cap)

    def swap_free(self):
        return self.sf


class Launch:
    def __init__(self):
        self.calls = []

    def __call__(self, name, cap, max_s, swap=None):
        self.calls.append((name.split("-")[1], cap, swap))
        return []


def box(tmp, io_main=0, io_aux=0, psi=0.0, ticks=0, part_age=1):
    cg = tmp / "cg"
    for u, io in (("recorder_v4.service", io_main), ("recorder_v4_aux.service", io_aux)):
        (cg / u).mkdir(parents=True, exist_ok=True)
        (cg / u / "io.pressure").write_text(f"some avg10=0.00 avg60=0.00 avg300=0.00 total={io}\n"
                                            f"full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
        (cg / u / "memory.pressure").write_text(f"some avg10={psi:.2f} avg60=0.00 avg300=0.00 total=0\n"
                                                f"full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
    dev = tmp / "dev_stat"
    dev.write_text(f"1 2 3 4 5 6 7 8 0 {ticks} 11\n")
    raws = {}
    for k in ("main", "aux"):
        sd = tmp / "rawns" / f"ns_{k}" / "session_1_x"
        sd.mkdir(parents=True, exist_ok=True)
        part = sd / "pm_1_x_2026101514_001.jsonl.part"
        part.write_text("x")
        t = time.time() - part_age
        os.utime(part, (t, t))
        raws[k] = sd.parent
    return cg, dev, raws


def watch_for(tmp, clock=None, **kw):
    cg, dev, raws = box(tmp, **kw)
    return lambda mem, name, enforce: U.StageWatch(mem, name, enforce, cg=cg, dev_stat=dev, raws=raws,
                                                   clock=clock or time.monotonic)


def trial_run(tmp_path, phase, units=3, mem=None, watch=None, launch=None, g10=True, **kw):
    sd = world(tmp_path, **kw)
    out = tmp_path / "out"
    out.mkdir(exist_ok=True)
    (out / U.TRIAL_FLAG).write_text(json.dumps({"phase": phase, "units": units}))
    launch = launch or Launch()
    st = U.unit(sd, H, out, "PKG", str(tmp_path / "segments_stub.py"), str(tmp_path / "reg.json"), now=NOW,
                clock=lambda: NOW, mem=mem or TrialMem(), launcher=launch, runner=FAST,
                g10_py=str(tmp_path / "g10_stub.py"), alive=lambda n: False, sleep=lambda s: None,
                watch=watch or watch_for(tmp_path))
    log = [json.loads(x) for x in (out / U.TRIAL_LOG).read_text().splitlines()] if (out / U.TRIAL_LOG).exists() else []
    return st, launch, log, out


def test_the_swap_scope_command():
    cmd = U.scope_cmd("rv4-g10-x", 300, 1800, 512)
    assert "MemoryMax=300M" in cmd and "MemorySwapMax=512M" in cmd and "MemorySwapMax=0" not in cmd
    assert "MemorySwapMax=0" in U.scope_cmd("rv4-g10-x", 500, 1800)


def test_the_cpu_quota_follows_the_stage():                                       # QMS #162
    assert "CPUQuota=100%" in U.scope_cmd("rv4-g10-x", 500, 1800)
    assert "CPUQuota=100%" in U.scope_cmd("rv4-g10-x", 300, 1800, 512)             # the swap trial is a G10 stage too
    seg = U.scope_cmd("rv4-seg-x", 300, 2400)
    assert "CPUQuota=100%" in seg                                                  # #188 R2: one core for segments
    assert sum(1 for x in seg if x.startswith("CPUQuota=")) == 1
    assert U.G10_MAX_S == 3000 and U.RUN_MAX_S == 2400


def test_188_reset_own_clears_only_its_own_failed_scope():
    """#188 R3: the exact scope, only when its Result is not success; any error resets nothing."""
    calls = []

    class Out:
        def __init__(self, s, rc=0):
            self.stdout, self.returncode = s, rc

    def fake(result, reset_rc=0):
        def run(args, **kw):
            calls.append(args)
            return Out(result + "\n") if args[:2] == ["systemctl", "show"] else Out("", reset_rc)
        return run
    assert U.reset_own("rv4-g10-a", run=fake("success")) is None and calls[-1][0] == "systemctl"
    assert U.reset_own("rv4-g10-a", run=fake("")) is None                         # no such unit: nothing to reset
    calls.clear()
    assert U.reset_own("rv4-g10-a", run=fake("timeout")) == ("timeout", True)
    assert calls[-1] == ["sudo", "-n", "systemctl", "reset-failed", "rv4-g10-a.scope"]
    assert U.reset_own("rv4-g10-a", run=fake("timeout", reset_rc=1)) == ("timeout", False)   # attempted, not confirmed
    assert U.reset_rec(("timeout", True)) == ("reset_failed", "timeout")
    assert U.reset_rec(("timeout", False)) == ("reset_attempt_failed", "timeout")

    def boom(args, **kw):
        raise OSError("no systemctl")
    assert U.reset_own("rv4-g10-a", run=boom) is None


def test_the_trial_state_comes_from_the_flag_and_the_log(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    assert U.trial_state(out) is None
    (out / U.TRIAL_FLAG).write_text(json.dumps({"phase": "baseline", "units": 2}))
    assert U.trial_state(out) == {"phase": "baseline", "units": 2, "done": 0}
    (out / U.TRIAL_LOG).write_text(json.dumps({"phase": "baseline"}) + "\n" + json.dumps({"phase": "trial"}) + "\n")
    assert U.trial_state(out)["done"] == 1
    with open(out / U.TRIAL_LOG, "a") as fh:
        fh.write(json.dumps({"phase": "baseline"}) + "\n")
    assert U.trial_state(out) is None                                                 # two baseline stages logged
    (out / U.TRIAL_FLAG).write_text(json.dumps({"phase": "trial", "units": 3}))
    assert U.trial_state(out)["phase"] == "trial"
    (out / U.TRIAL_FAILED).write_text("{}")
    assert U.trial_state(out) is None                                                 # a failed trial ends it
    (out / U.TRIAL_FAILED).unlink()
    for bad in ("{", json.dumps({"phase": "x", "units": 1}), json.dumps({"phase": "trial", "units": 0})):
        (out / U.TRIAL_FLAG).write_text(bad)
        assert U.trial_state(out) is None


def test_the_baseline_phase_measures_with_the_normal_caps(tmp_path):
    st, launch, log, out = trial_run(tmp_path, "baseline", units=1, g10=True)
    assert st == "validated" and launch.calls[0] == ("g10", U.G10_CAP_MIB, None)          # normal caps, no swap
    assert len(log) == 1 and log[0]["phase"] == "baseline" and log[0]["cap_mib"] == 500 and log[0]["swap_mib"] == 0
    assert log[0]["metrics"]["enforced"] is False and log[0]["metrics"]["polls"] >= 1 and log[0]["attempt"]
    r = json.loads((out / f"session_{SID}" / f"segments_{SID}_{H}.json").read_text())
    assert r["g10"]["status"] == "evidence used" and r["g10"]["trial"] == {"phase": "baseline", "cap_mib": 500,
                                                                           "swap_mib": 0}
    assert U.trial_state(out) is None                                                 # the one baseline stage is done


def test_the_swap_phase_uses_the_lower_ram_cap_and_bounded_swap(tmp_path):
    mem = TrialMem()
    st, launch, log, out = trial_run(tmp_path, "trial", mem=mem, g10=True)
    assert st == "validated" and launch.calls[0] == ("g10", 300, 512) and mem.caps[0] == 300
    assert log[0]["phase"] == "trial" and log[0]["cap_mib"] == 300 and log[0]["swap_mib"] == 512
    assert log[0]["metrics"]["enforced"] is True and log[0]["stop_reason"] is None
    d = [json.loads(x) for x in (out / "decisions.jsonl").read_text().splitlines()]
    assert next(x for x in d if x["stage"] == "g10")["trial"]["swap_mib"] == 512


def test_too_little_free_swap_runs_the_normal_caps_and_does_not_count(tmp_path):
    st, launch, log, out = trial_run(tmp_path, "trial", mem=TrialMem(swap_free=500), g10=True)
    assert st == "validated" and launch.calls[0] == ("g10", U.G10_CAP_MIB, None) and log == []
    r = json.loads((out / f"session_{SID}" / f"segments_{SID}_{H}.json").read_text())
    assert "free swap 500 MiB" in r["g10"]["admission"]["trial_skipped"] and "trial" not in r["g10"]


class BreachWatch:
    def __init__(self, mem, name, enforce):
        self.mem, self.n, self.m = mem, 0, {"breaches": ["main recorder io stall 900 ms in 10 s"]}

    def check(self):
        self.n += 1
        return None if self.n == 1 else "main recorder io stall 900 ms in 10 s"


def test_a_breach_stops_the_swap_stage_ends_the_trial_and_the_unit_is_retried(tmp_path):
    (tmp_path / "slow.txt").write_text("")
    st, launch, log, out = trial_run(tmp_path, "trial", watch=BreachWatch, g10=True)
    assert st == "deferred" and (out / U.TRIAL_FAILED).exists() and not (out / "G10_OFF").exists()
    assert "io stall" in json.loads((out / U.TRIAL_FAILED).read_text())["reason"]
    assert log[0]["stop_reason"].startswith("main recorder io stall")
    assert not (out / f"session_{SID}" / f"segments_{SID}_{H}.json").exists()           # no result: retried later
    sd = tmp_path / "raw" / f"session_{SID}"
    launch2 = Launch()
    st = U.unit(sd, H, out, "PKG", str(tmp_path / "segments_stub.py"), None, now=NOW, clock=lambda: NOW,
                mem=TrialMem(), launcher=launch2, runner=FAST, g10_py=str(tmp_path / "g10_stub.py"),
                alive=lambda n: False, sleep=lambda s: None, watch=BreachWatch)
    assert st == "validated" and launch2.calls[0] == ("g10", U.G10_CAP_MIB, None)         # the normal caps again


def test_a_g10_failure_under_the_trial_ends_it_and_defers(tmp_path):
    st, launch, log, out = trial_run(tmp_path, "trial", g10=True, g10_fail=True)
    assert st == "deferred" and (out / U.TRIAL_FAILED).exists() and log[0]["rc"] == 1
    assert "exit 1" in json.loads((out / U.TRIAL_FAILED).read_text())["reason"]
    assert not (out / f"session_{SID}" / f"segments_{SID}_{H}.json").exists()


def test_the_stage_watch_guards(tmp_path):
    clock = [100.0]
    cg, dev, raws = box(tmp_path / "a")
    w = U.StageWatch(Mem(), "rv4-g10-x", True, cg=cg, dev_stat=dev, raws=raws, clock=lambda: clock[0])
    assert w.check() is None
    (cg / "recorder_v4.service" / "io.pressure").write_text("some avg10=1.00 avg60=0 avg300=0 total=900000\n")
    clock[0] = 108.0
    assert "main recorder io stall 900 ms" in w.check()                               # 900 ms in 8 s > 5 %
    cg, dev, raws = box(tmp_path / "b")
    w = U.StageWatch(Mem(), "rv4-g10-x", True, cg=cg, dev_stat=dev, raws=raws, clock=lambda: clock[0])
    w.check()
    dev.write_text("1 2 3 4 5 6 7 8 0 9000 11\n")
    clock[0] += 10
    assert "root device busy 90%" in w.check()
    cg, dev, raws = box(tmp_path / "c", part_age=120)
    w = U.StageWatch(Mem(), "rv4-g10-x", True, cg=cg, dev_stat=dev, raws=raws, clock=lambda: clock[0])
    assert "liveness" in w.check()
    cg, dev, raws = box(tmp_path / "d")
    (cg / "recorder_v4_aux.service" / "io.pressure").unlink()
    w = U.StageWatch(Mem(), "rv4-g10-x", True, cg=cg, dev_stat=dev, raws=raws, clock=lambda: clock[0])
    assert w.check().startswith("trial telemetry unavailable")                        # fail closed when enforced
    w = U.StageWatch(Mem(), "rv4-g10-x", False, cg=cg, dev_stat=dev, raws=raws, clock=lambda: clock[0])
    assert w.check() is None and w.m["breaches"][0].startswith("trial telemetry")       # the baseline only records


def test_a_recreated_recorder_cgroup_is_not_a_stall_and_the_scope_peaks_are_kept(tmp_path):
    clock = [0.0]
    cg, dev, raws = box(tmp_path, io_aux=5_000_000)
    sc = cg / "rv4-g10-x.scope"
    sc.mkdir()
    (sc / "memory.peak").write_text(str(300 << 20))
    (sc / "memory.swap.peak").write_text(str(40 << 20))
    w = U.StageWatch(Mem(), "rv4-g10-x", True, cg=cg, dev_stat=dev, raws=raws, clock=lambda: clock[0])
    assert w.check() is None
    (cg / "recorder_v4_aux.service" / "io.pressure").write_text("some avg10=0 avg60=0 avg300=0 total=100\n")
    clock[0] = 9.0
    assert w.check() is None                                                          # the aux unit was restarted
    assert w.m["scope_mem_peak_b"] == 300 << 20 and w.m["scope_swap_peak_b"] == 40 << 20


def test_a_trial_log_failure_switches_the_trial_off_and_keeps_the_outcome(tmp_path, monkeypatch):
    def boom(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr(U, "trial_log", boom)
    st, launch, log, out = trial_run(tmp_path / "ok", "trial")                       # a good swap stage
    assert st == "validated" and "trial evidence not logged" in json.loads((out / U.TRIAL_FAILED).read_text())["reason"]
    st, launch, log, out = trial_run(tmp_path / "fail", "trial", g10_fail=True)      # a failed one: latched first
    assert st == "deferred" and "exit 1" in json.loads((out / U.TRIAL_FAILED).read_text())["reason"]
    real_off = U.off

    def off_fails(flag, why, hour):
        if flag.name == U.TRIAL_FAILED:
            raise OSError("read-only")
        return real_off(flag, why, hour)
    monkeypatch.setattr(U, "off", off_fails)
    st, launch, log, out = trial_run(tmp_path / "stuck", "trial")                    # cannot log, cannot switch off
    assert st == "deferred_scope_alive" and not (out / U.TRIAL_FAILED).exists()
    assert not (out / f"session_{SID}" / f"segments_{SID}_{H}.json").exists()


def test_the_trial_log_names_the_live_capture_interval(tmp_path, monkeypatch):
    raws = {"main": tmp_path / "live" / "dev", "aux": tmp_path / "live" / "second"}
    for k, r in raws.items():
        (r / f"session_17923{k}").mkdir(parents=True)
    monkeypatch.setattr(U, "RAWS", raws)
    st, launch, log, out = trial_run(tmp_path, "baseline", units=1)
    x = log[0]
    assert x["stage_start_utc"] == U.iso(NOW) and x["stage_end_utc"] == U.iso(NOW) and x["capture_hours"] == [
        time.strftime("%Y%m%d%H", time.gmtime(NOW))]
    assert x["capture_sessions"] == {"start": {"main": "session_17923main", "aux": "session_17923aux"},
                                     "end": {"main": "session_17923main", "aux": "session_17923aux"}}
    assert x["hour"] == H and x["capture_hours"] != [H]                               # input hour != live capture hour



def test_a_failing_cleanup_cannot_bypass_the_latch_or_the_scope_wait(tmp_path, monkeypatch):
    real_unlink = U.Path.unlink

    def unlink(self, missing_ok=False):
        if self.name == "g10.json":
            raise PermissionError("cannot remove")
        return real_unlink(self, missing_ok=missing_ok)
    monkeypatch.setattr(U.Path, "unlink", unlink)
    st, launch, log, out = trial_run(tmp_path, "trial", g10_fail=True)
    assert st == "deferred" and "exit 1" in json.loads((out / U.TRIAL_FAILED).read_text())["reason"]   # #146r1
    assert log[0]["rc"] == 1
    lingering = {"n": 0}

    def alive(name):
        lingering["n"] += 1
        return True
    monkeypatch.setattr(U.time, "monotonic", iter(range(0, 10 ** 6, 100)).__next__)
    sd = tmp_path / "raw" / f"session_{SID}"
    (out / U.TRIAL_FAILED).unlink()
    st = U.unit(sd, H, out, "PKG", str(tmp_path / "segments_stub.py"), None, now=NOW, clock=lambda: NOW,
                mem=TrialMem(), launcher=Launch(), runner=FAST, g10_py=str(tmp_path / "g10_stub.py"),
                alive=alive, sleep=lambda s: None, watch=watch_for(tmp_path / "w"))
    assert st == "deferred_scope_alive" and (out / U.TRIAL_FAILED).exists()           # latched, then the scope wait


# ---------------------------------------------------------------- #179r1 F3a: caps by host memory, recorded peaks
def test_the_large_caps_apply_only_on_a_large_host(tmp_path):
    assert U.stage_caps(1900) == U.SMALL_CAPS_MIB == (300, 500)
    assert U.stage_caps(3900) == U.LARGE_CAPS_MIB == (600, 800)
    assert U.stage_caps(None) == (300, 500)                                   # MemTotal unreadable: the small caps
    mi = tmp_path / "meminfo"
    mi.write_text("MemTotal:        3995000 kB\nMemFree: 1 kB\n")
    assert U.host_mem_mib(mi) == 3901 and U.host_mem_mib(tmp_path / "absent") is None


def test_a_stage_records_its_peak_and_a_missing_reading_stays_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(U, "CG", tmp_path)
    sc = tmp_path / "rv4-seg-peak.scope"
    sc.mkdir()
    (sc / "memory.peak").write_text(str(321 << 20))
    cmd = [sys.executable, "-c", "import time; time.sleep(0.3)"]
    rc, err, why, gone = FAST(cmd, "rv4-seg-peak", 5, Mem(), lambda w: None)
    assert rc == 0 and U.peak_mib("rv4-seg-peak") == 321
    rc, err, why, gone = FAST(cmd, "rv4-seg-none", 5, Mem(), lambda w: None)
    assert rc == 0 and U.peak_mib("rv4-seg-none") is None and U.peak_mib("never-ran") is None


def test_the_g10_and_result_decisions_carry_the_peak_and_the_cap(tmp_path):
    st, r = run(tmp_path / "ok", g10=True)
    d = decisions(tmp_path / "ok")
    g10 = [x for x in d if x["stage"] == "g10"]
    res = [x for x in d if x["stage"] == "result"]
    assert g10 and res and all("peak_mib" in x and x["cap_mib"] == U.G10_CAP_MIB for x in g10)
    assert all("peak_mib" in x and x["cap_mib"] == U.SEG_CAP_MIB for x in res)


def test_183_the_working_set_record_of_a_launch(tmp_path, monkeypatch):
    """#183: a sampled anon + kernel + shmem maximum, the exact cap from the launch command, the scope's
    memory.events counters, and terminal counters only when read after the end."""
    import shutil
    monkeypatch.setattr(U, "CG", tmp_path)
    sc = tmp_path / "rv4-seg-t.scope"
    sc.mkdir()

    def put(anon, kernel=1 << 20, shmem=0, oom_kill=0, with_kernel=True):
        (sc / "memory.stat").write_text(f"anon {anon}\n" + (f"kernel {kernel}\n" if with_kernel else "")
                                        + f"shmem {shmem}\nfile 900000000\n")
        (sc / "memory.events").write_text(f"low 0\nhigh 0\nmax 5\noom 0\noom_kill {oom_kill}\n")
    U.ws_launch("rv4-seg-t", ["sudo", "-p", "MemoryMax=600M", "x"], 2.0)
    r = U.WS["rv4-seg-t"]
    assert r["cap_b"] == 600 << 20 and r["launched"] and r["samples"] == 0 and r["max_b"] is None
    put(100 << 20)
    U.ws_sample("rv4-seg-t")
    put(50 << 20, shmem=1 << 20)
    U.ws_sample("rv4-seg-t")
    put(400 << 20, with_kernel=False)                       # an incomplete reading is no sample
    U.ws_sample("rv4-seg-t")
    assert r["polls"] == 3 and r["samples"] == 2 and r["max_b"] == (100 << 20) + (1 << 20)   # file cache excluded
    assert r["events"]["oom_kill"] == 0 and r["events_terminal"] is False
    put(10 << 20, oom_kill=1)
    U.ws_sample("rv4-seg-t", terminal=True)                 # read after the end: a terminal reading
    assert r["events_terminal"] is True and r["events"]["oom_kill"] == 1 and r["polls"] == 3
    U.ws_launch("rv4-seg-u", ["x"], 2.0)                    # no MemoryMax in the command: no cap
    shutil.rmtree(sc)
    U.ws_sample("rv4-seg-u", terminal=True)                 # the scope already gone: nothing terminal
    assert U.WS["rv4-seg-u"]["cap_b"] is None and U.WS["rv4-seg-u"]["events_terminal"] is False
    assert U.ws_rec("rv4-seg-u")["launch_id"] == U.WS["rv4-seg-u"]["launch_id"]
    assert U.ws_rec("rv4-seg-never-launched")["launched"] is None
    assert U.ws_rec("rv4-seg-t", ran=False) == {"metric": "ws_proxy_v1", "scope": "rv4-seg-t.scope",
                                                "launched": False, "reason": "no stage ran"}


def test_183_a_refused_launch_is_an_explicit_no_launch(tmp_path):
    rc, err, why, gone = U.run_watched(["true"], "rv4-seg-r", 10, Mem(pressure="MemAvailable 250 MiB below the 300 MiB "
                                                                           "reserve"), lambda why: None)
    assert rc is None and why and U.WS["rv4-seg-r"]["launched"] is False and "refused" in U.WS["rv4-seg-r"]["reason"]


def test_185_every_launch_is_logged_first_and_no_log_means_no_launch(tmp_path, monkeypatch):
    """#185 R4: the stage's own launch record precedes the launch; when it cannot be written nothing is launched."""
    st, r = run(tmp_path, g10=True)
    recs = [json.loads(x) for x in (tmp_path / "out" / "decisions.jsonl").read_text().splitlines()]
    stages = [x["stage"] for x in recs]
    assert stages.index("g10_launch") < stages.index("g10") and stages.index("segments_launch") < stages.index("result")
    res = [x for x in recs if x["stage"] == "result"][0]
    launch = [x for x in recs if x["stage"] == "segments_launch"][0]
    assert res["ws"]["scope"] == launch["scope"] == f"rv4-seg-{res['attempt']}.scope"
    real, calls = U.note, []
    monkeypatch.setattr(U, "note", lambda out, rec: False if rec["stage"].endswith("_launch") else real(out, rec))

    def runner(*a, **k):
        calls.append(a)
        return FAST(*a, **k)
    sd = world(tmp_path / "b")
    st = U.unit(sd, H, tmp_path / "b" / "out", "PKG", str(tmp_path / "b" / "segments_stub.py"),
                str(tmp_path / "b" / "reg.json"), now=NOW, clock=lambda: NOW, mem=Mem(), launcher=NO_SCOPE,
                runner=runner, g10_py=None, alive=lambda n: False, sleep=lambda s: None)
    assert st == "deferred" and calls == []


def test_185r2_g10_completes_only_after_its_scope_is_confirmed_empty(tmp_path, monkeypatch):
    """#185r2 R1: g10_done follows the empty-scope wait; without it, segments does not run on that evidence."""
    st, r = run(tmp_path, g10=True)
    recs = [json.loads(x) for x in (tmp_path / "out" / "decisions.jsonl").read_text().splitlines()]
    stages = [x["stage"] for x in recs]
    assert stages.index("g10") < stages.index("g10_done") < stages.index("segments_launch")
    done = recs[stages.index("g10_done")]
    assert done["outcome"] == "scope_empty" and done["ws"]["scope"] == f"rv4-g10-{done['attempt']}.scope"
    real = U.note
    monkeypatch.setattr(U, "note", lambda out, rec: False if rec["stage"] == "g10_done" else real(out, rec))
    st, r = run(tmp_path / "b", g10=True)
    stages = [json.loads(x)["stage"] for x in (tmp_path / "b" / "out" / "decisions.jsonl").read_text().splitlines()]
    assert st == "deferred" and r is None and "segments_launch" not in stages


def test_188_a_failed_scope_is_reset_only_after_its_durable_record(tmp_path, monkeypatch):
    """#188 R3: each stage's own scope, after g10_done / the result were written; never when the record failed."""
    seen = []
    monkeypatch.setattr(U, "reset_own", lambda name, run=None: seen.append(name) or ("timeout", True))
    st, r = run(tmp_path, g10=True)
    recs = [json.loads(x) for x in (tmp_path / "out" / "decisions.jsonl").read_text().splitlines()]
    stages = [x["stage"] for x in recs]
    resets = [x for x in recs if x["stage"] == "scope_reset"]
    assert [x["scope"] for x in resets] == [n + ".scope" for n in seen] and len(seen) == 2
    assert seen[0].startswith("rv4-g10-") and seen[1].startswith("rv4-seg-")
    assert stages.index("g10_done") < stages.index("scope_reset") < stages.index("segments_launch")
    assert stages[-1] == "scope_reset" and stages[-2] == "result" and resets[0]["result"] == "timeout" and resets[0]["outcome"] == "reset_failed"
    seen.clear()
    real = U.note
    monkeypatch.setattr(U, "note", lambda out, rec: False if rec["stage"] == "g10_done" else real(out, rec))
    st, r = run(tmp_path / "b", g10=True)
    assert seen == []                                                    # no durable completion: nothing reset
