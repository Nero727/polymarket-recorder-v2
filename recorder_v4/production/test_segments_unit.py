"""Tests of segments_unit.py (DESIGN_QUALITY_OPS.md sections A, A5, A6; QMS #129 R1, #130, #133 R1, R2, #137).  Offline: stand-ins
for the approved segments.py and g10_bound.py, a session directory with the three hours of chunks, and a fake memory
reading (no systemd scope).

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
