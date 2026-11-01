"""Tests of stop_evidence.py (DESIGN_SOAK.md L and G, QMS #180r1): a fake host (systemctl, journalctl, /proc,
session_boot records, raw sessions).  Run: python -m pytest -q test_stop_evidence.py
"""
import copy
import gzip
import hashlib
import json
import sys
import tarfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import stop_evidence as E  # noqa: E402

BOOT = "d2137d07-1323-485e-946a-e008e7f6927a"
B = BOOT.replace("-", "")
GEN = "a" * 32
PS = {"stop BIN_TRADE": False, "stop POLYBOLT": True, "meta": True, "ledger": True, "book_poller": True,
      "registry_census": True, "registry": True, "producers": True}


def sink(**kw):
    fs = {"state": "closed", "failures": {}, "unwritten": {}, "dropped": {}, "rejected_after_close": {},
          "writer_alive": False, "compressor_alive": False, "qsize": 0, "inflight": 0, "pending": 0,
          "compress_backlog": 0, "accounting": {"ctrl": {"in": 3, "out": 3, "closes": True},
                                                "pm": {"in": 9, "out": 9, "closes": True}}}
    fs.update(kw)
    return fs


class World:
    def __init__(self, tmp: Path):
        self.tmp = tmp
        for n in ("raw/dev", "raw/second", "sb", "state", "rec", "health", "proc/sys/kernel/random", "cg"):
            (tmp / n).mkdir(parents=True, exist_ok=True)
        (tmp / "proc/sys/kernel/random/boot_id").write_text(BOOT + "\n")
        (tmp / "state/installed_at").write_text("1000")
        self.t = 5000.0
        self.journal = []
        self.commands = []
        self.units = {u: {"MainPID": 0, "InvocationID": "", "ActiveState": "inactive", "SubState": "dead",
                          "ExecMainCode": 1, "ExecMainStatus": 0, "Result": "success"} for u in E.UNITS}
        self.sb_units = {u: {"status": "inactive"} for u in E.UNITS}
        self.next_pid = 700
        self.on_stop = None
        self.on_start = None
        self.c = E.Ctx(raw=tmp / "raw", sb_dir=tmp / "sb", state_dir=tmp / "state", records=tmp / "rec",
                       health_dir=tmp / "health", proc=tmp / "proc", cgroup=tmp / "cg", run=self.run,
                       now=lambda: self.t, sleep=self.advance)

    def advance(self, s):
        self.t += s

    # ---- the fake host
    def run(self, args, timeout=None):
        self.commands.append(list(args))
        if args[:2] == ["systemctl", "show"]:
            return "\n".join(f"{k}={v}" for k, v in self.units[args[2]].items()) + "\n"
        if args[:2] == ["systemctl", "stop"]:
            self.on_stop(args[2])
            return ""
        if args[:2] == ["systemctl", "start"]:
            self.on_start(args[2])
            return ""
        if args[0] == "journalctl":
            boot = args[4].split("=", 1)[1]
            inv = args[5].split("=", 1)[1]
            return "".join(json.dumps(j) + "\n" for j in self.journal if j["_BOOT_ID"] == boot and (
                j.get("INVOCATION_ID") == inv or j.get("_SYSTEMD_INVOCATION_ID") == inv))
        raise AssertionError(f"unexpected command {args}")

    def sb_record(self):
        rec = {"format": 2, "generation": GEN, "boot_id": BOOT, "t": self.t, "m_ns": 1, "reason": "change",
               "units": copy.deepcopy(self.sb_units)}
        with open(self.tmp / "sb" / "session_boot_20261101.jsonl", "a") as fh:
            fh.write(json.dumps(rec) + "\n")

    def l_record(self, unit, pid, inv, ticks, active="active", sub="running"):
        units = {u: {"pid": 0, "invocation": "", "active": "inactive", "sub": "dead", "start_ticks": None,
                     "exec_main_code": 1, "exec_main_status": 0, "result": "success"} for u in E.UNITS}
        units[unit] = {"pid": pid, "invocation": inv, "active": active, "sub": sub, "start_ticks": ticks,
                       "exec_main_code": 0, "exec_main_status": 0, "result": "success"}
        with open(self.tmp / "state" / "lifecycle_20261101.jsonl", "a") as fh:
            fh.write(json.dumps({"format": 1, "t": self.t, "boot_id": B, "units": units}) + "\n")

    def proc_up(self, pid, ticks):
        d = self.tmp / "proc" / str(pid)
        d.mkdir(exist_ok=True)
        (d / "stat").write_text(f"{pid} (python) S " + " ".join(["0"] * 18) + f" {ticks} 0 0\n")

    def proc_down(self, pid):
        p = self.tmp / "proc" / str(pid) / "stat"
        if p.exists():
            p.unlink()

    def pid1(self, inv, mid, msg, **kw):
        self.journal.append({"_BOOT_ID": B, "_PID": "1", "INVOCATION_ID": inv, "MESSAGE_ID": mid, "MESSAGE": msg,
                             "__REALTIME_TIMESTAMP": str(int(self.t * 1e6)), **kw})

    # ---- sessions
    def sdir(self, ns, sid):
        d = self.tmp / "raw" / ns / f"session_{sid}"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def chunk(self, ns, sid, stream, hour, events, part=1, t0=None):
        d = self.sdir(ns, sid)
        lines = []
        for i, ev in enumerate(events):
            lines.append(json.dumps({"v": "raw1", "s": sid, "st": stream, "f": "recorder", "e": 0, "o": i,
                                     "t": (t0 or self.t) + i, "m": 10 ** 9 * int((t0 or self.t) + i), "k": "status",
                                     "pt": "json", "p": json.dumps(ev)}))
        gz = gzip.compress(("\n".join(lines) + "\n").encode())
        name = f"{stream}_{sid}_{hour}_{part:03d}"
        (d / f"{name}.jsonl.gz").write_bytes(gz)
        (d / f"{name}.manifest.json").write_text(json.dumps({"gz": f"{name}.jsonl.gz",
                                                            "gz_sha256": hashlib.sha256(gz).hexdigest()}))

    def part(self, ns, sid, stream, t, hour="2026110120"):
        d = self.sdir(ns, sid)
        line = json.dumps({"v": "raw1", "s": sid, "st": stream, "t": t, "m": int(t * 1e9), "k": "x"})
        (d / f"{stream}_{sid}_{hour}_001.jsonl.part").write_bytes((line + "\n" + line[:20]).encode())

    def stopped(self, ns, sid, pid=513, ticks=4126, inv="inv1", rev6e=False, manifest=None, ctrl=None):
        """A session stopped and fully evidenced: clean rev 7, or the rev6e incident of S1/S2."""
        unit = E.UNIT_OF[ns]
        self.sb_units[unit] = {"status": "observed", "pid": pid, "start_ticks": ticks,
                               "sessions": [f"{ns}/session_{sid}"]}
        self.sb_record()
        self.l_record(unit, pid, inv, ticks)
        self.l_record(unit, pid, inv, ticks)                     # a repeated identical observation
        self.sb_units[unit] = {"status": "inactive"}
        self.sb_record()
        self.pid1(inv, E.MSG_STOPPING, f"Stopping {unit}.service", JOB_TYPE="stop")
        evs = [{"periodic": 1}, {"event": "session_stop", "session": sid}]
        if rev6e:
            evs.insert(1, {"event": "producer_stop_timeout", "stopped": PS, "alive": [], "errors": {}})
            self.journal.append({"_BOOT_ID": B, "_PID": str(pid), "_SYSTEMD_INVOCATION_ID": inv,
                                 "MESSAGE": json.dumps({"recorder_v4": "RAW SESSION NOT CLEAN", "status": sink(),
                                                        "producers_stopped": PS, "errors": {}})})
            self.pid1(inv, E.MSG_EXIT, f"{unit}.service: Main process exited, code=exited, status=3/NOTIMPLEMENTED",
                      EXIT_CODE="exited", EXIT_STATUS="3")
            self.pid1(inv, E.MSG_FAILED, f"{unit}.service: Failed with result 'exit-code'.", UNIT_RESULT="exit-code")
        else:
            self.pid1(inv, E.MSG_DEACTIVATED, f"{unit}.service: Deactivated successfully.")
        self.pid1(inv, E.MSG_STOPPED, f"Stopped {unit}.service", JOB_TYPE="stop", JOB_RESULT="done")
        self.chunk(ns, sid, "ctrl", "2026110117", [{"periodic": 0}])
        self.chunk(ns, sid, "ctrl", "2026110118", ctrl if ctrl is not None else evs)
        m = {"stopped_wall": self.t - 10, "clean": not rev6e, "cleanup_errors": {}, "final_sink_status": sink()}
        m.update(manifest or {})
        (self.sdir(ns, sid) / "session_manifest.json").write_text(json.dumps(m))
        self.proc_down(pid)


SID, SID2 = "1793523702_49ba4271", "1792650853_838b93e3"


@pytest.fixture
def w(tmp_path):
    return World(tmp_path)


def gate(w, ns="second", sid=SID, stop_record=None, waiver=None, resize=False):
    """Collect, with the operation record a restart operation would have persisted (its stop record, waiver and
    mode)."""
    if stop_record is not None or waiver is not None or resize:
        d = w.tmp / "state" / "operations"
        d.mkdir(exist_ok=True)
        op = {"id": f"op_{sid}", "unit": E.UNIT_OF[ns], "namespace": ns, "mode": "stop" if resize else "restart",
              "resize": resize, "waiver": (waiver or {}).get("session"), "old_session": sid, "stages": []}
        if stop_record is not None:
            op["stop_record"] = stop_record
        (d / f"op_{sid}.json").write_text(json.dumps(op))
    return E.collect(w.c, ns, sid)


# ---------------------------------------------------------------- G: a clean stop and every item
def test_a_clean_rev7_stop_passes_with_and_without_its_stop_record(w):
    w.stopped("second", SID)
    g = gate(w, stop_record={"invocation": "inv1", "exec_main_code": 1, "exec_main_status": 0, "result": "success"})
    assert g["pass"], g["items"]
    assert g["invocation"] == "inv1" and g["waived"] == [] and g["stop_command_t"] == 5000.0
    w2 = World(w.tmp.parent / "b")
    w2.stopped("second", SID)
    assert gate(w2)["pass"]
    out = w.tmp / "rec" / "second" / f"session_{SID}"
    assert {"manifest.json", "journal.jsonl", "attribution.json", "lifecycle.json", "unit_now.json", "gate.json",
            "stop_record.json"} <= {p.name for p in out.iterdir()}
    assert len(list((out / "ctrl").glob("*.jsonl.gz"))) == 2
    with tarfile.open(w.tmp / "health" / f"stop_second_session_{SID}.tar.gz") as tf:
        assert f"session_{SID}/gate.json" in tf.getnames()
    assert json.loads((w.tmp / "health" / f"gate_second_session_{SID}.json").read_text())["pass"]
    assert gate(w) == g                                           # recorded once; the record is returned again


def _fail(w, item, **kw):
    g = gate(w, **kw)
    assert not g["pass"] and not g["items"][item]["pass"], (item, g["items"])
    return g


def test_attribution_and_lifecycle_must_be_unambiguous(w, tmp_path):
    w.stopped("second", SID)
    w.sb_units["recorder_v4_aux"] = {"status": "observed", "pid": 999, "start_ticks": 1,
                                     "sessions": [f"second/session_{SID}"]}
    w.sb_record()                                                 # the session under a second process: a conflict
    assert gate(w) is None                                        # unattributable: retried first
    w.t += E.SETTLE_S
    _fail(w, "attribution")
    w2 = World(tmp_path / "b")
    w2.stopped("second", SID)
    w2.l_record("recorder_v4_aux", 513, "inv-other", 4126)       # the same tuple, another invocation
    w2.t += E.SETTLE_S
    _fail(w2, "lifecycle")
    w3 = World(tmp_path / "c")
    w3.stopped("second", SID)
    (w3.tmp / "state" / "lifecycle_20261101.jsonl").unlink()     # never observed by L
    w3.t += E.SETTLE_S
    _fail(w3, "lifecycle")


@pytest.mark.parametrize("change,item", [
    (lambda w: w.pid1("inv1", E.MSG_EXIT, "exited 1", EXIT_CODE="exited", EXIT_STATUS="1"), "exit"),
    (lambda w: w.pid1("inv1", E.MSG_FAILED, "Failed", UNIT_RESULT="exit-code"), "exit"),
    (lambda w: setattr(w, "journal", [j for j in w.journal if j.get("MESSAGE_ID") != E.MSG_DEACTIVATED]), "exit"),
    (lambda w: w.pid1("inv1", E.MSG_STOPPED, "Stopped again"), "ended"),
    (lambda w: w.proc_up(513, 4126), "ended"),
])
def test_exit_and_end_of_the_lifecycle(w, change, item):
    w.stopped("second", SID)
    change(w)
    w.t += E.SETTLE_S                                             # judged even if the end is not visible
    _fail(w, item)


@pytest.mark.parametrize("sr", [
    {"invocation": "inv1", "exec_main_code": 1, "exec_main_status": 3, "result": "exit-code"},
    {"invocation": "inv1", "exec_main_code": 2, "exec_main_status": 15, "result": "success"},
    {"invocation": "other", "exec_main_code": 1, "exec_main_status": 0, "result": "success"},
])
def test_the_stop_record_must_show_exit_0_of_the_invocation(w, sr):
    w.stopped("second", SID)
    _fail(w, "exit", stop_record=sr)


@pytest.mark.parametrize("manifest,item", [
    ({"clean": False}, "manifest_clean"),
    ({"clean": "true"}, "manifest_clean"),
    ({"cleanup_errors": {"x": "y"}}, "cleanup_errors"),
    ({"cleanup_errors": None}, "cleanup_errors"),
    ({"final_sink_status": None}, "sink"),
    ({"final_sink_status": sink(state="close_raised")}, "sink"),
    ({"final_sink_status": sink(dropped={"pm": 1})}, "sink"),
    ({"final_sink_status": sink(unwritten={"pm": 1})}, "sink"),
    ({"final_sink_status": sink(rejected_after_close={"spot": 2})}, "sink"),
    ({"final_sink_status": sink(failures={"w": "x"})}, "sink"),
    ({"final_sink_status": sink(writer_alive=True)}, "sink"),
    ({"final_sink_status": sink(compressor_alive=None)}, "sink"),
    ({"final_sink_status": sink(qsize=1)}, "sink"),
    ({"final_sink_status": sink(pending=False)}, "sink"),
    ({"final_sink_status": sink(compress_backlog=2)}, "sink"),
    ({"final_sink_status": sink(accounting={"pm": {"in": 2, "out": 1, "closes": False}})}, "sink"),
    ({"final_sink_status": sink(accounting={})}, "sink"),
])
def test_the_manifest_and_the_full_sink_predicate(w, manifest, item):
    w.stopped("second", SID, manifest=manifest)
    _fail(w, item)


def test_ctrl_evidence(w, tmp_path):
    w.stopped("second", SID, ctrl=[{"periodic": 1}])             # no session_stop
    _fail(w, "session_stop")
    w2 = World(tmp_path / "b")
    w2.stopped("second", SID, ctrl=[{"event": "session_stop", "session": "1_other"}])
    _fail(w2, "session_stop")
    w3 = World(tmp_path / "c")
    w3.stopped("second", SID, ctrl=[{"event": "producer_stop_timeout", "stopped": PS, "errors": {}},
                                    {"event": "session_stop", "session": SID}])
    _fail(w3, "no_producer_stop_timeout")
    w4 = World(tmp_path / "d")
    w4.stopped("second", SID)
    m = next((w4.tmp / "raw/second" / f"session_{SID}").glob("ctrl_*2026110118_001.manifest.json"))
    m.write_text(json.dumps({"gz_sha256": "0" * 64}))
    _fail(w4, "ctrl_chunks")


def test_resize_mode_needs_the_unit_dead_and_its_cgroup_empty(w, tmp_path):
    w.stopped("second", SID)
    assert gate(w, resize=True)["pass"]
    w2 = World(tmp_path / "b")
    w2.stopped("second", SID)
    (w2.tmp / "cg/recorder_v4_aux.service").mkdir()
    (w2.tmp / "cg/recorder_v4_aux.service/cgroup.procs").write_text("4242\n")
    _fail(w2, "units_stopped", resize=True)
    w3 = World(tmp_path / "c")
    w3.stopped("second", SID)
    w3.units["recorder_v4_aux"].update(ActiveState="deactivating", SubState="stop-sigterm")
    _fail(w3, "units_stopped", resize=True)


# ---------------------------------------------------------------- the rev6e allowlist (E0, #180-R2)
WAIVE = {"session": f"dev/{SID2}"}
SR3 = {"invocation": "inv1", "exec_main_code": 1, "exec_main_status": 3, "result": "exit-code"}


def test_the_rev6e_incident_is_waived_only_with_every_typed_record(w):
    w.stopped("dev", SID2, rev6e=True)
    g = gate(w, ns="dev", sid=SID2, stop_record=SR3, waiver=WAIVE)
    assert g["pass"], (g["items"], g["waiver_conditions"])
    assert sorted(g["waived"]) == ["exit", "manifest_clean", "no_producer_stop_timeout"]
    assert all(g["waiver_conditions"].values())


def test_without_the_waiver_or_for_another_session_the_incident_fails(w, tmp_path):
    w.stopped("dev", SID2, rev6e=True)
    g = gate(w, ns="dev", sid=SID2, stop_record=SR3)
    assert not g["pass"] and g["waived"] == []
    w2 = World(tmp_path / "b")
    w2.stopped("dev", SID2, rev6e=True)
    g = gate(w2, ns="dev", sid=SID2, stop_record=SR3, waiver={"session": "dev/1_other"})
    assert not g["pass"] and g["waived"] == []


def _rev6e(tmp, name, **kw):
    w = World(tmp / name)
    w.stopped("dev", SID2, rev6e=True, **kw)
    return w


@pytest.mark.parametrize("name,mutate,cond", [
    ("two_records", lambda w: w.journal.append(next(j for j in w.journal if "_SYSTEMD_INVOCATION_ID" in j)),
     "one_not_clean_record"),
    ("producers_false", lambda w: _ps(w, {**PS, "producers": False}), "producers_true"),
    ("other_false", lambda w: _ps(w, {**PS, "ledger": False}), "only_feed_stops_false"),
    ("untyped", lambda w: _ps(w, {**PS, "stop POLYBOLT": "yes"}), "producers_stopped_typed"),
    ("errors", lambda w: _ps(w, PS, errors={"stop BIN_TRADE": "TimeoutError"}), "errors_empty"),
    ("exit_1", lambda w: _exit(w, "1"), "exit_3"),
])
def test_each_waiver_condition_is_required(tmp_path, name, mutate, cond):
    w = _rev6e(tmp_path, name)
    mutate(w)
    g = gate(w, ns="dev", sid=SID2, stop_record=None if name == "exit_1" else SR3, waiver=WAIVE)
    assert not g["pass"] and g["waived"] == [] and g["waiver_conditions"][cond] is False


def _ps(w, ps, errors=None):
    for j in w.journal:
        if "_SYSTEMD_INVOCATION_ID" in j:
            j["MESSAGE"] = json.dumps({"recorder_v4": "RAW SESSION NOT CLEAN", "producers_stopped": ps,
                                       "errors": errors or {}})


def _exit(w, st):
    for j in w.journal:
        if j.get("MESSAGE_ID") == E.MSG_EXIT:
            j["EXIT_STATUS"] = st


def test_the_ctrl_event_must_match_and_unwaived_items_still_bind(tmp_path):
    w = _rev6e(tmp_path, "ctrl", ctrl=[{"event": "producer_stop_timeout", "stopped": {**PS, "meta": False},
                                        "errors": {}}, {"event": "session_stop", "session": SID2}])
    g = gate(w, ns="dev", sid=SID2, stop_record=SR3, waiver=WAIVE)
    assert not g["pass"] and g["waiver_conditions"]["one_matching_ctrl_event"] is False
    for name, kw, item in (("sink", {"manifest": {"final_sink_status": sink(dropped={"spot": 1})}}, "sink"),
                           ("cleanup", {"manifest": {"cleanup_errors": {"x": "y"}}}, "cleanup_errors"),
                           ("stop", {"ctrl": [{"event": "producer_stop_timeout", "stopped": PS, "errors": {}}]},
                            "session_stop")):
        w = _rev6e(tmp_path, name, **kw)
        g = gate(w, ns="dev", sid=SID2, stop_record=SR3, waiver=WAIVE)
        assert not g["pass"] and not g["items"][item]["pass"] and item not in g["waived"], name
    w = _rev6e(tmp_path, "sr0")
    g = gate(w, ns="dev", sid=SID2, stop_record={**SR3, "exec_main_status": 0}, waiver=WAIVE)
    assert not g["pass"] and g["waiver_conditions"]["exit_3"] is False


# ---------------------------------------------------------------- collection and L
def test_collection_waits_for_the_end_of_the_lifecycle_then_judges(w):
    w.stopped("second", SID)
    stopped = [j for j in w.journal if j.get("MESSAGE_ID") == E.MSG_STOPPED]
    w.journal = [j for j in w.journal if j.get("MESSAGE_ID") != E.MSG_STOPPED]
    assert gate(w) is None                                        # not yet visible: retried
    w.t += E.SETTLE_S
    g = gate(w)
    assert g is not None and not g["pass"] and not g["items"]["ended"]["pass"]
    assert stopped


def test_pending_stops_only_after_the_installation(w):
    w.stopped("second", SID)
    (w.tmp / "state/installed_at").write_text(str(w.t))         # installed after that stop
    assert E.pending_stops(w.c) == []
    (w.tmp / "state/installed_at").write_text("1000")
    assert E.pending_stops(w.c) == [f"second/{SID}"]
    (w.tmp / "state/installed_at").write_text(str(w.t))
    assert E.pending_stops(w.c) == [f"second/{SID}"]           # once queued, it stays queued until collected


def test_lifecycle_observation_needs_two_equal_reads_and_records_changes_and_heartbeats(w):
    w.units["recorder_v4"].update(MainPID=513, InvocationID="inv1", ActiveState="active", SubState="running")
    w.proc_up(513, 4126)
    obs = E.observe(w.run, w.tmp / "proc")
    assert obs["boot_id"] == B and obs["units"]["recorder_v4"]["start_ticks"] == 4126
    state = w.tmp / "state"
    assert E.record_lifecycle(obs, state, w.tmp / "health", w.t)
    assert not E.record_lifecycle(obs, state, w.tmp / "health", w.t + 60)
    assert E.record_lifecycle(obs, state, w.tmp / "health", w.t + E.HEARTBEAT_S)
    n = [0]
    real = w.run

    def flaky(args, timeout=None):
        out = real(args)
        if args[:2] == ["systemctl", "show"] and args[2] == "recorder_v4":
            n[0] += 1
            out = out.replace("MainPID=513", f"MainPID={513 + n[0]}")
        return out
    assert E.observe(flaky, w.tmp / "proc") is None
    assert (w.tmp / "health" / "lifecycle_19700101.jsonl").exists() or list((w.tmp / "health").glob("lifecycle_*"))


def test_envelope_readers_stream_and_ignore_a_partial_last_line(w):
    w.part("second", SID, "pmb", 4990.0)
    p = next((w.tmp / "raw/second" / f"session_{SID}").glob("pmb_*.part"))
    assert E.last_envelope(p)["t"] == 4990.0 and E.first_envelope(p)["t"] == 4990.0
    w.chunk("second", SID, "spot", "2026110119", [{"a": 1}, {"a": 2}], t0=100.0)
    g = next((w.tmp / "raw/second" / f"session_{SID}").glob("spot_*.jsonl.gz"))
    assert E.first_envelope(g)["t"] == 100.0 and E.last_envelope(g)["t"] == 101.0


# ---------------------------------------------------------------- the restart operation
def running(w, unit, sid, pid, inv, ticks):
    w.units[unit].update(MainPID=pid, InvocationID=inv, ActiveState="active", SubState="running", ExecMainCode=0,
                         ExecMainStatus=0, Result="success")
    w.proc_up(pid, ticks)
    w.sb_units[unit] = {"status": "observed", "pid": pid, "start_ticks": ticks,
                        "sessions": [f"{E.UNITS[unit]}/session_{sid}"]}
    w.sb_record()
    for s in E.CAPTURE_STREAMS[unit]:
        w.part(E.UNITS[unit], sid, s, w.t - 5)


def args(**kw):
    a = dict(restart=None, stop=None, resize=False, waiver=None, expect_session=None, aux_session=None,
             coverage_dir=None, window_min=None, avoid=None, min_free_bytes=None, wait_new_s=60, report=None)
    a.update(kw)
    return SimpleNamespace(**a)


def wire_restart(w, unit, old, new, exit_status=0, rev6e=False):
    ns = E.UNITS[unit]

    def stop(u):
        pid = w.units[u]["MainPID"]
        inv = w.units[u]["InvocationID"]
        w.pid1(inv, E.MSG_STOPPING, "Stopping", JOB_TYPE="stop")
        if rev6e:
            w.journal.append({"_BOOT_ID": B, "_PID": str(pid), "_SYSTEMD_INVOCATION_ID": inv,
                              "MESSAGE": json.dumps({"recorder_v4": "RAW SESSION NOT CLEAN",
                                                     "producers_stopped": PS, "errors": {}})})
            w.pid1(inv, E.MSG_EXIT, "exited 3", EXIT_CODE="exited", EXIT_STATUS="3")
            w.pid1(inv, E.MSG_FAILED, "Failed", UNIT_RESULT="exit-code")
        else:
            w.pid1(inv, E.MSG_DEACTIVATED, "Deactivated successfully.")
        w.pid1(inv, E.MSG_STOPPED, "Stopped", JOB_RESULT="done")
        evs = [{"event": "session_stop", "session": old}]
        if rev6e:
            evs.insert(0, {"event": "producer_stop_timeout", "stopped": PS, "errors": {}})
        w.chunk(ns, old, "ctrl", "2026110120", evs)
        for s in E.CAPTURE_STREAMS[unit]:
            w.chunk(ns, old, s, "2026110120", [{"x": 1}], part=2, t0=w.t - 1)
        (w.sdir(ns, old) / "session_manifest.json").write_text(json.dumps(
            {"stopped_wall": w.t, "clean": not rev6e, "cleanup_errors": {}, "final_sink_status": sink()}))
        w.proc_down(pid)
        w.units[u].update(MainPID=0, ActiveState="inactive", SubState="dead", ExecMainCode=1,
                          ExecMainStatus=exit_status, Result="success" if exit_status == 0 else "exit-code")
        w.sb_units[u] = {"status": "inactive"}
        w.sb_record()

    def start(u):
        w.t += 10                                                 # the new session starts after the old one's end
        running(w, u, new, 800, "inv2", 9000)
    w.on_stop, w.on_start = stop, start


def test_restart_gates_the_old_session_and_waits_for_the_new_one(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "1793600000_aaaa0001")
    rc, rep = E.operate(w.c, args(restart="recorder_v4_aux"))
    assert rc == 0, rep
    assert rep["gate_pass"] and rep["new_session"] == "1793600000_aaaa0001"
    assert rep["stop_record"]["exec_main_status"] == 0 and rep["boundaries"]["pmb"]["gap_wall_s"] > 0
    stops = [c for c in w.commands if c[:2] == ["systemctl", "stop"]]
    starts = [c for c in w.commands if c[:2] == ["systemctl", "start"]]
    assert len(stops) == 1 and len(starts) == 1 and w.commands.index(stops[0]) < w.commands.index(starts[0])


def test_a_failed_precheck_stops_nothing(w):
    running(w, "recorder_v4", SID2, 513, "inv1", 4126)
    running(w, "recorder_v4_aux", SID, 600, "invA", 5000)
    wire_restart(w, "recorder_v4", SID2, "1793600000_aaaa0002")
    for kw in ({"expect_session": "dev/1_other"}, {"aux_session": "1_other"}, {"window_min": "60-61"},
               {"avoid": "00:00-23:59"}):
        rc, rep = E.operate(w.c, args(restart="recorder_v4", **kw))
        assert rc == 3 and rep["precheck"], kw
    w.part("second", SID, "pmb", w.t - 300)                      # the aux stopped capturing
    rc, rep = E.operate(w.c, args(restart="recorder_v4", aux_session=SID))
    assert rc == 3 and "not capturing" in rep["precheck"][0]
    assert not [c for c in w.commands if c[1:2] in (["stop"], ["start"])]


def test_the_e0_restart_passes_only_with_the_waiver_for_its_session(w, tmp_path):
    running(w, "recorder_v4", SID2, 513, "inv1", 4126)
    running(w, "recorder_v4_aux", SID, 600, "invA", 5000)
    w.l_record("recorder_v4", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4", SID2, "1793600000_aaaa0002", exit_status=3, rev6e=True)
    rc, rep = E.operate(w.c, args(restart="recorder_v4", waiver=f"dev/{SID2}", expect_session=f"dev/{SID2}",
                                  aux_session=SID))
    assert rc == 0, rep
    assert sorted(rep["gate_waived"]) == ["exit", "manifest_clean", "no_producer_stop_timeout"]
    w2 = World(tmp_path / "b")
    running(w2, "recorder_v4", SID2, 513, "inv1", 4126)
    w2.l_record("recorder_v4", 513, "inv1", 4126)
    wire_restart(w2, "recorder_v4", SID2, "1793600000_aaaa0002", exit_status=3, rev6e=True)
    rc, rep = E.operate(w2.c, args(restart="recorder_v4"))
    assert rc == 2 and rep["gate_pass"] is False


def test_stop_in_resize_mode_does_not_start(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "unused")
    rc, rep = E.operate(w.c, args(stop="recorder_v4_aux", resize=True))
    g = json.loads((w.tmp / "rec/second" / f"session_{SID}" / "gate.json").read_text())
    assert rc == 0 and rep["gate_pass"] and g["resize"] and g["items"]["units_stopped"]["pass"]
    assert not [c for c in w.commands if c[:2] == ["systemctl", "start"]]


def test_a_failing_stop_command_still_starts_the_unit_and_fails_the_operation(w):
    import subprocess
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "1793600000_aaaa0001")
    real = w.run

    def stop_fails(args, timeout=None):
        out = real(args, timeout)
        if args[:2] == ["systemctl", "stop"]:
            raise subprocess.CalledProcessError(1, args)
        return out
    w.c.run = stop_fails
    rc, rep = E.operate(w.c, args(restart="recorder_v4_aux"))
    assert rc == 2 and rep["stop_rc"] == 1 and rep["start_rc"] == 0 and rep["errors"] == ["systemctl stop 1"]
    assert [c[:2] for c in w.commands if c[0] == "systemctl" and c[1] in ("stop", "start")] == \
        [["systemctl", "stop"], ["systemctl", "start"]]
    assert rep["new_session"] == "1793600000_aaaa0001"            # the new session is still awaited and recorded


# ---------------------------------------------------------------- #181 regressions
NEW2 = "1793600000_aaaa0002"


def both_running(w):
    running(w, "recorder_v4", SID2, 513, "inv1", 4126)
    running(w, "recorder_v4_aux", SID, 600, "invA", 5000)
    w.l_record("recorder_v4", 513, "inv1", 4126)


def no_stop_or_start(w):
    return not [c for c in w.commands if c[:2] in (["systemctl", "stop"], ["systemctl", "start"])]


def test_r1_the_aux_precheck_binds_its_live_lifecycle_and_boot(w, tmp_path):
    both_running(w)
    wire_restart(w, "recorder_v4", SID2, NEW2)
    # the aux died: session_boot's newest record and the part files are still fresh
    w.units["recorder_v4_aux"].update(MainPID=0, ActiveState="inactive", SubState="dead")
    rc, op = E.operate(w.c, args(restart="recorder_v4", aux_session=SID))
    assert rc == 3 and "not active" in op["precheck"][0]
    # replaced by a process that session_boot's newest record does not list yet
    w.units["recorder_v4_aux"].update(MainPID=601, ActiveState="active", SubState="running")
    w.proc_up(601, 5100)
    rc, op = E.operate(w.c, args(restart="recorder_v4", aux_session=SID))
    assert rc == 3 and no_stop_or_start(w)
    # session_boot's newest record is of another boot: neither the main's nor the aux's session binds
    w2 = World(tmp_path / "b")
    both_running(w2)
    sb = w2.tmp / "sb" / "session_boot_20261101.jsonl"
    last = json.loads(sb.read_text().splitlines()[-1])
    last["boot_id"] = "11111111-2222-3333-4444-555555555555"
    with open(sb, "a") as fh:
        fh.write(json.dumps(last) + "\n")
    rc, op = E.operate(w2.c, args(restart="recorder_v4", aux_session=SID))
    assert rc == 3 and no_stop_or_start(w2)
    assert E.observed_session(last, "recorder_v4", 513, 4126, B) is None


def test_r1_the_aux_coverage_hour_must_be_recent_and_ok(w):
    both_running(w)
    wire_restart(w, "recorder_v4", SID2, NEW2)
    cov = w.tmp / "cov"
    cov.mkdir()
    a = args(restart="recorder_v4", aux_session=SID, coverage_dir=str(cov))
    rc, op = E.operate(w.c, a)
    assert rc == 3 and "coverage" in op["precheck"][0]                     # no coverage file
    f = cov / f"coverage_second_{time.strftime('%Y%m%d%H', time.gmtime(w.t - 3600))}.json"
    f.write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "unknown"}}}))
    rc, op = E.operate(w.c, a)
    assert rc == 3 and "coverage" in op["precheck"][0] and no_stop_or_start(w)
    f.unlink()
    old = cov / "coverage_second_1969123100.json"                          # an old hour, even if ok
    old.write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "ok"}}}))
    w.t += 3 * 3600
    for u, sid in (("recorder_v4", SID2), ("recorder_v4_aux", SID)):
        for s in E.CAPTURE_STREAMS[u]:
            w.part(E.UNITS[u], sid, s, w.t - 5)
    rc, op = E.operate(w.c, a)
    assert rc == 3 and no_stop_or_start(w)
    old.unlink()
    (cov / f"coverage_second_{time.strftime('%Y%m%d%H', time.gmtime(w.t - 3600))}.json").write_text(
        json.dumps({"sessions": {f"session_{SID}": {"status": "ok"}}}))
    rc, op = E.operate(w.c, a)
    assert rc == 0 and op["new_observed_after_s"] is not None


def test_r2_a_lifecycle_killed_without_a_final_manifest_gets_a_durable_failed_gate(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    prev = E.observe(w.run, w.tmp / "proc")
    E.record_lifecycle(prev, w.tmp / "state", None, w.t)
    (w.sdir("second", SID) / "session_manifest.json").write_text(json.dumps({"anchor_wall": 1}))   # no stopped_wall
    w.proc_down(513)
    w.units["recorder_v4_aux"].update(MainPID=0, ActiveState="failed", SubState="failed", ExecMainCode=2,
                                      ExecMainStatus=9, Result="oom-kill")
    w.pid1("inv1", E.MSG_EXIT, "killed", EXIT_CODE="killed", EXIT_STATUS="9")
    w.pid1("inv1", E.MSG_FAILED, "Failed", UNIT_RESULT="oom-kill")
    E.queue_ended(w.c, prev, E.observe(w.run, w.tmp / "proc"))
    assert E.pending_stops(w.c) == [f"second/{SID}"]
    assert E.collect(w.c, "second", SID) is None                            # no "Stopped" yet: settling
    w.t += E.SETTLE_S
    c2 = E.Ctx(raw=w.tmp / "raw", sb_dir=w.tmp / "sb", state_dir=w.tmp / "state", records=w.tmp / "rec",
               health_dir=w.tmp / "health", proc=w.tmp / "proc", cgroup=w.tmp / "cg", run=w.run, now=lambda: w.t)
    g = E.collect(c2, "second", SID)                                        # a restarted collector
    assert g is not None and not g["pass"]
    assert not g["items"]["exit"]["pass"] and not g["items"]["manifest_clean"]["pass"]
    assert not g["items"]["sink"]["pass"]
    assert (w.tmp / "rec/second" / f"session_{SID}" / "gate.json").exists() and E.pending_stops(c2) == []


def test_r2_an_ended_lifecycle_without_a_session_is_recorded_failed(w):
    w.units["recorder_v4_aux"].update(MainPID=513, InvocationID="inv9", ActiveState="active", SubState="running")
    w.proc_up(513, 4126)
    prev = E.observe(w.run, w.tmp / "proc")
    w.proc_down(513)
    w.units["recorder_v4_aux"].update(MainPID=0, ActiveState="inactive", SubState="dead")
    E.queue_ended(w.c, prev, E.observe(w.run, w.tmp / "proc"))
    key = "second/lifecycle:inv9"
    entry = json.loads((w.tmp / "state/pending.json").read_text())[key]
    assert E.resolve_lifecycle(w.c, key, entry) is None
    w.t += E.SETTLE_S
    r = E.resolve_lifecycle(w.c, key, entry)
    assert r["pass"] is False and (w.tmp / "rec/second/lifecycle_inv9.json").exists()
    assert key not in json.loads((w.tmp / "state/pending.json").read_text())


def test_r3_a_failing_show_after_the_stop_still_starts_and_every_stage_persists(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "1793600000_aaaa0001")
    real, st = w.run, {}

    def flaky(args, timeout=None):
        out = real(args, timeout)
        if args[:2] == ["systemctl", "stop"]:
            st["stopped"] = True
        elif args[:2] == ["systemctl", "show"] and st.get("stopped") and not st.get("failed"):
            st["failed"] = True
            raise RuntimeError("show failed")
        return out
    w.c.run = flaky
    rep = w.tmp / "op.json"
    with pytest.raises(RuntimeError):
        E.operate(w.c, args(restart="recorder_v4_aux", report=str(rep)))
    op = json.loads(rep.read_text())
    assert [s["stage"] for s in op["stages"]] == ["stop_issued", "stopped", "start_issued", "started"]
    assert op["start_rc"] == 0 and E.recover_ops(w.c) == []                 # started: nothing to recover
    g = E.collect(w.c, "second", SID)                                       # the queued stop, collected later
    assert g is not None and "stop_record.json" not in g["files"]
    assert not g["pass"] and not g["items"]["exit"]["pass"]                  # #181r1-R3: exit status unknown
    assert "stop status is missing" in g["items"]["exit"]["why"]


def test_r3_a_delayed_journal_is_collected_later_with_the_operations_stop_record_and_waiver(w):
    both_running(w)
    wire_restart(w, "recorder_v4", SID2, NEW2, exit_status=3, rev6e=True)
    held, orig = [], w.on_stop

    def stop(u):
        orig(u)
        held.extend(j for j in w.journal if j.get("MESSAGE_ID") == E.MSG_STOPPED)
        w.journal = [j for j in w.journal if j.get("MESSAGE_ID") != E.MSG_STOPPED]
    w.on_stop = stop
    rc, op = E.operate(w.c, args(restart="recorder_v4", waiver=f"dev/{SID2}"))
    assert rc == 2 and op["gate_pass"] is None                              # not visible within the operation
    w.journal.extend(held)
    g = E.collect(w.c, "dev", SID2)                                         # a later cron run
    assert g["pass"] and sorted(g["waived"]) == ["exit", "manifest_clean", "no_producer_stop_timeout"]
    assert "stop_record.json" in g["files"] and "waiver.json" in g["files"]


def test_r3_a_signal_during_the_stop_still_starts_the_unit(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "1793600000_aaaa0001")
    real = w.run

    def stop_then_term(args, timeout=None):
        out = real(args, timeout)
        if args[:2] == ["systemctl", "stop"]:
            raise E.Interrupted(15)
        return out
    w.c.run = stop_then_term
    rep = w.tmp / "op.json"
    with pytest.raises(E.Interrupted):
        E.operate(w.c, args(restart="recorder_v4_aux", report=str(rep)))
    op = json.loads(rep.read_text())
    assert [s["stage"] for s in op["stages"]] == ["stop_issued", "start_issued", "started"] and op["start_rc"] == 0
    cmds = [c[:2] for c in w.commands if c[:2] in (["systemctl", "stop"], ["systemctl", "start"])]
    assert cmds == [["systemctl", "stop"], ["systemctl", "start"]]


def test_r3_r4_an_operation_ended_after_its_stop_is_recovered_once(w):
    d = w.tmp / "state" / "operations"
    d.mkdir()
    stages = [{"stage": "stop_issued", "t": 1}, {"stage": "stopped", "t": 2}]
    ops_in = {"1_recorder_v4": {"unit": "recorder_v4", "namespace": "dev", "mode": "restart", "old_session": SID2,
                                "stages": stages},
              "2_recorder_v4_aux": {"unit": "recorder_v4_aux", "namespace": "second", "mode": "stop", "resize": True,
                                    "old_session": SID, "stages": stages[:1]},
              "3_recorder_v4": {"unit": "recorder_v4", "namespace": "dev", "mode": "restart", "old_session": SID2,
                                "start_rc": 1, "stages": stages + [{"stage": "started", "t": 3}]}}
    for k, v in ops_in.items():
        (d / f"{k}.json").write_text(json.dumps({"id": k, **v}))
    w.on_start = lambda u: w.units[u].update(ActiveState="active", MainPID=900)
    ops = {o["id"]: o for o in E.recover_ops(w.c)}
    assert ops["1_recorder_v4"]["stages"][-1]["stage"] == "recovered"
    assert ops["1_recorder_v4"]["recovery_start_rc"] == 0
    assert ops["2_recorder_v4_aux"]["stages"][-1]["stage"] == "noted_incomplete"   # a stop operation: never started
    assert ops["3_recorder_v4"]["stages"][-1]["stage"] == "recovered"              # its start had failed
    assert [c[2] for c in w.commands if c[:2] == ["systemctl", "start"]] == ["recorder_v4"]
    assert E.recover_ops(w.c) == []                                                # once


def test_r5_a_failed_publication_is_retried_from_the_committed_evidence(w):
    import shutil
    w.stopped("second", SID)
    shutil.rmtree(w.tmp / "health")                                         # absent at the collection
    g = gate(w)
    assert g["pass"] and not (w.tmp / "state/published" / f"second_session_{SID}").exists()
    assert gate(w) == g                                                     # still unpublished: retried, not lost
    (w.tmp / "health").mkdir()
    assert gate(w) == g and (w.tmp / "state/published" / f"second_session_{SID}").exists()
    tar = (w.tmp / "health" / f"stop_second_session_{SID}.tar.gz").read_bytes()
    assert json.loads((w.tmp / "health" / f"gate_second_session_{SID}.json").read_text()) == g
    assert E.tar_of(w.tmp / "rec/second" / f"session_{SID}", f"session_{SID}") == tar           # reproducible


# ---------------------------------------------------------------- #181r1 regressions
def test_r1_timing_is_the_returned_sessions_first_observation_from_the_start_reference(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "1793600000_aaaa0001")
    t_start = {}

    def start_late(u):                                                      # first observed 350 s after the start
        t_start["t"] = w.t
        w.t += 10
        w.units[u].update(MainPID=800, InvocationID="inv2", ActiveState="active", SubState="running", ExecMainCode=0,
                          ExecMainStatus=0, Result="success")
        w.proc_up(800, 9000)
        w.sb_units[u] = {"status": "observed", "pid": 800, "start_ticks": 9000,
                         "sessions": [f"second/session_1793600000_aaaa0001"]}
        rec_t = w.t
        w.t = t_start["t"] + 350
        w.sb_record()
        w.t = rec_t
        for s in E.CAPTURE_STREAMS[u]:
            w.part("second", "1793600000_aaaa0001", s, w.t + 400)          # capturing whenever we look
    w.on_start = start_late
    slow = [0]
    real_collect = E.collect

    def slow_collect(c, ns, sid):                                           # a collection that takes 120 s
        if not slow[0]:
            slow[0] = 1
            w.t += 120
        return real_collect(c, ns, sid)
    E.collect, saved = slow_collect, E.collect
    try:
        rc, op = E.operate(w.c, args(restart="recorder_v4_aux"))
    finally:
        E.collect = saved
    assert op["new_session"] == "1793600000_aaaa0001"
    assert op["new_observed_after_s"] == pytest.approx(350.0)               # not 350 - 120 - 10
    assert op["start_reference"] == t_start["t"] and op["new_first_observation"]["sha256"]


def test_r1_a_candidate_that_is_not_returned_leaves_no_timing(w):
    running(w, "recorder_v4_aux", SID, 513, "inv1", 4126)
    w.l_record("recorder_v4_aux", 513, "inv1", 4126)
    wire_restart(w, "recorder_v4_aux", SID, "unused")
    A, Bs = "1793600000_aaaa000a", "1793600000_aaaa000b"
    ref = {}

    def start(u):                                                           # candidate A: observed, not capturing
        ref["t"] = w.t
        w.t += 20
        w.units[u].update(MainPID=800, InvocationID="inv2", ActiveState="active", SubState="running")
        w.proc_up(800, 9000)
        w.sb_units[u] = {"status": "observed", "pid": 800, "start_ticks": 9000, "sessions": [f"second/session_{A}"]}
        w.sb_record()
    w.on_start = start
    switched = [0]

    def sleep(s):                                                           # A dies; B observed 40 s later, capturing
        w.t += s
        if not switched[0]:
            switched[0] = 1
            w.proc_down(800)
            w.units["recorder_v4_aux"].update(MainPID=801, InvocationID="inv3")
            w.proc_up(801, 9100)
            w.sb_units["recorder_v4_aux"] = {"status": "observed", "pid": 801, "start_ticks": 9100,
                                             "sessions": [f"second/session_{Bs}"]}
            w.sb_record()
            for st in E.CAPTURE_STREAMS["recorder_v4_aux"]:
                w.part("second", Bs, st, w.t)
    w.c.sleep = sleep
    rc, op = E.operate(w.c, args(restart="recorder_v4_aux"))
    assert op["new_session"] == Bs
    b_rec = op["new_first_observation"]
    assert op["new_observed_after_s"] == pytest.approx(b_rec["t"] - ref["t"]) and b_rec["t"] > ref["t"] + 20


def test_r2_an_aux_dying_during_the_main_operation_is_still_reconciled(w):
    both_running(w)
    w.l_record("recorder_v4_aux", 600, "invA", 5000)
    E.advance(w.c, E.observe(w.run, w.tmp / "proc"))                        # the preceding cron's baseline
    wire_restart(w, "recorder_v4", SID2, NEW2)
    orig = w.on_stop

    def stop(u):                                                            # the aux is OOM-killed meanwhile
        orig(u)
        w.proc_down(600)
        w.units["recorder_v4_aux"].update(MainPID=0, ActiveState="failed", SubState="failed", Result="oom-kill")
        w.pid1("invA", E.MSG_EXIT, "killed", EXIT_CODE="killed", EXIT_STATUS="9")
    w.on_stop = stop
    E.operate(w.c, args(restart="recorder_v4"))
    assert f"second/{SID}" in E.pending_stops(w.c)                          # queued by the operation's own advance
    w.t += E.SETTLE_S
    c2 = E.Ctx(raw=w.tmp / "raw", sb_dir=w.tmp / "sb", state_dir=w.tmp / "state", records=w.tmp / "rec",
               health_dir=w.tmp / "health", proc=w.tmp / "proc", cgroup=w.tmp / "cg", run=w.run, now=lambda: w.t)
    g = E.collect(c2, "second", SID)
    assert g is not None and not g["pass"]


def test_r2_an_aux_replaced_before_the_operations_first_observation_is_queued(w):
    both_running(w)
    E.advance(w.c, E.observe(w.run, w.tmp / "proc"))                        # the preceding cron's baseline
    w.proc_down(600)                                                        # replaced since: a new aux process
    w.units["recorder_v4_aux"].update(MainPID=601, InvocationID="invB")
    w.proc_up(601, 5100)
    w.sb_units["recorder_v4_aux"] = {"status": "observed", "pid": 601, "start_ticks": 5100,
                                     "sessions": ["second/session_1793600000_cccc0001"]}
    w.sb_record()
    wire_restart(w, "recorder_v4", SID2, NEW2)
    E.operate(w.c, args(restart="recorder_v4"))
    assert f"second/{SID}" in E.pending_stops(w.c)
