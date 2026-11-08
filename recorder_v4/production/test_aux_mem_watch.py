"""Tests of aux_mem_watch.py (QMS #144 R1, #145 R1): baseline; planned restart with intent, result and a resolved gap;
suppression; an unplanned (OOM) restart; detection before the new session exists, reconciled later with growing
open coverage; an inactive unit kept open and resolved by its restart (no duplicate); an unfinished planned restart;
a restart that does not resume stays open; chunk selection; the main-recorder warning; backfill.
Run: python -m pytest -q test_aux_mem_watch.py
"""
import gzip
import json
import sys
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import aux_mem_watch as A  # noqa: E402

T0 = 1792334000.0
MIB = 1 << 20


def env(t):
    return json.dumps({"v": "raw1", "f": "x", "t": t, "m": int(t * 1e9), "k": "msg"}) + "\n"


def session(raw, sid, t_first, t_last, gz=True):
    sd = raw / f"session_{sid}"
    sd.mkdir(parents=True)
    for s in A.STREAMS:
        lines = "".join(env(t_first + k) for k in range(int(t_last - t_first) + 1))
        if gz:
            with gzip.open(sd / f"{s}_{sid}_2026101814_001.jsonl.gz", "wt") as fh:
                fh.write(lines)
        else:
            (sd / f"{s}_{sid}_2026101814_001.jsonl.part").write_text(lines)
    return sd


class Box:
    """systemctl/journalctl stand-in, a cgroup tree, the raw namespace and the clock."""

    def __init__(self, tmp, mib=100, main_headroom_mib=300):
        self.t = T0
        self.cg = tmp / "cg"
        self.raw = tmp / "raw"
        self.raw.mkdir(parents=True)
        self.state = {"ActiveState": "active", "NRestarts": "0", "ActiveEnterTimestamp": T0 - 3600,
                      "InactiveEnterTimestamp": None}
        self.journal = ""
        self.calls = []
        self.resume = True
        self.sid = 0
        self.set_mem(mib)
        m = self.cg / "recorder_v4.service"
        m.mkdir(parents=True)
        (m / "memory.max").write_text(str(527 * MIB))
        (m / "memory.stat").write_text(f"anon {(527 - main_headroom_mib) * MIB}\nfile 0\n")
        self.cur = session(self.raw, self.next_sid(), T0 - 600, T0 - 5)
        st = tmp / "state"
        st.mkdir()
        self.rec = A.Records(st, tmp / "public.jsonl")
        self.health, self.hold = tmp / "health", tmp / "HOLD"
        self.health.mkdir()

    def guard_stop(self, t, rc=0):
        day = A.time.strftime("%Y%m%d", A.time.gmtime(t))
        with open(self.health / f"health_{day}.jsonl", "a") as fh:
            fh.write(json.dumps({"t": t, "aux_guard": {"action": "aux_disk_guard_stop", "stop_rc": rc}}) + "\n")
        for d in (A.time.strftime("%Y%m%d", A.time.gmtime(t + k)) for k in (-400, 400)):
            (self.health / f"health_{d}.jsonl").touch()                 # the neighbouring day's log exists too

    def next_sid(self):
        self.sid += 1
        return f"17923{self.sid:05d}_abcd{self.sid:04d}"

    def set_mem(self, mib, kernel_mib=0):
        a = self.cg / A.UNIT
        a.mkdir(parents=True, exist_ok=True)
        (a / "memory.stat").write_text(f"anon {(mib - kernel_mib) * MIB}\nfile {3 * MIB}\nkernel {kernel_mib * MIB}\n")

    def run(self, cmd, **kw):
        self.calls.append(cmd)
        if cmd[:2] == ["systemctl", "show"]:
            out = "".join(f"{k}={'@%d' % v if isinstance(v, float) else ('' if v is None else v)}\n"
                          for k, v in self.state.items())
            return SimpleNamespace(stdout=out, returncode=0)
        if cmd[:2] == ["systemctl", "restart"]:
            self.t += 8
            self.state.update(InactiveEnterTimestamp=self.t - 3, ActiveEnterTimestamp=self.t)
            self.cur = session(self.raw, self.next_sid(), self.t + 1, self.t + 3, gz=False)
            self.set_mem(20)
            return SimpleNamespace(stdout="", returncode=0)
        if cmd[:2] == ["systemctl", "start"]:
            self.t += 6
            self.state.update(ActiveState="active", ActiveEnterTimestamp=self.t)
            self.cur = session(self.raw, self.next_sid(), self.t + 1, self.t + 3, gz=False)
            self.set_mem(20)
            return SimpleNamespace(stdout="", returncode=0)
        if cmd[0] == "journalctl":
            return SimpleNamespace(stdout=self.journal, returncode=0)
        raise AssertionError(cmd)

    def wait(self, s):
        self.t += s
        if self.resume:
            for p in self.cur.glob("*.part"):
                with open(p, "a") as fh:
                    fh.write(env(self.t))

    def once(self, free=10_000_000_000):
        return A.run_once(run=self.run, now=lambda: self.t, wait=self.wait, cg=self.cg, raw=self.raw, rec=self.rec,
                          free_b=lambda: free, health_dir=self.health, hold=self.hold)

    def records(self):
        p = self.rec.dir / "interruptions.jsonl"
        return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []

    def kinds(self):
        return [x["kind"] for x in self.records()]


def test_baseline_and_quiet_runs_write_no_record(tmp_path):
    b = Box(tmp_path)
    assert b.once() == 0 and b.once() == 0
    assert b.records() == [] and not any(c[:2] == ["systemctl", "restart"] for c in b.calls)


def test_a_planned_restart_records_intent_result_and_a_resolved_gap(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.set_mem(172, kernel_mib=4)                                                        # anon 168 + kernel 4
    old = b.cur.name
    assert b.once() == 0
    assert b.kinds() == ["planned_start", "planned", "resolved"]
    s, p, r = b.records()
    assert s["id"] == p["id"] == r["id"] and p["resumed"] is True and p["restart_rc"] == 0
    assert p["old_session"] == old and p["new_session"] == b.cur.name and r["new_session"] == b.cur.name
    assert r["gap_start_t"] == T0 - 5 and r["start_bound"] == "envelope" and r["gap_end_t"] == T0 + 8 + 1
    assert r["gap_s"] == 14.0 and r["windows"] == [T0 - T0 % 900] and r["hours"] == ["2026101814"]
    assert (tmp_path / "public.jsonl").read_text().count("\n") == 3                    # the readable copy
    assert b.once() == 0 and len(b.records()) == 3 and b.rec.load()["open"] == []      # nothing open, no unplanned


def test_restart_suppressed_within_an_hour_and_near_the_disk_guard(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.set_mem(175)
    b.once()
    b.set_mem(180)
    b.t += 600
    b.once()                                                                          # 10 min later: suppressed
    assert b.kinds() == ["planned_start", "planned", "resolved"]
    c = Box(tmp_path / "c")
    c.once()
    c.set_mem(190)
    c.once(free=6_200_000_000)
    assert c.records() == [] and not any(x[:2] == ["systemctl", "restart"] for x in c.calls)


def test_an_oom_restart_is_recorded_as_unplanned_and_resolved(tmp_path):
    b = Box(tmp_path)
    b.once()
    old = b.cur.name
    b.t += 300
    b.state.update(InactiveEnterTimestamp=T0 + 100, ActiveEnterTimestamp=T0 + 105, NRestarts="1")
    b.cur = session(b.raw, b.next_sid(), T0 + 108, T0 + 290)
    b.journal = "recorder_v4_aux.service: A process of this unit has been killed by the OOM killer.\n"
    b.once()
    assert b.kinds() == ["unplanned", "resolved"]
    u, r = b.records()
    assert u["cause"] == "oom-kill" and u["old_session"] == old and r["new_session"] == b.cur.name
    assert r["gap_start_t"] == T0 - 5 and r["gap_end_t"] == T0 + 108
    b.once()
    assert len(b.records()) == 2


def test_a_restart_seen_before_its_session_exists_is_reconciled_later(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.t += 300
    b.state.update(InactiveEnterTimestamp=T0 + 100, ActiveEnterTimestamp=T0 + 290)
    b.once()                                                                          # no new session yet
    assert b.kinds() == ["unplanned", "open"]
    o = b.records()[1]
    assert o["gap_start_t"] == T0 - 5 and o["windows"] == [T0 - T0 % 900] and o["through_t"] == T0 + 300
    b.t += 1200                                                                       # 20 min, still nothing
    b.once()
    assert b.kinds() == ["unplanned", "open", "open"] and len(b.records()[2]["windows"]) == 2   # coverage extended
    b.t += 300
    b.cur = session(b.raw, b.next_sid(), b.t - 60, b.t - 1)                            # capture resumed
    b.once()                                                                          # ActiveEnter unchanged
    assert b.kinds()[-1] == "resolved" and b.rec.load()["open"] == []
    r = b.records()[-1]
    assert r["of"] == "unplanned" and r["gap_end_t"] == b.t - 60 and len(r["windows"]) >= 3


def test_an_inactive_unit_stays_open_and_its_restart_resolves_it(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)
    b.set_mem(190)
    b.once()
    b.once()
    assert b.kinds() == ["inactive", "open"]                                          # once, with coverage
    assert not any(c[:2] == ["systemctl", "restart"] for c in b.calls)                # never starts a stopped unit
    b.t += 900
    b.state.update(ActiveState="active", ActiveEnterTimestamp=b.t - 10)
    b.cur = session(b.raw, b.next_sid(), b.t - 9, b.t - 1)
    b.set_mem(30)
    b.once()
    assert b.kinds() == ["inactive", "open", "resolved"]                             # no duplicate unplanned


def test_an_unfinished_planned_restart_is_recorded_on_the_next_run(tmp_path):
    b = Box(tmp_path)
    b.once()
    st = b.rec.load()
    st["planned_pending"] = {"id": "planned-1", "t": T0, "old_session": b.cur.name}
    b.rec.save(st)
    b.once()
    assert b.kinds() == ["planned_incomplete", "open"] and b.records()[0]["id"] == "planned-1"


def test_a_restart_that_does_not_resume_stays_open(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "FRESH_S", 60)
    b = Box(tmp_path)
    b.resume = False
    b.once()
    b.set_mem(175)
    assert b.once() == 2
    assert b.kinds() == ["planned_start", "planned", "open"] and b.records()[1]["resumed"] is False
    assert len(b.rec.load()["open"]) == 1


def test_chunk_selection_prefers_the_recovered_file_and_skips_a_torn_line(tmp_path):
    sd = tmp_path / "session_1_x"
    sd.mkdir()
    (sd / "pmb_1_x_2026101814_001.jsonl.part").write_text(env(10) + env(20) + '{"t": 3')
    assert A.last_t(sd, "pmb") == 20
    with gzip.open(sd / "pmb_1_x_2026101814_001.recovered.jsonl.gz", "wt") as fh:
        fh.write(env(10) + env(25))
    assert [p.name for p in A.chunk_files(sd, "pmb")] == ["pmb_1_x_2026101814_001.recovered.jsonl.gz"]
    assert A.last_t(sd, "pmb") == 25 and A.first_t(sd, "pmb") == 10


def test_main_headroom_warning(tmp_path, capsys):
    b = Box(tmp_path, main_headroom_mib=50)
    b.once()
    assert "WARN main recorder headroom 50 MiB" in capsys.readouterr().out


def test_backfill_opens_an_interruption_the_next_run_resolves(tmp_path):
    b = Box(tmp_path)
    old = b.cur.name
    b.once()
    b.cur = session(b.raw, b.next_sid(), T0 + 9, T0 + 20)
    A.backfill(old, "oom-kill (2026-10-18 14:33:34 UTC)", raw=b.raw, rec=b.rec, now=lambda: T0 + 30)
    b.t = T0 + 60
    b.once()
    assert b.kinds() == ["unplanned", "resolved"] and b.records()[0]["backfilled"] is True
    r = b.records()[1]
    assert r["gap_start_t"] == T0 - 5 and r["gap_end_t"] == T0 + 9


def test_an_unknown_old_boundary_keeps_the_interruption_open_until_it_is_readable(tmp_path):
    b = Box(tmp_path)
    b.once()
    old = b.cur
    hidden = tmp_path / "hidden"
    hidden.mkdir()
    spot = next(old.glob("spot_*"))
    spot.rename(hidden / spot.name)                                                   # the old spot boundary unreadable
    b.t += 300
    b.state.update(InactiveEnterTimestamp=T0 + 100, ActiveEnterTimestamp=T0 + 105)
    b.cur = session(b.raw, b.next_sid(), T0 + 108, T0 + 290)
    b.once()
    assert b.kinds() == ["unplanned", "open"]
    o = b.records()[1]
    assert o["gap_end_t"] == T0 + 108 and o["start_bound"].startswith("previous check") and o["gap_start_t"] == T0
    assert len(b.rec.load()["open"]) == 1                                             # #145r1 R1: not removed
    b.once()
    assert b.kinds() == ["unplanned", "open"]                                         # nothing new while unknown
    (hidden / spot.name).rename(spot)
    b.once()
    assert b.kinds() == ["unplanned", "open", "resolved"]
    r = b.records()[2]
    assert r["start_bound"] == "envelope" and r["gap_start_t"] == T0 - 5 and r["gap_end_t"] == T0 + 108


def test_sessions_created_between_two_checks_are_each_accounted(tmp_path):
    b = Box(tmp_path)
    b.once()
    a = b.cur.name
    bb = session(b.raw, b.next_sid(), T0 + 100, T0 + 200)                             # B: ran, then stopped
    b.cur = session(b.raw, b.next_sid(), T0 + 3700, T0 + 3800)                        # C: an hour later, capturing
    b.t = T0 + 3810
    b.state.update(InactiveEnterTimestamp=T0 + 3600, ActiveEnterTimestamp=T0 + 3690, NRestarts="2")
    b.once()
    assert b.kinds() == ["unplanned", "unplanned", "resolved", "resolved"]             # #145r1 R2: B's end chained
    r = {x["old_session"]: x for x in b.records() if x["kind"] == "resolved"}
    assert r[a]["new_session"] == bb.name and r[a]["gap_end_t"] == T0 + 100
    assert r[bb.name]["new_session"] == b.cur.name and r[bb.name]["gap_start_t"] == T0 + 200
    assert r[bb.name]["gap_end_t"] == T0 + 3700 and len(r[bb.name]["windows"]) >= 4   # the hour-long outage
    assert b.rec.load()["open"] == []


def test_an_aux_stopped_by_the_disk_guard_is_started_again_once_space_is_back(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "GUARD_RECOVERY", True)                         # the reviewed-later path
    b = Box(tmp_path)
    b.once()
    old = b.cur.name
    b.guard_stop(T0 + 40)
    b.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)
    b.t = T0 + 300
    b.once(free=7_000_000_000)                                                        # not yet 8 GB free
    assert b.kinds() == ["inactive", "open"] and not any(c[:2] == ["systemctl", "start"] for c in b.calls)
    b.t = T0 + 3600
    assert b.once(free=12_000_000_000) == 0
    k = b.kinds()
    assert k[:2] == ["inactive", "open"] and "guard_resume_start" in k and "guard_resume" in k and k[-1] == "resolved"
    g = next(x for x in b.records() if x["kind"] == "guard_resume")
    assert g["resumed"] is True and g["old_session"] == old and g["new_session"] == b.cur.name
    r = b.records()[-1]
    assert r["of"] == "inactive" and r["gap_start_t"] == T0 - 5 and r["new_session"] == b.cur.name
    b.once()
    assert "unplanned" not in b.kinds()                                               # our own start is no restart


def test_a_unit_stopped_by_hand_or_held_is_never_started(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "GUARD_RECOVERY", True)                         # the reviewed-later path
    b = Box(tmp_path)
    b.once()
    b.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)            # no guard record: by hand
    b.t = T0 + 3600
    b.once(free=20_000_000_000)
    assert not any(c[:2] == ["systemctl", "start"] for c in b.calls)
    c = Box(tmp_path / "held")
    c.once()
    c.guard_stop(T0 + 40)
    c.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)
    c.hold.write_text("operator")
    c.t = T0 + 3600
    c.once(free=20_000_000_000)
    assert not any(x[:2] == ["systemctl", "start"] for x in c.calls)
    d = Box(tmp_path / "old")
    d.once()
    d.guard_stop(T0 - 4000)                                                           # a guard stop long before
    d.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)
    d.t = T0 + 3600
    d.once(free=20_000_000_000)
    assert not any(x[:2] == ["systemctl", "start"] for x in d.calls)



def stopped_by_guard(b, g=T0 + 40, x=T0 + 50, rc=0, state="inactive"):
    b.guard_stop(g, rc)
    b.state.update(ActiveState=state, InactiveEnterTimestamp=x)
    b.t = T0 + 3600


def test_recovery_needs_one_successful_guard_stop_of_this_lifecycle(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "GUARD_RECOVERY", True)                         # the reviewed-later path
    for case, kw in (("failed unit", {"state": "failed"}), ("guard stop failed", {"rc": 1})):
        b = Box(tmp_path / case.replace(" ", "_"))
        b.once()
        stopped_by_guard(b, **kw)
        b.once(free=20_000_000_000)
        assert not any(c[:2] == ["systemctl", "start"] for c in b.calls), case
    b = Box(tmp_path / "restarted")
    b.once()
    b.guard_stop(T0 + 40)                                                             # the guard stops it ...
    b.state.update(ActiveState="active", ActiveEnterTimestamp=T0 + 100)               # ... someone starts it ...
    b.t = T0 + 120
    b.once()
    b.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 200)          # ... and stops it by hand
    b.t = T0 + 3600
    b.once(free=20_000_000_000)
    assert not any(c[:2] == ["systemctl", "start"] for c in b.calls)                  # the record is not this stop's
    b = Box(tmp_path / "twice")
    b.once()
    b.guard_stop(T0 + 30)
    stopped_by_guard(b)                                                              # two candidate records
    b.once(free=20_000_000_000)
    assert not any(c[:2] == ["systemctl", "start"] for c in b.calls)


def test_a_used_guard_record_is_not_used_again_and_an_unreadable_log_declines(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "GUARD_RECOVERY", True)                         # the reviewed-later path
    b = Box(tmp_path)
    b.once()
    stopped_by_guard(b)
    b.once(free=20_000_000_000)
    assert sum(1 for c in b.calls if c[:2] == ["systemctl", "start"]) == 1
    assert b.rec.load()["guard_used"] == [T0 + 40]
    g, why = A.guard_stop(T0 + 50, T0 - 3600, [T0 + 40], b.health)
    assert g is None and "used before" in why
    c = Box(tmp_path / "nolog")
    c.once()
    c.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)            # no health log at all
    c.t = T0 + 3600
    c.once(free=20_000_000_000)
    assert not any(x[:2] == ["systemctl", "start"] for x in c.calls)


def test_guard_recovery_is_off_by_default(tmp_path, capsys):
    assert A.GUARD_RECOVERY is False                                                  # #148r1 R1
    b = Box(tmp_path)
    b.once()
    stopped_by_guard(b)
    b.once(free=20_000_000_000)
    assert not any(c[:2] == ["systemctl", "start"] for c in b.calls)
    assert "automatic recovery is off" in capsys.readouterr().out
    assert b.kinds() == ["inactive", "open"]                                          # the gap keeps its coverage



def test_188r1_the_intent_time_is_fresh_and_persisted_before_the_restart_command(tmp_path):
    """#188r1 R1: intent_t is taken after the run's start (a later clock reading than t), written (fsynced) in
    planned_start before `systemctl restart` is called, and carried into `planned`; issued_t stays the run's start."""
    b = Box(tmp_path)
    b.once()
    b.set_mem(172, kernel_mib=4)
    seen = {}

    def run(cmd, **kw):
        if cmd[:2] == ["systemctl", "restart"]:
            seen["records"] = b.records()
        return b.run(cmd, **kw)

    def now():
        b.t += 0.001
        return b.t
    A.run_once(run=run, now=now, wait=b.wait, cg=b.cg, raw=b.raw, rec=b.rec, free_b=lambda: 10_000_000_000,
               health_dir=b.health, hold=b.hold)
    s, p = b.records()[:2]
    assert s["kind"] == "planned_start" and p["kind"] == "planned"
    assert s["intent_t"] > s["t"] and p["intent_t"] == s["intent_t"] and p["issued_t"] == s["t"]
    assert seen["records"] and seen["records"][-1]["kind"] == "planned_start"
    assert seen["records"][-1]["intent_t"] == s["intent_t"]             # on disk when the command was issued
