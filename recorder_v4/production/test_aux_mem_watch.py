"""Tests of aux_mem_watch.py (QMS #144 R1): baseline, planned restart with verified resume and gap, suppression,
unplanned (OOM) detection, an inactive unit, an unfinished planned restart, a restart that does not resume, chunk
selection, the main-recorder warning, backfill.  Run: python -m pytest -q test_aux_mem_watch.py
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

    def __init__(self, tmp, anon_mib=100, main_headroom_mib=300):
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
        self.set_anon(anon_mib)
        m = self.cg / "recorder_v4.service"
        m.mkdir(parents=True)
        (m / "memory.max").write_text(str(527 * MIB))
        (m / "memory.stat").write_text(f"anon {(527 - main_headroom_mib) * MIB}\nfile 0\n")
        self.cur = session(self.raw, self.next_sid(), T0 - 600, T0 - 5)
        st = tmp / "state"
        st.mkdir()
        self.rec = A.Records(st, tmp / "public.jsonl")

    def next_sid(self):
        self.sid += 1
        return f"17923{self.sid:05d}_abcd{self.sid:04d}"

    def set_anon(self, mib):
        a = self.cg / A.UNIT
        a.mkdir(parents=True, exist_ok=True)
        (a / "memory.stat").write_text(f"anon {mib * MIB}\nfile {3 * MIB}\n")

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
            self.set_anon(20)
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
                          free_b=lambda: free)

    def records(self):
        p = self.rec.dir / "interruptions.jsonl"
        return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []


def test_baseline_and_quiet_runs_write_no_record(tmp_path):
    b = Box(tmp_path)
    assert b.once() == 0 and b.once() == 0
    assert b.records() == [] and not any(c[:2] == ["systemctl", "restart"] for c in b.calls)


def test_a_planned_restart_records_intent_result_and_gap(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.set_anon(175)
    old = b.cur.name
    assert b.once() == 0
    r = b.records()
    assert [x["kind"] for x in r] == ["planned_start", "planned"]
    p = r[1]
    assert p["resumed"] is True and p["restart_rc"] == 0 and p["old_session"] == old and p["new_session"] == b.cur.name
    assert p["gap_start_t"] == T0 - 5 and p["gap_end_t"] == T0 + 8 + 1 and p["gap_s"] == 14.0
    assert p["windows"] == [T0 - T0 % 900] and p["hours"] == ["2026101814"]
    assert (tmp_path / "public.jsonl").read_text().count("\n") == 2                    # the readable copy
    assert b.once() == 0 and len(b.records()) == 2                                     # no unplanned for our restart


def test_restart_suppressed_within_an_hour_and_near_the_disk_guard(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.set_anon(175)
    b.once()
    b.set_anon(180)
    b.t += 600
    b.once()                                                                          # 10 min later: suppressed
    assert [x["kind"] for x in b.records()] == ["planned_start", "planned"]
    c = Box(tmp_path / "c")
    c.once()
    c.set_anon(190)
    c.once(free=6_200_000_000)
    assert c.records() == [] and not any(x[:2] == ["systemctl", "restart"] for x in c.calls)


def test_an_oom_restart_is_recorded_as_unplanned_with_its_gap(tmp_path):
    b = Box(tmp_path)
    b.once()
    old = b.cur.name
    b.t += 300
    b.state.update(InactiveEnterTimestamp=T0 + 100, ActiveEnterTimestamp=T0 + 105, NRestarts="1")
    b.cur = session(b.raw, b.next_sid(), T0 + 108, T0 + 200)
    b.journal = "recorder_v4_aux.service: A process of this unit has been killed by the OOM killer.\n"
    b.once()
    r = b.records()
    assert [x["kind"] for x in r] == ["unplanned"]
    assert r[0]["cause"] == "oom-kill" and r[0]["old_session"] == old and r[0]["new_session"] == b.cur.name
    assert r[0]["gap_start_t"] == T0 - 5 and r[0]["gap_end_t"] == T0 + 108
    b.once()
    assert len(b.records()) == 1


def test_an_inactive_unit_is_recorded_once(tmp_path):
    b = Box(tmp_path)
    b.once()
    b.state.update(ActiveState="inactive", InactiveEnterTimestamp=T0 + 50)
    b.set_anon(190)
    b.once()
    b.once()
    assert [x["kind"] for x in b.records()] == ["inactive"]
    assert not any(c[:2] == ["systemctl", "restart"] for c in b.calls)                # never starts a stopped unit


def test_an_unfinished_planned_restart_is_recorded_on_the_next_run(tmp_path):
    b = Box(tmp_path)
    b.once()
    st = b.rec.load()
    st["planned_pending"] = T0
    b.rec.save(st)
    b.once()
    assert [x["kind"] for x in b.records()] == ["planned_incomplete"]


def test_a_restart_that_does_not_resume_exits_2(tmp_path):
    b = Box(tmp_path)
    b.resume = False
    b.once()
    b.set_anon(175)
    assert b.once() == 2
    assert b.records()[-1]["resumed"] is False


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


def test_backfill_records_a_past_interruption(tmp_path):
    b = Box(tmp_path)
    new = session(b.raw, b.next_sid(), T0 + 9, T0 + 20)
    r = A.backfill(b.cur.name, new.name, "oom-kill (2026-10-18 14:33:34 UTC)", raw=b.raw, rec=b.rec, now=lambda: T0)
    assert r["backfilled"] is True and r["gap_start_t"] == T0 - 5 and r["gap_end_t"] == T0 + 9
    assert b.records()[0]["kind"] == "unplanned"
