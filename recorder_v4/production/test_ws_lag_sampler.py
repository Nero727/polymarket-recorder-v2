"""Offline tests for ws_lag_sampler.py (QMS #157): a fake /proc and cgroup tree (readlink injected), fake clocks.
Run from recorder_v4/production:  python -m pytest -q test_ws_lag_sampler.py"""
import json
from pathlib import Path

import pytest

import ws_lag_sampler as W

HDR = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"


def row(sl, local, rem, tx, rx, inode, st="01"):
    return f"   {sl}: {local} {rem} {st} {tx:08X}:{rx:08X} 00:00000000 00000000   997        0 {inode} 1 0\n"


class Box:
    def __init__(self, root: Path):
        self.proc, self.cg, self.links = root / "proc", root / "cg", {}
        (self.proc / "sys/kernel/random").mkdir(parents=True)
        (self.proc / "sys/kernel/random/boot_id").write_text("d2137d07-1323-485e-946a-e008e7f6927a\n")
        (self.proc / "pressure").mkdir()
        (self.proc / "pressure/cpu").write_text("some avg10=1.00 avg60=1.00 avg300=1.00 total=5000\n"
                                                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
        (self.proc / "loadavg").write_text("1.50 1.20 1.00 2/300 999\n")

    def unit(self, pid, start, unit, socks, tcp6=()):
        d = self.proc / str(pid)
        (d / "fd").mkdir(parents=True, exist_ok=True)
        (d / "net").mkdir(exist_ok=True)
        (d / "ns").mkdir(exist_ok=True)
        (d / "stat").write_text(f"{pid} (python) S " + " ".join(["0"] * 18 + [str(start)] + ["0"] * 10))
        (d / "cgroup").write_text(f"0::/system.slice/{unit}.service\n")
        self.links[str(d / "ns" / "net")] = "net:[4026531840]"
        for f in (d / "fd").iterdir():
            f.unlink()
        rows4, rows6 = HDR, HDR
        for k, (inode, tx, rx) in enumerate(socks):
            (d / "fd" / str(10 + k)).write_text("")
            self.links[str(d / "fd" / str(10 + k))] = f"socket:[{inode}]"
            if inode in tcp6:
                rows6 += row(k, "00000000000000000000000001000000:9C40", "0000000000000000FFFF0000CD221268:01BB",
                             tx, rx, inode)
            else:
                rows4 += row(k, "6801A8C0:9C40", "CD221268:01BB", tx, rx, inode)
        (d / "fd" / "3").write_text("")
        self.links[str(d / "fd" / "3")] = "/srv/rv4prod/raw/dev/x.part"
        (d / "net" / "tcp").write_text(rows4)
        (d / "net" / "tcp6").write_text(rows6)
        c = self.cg / "system.slice" / f"{unit}.service"
        c.mkdir(parents=True, exist_ok=True)
        (c / "cpu.pressure").write_text("some avg10=2.28 avg60=3.22 avg300=3.16 total=13843879448\n")
        (c / "cpu.stat").write_text("usage_usec 47605556572\nuser_usec 1\nsystem_usec 2\n")
        (c / "memory.current").write_text("365416448\n")
        (c / "memory.stat").write_text("anon 1\nfile 2\npgscan 34095324\nworkingset_refault_file 22178349\n")


@pytest.fixture
def box(tmp_path, monkeypatch):
    b = Box(tmp_path)
    monkeypatch.setattr(W, "_readlink", lambda p: b.links[str(p)] if str(p) in b.links else (_ for _ in ()).throw(
        FileNotFoundError(p)))
    return b


def take(s):
    """One sample, committed as if written."""
    rec, changed, commit, _ = s.sample()
    commit()
    return rec, changed


def sampler(box, pids, clock=None):
    return W.Sampler(box.proc, box.cg, lambda u: pids[u], clock or (lambda: 0.0))


def test_sample_reads_sockets_counters_and_lifecycle(box):
    box.unit(655, 639, "recorder_v4", [(111, 0, 4096), (222, 16, 0)], tcp6={222})
    box.unit(75599, 1178, "recorder_v4_aux", [(333, 0, 2_000_000)])
    s = sampler(box, {"recorder_v4": 655, "recorder_v4_aux": 75599})
    rec, changed = take(s)
    m = rec["u"]["recorder_v4"]
    assert changed and rec["err"] == []
    assert m["socks"] == [[111, 4096, 0, "01"], [222, 0, 16, "01"]]           # tcp and tcp6, [inode, rx, tx, st]
    assert (m["cpu_some_us"], m["usage_us"], m["mem_b"], m["pgscan"], m["refault"]) == \
        (13843879448, 47605556572, 365416448, 34095324, 22178349)
    assert rec["u"]["recorder_v4_aux"]["socks"] == [[333, 2_000_000, 0, "01"]]
    cps = {e["unit"]: e["socks"] for e in rec["ev"] if e["ev"] == "checkpoint"}      # the first sample: checkpoints
    assert [i for i, _, _ in cps["recorder_v4"]] == [111, 222] and cps["recorder_v4_aux"][0][0] == 333
    assert m["netns"] == "net:[4026531840]" and m["start"] == 639                # self-identifying samples
    assert rec["sys"] == {"cpu_some_us": 5000, "load1": 1.5}
    box.unit(75599, 1178, "recorder_v4_aux", [(444, 0, 5)])                    # 333 closed, 444 opened
    rec, changed = take(s)
    assert not changed and rec["ev"] == [
        {"ev": "open", "unit": "recorder_v4_aux", "inode": 444, "local": "6801A8C0:9C40", "remote": "CD221268:01BB"},
        {"ev": "gone", "unit": "recorder_v4_aux", "inode": 333, "remote": "CD221268:01BB", "last_rx": 2_000_000,
         "last_tx": 0}]


def test_incomplete_observations_are_unknown_and_infer_nothing(box, monkeypatch):     # #157r1 R1
    box.unit(655, 639, "recorder_v4", [(111, 0, 0), (222, 0, 0)])
    box.unit(75599, 1178, "recorder_v4_aux", [(333, 0, 0)])
    s = sampler(box, {"recorder_v4": 655, "recorder_v4_aux": 75599})
    take(s)
    real = W._readlink

    def denied(p):
        if str(p).replace("\\", "/").endswith("/655/fd/10"):
            raise PermissionError(p)
        return real(p)
    monkeypatch.setattr(W, "_readlink", denied)
    rec, _ = take(s)
    assert rec["u"]["recorder_v4"]["socks"] is None and any("fd 10" in e for e in rec["err"])
    assert rec["ev"] == []                                                     # no gone event inferred
    monkeypatch.setattr(W, "_readlink", real)
    (box.proc / "75599" / "net" / "tcp6").unlink()                             # one family unreadable
    rec, _ = take(s)
    assert rec["u"]["recorder_v4_aux"]["socks"] is None and rec["ev"] == []
    box.unit(75599, 1178, "recorder_v4_aux", [(333, 0, 0)])                    # readable again, unchanged
    rec, _ = take(s)
    assert rec["ev"] == [] and rec["u"]["recorder_v4"]["socks"] == [[111, 0, 0, "01"], [222, 0, 0, "01"]]


def test_identity_scopes_the_lifecycle(box):                                   # #157r1 R2
    box.unit(655, 639, "recorder_v4", [(111, 0, 0)])
    box.unit(75599, 1178, "recorder_v4_aux", [(333, 0, 0)])
    pids = {"recorder_v4": 655, "recorder_v4_aux": 75599}
    t = {"v": 0.0}
    s = sampler(box, pids, lambda: t["v"])
    take(s)
    box.unit(75600, 9000, "recorder_v4_aux", [(333, 0, 0)])                    # a new process reusing inode 333
    pids["recorder_v4_aux"] = 75600
    t["v"] = W.PID_REFRESH_S
    rec, changed = take(s)
    assert changed and [e["ev"] for e in rec["ev"]] == ["checkpoint"] and rec["ev"][0]["unit"] == "recorder_v4_aux"
    pids["recorder_v4_aux"] = None                                             # the unit becomes unavailable
    t["v"] = 2 * W.PID_REFRESH_S
    rec, changed = take(s)
    assert changed and rec["u"]["recorder_v4_aux"] is None and s.ids["recorder_v4_aux"] is None
    pids["recorder_v4_aux"] = 75600
    t["v"] = 3 * W.PID_REFRESH_S
    rec, _ = take(s)
    assert [e["ev"] for e in rec["ev"]] == ["checkpoint"]                      # back: a checkpoint, not "open"
    box.proc.joinpath("655", "net", "tcp").write_text(HDR + row(0, "6801A8C0:9C41", "0672E636:01BB", 0, 0, 111))
    rec, _ = take(s)                                                        # same inode, another tuple
    assert [e["ev"] for e in rec["ev"]] == ["gone", "open"]


def test_failed_reads_are_null_never_zero(box):
    box.unit(655, 639, "recorder_v4", [(111, 0, 0)])
    (box.cg / "system.slice/recorder_v4.service/cpu.pressure").unlink()
    (box.proc / "655" / "net" / "tcp").unlink()
    (box.proc / "655" / "net" / "tcp6").unlink()

    def pid_of(u):
        if u == "recorder_v4_aux":
            raise RuntimeError("systemctl")
        return 655
    rec, _ = take(W.Sampler(box.proc, box.cg, pid_of, lambda: 0.0))
    m = rec["u"]["recorder_v4"]
    assert m["cpu_some_us"] is None and m["socks"] is None and rec["u"]["recorder_v4_aux"] is None
    assert any("cpu.pressure" in e for e in rec["err"]) and any("MainPID" in e for e in rec["err"])
    assert any("net/tcp" in e for e in rec["err"])


def test_identity_change_is_flagged(box):
    box.unit(655, 639, "recorder_v4", [])
    box.unit(75599, 1178, "recorder_v4_aux", [])
    pids = {"recorder_v4": 655, "recorder_v4_aux": 75599}
    t = {"v": 0.0}
    s = sampler(box, pids, lambda: t["v"])
    assert take(s)[1] is True and take(s)[1] is False
    box.unit(75600, 9000, "recorder_v4_aux", [])                               # an aux restart: a new process
    pids["recorder_v4_aux"] = 75600
    t["v"] = W.PID_REFRESH_S                                                   # the MainPID is re-read
    assert take(s)[1] is True and s.ids["recorder_v4_aux"]["start"] == 9000


class Clock:
    def __init__(self, wall0):
        self.m, self.w0 = 0.0, wall0

    def mono(self):
        return self.m

    def wall(self):
        return self.w0 + self.m

    def sleep(self, s):
        self.m += s


def lines(p: Path):
    return [json.loads(x) for x in p.read_text().splitlines()]


def test_run_writes_header_samples_day_files_and_retention(box, tmp_path):
    box.unit(655, 639, "recorder_v4", [(111, 0, 10)])
    box.unit(75599, 1178, "recorder_v4_aux", [])
    st = tmp_path / "st"
    st.mkdir()
    (st / "wslag_20261001.jsonl").write_text("{}\n")                          # older than KEEP_DAYS
    c = Clock(1792454395.0)                                                    # 2026-10-19 23:59:55 UTC
    s = W.Sampler(box.proc, box.cg, lambda u: {"recorder_v4": 655, "recorder_v4_aux": 75599}[u], c.mono)
    W.run(st, s, wall=c.wall, mono=c.mono, sleep=c.sleep, free=lambda: 10 * 2**30, max_lines=8)
    a, b = lines(st / "wslag_20261019.jsonl"), lines(st / "wslag_20261020.jsonl")
    assert a[0]["k"] == "h" and a[0]["reason"] == "start" and a[0]["boot_id"].startswith("d2137d07")
    assert b[0]["k"] == "h" and b[0]["reason"] == "day"
    samples = [x for x in a + b if x["k"] == "s"]
    assert len(samples) == 8 and all(x["missed"] == 0 for x in samples)
    assert samples[0]["u"]["recorder_v4"]["socks"] == [[111, 10, 0, "01"]]
    assert not (st / "wslag_20261001.jsonl").exists()


def test_disk_guard_pauses_and_resumes(box, tmp_path):
    box.unit(655, 639, "recorder_v4", [])
    box.unit(75599, 1178, "recorder_v4_aux", [])
    st = tmp_path / "st"
    st.mkdir()
    c = Clock(1792400000.0)
    free = {"v": 1 * 2**30}                                                    # below FREE_MIN_B
    s = W.Sampler(box.proc, box.cg, lambda u: {"recorder_v4": 655, "recorder_v4_aux": 75599}[u], c.mono)

    def freef():
        if c.m >= 2 * W.GUARD_EVERY_S:
            free["v"] = 20 * 2**30
        return free["v"]
    W.run(st, s, wall=c.wall, mono=c.mono, sleep=c.sleep, free=freef, max_lines=3)
    recs = lines(next(st.glob("wslag_*.jsonl")))
    assert [x["k"] for x in recs][:3] == ["pause", "resume", "h"]             # nothing else during the pause
    assert recs[1]["paused_s"] >= W.GUARD_EVERY_S and recs[2]["reason"] == "start"     # no header was written before
    first = next(x for x in recs if x["k"] == "s")
    assert [e["ev"] for e in first["ev"]] == ["checkpoint", "checkpoint"]     # tuples again after the resume


def test_every_write_is_bounded(box, tmp_path, monkeypatch):                     # #157r1 R4
    monkeypatch.setattr(W, "DIR_MAX_B", 20_000)
    monkeypatch.setattr(W, "GUARD_BYTES", 2_000)
    monkeypatch.setattr(W, "RESERVE_B", 500)
    box.unit(655, 639, "recorder_v4", [(111, 0, 0)])
    box.unit(75599, 1178, "recorder_v4_aux", [])
    st = tmp_path / "st"
    st.mkdir()
    c = Clock(1792400000.0)
    n = {"k": 0}

    def pid_of(u):                                                             # identity churn: a new process
        n["k"] += 1                                                            # on every refresh -> headers
        return 655 if u == "recorder_v4" else 75599 + n["k"]
    monkeypatch.setattr(W, "PID_REFRESH_S", 0.0)
    real_identity = W.identity

    def ident(proc, pid, errs):
        r = real_identity(proc, 75599, errs) if pid > 75599 else real_identity(proc, pid, errs)
        return {**r, "pid": pid}
    monkeypatch.setattr(W, "identity", ident)
    s = W.Sampler(box.proc, box.cg, pid_of, c.mono)
    W.run(st, s, wall=c.wall, mono=c.mono, sleep=c.sleep, free=lambda: 20 * 2**30, max_iter=400)
    size = W.dir_bytes(st)
    assert size <= W.DIR_MAX_B + W.RESERVE_B + W.GUARD_BYTES + 2_000          # + at most one record beyond a check
    assert [x["k"] for x in lines(next(st.glob("wslag_*.jsonl")))][-1] == "pause"


def test_a_slow_sample_counts_missed_seconds(box, tmp_path):
    box.unit(655, 639, "recorder_v4", [])
    box.unit(75599, 1178, "recorder_v4_aux", [])
    st = tmp_path / "st"
    st.mkdir()
    c = Clock(1792400000.0)
    base = W.Sampler(box.proc, box.cg, lambda u: {"recorder_v4": 655, "recorder_v4_aux": 75599}[u], c.mono)
    n = {"k": 0}

    class Slow:
        proc, ids = base.proc, base.ids

        def checkpoint_all(self):
            base.checkpoint_all()

        def sample(self):
            n["k"] += 1
            if n["k"] == 2:
                c.m += 3.5                                                     # a 3.5 s stall inside one sample
            return base.sample()
    W.run(st, Slow(), wall=c.wall, mono=c.mono, sleep=c.sleep, free=lambda: 10 * 2**30, max_lines=4)
    s = [x for x in lines(next(st.glob("wslag_*.jsonl"))) if x["k"] == "s"]
    assert [x["missed"] for x in s] == [0, 0, 2, 0] and s[1]["dur_ms"] >= 3500


def test_unverified_processes_give_unknown_and_commit_nothing(box, monkeypatch):     # #157r2 R2a
    box.unit(655, 639, "recorder_v4", [(111, 0, 0)])
    box.unit(75599, 1178, "recorder_v4_aux", [(333, 0, 0)])
    pids = {"recorder_v4": 655, "recorder_v4_aux": 75599}
    s = sampler(box, pids)
    take(s)
    (box.proc / "75599" / "cgroup").write_text("0::/user.slice/other.scope\n")   # the PID now belongs elsewhere
    rec, _, commit, _ = s.sample()
    a = rec["u"]["recorder_v4_aux"]
    assert a["socks"] is None and "cgroup" in a["unverified"] and rec["ev"] == []
    commit()
    assert s.socks["recorder_v4_aux"] is not None and s.ids["recorder_v4_aux"]["pid"] == 75599   # kept
    box.unit(75599, 1178, "recorder_v4_aux", [(333, 0, 0)])
    real = W.identity
    n = {"k": 0}

    def flaky(proc, pid, errs):                                                # the start time changes in between
        r = real(proc, pid, errs)
        if pid == 655:
            n["k"] += 1
            r = {**r, "start": 639 + n["k"]}
        return r
    monkeypatch.setattr(W, "identity", flaky)
    rec, _, _, _ = s.sample()
    assert "changed" in rec["u"]["recorder_v4"]["unverified"] and rec["u"]["recorder_v4"]["socks"] is None
    monkeypatch.setattr(W, "identity", real)
    box.unit(700, 5000, "recorder_v4", [(999, 0, 0)])                          # a new process at the same PID key
    pids["recorder_v4"] = 655                                                  # but MainPID still names 655 ...
    s.pids["recorder_v4"] = 700                                                # ... while the cache says 700
    rec, _, _, _ = s.sample()
    assert "MainPID" in rec["u"]["recorder_v4"]["unverified"]


def test_a_rejected_write_commits_nothing_and_checkpoints_again(box, tmp_path, monkeypatch):   # #157r2 R2b
    box.unit(655, 639, "recorder_v4", [(111, 0, 0)])
    box.unit(75599, 1178, "recorder_v4_aux", [])
    st = tmp_path / "st"
    st.mkdir()
    c = Clock(1792400000.0)
    s = W.Sampler(box.proc, box.cg, lambda u: {"recorder_v4": 655, "recorder_v4_aux": 75599}[u], c.mono)
    calls = {"k": 0}
    real_write = W.Writer.write

    def write(self, rec, marker=False):
        calls["k"] += 1
        if rec.get("k") == "s" and calls["k"] in (4, 5):                         # the 2nd sample is rejected
            return False
        return real_write(self, rec, marker)
    monkeypatch.setattr(W.Writer, "write", write)
    box_state = {"done": False}
    real_sample = s.sample

    def sample():
        r = real_sample()
        if not box_state["done"] and calls["k"] >= 2:                         # 111 closes, 222 opens meanwhile
            box_state["done"] = True
            box.unit(655, 639, "recorder_v4", [(222, 0, 0)])
        return r
    s.sample = sample
    W.run(st, s, wall=c.wall, mono=c.mono, sleep=c.sleep, free=lambda: 20 * 2**30, max_lines=3)
    recs = lines(next(st.glob("wslag_*.jsonl")))
    ks = [x["k"] for x in recs]
    assert "pause" in ks and "resume" in ks
    after = recs[ks.index("resume") + 1:]
    assert after[0]["k"] == "h"                                                # a header again
    first = next(x for x in after if x["k"] == "s")
    assert any(e["ev"] == "checkpoint" and e["unit"] == "recorder_v4" for e in first["ev"])
