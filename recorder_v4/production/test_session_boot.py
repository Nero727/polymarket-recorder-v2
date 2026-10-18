"""Offline tests for session_boot.py (QMS #151): a fake /proc tree (stat, cmdline, fd entries whose link targets come
from a table) and a fake MainPID source.  Run from recorder_v4/production:  python -m pytest -q test_session_boot.py"""
import json
from pathlib import Path

import pytest

import session_boot as SB

RAW = "/srv/rv4prod/raw"
S1 = "session_1792238196_b6ad44f2"
S2 = "session_1792356012_87efad33"


def stat_line(pid, start, comm="python"):
    rest = ["S"] + ["0"] * 18 + [str(start)] + ["0"] * 10      # field 3 = state, field 22 = start time
    return f"{pid} ({comm}) " + " ".join(rest)


class FakeProc:
    def __init__(self, root: Path, boot="b-1"):
        self.root, self.links = root, {}
        (root / "sys/kernel/random").mkdir(parents=True)
        (root / "sys/kernel/random/boot_id").write_text(boot + "\n")

    def proc(self, pid, start, script, targets, comm="python"):
        d = self.root / str(pid)
        (d / "fd").mkdir(parents=True, exist_ok=True)
        (d / "stat").write_text(stat_line(pid, start, comm))
        (d / "cmdline").write_bytes(b"\0".join([b"/venv/bin/python", b"-B", f"/home/ubuntu/rv4/{script}".encode()]) + b"\0")
        for i, t in enumerate(targets):
            (d / "fd" / str(i)).write_text("")
            self.links[str(d / "fd" / str(i))] = t


@pytest.fixture
def fp(tmp_path, monkeypatch):
    f = FakeProc(tmp_path / "proc")
    monkeypatch.setattr(SB, "_readlink", lambda p: f.links[str(p)])
    return f


def two_units(fp):
    fp.proc(655, 1000, "recorder_v4_proposed.py", [f"{RAW}/dev/{S1}/book_x.jsonl.part", f"{RAW}/dev/{S1}/pm_x.jsonl.part",
                                                   "/var/lib/polybot_recorder/raw_v4/recorder_1.jsonl", "socket:[1]"])
    fp.proc(75599, 2000, "rv4_aux.py", [f"{RAW}/second/{S2}/pmb_x.jsonl.part", f"{RAW}/second/{S2}/spot_x.jsonl.part"])
    return {"recorder_v4": 655, "recorder_v4_aux": 75599}


def test_observes_both_units(fp):
    pids = two_units(fp)
    o = SB.observe(fp.root, lambda u: pids[u])
    assert o["boot_id"] == "b-1"
    assert o["units"]["recorder_v4"] == {"status": "observed", "pid": 655, "start_ticks": 1000, "sessions": [f"dev/{S1}"]}
    assert o["units"]["recorder_v4_aux"]["sessions"] == [f"second/{S2}"]


def test_comm_with_spaces_and_parens(fp):
    fp.proc(7, 4242, "rv4_aux.py", [f"{RAW}/second/{S2}/pmb_x.jsonl.part"], comm="a) b (c")
    assert SB.ident(fp.root, 7)[0] == 4242


def test_inactive_unreadable_and_foreign(fp):
    two_units(fp)
    assert SB.observe_unit("recorder_v4", "recorder_v4_proposed.py", fp.root, lambda u: 0) == {"status": "inactive"}
    assert SB.observe_unit("recorder_v4", "recorder_v4_proposed.py", fp.root, lambda u: 999)["status"] == "raced"
    o = SB.observe_unit("recorder_v4", "rv4_aux.py", fp.root, lambda u: 655)              # not the unit's script
    assert o["status"] == "unreadable" and "does not name" in o["err"]

    def boom(u):
        raise RuntimeError("systemctl down")
    assert SB.observe_unit("recorder_v4", "recorder_v4_proposed.py", fp.root, boom)["status"] == "unreadable"


def test_raced_when_the_process_changes_during_the_scan(fp, monkeypatch):
    two_units(fp)
    real = SB.open_sessions

    def swap(proc, pid, raw=RAW):                     # the PID is reused by another process during the fd scan
        out = real(proc, pid, raw)
        (proc / str(pid) / "stat").write_text(stat_line(pid, 9999))
        return out
    monkeypatch.setattr(SB, "open_sessions", swap)
    assert SB.observe_unit("recorder_v4", "recorder_v4_proposed.py", fp.root, lambda u: 655)["status"] == "raced"


def test_raced_when_mainpid_changes(fp):
    two_units(fp)
    seq = iter([655, 656])
    o = SB.observe_unit("recorder_v4", "recorder_v4_proposed.py", fp.root, lambda u: next(seq))
    assert o["status"] == "raced"


def test_fd_closed_between_listing_and_readlink_is_skipped(fp, monkeypatch):
    two_units(fp)
    links = dict(fp.links)

    def rl(p):
        if p.name == "0":
            raise FileNotFoundError(p)
        return links[str(p)]
    monkeypatch.setattr(SB, "_readlink", rl)
    assert SB.open_sessions(fp.root, 655) == [f"dev/{S1}"]          # fd 1 still names the session


def test_boot_id_change_attributes_nothing(fp):
    pids = two_units(fp)
    n = {"k": 0}

    def pid_of(u):
        n["k"] += 1
        if n["k"] == 3:
            (fp.root / "sys/kernel/random/boot_id").write_text("b-2\n")
        return pids[u]
    o = SB.observe(fp.root, pid_of)
    assert all(v["status"] == "raced" for v in o["units"].values())


def obs(sessions_main, boot="b-1", pid=655, start=1000, status="observed"):
    u = {"status": status, "pid": pid, "start_ticks": start, "sessions": sessions_main}
    return {"boot_id": boot, "units": {"recorder_v4": u, "recorder_v4_aux": {"status": "inactive"}}}


def test_run_once_writes_on_change_and_heartbeat(tmp_path):
    st, hl = tmp_path / "st", tmp_path / "health"
    st.mkdir(); hl.mkdir()
    cur = {"o": obs([f"dev/{S1}"])}
    t = {"v": 1792360000.0}
    run = lambda: SB.run_once(lambda: t["v"], st, hl, lambda: cur["o"])  # noqa: E731
    assert run()["reason"] == "first"
    t["v"] += 60
    assert run() is None                                            # unchanged
    cur["o"] = obs([f"dev/{S1}"], pid=700, start=5000)
    t["v"] += 60
    assert run()["reason"] == "change"
    t["v"] += SB.HEARTBEAT_S
    assert run()["reason"] == "heartbeat"
    day = st / "session_boot_20261018.jsonl"
    lines = day.read_text().splitlines()
    assert len(lines) == 3 and (hl / day.name).read_bytes() == day.read_bytes()


def test_health_copy_heals_after_a_failed_copy(tmp_path):
    st, hl = tmp_path / "st", tmp_path / "health"
    st.mkdir(); hl.mkdir()
    SB.run_once(lambda: 1792360000.0, st, hl, lambda: obs([f"dev/{S1}"]))
    day = st / "session_boot_20261018.jsonl"
    (hl / day.name).write_text("")                                  # a copy that failed half-way
    assert SB.run_once(lambda: 1792360060.0, st, hl, lambda: obs([f"dev/{S1}"])) is None
    assert (hl / day.name).read_bytes() == day.read_bytes()


def write_day(p: Path, recs):
    p.write_text("".join(json.dumps(r, sort_keys=True, separators=(",", ":")) + "\n" for r in recs))


def test_attribute_and_evidence(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    write_day(p, [obs([], status="raced"), obs([f"dev/{S1}"]), obs([f"dev/{S1}"])])
    a = SB.attribute([p])
    s = a["sessions"][f"dev/{S1}"]
    assert a["conflicts"] == [] and s["boot_id"] == "b-1" and s["pid"] == 655
    line = p.read_bytes().splitlines(keepends=True)[1]
    assert s["evidence"]["offset"] == len(p.read_bytes().splitlines(keepends=True)[0])
    import hashlib
    assert s["evidence"]["sha256"] == hashlib.sha256(line).hexdigest()


def test_attribute_conflicts_fail_closed(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    q = tmp_path / "session_boot_20261019.jsonl"
    write_day(p, [obs([f"dev/{S1}"])])
    write_day(q, [obs([f"dev/{S1}"], boot="b-2")])                 # the same session in another boot
    a = SB.attribute([q, p])
    assert f"dev/{S1}" not in a["sessions"] and a["conflicts"][0]["session"] == f"dev/{S1}"
    write_day(q, [obs([f"dev/{S1}"], pid=656)])                     # or under another process
    assert f"dev/{S1}" not in SB.attribute([p, q])["sessions"]


def test_attribute_ignores_unobserved_and_partial_lines(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    write_day(p, [obs([f"dev/{S1}"], status="raced")])
    with open(p, "a") as fh:
        fh.write(json.dumps(obs([f"dev/{S1}"])))                     # no newline yet: being written
    assert SB.attribute([p])["sessions"] == {}
