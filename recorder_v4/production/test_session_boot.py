"""Offline tests for session_boot.py (QMS #151, #151r1): a fake /proc tree (stat, cmdline, exe and fd entries whose link
targets come from a table) and a fake MainPID source.  Run from recorder_v4/production:
python -m pytest -q test_session_boot.py"""
import hashlib
import json
from pathlib import Path

import pytest

import session_boot as SB

RAW = "/srv/rv4prod/raw"
S1 = "session_1792238196_b6ad44f2"
S2 = "session_1792356012_87efad33"
BOOT = "d2137d07-1323-485e-946a-e008e7f6927a"
BOOT2 = "26162bc3-ef04-4e52-8d30-d9292c8475ef"
PY = "/home/ubuntu/rv4/.venv/bin/python"
PY_REAL = "/usr/bin/python3.12"
GEN = "0123456789abcdef0123456789abcdef"
GEN2 = "fedcba9876543210fedcba9876543210"


def stat_line(pid, start, comm="python"):
    rest = ["S"] + ["0"] * 18 + [str(start)] + ["0"] * 10      # field 3 = state, field 22 = start time
    return f"{pid} ({comm}) " + " ".join(rest)


class FakeProc:
    def __init__(self, root: Path, boot=BOOT):
        self.root, self.links = root, {}
        (root / "sys/kernel/random").mkdir(parents=True)
        (root / "sys/kernel/random/boot_id").write_text(boot + "\n")

    def proc(self, pid, start, argv, targets, comm="python", exe=PY_REAL):
        d = self.root / str(pid)
        (d / "fd").mkdir(parents=True, exist_ok=True)
        (d / "stat").write_text(stat_line(pid, start, comm))
        (d / "cmdline").write_bytes(b"\0".join(a.encode() for a in argv) + b"\0")
        self.links[str(d / "exe")] = exe
        for i, t in enumerate(targets):
            (d / "fd" / str(i)).write_text("")
            self.links[str(d / "fd" / str(i))] = t


@pytest.fixture
def fp(tmp_path, monkeypatch):
    f = FakeProc(tmp_path / "proc")
    monkeypatch.setattr(SB, "_readlink", lambda p: f.links[str(p)])
    monkeypatch.setattr(SB, "_realpath", lambda p: PY_REAL if p == PY else p)
    return f


MAIN_ARGV = list(SB.ENTRY["recorder_v4"]) + ["--out-dir", "/var/lib/polybot_recorder/raw_v4", "--raw-dir", RAW]
AUX_ARGV = list(SB.ENTRY["recorder_v4_aux"]) + ["--raw-dir", RAW, "--raw-namespace", "second"]


def two_units(fp):
    fp.proc(655, 639, MAIN_ARGV, [f"{RAW}/dev/{S1}/book_x.jsonl.part", f"{RAW}/dev/{S1}/pm_x.jsonl.part",
                                  "/var/lib/polybot_recorder/raw_v4/recorder_1.jsonl", "socket:[1]"])
    fp.proc(75599, 11782247, AUX_ARGV, [f"{RAW}/second/{S2}/pmb_x.jsonl.part", f"{RAW}/second/{S2}/spot_x.jsonl.part"])
    return {"recorder_v4": 655, "recorder_v4_aux": 75599}


def unit(fp, name, pid_of):
    return SB.observe_unit(name, SB.ENTRY[name], fp.root, pid_of)


def test_observes_both_units(fp):
    pids = two_units(fp)
    o = SB.observe(fp.root, lambda u: pids[u])
    assert o["boot_id"] == BOOT
    assert o["units"]["recorder_v4"] == {"status": "observed", "pid": 655, "start_ticks": 639, "sessions": [f"dev/{S1}"]}
    assert o["units"]["recorder_v4_aux"]["sessions"] == [f"second/{S2}"]


def test_comm_with_spaces_and_parens(fp):
    fp.proc(7, 4242, AUX_ARGV, [], comm="a) b (c")
    assert SB.ident(fp.root, 7)[0] == 4242


def test_entrypoint_is_exact(fp):                                    # #151 R1
    two_units(fp)
    fp.proc(800, 5, [PY, "-B", "/home/ubuntu/other.py", "/home/ubuntu/rv4_7b/rv4_aux.py"],
            [f"{RAW}/second/{S2}/pmb_x.jsonl.part"])                 # the basename only as a data argument
    o = unit(fp, "recorder_v4_aux", lambda u: 800)
    assert o["status"] == "unreadable" and "entrypoint" in o["err"]
    fp.proc(801, 5, [PY, "-B", "/tmp/rv4_aux.py"], [f"{RAW}/second/{S2}/pmb_x.jsonl.part"])   # same basename
    assert unit(fp, "recorder_v4_aux", lambda u: 801)["status"] == "unreadable"
    fp.proc(802, 5, list(SB.ENTRY["recorder_v4_aux"]), [f"{RAW}/second/{S2}/pmb_x.jsonl.part"], exe="/usr/bin/perl")
    o = unit(fp, "recorder_v4_aux", lambda u: 802)                    # argv spoofed by another executable
    assert o["status"] == "unreadable" and "interpreter" in o["err"]
    assert unit(fp, "recorder_v4", lambda u: 75599)["status"] == "unreadable"   # the other unit's process
    assert unit(fp, "recorder_v4_aux", lambda u: 75599)["status"] == "observed"


def test_inactive_vanished_and_unreadable(fp):
    two_units(fp)
    assert unit(fp, "recorder_v4", lambda u: 0) == {"status": "inactive"}
    assert unit(fp, "recorder_v4", lambda u: 999)["status"] == "raced"

    def boom(u):
        raise RuntimeError("systemctl down")
    assert unit(fp, "recorder_v4", boom)["status"] == "unreadable"


def test_raced_when_the_process_changes_during_the_scan(fp, monkeypatch):
    two_units(fp)
    real = SB.open_sessions

    def swap(proc, pid, raw=RAW):                     # the PID is reused by another process during the fd scan
        out = real(proc, pid, raw)
        (proc / str(pid) / "stat").write_text(stat_line(pid, 9999))
        return out
    monkeypatch.setattr(SB, "open_sessions", swap)
    assert unit(fp, "recorder_v4", lambda u: 655)["status"] == "raced"


def test_raced_when_mainpid_changes(fp):
    two_units(fp)
    seq = iter([655, 656])
    assert unit(fp, "recorder_v4", lambda u: next(seq))["status"] == "raced"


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
            (fp.root / "sys/kernel/random/boot_id").write_text(BOOT2 + "\n")
        return pids[u]
    o = SB.observe(fp.root, pid_of)
    assert all(v["status"] == "raced" for v in o["units"].values())


def obs(sessions_main, boot=BOOT, pid=655, start=639, status="observed"):
    u = {"status": status, "pid": pid, "start_ticks": start, "sessions": sessions_main}
    return {"boot_id": boot, "units": {"recorder_v4": u, "recorder_v4_aux": {"status": "inactive"}}}


def test_run_once_writes_on_change_and_heartbeat(tmp_path):
    st, hl = tmp_path / "st", tmp_path / "health"
    st.mkdir(); hl.mkdir()
    cur = {"o": obs([f"dev/{S1}"])}
    t = {"v": 1792360000.0}
    run = lambda: SB.run_once(GEN, lambda: t["v"], st, hl, lambda: cur["o"])  # noqa: E731
    assert run()["reason"] == "first"
    t["v"] += 60
    assert run() is None                                            # unchanged
    cur["o"] = obs([f"dev/{S1}"], pid=700, start=5000)
    t["v"] += 60
    assert run()["reason"] == "change"
    t["v"] += SB.HEARTBEAT_S
    assert run()["reason"] == "heartbeat"
    day = st / "session_boot_20261018.jsonl"
    assert len(day.read_text().splitlines()) == 3 and (hl / day.name).read_bytes() == day.read_bytes()
    a = SB.attribute([day])                                         # the writer's records pass the reader's checks
    assert a["sessions"] == {} and a["conflicts"][0]["then"][2] == 700   # S1 under a second process: a conflict


def test_health_copy_heals_after_a_failed_copy(tmp_path):
    st, hl = tmp_path / "st", tmp_path / "health"
    st.mkdir(); hl.mkdir()
    SB.run_once(GEN, lambda: 1792360000.0, st, hl, lambda: obs([f"dev/{S1}"]))
    day = st / "session_boot_20261018.jsonl"
    (hl / day.name).write_text("")                                  # a copy that failed half-way
    assert SB.run_once(GEN, lambda: 1792360060.0, st, hl, lambda: obs([f"dev/{S1}"])) is None
    assert (hl / day.name).read_bytes() == day.read_bytes()


def test_main_writes_only_for_its_own_generation(tmp_path):        # #151 R4, #151r1 R4
    ran = []
    runner = lambda g, state_dir: ran.append((g, state_dir))         # noqa: E731
    lock = lambda p: object()                                        # noqa: E731
    args = ["--generation", GEN]
    assert SB.main(args, tmp_path / "absent", tmp_path / "l", lock, runner) == 0
    assert ran == [] and not (tmp_path / "absent").exists()           # never creates the state directory
    st = tmp_path / "st"
    st.mkdir()
    assert SB.main(args, st, tmp_path / "l", lock, runner) == 0 and ran == []      # no generation file
    (st / "generation").write_text(GEN2)
    assert SB.main(args, st, tmp_path / "l", lock, runner) == 0 and ran == []      # another installation
    (st / "generation").write_text(GEN)
    assert SB.main(args, st, tmp_path / "l", lambda p: None, runner) == 0 and ran == []   # lock held
    assert SB.main(args, st, tmp_path / "l", lock, runner) == 0 and ran == [(GEN, st)]
    assert SB.main([], st, tmp_path / "l", lock, runner) == 1                      # no generation argument
    assert SB.main(["--generation", "x"], st, tmp_path / "l", lock, runner) == 1 and len(ran) == 1


def rec(o, fmt=SB.FORMAT):
    return {"format": fmt, "generation": GEN, "t": 1792360000.0, "m_ns": 1, "reason": "change", **o}


def write_day(p: Path, recs):
    p.write_text("".join(json.dumps(r, sort_keys=True, separators=(",", ":")) + "\n" for r in recs))


def test_attribute_and_evidence(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    write_day(p, [rec(obs([], status="raced")), rec(obs([f"dev/{S1}"])), rec(obs([f"dev/{S1}"]))])
    a = SB.attribute([p])
    s = a["sessions"][f"dev/{S1}"]
    assert a["conflicts"] == [] and s["boot_id"] == BOOT and s["pid"] == 655
    lines = p.read_bytes().splitlines(keepends=True)
    assert s["evidence"]["offset"] == len(lines[0]) and s["evidence"]["sha256"] == hashlib.sha256(lines[1]).hexdigest()


def test_attribute_conflicts_fail_closed(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    q = tmp_path / "session_boot_20261019.jsonl"
    write_day(p, [rec(obs([f"dev/{S1}"]))])
    write_day(q, [rec(obs([f"dev/{S1}"], boot=BOOT2))])             # the same session in another boot
    a = SB.attribute([q, p])
    assert f"dev/{S1}" not in a["sessions"] and a["conflicts"][0]["session"] == f"dev/{S1}"
    write_day(q, [rec(obs([f"dev/{S1}"], pid=656))])                 # or under another process
    assert f"dev/{S1}" not in SB.attribute([p, q])["sessions"]


@pytest.mark.parametrize("bad", [
    lambda r: r.pop("boot_id"),
    lambda r: r.pop("generation"),
    lambda r: r.update(generation="g1"),
    lambda r: r.update(boot_id="b-1"),
    lambda r: r.update(format=1),
    lambda r: r["units"]["recorder_v4"].pop("pid"),
    lambda r: r["units"]["recorder_v4"].update(pid=True),
    lambda r: r["units"]["recorder_v4"].update(pid=0),
    lambda r: r["units"]["recorder_v4"].pop("start_ticks"),
    lambda r: r["units"]["recorder_v4"].update(sessions=["dev/../x"]),
    lambda r: r["units"]["recorder_v4"].update(sessions="dev/" + S1),
    lambda r: r["units"]["recorder_v4"].update(status="seen"),
    lambda r: r["units"].update(recorder_v9={"status": "inactive"}),
    lambda r: r["units"].pop("recorder_v4_aux"),
])
def test_attribute_rejects_malformed_records(tmp_path, bad):          # #151 R2
    r = rec(obs([f"dev/{S1}"]))
    bad(r)
    p = tmp_path / "session_boot_20261018.jsonl"
    write_day(p, [r])
    with pytest.raises(SB.EvidenceError):
        SB.attribute([p])


def test_attribute_rejects_a_complete_non_json_line(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    p.write_text("{not json\n")
    with pytest.raises(SB.EvidenceError):
        SB.attribute([p])


def test_attribute_ignores_unobserved_and_partial_lines(tmp_path):
    p = tmp_path / "session_boot_20261018.jsonl"
    write_day(p, [rec(obs([f"dev/{S1}"], status="raced"))])
    with open(p, "a") as fh:
        fh.write(json.dumps(rec(obs([f"dev/{S1}"]))))               # no newline yet: being written
    assert SB.attribute([p])["sessions"] == {}
