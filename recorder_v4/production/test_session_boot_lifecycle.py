"""Lifecycle test for session_boot.py's fence (QMS #151r1 R4) with REAL processes and locks: Linux only (fcntl and
flock(1)), no root needed, a scratch directory.  The "installer" side uses flock(1) on the same lock file, as
install_ops_b2.sh does; a session_boot run is a child process calling session_boot.main with a pause hook.
  S1 a run paused after opening the lock and before taking it; meanwhile a rollback and a reinstall with a new
     generation; resumed: it writes nothing into the new installation;
  S2 a run that holds the lock (paused before its writes): the rollback waits for it, and its writes are moved away
     with the state, none remain at the restored location;
  S3 a run started after the rollback (a cron child delayed before its lock open): writes nothing, creates nothing;
  S4 a normal run of the installed generation: one record carrying its generation, copied to health, valid for
     attribute().
Every scenario checks that the lock file is the same inode throughout.
Run on a Linux host:  python3 -I -B test_session_boot_lifecycle.py   (from the directory holding session_boot.py)
"""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
G1, G2 = "1" * 32, "2" * 32
BOOT = "d2137d07-1323-485e-946a-e008e7f6927a"


def child(argv):                                    # python3 test_session_boot_lifecycle.py --child ...
    sys.path.insert(0, str(HERE))
    import session_boot as SB
    st, lock, health, gen, ready, go, where = argv
    obs = {"boot_id": BOOT, "units": {"recorder_v4": {"status": "observed", "pid": 655, "start_ticks": 639,
                                                      "sessions": ["dev/session_1792238196_b6ad44f2"]},
                                      "recorder_v4_aux": {"status": "inactive"}}}

    def pause():
        Path(ready).touch()
        t = time.monotonic() + 30
        while not Path(go).exists():
            if time.monotonic() > t:
                raise SystemExit("never resumed")
            time.sleep(0.01)

    locker = (lambda p: SB.try_lock(p, between=pause)) if where == "before_lock" else SB.try_lock

    def runner(g, state_dir):
        if where == "holding_lock":
            pause()
        return SB.run_once(g, state_dir=state_dir, health_dir=Path(health), observer=lambda: obs)
    return SB.main(["--generation", gen], Path(st), Path(lock), locker, runner)


def flock(lock, script, *args, wait=True):
    cmd = ["flock", "-w", "10", str(lock), "bash", "-c", script, "_"] + [str(a) for a in args]
    return subprocess.run(cmd, check=True) if wait else subprocess.Popen(cmd)


INSTALL = 'mkdir "$1" && printf "%s\\n" "$2" > "$1/.g.tmp" && mv -f "$1/.g.tmp" "$1/generation"'
ROLLBACK = 'mkdir -p "$2"; [ ! -e "$1" ] || mv "$1" "$2/state" || exit 1; ' \
           'for f in "$3"/session_boot_*.jsonl; do [ ! -e "$f" ] || mv "$f" "$2/" || exit 1; done'


def start(t, gen, where):
    ready, go = t / f"ready_{where}", t / f"go_{where}"
    p = subprocess.Popen([sys.executable, "-I", "-B", __file__, "--child", str(t / "st"), str(t / "lock"),
                          str(t / "health"), gen, str(ready), str(go), where])
    return p, ready, go


def wait_for(path, s=10):
    t = time.monotonic() + s
    while not path.exists():
        assert time.monotonic() < t, f"{path.name} never appeared"
        time.sleep(0.01)


fails = []


def check(name, ok):
    print(("  ok   " if ok else "  FAIL ") + name)
    if not ok:
        fails.append(name)


def fresh():
    t = Path(tempfile.mkdtemp(prefix="sbl_"))
    (t / "health").mkdir()
    (t / "lock").touch()
    return t, os.stat(t / "lock").st_ino


def s1():
    print("S1: paused between opening and taking the lock; rollback and reinstall meanwhile")
    t, ino = fresh()
    flock(t / "lock", INSTALL, t / "st", G1)
    p, ready, go = start(t, G1, "before_lock")
    wait_for(ready)
    flock(t / "lock", ROLLBACK, t / "st", t / "aside", t / "health")
    flock(t / "lock", INSTALL, t / "st", G2)
    go.touch()
    rc = p.wait(30)
    check("the old run exits 0", rc == 0)
    check("the new installation holds only its generation", sorted(x.name for x in (t / "st").iterdir()) == ["generation"]
          and (t / "st" / "generation").read_text().strip() == G2)
    check("no record in health", not list((t / "health").glob("session_boot_*")))
    check("the lock file is the same inode", os.stat(t / "lock").st_ino == ino)


def s2():
    print("S2: a run holding the lock; the rollback waits for it and moves its writes away")
    t, ino = fresh()
    flock(t / "lock", INSTALL, t / "st", G1)
    p, ready, go = start(t, G1, "holding_lock")
    wait_for(ready)
    rb = flock(t / "lock", ROLLBACK, t / "st", t / "aside", t / "health", wait=False)
    time.sleep(0.5)
    check("the rollback waits while the run holds the lock", rb.poll() is None)
    go.touch()
    check("the run exits 0", p.wait(30) == 0)
    check("the rollback completes after it", rb.wait(30) == 0)
    check("nothing at the restored location", not (t / "st").exists() and not list((t / "health").glob("session_boot_*")))
    days = list((t / "aside" / "state").glob("session_boot_*.jsonl"))
    check("the run's record and health copy are in the rollback's records",
          len(days) == 1 and len(list((t / "aside").glob("session_boot_*.jsonl"))) == 1)
    check("the lock file is the same inode", os.stat(t / "lock").st_ino == ino)


def s3():
    print("S3: a run started after the rollback")
    t, ino = fresh()
    flock(t / "lock", INSTALL, t / "st", G1)
    flock(t / "lock", ROLLBACK, t / "st", t / "aside", t / "health")
    p, _, _ = start(t, G1, "no_pause")
    check("exits 0, creates and writes nothing", p.wait(30) == 0 and not (t / "st").exists()
          and not list((t / "health").glob("session_boot_*")))
    check("the lock file is the same inode", os.stat(t / "lock").st_ino == ino)


def s4():
    print("S4: a normal run of the installed generation")
    sys.path.insert(0, str(HERE))
    import session_boot as SB
    t, ino = fresh()
    flock(t / "lock", INSTALL, t / "st", G1)
    p, _, _ = start(t, G1, "no_pause")
    check("exits 0", p.wait(30) == 0)
    days = list((t / "st").glob("session_boot_*.jsonl"))
    rec = json.loads(days[0].read_text().splitlines()[0]) if days else {}
    check("one record carrying its generation", len(days) == 1 and rec.get("generation") == G1)
    check("copied to health", days and (t / "health" / days[0].name).read_bytes() == days[0].read_bytes())
    check("valid for attribute()", days and len(SB.attribute(days)["sessions"]) == 1)
    check("the lock file is the same inode", os.stat(t / "lock").st_ino == ino)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        sys.exit(child(sys.argv[2:]))
    for s in (s1, s2, s3, s4):
        s()
    print("ALL PASS" if not fails else f"FAILURES: {fails}")
    sys.exit(1 if fails else 0)
