"""session_boot.py -- affirmative session-to-boot evidence for the union trades tape (DESIGN_RESEARCH_READY.md H1;
QMS #150r1 R2, approved at #150r2; code review #151 R1, R2, R4).

Fact used: a recorder process creates exactly one raw session, once, at start (package recorder_v4_proposed.py:
raw_session = the start second plus a random token), and only that process writes into it; a process runs within one
boot.  So one observation of a session directory held open by a live recorder process in boot X proves that every
envelope of that session was written in boot X.

Every run (root, cron every minute; reads /proc and `systemctl show` only, never acts on a unit):
  - the kernel boot id (/proc/sys/kernel/random/boot_id), read before and after the observation;
  - per recorder unit: its MainPID, read before and after; the process's start time (field 22 of /proc/PID/stat,
    clock ticks since boot), its executable (the kernel's /proc/PID/exe link) and its command line, read before and
    after the fd scan; the raw session directories it holds open (/proc/PID/fd links into RAW/<namespace>/session_*).
  - The unit's observation is `observed` only when the boot id, MainPID, start time, executable and command line are
    each the same both times, AND the process is the unit's entrypoint (#151 R1): the command line starts with the
    unit's interpreter, flag and absolute script path (ENTRY), and the executable is the interpreter's resolved
    file.  A process that ended or changed meanwhile is `raced`, any other mismatch or failure `unreadable` (with the
    reason), a unit without a process `inactive`.  Only `observed` attributes anything.  A changed ExecStart needs a
    reviewed update of ENTRY; until then the unit is `unreadable` (fail closed);
  - a record is appended when the observation differs from the last record (boot id; per unit status, PID, start time
    and sessions) and at least every HEARTBEAT_S otherwise.
Records: STATE_DIR/session_boot_<YYYYMMDD>.jsonl (root, fsync; the UTC day of the run); after each append the day file
is copied atomically to HEALTH_DIR (health_upload.py keeps Drive current).  State: STATE_DIR/state.json.
Lifecycle fence (#151 R4, #151r1 R4): every installation has a generation id, carried on its cron line
(--generation G) and stored in STATE_DIR/generation by the installer.  A run takes LOCK -- a permanent file outside
STATE_DIR that is never removed, so every run, install and rollback locks the same inode -- and only then reads
STATE_DIR/generation.  It writes only when that file exists and holds its own G.  So an invocation of an older
installation, however long it was delayed, writes nothing after its rollback (no directory) or into a later
installation (another generation).  Its writes before a rollback happen under the lock, which the rollback holds
while it moves the state away.  A run never creates STATE_DIR.  Every record carries its generation.
Attribution, the consumer's rule (H1; attribute() below): a session is attributed to boot X only by an `observed`
record listing it under boot X.  Every complete line must be a valid record of FORMAT with a valid boot id, exactly
the units of ENTRY, a generation id, a known status and, when observed, a positive PID, a start time and valid
session names;
anything else raises EvidenceError (#151 R2).  The same session under two boots, or under two processes (unit, PID,
start time), is a conflict -- never an attribution -- and a session that no record lists is not attributed.
Usage: session_boot.py --generation G
Exit 0 = ok (a record written, nothing changed, or not this installation: nothing written); 1 = error.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

STATE_DIR = Path("/var/lib/rv4_sessionboot")
LOCK = Path("/var/lib/rv4_sessionboot.lock")
HEALTH_DIR = Path("/home/ubuntu/rv4_quality/health")
RAW = "/srv/rv4prod/raw"
PROC = Path("/proc")
ENTRY = {"recorder_v4": ("/home/ubuntu/rv4/.venv/bin/python", "-B", "/home/ubuntu/rv4/recorder_v4_proposed.py"),
         "recorder_v4_aux": ("/home/ubuntu/rv4/.venv/bin/python", "-B", "/home/ubuntu/rv4_7b/rv4_aux.py")}
HEARTBEAT_S = 3600
FORMAT = 2
GEN_RE = re.compile(r"^[0-9a-f]{32}$")
STATUSES = ("observed", "raced", "unreadable", "inactive")
BOOT_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
SESSION_RE = re.compile(r"^[a-z0-9_]+/session_[0-9]+_[0-9a-f]+$")
_readlink = os.readlink                                               # indirections for the offline tests
_realpath = os.path.realpath


class EvidenceError(ValueError):
    """A complete record that is not valid session-to-boot evidence: the consumer fails closed."""


def main_pid(unit: str) -> int:
    out = subprocess.run(["systemctl", "show", "-p", "MainPID", "--value", unit + ".service"],
                         capture_output=True, text=True, timeout=20, check=True).stdout.strip()
    return int(out)


def boot_id(proc: Path) -> str:
    return (proc / "sys/kernel/random/boot_id").read_text().strip()


def ident(proc: Path, pid: int) -> tuple:
    """(start time in clock ticks since boot, executable, command line); a vanished process raises
    FileNotFoundError."""
    stat = (proc / str(pid) / "stat").read_text()
    start = int(stat[stat.rindex(")") + 2:].split()[19])        # field 22; the fields after "comm)" start at field 3
    exe = _readlink(proc / str(pid) / "exe")
    cmd = [a.decode("utf-8", "replace") for a in (proc / str(pid) / "cmdline").read_bytes().split(b"\0") if a]
    return start, exe, cmd


def open_sessions(proc: Path, pid: int, raw: str = RAW) -> list:
    """Sorted "<namespace>/<session dir>" of every raw session directory the process holds a file open in.  A single
    fd closed between the listing and its readlink is skipped; the listing itself failing raises."""
    pat = re.compile("^" + re.escape(raw.rstrip("/")) + r"/([a-z0-9_]+)/(session_[0-9]+_[0-9a-f]+)(/|$)")
    fd = proc / str(pid) / "fd"
    found = set()
    for n in os.listdir(fd):
        try:
            target = _readlink(fd / n)
        except FileNotFoundError:
            continue
        m = pat.match(target)
        if m:
            found.add(f"{m.group(1)}/{m.group(2)}")
    return sorted(found)


def observe_unit(unit: str, entry: tuple, proc: Path, pid_of: Callable, raw: str = RAW) -> dict:
    try:
        pid = pid_of(unit)
    except Exception as e:  # noqa: BLE001 - systemctl failed: nothing is known about the unit
        return {"status": "unreadable", "err": repr(e)[:200]}
    if pid == 0:
        return {"status": "inactive"}
    try:
        a = ident(proc, pid)
        sessions = open_sessions(proc, pid, raw)
        b = ident(proc, pid)
        pid2 = pid_of(unit)
    except (FileNotFoundError, ProcessLookupError):
        return {"status": "raced", "pid": pid, "err": "the process ended during the observation"}
    except Exception as e:  # noqa: BLE001
        return {"status": "unreadable", "pid": pid, "err": repr(e)[:200]}
    if a != b or pid2 != pid:
        return {"status": "raced", "pid": pid, "err": "the process or the unit's MainPID changed meanwhile"}
    if tuple(a[2][:len(entry)]) != tuple(entry):
        return {"status": "unreadable", "pid": pid, "err": "the command line is not the unit's entrypoint"}
    if a[1] != _realpath(entry[0]):
        return {"status": "unreadable", "pid": pid, "err": "the executable is not the unit's interpreter"}
    return {"status": "observed", "pid": pid, "start_ticks": a[0], "sessions": sessions}


def observe(proc: Path = PROC, pid_of: Callable = main_pid, entries: Optional[dict] = None, raw: str = RAW) -> dict:
    b1 = boot_id(proc)
    obs = {u: observe_unit(u, e, proc, pid_of, raw) for u, e in sorted((entries or ENTRY).items())}
    if boot_id(proc) != b1:                                        # cannot happen within one boot; never attribute
        obs = {u: {"status": "raced", "err": "the boot id changed during the observation"} for u in obs}
    return {"boot_id": b1, "units": obs}


def key(obs: dict) -> str:
    return json.dumps(obs, sort_keys=True, separators=(",", ":"))


def copy_atomic(src: Path, dst_dir: Path) -> None:
    tmp = dst_dir / f".{src.name}.tmp"
    shutil.copyfile(src, tmp)
    os.chmod(tmp, 0o644)
    os.replace(tmp, dst_dir / src.name)


def run_once(generation: str, now: Callable = time.time, state_dir: Path = STATE_DIR, health_dir: Path = HEALTH_DIR,
             observer: Callable = observe) -> Optional[dict]:
    """The record written, or None when nothing changed.  Raises on any failure (the cron line logs it)."""
    t = now()
    obs = observer()
    st_path = state_dir / "state.json"
    state = json.loads(st_path.read_text()) if st_path.exists() else {}
    k = key(obs)
    rec = None
    if state.get("key") != k or not (0 <= t - state.get("t", -1e18) < HEARTBEAT_S):
        reason = "first" if not state else ("change" if state.get("key") != k else "heartbeat")
        rec = {"format": FORMAT, "generation": generation, "t": round(t, 3), "m_ns": time.monotonic_ns(),
               "reason": reason, **obs}
        day = state_dir / f"session_boot_{time.strftime('%Y%m%d', time.gmtime(t))}.jsonl"
        with open(day, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, sort_keys=True, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        tmp = state_dir / ".state.json.tmp"
        tmp.write_text(json.dumps({"key": k, "t": t}))
        os.replace(tmp, st_path)
    for f in sorted(state_dir.glob("session_boot_*.jsonl"))[-2:]:   # today and yesterday: a failed copy heals
        h = health_dir / f.name
        if not h.exists() or h.stat().st_size != f.stat().st_size:
            copy_atomic(f, health_dir)
    return rec


def is_int(x, lo: int) -> bool:
    return isinstance(x, int) and not isinstance(x, bool) and x >= lo


def check_record(rec) -> None:
    """Raises EvidenceError unless rec is a valid record of FORMAT (#151 R2)."""
    if not isinstance(rec, dict) or rec.get("format") != FORMAT:
        raise EvidenceError("not a record of the supported format")
    if not isinstance(rec.get("generation"), str) or not GEN_RE.match(rec["generation"]):
        raise EvidenceError("no valid generation")
    if not isinstance(rec.get("boot_id"), str) or not BOOT_RE.match(rec["boot_id"]):
        raise EvidenceError("no valid boot id")
    units = rec.get("units")
    if not isinstance(units, dict) or sorted(units) != sorted(ENTRY):
        raise EvidenceError("not exactly the recorder units")
    for unit, u in units.items():
        if not isinstance(u, dict) or u.get("status") not in STATUSES:
            raise EvidenceError(f"{unit}: no known status")
        if u["status"] == "observed":
            if not is_int(u.get("pid"), 1) or not is_int(u.get("start_ticks"), 0):
                raise EvidenceError(f"{unit}: observed without a valid PID and start time")
            s = u.get("sessions")
            if not isinstance(s, list) or not all(isinstance(x, str) and SESSION_RE.match(x) for x in s):
                raise EvidenceError(f"{unit}: observed without valid session names")


def attribute(paths: list) -> dict:
    """{"sessions": {"<ns>/<session>": {"boot_id", "unit", "pid", "start_ticks", "evidence": {"file", "offset",
    "sha256"}}}, "conflicts": [...]}, from the `observed` records of the given day files.  A session in "conflicts"
    must never be used, and a session absent from "sessions" is not attributed.  Raises EvidenceError on any complete
    line that is not a valid record (the consumer fails closed); a last line without its newline (still being
    written) is not evidence."""
    seen, conflicts = {}, []
    for p in sorted(Path(x) for x in paths):
        off = 0
        with open(p, "rb") as fh:
            for raw_line in fh:
                line_off, off = off, off + len(raw_line)
                if not raw_line.endswith(b"\n"):
                    break
                try:
                    rec = json.loads(raw_line)
                except ValueError as e:
                    raise EvidenceError(f"{p.name} at {line_off}: not JSON") from e
                try:
                    check_record(rec)
                except EvidenceError as e:
                    raise EvidenceError(f"{p.name} at {line_off}: {e}") from None
                for unit, u in sorted(rec["units"].items()):
                    if u["status"] != "observed":
                        continue
                    who = (rec["boot_id"], unit, u["pid"], u["start_ticks"])
                    for s in u["sessions"]:
                        if s not in seen:
                            seen[s] = (who, {"file": p.name, "offset": line_off,
                                             "sha256": hashlib.sha256(raw_line).hexdigest()})
                        elif seen[s][0] != who:
                            conflicts.append({"session": s, "first": list(seen[s][0]), "then": list(who),
                                              "file": p.name, "offset": line_off})
    bad = {c["session"] for c in conflicts}
    return {"sessions": {s: {"boot_id": w[0], "unit": w[1], "pid": w[2], "start_ticks": w[3], "evidence": ev}
                         for s, (w, ev) in sorted(seen.items()) if s not in bad},
            "conflicts": conflicts}


def try_lock(path: Path, between: Optional[Callable] = None):
    """The open file holding an exclusive lock on path, or None when another holder has it.  The file is opened for
    append (created if absent, never truncated or replaced).  `between` runs after the open and before the lock (the
    lifecycle test pauses a run there)."""
    import fcntl
    fh = open(path, "a")
    if between is not None:
        between()
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fh.close()
        return None
    return fh


def installed_generation(state_dir: Path) -> Optional[str]:
    """STATE_DIR/generation, or None when there is no state directory or no generation file."""
    try:
        return (state_dir / "generation").read_text().strip()
    except FileNotFoundError:
        return None


def main(argv: Optional[list] = None, state_dir: Optional[Path] = None, lock_path: Optional[Path] = None,
         locker: Callable = try_lock, runner: Callable = run_once) -> int:
    argv = sys.argv[1:] if argv is None else argv
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    if len(argv) != 2 or argv[0] != "--generation" or not GEN_RE.match(argv[1]):
        print(f"{stamp} session_boot: usage: session_boot.py --generation G (32 hex)", flush=True)
        return 1
    gen = argv[1]
    state_dir, lock_path = state_dir or STATE_DIR, lock_path or LOCK
    held = locker(lock_path)
    if held is None:
        return 0                                                       # another run (or an install step) holds it
    if installed_generation(state_dir) != gen:
        return 0                                                       # not this installation: write nothing
    try:
        rec = runner(gen, state_dir=state_dir)
    except Exception as e:  # noqa: BLE001
        print(f"{stamp} session_boot failed: {e!r}", flush=True)
        return 1
    if rec is not None and rec["reason"] != "heartbeat":
        print(f"{stamp} {rec['reason']}: "
              + "; ".join(f"{u} {v['status']} {','.join(v.get('sessions', []))}" for u, v in rec["units"].items()),
              flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
