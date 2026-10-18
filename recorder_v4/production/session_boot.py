"""session_boot.py -- affirmative session-to-boot evidence for the union trades tape (DESIGN_RESEARCH_READY.md H1;
QMS #150r1 R2, approved at #150r2).

Fact used: a recorder process creates exactly one raw session, once, at start (package recorder_v4_proposed.py:
raw_session = the start second plus a random token), and only that process writes into it; a process runs within one
boot.  So one observation of a session directory held open by a live recorder process in boot X proves that every
envelope of that session was written in boot X.

Every run (root, cron every minute; reads /proc and `systemctl show` only, never acts on a unit):
  - the kernel boot id (/proc/sys/kernel/random/boot_id), read before and after the observation;
  - per recorder unit: its MainPID, read before and after; the process's start time (field 22 of /proc/PID/stat,
    clock ticks since boot) and command line, read before and after the fd scan; the raw session directories it holds
    open (/proc/PID/fd links into RAW/<namespace>/session_*).  The unit's observation is `observed` only when the boot
    id, the MainPID, the start time and the command line are each the same both times and the command line names the
    unit's recorder script; a process that ended or changed meanwhile is `raced`, any other failure `unreadable` (with
    the error), a unit without a process `inactive`.  Only `observed` attributes anything (#150r2 note 1);
  - a record is appended when the observation differs from the last record (boot id; per unit status, PID, start time
    and sessions) and at least every HEARTBEAT_S otherwise.
Records: STATE_DIR/session_boot_<YYYYMMDD>.jsonl (root, fsync; the UTC day of the run); after each append the day file
is copied atomically to HEALTH_DIR (health_upload.py keeps Drive current).  State: STATE_DIR/state.json.
Attribution, the consumer's rule (H1; attribute() below): a session is attributed to boot X only by an `observed`
record listing it under boot X.  The same session under two boots, or under two processes (unit, PID, start time), is
a conflict -- an integrity failure, never an attribution -- and a session that no record lists is not attributed.
Usage: session_boot.py      Exit 0 = ok (a record written, or nothing changed); 1 = error.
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
HEALTH_DIR = Path("/home/ubuntu/rv4_quality/health")
RAW = "/srv/rv4prod/raw"
PROC = Path("/proc")
UNITS = {"recorder_v4": "recorder_v4_proposed.py", "recorder_v4_aux": "rv4_aux.py"}
HEARTBEAT_S = 3600
FORMAT = 1
_readlink = os.readlink                                               # an indirection for the offline tests


def main_pid(unit: str) -> int:
    out = subprocess.run(["systemctl", "show", "-p", "MainPID", "--value", unit + ".service"],
                         capture_output=True, text=True, timeout=20, check=True).stdout.strip()
    return int(out)


def boot_id(proc: Path) -> str:
    return (proc / "sys/kernel/random/boot_id").read_text().strip()


def ident(proc: Path, pid: int) -> tuple:
    """(start time in clock ticks since boot, command line); a vanished process raises FileNotFoundError."""
    stat = (proc / str(pid) / "stat").read_text()
    start = int(stat[stat.rindex(")") + 2:].split()[19])        # field 22; the fields after "comm)" start at field 3
    cmd = [a.decode("utf-8", "replace") for a in (proc / str(pid) / "cmdline").read_bytes().split(b"\0") if a]
    return start, cmd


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


def observe_unit(unit: str, script: str, proc: Path, pid_of: Callable, raw: str = RAW) -> dict:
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
        return {"status": "raced", "pid": pid, "err": "the process or the unit's MainPID changed during the observation"}
    if not any(Path(x).name == script for x in a[1]):
        return {"status": "unreadable", "pid": pid, "err": f"the command line does not name {script}"}
    return {"status": "observed", "pid": pid, "start_ticks": a[0], "sessions": sessions}


def observe(proc: Path = PROC, pid_of: Callable = main_pid, units: Optional[dict] = None, raw: str = RAW) -> dict:
    b1 = boot_id(proc)
    obs = {u: observe_unit(u, s, proc, pid_of, raw) for u, s in sorted((units or UNITS).items())}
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


def run_once(now: Callable = time.time, state_dir: Path = STATE_DIR, health_dir: Path = HEALTH_DIR,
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
        rec = {"format": FORMAT, "t": round(t, 3), "m_ns": time.monotonic_ns(), "reason": reason, **obs}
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


def attribute(paths: list) -> dict:
    """{"sessions": {"<ns>/<session>": {"boot_id", "unit", "pid", "start_ticks", "evidence": {"file", "offset",
    "sha256"}}}, "conflicts": [...]}, from the `observed` records of the given day files.  A session in "conflicts"
    must never be used (the consumer fails closed), and a session absent from "sessions" is not attributed."""
    seen, conflicts = {}, []
    for p in sorted(Path(x) for x in paths):
        off = 0
        with open(p, "rb") as fh:
            for raw_line in fh:
                line_off, off = off, off + len(raw_line)
                if not raw_line.endswith(b"\n"):
                    break                                              # a line still being written is not evidence
                rec = json.loads(raw_line)
                for unit, u in sorted(rec.get("units", {}).items()):
                    if u.get("status") != "observed":
                        continue
                    who = (rec.get("boot_id"), unit, u.get("pid"), u.get("start_ticks"))
                    for s in u.get("sessions", []):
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


def main() -> int:
    import fcntl
    STATE_DIR.mkdir(mode=0o755, exist_ok=True)
    lock = open(STATE_DIR / ".lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0                                                       # the previous run is still active
    try:
        rec = run_once()
    except Exception as e:  # noqa: BLE001
        print(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} session_boot failed: {e!r}", flush=True)
        return 1
    if rec is not None and rec["reason"] != "heartbeat":
        print(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {rec['reason']}: "
              + "; ".join(f"{u} {v['status']} {','.join(v.get('sessions', []))}" for u, v in rec["units"].items()),
              flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
