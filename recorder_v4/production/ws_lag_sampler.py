"""ws_lag_sampler.py -- once a second, the receive backlog of every TCP socket of both recorders and their CPU and
memory pressure counters: the evidence for the 1013 "slow consumer" closes (DESIGN_QUALITY_OPS.md A17; QMS #157
R1-R3).  Read-only on /proc and the recorders' cgroups; writes only into STATE_DIR; never acts on a recorder.

What it records (#157 R2):
  - a header line at start, at every UTC day change and whenever an identity changes: format, this file's sha256,
    the configuration, the kernel boot id, and per recorder unit its MainPID, process start time (ticks since boot),
    cgroup path and network namespace;
  - one sample line per second: the UTC and monotonic time, the delay against the schedule and the sample's own
    duration, the number of seconds missed since the previous line; per unit the PID and start time, and per socket
    of the process (its fds, matched with that process's own /proc/PID/net/tcp and tcp6) [inode, rx_queue, tx_queue,
    state]; the cgroup's cpu.pressure "some" total, cpu.stat usage_usec, memory.current, memory.stat pgscan and
    workingset_refault_file; the system's /proc/pressure/cpu "some" total and the 1-min load;
  - socket lifecycle (#157r1 R2): a checkpoint event with every socket's [inode, local, remote] of a unit at the
    start, after a resume, at every day file and whenever the unit's identity (PID, start time, netns) changes or the
    unit comes back after being unavailable; between checkpoints `open` (with the tuple) and `gone` (with its last
    queues) events, keyed by inode AND tuple (an inode with another tuple is gone + open).  A disappearance is not a
    close reason (#157 R2).  Every sample carries each unit's PID, start time and netns (self-identifying);
  - incomplete observations (#157r1 R1): a failed fd listing or fd readlink (other than an fd closed meanwhile), or a
    failed tcp OR tcp6 table, makes that unit's socket list null (unknown) with an error entry; no lifecycle event is
    inferred from it and the last complete baseline is kept; every other failed read is null plus an error entry too.
Bounds (#157 R3, #157r1 R4): every record (samples, headers, checkpoints, pause/resume markers) goes through one
writer with a byte budget: the free space on / and the directory's size are re-checked every GUARD_EVERY_S seconds and
after every GUARD_BYTES written; below FREE_MIN_B free or above DIR_MAX_B in the directory, writing pauses.  Only the
pause and resume markers may use a reserve of RESERVE_B per day beyond DIR_MAX_B, so the directory never exceeds
DIR_MAX_B + RESERVE_B + GUARD_BYTES.  A pause is an unknown interval: no sample, header or lifecycle event is
written; the resume marker gives the seconds paused, and a checkpoint follows.  Day files older than KEEP_DAYS days are
deleted (in STATE_DIR only); there is no compression work.  The unit (rv4-wslag.service) runs with a read-only file
system except STATE_DIR, a bounded restart policy, and no dependency on or control of the recorders.
Interpretation (#157 R1): a sampled high rx_queue supports a local receive backlog, not its causal primacy; a low
rx_queue cannot exclude brief stalls, TLS or userspace buffering, or network effects.  The analysis reports observed
backlog / no observed backlog / insufficient evidence, never a cause.
Usage: ws_lag_sampler.py [--once]      (--once: one sample to stdout, nothing written; the installer's check)
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

STATE_DIR = Path("/var/lib/rv4_wslag")
PROC = Path("/proc")
CGROUP = Path("/sys/fs/cgroup")
UNITS = ("recorder_v4", "recorder_v4_aux")
PERIOD_S = 1.0
PID_REFRESH_S = 10.0
FREE_MIN_B = 7 * 2**30
DIR_MAX_B = 400 * 2**20
GUARD_EVERY_S = 30.0
GUARD_BYTES = 256 * 2**10
RESERVE_B = 64 * 2**10
KEEP_DAYS = 7
FORMAT = 2
_readlink = os.readlink                                               # indirection for the offline tests


def read_text(p: Path, errs: list, what: str) -> Optional[str]:
    try:
        return p.read_text()
    except OSError as e:
        errs.append(f"{what}: {type(e).__name__}")
        return None


def main_pid(unit: str) -> int:
    out = subprocess.run(["systemctl", "show", "-p", "MainPID", "--value", unit + ".service"],
                         capture_output=True, text=True, timeout=10, check=True).stdout.strip()
    return int(out)


def identity(proc: Path, pid: int, errs: list) -> dict:
    """PID, start time, cgroup path and network namespace of the process (null on failure)."""
    out = {"pid": pid, "start": None, "cgroup": None, "netns": None}
    st = read_text(proc / str(pid) / "stat", errs, f"{pid} stat")
    if st:
        out["start"] = int(st[st.rindex(")") + 2:].split()[19])
    cg = read_text(proc / str(pid) / "cgroup", errs, f"{pid} cgroup")
    if cg:
        out["cgroup"] = next((ln.split("::", 1)[1] for ln in cg.splitlines() if ln.startswith("0::")), None)
    try:
        out["netns"] = _readlink(proc / str(pid) / "ns" / "net")
    except OSError as e:
        errs.append(f"{pid} netns: {type(e).__name__}")
    return out


def socket_inodes(proc: Path, pid: int, errs: list) -> Optional[set]:
    """The socket inodes of the process's fds, or None when the observation is incomplete (#157r1 R1)."""
    try:
        names = os.listdir(proc / str(pid) / "fd")
    except OSError as e:
        errs.append(f"{pid} fd: {type(e).__name__}")
        return None
    out, ok = set(), True
    for n in names:
        try:
            t = _readlink(proc / str(pid) / "fd" / n)
        except FileNotFoundError:
            continue                                                  # the fd was closed between listing and read
        except OSError as e:
            errs.append(f"{pid} fd {n}: {type(e).__name__}")
            ok = False
            continue
        if t.startswith("socket:["):
            out.add(int(t[8:-1]))
    return out if ok else None


def tcp_table(proc: Path, pid: int, errs: list) -> Optional[dict]:
    """{inode: (local, remote, state, tx_queue, rx_queue)} from the process's own tcp AND tcp6 tables; None unless both
    were read (#157r1 R1: a partial table would hide sockets of the other family)."""
    rows = {}
    for name in ("tcp", "tcp6"):
        txt = read_text(proc / str(pid) / "net" / name, errs, f"{pid} net/{name}")
        if txt is None:
            return None
        for ln in txt.splitlines()[1:]:
            f = ln.split()
            if len(f) < 10:
                continue
            tx, rx = f[4].split(":")
            rows[int(f[9])] = (f[1], f[2], f[3], int(tx, 16), int(rx, 16))
    return rows


def cg_counters(cg_root: Path, cg: Optional[str], errs: list) -> dict:
    out = {"cpu_some_us": None, "usage_us": None, "mem_b": None, "pgscan": None, "refault": None}
    if not cg:
        errs.append("no cgroup path")
        return out
    d = cg_root / cg.lstrip("/")
    t = read_text(d / "cpu.pressure", errs, f"{cg} cpu.pressure")
    if t:
        out["cpu_some_us"] = int(t.split("total=")[1].split()[0])
    t = read_text(d / "cpu.stat", errs, f"{cg} cpu.stat")
    if t:
        out["usage_us"] = next((int(x.split()[1]) for x in t.splitlines() if x.startswith("usage_usec ")), None)
    t = read_text(d / "memory.current", errs, f"{cg} memory.current")
    if t:
        out["mem_b"] = int(t.strip())
    t = read_text(d / "memory.stat", errs, f"{cg} memory.stat")
    if t:
        kv = dict(x.split() for x in t.splitlines() if len(x.split()) == 2)
        out["pgscan"] = int(kv["pgscan"]) if "pgscan" in kv else None
        out["refault"] = int(kv["workingset_refault_file"]) if "workingset_refault_file" in kv else None
    return out


class Sampler:
    def __init__(self, proc: Path = PROC, cg_root: Path = CGROUP, pid_of: Callable = main_pid,
                 mono: Callable = time.monotonic) -> None:
        self.proc, self.cg_root, self.pid_of, self.mono = proc, cg_root, pid_of, mono
        self.pids: dict = {}
        self.pid_t = -1e18
        self.ids: dict = {u: None for u in UNITS}
        self.socks: dict = {u: None for u in UNITS}                   # the last complete baseline, or None
        self.checkpoint: dict = {u: True for u in UNITS}

    def checkpoint_all(self) -> None:
        """The next sample writes a checkpoint for every unit (start, resume, day file) instead of open/gone."""
        self.checkpoint = {u: True for u in UNITS}

    def sample(self) -> tuple:
        """(sample record, identity changed?)"""
        errs, events = [], []
        if self.mono() - self.pid_t >= PID_REFRESH_S:
            for u in UNITS:
                try:
                    self.pids[u] = self.pid_of(u)
                except Exception as e:  # noqa: BLE001
                    errs.append(f"{u} MainPID: {type(e).__name__}")
                    self.pids[u] = None
            self.pid_t = self.mono()
        units, changed = {}, False
        for u in UNITS:
            pid = self.pids.get(u)
            if not pid:
                if self.ids[u] is not None:
                    changed = True
                self.ids[u], self.socks[u], self.checkpoint[u] = None, None, True   # R2: no stale state carried
                units[u] = None
                continue
            ident = identity(self.proc, pid, errs)
            key = (ident["pid"], ident["start"], ident["netns"])
            if self.ids[u] is None or (self.ids[u]["pid"], self.ids[u]["start"], self.ids[u]["netns"]) != key \
                    or self.ids[u] != ident:
                changed = True
                if self.ids[u] is None or (self.ids[u]["pid"], self.ids[u]["start"], self.ids[u]["netns"]) != key:
                    self.socks[u], self.checkpoint[u] = None, True    # a new process: a new lifecycle scope
                self.ids[u] = ident
            inodes = socket_inodes(self.proc, pid, errs)
            table = tcp_table(self.proc, pid, errs) if inodes is not None else None
            socks = None
            if inodes is not None and table is not None and None not in key:
                cur = {i: table[i] for i in sorted(inodes) if i in table}     # unix/udp sockets are not in it
                socks = [[i, r[4], r[3], r[2]] for i, r in cur.items()]
                if self.checkpoint[u] or self.socks[u] is None:
                    events.append({"ev": "checkpoint", "unit": u, "socks": [[i, r[0], r[1]] for i, r in cur.items()]})
                    self.checkpoint[u] = False
                else:
                    old = self.socks[u]
                    for i, r in cur.items():
                        if i not in old or old[i][:2] != r[:2]:
                            if i in old:
                                events.append({"ev": "gone", "unit": u, "inode": i, "remote": old[i][1],
                                               "last_rx": old[i][4], "last_tx": old[i][3]})
                            events.append({"ev": "open", "unit": u, "inode": i, "local": r[0], "remote": r[1]})
                    for i, r in old.items():
                        if i not in cur:
                            events.append({"ev": "gone", "unit": u, "inode": i, "remote": r[1], "last_rx": r[4],
                                           "last_tx": r[3]})
                self.socks[u] = cur
            units[u] = {"pid": pid, "start": ident["start"], "netns": ident["netns"], "socks": socks,
                        **cg_counters(self.cg_root, ident["cgroup"], errs)}
        sysd = {"cpu_some_us": None, "load1": None}
        t = read_text(self.proc / "pressure" / "cpu", errs, "pressure/cpu")
        if t:
            sysd["cpu_some_us"] = int(t.split("total=")[1].split()[0])
        t = read_text(self.proc / "loadavg", errs, "loadavg")
        if t:
            sysd["load1"] = float(t.split()[0])
        return {"k": "s", "u": units, "sys": sysd, "ev": events, "err": errs}, changed


def header(proc: Path, ids: dict, reason: str) -> dict:
    try:
        boot = (proc / "sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        boot = None
    return {"k": "h", "format": FORMAT, "reason": reason,
            "sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "config": {"period_s": PERIOD_S, "units": UNITS, "free_min_b": FREE_MIN_B, "dir_max_b": DIR_MAX_B,
                       "keep_days": KEEP_DAYS}, "boot_id": boot, "units": ids}


def dir_bytes(d: Path) -> int:
    return sum(p.stat().st_size for p in d.glob("wslag_*.jsonl"))


def retain(d: Path, today: str) -> None:
    cutoff = time.strftime("%Y%m%d", time.gmtime(time.time() - KEEP_DAYS * 86400))
    for p in d.glob("wslag_*.jsonl"):
        day = p.name[6:14]
        if day.isdigit() and day < cutoff and day != today:
            p.unlink()


class Writer:
    """Every record goes through here (#157r1 R4).  The bounds are re-checked every GUARD_EVERY_S seconds and after
    every GUARD_BYTES written; outside them only pause/resume markers may use the per-day RESERVE_B."""

    def __init__(self, state_dir: Path, free: Callable, mono: Callable) -> None:
        self.dir, self.free, self.mono = state_dir, free, mono
        self.fh, self.day = None, None
        self.guard_t, self.since, self.ok, self.reserve = -1e18, 0, True, RESERVE_B

    def guard(self, force: bool = False) -> bool:
        if force or self.mono() - self.guard_t >= GUARD_EVERY_S or self.since >= GUARD_BYTES:
            self.guard_t, self.since = self.mono(), 0
            try:
                self.ok = self.free() >= FREE_MIN_B and dir_bytes(self.dir) <= DIR_MAX_B
            except OSError:
                self.ok = False
        return self.ok

    def open_day(self, day: str) -> None:
        if self.fh:
            self.fh.close()
        self.day, self.fh, self.reserve = day, open(self.dir / f"wslag_{day}.jsonl", "a", buffering=1), RESERVE_B
        retain(self.dir, day)

    def write(self, rec: dict, marker: bool = False) -> bool:
        line = json.dumps(rec, separators=(",", ":")) + "\n"
        if not self.guard():
            if not marker or len(line) > self.reserve:
                return False
            self.reserve -= len(line)
        self.fh.write(line)
        self.since += len(line)
        return True


def run(state_dir: Path = STATE_DIR, sampler: Optional[Sampler] = None, wall: Callable = time.time,
        mono: Callable = time.monotonic, sleep: Callable = time.sleep, free: Optional[Callable] = None,
        max_lines: Optional[int] = None, max_iter: Optional[int] = None) -> None:
    s = sampler or Sampler(mono=mono)
    w = Writer(state_dir, free or (lambda: shutil.disk_usage("/").free), mono)
    written, paused_since, reason, it = 0, None, "start", 0
    nxt = mono()
    missed = 0
    while (max_lines is None or written < max_lines) and (max_iter is None or it < max_iter):
        it += 1
        now = mono()
        if now < nxt:
            sleep(nxt - now)
        t0 = mono()
        tw = wall()
        d = time.strftime("%Y%m%d", time.gmtime(tw))
        if d != w.day:
            w.open_day(d)
            if paused_since is None:
                reason = reason or "day"
        if not w.guard():
            if paused_since is None:                                  # pausing: an unknown interval begins
                paused_since = t0
                w.write({"k": "pause", "t": tw, "reason": "free space or directory bound"}, marker=True)
        else:
            if paused_since is not None:
                w.write({"k": "resume", "t": tw, "paused_s": round(t0 - paused_since, 1)}, marker=True)
                paused_since, reason = None, "resume"
            if reason:
                s.checkpoint_all()                                    # R2: tuples again after start/day/resume
            late_ms = round((t0 - nxt) * 1000, 1)
            rec, changed = s.sample()
            dur_ms = round((mono() - t0) * 1000, 1)
            if reason or changed:
                w.write({**header(s.proc, s.ids, reason or "identity"), "t": tw, "m": time.monotonic_ns()})
            if w.write({**rec, "t": round(tw, 3), "m": time.monotonic_ns(), "late_ms": late_ms, "dur_ms": dur_ms,
                        "missed": missed}):
                written += 1
            reason = None
        nxt += PERIOD_S
        after = mono()
        missed = 0
        if after > nxt + PERIOD_S:                                    # fell behind: skip, and say how many
            missed = int((after - nxt) // PERIOD_S)
            nxt += missed * PERIOD_S


def main(argv: list) -> int:
    if argv == ["--once"]:
        rec, _ = Sampler().sample()
        print(json.dumps(rec))
        return 0 if not rec["err"] else 2
    if argv:
        print(__doc__.strip().splitlines()[-1])
        return 1
    if not STATE_DIR.is_dir():
        print("ws_lag_sampler: the state directory does not exist (not installed)", flush=True)
        return 1
    run()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
