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
  - socket lifecycle events in the sample line: `open` with the local and remote address when an inode first
    appears, `gone` with its last queues when it disappears (a disappearance is not a close reason, #157 R2);
  - every failed read as null plus an error entry, never as zero.
Bounds (#157 R3): writing pauses while the free space on / is below FREE_MIN_B (above the aux disk guard) or STATE_DIR
holds more than DIR_MAX_B; a pause and its resume are recorded with the seconds paused.  Day files older than
KEEP_DAYS days are deleted (in STATE_DIR only); there is no compression work.  The unit (rv4-wslag.service) runs with
a read-only file system except STATE_DIR, a bounded restart policy, and no dependency on or control of the recorders.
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
KEEP_DAYS = 7
FORMAT = 1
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
    try:
        names = os.listdir(proc / str(pid) / "fd")
    except OSError as e:
        errs.append(f"{pid} fd: {type(e).__name__}")
        return None
    out = set()
    for n in names:
        try:
            t = _readlink(proc / str(pid) / "fd" / n)
        except OSError:
            continue                                                  # closed between the listing and the read
        if t.startswith("socket:["):
            out.add(int(t[8:-1]))
    return out


def tcp_table(proc: Path, pid: int, errs: list) -> Optional[dict]:
    """{inode: (local, remote, state, tx_queue, rx_queue)} from the process's own tcp and tcp6 tables."""
    rows, ok = {}, False
    for name in ("tcp", "tcp6"):
        txt = read_text(proc / str(pid) / "net" / name, errs, f"{pid} net/{name}")
        if txt is None:
            continue
        ok = True
        for ln in txt.splitlines()[1:]:
            f = ln.split()
            if len(f) < 10:
                continue
            tx, rx = f[4].split(":")
            rows[int(f[9])] = (f[1], f[2], f[3], int(tx, 16), int(rx, 16))
    return rows if ok else None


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
        self.ids: dict = {}
        self.socks: dict = {u: {} for u in UNITS}

    def sample(self) -> tuple:
        """(sample record, header-worthy identity change?)"""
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
                units[u] = None
                continue
            ident = identity(self.proc, pid, errs)
            if self.ids.get(u) != ident:
                self.ids[u], changed = ident, True
            inodes = socket_inodes(self.proc, pid, errs)
            table = tcp_table(self.proc, pid, errs) if inodes is not None else None
            socks = None
            if inodes is not None and table is not None:
                socks, cur = [], {}
                for i in sorted(inodes):
                    row = table.get(i)
                    if row is None:
                        continue                                      # not a TCP socket (unix, udp)
                    cur[i] = row
                    socks.append([i, row[4], row[3], row[2]])
                    if i not in self.socks[u]:
                        events.append({"ev": "open", "unit": u, "inode": i, "local": row[0], "remote": row[1]})
                for i, row in self.socks[u].items():
                    if i not in cur:
                        events.append({"ev": "gone", "unit": u, "inode": i, "remote": row[1], "last_rx": row[4],
                                       "last_tx": row[3]})
                self.socks[u] = cur
            units[u] = {"pid": pid, "start": ident["start"], "socks": socks,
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


def run(state_dir: Path = STATE_DIR, sampler: Optional[Sampler] = None, wall: Callable = time.time,
        mono: Callable = time.monotonic, sleep: Callable = time.sleep, free: Optional[Callable] = None,
        max_lines: Optional[int] = None) -> None:
    s = sampler or Sampler(mono=mono)
    free = free or (lambda: shutil.disk_usage("/").free)
    day, fh, written, paused_since = None, None, 0, None
    guard_t, guard_ok = -1e18, True
    nxt = mono()
    missed = 0
    while max_lines is None or written < max_lines:
        now = mono()
        if now < nxt:
            sleep(nxt - now)
        t0 = mono()
        late_ms = round((t0 - nxt) * 1000, 1)
        rec, changed = s.sample()
        dur_ms = round((mono() - t0) * 1000, 1)
        if t0 - guard_t >= GUARD_EVERY_S:
            guard_t = t0
            try:
                guard_ok = free() >= FREE_MIN_B and dir_bytes(state_dir) <= DIR_MAX_B
            except OSError:
                guard_ok = False
        tw = wall()
        d = time.strftime("%Y%m%d", time.gmtime(tw))
        if d != day:
            if fh:
                fh.close()
            day, fh = d, open(state_dir / f"wslag_{d}.jsonl", "a", buffering=1)
            retain(state_dir, d)
            fh.write(json.dumps({**header(s.proc, s.ids, "start" if written == 0 else "day"), "t": tw,
                                 "m": time.monotonic_ns()}, separators=(",", ":")) + "\n")
        elif changed:
            fh.write(json.dumps({**header(s.proc, s.ids, "identity"), "t": tw, "m": time.monotonic_ns()},
                                separators=(",", ":")) + "\n")
        if not guard_ok:
            if paused_since is None:
                paused_since = t0
                fh.write(json.dumps({"k": "pause", "t": tw, "reason": "free space or directory bound"}) + "\n")
        else:
            if paused_since is not None:
                fh.write(json.dumps({"k": "resume", "t": tw, "paused_s": round(t0 - paused_since, 1)}) + "\n")
                paused_since = None
            fh.write(json.dumps({**rec, "t": round(tw, 3), "m": time.monotonic_ns(), "late_ms": late_ms,
                                 "dur_ms": dur_ms, "missed": missed}, separators=(",", ":")) + "\n")
            written += 1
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
