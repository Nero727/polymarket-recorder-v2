"""segments_unit.py -- the hourly book-validation unit (DESIGN_QUALITY_OPS.md section A; QMS #129 R1, R3, R6).

For hour H of every main (dev) session with chunks in H, a view of the hours H-1..H+1 of that session (symlinks to its
local chunks and its session manifest) is validated by the approved part-1 tool segments.py (QMS #112/#113, used
unchanged), and the windows that START in H are reported:
  validated    segments.py's per-leg exposure split copied unchanged: valid_unqualified is otherwise-valid time
               without G10 evidence; quarantined, excluded and unknown keep their reasons;
  unvalidated  with its reason, never a validity figure: run failed (segments.py exit != 0 or no result), inventory
               incomplete (segments status not OK), context hour missing (the session existed in the neighbouring
               hour but its chunks are not on the box), not inside the view.
Not ready (the next run retries): an open part in H-1..H+1 of the session, or hour H+1 not over.
Deferred (QMS #130 Q130-2; nothing written, retried later): segments.py is launched only outside 00:00-02:59 UTC (the
nightly sync, seals and stage 3) and only when its enforced end -- the launcher's RuntimeMaxSec, which must equal
RUN_MAX_S -- falls before the next 00:00 UTC; this is checked immediately before each launch.  Every stage runs in a
named capped scope built here (scope_cmd); tests pass their own launcher.
Provenance: every chunk of the view (name, gz_sha256 from its manifest), segments.py's own `inputs` (package and tool
sha256), this wrapper's sha256, the registry sha256, the limits and the arguments.
Output: OUT_DIR/<session>/segments_<session>_<H>.json (+ segments.py's segments file), written once.

G10 (DESIGN_QUALITY_OPS.md A5; QMS #133 APPROVE WITH CHANGES R1, R2), when --g10 names g10_bound.py and no G10_OFF
file exists in OUT_DIR: g10_bound.py (approved, unchanged) runs first on the same view (the binding requires identical
files) in its own named scope (G10_CAP_MIB, no swap, one core (#162), G10_MAX_S), then segments.py in its own named scope
(SEG_CAP_MIB, RUN_MAX_S) with `--g10-evidence` of the file THIS run wrote (in its own temporary directory: never stale
evidence).  All sizes are MiB (systemd's M, /proc/meminfo kB / 1024, cgroup bytes / 2^20).
  admission (R1), immediately before each stage, under the shared heavy lock held by segments_hourly.sh:
      MemAvailable >= stage cap + (recorder cap - recorder current) + (aux cap - aux current)
                      + sum over running capped scopes of (their cap - current) + HOST_RESERVE_MIB;
      not admitted: the unit is deferred (nothing written); an hour older than 18 h runs segments without G10, its
      windows carrying "G10 deferred: memory";
  pressure (R2), polled every 2 s while a stage runs: MemAvailable < HOST_RESERVE_MIB or the recorder's memory PSI
      "some avg10" >= PSI_LIMIT stops the stage at once (its scope is killed), writes OUT_DIR/G10_OFF with the reason
      (fallback C: from then on segments runs without G10 until the file is removed by hand) and defers the unit;
  G10 failure (exit != 0, incl. a kill at its cap): no evidence is used; segments still runs and the unit records
      "G10 run failed: <exit>"; otherwise-valid windows stay valid_unqualified by segments' own rule.

QMS #134 (fail closed): a missing or invalid required memory reading (MemAvailable; the recorder's memory.max,
memory.current, memory.pressure; the aux unit's while its cgroup exists) defers the unit and writes G10_OFF; the
segments admission applies to every hour (an hour never admitted is recorded `unvalidated` only once it is older than
LAST_CHANCE_S); pressure is checked immediately before every launch; on a stop the fallback is persisted first, then
the named scope (unique per launch) is killed and confirmed empty -- if it cannot be confirmed, the unit exits 4 and
segments_hourly.sh starts no heavy work while a stage scope still runs.  Evidence is archived only with a completed
result; every window carries the unit's G10 status.

QMS #137 (validation throughput): every decision of a unit (not ready, deferred, waiting, admitted, stopped, written)
is appended as one JSON line to OUT_DIR/decisions.jsonl with the session, hour, attempt, stage, reason, the admission
components incl. the competing capped scopes, the pressure reading and the stage wall times (P3, R5; bounded: one
rotation at LOG_MAX_B).  After a completed G10 stage the unit first confirms that stage's scope is gone; when the
segments admission then fails, it waits (P2a, R3) up to WAIT_MAX_S, polling every WAIT_POLL_S, never with a stage
running: every poll re-checks pressure and telemetry (a reason persists the fallback and defers, as before every
launch) and the launch cutoff, and the admission is recomputed.  Before segments.py starts, the view's source files
(size and mtime of every symlink target and the session manifest) must equal those taken when the view was built, no
chunk file may have appeared for its hours since, and >= DISK_MIN_B must be free; otherwise the unit defers and the
evidence is discarded (logged as g10_discarded).  The
wait applies only when this run holds evidence; without it a refusal defers at once, as before.
QMS #138: one call validates ONE session-hour (--session), so every gate of segments_hourly.sh applies between any
two units; a finished segments stage's scope must be empty as well before the unit returns.  G10 labels distinguish
"evidence produced" (G10 completed), "evidence used" (passed to segments.py and the result written with it), "evidence
passed; segments run failed" and "evidence produced, not used (segments not admitted)"; a deferred unit writes nothing
and its decision record says g10_discarded.  Every decision record carries the same fields.
`segments_unit.py sweep RAW_NS_DIR OUT_DIR [--seals SEAL_NS_DIR] [--since YYYYMMDD] [--max N] [--max-days D]
[--deadline EPOCH] [--want FILE] [--off FILE]` (#137 R4, #138 Q138-2, #138r1): every session-hour that ended more than
LOOKBACK_S ago and has no result is written once as `unvalidated` (G10 "no completed validation (aged out)", since
earlier G10 runs are not reflected).  Durable discovery: every day seal from --since on -- a seal lists every chunk of
its day and is written before the nightly cleanup may delete any of them -- is traversed, oldest first, until all its
session-hours have a result, then marked accounted (OUT_DIR/.swept/<day>.json, bound to the seal's sha256); then the
session directories on the box.  Bounded and resumable: at most D unaccounted seals per call; it stops at N records,
at the deadline, when a restore waits, when the worker is switched off or below the disk reserve, checked before every
seal, session directory and record; segments_hourly.sh runs it in a capped scope (memory, RuntimeMaxSec).

Usage: segments_unit.py RAW_NS_DIR YYYYMMDDHH OUT_DIR PACKAGE_DIR SEGMENTS_PY --session SESSION_DIR [--registry FILE]
                        [--g10 G10_BOUND_PY]
       segments_unit.py sweep RAW_NS_DIR OUT_DIR [--seals SEAL_NS_DIR] [--since YYYYMMDD] [--max N] [--max-days D]
                              [--deadline EPOCH] [--want FILE] [--off FILE]
Exit 0 = written or present for every session, 3 = not ready or deferred, 4 = a stopped stage not confirmed gone,
1 = error.
"""
from __future__ import annotations

import calendar
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Optional

FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")
RUN_MAX_S = 2400                                    # segments.py measured 16 min wall for a 3-hour view at half a core
# G10_MAX_S (#188 R2): 1800 -> 3000.  On 2026-11-05 (a weekday) the G10 of hours 14-16 was killed at 1800 s after
# 21.9-24.3 CPU-min at about 0.8 core; a peak hour needs more than 30 min of wall.
G10_MAX_S = 3000
# The CPU quotas (QMS #162; DESIGN_QUALITY_OPS.md A20): one full core for G10.  Since the data volume doubled
# (10-18 20:00), a busy hour needs ~1000 s of CPU (2026102015: 1008 s), more than half a core gives in G10_MAX_S.
# The total CPU is the same; it ends sooner.  #188 R2: the segments stage gets one core too -- on 2026-11-05 it used
# exactly its half core (14.2-14.7 CPU-min in about 1790 s) while 30-45% of the CPU was idle in its phase.
G10_CPU_PCT, STAGE_CPU_PCT = 100, 100
SEG_CAP_MIB, G10_CAP_MIB = 300, 500                 # segments.py 220 MB, g10_bound.py 426 MB measured peaks; segments
                                                    # at 300 MiB without swap (QMS #144 Q3; DESIGN A7)
G10_TRIAL_RAM_MIB, G10_TRIAL_SWAP_MIB = 300, 512    # the guarded G10 swap trial (QMS #144 R2-R4; DESIGN A7)
SWAP_MARGIN_MIB = 256                               # free swap kept beyond the trial stage's swap cap
TRIAL_FLAG, TRIAL_FAILED, TRIAL_LOG = "G10_SWAP_TRIAL", "G10_SWAP_TRIAL_FAILED", "g10_swap_trial.jsonl"
IO_STALL_MAX_US, GUARD_WINDOW_S = 500_000, 10       # trial: either recorder's io "some" stall above 5 % over 10 s stops
DEV_UTIL_MAX = 0.80                                 # trial: the root device busy above 80 % over 10 s stops the stage
LIVE_MAX_AGE_S = 60                                 # trial: either recorder's newest open chunk older than this stops
DEV_STAT = Path("/sys/block/nvme0n1/stat")          # the root device (/dev/nvme0n1p1), shared with the recorders
RAWS = {"main": Path("/srv/rv4prod/raw/dev"), "aux": Path("/srv/rv4prod/raw/second")}
RECORDER_UNITS = {"main": "recorder_v4.service", "aux": "recorder_v4_aux.service"}
HOST_RESERVE_MIB = 300                              # the host and the small hourly jobs (QMS #133 R1)
PSI_LIMIT = 5.0                                     # the recorder's memory PSI "some avg10" (%) that stops a stage (R2)
OLD_HOUR_S = 18 * 3600                              # after this, an hour runs without G10 rather than wait longer
LAST_CHANCE_S = 19.5 * 3600                         # after this, an hour never admitted is recorded as unvalidated
MAINT_END_HOUR = 3                                  # 00:00-02:59 UTC: the nightly sync, seals, stage 3 (QMS #130 Q130-2)
LOOKBACK_S = 20 * 3600                              # segments_hourly.sh tries hours that ended up to 20 h ago (#137 R4)
WAIT_MAX_S, WAIT_POLL_S = 600, 15                   # after G10: wait at most 10 min for the segments admission (#137 R3)
SCOPE_GONE_S = 30                                   # a finished stage's scope must be empty before the next (#137 R1)
DISK_MIN_B = 6_500_000_000                          # free disk before every stage launch, as segments_hourly.sh (R1)
LOG_MAX_B = 5_000_000                               # decisions.jsonl is rotated once at this size (#137 R5: bounded)
SWEEP_DAYS_PER_RUN = 2                              # unaccounted day seals the sweep traverses per call (#138r1)
WANT_STALE_S = 3 * 3600                             # a restore's .heavy.want older than this is ignored (#137 R2)
TERMINAL = {"not_ready", "deferred", "deferred_scope_alive", "unvalidated", "validated", "partly_unvalidated"}
CG = Path("/sys/fs/cgroup/system.slice")
LARGE_HOST_MIB = 3500                                 # #179r1 F3a: a host with this much memory (t3.medium, 4 GiB) ...
LARGE_CAPS_MIB = (600, 800)                           # ... gets these caps for segments.py and g10_bound.py
SMALL_CAPS_MIB = (300, 500)                           # the measured caps of the 2 GiB host (unchanged)
PEAKS: dict = {}                                      # stage scope name -> its largest memory.peak reading, or None
WS_METRIC = "ws_proxy_v1"                             # #183: the working-set evidence of every stage launch
WS: dict = {}                                         # stage scope name -> that launch's working-set record


def host_mem_mib(meminfo: Path = Path("/proc/meminfo")) -> Optional[int]:
    try:
        kb = next(int(x.split()[1]) for x in meminfo.read_text().splitlines() if x.startswith("MemTotal:"))
    except (OSError, StopIteration, ValueError, IndexError):
        return None
    return kb // 1024


def stage_caps(total_mib: Optional[int]) -> tuple:
    """(segments cap, G10 cap) in MiB: the larger caps only on a host of at least LARGE_HOST_MIB (the reviewed
    resize, #179r1 F3a), else the measured small-host caps.  An unreadable MemTotal keeps the small caps."""
    return LARGE_CAPS_MIB if total_mib is not None and total_mib >= LARGE_HOST_MIB else SMALL_CAPS_MIB


def peak_mib(name: str) -> Optional[int]:
    """The stage's largest memory.peak reading in MiB, None when no reading was ever taken (never a peak below the
    cap: #179r1)."""
    v = PEAKS.get(name)
    return None if v is None else v >> 20


def read_kv(p: Path) -> Optional[dict]:
    """A cgroup key/value file (memory.stat, memory.events) as ints; None when absent or unreadable."""
    try:
        return {k: int(v) for k, v in (x.split() for x in p.read_text().splitlines() if x.strip())}
    except (OSError, ValueError):
        return None


def ws_launch(name: str, cmd: list, poll_s: float) -> None:
    """A new launch's working-set record (#183 P1, 183-R1..R3).  max_b is a SAMPLED non-cache working-set proxy:
    the largest anon + kernel + shmem of the stage scope's memory.stat over the polls (kernel includes reclaimable
    memory; a spike between two polls is not seen).  events are the scope's memory.events counters (this launch's
    own: scope names are unique per launch), last read; events_terminal is True only when they were read after the
    launcher exited.  An oom_kill of 0 read before the end is not a terminal zero.  cap_b is the exact MemoryMax of
    the launch command (None when it has none)."""
    cap = next((x.split("=", 1)[1] for x in cmd if isinstance(x, str) and x.startswith("MemoryMax=")), None)
    WS[name] = {"metric": WS_METRIC, "scope": name + ".scope", "launched": True, "launch_id": uuid.uuid4().hex,
                "cap_b": int(cap[:-1]) << 20 if cap and cap.endswith("M") and cap[:-1].isdigit() else None,
                "poll_s": poll_s, "polls": 0, "samples": 0, "first_t": None, "last_t": None, "max_b": None,
                "events": None, "events_terminal": False}


def ws_sample(name: str, terminal: bool = False) -> None:
    rec = WS.get(name)
    if rec is None or not rec.get("launched"):
        return
    d = CG / f"{name}.scope"
    st, ev = read_kv(d / "memory.stat"), read_kv(d / "memory.events")
    if not terminal:
        rec["polls"] += 1
    if st is not None and all(k in st for k in ("anon", "kernel", "shmem")):
        v, now = st["anon"] + st["kernel"] + st["shmem"], time.time()
        rec["samples"] += 1
        rec["max_b"] = v if rec["max_b"] is None else max(rec["max_b"], v)
        rec["first_t"] = rec["first_t"] or now
        rec["last_t"] = now
    if ev is not None:
        rec["events"] = {k: ev.get(k) for k in ("low", "high", "max", "oom", "oom_kill")}
        rec["events_terminal"] = terminal


def ws_rec(name: str, ran: bool = True) -> dict:
    """A decision record's working-set evidence (#183): the launch's record, or an explicit statement that no stage
    ran (never inferred from a missing reading)."""
    if not ran:
        return {"metric": WS_METRIC, "scope": name + ".scope", "launched": False, "reason": "no stage ran"}
    return dict(WS.get(name) or {"metric": WS_METRIC, "scope": name + ".scope", "launched": None,
                                  "reason": "no record of this launch"})


def launch_allowed(now: float, need_s: int = RUN_MAX_S) -> bool:
    """A validation may start only outside the maintenance window and only if its enforced end (the scopes'
    RuntimeMaxSec, need_s in total) plus a margin lies before the next 00:00 UTC."""
    t = time.gmtime(now)
    if t.tm_hour < MAINT_END_HOUR:
        return False
    midnight = calendar.timegm((t.tm_year, t.tm_mon, t.tm_mday, 0, 0, 0)) + 86400
    return now + need_s + 120 <= midnight


class TelemetryError(Exception):
    """A required memory reading is missing or invalid: everything fails closed (QMS #134 Q134-2)."""


class Memory:
    """The host's and the recorders' memory, from /proc/meminfo and the cgroup files (MiB; QMS #133 R1, R2).
    Required readings (MemAvailable; the recorder's memory.max, memory.current and memory.pressure; the aux unit's
    limits while its cgroup exists) raise TelemetryError when missing or invalid.  A stopped aux unit (no cgroup) and a
    capped scope that vanishes while being read count as no headroom; uncapped scopes (login sessions) are not quality
    jobs and are not budgeted."""

    def __init__(self, meminfo: Path = Path("/proc/meminfo"), cg: Path = CG) -> None:
        self.meminfo, self.cg = meminfo, cg

    def available(self) -> int:
        try:
            for ln in self.meminfo.read_text().splitlines():
                if ln.startswith("MemAvailable:"):
                    return int(ln.split()[1]) // 1024
        except (OSError, ValueError, IndexError) as e:
            raise TelemetryError(f"MemAvailable unreadable: {type(e).__name__}")
        raise TelemetryError("no MemAvailable")

    def swap_free(self) -> int:
        try:
            for ln in self.meminfo.read_text().splitlines():
                if ln.startswith("SwapFree:"):
                    return int(ln.split()[1]) // 1024
        except (OSError, ValueError, IndexError) as e:
            raise TelemetryError(f"SwapFree unreadable: {type(e).__name__}")
        raise TelemetryError("no SwapFree")

    def headroom(self, d: Path, required: bool) -> int:
        """cap - current of a cgroup in MiB."""
        try:
            mx = (d / "memory.max").read_text().strip()
            cur = int((d / "memory.current").read_text())
            if cur < 0:
                raise ValueError("negative memory.current")
        except FileNotFoundError:
            if required:
                raise TelemetryError(f"{d.name}: memory files missing")
            return 0                                                       # vanished while being read
        except (OSError, ValueError) as e:
            # A listed scope removed while being read can fail with another error than FileNotFoundError (11-01 22:27,
            # a union scope ending: OSError, G10_OFF latched).  It counts as vanished only when its cgroup is seen gone
            # within 0.6 s; a cgroup still present with unreadable files stays a telemetry failure (fail closed).
            if not required:
                for _ in range(3):
                    if not d.is_dir():
                        return 0
                    time.sleep(0.2)
            errno = f" errno {e.errno}" if isinstance(e, OSError) and e.errno is not None else ""
            raise TelemetryError(f"{d.name}: invalid memory files ({type(e).__name__}{errno})")
        if not mx.isdigit():
            if required:
                raise TelemetryError(f"{d.name}: no numeric memory.max ({mx!r})")
            return 0                                                       # uncapped: a login session, not a job
        return max(0, int(mx) - cur) >> 20

    def need(self, cap_mib: int) -> dict:
        if not (self.cg / "recorder_v4.service").is_dir():
            raise TelemetryError("the recorder's cgroup is missing")
        rec = self.headroom(self.cg / "recorder_v4.service", True)
        aux_d = self.cg / "recorder_v4_aux.service"
        aux = self.headroom(aux_d, True) if aux_d.is_dir() else 0          # a stopped aux unit cannot grow
        listed = [(d.name, self.headroom(d, False)) for d in sorted(self.cg.glob("*.scope"))]
        scopes = sum(x for _, x in listed)
        need = cap_mib + rec + aux + scopes + HOST_RESERVE_MIB
        return {"available_mib": self.available(), "need_mib": need, "stage_cap_mib": cap_mib,
                "recorder_headroom_mib": rec, "aux_headroom_mib": aux, "aux_running": aux_d.is_dir(),
                "running_scopes_headroom_mib": scopes, "host_reserve_mib": HOST_RESERVE_MIB,
                "running_scopes": [{"scope": n, "headroom_mib": x} for n, x in listed if x]}   # #137 R5: who competes

    def pressure(self) -> Optional[str]:
        a = self.available()
        if a < HOST_RESERVE_MIB:
            return f"MemAvailable {a} MiB below the {HOST_RESERVE_MIB} MiB reserve"
        try:
            lines = (self.cg / "recorder_v4.service" / "memory.pressure").read_text().splitlines()
            some = [ln for ln in lines if ln.startswith("some ")]
            v = float(dict(x.split("=") for x in some[0].split()[1:])["avg10"])
        except (OSError, ValueError, KeyError, IndexError) as e:
            raise TelemetryError(f"recorder memory PSI unreadable ({type(e).__name__})")
        if not math.isfinite(v) or not 0.0 <= v <= 100.0:
            raise TelemetryError(f"recorder memory PSI out of range ({v!r})")
        if v >= PSI_LIMIT:
            return f"recorder memory pressure some avg10 {v} % >= {PSI_LIMIT} %"
        return None

    def check(self) -> Optional[str]:
        """All required readings revalidated (need(0) raises on a lost, uncapped or invalid recorder/aux limit) plus
        pressure(); any telemetry failure is a reason to stop (fail closed; QMS #134r1-1)."""
        try:
            self.need(0)
            return self.pressure()
        except TelemetryError as e:
            return f"telemetry unavailable: {e}"
        except Exception as e:  # noqa: BLE001 - any other failure of the monitor also stops the stage
            return f"monitor error: {type(e).__name__}: {str(e)[:120]}"


SEG_CAP_MIB, G10_CAP_MIB = stage_caps(host_mem_mib())   # #179r1 F3a: the caps in force on this host


def scope_cmd(name: str, cap_mib: int, max_s: int, swap_mib: int = 0) -> list:
    """A named, capped transient scope for one stage (it can be killed by name).  swap_mib > 0 only for the guarded
    G10 swap trial (QMS #144 R2).  The CPU quota follows the stage named: G10_CPU_PCT for rv4-g10-*, else
    STAGE_CPU_PCT (QMS #162)."""
    cpu = G10_CPU_PCT if name.startswith("rv4-g10-") else STAGE_CPU_PCT
    return ["sudo", "-n", "systemd-run", "--quiet", "--scope", "--unit", name, "-p", f"MemoryMax={cap_mib}M",
            "-p", f"MemorySwapMax={swap_mib}M" if swap_mib else "MemorySwapMax=0", "-p", f"CPUQuota={cpu}%",
            "-p", f"RuntimeMaxSec={max_s}",
            "sudo", "-n", "-u", "ubuntu", "nice", "-n", "19", "ionice", "-c3"]


def reset_own(name: str, run=subprocess.run) -> Optional[tuple]:
    """#188 R3: called only after this stage's outcome is durably recorded.  It clears systemd's failed state of THIS
    stage's own scope (its exact name), so one failure is not carried into every later service check; the failure
    stays in the decisions record and the journal.  Returns (the scope's Result, whether reset-failed exited 0) when
    a reset was attempted (#188r1 note: attempted vs confirmed), else None (success, no such unit, or an unreadable
    state: nothing is reset)."""
    try:
        res = run(["systemctl", "show", "-p", "Result", "--value", name + ".scope"], capture_output=True, text=True,
                  timeout=30).stdout.strip()
        if not res or res == "success":
            return None
        rc = run(["sudo", "-n", "systemctl", "reset-failed", name + ".scope"], capture_output=True,
                 timeout=30).returncode
        return res, rc == 0
    except Exception:  # noqa: BLE001
        return None


def reset_rec(was: tuple) -> tuple:
    """The scope_reset record's outcome and Result for reset_own()'s answer."""
    return ("reset_failed" if was[1] else "reset_attempt_failed"), was[0]


def scope_kill(name: str) -> bool:
    """SIGKILL to every process of the named scope; True when systemctl accepted it (a timeout or error is False)."""
    try:
        return subprocess.run(["sudo", "-n", "systemctl", "kill", "--signal=KILL", name + ".scope"],
                              capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def scope_alive(name: str) -> bool:
    """True while the named scope still has a process (an unreadable member list counts as alive)."""
    try:
        return bool((CG / f"{name}.scope" / "cgroup.procs").read_text().strip())
    except FileNotFoundError:
        return False
    except OSError:
        return True


def scope_reset(name: str) -> None:
    try:
        subprocess.run(["sudo", "-n", "systemctl", "reset-failed", name + ".scope"], capture_output=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        pass


def stop(name: str, p, kill, alive, confirm_s: float = 60.0, reset=scope_reset) -> bool:
    """Kill the stage's scope and its launcher; True only when the scope is confirmed empty (QMS #134 Q134-4).
    confirm_s bounds the retries; each round can add up to ~45 s of blocking calls (kill 30 s, wait 10 s, poll 5 s), so
    the total is not a strict deadline."""
    end = time.monotonic() + confirm_s
    while True:
        kill(name)
        try:
            p.kill()
            p.wait(timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            pass
        t = time.monotonic() + 5
        while time.monotonic() < t:
            if not alive(name):
                reset(name)                                   # a killed scope stays listed as failed otherwise
                return True
            time.sleep(0.1)
        if time.monotonic() > end:
            return False


def run_watched(cmd: list, name: str, max_s: int, mem: "Memory", on_stop, kill=scope_kill, alive=scope_alive,
                poll_s: float = 2.0, confirm_s: float = 60.0) -> tuple:
    """(exit code or None, stderr tail, stop reason or None, scope confirmed empty).  Pressure is checked immediately
    before the launch (nothing starts under pressure) and every poll_s during the stage (QMS #134 Q134-3); on a reason
    on_stop(reason) persists the fallback FIRST, then the scope is killed and confirmed empty (Q134-4).  Any monitor
    failure is a reason to stop.  RuntimeMaxSec ends a stage first; max_s + 300 s is a backstop."""
    why = mem.check()
    if why:
        WS[name] = {"metric": WS_METRIC, "scope": name + ".scope", "launched": False,
                    "reason": "refused before the launch: " + why[:160]}
        try:
            on_stop(why)
        except Exception:  # noqa: BLE001 - nothing was started; the caller defers and blocks further work
            return None, "", why + " (fallback not persisted)", False
        return None, "", why, True
    errf = tempfile.TemporaryFile()                  # a file, not a pipe: a chatty stage can never block on it
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=errf)
    ws_launch(name, cmd, poll_s)
    end = time.monotonic() + max_s + 300
    confirmed = True
    PEAKS[name] = None                                # #179r1 F3a: no reading yet
    while p.poll() is None:
        v = read_int(CG / f"{name}.scope" / "memory.peak")   # absent before the scope starts or after it ends
        if v is not None:
            PEAKS[name] = v if PEAKS[name] is None else max(PEAKS[name], v)
        ws_sample(name)
        why = mem.check() or ("backstop timeout" if time.monotonic() > end else None)
        if why:
            persisted = True
            try:
                on_stop(why)                                  # the fallback first ...
            except Exception:  # noqa: BLE001
                persisted = False
            finally:
                confirmed = stop(name, p, kill, alive, confirm_s)   # ... and the cleanup always
            if not persisted:
                why, confirmed = why + " (fallback not persisted)", False   # blocks further work (exit 4)
            break
        time.sleep(poll_s)
    ws_sample(name, terminal=True)                   # the counters after the end, while the scope still exists
    errf.seek(0)
    err = errf.read()[-500:].decode("utf-8", "replace")
    errf.close()
    return (None if why else p.returncode), err, why, confirmed


def psi_fields(p: Path, kind: str = "some") -> dict:
    """The `kind` line of a PSI file as numbers (avg10 in %, total in us); a missing or invalid file raises."""
    try:
        ln = next(x for x in p.read_text().splitlines() if x.startswith(kind + " "))
        d = {k: float(v) for k, v in (x.split("=") for x in ln.split()[1:])}
    except (OSError, StopIteration, ValueError) as e:
        raise TelemetryError(f"{p.parent.name}/{p.name} unreadable ({type(e).__name__})")
    if not (math.isfinite(d.get("avg10", math.nan)) and 0.0 <= d["avg10"] <= 100.0
            and math.isfinite(d.get("total", math.nan)) and d["total"] >= 0):
        raise TelemetryError(f"{p.parent.name}/{p.name} out of range")
    return d


def dev_ticks(p: Path) -> int:
    """io_ticks (ms the device was busy) of a block device's stat file."""
    try:
        return int(p.read_text().split()[9])
    except (OSError, ValueError, IndexError) as e:
        raise TelemetryError(f"{p} unreadable ({type(e).__name__})")


def newest_part_age(raw: Path) -> float:
    """Seconds since the newest open chunk of the newest session of a raw namespace was written (inf when none)."""
    try:
        sd = sorted(p for p in raw.glob("session_*") if p.is_dir())[-1]
        return max(0.0, time.time() - max(p.stat().st_mtime for p in sd.glob("*.part")))
    except (IndexError, ValueError):
        return math.inf
    except OSError as e:
        raise TelemetryError(f"{raw} unreadable ({type(e).__name__})")


def read_int(p: Path) -> Optional[int]:
    try:
        return int(p.read_text().strip())
    except (OSError, ValueError):
        return None


class StageWatch:
    """The trial's guards and metrics (QMS #144 R2, R4), polled with the memory checks every 2 s of a G10 stage:
    each recorder's io stall (its io.pressure "some" total) and the root device's busy fraction (io_ticks) over
    GUARD_WINDOW_S, each recorder's memory PSI and liveness (its newest open chunk's age, every GUARD_WINDOW_S), and
    the stage scope's memory and swap peaks.  enforce=True (the swap phase): a bound exceeded, or a reading missing,
    stops the stage (fail closed).  enforce=False (the baseline phase): measured only; the memory checks act as in
    every stage.  A recorder's io total that goes backwards (its cgroup was recreated by a restart) starts its window
    again."""

    def __init__(self, mem, scope: str, enforce: bool, cg: Path = CG, dev_stat: Path = DEV_STAT, raws: dict = RAWS,
                 clock=time.monotonic) -> None:
        self.mem, self.scope, self.enforce = mem, scope, enforce
        self.cg, self.dev_stat, self.raws, self.clock = cg, dev_stat, raws, clock
        self.hist, self.first, self.last_live = [], None, None
        self.m = {"enforced": enforce, "polls": 0, "io_stall_us": {k: 0 for k in RECORDER_UNITS},
                  "io_stall_max_window_us": {k: 0 for k in RECORDER_UNITS}, "dev_util_max": 0.0,
                  "mem_psi_max": {k: 0.0 for k in RECORDER_UNITS}, "live_age_max_s": {k: 0.0 for k in RECORDER_UNITS},
                  "scope_mem_peak_b": 0, "scope_swap_peak_b": 0, "breaches": []}

    def check(self) -> Optional[str]:
        why = self.mem.check()
        try:
            breach = self.sample()
        except TelemetryError as e:
            breach = f"trial telemetry unavailable: {e}"
        if breach and len(self.m["breaches"]) < 20:
            self.m["breaches"].append(breach[:200])
        return why or (breach if self.enforce else None)

    def sample(self) -> Optional[str]:
        t = self.clock()
        io = {k: psi_fields(self.cg / u / "io.pressure")["total"] for k, u in RECORDER_UNITS.items()}
        psi = {k: psi_fields(self.cg / u / "memory.pressure")["avg10"] for k, u in RECORDER_UNITS.items()}
        ticks = dev_ticks(self.dev_stat)
        self.m["polls"] += 1
        sc = self.cg / f"{self.scope}.scope"
        for f, k in (("memory.peak", "scope_mem_peak_b"), ("memory.swap.peak", "scope_swap_peak_b")):
            v = read_int(sc / f)                                      # absent before the scope starts or after it ends
            if v is not None:
                self.m[k] = max(self.m[k], v)
        if self.first is None:
            self.first = dict(io)
        for k in io:
            if self.hist and io[k] < self.hist[-1][1][k]:              # recreated cgroup: its window starts again
                self.hist = [(a, {**b, k: io[k]}, c) for a, b, c in self.hist]
                self.first[k] = io[k] - self.m["io_stall_us"][k]
        self.m["io_stall_us"] = {k: io[k] - self.first[k] for k in io}
        self.hist = [h for h in self.hist if h[0] >= t - GUARD_WINDOW_S] + [(t, io, ticks)]
        reasons = []
        t0, io0, ticks0 = self.hist[0]
        span = t - t0
        if span >= GUARD_WINDOW_S / 2:
            for k in io:
                d = io[k] - io0[k]
                self.m["io_stall_max_window_us"][k] = max(self.m["io_stall_max_window_us"][k], d)
                if d > IO_STALL_MAX_US * span / GUARD_WINDOW_S:
                    reasons.append(f"{k} recorder io stall {d / 1000:.0f} ms in {span:.0f} s")
            util = (ticks - ticks0) / 1000.0 / span
            self.m["dev_util_max"] = max(self.m["dev_util_max"], round(util, 3))
            if util > DEV_UTIL_MAX:
                reasons.append(f"root device busy {util:.0%} over {span:.0f} s")
        for k, v in psi.items():
            self.m["mem_psi_max"][k] = max(self.m["mem_psi_max"][k], v)
            if v >= PSI_LIMIT:
                reasons.append(f"{k} recorder memory PSI some avg10 {v} %")
        if self.last_live is None or t - self.last_live >= GUARD_WINDOW_S:
            self.last_live = t
            for k, raw in self.raws.items():
                age = newest_part_age(raw)
                self.m["live_age_max_s"][k] = max(self.m["live_age_max_s"][k], round(age, 1))
                if age > LIVE_MAX_AGE_S:
                    reasons.append(f"{k} recorder liveness: newest open chunk {age:.0f} s old")
        return "; ".join(reasons) or None


def trial_state(out_dir: Path) -> Optional[dict]:
    """The trial phase in force, or None (QMS #144 R4): OUT_DIR/G10_SWAP_TRIAL = {"phase": "baseline" | "trial",
    "units": n}, written by hand; it ends when OUT_DIR/G10_SWAP_TRIAL_FAILED exists or n stages of the phase are
    logged in OUT_DIR/g10_swap_trial.jsonl.  A malformed flag is no trial (the normal caps)."""
    f = out_dir / TRIAL_FLAG
    if not f.exists() or (out_dir / TRIAL_FAILED).exists():
        return None
    try:
        cfg = json.loads(f.read_text())
        phase, n = cfg["phase"], int(cfg["units"])
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if phase not in ("baseline", "trial") or n < 1:
        return None
    done = 0
    try:
        for ln in open(out_dir / TRIAL_LOG, encoding="utf-8"):
            try:
                done += json.loads(ln).get("phase") == phase
            except ValueError:
                continue
    except OSError:
        pass
    return {"phase": phase, "units": n, "done": done} if done < n else None


def safe_is_file(p: Path) -> bool:
    try:
        return p.is_file()
    except OSError:
        return False


def discard(p: Path) -> None:
    """Remove a run's own temporary file; a failure leaves it unused and never changes an outcome (#146r1)."""
    try:
        p.unlink(missing_ok=True)
    except OSError:
        pass


def iso(t: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def hours_between(a: float, b: float) -> list:
    return [time.strftime("%Y%m%d%H", time.gmtime(h * 3600)) for h in range(int(a // 3600), int(b // 3600) + 1)]


def capture_sessions(raws: Optional[dict] = None) -> dict:
    """The newest session of each recorder's raw namespace: the live capture a stage runs beside (#146 R2)."""
    out = {}
    for k, raw in (RAWS if raws is None else raws).items():
        try:
            out[k] = sorted(p.name for p in raw.glob("session_*") if p.is_dir())[-1]
        except (IndexError, OSError):
            out[k] = None
    return out


def trial_log(out_dir: Path, rec: dict) -> dict:
    """One line per trial or baseline stage in OUT_DIR/g10_swap_trial.jsonl (fsync); returns a short summary."""
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / TRIAL_LOG, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **rec}, default=str) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    m = rec.get("metrics") or {}
    return {"phase": rec.get("phase"), "cap_mib": rec.get("cap_mib"), "swap_mib": rec.get("swap_mib"),
            "stop_reason": rec.get("stop_reason"), "scope_swap_peak_mib": (m.get("scope_swap_peak_b") or 0) >> 20,
            "breaches": len(m.get("breaches") or [])}


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def hours_around(hour: str) -> list:
    t0 = calendar.timegm(time.strptime(hour, "%Y%m%d%H"))
    return [time.strftime("%Y%m%d%H", time.gmtime(t0 + d * 3600)) for d in (-1, 0, 1)]


def write_once(p: Path, res: dict) -> None:
    g = (res.get("g10") or {}).get("status") or ("G10 not configured" if not (res.get("g10") or {}).get("enabled")
                                                  and not (res.get("g10") or {}).get("off_reason") else None)
    for w in res.get("windows") or []:
        w.setdefault("g10", g)                                        # every window carries the unit's G10 status
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    tmp.write_text(json.dumps(res, indent=1, default=str))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()


def off(flag: Path, why: str, hour: str) -> None:
    """Fallback C (QMS #133 R2): G10 is switched off until the file is removed by hand after a review."""
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text(json.dumps({"at": time.time(), "hour": hour, "reason": why}))


def free_bytes(p: Path) -> int:
    return shutil.disk_usage(str(p)).free


def note(out_dir: Path, rec: dict) -> bool:
    """One decision record appended to OUT_DIR/decisions.jsonl (QMS #137 P3, R5), rotated once at LOG_MAX_B (the
    previous decisions.1.jsonl is replaced, so at most two files); True when it was written and fsynced.  A failure
    to log never changes a decision, except a stage launch's own record: without it the stage is not launched
    (#185 R4: no launch outside the inventory)."""
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        p = out_dir / "decisions.jsonl"
        if p.exists() and p.stat().st_size > LOG_MAX_B:
            os.replace(p, out_dir / "decisions.1.jsonl")
        line = json.dumps({"utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **rec}, default=str)
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        return True
    except Exception:  # noqa: BLE001
        return False


def fingerprint(sd: Path, names: list) -> dict:
    """Size and mtime (ns) of each source file of the view -- the symlink targets -- or None when it is gone (QMS #137
    R3: symlinks do not make a view immutable, so the sources are compared again before the evidence is used)."""
    out = {}
    for n in names:
        try:
            st = os.stat(sd / n)
            out[n] = [st.st_size, st.st_mtime_ns]
        except OSError:
            out[n] = None
    return out


def unit(sd: Path, hour: str, out_dir: Path, package: str, segments_py: str, registry: Optional[str],
         now: Optional[float] = None, clock: Optional[callable] = None, g10_py: Optional[str] = None,
         mem: Optional[Memory] = None, launcher=scope_cmd, runner=run_watched, alive=scope_alive,
         sleep=time.sleep, watch=None) -> str:
    """launcher(name, cap_mib, max_s) gives the capped scope put before each stage (systemd in production), so a
    killed or failed stage still leaves this unit able to record it; runner watches a stage for memory pressure;
    alive(name) tells whether a stage's scope still has a process; sleep paces the post-G10 wait (QMS #137); watch(mem,
    name, enforce) gives the trial's stage monitor (StageWatch in production; QMS #144 R2-R4)."""
    now = time.time() if now is None else now
    mem = Memory() if mem is None else mem
    clock = time.time if clock is None else clock
    sid = sd.name[len("session_"):]
    dest = out_dir / sd.name / f"segments_{sid}_{hour}.json"
    if dest.exists():
        return "exists"
    tag = f"{sid.split('_')[-1]}-{hour}-{uuid.uuid4().hex[:12]}"      # unique per launch (a killed scope may linger)
    t_unit = time.monotonic()

    st = {"held": False, "archived": False, "admission": None, "waited_s": 0}

    def dec(stage: str, outcome: str, **kw) -> bool:                  # QMS #137 P3, R5: one record per decision,
        rec = {"session": sid, "hour": hour, "attempt": tag, "stage": stage, "outcome": outcome, "reason": None,
               "admission": st["admission"], "fallback": None, "waited_s": st["waited_s"], "wall_s": None,
               "g10_evidence_held": st["held"],                       # always the same fields (#138)
               "g10_discarded": outcome in TERMINAL and st["held"] and not st["archived"],
               "unit_wall_s": round(time.monotonic() - t_unit, 1)}
        rec.update(kw)
        return note(out_dir, rec)
    hb, h, ha = hours_around(hour)
    h0 = calendar.timegm(time.strptime(hour, "%Y%m%d%H"))
    if now < h0 + 2 * 3600 + 120:
        dec("ready", "not_ready", reason="hour H+1 is not over")
        return "not_ready"
    names = sorted(os.listdir(sd))
    by_hour = {x: [] for x in (hb, h, ha)}
    for n in names:
        m = FILE_RE.match(n)
        if m and m.group("hour") in by_hour:
            if m.group("rest").endswith("jsonl.part"):
                dec("ready", "not_ready", reason=f"open part {n}")
                return "not_ready"
            by_hour[m.group("hour")].append(n)
    res = {"tool": "segments_unit.py", "tool_sha256": sha256_file(Path(__file__)), "session": sid, "hour": hour,
           "view_hours": [hb, h, ha], "args": {"package": package, "segments_py": segments_py, "registry": registry,
                                                "limits": {"segments_mib": SEG_CAP_MIB, "g10_mib": G10_CAP_MIB,
                                                           "cpu": "50 %", "nice": 19, "io": "idle",
                                                           "host_reserve_mib": HOST_RESERVE_MIB, "psi_limit": PSI_LIMIT},
                                                "run_max_s": RUN_MAX_S, "g10_max_s": G10_MAX_S},
           "made_at": now, "windows": []}
    try:
        start = int(sid.split("_")[0])
    except ValueError:
        start = None
    stopped = None
    try:
        stopped = json.loads((sd / "session_manifest.json").read_text()).get("stopped_wall")
    except (OSError, ValueError):
        pass
    missing = []
    if not by_hour[hb] and start is not None and start < h0:
        missing.append(hb)                                    # the session ran in H-1 but its chunks are not here
    if not by_hour[ha] and (stopped is None or stopped > h0 + 3600):
        missing.append(ha)
    windows = [h0 + k * 900 for k in range(4)]
    res["inputs"] = []
    for x in (hb, h, ha):
        for n in by_hour[x]:
            if n.endswith(".manifest.json"):
                try:
                    man = json.load(open(sd / n))
                    res["inputs"].append({"file": man.get("gz"), "gz_sha256": man.get("gz_sha256")})
                except (OSError, ValueError):
                    res["inputs"].append({"file": n, "gz_sha256": None})
    if registry:
        try:
            res["registry"] = {"file": Path(registry).name, "sha256": sha256_file(Path(registry))}
        except OSError:
            res["registry"] = "missing"
    if missing:
        res["status"] = "unvalidated"
        res["windows"] = [{"window_ts": w, "status": "unvalidated", "reason": f"context hour missing {missing}"}
                          for w in windows]
        write_once(dest, res)
        dec("context", "unvalidated", reason=f"context hour missing {missing}")
        return res["status"]
    g10_off = out_dir / "G10_OFF"
    use_g10 = bool(g10_py) and not g10_off.exists()
    res["g10"] = {"enabled": use_g10, "off_reason": (g10_off.read_text()[:300] if g10_off.exists() else None)}
    old = now - (h0 + 3600) > OLD_HOUR_S
    last_chance = now - (h0 + 3600) > LAST_CHANCE_S
    cutoff = "maintenance window, or the enforced end would pass 00:00 UTC"
    if not launch_allowed(clock(), RUN_MAX_S + (G10_MAX_S if use_g10 else 0)):
        dec("launch", "deferred", reason=cutoff, need_s=RUN_MAX_S + (G10_MAX_S if use_g10 else 0))
        return "deferred"
    free = free_bytes(sd)
    if free < DISK_MIN_B:                                             # #137 R1: disk before every stage
        dec("disk", "deferred", free_b=free)
        return "deferred"

    def stopped(why: str) -> None:                                    # the fallback, persisted first
        off(g10_off, why, hour)

    def trial_stop(why: str) -> None:                                 # the swap trial's fallback, persisted first
        off(out_dir / TRIAL_FAILED, why, hour)

    def halt(stage: str, why: str, **kw) -> str:                      # persist the fallback, then defer
        try:
            stopped(why)
        except Exception:  # noqa: BLE001
            dec(stage, "deferred_scope_alive", reason=why, fallback="not persisted", **kw)
            return "deferred_scope_alive"                             # cannot persist the fallback: stop all work
        dec(stage, "deferred", reason=why, fallback="G10_OFF written", **kw)
        return "deferred"
    trial = trial_state(out_dir) if use_g10 else None                 # QMS #144 R2-R4: a baseline or swap phase
    swap_trial = bool(trial) and trial["phase"] == "trial"
    g10_cap = G10_TRIAL_RAM_MIB if swap_trial else G10_CAP_MIB
    try:
        if use_g10:
            adm = mem.need(max(g10_cap, SEG_CAP_MIB))
            if swap_trial:                                            # one swap stage at a time (the heavy lock)
                sf = adm["swap_free_mib"] = mem.swap_free()
                if sf < G10_TRIAL_SWAP_MIB + SWAP_MARGIN_MIB:          # not enough free swap: the normal caps
                    swap_trial, g10_cap, trial = False, G10_CAP_MIB, None
                    adm = mem.need(max(g10_cap, SEG_CAP_MIB))
                    adm["trial_skipped"] = f"free swap {sf} MiB < {G10_TRIAL_SWAP_MIB + SWAP_MARGIN_MIB} MiB"
            res["g10"]["admission"] = st["admission"] = adm
            if trial:
                res["g10"]["trial"] = {"phase": trial["phase"], "cap_mib": g10_cap,
                                       "swap_mib": G10_TRIAL_SWAP_MIB if swap_trial else 0}
            if adm["available_mib"] < adm["need_mib"]:
                if not old:
                    dec("admission_g10", "deferred", admission=adm)
                    return "deferred"                                 # retried later (QMS #133 R1)
                use_g10 = False
                res["g10"]["status"] = "G10 deferred: memory"
                dec("admission_g10", "g10_skipped_old_hour", admission=adm)
        why = mem.pressure()
    except TelemetryError as e:                                       # fail closed (QMS #134 Q134-2)
        why = f"telemetry unavailable: {e}"
    if why:                                                           # already under pressure: nothing starts
        return halt("pressure", why)
    out_dir.mkdir(parents=True, exist_ok=True)
    seg_s = None
    with tempfile.TemporaryDirectory(prefix="segview_", dir=str(out_dir), ignore_cleanup_errors=True) as tmp:
        view = Path(tmp) / sd.name
        view.mkdir()
        for x in (hb, h, ha):
            for n in by_hour[x]:
                os.symlink(sd / n, view / n)
        sources = [n for x in (hb, h, ha) for n in by_hour[x]]
        if (sd / "session_manifest.json").exists():
            os.symlink(sd / "session_manifest.json", view / "session_manifest.json")
            sources.append("session_manifest.json")
        fp = fingerprint(sd, sources)                                 # #137 R3: compared before the evidence is used
        evidence = Path(tmp) / "g10.json"                        # this run's own file: never stale evidence
        if use_g10:
            name = f"rv4-g10-{tag}"
            t0, w0 = time.monotonic(), clock()
            live0 = capture_sessions() if trial else None
            sw = (watch or StageWatch)(mem, name, swap_trial) if trial else mem
            pre = (launcher(name, g10_cap, G10_MAX_S, G10_TRIAL_SWAP_MIB) if swap_trial
                   else launcher(name, g10_cap, G10_MAX_S))
            if not dec("g10_launch", "launching", scope=name + ".scope", cap_mib=g10_cap):
                return "deferred"                                     # #185 R4: no launch outside the inventory
            rc, err, why, gone = runner(pre + [sys.executable, "-I", g10_py, package, str(view), str(evidence)],
                                        name, G10_MAX_S, sw, trial_stop if swap_trial else stopped)
            g10_s, w1 = round(time.monotonic() - t0, 1), clock()

            def latch(reason: str) -> bool:                           # #146 R1: no swap stage after this
                try:
                    if not (out_dir / TRIAL_FAILED).exists():         # the first reason is kept
                        trial_stop(reason)
                    return True
                except Exception:  # noqa: BLE001
                    return False
            have = safe_is_file(evidence)
            failed_trial = swap_trial and not why and not (rc == 0 and have)
            latched = True
            if failed_trial:                                          # latched BEFORE any cleanup or logging (#146r1)
                latched = latch(f"G10 failed under the swap trial (exit {rc})")
                discard(evidence)                                     # cleanup never changes the outcome
            tkw = {}
            if trial:                                                 # R3: bound to the unit and its configuration
                try:
                    tkw["trial"] = trial_log(out_dir, {
                        "phase": trial["phase"], "session": sid, "hour": hour, "attempt": tag,
                        "tool_sha256": res["tool_sha256"], "cap_mib": g10_cap,
                        "swap_mib": G10_TRIAL_SWAP_MIB if swap_trial else 0, "rc": rc, "stop_reason": why,
                        "wall_s": g10_s, "metrics": getattr(sw, "m", None),
                        # #146 R2: the live capture this stage ran beside (not the historical input hour)
                        "stage_start_utc": iso(w0), "stage_end_utc": iso(w1), "capture_hours": hours_between(w0, w1),
                        "capture_sessions": {"start": live0, "end": capture_sessions()}})
                except Exception as e:  # noqa: BLE001 - unavailable trial evidence: no further swap stage
                    tkw["trial"] = {"log_error": f"{type(e).__name__}: {str(e)[:120]}"}
                    if swap_trial:
                        latched = latch(f"trial evidence not logged ({type(e).__name__})") and latched
            if why:
                ok = gone and latched
                dec("g10", "deferred" if ok else "deferred_scope_alive", reason=why, wall_s=g10_s,
                    peak_mib=peak_mib(name), cap_mib=g10_cap, ws=ws_rec(name), **tkw)
                return "deferred" if ok else "deferred_scope_alive"
            if not latched:                                           # the trial could not be switched off
                dec("g10", "deferred_scope_alive", reason="the swap trial's failure was not persisted", wall_s=g10_s,
                    ws=ws_rec(name), **tkw)
                return "deferred_scope_alive"
            if failed_trial:                                          # R3: retried later with the normal caps
                t_gone = time.monotonic() + SCOPE_GONE_S
                while alive(name):
                    if time.monotonic() > t_gone:
                        dec("g10_scope", "deferred_scope_alive", reason="the failed trial stage's scope still has a "
                            "process", ws=ws_rec(name), **tkw)
                        return "deferred_scope_alive"
                    sleep(0.5)
                dec("g10", "deferred", reason=f"swap trial: G10 exit {rc}; the trial is off, retried with the normal "
                    "caps", wall_s=g10_s, ws=ws_rec(name), **tkw)
                return "deferred"
            if rc == 0 and have:
                res["g10"]["status"] = "evidence produced"                 # "used" only with a result (#138 Q138-3)
                st["held"] = True
            else:
                res["g10"].update(status=f"G10 run failed: {rc}", error=err[-300:])
                discard(evidence)                                     # not held, so never passed on
            dec("g10", "evidence" if st["held"] else f"failed {rc}", wall_s=g10_s, peak_mib=peak_mib(name),
                cap_mib=g10_cap, ws=ws_rec(name), **tkw)
            t_gone = time.monotonic() + SCOPE_GONE_S                  # #137 R1: the stage's scope must be empty
            while alive(name):
                if time.monotonic() > t_gone:
                    dec("g10_scope", "deferred_scope_alive",
                        reason="the finished G10 stage's scope still has a process", ws=ws_rec(name))
                    return "deferred_scope_alive"
                sleep(0.5)
            # #185r2 R1: the launch's completion, durably, only now that its scope is confirmed empty; without it
            # the attempt stays unresolved (the soak's inventory fails it), and segments does not run on it
            if not dec("g10_done", "scope_empty", wall_s=g10_s, ws=ws_rec(name)):
                return "deferred"
            if (was := reset_own(name)) is not None:                  # #188 R3: after the durable completion only
                dec("scope_reset", reset_rec(was)[0], scope=name + ".scope", result=reset_rec(was)[1])
        elif g10_py and "status" not in res["g10"]:
            res["g10"]["status"] = "G10 off (fallback C)" if g10_off.exists() else "G10 not run"
        kept = st["held"]
        polls = 0
        while True:                                                   # #137 P2a: a bounded wait keeps the evidence
            try:
                adm = mem.need(SEG_CAP_MIB)
            except TelemetryError as e:
                return halt("admission_segments", f"telemetry unavailable: {e}")
            res["admission"] = st["admission"] = adm
            if adm["available_mib"] >= adm["need_mib"]:               # every hour, also without G10 (Q134-1)
                if polls:
                    dec("admission_segments", "admitted_after_wait")
                break
            if not kept or polls * WAIT_POLL_S >= WAIT_MAX_S:          # nothing to keep, or the wait is over
                if not last_chance:
                    dec("admission_segments", "deferred")
                    return "deferred"
                if kept:                                              # produced, never passed on (#138 Q138-3)
                    res["g10"]["status"] = "evidence produced, not used (segments not admitted)"
                res["status"] = "unvalidated"
                res["windows"] = [{"window_ts": w, "status": "unvalidated",
                                   "reason": "memory not admitted before the chunks age out"} for w in windows]
                write_once(dest, res)
                dec("admission_segments", "unvalidated", reason="memory not admitted before the chunks age out")
                return res["status"]
            if not polls:
                dec("admission_segments", "waiting", wait_max_s=WAIT_MAX_S)
            sleep(WAIT_POLL_S)                                        # no stage runs while waiting
            polls += 1
            st["waited_s"] = polls * WAIT_POLL_S
            why = mem.check()
            if why:                                                   # unsafe telemetry or pressure: stop waiting
                return halt("wait", why)
            if not launch_allowed(clock(), RUN_MAX_S):
                dec("wait", "deferred", reason=cutoff)
                return "deferred"
        now_fp = fingerprint(sd, sources)
        listed = sorted(n for n in os.listdir(sd) if FILE_RE.match(n) and FILE_RE.match(n).group("hour") in by_hour)
        added = sorted(set(listed) - set(sources))
        if now_fp != fp or added:                                     # #137 R3: the view's sources changed
            dec("inputs", "deferred", reason="the view's source files changed",
                changed=([n for n in sources if now_fp.get(n) != fp.get(n)] + added)[:10])
            return "deferred"
        free = free_bytes(sd)
        if free < DISK_MIN_B:
            dec("disk", "deferred", free_b=free)
            return "deferred"
        if not launch_allowed(clock(), RUN_MAX_S):          # immediately before this launch (#130r1 N1)
            dec("launch_segments", "deferred", reason=cutoff)
            return "deferred"
        out_prefix = Path(tmp) / "out"
        name = f"rv4-seg-{tag}"
        cmd = launcher(name, SEG_CAP_MIB, RUN_MAX_S) + [sys.executable, "-I", segments_py, package, str(view),
                                                         registry or "", str(out_prefix)]
        if kept:
            cmd += ["--g10-evidence", str(evidence)]
        if not dec("segments_launch", "launching", scope=name + ".scope", cap_mib=SEG_CAP_MIB):
            return "deferred"                                         # #185 R4: no launch outside the inventory
        t0 = time.monotonic()
        rc, err, why, gone = runner(cmd, name, RUN_MAX_S, mem, stopped)   # pressure rechecked just before launch
        seg_s = round(time.monotonic() - t0, 1)
        if why:
            dec("segments", "deferred" if gone else "deferred_scope_alive", reason=why, wall_s=seg_s,
                peak_mib=peak_mib(name), cap_mib=SEG_CAP_MIB, ws=ws_rec(name))
            return "deferred" if gone else "deferred_scope_alive"
        t_gone = time.monotonic() + SCOPE_GONE_S                      # #138 Q138-1: this stage's scope is empty too
        while alive(name):
            if time.monotonic() > t_gone:
                dec("segments_scope", "deferred_scope_alive", reason="the finished segments stage's scope still has a "
                    "process", wall_s=seg_s, ws=ws_rec(name))
                return "deferred_scope_alive"
            sleep(0.5)
        seg = None
        try:
            seg = json.loads(Path(str(out_prefix) + ".json").read_text())
        except (OSError, ValueError):
            pass
        res["segments_exit"] = rc
        if rc != 0 or not isinstance(seg, dict):
            if kept:
                res["g10"]["status"] = "evidence passed; segments run failed"
            res["status"] = "unvalidated"
            res["segments_error"] = err
            res["windows"] = [{"window_ts": w, "status": "unvalidated", "reason": "run failed",
                               "g10": res["g10"].get("status")} for w in windows]
            write_once(dest, res)
            if dec("result", "unvalidated", reason="run failed", segments_exit=rc, wall_s=seg_s,
                   peak_mib=peak_mib(name), cap_mib=SEG_CAP_MIB, ws=ws_rec(name)) \
                    and (was := reset_own(name)) is not None:         # #188 R3: after the durable result only
                dec("scope_reset", reset_rec(was)[0], scope=name + ".scope", result=reset_rec(was)[1])
            return res["status"]
        if kept:                                                     # archived only with a completed result
            target = out_dir / sd.name / f"segments_{sid}_{hour}.g10.json"
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(evidence, target)
            res["g10"]["evidence_file"] = {"file": target.name, "sha256": sha256_file(target)}
            res["g10"]["status"] = "evidence used"
            st["archived"] = True
        res["segments"] = {k: seg.get(k) for k in ("tool", "contracts", "status", "failures", "inputs", "inventory",
                                                   "view", "clock", "counts", "outputs")}
        seg_ok = seg.get("status") == "OK"
        got = {w.get("window_ts"): w for w in seg.get("windows") or []}
        for w in windows:
            x = got.get(w)
            if not seg_ok:
                res["windows"].append({"window_ts": w, "status": "unvalidated", "reason": "inventory incomplete"})
            elif x is None:
                res["windows"].append({"window_ts": w, "status": "unvalidated", "reason": "not reported by segments"})
            elif not x.get("inside_view"):
                res["windows"].append({"window_ts": w, "status": "unvalidated", "reason": "not inside the view"})
            else:
                res["windows"].append({"window_ts": w, "status": "validated", **x, "g10": res["g10"].get("status")})
        sf = (seg.get("outputs") or {}).get("segments_file")
        if sf and (Path(tmp) / sf).exists():
            (out_dir / sd.name).mkdir(parents=True, exist_ok=True)
            target = out_dir / sd.name / f"segments_{sid}_{hour}.segments.jsonl.gz"
            shutil.copyfile(Path(tmp) / sf, target)
            res["segments_file"] = {"file": target.name, "sha256": sha256_file(target)}
    res["status"] = "validated" if all(w["status"] == "validated" for w in res["windows"]) else "partly_unvalidated"
    write_once(dest, res)
    if dec("result", res["status"], wall_s=seg_s, g10=res["g10"].get("status"),
           peak_mib=peak_mib(name) if not skip_seg_peak(res) else None, cap_mib=SEG_CAP_MIB,
           ws=ws_rec(f"rv4-seg-{tag}", ran=not skip_seg_peak(res))) and not skip_seg_peak(res) \
            and (was := reset_own(f"rv4-seg-{tag}")) is not None:     # #188 R3: after the durable result only
        dec("scope_reset", reset_rec(was)[0], scope=f"rv4-seg-{tag}.scope", result=reset_rec(was)[1])
    return res["status"]


def skip_seg_peak(res: dict) -> bool:
    """True when no segments stage ran for this result (nothing to report as its peak)."""
    return res.get("segments_exit") is None


def want_fresh(p: Optional[Path]) -> bool:
    try:
        return p is not None and time.time() - p.stat().st_mtime < WANT_STALE_S
    except OSError:
        return False


def accounted(seal: Path, mark: Path) -> bool:
    """True when the mark says every session-hour of this seal has a result AND the seal's content is the content that
    was marked (sha256 of the seal now == the marked digest; QMS #138r3-1: size and mtime prove nothing)."""
    try:
        m = json.loads(mark.read_text())
        return isinstance(m, dict) and m.get("seal_sha256") == sha256_file(seal)
    except (OSError, ValueError):
        return False


def sweep(raw_ns_dir: Path, out_dir: Path, now: Optional[float] = None, seal_ns_dir: Optional[Path] = None,
          max_n: int = 48, deadline: Optional[float] = None, want: Optional[Path] = None, off: Optional[Path] = None,
          since: Optional[str] = None, max_days: int = SWEEP_DAYS_PER_RUN):
    """QMS #137 R4, #138 Q138-2, #138r1 (generator: one line per record, accounted day, warning or stop).  Every
    session-hour that ended more than LOOKBACK_S ago and has no result is written once as `unvalidated`, because
    segments_hourly.sh never tries it again.
    Durable discovery (#138r1-2, #138r2-1): every day seal of SEAL_NS_DIR from `since` on stays open until all of its
    session-hours have a result; then OUT_DIR/.swept/<day>.json (the seal's sha256) marks the day as accounted.  A
    marked seal is skipped only while its content still has that sha256 -- every call hashes it again (#138r3-1); a
    changed seal is open again.  Open seals are attempted in ROTATION: a call starts after the day it attempted last
    (OUT_DIR/.swept/.cursor) and wraps around, at most max_days attempts per call, failed or not; so an unreadable
    seal, which is reported and never marked, is retried on every pass but can never keep a later seal from its turn
    (every open seal is attempted within ceil(open / max_days) calls that no limit ends early).
    Then the session directories on the box are listed (hours not sealed yet).  Hours before `since` are skipped
    everywhere.
    Bounded (#138r1-1, #138r3 N2): halted() -- the deadline, a waiting restore, the off switch -- is checked before
    every seal is hashed for the accounted check, before every open seal is parsed, before every session directory
    is listed and before every record; the record limit and the disk reserve before every record.
    Memory and run time are capped by the scope segments_hourly.sh runs it in; it runs under the heavy lock."""
    now = time.time() if now is None else now
    why = "not validated within 20 h (backlog, repeated deferral, or before hourly validation started)"
    st = {"n": 0, "stop": None, "pending": 0}

    def halted() -> Optional[str]:
        if deadline is not None and time.time() > deadline:
            return "the batch deadline"
        if want_fresh(want):
            return "a restore is waiting"
        if off is not None and off.exists():
            return "the worker is switched off"
        return None

    def one(hour: str, sid: str):
        h0 = calendar.timegm(time.strptime(hour, "%Y%m%d%H"))
        dest = out_dir / f"session_{sid}" / f"segments_{sid}_{hour}.json"
        if dest.exists() or (since and hour[:8] < since):            # before `since`: out of scope everywhere
            return
        if h0 + 3600 > now - LOOKBACK_S:
            st["pending"] += 1                                        # not due yet: its day stays unaccounted
            return
        if st["n"] >= max_n:
            st["stop"] = f"{max_n} records written"
            return
        st["stop"] = halted()
        if st["stop"]:
            return
        free = free_bytes(out_dir if out_dir.exists() else Path(raw_ns_dir))
        if free < DISK_MIN_B:
            st["stop"] = f"free disk {free} below the reserve"
            return
        write_once(dest, {"tool": "segments_unit.py", "tool_sha256": sha256_file(Path(__file__)), "session": sid,
                          "hour": hour, "made_at": now, "status": "unvalidated",
                          "g10": {"enabled": None, "status": "no completed validation (aged out)"},
                          "windows": [{"window_ts": h0 + k * 900, "status": "unvalidated", "reason": why}
                                      for k in range(4)]})
        note(out_dir, {"session": sid, "hour": hour, "attempt": None, "stage": "sweep", "outcome": "unvalidated",
                       "reason": why, "admission": None, "fallback": None, "waited_s": 0, "wall_s": None,
                       "g10_evidence_held": False, "g10_discarded": False, "unit_wall_s": None})
        st["n"] += 1
        yield f"aged out session_{sid} {hour}"

    swept = out_dir / ".swept"
    seals = sorted(Path(seal_ns_dir).glob("*.json")) if seal_ns_dir is not None and Path(seal_ns_dir).is_dir() else []
    open_days = []
    for p in seals:
        day = p.name[:-len(".json")]
        if not re.fullmatch(r"\d{8}", day) or (since and day < since):
            continue
        st["stop"] = halted()                                        # before every hash (#138r3 N2)
        if st["stop"]:
            break
        if not accounted(p, swept / f"{day}.json"):
            open_days.append((day, p))
    try:
        cursor = (swept / ".cursor").read_text().strip()
    except OSError:
        cursor = ""
    order = [] if st["stop"] else (                                  # rotation (#138r2-1); nothing after a halt
        [x for x in open_days if x[0] > cursor] + [x for x in open_days if x[0] <= cursor])
    for k, (day, p) in enumerate(order):
        if k >= max_days:
            yield f"sweep paused: {max_days} unaccounted day seals per run (the next run resumes)"
            break
        st["stop"] = halted()
        if st["stop"]:
            break
        swept.mkdir(parents=True, exist_ok=True)
        tmp = swept / f".cursor.tmp{os.getpid()}"
        tmp.write_text(day)
        os.replace(tmp, swept / ".cursor")                           # the next call starts after this day
        try:
            raw_seal = p.read_bytes()                                # one read: the digest is of what is parsed
            sha = hashlib.sha256(raw_seal).hexdigest()
            doc = json.loads(raw_seal.decode("utf-8"))
            pairs = sorted({(str(c["hour"]), sid) for sid, x in (doc.get("sessions") or {}).items()
                            for c in (x.get("chunks") or []) if re.fullmatch(r"\d{10}", str(c.get("hour")))})
        except (OSError, ValueError, AttributeError, TypeError, KeyError) as e:
            yield f"seal {p.name} unreadable ({type(e).__name__}); never marked, retried by the next run"
            continue
        st["pending"] = 0
        for hour, sid in pairs:
            yield from one(hour, sid)
            if st["stop"]:
                break
        if st["stop"]:
            break
        if not st["pending"]:
            mark = swept / f"{day}.json"
            tmp = mark.with_name(f".{mark.name}.tmp{os.getpid()}")
            tmp.write_text(json.dumps({"day": day, "seal_sha256": sha, "session_hours": len(pairs), "at": time.time()}))
            os.replace(tmp, mark)
            yield f"day {day} accounted ({len(pairs)} session-hours)"
    if not st["stop"]:
        for sd in sorted(Path(raw_ns_dir).glob("session_*")):
            st["stop"] = halted()
            if st["stop"]:
                break
            if not sd.is_dir():
                continue
            sid = sd.name[len("session_"):]
            for hour in sorted({m.group("hour") for m in map(FILE_RE.match, os.listdir(sd)) if m}):
                yield from one(hour, sid)
                if st["stop"]:
                    break
            if st["stop"]:
                break
    if st["stop"]:
        yield f"sweep stopped: {st['stop']} (the next run resumes)"


if __name__ == "__main__":
    import argparse
    if len(sys.argv) > 1 and sys.argv[1] == "sweep":
        sp = argparse.ArgumentParser(prog="segments_unit.py sweep")
        sp.add_argument("raw_ns_dir")
        sp.add_argument("out_dir")
        sp.add_argument("--seals")
        sp.add_argument("--max", type=int, default=48)
        sp.add_argument("--deadline", type=float)
        sp.add_argument("--want")
        sp.add_argument("--off")
        sp.add_argument("--since")
        sp.add_argument("--max-days", type=int, default=SWEEP_DAYS_PER_RUN)
        b = sp.parse_args(sys.argv[2:])
        try:
            for line in sweep(Path(b.raw_ns_dir), Path(b.out_dir), seal_ns_dir=Path(b.seals) if b.seals else None,
                              max_n=b.max, deadline=b.deadline, want=Path(b.want) if b.want else None,
                              off=Path(b.off) if b.off else None, since=b.since, max_days=b.max_days):
                print(line, flush=True)                               # streamed (#138 Q138-2)
        except Exception as e:  # noqa: BLE001
            print(f"sweep: ERROR {type(e).__name__}: {e}", flush=True)
            sys.exit(1)
        sys.exit(0)
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_ns_dir")
    ap.add_argument("hour")
    ap.add_argument("out_dir")
    ap.add_argument("package")
    ap.add_argument("segments_py")
    ap.add_argument("--registry")
    ap.add_argument("--g10", help="g10_bound.py: run G10 on the same view first (QMS #133)")
    ap.add_argument("--session", required=True, help="session directory name: one session-hour per call (#138 Q138-1)")
    a = ap.parse_args()
    rc = 0
    try:
        sd = Path(a.raw_ns_dir) / a.session
        if not (re.fullmatch(r"session_[0-9A-Za-z_]+", a.session) and sd.is_dir()
                and any((FILE_RE.match(n) and FILE_RE.match(n).group("hour") == a.hour) for n in os.listdir(sd))):
            print(f"segments {a.session} {a.hour}: no chunks of this hour")
        else:
            st = unit(sd, a.hour, Path(a.out_dir), a.package, a.segments_py, a.registry, g10_py=a.g10)
            print(f"segments {sd.name} {a.hour}: {st}")
            rc = 4 if st == "deferred_scope_alive" else 3 if st in ("not_ready", "deferred") else 0
    except Exception as e:  # noqa: BLE001
        print(f"segments {a.hour}: ERROR {type(e).__name__}: {e}")
        rc = 1
    sys.exit(rc)
