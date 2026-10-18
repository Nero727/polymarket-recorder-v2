"""aux_mem_watch.py -- supervised clean restart of the aux recorder before its memory runs out, and a record of every
aux interruption, planned or not (QMS #144 R1; DESIGN_QUALITY_OPS.md A7).

The aux process (recorder_v4_aux: Polymarket backup stream `pmb` and Binance trades `spot` into raw namespace
`second`) grows its anonymous memory on a flattening curve that ends just above its 200 MiB cap: the kernel OOM-killed
it on 2026-10-18 14:33:34 UTC after 26.6 h.  Swap stays off for both recorders (QMS #144 Q1).  The leak diagnosis
remains its own task.

Every run (root, cron every 5 min at minutes 2, 7, ..., so never within 2 min of a quarter hour):
  - unplanned: when the unit's ActiveEnterTimestamp moved since the last run and no planned restart of ours explains
    it, one record kind `unplanned`, with the cause from the unit's journal since the last run (`oom-kill` when it says
    so) and the gap;
  - planned: when the unit is active and its anon memory >= RESTART_ANON_MIB, the free space on / is above the aux
    disk guard plus a margin (so this never fights rv4prod-watch's guard), and no planned restart happened in the last
    MIN_INTERVAL_S: an intent record `planned_start` is written first, then `systemctl restart` (clean SIGTERM shutdown;
    TimeoutStopSec 3 min), then capture is verified to have resumed (a new session directory whose pmb and spot chunks
    have a first envelope and keep growing, within VERIFY_S), and one record `planned` with the result;
  - the main recorder is never touched; its headroom below MAIN_WARN_MIB is printed as a warning.
Gap of an interruption: from the earliest of the old session's last envelope times over the pmb and spot streams to
the latest of the new session's first envelope times (wall time t of the envelopes; descriptive only, never used for
admission), with the 15-min windows and UTC hours it overlaps.  A planned restart also records when it was issued.
Every gap is a gap: nothing here makes namespace second complete for any window it overlaps (the research reader
refuses trades_tape_backup and binance_trades; coverage and the chain check report the capture as it is).
Records: /var/lib/rv4_auxwatch/interruptions.jsonl (root, fsync) and the same lines appended to
/home/ubuntu/rv4_quality/health/aux_interruptions.jsonl (readable).  State: /var/lib/rv4_auxwatch/state.json.
Usage: aux_mem_watch.py            Exit 0 = ok (also when nothing to do); 1 = error; 2 = a restart did not resume.
       aux_mem_watch.py --backfill OLD_SESSION NEW_SESSION CAUSE     one `unplanned` record (backfilled) for an
                                                                     interruption before the watch existed.
"""
from __future__ import annotations

import gzip
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

UNIT = "recorder_v4_aux.service"
CG = Path("/sys/fs/cgroup/system.slice")
RAW2 = Path("/srv/rv4prod/raw/second")
STATE_DIR = Path("/var/lib/rv4_auxwatch")
PUBLIC = Path("/home/ubuntu/rv4_quality/health/aux_interruptions.jsonl")
MIB = 1 << 20
RESTART_ANON_MIB = 170                     # cap 200 MiB; the steepest growth seen is ~18 MB/h (warm-up)
MIN_INTERVAL_S = 3600                      # never two planned restarts within an hour
AUX_GUARD_B, DISK_MARGIN_B = 6_000_000_000, 500_000_000   # rv4prod_watch's AUX_MIN_FREE_B plus a margin
MAIN_WARN_MIB = 100
VERIFY_S, VERIFY_POLL_S = 120, 10
STREAMS = ("pmb", "spot")
WINDOW_S = 900


def read_int(p: Path) -> Optional[int]:
    try:
        return int(p.read_text().strip())
    except (OSError, ValueError):
        return None


def anon_bytes(cg: Path) -> Optional[int]:
    try:
        for ln in (cg / "memory.stat").read_text().splitlines():
            k, _, v = ln.partition(" ")
            if k == "anon":
                return int(v)
    except (OSError, ValueError):
        return None
    return None


def show(run: Callable, unit: str = UNIT) -> dict:
    out = run(["systemctl", "show", unit, "--timestamp=unix", "-p", "ActiveState", "-p", "NRestarts",
               "-p", "ActiveEnterTimestamp", "-p", "InactiveEnterTimestamp"],
              capture_output=True, text=True, timeout=30)
    d = dict(ln.split("=", 1) for ln in out.stdout.splitlines() if "=" in ln)
    for k in ("ActiveEnterTimestamp", "InactiveEnterTimestamp"):
        v = d.get(k, "")
        d[k] = float(v[1:]) if v.startswith("@") else None
    return d


def journal_cause(run: Callable, since: float) -> str:
    try:
        out = run(["journalctl", "-u", UNIT, "--since", f"@{int(since)}", "--no-pager", "-o", "cat"],
                  capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.SubprocessError):
        return "unknown (journal unreadable)"
    if "killed by the OOM killer" in out or "'oom-kill'" in out:
        return "oom-kill"
    for ln in reversed(out.splitlines()):
        if "Failed with result" in ln or "Main process exited" in ln:
            return ln.strip()[:160]
    return "restart (cause not in the journal)"


def sessions(raw: Path = RAW2) -> list:
    return sorted(p for p in raw.glob("session_*") if p.is_dir())


def chunk_files(sd: Path, stream: str) -> list:
    """The stream's chunk files in (hour, part) order; per chunk the recovered gz, else the gz, else the .part."""
    best: dict = {}
    for p in sd.glob(f"{stream}_*.jsonl*"):
        name = p.name
        stem = name.split(".", 1)[0]
        rank = (0 if ".recovered.jsonl.gz" in name else 1 if name.endswith(".jsonl.gz")
                else 2 if name.endswith(".part") else None)
        if rank is not None and (stem not in best or rank < best[stem][0]):
            best[stem] = (rank, p)
    return [best[k][1] for k in sorted(best)]


def envelope_ts(p: Path) -> list:
    """t of every complete envelope line of a chunk (a torn last line of a .part is skipped)."""
    out = []
    opener = gzip.open if p.name.endswith(".gz") else open
    try:
        with opener(p, "rt", encoding="utf-8", errors="replace") as fh:
            for ln in fh:
                try:
                    out.append(float(json.loads(ln)["t"]))
                except (ValueError, KeyError, TypeError):
                    continue
    except (OSError, EOFError):
        pass
    return out


def first_t(sd: Path, stream: str) -> Optional[float]:
    for p in chunk_files(sd, stream):
        opener = gzip.open if p.name.endswith(".gz") else open
        try:
            with opener(p, "rt", encoding="utf-8", errors="replace") as fh:
                for ln in fh:
                    try:
                        return float(json.loads(ln)["t"])
                    except (ValueError, KeyError, TypeError):
                        continue
        except (OSError, EOFError):
            continue
    return None


def last_t(sd: Path, stream: str) -> Optional[float]:
    for p in reversed(chunk_files(sd, stream)):
        ts = envelope_ts(p)
        if ts:
            return max(ts)
    return None


def gap(old: Optional[Path], new: Optional[Path]) -> dict:
    ends = [last_t(old, s) for s in STREAMS] if old else []
    starts = [first_t(new, s) for s in STREAMS] if new else []
    g0 = min(ends) if ends and None not in ends else None
    g1 = max(starts) if starts and None not in starts else None
    rec = {"gap_start_t": g0, "gap_end_t": g1, "gap_s": round(g1 - g0, 3) if g0 and g1 else None,
           "old_last_t": dict(zip(STREAMS, ends)) if ends else None,
           "new_first_t": dict(zip(STREAMS, starts)) if starts else None, "windows": None, "hours": None}
    if g0 and g1:
        w = int(g0 // WINDOW_S) * WINDOW_S
        rec["windows"] = list(range(w, int(g1) + 1, WINDOW_S))
        rec["hours"] = [time.strftime("%Y%m%d%H", time.gmtime(h * 3600)) for h in range(int(g0 // 3600),
                                                                                        int(g1 // 3600) + 1)]
    return rec


def resumed(new: Path, wait: Callable, now: Callable = time.time, deadline_s: float = VERIFY_S) -> bool:
    """Every stream of the new session has a first envelope, and its newest chunk grows between two looks."""
    end = now() + deadline_s
    sizes = None
    while now() < end:
        files = {s: chunk_files(new, s) for s in STREAMS}
        if all(files.values()) and all(first_t(new, s) is not None for s in STREAMS):
            try:                                                      # a .part may be finalized between the looks
                size = {s: files[s][-1].stat().st_size + 10 ** 9 * len(files[s]) for s in STREAMS}
            except OSError:
                size = None
            if size is not None and sizes is not None and all(size[s] > sizes[s] for s in STREAMS):
                return True
            sizes = size
        wait(VERIFY_POLL_S)
    return False


class Records:
    def __init__(self, state_dir: Path = STATE_DIR, public: Path = PUBLIC) -> None:
        self.dir, self.public = state_dir, public

    def add(self, rec: dict) -> None:
        line = json.dumps(rec, separators=(",", ":"), default=str) + "\n"
        with open(self.dir / "interruptions.jsonl", "a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            with open(self.public, "a", encoding="utf-8") as fh:
                fh.write(line)
            os.chmod(self.public, 0o644)
        except OSError as e:
            print(f"public copy not written: {e}")

    def load(self) -> Optional[dict]:
        try:
            return json.loads((self.dir / "state.json").read_text())
        except (OSError, ValueError):
            return None

    def save(self, st: dict) -> None:
        tmp = self.dir / ".state.json.tmp"
        tmp.write_text(json.dumps(st))
        os.replace(tmp, self.dir / "state.json")


def run_once(run: Callable = subprocess.run, now: Callable = time.time, wait: Callable = time.sleep,
             cg: Path = CG, raw: Path = RAW2, rec: Optional[Records] = None,
             free_b: Callable = lambda: shutil.disk_usage("/").free) -> int:
    rec = rec or Records()
    t = now()
    u = show(run)
    st = rec.load()
    acg = cg / UNIT
    anon = anon_bytes(acg) if acg.is_dir() else None
    sess = sessions(raw)
    if st is None:                                                    # first run: the baseline, nothing to report
        st = {"active_enter": u["ActiveEnterTimestamp"], "checked": t, "session": sess[-1].name if sess else None,
              "last_planned": 0.0, "planned_pending": None, "inactive_noted": False}
    old = raw / st["session"] if st.get("session") else None
    new = sess[-1] if sess and (old is None or sess[-1].name != old.name) else None
    if st.get("planned_pending"):                                     # a planned restart whose run did not finish
        rec.add({"kind": "planned_incomplete", "detected_t": t, "issued_t": st["planned_pending"], "unit": UNIT,
                 "active_t": u["ActiveEnterTimestamp"], "old_session": old.name if old else None,
                 "new_session": new.name if new else None, "streams": list(STREAMS), "namespace": "second",
                 **gap(old, new)})
        st.update(planned_pending=None, active_enter=u["ActiveEnterTimestamp"])
    elif u["ActiveEnterTimestamp"] != st.get("active_enter") and u["ActiveEnterTimestamp"] is not None:
        rec.add({"kind": "unplanned", "detected_t": t, "unit": UNIT, "cause": journal_cause(run, st["checked"]),
                 "inactive_t": u["InactiveEnterTimestamp"], "active_t": u["ActiveEnterTimestamp"],
                 "old_session": old.name if old else None, "new_session": new.name if new else None,
                 "streams": list(STREAMS), "namespace": "second", **gap(old, new)})
        st["active_enter"] = u["ActiveEnterTimestamp"]
    if u.get("ActiveState") != "active":                              # e.g. stopped by the disk guard, or failed
        if not st.get("inactive_noted"):
            rec.add({"kind": "inactive", "detected_t": t, "unit": UNIT, "state": u.get("ActiveState"),
                     "inactive_t": u["InactiveEnterTimestamp"], "cause": journal_cause(run, st["checked"]),
                     "streams": list(STREAMS), "namespace": "second"})
            st["inactive_noted"] = True
    else:
        st["inactive_noted"] = False
    st["session"] = sess[-1].name if sess else st.get("session")
    rc = 0
    mcg = cg / "recorder_v4.service"
    mmax, manon = read_int(mcg / "memory.max"), anon_bytes(mcg)
    if mmax is not None and manon is not None and (mmax - manon) < MAIN_WARN_MIB * MIB:
        print(f"WARN main recorder headroom {(mmax - manon) // MIB} MiB")
    line = f"aux {u.get('ActiveState')} anon={None if anon is None else anon // MIB} MiB"
    if u.get("ActiveState") == "active" and anon is not None and anon >= RESTART_ANON_MIB * MIB:
        why = None
        if t - float(st.get("last_planned") or 0) < MIN_INTERVAL_S:
            why = "a planned restart less than an hour ago"
        elif free_b() < AUX_GUARD_B + DISK_MARGIN_B:
            why = "free disk near the aux disk guard"
        if why:
            line += f"; restart due but suppressed: {why}"
        else:
            old = sess[-1] if sess else None
            rec.add({"kind": "planned_start", "t": t, "unit": UNIT, "anon_mib": anon // MIB,
                     "threshold_mib": RESTART_ANON_MIB, "old_session": old.name if old else None})
            st.update(planned_pending=t, last_planned=t)
            rec.save(st)
            try:
                restart_rc = run(["systemctl", "restart", UNIT], capture_output=True, text=True, timeout=300).returncode
            except subprocess.TimeoutExpired:
                restart_rc = "timeout after 300 s"
            u2 = show(run)
            after = sessions(raw)
            new = after[-1] if after and (old is None or after[-1].name != old.name) else None
            ok = new is not None and resumed(new, wait, now)
            rec.add({"kind": "planned", "issued_t": t, "done_t": now(), "unit": UNIT, "restart_rc": restart_rc,
                     "anon_mib_before": anon // MIB, "active_t": u2["ActiveEnterTimestamp"],
                     "old_session": old.name if old else None, "new_session": new.name if new else None,
                     "resumed": ok, "streams": list(STREAMS), "namespace": "second", **gap(old, new)})
            st.update(active_enter=u2["ActiveEnterTimestamp"], planned_pending=None,
                      session=new.name if new else st.get("session"))
            line += f"; planned restart rc={restart_rc} resumed={ok}"
            rc = 0 if ok else 2
    st["checked"] = t
    rec.save(st)
    print(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t)), line, flush=True)
    return rc


def backfill(old: str, new: str, cause: str, raw: Path = RAW2, rec: Optional[Records] = None,
             now: Callable = time.time) -> dict:
    rec = rec or Records()
    o, n = raw / old, raw / new
    if not (o.is_dir() and n.is_dir()):
        raise SystemExit("both session directories must exist")
    r = {"kind": "unplanned", "backfilled": True, "detected_t": now(), "unit": UNIT, "cause": cause,
         "old_session": old, "new_session": new, "streams": list(STREAMS), "namespace": "second", **gap(o, n)}
    rec.add(r)
    return r


if __name__ == "__main__":
    import fcntl
    STATE_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    if sys.argv[1:2] == ["--backfill"] and len(sys.argv) == 5:
        print(json.dumps(backfill(*sys.argv[2:5]), default=str))
        sys.exit(0)
    with open(STATE_DIR / ".lock", "w") as lk:
        try:
            fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print("previous run still active; skipped")
            sys.exit(0)
        try:
            sys.exit(run_once())
        except Exception as e:  # noqa: BLE001
            print(f"aux_mem_watch: ERROR {type(e).__name__}: {e}")
            sys.exit(1)
