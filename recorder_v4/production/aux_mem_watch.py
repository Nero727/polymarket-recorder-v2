"""aux_mem_watch.py -- supervised clean restart of the aux recorder before its memory runs out, and a persistent,
reconciled record of every aux interruption, planned or not (QMS #144 R1, #145 R1; DESIGN_QUALITY_OPS.md A7).

The aux process (recorder_v4_aux: Polymarket backup stream `pmb` and Binance trades `spot` into raw namespace
`second`) grows its memory on a flattening curve that ends just above its 200 MiB cap: the kernel OOM-killed it on
2026-10-18 14:33:34 UTC after 26.6 h.  Swap stays off for both recorders (QMS #144 Q1).  The leak diagnosis remains its
own task.

Every run (root, cron every 5 min at minutes 2, 7, ...: the start times avoid quarter hours, but a shutdown of up to
3 min plus the verification can still cross one):
  - detection, each opening an interruption (record kinds below, each with an id):
      `planned_incomplete`  a planned restart whose run did not finish (found by the next run);
      `unplanned`           the unit's ActiveEnterTimestamp moved, not by us and not by the restart of an interruption
                            that is already open; the cause from the unit's journal since the last run (`oom-kill`);
      `inactive`            the unit is not active (e.g. stopped by the disk guard, or failed) and no open
                            interruption covers its session yet;
  - planned restart: when the unit is active, its unreclaimable memory (anon + kernel + shmem) >= RESTART_MIB, the free
    space on / is above the aux disk guard plus a margin (so this never fights rv4prod-watch's guard), and no planned
    restart happened in the last MIN_INTERVAL_S: an intent record `planned_start` is written and the state saved first
    (#188r1 R1: with intent_t, a fresh time taken after every check, carried into `planned`; `t` and issued_t stay the
    run's start), then `systemctl restart` (clean SIGTERM shutdown; TimeoutStopSec 3 min), then capture is verified to have resumed
    within VERIFY_S (a new session whose pmb and spot chunks have a first envelope and keep growing), and a record
    `planned` with the result; it opens an interruption like the kinds above;
  - reconciliation of EVERY open interruption, every run, whether or not anything else changed (#145 R1, #145r1):
    its old boundary is the earliest last envelope time of its old session over pmb and spot (start_bound
    `envelope`); while that is unreadable, the fallback (the earlier of the previous check and the detection) is used
    for coverage only (start_bound `previous check (old boundary unknown)`).  Its new boundary is the latest first
    envelope of the first later session that has a first envelope in every stream and is capturing (envelopes in
    every stream within FRESH_S of this run, or a later session exists); when that session is not the newest, its own
    end is opened as a further (chained) interruption.  Each boundary is persisted once known.  Only when BOTH are
    known: one record `resolved` (linked by id) with the gap and the 15-min windows and UTC hours it overlaps.
    Until then, a record `open` gives the conservative coverage from the start through this run (or through the new
    boundary once known), each time it grows or the new boundary becomes known; the interruption stays in the state.
    Stalls inside a running session are coverage.py's (receive gaps, timelines), not this watch's;
  - recovery after the disk guard: OFF (GUARD_RECOVERY = False; QMS #148r1 R1).  rv4prod-watch records its aux stop
    before it queues `systemctl stop --no-block`, and stop_rc 0 only means the queued stop was accepted: an operator
    stop between the guard's state query and its stop is indistinguishable, so a guard record cannot prove who
    stopped the unit.  With recovery off, an aux unit the guard stopped stays stopped until started by hand; the
    watch says so in its log line, the `inactive` interruption keeps its coverage, and service_check.py warns hourly
    that an expected unit is not active.  The code path (guard_stop(): an `inactive` unit, exactly one
    aux_disk_guard_stop record with stop_rc 0 inside its last lifecycle, single use, 8 GB free, no HOLD) is kept for
    a later design with verified stop attribution; it runs only if GUARD_RECOVERY is set True by a reviewed change;
  - the main recorder is never touched; its headroom below MAIN_WARN_MIB is printed as a warning.
Envelope times are the recorder's wall time t, descriptive only, never used for admission.  Every gap is a gap:
nothing here makes namespace second complete for any window (the research reader refuses trades_tape_backup and
binance_trades; coverage and the chain check report the capture as it is).  The coverage of an interruption is its
`resolved` record, or, while open, its latest `open` record.
Records: /var/lib/rv4_auxwatch/interruptions.jsonl (root, fsync) and the same lines appended to
/home/ubuntu/rv4_quality/health/aux_interruptions.jsonl (readable).  State: /var/lib/rv4_auxwatch/state.json.
Usage: aux_mem_watch.py            Exit 0 = ok (also when nothing to do); 1 = error; 2 = a restart did not resume.
       aux_mem_watch.py --backfill OLD_SESSION CAUSE     opens an `unplanned` interruption (backfilled) of OLD_SESSION
                                                         from before the watch existed; the next run reconciles it.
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
RESTART_MIB = 170                          # cap 200 MiB; the steepest growth seen is ~18 MB/h (warm-up)
MIN_INTERVAL_S = 3600                      # a restart-loop brake: never two planned restarts within an hour
AUX_GUARD_B, DISK_MARGIN_B = 6_000_000_000, 500_000_000   # rv4prod_watch's AUX_MIN_FREE_B plus a margin
MAIN_WARN_MIB = 100
GUARD_RECOVERY = False                                  # #148r1 R1: off until stop ownership can be established
RESUME_FREE_B = AUX_GUARD_B + 2_000_000_000             # start an aux the disk guard stopped once 8 GB are free
HEALTH_DIR = Path("/var/lib/rv4prod_health")            # rv4prod-watch's health log (its aux_disk_guard_stop records)
HOLD = STATE_DIR / "HOLD"                               # an operator's hold: the watch never starts the aux unit
VERIFY_S, VERIFY_POLL_S = 120, 10
FRESH_S = 300                              # a resolving session must have envelopes this recent (or a successor)
STREAMS = ("pmb", "spot")
WINDOW_S = 900


def read_int(p: Path) -> Optional[int]:
    try:
        return int(p.read_text().strip())
    except (OSError, ValueError):
        return None


def stat_bytes(cg: Path, keys: tuple) -> Optional[int]:
    """The sum of the memory.stat fields `keys` (a missing field counts 0; an unreadable file is None)."""
    try:
        d = {}
        for ln in (cg / "memory.stat").read_text().splitlines():
            k, _, v = ln.partition(" ")
            d[k] = int(v)
    except (OSError, ValueError):
        return None
    return sum(d.get(k, 0) for k in keys) if "anon" in d else None


def resident(cg: Path) -> Optional[int]:
    return stat_bytes(cg, ("anon", "kernel", "shmem"))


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


def guard_stop(inactive_t: float, active_t: Optional[float], used: list, health_dir: Path = HEALTH_DIR) -> tuple:
    """(guard record time or None, reason): the rv4prod-watch disk-guard stop that ended the aux lifecycle which became
    active at active_t (systemd keeps the last ActiveEnterTimestamp) and inactive at inactive_t (#148 R1).  Accepted
    only for exactly one record with "aux_guard": {"action": "aux_disk_guard_stop", "stop_rc": 0} and
    active_t < t <= inactive_t + 2 <= t + 302 (the stop is queued; TimeoutStopSec 3 min), not consumed before.  So a
    start after the guard stop (by anyone) makes ActiveEnterTimestamp later than the record and the stop is not the
    guard's; a guard stop that failed, two candidate records, or a missing or unreadable log decline recovery."""
    if active_t is None or inactive_t is None or inactive_t <= active_t:
        return None, "no completed lifecycle"
    days = sorted({time.strftime("%Y%m%d", time.gmtime(x)) for x in (inactive_t - 302, inactive_t + 2)})
    cands, bad = [], []
    for d in days:
        try:
            with open(health_dir / f"health_{d}.jsonl", encoding="utf-8", errors="replace") as fh:
                for ln in fh:
                    if "aux_disk_guard_stop" not in ln:
                        continue
                    try:
                        r = json.loads(ln)
                        g, ag = float(r["t"]), r["aux_guard"]
                    except (ValueError, KeyError, TypeError):
                        continue
                    if not (isinstance(ag, dict) and ag.get("action") == "aux_disk_guard_stop"):
                        continue
                    if active_t < g <= inactive_t + 2 <= g + 302:
                        (cands if ag.get("stop_rc") == 0 else bad).append(g)
        except OSError:
            return None, f"health log {d} unreadable"
    if bad:
        return None, "a guard stop in this span did not succeed"
    if len(cands) != 1:
        return None, f"{len(cands)} guard stop records explain this stop"
    if cands[0] in used:
        return None, "the guard record was used before"
    return cands[0], "the guard stopped this lifecycle"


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


def coverage(a: float, b: float) -> dict:
    """The 15-min windows and UTC hours that [a, b] overlaps."""
    w = int(a // WINDOW_S) * WINDOW_S
    hours = range(int(a // 3600), int(b // 3600) + 1)
    return {"windows": list(range(w, int(b) + 1, WINDOW_S)),
            "hours": [time.strftime("%Y%m%d%H", time.gmtime(h * 3600)) for h in hours]}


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


def new_interruption(rec: Records, kind: str, iid: str, t: float, old_session: Optional[str], fallback_t: float,
                     **detail) -> dict:
    """Record the detection; the returned item is kept open in the state until reconcile() resolves it."""
    rec.add({"kind": kind, "id": iid, "detected_t": t, "unit": UNIT, "old_session": old_session,
             "streams": list(STREAMS), "namespace": "second", **detail})
    return {"id": iid, "kind": kind, "opened_t": t, "old_session": old_session, "start_t": None, "old_last_t": None,
            "fallback_t": min(fallback_t, t), "covered": [], "end_t": None, "new_session": None, "new_first_t": None,
            "end_noted": False}


def open_interruption(st: dict, rec: Records, *a, **kw) -> None:
    st["open"].append(new_interruption(rec, *a, **kw))


def reconcile(st: dict, rec: Records, raw: Path, t: float) -> None:
    """Every open interruption, every run (#145 R1, #145r1 R1-R2): the old boundary (the old session's last envelope
    of every stream) and the new boundary (the first later session with a first envelope in every stream that is
    capturing now, or has a successor) are each persisted once known.  Resolved only when BOTH are known.  If the
    resolving session is not the newest, its own end is a further interruption, opened (chained) here, so no session
    transition between two checks escapes accounting.  Until resolved, the conservative coverage is persisted: from
    the start (the old boundary, or while unknown the fallback) through this run, or through the new boundary once
    that is known."""
    queue, keep = list(st["open"]), []
    while queue:
        it = queue.pop(0)
        it.setdefault("end_t", None)
        old = raw / it["old_session"] if it.get("old_session") else None
        if it["start_t"] is None and old is not None and old.is_dir():
            ends = [last_t(old, s) for s in STREAMS]
            if None not in ends:
                it["start_t"], it["old_last_t"] = min(ends), dict(zip(STREAMS, ends))
        start = it["start_t"] if it["start_t"] is not None else it["fallback_t"]
        bound = "envelope" if it["start_t"] is not None else "previous check (old boundary unknown)"
        if it["end_t"] is None:
            later = [sd for sd in sessions(raw) if not it.get("old_session") or sd.name > it["old_session"]]
            for k, sd in enumerate(later):
                fs = [first_t(sd, s) for s in STREAMS]
                if None in fs:
                    continue
                if k == len(later) - 1 and not all((last_t(sd, s) or 0) >= t - FRESH_S for s in STREAMS):
                    break                                             # it started but is not capturing now
                it.update(end_t=max(fs), new_session=sd.name, new_first_t=dict(zip(STREAMS, fs)))
                if k < len(later) - 1 and sd.name not in {x.get("old_session") for x in queue + keep}:
                    queue.append(new_interruption(rec, "unplanned", f"unplanned-chain-{sd.name}", t, sd.name,
                                                  max(fs), cause="a later session exists (found by reconciliation)"))
                break
        common = {"id": it["id"], "of": it["kind"], "unit": UNIT, "old_session": it["old_session"],
                  "gap_start_t": start, "start_bound": bound, "streams": list(STREAMS), "namespace": "second"}
        if it["end_t"] is not None and it["start_t"] is not None:
            rec.add({"kind": "resolved", "resolved_t": t, **common, "new_session": it["new_session"],
                     "gap_end_t": it["end_t"], "gap_s": round(it["end_t"] - start, 3), "old_last_t": it["old_last_t"],
                     "new_first_t": it["new_first_t"], **coverage(start, it["end_t"])})
            continue
        through = it["end_t"] if it["end_t"] is not None else t
        cov = coverage(start, through)
        if cov["windows"] != it["covered"] or (it["end_t"] is not None and not it["end_noted"]):
            rec.add({"kind": "open", "through_t": through, **common, "new_session": it["new_session"],
                     "gap_end_t": it["end_t"], **cov})
            it["covered"], it["end_noted"] = cov["windows"], it["end_t"] is not None
        keep.append(it)
    st["open"] = keep


def run_once(run: Callable = subprocess.run, now: Callable = time.time, wait: Callable = time.sleep,
             cg: Path = CG, raw: Path = RAW2, rec: Optional[Records] = None,
             free_b: Callable = lambda: shutil.disk_usage("/").free, health_dir: Path = HEALTH_DIR,
             hold: Optional[Path] = None) -> int:
    rec = rec or Records()
    hold = HOLD if hold is None else hold
    t = now()
    u = show(run)
    st = rec.load()
    acg = cg / UNIT
    mem = resident(acg) if acg.is_dir() else None
    sess = sessions(raw)
    if st is None:                                                    # first run: the baseline, nothing to report
        st = {"active_enter": u["ActiveEnterTimestamp"], "checked": t, "session": sess[-1].name if sess else None,
              "last_planned": 0.0, "planned_pending": None, "open": []}
    st.setdefault("open", [])
    prev = float(st.get("checked") or t)
    covered = {it.get("old_session") for it in st["open"]}
    pend = st.get("planned_pending")
    if pend:                                                          # a planned restart whose run did not finish
        open_interruption(st, rec, "planned_incomplete", pend["id"], t, pend.get("old_session"), pend["t"],
                          issued_t=pend["t"], intent_t=pend.get("intent_t"), active_t=u["ActiveEnterTimestamp"])
        st.update(planned_pending=None, active_enter=u["ActiveEnterTimestamp"])
    elif u["ActiveEnterTimestamp"] is not None and u["ActiveEnterTimestamp"] != st.get("active_enter"):
        if st.get("session") not in covered:                          # else: the restart of an open interruption
            open_interruption(st, rec, "unplanned", f"unplanned-{int(t)}", t, st.get("session"), prev,
                              cause=journal_cause(run, prev), inactive_t=u["InactiveEnterTimestamp"],
                              active_t=u["ActiveEnterTimestamp"])
        st["active_enter"] = u["ActiveEnterTimestamp"]
    covered = {it.get("old_session") for it in st["open"]}
    if u.get("ActiveState") != "active" and st.get("session") and st["session"] not in covered:
        open_interruption(st, rec, "inactive", f"inactive-{int(t)}", t, st["session"], prev,
                          state=u.get("ActiveState"), inactive_t=u["InactiveEnterTimestamp"],
                          cause=journal_cause(run, prev))
    if u.get("ActiveState") == "active" and sess:
        st["session"] = sess[-1].name
    rc = 0
    mcg = cg / "recorder_v4.service"
    mmax, mres = read_int(mcg / "memory.max"), resident(mcg)
    if mmax is not None and mres is not None and (mmax - mres) < MAIN_WARN_MIB * MIB:
        print(f"WARN main recorder headroom {(mmax - mres) // MIB} MiB")
    line = f"aux {u.get('ActiveState')} resident={None if mem is None else mem // MIB} MiB"
    g, gwhy = (guard_stop(u["InactiveEnterTimestamp"], u["ActiveEnterTimestamp"], st.setdefault("guard_used", []),
                          health_dir) if u.get("ActiveState") == "inactive" else (None, None))   # never "failed"
    if g is None and gwhy and gwhy != "no completed lifecycle" and not gwhy.startswith("0 guard"):
        line += f"; inactive, not started ({gwhy})"
    if g is not None and not GUARD_RECOVERY:                          # #148r1 R1: recovery is off
        line += "; stopped by the disk guard (as far as its record shows); automatic recovery is off, start it by hand"
    elif g is not None:                                               # #147: recovery after a disk-guard stop
        free = free_b()
        if hold.exists():
            line += "; stopped by the disk guard, held (HOLD)"
        elif free < RESUME_FREE_B:
            line += f"; stopped by the disk guard, waiting for {RESUME_FREE_B / 1e9:.0f} GB free ({free / 1e9:.1f} GB)"
        else:
            old = st.get("session")
            st["guard_used"] = (st["guard_used"] + [g])[-50:]        # single use, persisted before the start
            rec.add({"kind": "guard_resume_start", "t": t, "unit": UNIT, "free_b": free, "guard_stop_t": g,
                     "active_t": u["ActiveEnterTimestamp"], "inactive_t": u["InactiveEnterTimestamp"],
                     "old_session": old})
            rec.save(st)
            try:
                start_rc = run(["systemctl", "start", UNIT], capture_output=True, text=True, timeout=120).returncode
            except subprocess.TimeoutExpired:
                start_rc = "timeout after 120 s"
            u2 = show(run)
            after = sessions(raw)
            new = after[-1] if after and (old is None or after[-1].name > old) else None
            ok = new is not None and resumed(new, wait, now)
            rec.add({"kind": "guard_resume", "t": now(), "unit": UNIT, "start_rc": start_rc, "resumed": ok,
                     "active_t": u2["ActiveEnterTimestamp"], "old_session": old,
                     "new_session": new.name if new else None})
            st["active_enter"] = u2["ActiveEnterTimestamp"]           # our start: not an unplanned restart
            if new is not None:
                st["session"] = new.name
            line += f"; restarted after the disk guard rc={start_rc} resumed={ok}"
            rc = 0 if ok else 2
    if u.get("ActiveState") == "active" and mem is not None and mem >= RESTART_MIB * MIB:
        why = None
        if t - float(st.get("last_planned") or 0) < MIN_INTERVAL_S:
            why = "a planned restart less than an hour ago"
        elif free_b() < AUX_GUARD_B + DISK_MARGIN_B:
            why = "free disk near the aux disk guard"
        if why:
            line += f"; restart due but suppressed: {why}"
        else:
            iid, old = f"planned-{int(t)}", (sess[-1].name if sess else None)
            ti = now()                    # #188r1 R1: the restart intent, after every check, before the command
            rec.add({"kind": "planned_start", "id": iid, "t": t, "intent_t": ti, "unit": UNIT,
                     "resident_mib": mem // MIB, "threshold_mib": RESTART_MIB, "old_session": old})
            st.update(planned_pending={"id": iid, "t": t, "intent_t": ti, "old_session": old}, last_planned=t)
            rec.save(st)                  # the intent record is fsynced (rec.add) before `systemctl restart`
            try:
                restart_rc = run(["systemctl", "restart", UNIT], capture_output=True, text=True, timeout=300).returncode
            except subprocess.TimeoutExpired:
                restart_rc = "timeout after 300 s"
            u2 = show(run)
            after = sessions(raw)
            new = after[-1] if after and (old is None or after[-1].name > old) else None
            ok = new is not None and resumed(new, wait, now)
            open_interruption(st, rec, "planned", iid, now(), old, t, issued_t=t, intent_t=ti, restart_rc=restart_rc,
                              resident_mib_before=mem // MIB, active_t=u2["ActiveEnterTimestamp"],
                              new_session=new.name if new else None, resumed=ok)
            st.update(active_enter=u2["ActiveEnterTimestamp"], planned_pending=None)
            if new is not None:
                st["session"] = new.name
            line += f"; planned restart rc={restart_rc} resumed={ok}"
            rc = 0 if ok else 2
    reconcile(st, rec, raw, now())
    if st["open"]:
        line += f"; OPEN interruptions: {', '.join(it['id'] for it in st['open'])}"
    st["checked"] = t
    rec.save(st)
    print(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t)), line, flush=True)
    return rc


def backfill(old: str, cause: str, raw: Path = RAW2, rec: Optional[Records] = None, now: Callable = time.time) -> dict:
    """Open an `unplanned` interruption of OLD (before the watch existed); reconcile() resolves it on the next run."""
    rec = rec or Records()
    if not (raw / old).is_dir():
        raise SystemExit("the old session directory must exist")
    st = rec.load()
    if st is None:
        raise SystemExit("run the watch once first (the baseline)")
    st.setdefault("open", [])
    t = now()
    try:
        fallback = float(old.split("_")[1])                           # the old session's start: the earliest bound
    except (IndexError, ValueError):
        fallback = 0.0
    open_interruption(st, rec, "unplanned", f"unplanned-backfill-{int(t)}", t, old, fallback, cause=cause,
                      backfilled=True)
    rec.save(st)
    return st["open"][-1]


if __name__ == "__main__":
    import fcntl
    STATE_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    with open(STATE_DIR / ".lock", "w") as lk:
        try:
            fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print("previous run still active; skipped")
            sys.exit(0)
        try:
            if sys.argv[1:2] == ["--backfill"] and len(sys.argv) == 4:
                print(json.dumps(backfill(sys.argv[2], sys.argv[3]), default=str))
                sys.exit(0)
            sys.exit(run_once())
        except Exception as e:  # noqa: BLE001
            print(f"aux_mem_watch: ERROR {type(e).__name__}: {e}")
            sys.exit(1)
