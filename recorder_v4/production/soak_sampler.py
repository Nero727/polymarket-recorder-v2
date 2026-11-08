"""soak_sampler.py -- the soak's time series and daily snapshots that no other tool records durably (DESIGN_SOAK.md
E2; the #182 evidence map: no headroom record, MemAvailable only hourly, hours_to_aux_guard null at night, no OOM
records for the pipeline jobs, a rotating decisions.jsonl, text-only sync and stage-3 logs, an overwritten m-index
status).  root, cron every minute.

Every run:
  - a sample appended to OUT/samples_<YYYYMMDD>.jsonl: t (taken BEFORE the reads below), free_b of /, MemAvailable
    and swap used (MiB), and per recorder unit its ActiveState with its own query's start q0 and end q1 and the time
    systemd entered that state, `since` (#188 R1), memory.max, memory.current and non-reclaimable bytes (anon + kernel + shmem of
    memory.stat, the formula of aux_mem_watch.py:105) with headroom_mib = (max - non-reclaimable) / MiB;
  - the m-index status (MINDEX_STATUS, overwritten by every chunk_mindex run) copied to
    OUT/mindex_status/status_<UTC>.json when its sha256 changed.
Once a day, by the first run at or after 04:20 UTC, for the previous UTC day D (state: OUT/daily/<D>/done):
  OUT/daily/<D>/ gets segments decisions.jsonl and its rotation decisions.1.jsonl, the sync log, the stage-3 results
  supervised from D up to the snapshot,
  service_check.jsonl, and the journal records of D that are kernel OOM kills, units failed with result 'oom-kill',
  or scopes stopped at their runtime limit (journal.jsonl).
Every file written is also copied flat into HEALTH_DIR (samples_<D>.jsonl, mindex_status_<UTC>.json,
soak_daily_<D>.tar.gz), which health_upload.py keeps current on Drive.  Nothing here acts on a unit or a job.
Usage: soak_sampler.py [--cron]   Exit 0 = ok, 1 = error (logged by cron).
"""
from __future__ import annotations

import calendar
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from typing import Callable, Optional

OUT = Path("/home/ubuntu/rv4prod_records/soak/samples")
HEALTH_DIR = Path("/home/ubuntu/rv4_quality/health")
Q = Path("/home/ubuntu/rv4_quality")
MINDEX_STATUS = Q / "mindex" / ".status" / "ledger.json"
DECISIONS = Q / "segments" / "decisions.jsonl"
SYNC_LOG = Path("/home/ubuntu/.config/gdrive/sync_rv4raw.log")
STAGE3 = Q / "pmb_stage3" / "results"
SERVICE_CHECK = Q / "health" / "service_check.jsonl"
CG = Path("/sys/fs/cgroup/system.slice")
UNITS = ("recorder_v4", "recorder_v4_aux")
DAILY_AT_S = 4 * 3600 + 20 * 60
MIB = 1 << 20
JOURNAL_PATTERN = "oom-kill|Out of memory|Memory cgroup out of memory|reached runtime time limit"


def write_atomic(p: Path, data: bytes) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name("." + p.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, p)


def meminfo(path: Path = Path("/proc/meminfo")) -> dict:
    out = {}
    for line in path.read_text().splitlines():
        k, _, v = line.partition(":")
        out[k] = int(v.split()[0]) // 1024 if v.split() else None
    return out


def unit_mem(cg: Path, unit: str) -> dict:
    d = cg / f"{unit}.service"
    try:
        mx = (d / "memory.max").read_text().strip()
        cur = int((d / "memory.current").read_text())
        st = dict((k, int(v)) for k, v in (x.split() for x in (d / "memory.stat").read_text().splitlines()))
    except (OSError, ValueError):
        return {"present": False}
    nonrec = sum(st.get(k, 0) for k in ("anon", "kernel", "shmem"))
    mxi = None if mx == "max" else int(mx)
    return {"present": True, "max": mxi, "current": cur, "nonreclaimable": nonrec,
            "headroom_mib": None if mxi is None else (mxi - nonrec) // MIB}


def since_t(s: Optional[str]) -> Optional[float]:
    """systemd's `--timestamp=us+utc` form ("Sat 2026-11-07 14:42:13.369283 UTC") as epoch seconds; None otherwise."""
    try:
        _, d, hms, tz = s.split()
        whole, _, frac = hms.partition(".")
        if tz != "UTC" or len(frac) != 6:
            return None
        return calendar.timegm(time.strptime(f"{d} {whole}", "%Y-%m-%d %H:%M:%S")) + int(frac) / 1e6
    except (AttributeError, ValueError):
        return None


def active(unit: str, run: Callable, clock: Callable = time.time) -> dict:
    """#188 R1: the unit's ActiveState, observed by ONE query, with the query's start q0 and end q1 (the state was
    read somewhere in [q0, q1]) and `since`, the time systemd entered that state (StateChangeTimestamp, us).  A failed
    query gives active None; a missing or unparsable timestamp gives since None."""
    q0 = clock()
    try:
        out = run(["systemctl", "show", f"{unit}.service", "-p", "ActiveState", "-p", "StateChangeTimestamp",
                   "--timestamp=us+utc"])
    except Exception:  # noqa: BLE001
        return {"active": None, "q0": q0, "q1": clock(), "since": None}
    q1 = clock()
    kv = dict(x.split("=", 1) for x in out.splitlines() if "=" in x)
    return {"active": kv.get("ActiveState", "").strip() or None, "q0": q0, "q1": q1,
            "since": since_t(kv.get("StateChangeTimestamp"))}


def run_cmd(args: list) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=120).stdout


def sample(now: float, cg: Path = CG, run: Callable = run_cmd, root: str = "/") -> dict:
    mi = meminfo()
    return {"t": now, "free_b": shutil.disk_usage(root).free, "mem_available_mib": mi.get("MemAvailable"),
            "swap_used_mib": (mi.get("SwapTotal") or 0) - (mi.get("SwapFree") or 0),
            "units": {u: {**active(u, run), **unit_mem(cg, u)} for u in UNITS}}


def append_sample(out: Path, health: Optional[Path], rec: dict) -> None:
    day = out / f"samples_{time.strftime('%Y%m%d', time.gmtime(rec['t']))}.jsonl"
    out.mkdir(parents=True, exist_ok=True)
    with open(day, "ab") as fh:
        fh.write((json.dumps(rec, sort_keys=True) + "\n").encode())
        fh.flush()
        os.fsync(fh.fileno())
    if health is not None and health.is_dir():
        write_atomic(health / day.name, day.read_bytes())


def mindex_snapshot(out: Path, health: Optional[Path], now: float, src: Path = MINDEX_STATUS) -> bool:
    try:
        data = src.read_bytes()
    except OSError:
        return False
    h = hashlib.sha256(data).hexdigest()
    last = out / "mindex_status" / "last_sha256"
    if last.exists() and last.read_text().strip() == h:
        return False
    name = f"status_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(now))}.json"
    write_atomic(out / "mindex_status" / name, data)
    write_atomic(last, (h + "\n").encode())
    if health is not None and health.is_dir():
        write_atomic(health / f"mindex_{name}", data)
    return True


def tar_gz(d: Path, prefix: str) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for p in sorted(d.rglob("*")):
            if p.is_file():
                ti = tf.gettarinfo(str(p), arcname=f"{prefix}/{p.relative_to(d).as_posix()}")
                ti.mtime, ti.uid, ti.gid, ti.uname, ti.gname, ti.mode = 0, 0, 0, "", "", 0o644
                with open(p, "rb") as fh:
                    tf.addfile(ti, fh)
    return gzip.compress(buf.getvalue(), mtime=0)


def run_proc(args: list) -> tuple:
    """(exit status, stdout, stderr), never raised: a failure must stay distinguishable from an empty result."""
    try:
        r = subprocess.run(args, capture_output=True, text=True, timeout=300)
        return r.returncode, r.stdout, r.stderr
    except (OSError, subprocess.SubprocessError) as e:
        return None, "", f"{type(e).__name__}: {e}"


def daily(out: Path, health: Optional[Path], now: float, proc: Callable = run_proc, decisions: Path = DECISIONS,
          sync_log: Path = SYNC_LOG, stage3: Path = STAGE3, service_check: Path = SERVICE_CHECK) -> Optional[str]:
    """The previous UTC day's snapshot, once, at or after 04:20 UTC; its day, or None when not due or done.  The
    journal query must succeed: matches (exit 0), or a verified empty result (exit 1 with no output and no error,
    journalctl's "no entries").  Anything else is recorded in journal_error.txt, `done` is not written, and the next
    run retries (#182 R4)."""
    day0 = now - now % 86400
    if now - day0 < DAILY_AT_S:
        return None
    D = time.strftime("%Y%m%d", time.gmtime(day0 - 86400))
    d = out / "daily" / D
    if (d / "done").exists():
        return None
    d.mkdir(parents=True, exist_ok=True)
    for src in (decisions, decisions.with_name("decisions.1.jsonl"), sync_log, service_check):   # the real rotation
        if src.exists():
            write_atomic(d / src.name, src.read_bytes())
    t0 = calendar.timegm(time.strptime(D, "%Y%m%d"))
    for p in sorted(stage3.glob("remote_rebuild_*.json")):          # D and the night after it (D + 1 02:15)
        try:
            sup = json.loads(p.read_text()).get("supervised_at")
        except (OSError, ValueError):
            sup = None
        if isinstance(sup, (int, float)) and t0 <= sup <= now:
            write_atomic(d / "stage3" / p.name, p.read_bytes())
    since = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t0))
    until = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t0 + 86400))
    rc, so, se = proc(["journalctl", "-o", "json", "--no-pager", "--utc", "--since", since, "--until", until, "-g",
                       JOURNAL_PATTERN])
    if not (rc == 0 or (rc == 1 and not so.strip() and not (se or "").strip())):
        write_atomic(d / "journal_error.txt", (f"{time.strftime('%FT%TZ', time.gmtime(now))} exit {rc}: "
                                              f"{(se or '').strip()[:500]}\n").encode())
        return None
    write_atomic(d / "journal.jsonl", so.encode())
    write_atomic(d / "done", (json.dumps({"t": now, "journal_exit": rc}) + "\n").encode())
    if health is not None and health.is_dir():
        write_atomic(health / f"soak_daily_{D}.tar.gz", tar_gz(d, f"soak_daily_{D}"))
    return D


def main(argv: list, now: Callable = time.time) -> int:
    if argv not in ([], ["--cron"]):
        print(__doc__)
        return 1
    t = now()
    append_sample(OUT, HEALTH_DIR, sample(t))
    mindex_snapshot(OUT, HEALTH_DIR, t)
    daily(OUT, HEALTH_DIR, t)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except Exception as e:  # noqa: BLE001
        print(f"soak_sampler: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
