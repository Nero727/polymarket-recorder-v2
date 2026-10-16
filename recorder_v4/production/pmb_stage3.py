"""pmb_stage3.py -- rev 7 stage 3: upload the compacted Polymarket backup, delete the full backup chunks
(DESIGN_PMB_STAGE3.md; QMS #124 APPROVE WITH CHANGES, S3-R1).

Subcommands (namespace NS_DIR = /srv/rv4prod/raw/second):
  uploads NS_DIR             print the backup files the nightly sync uploads, relative to NS_DIR: every complete
                             source manifest (pmb_*.manifest.json); the reference pair (body and manifest) of every
                             complete pair; the full chunk of a source without a complete pair 36 h after its end
                             (fallback).  Never a full chunk otherwise.
  supervise-rebuild - OUT --drive-md5-second F --drive-md5-dev F --remote REMOTE
                             (ubuntu, OUTSIDE the cap; QMS #125 S3-R1)  admits the run only with free >= RESERVE_B +
                             HEADROOM_B + SCRATCH_MAX_B, starts the worker in a named systemd scope (250 MB, half a
                             core, systemd RuntimeMaxSec as a lifetime backstop), and every 2 s checks the disk
                             reserve, the scratch size and the external deadline TOTAL_MAX_S (download, hashing and
                             rebuild together) -- polling detects, it is not a quota; the byte bound comes from
                             rclone's hard --max-transfer cutoffs (the 10 MiB manifest allowance plus the declared
                             bytes, which may not exceed SCRATCH_MAX_B), a transfer limit, not a filesystem quota.  A
                             breach or a supervisor error kills the whole scope (rclone included) and the scope must be
                             confirmed empty; only then is the scratch removed, otherwise it is kept and reported.  On
                             the handled paths it publishes one result under a unique name
                             OUT/remote_rebuild_<time>_<pid>_<random>.json (a worker that died without a valid result
                             for this invocation gives "aborted"); if publication itself fails, no path is printed and
                             the prune stays blocked.  The last output line is that file's path.
  remote-rebuild-worker      (the capped worker)  chooses one reference pair on Drive whose source hour lies in the last
                             48 h (lowest sha256 of its name), downloads it, its source manifest and every witness
                             (rclone, --max-transfer as a second cap), checks every file against the recorded sizes,
                             hashes and the Drive md5 listing, rebuilds with pmb_ref.rebuild and compares with the
                             source raw_sha256 / raw_lines; result pass / failed / aborted / no_candidate.
  prune NS_DIR --drive-md5-second F --drive-md5-dev F --rebuild-result R --ledger L --seals D
        [--delete --enable-flag E]
                             (capture user)  delete a full chunk X only when (1) its local reference pair is complete
                             and names X's gz_sha256 and raw_sha256, (2) Drive holds the reference body, the reference
                             manifest and X's source manifest md5-equal to the local files (in the listings taken by
                             this run under the sync lock), (3) every witness is on Drive with the md5 recorded at
                             compaction, (4) R, THIS run's supervised rebuild result, passed within the last 3 h (an
                             absent, failed or aborted result vetoes; QMS #125 S3-R1b), (5) X's day has a seal:
                             D/<YYYYMMDD>.json on Drive (seal/<YYYYMMDD>.json in the listing) md5-equal (QMS #128 R2;
                             also for fallback chunks; without --seals nothing is deleted).  --delete needs an existing
                             enable-flag file.  Order: a ledger
                             intent line (fsynced) BEFORE each unlink, then the unlink, then a done line.  A source
                             manifest without its gz is deleted only if the ledger holds the gz intent and (2) still
                             holds; else kept and reported.  Fallback chunks (full chunk on Drive md5-equal, with its
                             manifest) and local reference pairs whose source is deleted are removed after 24 h when
                             Drive holds them md5-equal.  Without --delete nothing is deleted (dry run).
Prints one JSON line per action and a summary.  Exit 0 = no failure.
"""
from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

sys.path.insert(0, "/usr/local/lib/rv4prod")
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pmb_ref  # noqa: E402

FALLBACK_AFTER_S = 36 * 3600
RETAIN_S = 24 * 3600
REBUILD_FRESH_S = 48 * 3600                     # candidate pairs: source hour within the last 48 h
REBUILD_CURRENT_S = 3 * 3600                    # the prune accepts only this run's result (at most 3 h old)
RESERVE_B = 6_000_000_000
HEADROOM_B = 500_000_000
SCRATCH_MAX_B = 400_000_000                     # hard scratch limit, polled by the supervisor
DOWNLOAD_MAX_S = 900
TOTAL_MAX_S = 1800                              # external deadline of the whole worker (download, hashing, rebuild)


def md5_file(p: Path) -> str:
    h = hashlib.md5()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def read_md5_list(path: Optional[str]) -> dict:
    """rclone md5sum output -> {relative path: md5}."""
    out = {}
    if not path:
        return out
    for ln in open(path, encoding="utf-8"):
        ln = ln.rstrip("\n")
        if len(ln) > 34 and ln[32:34] == "  ":
            out[ln[34:]] = ln[:32]
    return out


def sources(ns: Path) -> list:
    """(session dir, source manifest dict) of every complete pmb source manifest present."""
    out = []
    for sd in pmb_ref.sessions(ns):
        for m in pmb_ref.chunk_manifests(sd, "pmb"):
            out.append((sd, m))
    return out


def ref_state(sd: Path, m: dict) -> tuple[Optional[dict], bool]:
    """(reference manifest, complete): complete = both files, body bytes and sha256 as recorded, rebuild verified,
    and the reference names this source's gz_sha256 and raw_sha256."""
    body, man = pmb_ref.ref_paths(m)
    try:
        rm = json.load(open(man))
    except (OSError, ValueError):
        return None, False
    if not body.is_file():
        return rm, False
    src = rm.get("source") or {}
    ok = (bool((rm.get("rebuild") or {}).get("verified")) and src.get("gz_sha256") == m["gz_sha256"]
          and src.get("raw_sha256") == m["raw_sha256"] and body.stat().st_size == rm["ref"]["bytes"]
          and sha256_file(body) == rm["ref"]["sha256"])
    return rm, ok


def uploads(ns_dir: str, now: Optional[float] = None) -> list:
    now = time.time() if now is None else now
    ns = Path(ns_dir)
    out = []
    for sd, m in sources(ns):
        stem = m["gz"][:-len(".jsonl.gz")]
        out.append(f"{sd.name}/{stem}.manifest.json")
        rm, complete = ref_state(sd, m)
        if complete:
            body, man = pmb_ref.ref_paths(m)
            out += [f"{sd.name}/{body.name}", f"{sd.name}/{man.name}"]
        elif now - float(m["last_recv_wall"]) >= FALLBACK_AFTER_S and (sd / m["gz"]).is_file():
            out.append(f"{sd.name}/{m['gz']}")                  # fallback: the full chunk itself
    return sorted(set(out))


# --------------------------------------------------------------------------------------------- remote rebuild
def hour_of(name: str) -> Optional[str]:
    """YYYYMMDDHH of pmb_<session>_<hour>_<part>... (the session id may itself contain underscores)."""
    parts = name.split("_")
    h = parts[-2] if len(parts) >= 4 and parts[0] == "pmb" else ""
    return h if len(h) == 10 and h.isdigit() else None


def choose_pair(second_md5: dict, now: float) -> Optional[str]:
    lo = time.strftime("%Y%m%d%H", time.gmtime(now - REBUILD_FRESH_S))
    cands = [p for p in second_md5 if p.endswith(".ref.manifest.json") and (hour_of(p.split("/")[-1]) or "") >= lo
             and p[:-len(".ref.manifest.json")] + ".ref.gz" in second_md5]
    return min(cands, key=lambda p: hashlib.sha256(p.encode()).hexdigest()) if cands else None


def dir_bytes(d: Path) -> int:
    total = 0
    for root, _, files in os.walk(d):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def rclone_copy(remote: str, files: list, dest: Path, max_bytes: int, timeout_s: float) -> None:
    """rclone copy of the listed files into dest (created first); --max-transfer as a second cap behind the
    supervisor's scratch limit; the list file sits next to dest, never inside the copy."""
    dest.mkdir(parents=True, exist_ok=True)
    lst = dest.parent / f".files_{dest.name}"
    lst.write_text("\n".join(files) + "\n")
    try:
        subprocess.run(["rclone", "copy", remote, str(dest), "--files-from", str(lst), "--max-transfer",
                        str(max(1, max_bytes)), "--cutoff-mode", "hard", "--transfers", "2", "-q"],
                       check=True, timeout=timeout_s)
    finally:
        lst.unlink()


def remote_rebuild_worker(scratch: Path, result_path: Path, invocation: str, second_md5_file: str,
                          dev_md5_file: str, remote: str, now: Optional[float] = None, copy: Callable = rclone_copy) -> dict:
    """The capped worker: download one pair and its witnesses from Drive into scratch (created by the supervisor),
    verify every file, rebuild, and write its result to result_path.  The supervisor enforces the disk reserve, the
    scratch limit and the deadline from outside, kills this worker on a breach and removes the scratch once the
    scope is confirmed empty."""
    now = time.time() if now is None else now
    second_md5, dev_md5 = read_md5_list(second_md5_file), read_md5_list(dev_md5_file)
    res = {"tool": "pmb_stage3.py remote-rebuild", "invocation": invocation, "at": now, "result": None}
    try:
        pick = choose_pair(second_md5, now)
        if pick is None:
            res.update(result="no_candidate")
            return res
        res["pair"] = pick
        sess = pick.split("/")[0]
        copy(remote + "/second", [pick], scratch / "second", 10 * 2 ** 20, 120)
        rm_path = scratch / "second" / pick
        if md5_file(rm_path) != second_md5[pick]:
            res.update(result="failed", why="reference manifest differs from the Drive listing")
            return res
        rm = json.load(open(rm_path))
        body_rel = f"{sess}/{rm['ref']['name']}"
        src_rel = f"{sess}/{rm['source']['gz'][:-len('.jsonl.gz')]}.manifest.json"
        wits = [f"{w['session']}/{w['gz']}" for w in rm["witnesses"]]
        declared = rm["ref"]["bytes"] + sum(w["gz_bytes"] for w in rm["witnesses"]) + 2 ** 20
        res["declared_bytes"] = declared
        if declared > SCRATCH_MAX_B:
            res.update(result="aborted", why=f"declared bytes {declared} above SCRATCH_MAX_B")
            return res
        copy(remote + "/second", [body_rel, src_rel], scratch / "second", declared - dir_bytes(scratch), DOWNLOAD_MAX_S)
        copy(remote + "/dev", wits, scratch / "dev", declared - dir_bytes(scratch), DOWNLOAD_MAX_S)
        body = scratch / "second" / body_rel
        if body.stat().st_size != rm["ref"]["bytes"] or sha256_file(body) != rm["ref"]["sha256"]:
            res.update(result="failed", why="reference body differs from its manifest")
            return res
        src_m = json.load(open(scratch / "second" / src_rel))
        if src_m.get("raw_sha256") != rm["source"]["raw_sha256"] or src_m.get("gz_sha256") != rm["source"]["gz_sha256"]:
            res.update(result="failed", why="source manifest differs from the reference's source")
            return res
        wpaths = []
        for w in rm["witnesses"]:
            p = scratch / "dev" / w["session"] / w["gz"]
            if p.stat().st_size != w["gz_bytes"] or sha256_file(p) != w["gz_sha256"]:
                res.update(result="failed", why=f"witness {w['gz']} differs from its recorded identity")
                return res
            if dev_md5.get(f"{w['session']}/{w['gz']}") != w["md5"]:
                res.update(result="failed", why=f"witness {w['gz']} md5 on Drive differs from the recorded md5")
                return res
            wpaths.append(p)
        rb = pmb_ref.rebuild(body, rm["dictionary"], wpaths)
        ok = rb["raw_sha256"] == src_m["raw_sha256"] == rm["source"]["raw_sha256"] and \
            rb["raw_lines"] == src_m["raw_lines"] == rm["source"]["raw_lines"]
        res.update(result="pass" if ok else "failed", rebuild=rb, source_raw_sha256=src_m["raw_sha256"],
                   why=None if ok else "rebuild differs from the source")
        return res
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
        res.update(result="aborted", why=f"{type(e).__name__}: {str(e)[:200]}")
        return res
    except (OSError, ValueError, KeyError) as e:
        res.update(result="failed", why=f"{type(e).__name__}: {str(e)[:200]}")
        return res
    finally:
        tmp = result_path.with_name(result_path.name + ".tmp")
        tmp.write_text(json.dumps(res, indent=1))
        os.replace(tmp, result_path)


RESULTS = ("pass", "failed", "aborted", "no_candidate")


def scope_launcher(unit: str, argv: list, script: Optional[str] = None, runtime_s: float = TOTAL_MAX_S) -> subprocess.Popen:
    """The worker (this file, or `script`) in a transient systemd scope: 250 MB, half a core, and RuntimeMaxSec
    (runtime_s + 60) as systemd's own lifetime backstop (it ends the scope even if the supervisor is gone)."""
    return subprocess.Popen(["sudo", "-n", "systemd-run", "--quiet", "--scope", "--unit", unit, "-p", "MemoryMax=250M",
                             "-p", "MemorySwapMax=0", "-p", "CPUQuota=50%", "-p", f"RuntimeMaxSec={int(runtime_s) + 60}",
                             "sudo", "-n", "-u", "ubuntu", "nice", "-n", "19", "ionice", "-c3", sys.executable, "-I",
                             script or str(Path(__file__).resolve())] + argv)


def scope_kill(unit: str, proc: subprocess.Popen) -> bool:
    """SIGKILL to every process of the scope; True when systemctl accepted it."""
    try:
        return subprocess.run(["sudo", "-n", "systemctl", "kill", "--signal=KILL", unit + ".scope"],
                              timeout=30, capture_output=True).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def scope_alive(unit: str, proc: subprocess.Popen) -> bool:
    """True while any process remains: the scope's cgroup has members, or (no cgroup) the launcher still runs, or the
    state cannot be read."""
    cg = Path(f"/sys/fs/cgroup/system.slice/{unit}.scope/cgroup.procs")
    try:
        return bool(cg.read_text().strip()) or proc.poll() is None
    except FileNotFoundError:
        return proc.poll() is None
    except OSError:
        return True


def scope_reset(unit: str) -> None:
    try:
        subprocess.run(["sudo", "-n", "systemctl", "reset-failed", unit + ".scope"], timeout=30, capture_output=True)
    except (OSError, subprocess.TimeoutExpired):
        pass


def terminate(unit: str, proc, kill: Callable, alive: Callable, escalate_s: float, errors: list) -> bool:
    """Kill the scope, confirm it is empty, and repeat the kill until escalate_s has passed; each kill call may itself
    block up to 30 s, so the retries are about 5 s apart only when systemctl answers promptly and the total can exceed
    escalate_s by one kill call.  True when confirmed empty."""
    end = time.monotonic() + escalate_s
    while True:
        if not kill(unit, proc):
            errors.append("scope kill not accepted")
        t = time.monotonic() + min(5.0, max(0.0, end - time.monotonic()))
        while time.monotonic() < t:
            if not alive(unit, proc):
                return True
            time.sleep(0.05)
        if not alive(unit, proc):
            return True
        if time.monotonic() >= end:
            errors.append("worker scope still alive after the kill escalation")
            return False


def supervise_rebuild(out_dir: str, second_md5_file: str, dev_md5_file: str, remote: str,
                      launcher: Callable = scope_launcher, kill: Callable = scope_kill, alive: Callable = scope_alive,
                      reset: Callable = scope_reset, free: Callable[[Path], int] = lambda p: shutil.disk_usage(p).free,
                      poll_s: float = 2.0, total_max_s: float = TOTAL_MAX_S, escalate_s: float = 60.0) -> tuple[dict, Path]:
    """The supervised remote rebuild (QMS #125 S3-R1, #125r1): supervise() with the remote-rebuild worker."""
    def argv(inv: str, scratch: Path, wres: Path) -> list:
        return ["remote-rebuild-worker", "--scratch", str(scratch), "--result", str(wres), "--invocation", inv,
                "--drive-md5-second", second_md5_file, "--drive-md5-dev", dev_md5_file, "--remote", remote]
    return supervise(out_dir, argv, "remote_rebuild", "pmb-rebuild", launcher=launcher, kill=kill, alive=alive,
                     reset=reset, free=free, poll_s=poll_s, total_max_s=total_max_s, escalate_s=escalate_s)


def supervise(out_dir: str, worker_argv: Callable[[str, Path, Path], list], file_prefix: str, unit_prefix: str,
              launcher: Callable = scope_launcher, kill: Callable = scope_kill, alive: Callable = scope_alive,
              reset: Callable = scope_reset, free: Callable[[Path], int] = lambda p: shutil.disk_usage(p).free,
              poll_s: float = 2.0, total_max_s: float = TOTAL_MAX_S, escalate_s: float = 60.0,
              scratch_max_b: Optional[int] = None, results: tuple = RESULTS) -> tuple[dict, Path]:
    """QMS #125 S3-R1 (#125r1); also the restore test's supervisor (QMS #127r1 R5).  Runs OUTSIDE the capped worker
    (worker_argv(invocation, scratch, worker result) gives its arguments).  Bounds, in layers: rclone's hard
    --max-transfer cutoffs (the worker's copies together stay within its declared bytes, at most scratch_max_b);
    systemd's RuntimeMaxSec on the worker's scope; and this supervisor, which admits the run with free >= reserve +
    headroom + scratch_max_b and every poll_s checks the disk reserve, the scratch size and its own deadline (polling
    detects, it is not a quota).  On a breach, on any error of its own, or when the worker ends, it confirms the scope
    empty (kill, re-kill until escalate_s, see terminate()).  Only a confirmed-empty scope lets it remove the scratch;
    otherwise the scratch is kept and reported.  The handled paths end in one try/finally that publishes one result
    for this invocation under a unique name OUT/<file_prefix>_<invocation>.json (the worker's own result only when it
    names this invocation, its result is one of `results` and nothing else went wrong); if publishing itself fails,
    the exception propagates and no result path is printed, so the prune stays blocked.  Returns (result, path)."""
    scratch_max_b = SCRATCH_MAX_B if scratch_max_b is None else scratch_max_b
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    inv = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + f"_{os.getpid()}_{secrets.token_hex(4)}"
    scratch, wres = out / f".scratch_{inv}", out / f".worker_{inv}.json"
    final = out / f"{file_prefix}_{inv}.json"
    unit = f"{unit_prefix}-{inv.replace('_', '-')}"
    res, errors, proc, empty = None, [], None, True
    try:
        if free(out) < RESERVE_B + HEADROOM_B + scratch_max_b:
            res = {"result": "aborted", "why": "free space below reserve + headroom + the scratch limit"}
        else:
            scratch.mkdir()
            proc = launcher(unit, worker_argv(inv, scratch, wres))
            empty = False
            deadline = time.monotonic() + total_max_s
            breach = None
            while proc.poll() is None and breach is None:
                if time.monotonic() > deadline:
                    breach = "external deadline"
                elif free(out) < RESERVE_B + HEADROOM_B:
                    breach = "free space below the reserve"
                elif dir_bytes(scratch) > scratch_max_b:
                    breach = "scratch above its limit"
                else:
                    time.sleep(poll_s)
            if breach:
                res = {"result": "aborted", "why": breach}
            else:
                try:
                    w = json.loads(wres.read_text())
                except (OSError, ValueError):
                    w = None
                ok = isinstance(w, dict) and w.get("invocation") == inv and w.get("result") in results
                res = w if ok else {"result": "aborted", "why": f"worker ended (exit {proc.returncode}) without a "
                                                                  "valid result for this invocation"}
    except BaseException as e:  # noqa: BLE001 - every failure of the supervisor itself ends in a published abort
        errors.append(f"supervisor error: {type(e).__name__}: {str(e)[:200]}")
    finally:
        if proc is not None and not empty:
            try:
                empty = (not alive(unit, proc)) or terminate(unit, proc, kill, alive, escalate_s, errors)
            except BaseException as e:  # noqa: BLE001
                errors.append(f"termination error: {type(e).__name__}: {str(e)[:200]}")
                empty = False
            try:
                reset(unit)
            except BaseException as e:  # noqa: BLE001
                errors.append(f"reset error: {type(e).__name__}")
        try:
            if empty and scratch.exists():
                shutil.rmtree(scratch, onerror=lambda f, p, e: errors.append(f"cleanup {p}: {e[1]}"))
                if scratch.exists():
                    errors.append("scratch still present after cleanup")
            elif not empty:
                errors.append(f"scratch kept ({scratch.name}): the worker scope was not confirmed empty")
        except BaseException as e:  # noqa: BLE001
            errors.append(f"cleanup error: {type(e).__name__}: {str(e)[:200]}")
        try:
            if wres.exists():
                wres.unlink()
        except OSError as e:
            errors.append(f"worker result file not removed: {e}")
        if res is None or errors:
            base = res if isinstance(res, dict) else {}
            why = base.get("why")
            why = why if isinstance(why, str) else (json.dumps(why)[:200] if why is not None else None)
            res = {**base, "result": "aborted", "why": "; ".join(filter(None, [why] + errors))[:1000],
                   "errors": errors[:20]}
        res = {**res, "invocation": inv, "supervised_at": time.time()}
        tmp = out / f".{final.name}.tmp"
        tmp.write_text(json.dumps(res, indent=1))
        with open(tmp, "r+b") as fh:
            os.fsync(fh.fileno())
        os.link(tmp, final)
        tmp.unlink()
    return res, final


def current_rebuild(path: Optional[str], now: float) -> Optional[dict]:
    """The result of THIS run's supervised rebuild (QMS #125 S3-R1b): the wrapper passes exactly the file the
    supervisor printed; it must carry an invocation and supervised_at (at most 5 minutes in the future, a clock
    tolerance).  None when unusable."""
    if not path:
        return None
    try:
        r = json.load(open(path))
    except (OSError, ValueError):
        return {"result": "unreadable"}
    if not isinstance(r, dict) or not r.get("invocation") or not isinstance(r.get("supervised_at"), (int, float)):
        return {"result": "not a supervised result"}
    if r["supervised_at"] > now + 300:
        return {"result": "supervised_at in the future"}
    return r


# --------------------------------------------------------------------------------------------------------- prune
class Ledger:
    def __init__(self, path: Path) -> None:
        self.path = path

    def entries(self) -> list:
        if not self.path.exists():
            return []
        out = []
        for ln in open(self.path, encoding="utf-8"):
            try:
                out.append(json.loads(ln))
            except ValueError:
                pass
        return out

    def write(self, rec: dict) -> None:
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())


def prune(ns_dir: str, second_md5_file: str, dev_md5_file: str, rebuild_result: Optional[str], ledger_path: str,
          delete: bool = False, now: Optional[float] = None, emit: Callable[[str], None] = print,
          canary: Optional[str] = None, seals_dir: Optional[str] = None) -> dict:
    """canary (QMS #127r1 R6 step 3): only the full chunk `<session dir>/<pmb gz>` is considered, only by the reference
    pair rule (1)-(4), and nothing else (no fallback, no reference-pair cleanup) is touched."""
    now = time.time() if now is None else now
    ns = Path(ns_dir)
    second, dev = read_md5_list(second_md5_file), read_md5_list(dev_md5_file)
    led = Ledger(Path(ledger_path))
    intents = {e["file"] for e in led.entries() if e.get("action") == "intent_delete"}
    summary = {"deleted": 0, "would_delete": 0, "kept": 0, "fallback_deleted": 0, "refs_deleted": 0,
               "dry_run": not delete, **({"canary": canary, "canary_found": False} if canary else {})}
    lr = current_rebuild(rebuild_result, now)                   # THIS run's supervised result only (QMS #125)
    rebuild_ok = (bool(lr) and lr.get("result") == "pass"
                  and now - float(lr.get("supervised_at", 0)) <= REBUILD_CURRENT_S)
    summary["remote_rebuild"] = {k: (lr or {}).get(k) for k in ("invocation", "result", "pair", "why")}

    def sealed(name: str) -> bool:                             # (5) the chunk's day seal is published (QMS #128 R2)
        day = (hour_of(name) or "")[:8]
        p = Path(seals_dir) / f"{day}.json" if seals_dir and day else None
        return bool(p) and p.is_file() and second.get(f"seal/{day}.json") == md5_file(p)

    def on_drive(sd: Path, name: str, md5_list: dict = second) -> bool:
        p = sd / name
        return p.is_file() and md5_list.get(f"{sd.name}/{name}") == md5_file(p)

    def remove(sd: Path, name: str, why: str, extra: dict) -> bool:
        rec = {"file": f"{sd.name}/{name}", "why": why, **extra}
        if not delete:
            emit(json.dumps({"would_delete": rec["file"], "why": why}))
            return False
        led.write({"action": "intent_delete", "at": time.time(), **rec})      # BEFORE the unlink (QMS #124)
        (sd / name).unlink()
        led.write({"action": "deleted", "at": time.time(), "file": rec["file"]})
        emit(json.dumps({"deleted": rec["file"], "why": why}))
        return True

    for sd in pmb_ref.sessions(ns):
        names = set(os.listdir(sd))
        for n in sorted(names):
            if not (n.startswith("pmb_") and n.endswith(".manifest.json")) or ".ref." in n:
                continue
            stem = n[:-len(".manifest.json")]
            gz = stem + ".jsonl.gz"
            if canary is not None and f"{sd.name}/{gz}" != canary:
                continue
            if canary is not None:
                summary["canary_found"] = True
            try:
                m = json.load(open(sd / n))
            except (OSError, ValueError):
                emit(json.dumps({"keep": f"{sd.name}/{n}", "why": "unreadable source manifest"}))
                summary["kept"] += 1
                continue
            m["_dir"] = str(sd)
            if gz not in names:                                # interrupted deletion: gz gone, manifest left
                if f"{sd.name}/{gz}" in intents and on_drive(sd, n):
                    remove(sd, n, "complete an interrupted deletion (ledger intent present)", {})
                else:
                    emit(json.dumps({"keep": f"{sd.name}/{n}", "why": "gz missing without a ledger intent"}))
                    summary["kept"] += 1
                continue
            age = now - float(m.get("last_recv_wall", now))
            rm, complete = ref_state(sd, m) if m.get("status") == "complete" else (None, False)
            if complete:
                body, man = pmb_ref.ref_paths(m)
                c2 = on_drive(sd, body.name) and on_drive(sd, man.name) and on_drive(sd, n)
                c3 = all(dev.get(f"{w['session']}/{w['gz']}") == w["md5"] for w in rm["witnesses"])
                c5 = sealed(gz)
                if c2 and c3 and rebuild_ok and c5:
                    extra = {"gz_sha256": m["gz_sha256"], "raw_sha256": m["raw_sha256"], "ref_sha256": rm["ref"]["sha256"]}
                    if remove(sd, gz, "reference pair and witnesses verified on Drive", extra):
                        remove(sd, n, "source manifest on Drive; its chunk deleted", {})
                        summary["deleted"] += 1
                    else:
                        summary["would_delete"] += 1
                else:
                    emit(json.dumps({"keep": f"{sd.name}/{gz}", "drive_refs": c2, "drive_witnesses": c3,
                                     "remote_rebuild_ok": rebuild_ok, "day_sealed": c5}))
                    summary["kept"] += 1
            elif (canary is None and age >= RETAIN_S + FALLBACK_AFTER_S and on_drive(sd, gz) and on_drive(sd, n)
                  and sealed(gz)):
                if remove(sd, gz, "fallback: the full chunk is on Drive", {"gz_sha256": m.get("gz_sha256")}):
                    remove(sd, n, "fallback: its manifest is on Drive", {})
                    summary["fallback_deleted"] += 1
                else:
                    summary["would_delete"] += 1
            else:
                summary["kept"] += 1
        if canary is not None:
            continue
        names = set(os.listdir(sd))
        for n in sorted(names):                                # local reference pairs whose source is gone
            if not n.endswith(".ref.manifest.json"):
                continue
            stem = n[:-len(".ref.manifest.json")]
            if stem + ".manifest.json" in names or stem + ".jsonl.gz" in names:
                continue
            body = stem + ".ref.gz"
            if (now - (sd / n).stat().st_mtime >= RETAIN_S and body in names and on_drive(sd, n)
                    and on_drive(sd, body)):
                if remove(sd, body, "reference pair on Drive; source deleted", {}):
                    remove(sd, n, "reference pair on Drive; source deleted", {})
                    summary["refs_deleted"] += 1
    return summary


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["uploads", "supervise-rebuild", "remote-rebuild-worker", "prune"])
    ap.add_argument("ns_dir", nargs="?")
    ap.add_argument("out", nargs="?")
    ap.add_argument("--drive-md5-second")
    ap.add_argument("--drive-md5-dev")
    ap.add_argument("--remote", default="drive:Recorder v4 raw")
    ap.add_argument("--scratch")
    ap.add_argument("--result")
    ap.add_argument("--invocation")
    ap.add_argument("--rebuild-result")
    ap.add_argument("--ledger")
    ap.add_argument("--delete", action="store_true")
    ap.add_argument("--enable-flag")
    ap.add_argument("--seals", help="the namespace's seal directory (QMS #128 R2)")
    ap.add_argument("--canary", help="<session dir>/<pmb gz>: delete only this full chunk (by hand; no enable flag)")
    a = ap.parse_args()
    if a.cmd == "uploads":
        print("\n".join(uploads(a.ns_dir)))
        sys.exit(0)
    if a.cmd == "remote-rebuild-worker":
        r = remote_rebuild_worker(Path(a.scratch), Path(a.result), a.invocation, a.drive_md5_second, a.drive_md5_dev,
                                  a.remote)
        sys.exit(0 if r["result"] in ("pass", "no_candidate") else 2)
    if a.cmd == "supervise-rebuild":
        r, path = supervise_rebuild(a.out, a.drive_md5_second, a.drive_md5_dev, a.remote)
        print(json.dumps({k: r.get(k) for k in ("invocation", "result", "pair", "why")}))
        print(path)                                           # last line: this run's result file
        sys.exit(0 if r["result"] in ("pass", "no_candidate") else 2)
    if a.delete and not a.canary and not (a.enable_flag and Path(a.enable_flag).exists()):
        print(json.dumps({"error": "--delete requires an existing --enable-flag file (or --canary)"}))
        sys.exit(1)
    s = prune(a.ns_dir, a.drive_md5_second, a.drive_md5_dev, a.rebuild_result, a.ledger, delete=a.delete,
              canary=a.canary, seals_dir=a.seals)
    print(json.dumps(s))
    sys.exit(1 if a.canary and not (s["canary_found"] and s["deleted"] + s["would_delete"] == 1) else 0)
