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
files) in its own named scope (G10_CAP_MIB, no swap, half a core, G10_MAX_S), then segments.py in its own named scope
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

Usage: segments_unit.py RAW_NS_DIR YYYYMMDDHH OUT_DIR PACKAGE_DIR SEGMENTS_PY [--registry FILE] [--g10 G10_BOUND_PY]
Exit 0 = written or present for every session, 3 = not ready or deferred, 1 = error.
"""
from __future__ import annotations

import calendar
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Optional

FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")
RUN_MAX_S = 2400                                    # segments.py measured 16 min wall for a 3-hour view at half a core
G10_MAX_S = 1800                                    # g10_bound.py measured 6.6 min CPU for a 3-hour view (one core)
SEG_CAP_MIB, G10_CAP_MIB = 400, 500                 # segments.py 220 MB, g10_bound.py 426 MB measured peaks
HOST_RESERVE_MIB = 300                              # the host and the small hourly jobs (QMS #133 R1)
PSI_LIMIT = 5.0                                     # the recorder's memory PSI "some avg10" (%) that stops a stage (R2)
OLD_HOUR_S = 18 * 3600                              # after this, an hour runs without G10 rather than wait longer
MAINT_END_HOUR = 3                                  # 00:00-02:59 UTC: the nightly sync, seals, stage 3 (QMS #130 Q130-2)
CG = Path("/sys/fs/cgroup/system.slice")


def launch_allowed(now: float, need_s: int = RUN_MAX_S) -> bool:
    """A validation may start only outside the maintenance window and only if its enforced end (the scopes'
    RuntimeMaxSec, need_s in total) plus a margin lies before the next 00:00 UTC."""
    t = time.gmtime(now)
    if t.tm_hour < MAINT_END_HOUR:
        return False
    midnight = calendar.timegm((t.tm_year, t.tm_mon, t.tm_mday, 0, 0, 0)) + 86400
    return now + need_s + 120 <= midnight


class Memory:
    """The host's and the recorders' memory, from /proc/meminfo and the cgroup files (MiB; QMS #133 R1, R2)."""

    def __init__(self, meminfo: Path = Path("/proc/meminfo"), cg: Path = CG) -> None:
        self.meminfo, self.cg = meminfo, cg

    def available(self) -> int:
        for ln in self.meminfo.read_text().splitlines():
            if ln.startswith("MemAvailable:"):
                return int(ln.split()[1]) // 1024
        raise ValueError("no MemAvailable")

    def headroom(self, d: Path) -> int:
        """cap - current of a cgroup (0 when uncapped or unreadable: an uncapped group cannot be budgeted here)."""
        try:
            mx = (d / "memory.max").read_text().strip()
            cur = int((d / "memory.current").read_text())
        except (OSError, ValueError):
            return 0
        return max(0, int(mx) - cur) >> 20 if mx.isdigit() else 0

    def need(self, cap_mib: int) -> dict:
        rec = self.headroom(self.cg / "recorder_v4.service")
        aux = self.headroom(self.cg / "recorder_v4_aux.service")
        scopes = sum(self.headroom(d) for d in self.cg.glob("*.scope"))
        need = cap_mib + rec + aux + scopes + HOST_RESERVE_MIB
        return {"available_mib": self.available(), "need_mib": need, "stage_cap_mib": cap_mib,
                "recorder_headroom_mib": rec, "aux_headroom_mib": aux, "running_scopes_headroom_mib": scopes,
                "host_reserve_mib": HOST_RESERVE_MIB}

    def pressure(self) -> Optional[str]:
        a = self.available()
        if a < HOST_RESERVE_MIB:
            return f"MemAvailable {a} MiB below the {HOST_RESERVE_MIB} MiB reserve"
        try:
            for ln in (self.cg / "recorder_v4.service" / "memory.pressure").read_text().splitlines():
                if ln.startswith("some "):
                    v = float(dict(x.split("=") for x in ln.split()[1:])["avg10"])
                    if v >= PSI_LIMIT:
                        return f"recorder memory pressure some avg10 {v} % >= {PSI_LIMIT} %"
        except (OSError, ValueError, KeyError):
            pass
        return None


def scope_cmd(name: str, cap_mib: int, max_s: int) -> list:
    """A named, capped transient scope for one stage (it can be killed by name)."""
    return ["sudo", "-n", "systemd-run", "--quiet", "--scope", "--unit", name, "-p", f"MemoryMax={cap_mib}M",
            "-p", "MemorySwapMax=0", "-p", "CPUQuota=50%", "-p", f"RuntimeMaxSec={max_s}",
            "sudo", "-n", "-u", "ubuntu", "nice", "-n", "19", "ionice", "-c3"]


def scope_kill(name: str) -> None:
    subprocess.run(["sudo", "-n", "systemctl", "kill", "--signal=KILL", name + ".scope"], capture_output=True,
                   timeout=30)


def run_watched(cmd: list, name: str, max_s: int, mem: "Memory", kill=scope_kill, poll_s: float = 2.0) -> tuple:
    """(exit code or None, stderr tail, pressure reason or None): the stage is polled every poll_s and killed at once
    on memory pressure (QMS #133 R2); RuntimeMaxSec ends it first, max_s + 300 s is a backstop."""
    errf = tempfile.TemporaryFile()                  # a file, not a pipe: a chatty stage can never block on it
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=errf)
    end, why = time.monotonic() + max_s + 300, None
    while p.poll() is None:
        why = why or mem.pressure()
        if why or time.monotonic() > end:
            kill(name)
            p.kill()
            p.wait()
            break
        time.sleep(poll_s)
    errf.seek(0)
    err = errf.read()[-500:].decode("utf-8", "replace")
    errf.close()
    return (None if why else p.returncode), err, why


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


def unit(sd: Path, hour: str, out_dir: Path, package: str, segments_py: str, registry: Optional[str],
         now: Optional[float] = None, clock: Optional[callable] = None, g10_py: Optional[str] = None,
         mem: Optional[Memory] = None, launcher=scope_cmd, runner=run_watched) -> str:
    """launcher(name, cap_mib, max_s) gives the capped scope put before each stage (systemd in production), so a
    killed or failed stage still leaves this unit able to record it; runner watches a stage for memory pressure."""
    now = time.time() if now is None else now
    mem = Memory() if mem is None else mem
    clock = time.time if clock is None else clock
    sid = sd.name[len("session_"):]
    dest = out_dir / sd.name / f"segments_{sid}_{hour}.json"
    if dest.exists():
        return "exists"
    hb, h, ha = hours_around(hour)
    h0 = calendar.timegm(time.strptime(hour, "%Y%m%d%H"))
    if now < h0 + 2 * 3600 + 120:
        return "not_ready"
    names = sorted(os.listdir(sd))
    by_hour = {x: [] for x in (hb, h, ha)}
    for n in names:
        m = FILE_RE.match(n)
        if m and m.group("hour") in by_hour:
            if m.group("rest").endswith("jsonl.part"):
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
        return res["status"]
    g10_off = out_dir / "G10_OFF"
    use_g10 = bool(g10_py) and not g10_off.exists()
    res["g10"] = {"enabled": use_g10, "off_reason": (g10_off.read_text()[:300] if g10_off.exists() else None)}
    old = now - (h0 + 3600) > OLD_HOUR_S
    if not launch_allowed(clock(), RUN_MAX_S + (G10_MAX_S if use_g10 else 0)):
        return "deferred"
    if use_g10:
        adm = mem.need(max(G10_CAP_MIB, SEG_CAP_MIB))
        res["g10"]["admission"] = adm
        if adm["available_mib"] < adm["need_mib"]:
            if not old:
                return "deferred"                                 # retried later (QMS #133 R1)
            use_g10 = False
            res["g10"]["status"] = "G10 deferred: memory"
    out_dir.mkdir(parents=True, exist_ok=True)
    tag = f"{sid.split('_')[-1]}-{hour}-{int(time.time())}"   # unique per launch: a killed scope may linger, failed
    with tempfile.TemporaryDirectory(prefix="segview_", dir=str(out_dir)) as tmp:
        view = Path(tmp) / sd.name
        view.mkdir()
        for x in (hb, h, ha):
            for n in by_hour[x]:
                os.symlink(sd / n, view / n)
        if (sd / "session_manifest.json").exists():
            os.symlink(sd / "session_manifest.json", view / "session_manifest.json")
        evidence = Path(tmp) / "g10.json"                        # this run's own file: never stale evidence
        why = mem.pressure()
        if why:                                                  # already under pressure: nothing starts (#133 R2)
            off(g10_off, why, hour)
            return "deferred"
        if use_g10:
            name = f"rv4-g10-{tag}"
            rc, err, why = runner(launcher(name, G10_CAP_MIB, G10_MAX_S) +
                                  [sys.executable, "-I", g10_py, package, str(view), str(evidence)],
                                  name, G10_MAX_S, mem)
            if why:
                off(g10_off, why, hour)
                return "deferred"
            if rc == 0 and evidence.is_file():
                res["g10"]["status"] = "evidence used"
            else:
                res["g10"].update(status=f"G10 run failed: {rc}", error=err[-300:])
                evidence.unlink(missing_ok=True)
        elif g10_py and "status" not in res["g10"]:
            res["g10"]["status"] = "G10 off (fallback C)" if g10_off.exists() else "G10 not run"
        adm = mem.need(SEG_CAP_MIB)
        res["admission"] = adm
        if adm["available_mib"] < adm["need_mib"] and not old:
            return "deferred"
        if not launch_allowed(clock(), RUN_MAX_S):          # immediately before this launch (#130r1 N1)
            return "deferred"
        out_prefix = Path(tmp) / "out"
        name = f"rv4-seg-{tag}"
        cmd = launcher(name, SEG_CAP_MIB, RUN_MAX_S) + [sys.executable, "-I", segments_py, package, str(view),
                                                         registry or "", str(out_prefix)]
        if evidence.is_file():
            cmd += ["--g10-evidence", str(evidence)]
            target = out_dir / sd.name / f"segments_{sid}_{hour}.g10.json"
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(evidence, target)
            res["g10"]["evidence_file"] = {"file": target.name, "sha256": sha256_file(target)}
        rc, err, why = runner(cmd, name, RUN_MAX_S, mem)
        if why:
            off(g10_off, why, hour)
            return "deferred"
        seg = None
        try:
            seg = json.loads(Path(str(out_prefix) + ".json").read_text())
        except (OSError, ValueError):
            pass
        res["segments_exit"] = rc
        if rc != 0 or not isinstance(seg, dict):
            res["status"] = "unvalidated"
            res["segments_error"] = err
            res["windows"] = [{"window_ts": w, "status": "unvalidated", "reason": "run failed"} for w in windows]
            write_once(dest, res)
            return res["status"]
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
                res["windows"].append({"window_ts": w, "status": "validated", **x})
        sf = (seg.get("outputs") or {}).get("segments_file")
        if sf and (Path(tmp) / sf).exists():
            (out_dir / sd.name).mkdir(parents=True, exist_ok=True)
            target = out_dir / sd.name / f"segments_{sid}_{hour}.segments.jsonl.gz"
            shutil.copyfile(Path(tmp) / sf, target)
            res["segments_file"] = {"file": target.name, "sha256": sha256_file(target)}
    res["status"] = "validated" if all(w["status"] == "validated" for w in res["windows"]) else "partly_unvalidated"
    write_once(dest, res)
    return res["status"]


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_ns_dir")
    ap.add_argument("hour")
    ap.add_argument("out_dir")
    ap.add_argument("package")
    ap.add_argument("segments_py")
    ap.add_argument("--registry")
    ap.add_argument("--g10", help="g10_bound.py: run G10 on the same view first (QMS #133)")
    a = ap.parse_args()
    rc = 0
    try:
        for sd in sorted(Path(a.raw_ns_dir).glob("session_*")):
            if sd.is_dir() and any((FILE_RE.match(n) and FILE_RE.match(n).group("hour") == a.hour)
                                   for n in os.listdir(sd)):
                st = unit(sd, a.hour, Path(a.out_dir), a.package, a.segments_py, a.registry, g10_py=a.g10)
                print(f"segments {sd.name} {a.hour}: {st}")
                rc = max(rc, 3 if st in ("not_ready", "deferred") else 0)
    except Exception as e:  # noqa: BLE001
        print(f"segments {a.hour}: ERROR {type(e).__name__}: {e}")
        rc = 1
    sys.exit(rc)
