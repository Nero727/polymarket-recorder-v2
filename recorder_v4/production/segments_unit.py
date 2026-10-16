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
RUN_MAX_S -- falls before the next 00:00 UTC; this is checked immediately before each launch.  The command line (the
production path) requires such a capped launcher; the function also accepts none, for tests only.
Provenance: every chunk of the view (name, gz_sha256 from its manifest), segments.py's own `inputs` (package and tool
sha256), this wrapper's sha256, the registry sha256, the limits and the arguments.
Output: OUT_DIR/<session>/segments_<session>_<H>.json (+ segments.py's segments file), written once.

Usage: segments_unit.py RAW_NS_DIR YYYYMMDDHH OUT_DIR PACKAGE_DIR SEGMENTS_PY [--registry FILE]
Exit 0 = written or present for every session, 3 = not ready, 1 = error.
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
MAINT_END_HOUR = 3                                  # 00:00-02:59 UTC: the nightly sync, seals, stage 3 (QMS #130 Q130-2)


def launch_allowed(now: float) -> bool:
    """A validation may start only outside the maintenance window and only if its enforced end (RUN_MAX_S, the
    scope's RuntimeMaxSec) plus a margin lies before the next 00:00 UTC."""
    t = time.gmtime(now)
    if t.tm_hour < MAINT_END_HOUR:
        return False
    midnight = calendar.timegm((t.tm_year, t.tm_mon, t.tm_mday, 0, 0, 0)) + 86400
    return now + RUN_MAX_S + 120 <= midnight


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


def unit(sd: Path, hour: str, out_dir: Path, package: str, segments_py: str, registry: Optional[str],
         run=subprocess.run, now: Optional[float] = None, prefix: Optional[list] = None,
         clock: Optional[callable] = None) -> str:
    """prefix: the capped launcher put before segments.py (segments_hourly.sh: a systemd scope with MemoryMax,
    CPUQuota and RuntimeMaxSec), so a killed or failed segments.py still leaves this unit able to record it."""
    now = time.time() if now is None else now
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
                                                "limits": "scope MemoryMax 400M, CPUQuota 50 %, nice 19, idle I/O "
                                                          "(set by segments_hourly.sh)", "run_max_s": RUN_MAX_S},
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
    if prefix and f"RuntimeMaxSec={RUN_MAX_S}" not in prefix:
        raise ValueError(f"the launcher must cap the run with RuntimeMaxSec={RUN_MAX_S}")
    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="segview_", dir=str(out_dir)) as tmp:
        view = Path(tmp) / sd.name
        view.mkdir()
        for x in (hb, h, ha):
            for n in by_hour[x]:
                os.symlink(sd / n, view / n)
        if (sd / "session_manifest.json").exists():
            os.symlink(sd / "session_manifest.json", view / "session_manifest.json")
        out_prefix = Path(tmp) / "out"
        cmd = list(prefix or []) + [sys.executable, "-I", segments_py, package, str(view), registry or "",
                                    str(out_prefix)]
        if not launch_allowed(time.time() if clock is None else clock()):  # immediately before launch (#130r1 N1)
            return "deferred"                                               # (the view is removed with tmp)
        try:
            p = run(cmd, capture_output=True, timeout=RUN_MAX_S + 300)  # the scope's RuntimeMaxSec ends it first
            rc, err = p.returncode, (p.stderr or b"")[-500:].decode("utf-8", "replace")
        except subprocess.TimeoutExpired:
            rc, err = None, "timeout"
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
    ap.add_argument("--prefix", required=True, help="the capped launcher before segments.py (space separated); it "
                                                    f"must contain RuntimeMaxSec={RUN_MAX_S} (#130r1 N1)")
    a = ap.parse_args()
    if f"RuntimeMaxSec={RUN_MAX_S}" not in a.prefix.split():
        print(f"segments {a.hour}: ERROR the launcher must cap the run with RuntimeMaxSec={RUN_MAX_S}")
        sys.exit(1)
    rc = 0
    try:
        for sd in sorted(Path(a.raw_ns_dir).glob("session_*")):
            if sd.is_dir() and any((FILE_RE.match(n) and FILE_RE.match(n).group("hour") == a.hour)
                                   for n in os.listdir(sd)):
                st = unit(sd, a.hour, Path(a.out_dir), a.package, a.segments_py, a.registry,
                          prefix=a.prefix.split())
                print(f"segments {sd.name} {a.hour}: {st}")
                rc = max(rc, 3 if st in ("not_ready", "deferred") else 0)
    except Exception as e:  # noqa: BLE001
        print(f"segments {a.hour}: ERROR {type(e).__name__}: {e}")
        rc = 1
    sys.exit(rc)
