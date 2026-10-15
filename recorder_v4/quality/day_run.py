"""day_run.py -- part 1 for one UTC day: copy the day from the Drive folder, build G10 views, run segments.py.

For day D it takes, per recorder session, every chunk file of the hours D-1 23 .. D+1 00 (the day plus one context
hour on each side) from the Drive namespace folder (e.g. G:/Meine Ablage/Recorder v4 raw/dev), the session manifest
and the market registry from the first state snapshot after the day, and then:
  1. G10 views (book_verify loads its view into memory): 3-hour views stepping 2 hours, plus one covering
     D 22 .. D+1 00, so that every window's [w-180 s, w+930 s] lies fully inside at least one view; each view is
     a directory of hard links, verified by g10_bound.py and bound to its files;
  2. segments.py on the whole day view with --day D and every view's evidence.
Ready only when the hour after the last context hour exists on Drive for every stream (so D+1 00 is complete).

Usage:  python day_run.py PACKAGE_DIR DRIVE_NAMESPACE_DIR YYYYMMDD WORK_DIR OUT_DIR [--workers 3] [--keep]
                         [--stage all|fetch|process]
  (On this workstation the Drive mount is visible to the user's shell only, so `fetch` runs there and `process`
  can run detached.)
Exit 0 = OK; 2 = segments FAILED; 3 = not ready; 1 = error.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME_RE = re.compile(r"^(?P<st>[a-z]+)_(?P<s>.+?)_(?P<h>\d{10})_(?P<p>\d{3})\.")
REQUIRED = ("pm", "spot", "ref", "meta", "outcome", "ctrl", "book")


def hours_of(day: dt.datetime) -> list[str]:
    return [(day + dt.timedelta(hours=k)).strftime("%Y%m%d%H") for k in range(-1, 25)]


def log(msg: str) -> None:
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def g10_views(day: dt.datetime) -> list[list[str]]:
    starts = list(range(-1, 22, 2)) + [22]
    return [[(day + dt.timedelta(hours=s + k)).strftime("%Y%m%d%H") for k in range(3) if s + k <= 24]
            for s in starts]


def fetch(a, day: dt.datetime, work_day: Path, out: Path) -> int:
    """Copy the day's chunks, the session manifests and the registry from the Drive folder; record what was taken."""
    need = set(hours_of(day))
    after = (day + dt.timedelta(hours=25)).strftime("%Y%m%d%H")
    ns = Path(a.drive_ns)
    sessions = {}
    for sd in sorted(ns.glob("session_*")):
        names = os.listdir(sd)
        mine = [n for n in names if (m := NAME_RE.match(n)) and m["h"] in need]
        if mine:
            sessions[sd.name] = {"dir": sd, "files": sorted(mine),
                                 "after": {NAME_RE.match(n)["st"] for n in names
                                           if (m := NAME_RE.match(n)) and m["h"] == after}}
    if not sessions:
        log(f"no chunk of {a.day} in {ns}")
        return 3
    last = sorted(sessions)[-1]
    missing_after = [s for s in REQUIRED if s not in sessions[last]["after"]]
    if missing_after:
        log(f"not ready: hour {after} not yet on Drive for {missing_after} (D+1 00 may be incomplete)")
        return 3
    states = sorted(p.name for p in (ns / "state").iterdir()
                    if p.name >= (day + dt.timedelta(days=1)).strftime("%Y%m%d"))
    if not states:
        log("not ready: no state snapshot after the day")
        return 3
    out.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(ns / "state" / states[0] / "market_registry.json", out / "market_registry.json")
    for sname, info in sessions.items():
        work = work_day / sname
        work.mkdir(parents=True, exist_ok=True)
        sm = next((ns / "state" / st / f"{sname}.session_manifest.json"
                   for st in [states[0]] + sorted(p.name for p in (ns / "state").iterdir())
                   if (ns / "state" / st / f"{sname}.session_manifest.json").exists()), None)
        if sm is None:
            log(f"{sname}: no session manifest in any state snapshot")
            return 1
        shutil.copyfile(sm, work / "session_manifest.json")
        t0, size = time.time(), 0
        for n in info["files"]:
            if not (work / n).exists():
                shutil.copyfile(info["dir"] / n, work / (n + ".tmp"))      # never leave a truncated copy under its name
                os.replace(work / (n + ".tmp"), work / n)
            size += (work / n).stat().st_size
        log(f"{sname}: copied {len(info['files'])} files, {size / 1e9:.2f} GB in {time.time() - t0:.0f} s")
    (work_day / "fetch.json").write_text(json.dumps({
        "day": a.day, "drive_ns": str(ns), "state": states[0], "fetched_unix": time.time(),
        "sessions": {k: {"files": v["files"]} for k, v in sessions.items()}}, indent=1), encoding="utf-8")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("package")
    ap.add_argument("drive_ns")
    ap.add_argument("day")
    ap.add_argument("work")
    ap.add_argument("out")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--stage", choices=("all", "fetch", "process"), default="all",
                    help="fetch needs the Drive folder; process needs only the local copies")
    a = ap.parse_args(argv)
    day = dt.datetime.strptime(a.day, "%Y%m%d").replace(tzinfo=dt.timezone.utc)
    work_day, out = Path(a.work) / a.day, Path(a.out) / a.day
    if a.stage in ("all", "fetch"):
        rc = fetch(a, day, work_day, out)
        if rc or a.stage == "fetch":
            return rc
    fj = json.loads((work_day / "fetch.json").read_text(encoding="utf-8"))
    rc_all = 0
    for sname, info in fj["sessions"].items():
        sid = sname[len("session_"):]
        work = work_day / sname
        # ---- G10 views (hard links)
        jobs = []
        for hs in g10_views(day):
            files = [n for n in info["files"] if NAME_RE.match(n)["h"] in hs]
            if not files:
                continue
            vd = work.parent / f"g10_{sname}_{hs[0]}_{hs[-1]}" / sname
            vd.mkdir(parents=True, exist_ok=True)
            for n in files + ["session_manifest.json"]:
                if not (vd / n).exists():
                    os.link(work / n, vd / n)
            jobs.append((hs, vd, out / f"g10_{sid}_{hs[0]}_{hs[-1]}.json"))

        def g10(job):
            hs, vd, dest = job
            if dest.exists():
                return dest, 0, "kept"
            t = time.time()
            r = subprocess.run([sys.executable, "-I", str(HERE / "g10_bound.py"), a.package, str(vd), str(dest)],
                               capture_output=True, text=True)
            return dest, r.returncode, f"{time.time() - t:.0f} s {r.stdout.strip()[-200:]} {r.stderr.strip()[-300:]}"

        with cf.ThreadPoolExecutor(max_workers=a.workers) as ex:
            for dest, rc, msg in ex.map(g10, jobs):
                log(f"G10 {dest.name}: exit {rc} {msg}")
                if rc != 0:
                    rc_all = 1
        # ---- segments on the whole day
        t = time.time()
        r = subprocess.run([sys.executable, "-I", str(HERE / "segments.py"), a.package, str(work),
                            str(out / "market_registry.json"), str(out / f"segments_{a.day}_{sid}"), "--day", a.day]
                           + sum((["--g10-evidence", str(j[2])] for j in jobs if j[2].exists()), []),
                           capture_output=True, text=True)
        (out / f"segments_{a.day}_{sid}.log").write_text(r.stdout + r.stderr, encoding="utf-8")
        log(f"segments {sname}: exit {r.returncode} in {time.time() - t:.0f} s; "
            f"{[x for x in r.stdout.splitlines() if x.startswith(('status', 'totals'))]}")
        if r.returncode == 2:
            rc_all = max(rc_all, 2)
        elif r.returncode != 0:
            rc_all = 1
        if not a.keep:                                  # this session's copies and its G10 link views only
            for j in jobs:
                shutil.rmtree(j[1].parent, ignore_errors=True)
            shutil.rmtree(work, ignore_errors=True)
    return rc_all


if __name__ == "__main__":
    sys.exit(main())
