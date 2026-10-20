"""g10_profile.py -- a one-off memory profile of the G10 stage (g10_bound.py) on one hour's view (Astra #156 Q1:
profile under the limits before redesigning).  Read-only on the raw tree; writes only into OUT_DIR.

It builds the hour's view like segments_unit.py (symlinks to the session's chunks of H-1, H and H+1 and the session
manifest, in OUT_DIR/view), starts tracemalloc (1 frame), and a thread that every PERIOD_S seconds appends to
OUT_DIR/profile.jsonl (fsync) the process's RSS, tracemalloc's current and peak totals and the top TOP allocation
sites by size, then runs g10_bound.main on the view.  Run it in the G10 stage's own scope (500 MiB, no swap, half a
core, nice 19) under the worker's heavy lock, so it never runs beside a worker stage; if the scope kills it, the
profile lines written so far show what grew.
Usage: g10_profile.py G10_BOUND_PY PACKAGE_DIR SESSION_DIR HOUR OUT_DIR
"""
import json
import os
import re
import sys
import threading
import time
import tracemalloc
from pathlib import Path

PERIOD_S, TOP = 20.0, 15
FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")


def hour_add(h: str, k: int) -> str:
    import calendar
    return time.strftime("%Y%m%d%H", time.gmtime(calendar.timegm(time.strptime(h, "%Y%m%d%H")) + 3600 * k))


def build_view(sd: Path, hour: str, view: Path) -> int:
    view.mkdir(parents=True)
    hours = {hour_add(hour, -1), hour, hour_add(hour, 1)}
    n = 0
    for name in sorted(os.listdir(sd)):
        m = FILE_RE.match(name)
        if m and m.group("hour") in hours and m.group("rest") in ("jsonl.gz", "manifest.json"):
            os.symlink(sd / name, view / name)
            n += 1
    if (sd / "session_manifest.json").exists():
        os.symlink(sd / "session_manifest.json", view / "session_manifest.json")
    return n


def rss_kib() -> int:
    for ln in open("/proc/self/status"):
        if ln.startswith("VmRSS:"):
            return int(ln.split()[1])
    return -1


def reporter(out: Path, stop: threading.Event, t0: float) -> None:
    with open(out, "a") as fh:
        while not stop.wait(PERIOD_S):
            cur, peak = tracemalloc.get_traced_memory()
            top = tracemalloc.take_snapshot().statistics("lineno")[:TOP]
            fh.write(json.dumps({"s": round(time.monotonic() - t0, 1), "rss_mib": round(rss_kib() / 1024, 1),
                                 "traced_mib": round(cur / 2**20, 1), "traced_peak_mib": round(peak / 2**20, 1),
                                 "top": [[str(x.traceback[0]), round(x.size / 2**20, 2), x.count] for x in top]}) + "\n")
            fh.flush()
            os.fsync(fh.fileno())


def main(argv: list) -> int:
    g10_py, package, session_dir, hour, out_dir = argv
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    n = build_view(Path(session_dir), hour, out / "view")
    (out / "profile.jsonl").write_text(json.dumps({"view_files": n, "hour": hour, "session": Path(session_dir).name})
                                       + "\n")
    sys.path.insert(0, str(Path(g10_py).resolve().parent))
    import importlib.util
    spec = importlib.util.spec_from_file_location("g10_bound", g10_py)
    g10 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(g10)
    tracemalloc.start(1)
    stop, t0 = threading.Event(), time.monotonic()
    th = threading.Thread(target=reporter, args=(out / "profile.jsonl", stop, t0), daemon=True)
    th.start()
    rc = g10.main([package, str(out / "view"), str(out / "g10.json")])
    stop.set()
    th.join(timeout=60)
    with open(out / "profile.jsonl", "a") as fh:
        cur, peak = tracemalloc.get_traced_memory()
        fh.write(json.dumps({"done_s": round(time.monotonic() - t0, 1), "rc": rc, "rss_mib": round(rss_kib() / 1024, 1),
                             "traced_peak_mib": round(peak / 2**20, 1)}) + "\n")
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
