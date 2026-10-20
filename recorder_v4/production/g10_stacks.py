"""g10_stacks.py -- a one-off CPU profile of the G10 stage (g10_bound.py) on one hour's view, by stack sampling (the
first production run on the lean package, hour 2026102015, reached RuntimeMaxSec 1800 at the 50% CPU quota).
Read-only on the raw tree; writes only into OUT_DIR.

It builds the hour's view like segments_unit.py (g10_profile.build_view).  A thread records the main thread's stack
every PERIOD_S; the inclusive (each function once per sample) and exclusive (innermost frame) counts are written to
OUT_DIR/stacks.json every FLUSH_S and at the end, with the process CPU and wall seconds.  The sampler's own overhead is
one short GIL hold per period.  Then it runs g10_bound.main on the view with PACKAGE_DIR.  Run it in the G10 stage's
scope (500 MiB, no swap, half a core, nice 19) under the worker's heavy lock, with a RuntimeMaxSec long enough to
complete.
Usage: g10_stacks.py PACKAGE_DIR SESSION_DIR HOUR OUT_DIR
"""
import collections
import json
import os
import sys
import threading
import time
from pathlib import Path

PERIOD_S, FLUSH_S, DEPTH = 0.05, 60.0, 40
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


def label(code) -> str:
    return f"{Path(code.co_filename).name}:{code.co_name}:{code.co_firstlineno}"


def main(argv: list) -> int:
    package, session_dir, hour, out_dir = argv
    import g10_profile
    import g10_bound
    out = Path(out_dir)
    out.mkdir(parents=True)
    n_files = g10_profile.build_view(Path(session_dir), hour, out / "view")
    target = threading.main_thread().ident
    incl, excl = collections.Counter(), collections.Counter()
    state = {"samples": 0, "rc": None, "done": False}
    stop = threading.Event()
    t0, c0 = time.monotonic(), time.process_time()

    def flush() -> None:
        doc = {"hour": hour, "package": package, "view_files": n_files, "rc": state["rc"], "done": state["done"],
               "samples": state["samples"], "period_s": PERIOD_S, "wall_s": round(time.monotonic() - t0, 1),
               "cpu_s": round(time.process_time() - c0, 1),
               "inclusive": incl.most_common(60), "exclusive": excl.most_common(40)}
        tmp = out / ".stacks.json.tmp"
        tmp.write_text(json.dumps(doc, indent=1))
        os.replace(tmp, out / "stacks.json")

    def sampler() -> None:
        last = time.monotonic()
        while not stop.wait(PERIOD_S):
            f = sys._current_frames().get(target)
            if f is None:
                continue
            seen, k, inner = set(), 0, None
            while f is not None and k < DEPTH:
                lab = label(f.f_code)
                if inner is None:
                    inner = lab
                if lab not in seen:
                    seen.add(lab)
                    incl[lab] += 1
                f, k = f.f_back, k + 1
            excl[inner] += 1
            state["samples"] += 1
            if time.monotonic() - last >= FLUSH_S:
                flush()
                last = time.monotonic()

    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    try:
        rc = g10_bound.main([package, str(out / "view"), str(out / "g10.json")])
    except SystemExit as e:
        rc = e.code
    stop.set()
    th.join()
    state["rc"], state["done"] = rc, True
    flush()
    print(json.dumps({k: v for k, v in json.loads((out / "stacks.json").read_text()).items()
                      if k not in ("inclusive", "exclusive")}))
    return 0 if rc == 0 else 1


if __name__ == "__main__":
    if len(sys.argv) != 5:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1:]))
