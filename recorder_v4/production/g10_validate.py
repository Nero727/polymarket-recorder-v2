"""g10_validate.py -- QMS #159 R2 validation of the lean loss_intervals on the box (one-off; read-only on the raw tree;
writes only into OUT_DIR).

  run PACKAGE_DIR SESSION_DIR HOUR OUT_DIR   builds the hour's view (H-1, H, H+1 symlinks, like segments_unit.py),
                                             runs g10_bound.main on it with PACKAGE_DIR, writes OUT_DIR/g10.json and
                                             OUT_DIR/result.json (rc, wall seconds, peak RSS = VmHWM, the package's
                                             SHA256SUMS sha256).  No tracemalloc.  Run it inside the G10 stage's own
                                             scope (500 MiB, no swap, half a core, nice 19) under the heavy lock.
  compare OLD_DIR NEW_DIR                    the two runs' evidence must be identical except the binding's package
                                             identity (sha256sums), and segments.load_g10 must reject the old-bound
                                             evidence against the new package ("other rule version").
"""
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


def vm(key: str) -> int:
    for ln in open("/proc/self/status"):
        if ln.startswith(key + ":"):
            return int(ln.split()[1])
    return -1


def run(package: str, session_dir: str, hour: str, out_dir: str) -> int:
    import g10_profile                                                  # build_view only
    import g10_bound
    import hashlib
    out = Path(out_dir)
    out.mkdir(parents=True)
    n = g10_profile.build_view(Path(session_dir), hour, out / "view")
    t0 = time.monotonic()
    try:
        rc = g10_bound.main([package, str(out / "view"), str(out / "g10.json")])
    except SystemExit as e:
        rc = e.code
    res = {"hour": hour, "package": package, "view_files": n, "rc": rc, "wall_s": round(time.monotonic() - t0, 1),
           "peak_rss_mib": round(vm("VmHWM") / 1024, 1),
           "sha256sums": hashlib.sha256((Path(package) / "SHA256SUMS").read_bytes()).hexdigest()}
    (out / "result.json").write_text(json.dumps(res, indent=1))
    print(json.dumps(res))
    return 0 if rc == 0 else 1


def compare(old_dir: str, new_dir: str) -> int:
    import segments as sg
    a = json.loads((Path(old_dir) / "g10.json").read_text())
    b = json.loads((Path(new_dir) / "g10.json").read_text())
    ra = json.loads((Path(old_dir) / "result.json").read_text())
    rb = json.loads((Path(new_dir) / "result.json").read_text())
    ba, bb = dict(a["binding"]), dict(b["binding"])
    diff_keys = sorted(k for k in set(ba) | set(bb) if ba.get(k) != bb.get(k))
    same_evidence = a["evidence"] == b["evidence"]
    view = Path(new_dir) / "view"
    sm = json.loads((view / "session_manifest.json").read_text())
    scan = {"files": bb["files"]}
    rejected = sg.load_g10([str(Path(old_dir) / "g10.json")], scan, sm, Path(rb["package"]))[0]
    out = {"evidence_identical": same_evidence, "binding_keys_that_differ": diff_keys,
           "old_bound_evidence_against_the_new_package": {"bound": rejected["bound"], "why": rejected["why"]},
           "old": {k: ra[k] for k in ("rc", "wall_s", "peak_rss_mib")},
           "new": {k: rb[k] for k in ("rc", "wall_s", "peak_rss_mib")}}
    print(json.dumps(out, indent=1))
    ok = same_evidence and diff_keys == ["sha256sums"] and not rejected["bound"] \
        and "other rule version" in rejected["why"]
    return 0 if ok else 1


if __name__ == "__main__":
    if sys.argv[1:2] == ["run"] and len(sys.argv) == 6:
        sys.exit(run(*sys.argv[2:]))
    if sys.argv[1:2] == ["compare"] and len(sys.argv) == 4:
        sys.exit(compare(*sys.argv[2:]))
    print(__doc__)
    sys.exit(2)
