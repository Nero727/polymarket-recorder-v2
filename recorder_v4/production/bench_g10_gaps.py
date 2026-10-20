"""One-off (QMS #160 evidence): the CPU cost of the two ordinal enumerations over g10_bound ChunkStreams of one real
hour.  Passes: a plain sequential read of every stream (the parse baseline), then legacy, lean, legacy, lean.
Usage: python3 -I bench_g10_gaps.py VIEW_DIR PACKAGE_DIR QUALITY_DIR"""
import json
import sys
import time
from pathlib import Path

view, pkg, q = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
sys.path.insert(0, pkg)
sys.path.insert(0, q)
import g10_bound as G  # noqa: E402
import raw_capture  # noqa: E402
import raw_replay as RR  # noqa: E402
assert hasattr(RR, "_gaps_lean"), "the package must be the new one"


def srcs():
    return [G.ChunkStream(view, s) for s in raw_capture.STREAMS]


def read_seq(sources):
    n = 0
    for src in sources:
        for _ in src:
            n += 1
    return n


results = {}
for name in ("read_seq", "legacy", "lean", "legacy", "lean"):
    fn = {"read_seq": read_seq, "legacy": RR._gaps_legacy, "lean": RR._gaps_lean}[name]
    c0, w0 = time.process_time(), time.monotonic()
    r = fn(srcs())
    c, w = time.process_time() - c0, time.monotonic() - w0
    if name != "read_seq":
        results.setdefault("outputs", set()).add(json.dumps(r))
    else:
        results["envelopes"] = r
    print(json.dumps({"pass": name, "cpu_s": round(c, 1), "wall_s": round(w, 1)}), flush=True)
print(json.dumps({"envelopes": results["envelopes"], "outputs_identical": len(results["outputs"]) == 1}))
