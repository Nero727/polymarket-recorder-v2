"""One-off (QMS #160r1): raw_replay ordinal gaps, the original set enumeration against the lean merge, over the
G10 ChunkStreams of one view; prints both results identical or not, sizes, CPU seconds and the peak RSS."""
import json, sys, time
from pathlib import Path
view, pkg, q = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
sys.path.insert(0, pkg); sys.path.insert(0, q)
import g10_bound as G, raw_capture, raw_replay as RR
def srcs(): return [G.ChunkStream(view, s) for s in raw_capture.STREAMS]
out = {}
for name, fn in (("lean", RR._gaps_lean), ("legacy", RR._gaps_legacy)):
    c0 = time.process_time(); r = fn(srcs()); out[name] = r
    print(json.dumps({"pass": name, "cpu_s": round(time.process_time() - c0, 1), "gaps": len(r[0]), "missing": r[1]}), flush=True)
hwm = next(int(l.split()[1]) for l in open("/proc/self/status") if l.startswith("VmHWM:"))
print(json.dumps({"identical": out["lean"] == out["legacy"], "first_gaps": out["lean"][0][:3], "peak_rss_mib": round(hwm / 1024, 1)}))
