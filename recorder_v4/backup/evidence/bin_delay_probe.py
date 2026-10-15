"""Per-second max observed delay for BIN_TRADE (t - E) and PM (t - first event timestamp), one hour, one session:
do BIN_TRADE delay spikes coincide with PM delay spikes (shared-process backlog) or not (Binance/network side)?
Read-only; streams gz chunks line by line.  Usage: python3 bin_delay_probe.py SESSION_DIR YYYYMMDDHH"""
import glob
import gzip
import json
import os
import sys
from collections import defaultdict

sd, hour = sys.argv[1], sys.argv[2]
bt = defaultdict(float)          # second -> max BIN_TRADE delay ms
btn = defaultdict(int)
pm = defaultdict(float)          # second -> max PM delay ms
pmn = defaultdict(int)
for f in sorted(glob.glob(os.path.join(sd, f"spot_*_{hour}_*.jsonl.gz"))):
    for line in gzip.open(f, "rt"):
        if '"f":"BIN_TRADE"' not in line or '"k":"msg"' not in line:
            continue
        e = json.loads(line)
        try:
            p = json.loads(e["p"])
        except ValueError:
            continue
        if isinstance(p, dict) and isinstance(p.get("E"), int):
            s = int(e["t"])
            d = e["t"] * 1000 - p["E"]
            bt[s] = max(bt[s], d)
            btn[s] += 1
for f in sorted(glob.glob(os.path.join(sd, f"pm_*_{hour}_*.jsonl.gz"))):
    for line in gzip.open(f, "rt"):
        if '"k":"msg"' not in line:
            continue
        j = line.find('timestamp\\":\\"')
        if j < 0:
            continue
        k = line.find('\\"', j + 14)
        try:
            ts = int(line[j + 14:k])
        except ValueError:
            continue
        t = float(line[line.index(',"t":') + 5:line.index(',"m":')])
        s = int(t)
        pm[s] = max(pm[s], t * 1000 - ts)
        pmn[s] += 1
secs = sorted(set(bt) | set(pm))
bad = [s for s in secs if bt.get(s, 0) > 1000]
both = [s for s in bad if pm.get(s, 0) > 300]
print(f"hour {hour}: seconds {len(secs)}; BIN_TRADE seconds with max delay > 1 s: {len(bad)}; of these, PM max > 300 ms "
      f"in the same second: {len(both)}")
print("PM seconds with max > 300 ms overall:", sum(1 for s in pm if pm[s] > 300), "of", len(pm))
top = sorted(bad, key=lambda s: -bt[s])[:12]
for s in top:
    print(f"  {s}: BIN_TRADE max {bt[s]:7.0f} ms (n={btn[s]:4d}) | PM max {pm.get(s, 0):6.0f} ms (n={pmn.get(s, 0)})")
# spikes: duration of BIN_TRADE episodes
runs, cur = [], None
for s in sorted(bad):
    if cur and s == cur[1] + 1:
        cur[1] = s
    else:
        if cur:
            runs.append(cur)
        cur = [s, s]
if cur:
    runs.append(cur)
print("BIN_TRADE >1 s episodes:", len(runs), "longest", max((b - a + 1 for a, b in runs), default=0), "s")
