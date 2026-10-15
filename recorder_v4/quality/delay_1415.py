"""Receive delay d = recv_wall - venue_ts for PM messages around 14:15:01 UTC on 2026-10-14 (sample), per second.
Usage: python delay_1415.py SESSION_DIR"""
import datetime as dt
import glob
import gzip
import json
import statistics
import sys
from collections import defaultdict

sd = sys.argv[1]
LO, HI = 1791987240.0, 1791987360.0          # 14:14:00 .. 14:16:00 receive time
per_sec = defaultdict(list)
for p in sorted(glob.glob(f"{sd}/pm_*_2026101414_*.jsonl.gz")):
    with gzip.open(p, "rt") as f:
        for line in f:
            if '"k":"msg"' not in line:
                continue
            e = json.loads(line)
            t = e["t"]
            if t < LO or t > HI:
                continue
            try:
                d = json.loads(e["p"])
            except (ValueError, TypeError):
                continue
            for ev in (d if isinstance(d, list) else [d]):
                ts = ev.get("timestamp") if isinstance(ev, dict) else None
                if ts is None:
                    continue
                per_sec[int(int(ts) / 1000)].append(t - int(ts) / 1000)
T = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%H:%M:%S")
for s in sorted(per_sec):
    v = per_sec[s]
    print(f"{T(s)}  n={len(v):4d}  delay median {statistics.median(v)*1000:7.1f} ms  max {max(v)*1000:7.1f} ms")
