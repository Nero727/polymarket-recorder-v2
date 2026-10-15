"""T0 inventory on a view: per stream/feed/kind/event type, venue-time field presence, parse failures, units and
quantization, and ties.  Descriptive; for the part-3 design revision."""
import collections
import datetime as dt
import glob
import gzip
import json
import os
import sys

sd = sys.argv[1]
C = collections.defaultdict(collections.Counter)
EX = {}


def quant(c: collections.Counter, prefix: str, v: int) -> None:
    c[prefix + "n"] += 1
    c[prefix + "whole_s"] += v % 1000 == 0
    c[prefix + "10ms"] += v % 10 == 0


for f in sorted(glob.glob(f"{sd}/*.jsonl.gz")):
    st = os.path.basename(f).split("_")[0]
    if st not in ("pm", "spot", "ref"):
        continue
    last_v = {}
    for line in gzip.open(f, "rt", encoding="utf-8"):
        e = json.loads(line)
        if e["k"] != "msg":
            continue
        key = (st, e["f"].split(":")[0])
        try:
            d = json.loads(e["p"])
        except (ValueError, TypeError):
            C[key]["unparseable_or_text"] += 1
            continue
        evs = d if isinstance(d, list) else [d]
        for ev in evs:
            if not isinstance(ev, dict):
                C[key]["non_dict"] += 1
                continue
            if st == "pm":
                et = str(ev.get("event_type"))
                c = C[(st, "PM", et)]
                ts = ev.get("timestamp")
                if ts is None:
                    c["no_timestamp"] += 1
                    continue
                try:
                    v = int(ts)
                except (ValueError, TypeError):
                    c["timestamp_unparseable"] += 1
                    continue
                c["digits_%d" % len(str(v))] += 1
                quant(c, "", v)
                k = (e["f"], e["e"])
                if last_v.get(k) == v:
                    c["tie_with_previous_event_same_connection"] += 1
                last_v[k] = v
            elif e["f"] == "BIN_TRADE":
                c = C[(st, "BIN_TRADE", str(ev.get("e")))]
                for fld in ("E", "T"):
                    if not isinstance(ev.get(fld), int):
                        c[f"no_{fld}"] += 1
                    else:
                        quant(c, fld + "_", ev[fld])
                if isinstance(ev.get("E"), int) and isinstance(ev.get("T"), int):
                    c["E_minus_T_negative"] += ev["E"] < ev["T"]
            elif e["f"] == "BIN":
                c = C[(st, "BIN", "bookTicker")]
                c["n"] += 1
                c["has_E_or_T"] += ("E" in ev) or ("T" in ev)
            elif e["f"] == "CB":
                c = C[(st, "CB", str(ev.get("type")))]
                tm = ev.get("time")
                if not tm:
                    c["no_time"] += 1
                    continue
                frac = tm.rstrip("Z").split(".")[1] if "." in tm else ""
                c["frac_digits_%d" % len(frac)] += 1
                c["n"] += 1
            elif e["f"] == "POLYBOLT":
                c = C[(st, "POLYBOLT", str(ev.get("channel")))]
                for fld, val in (("ts", ev.get("ts")), ("payload_timestamp", (ev.get("payload") or {}).get("timestamp"))):
                    if not isinstance(val, int):
                        c[f"no_{fld}"] += 1
                    else:
                        quant(c, fld + "_", val)
            else:
                C[(st, e["f"], "?")]["n"] += 1
for k in sorted(C):
    print(k, dict(C[k]))
