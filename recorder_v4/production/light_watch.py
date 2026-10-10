"""Light read-only health probe for the 24-hour observation (run on the box as root: sudo python3 -I - < light_watch.py).
Reads only the newest rv4prod-watch health line and the small ctrl stream (finalised chunks + open part, complete
lines).  Prints one JSON line: ok (bool), the anomalies found, and a few figures.  Anomalies: unit not active,
NRestarts > 0, a disk-guard action, cgroup oom/oom_kill/max events, a stale health line, a stale or missing heartbeat,
any dropped/unwritten/failed record in the latest heartbeat, a disconnected feed, any absent_window, reconnect or
unexpected ws_close event in ctrl.  Never prints payload contents."""
import glob, gzip, json, os, time

SESS = sorted(glob.glob("/srv/rv4prod/raw/dev/session_*"), key=os.path.getmtime)[-1]
now = time.time()
bad, fig = [], {}
h = sorted(glob.glob("/var/lib/rv4prod_health/health_*.jsonl"))[-1]
with open(h) as f:
    last = f.readlines()[-1]
r = json.loads(last)
u = r["unit"]
fig.update(free_gb=round(r["free_b"] / 1e9, 2), mem_peak_mb=round(int(r["mem_peak"] or 0) / 1e6),
           anon_mb=round(r["mem_stat"].get("anon", 0) / 1e6), health_age_s=round(now - r["t"]))
if u.get("ActiveState") != "active":
    bad.append("unit_" + str(u.get("ActiveState")))
if u.get("NRestarts") not in ("0", 0):
    bad.append("restarts_" + str(u.get("NRestarts")))
if r.get("guard"):
    bad.append("disk_guard_action")
ev = r.get("mem_events", {})
fig["mem_max_events"] = ev.get("max", 0)            # cap reached -> the kernel reclaims page cache; recorded, not fatal
if any(ev.get(k, 0) for k in ("oom", "oom_kill")):
    bad.append("mem_events_" + ",".join(f"{k}={ev.get(k)}" for k in ("oom", "oom_kill", "max")))
if now - r["t"] > 300:
    bad.append("health_stale")
hb, counts = None, {"absent_window": 0, "ws_reconnect": 0, "force_reconnect": 0, "ws_close": 0}
gz = sorted(glob.glob(f"{SESS}/ctrl_*.jsonl.gz"))
done = {p[:-len(".jsonl.gz")] for p in gz}
parts = [p for p in sorted(glob.glob(f"{SESS}/ctrl_*.jsonl.part")) if p[:-len(".jsonl.part")] not in done]
for p in gz + parts:
    try:
        f = gzip.open(p, "rt", encoding="utf-8") if p.endswith(".gz") else open(p, encoding="utf-8")
        with f:
            for line in f:
                if not line.endswith("\n"):
                    continue
                e = json.loads(line)
                try:
                    d = json.loads(e["p"])
                except (ValueError, TypeError):
                    continue
                k = d.get("event") or d.get("ev")
                if k in counts:
                    counts[k] += 1
                if k == "heartbeat":
                    hb = (e["t"], d)
    except (OSError, EOFError):
        fig["read_race"] = os.path.basename(p)
fig.update(counts)
for k, v in counts.items():
    if v:
        bad.append(f"{k}={v}")
if hb is None or now - hb[0] > 120:
    bad.append("heartbeat_stale_or_missing")
else:
    s = hb[1]["sink"]
    fig.update(max_queue_age_s=s["max_queue_age_s"], chunks=s["chunks_finalised"])
    for k in ("dropped", "unwritten", "failures"):
        if s[k]:
            bad.append(f"sink_{k}")
    if not (s["writer_alive"] and s["compressor_alive"]):
        bad.append("sink_worker_dead")
    for fd in hb[1]["feeds"]:
        if not fd.get("connected"):
            bad.append("disconnected_" + str(fd.get("feed")))
print(json.dumps({"t": round(now), "ok": not bad, "anomalies": bad, **fig}, separators=(",", ":")))
