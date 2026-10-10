"""Read-only memory diagnosis of the running recorder_v4 (QMS #108 A, step 1).  Samples once per minute for N minutes
(argv[1], default 120) and appends one JSON line per sample to /var/lib/rv4prod_health/memdiag_<start>.jsonl.

Per sample: MainPID and InvocationID before AND after (a sample spanning a restart is flagged), allowlisted
/proc/PID/status and smaps_rollup totals, thread and fd counts, cgroup memory.current/stat (anon, file) and host
MemAvailable; from the newest ctrl heartbeat only sink and poller counters (qsize, inflight, pending, ordinal,
durable_ordinal, chunks_finalised, compress_backlog, periodic_fsyncs, poller open_polls/triggers_waiting/series_active/
inflight, outcome_markets, feed count); every 10th sample the number of markets in a read-only parse of
market_registry.json.  Never reads environments, argv, payloads or credentials; never signals, traces or modifies
the process.  Run as root (e.g. a bounded transient unit)."""
import glob, json, os, subprocess, sys, time

UNIT = "recorder_v4.service"
CG = "/sys/fs/cgroup/system.slice/" + UNIT
RAW = "/srv/rv4prod/raw/dev"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 120
OUT = time.strftime("/var/lib/rv4prod_health/memdiag_%Y%m%dT%H%M%SZ.jsonl", time.gmtime())
STATUS = ("VmRSS", "RssAnon", "RssFile", "VmSwap", "Threads")
ROLLUP = ("Rss", "Pss", "Pss_Anon", "Pss_File", "Private_Dirty", "Anonymous")


def ident():
    out = subprocess.run(["systemctl", "show", UNIT, "-p", "MainPID", "-p", "InvocationID", "-p", "NRestarts"],
                         capture_output=True, text=True, timeout=20).stdout
    return dict(l.split("=", 1) for l in out.splitlines() if "=" in l)


def kb_fields(path, keys):
    out = {}
    try:
        with open(path) as f:
            for line in f:
                k, _, v = line.partition(":")
                if k in keys:
                    out[k] = int(v.split()[0])
    except OSError:
        pass
    return out


def cg(name):
    try:
        with open(os.path.join(CG, name)) as f:
            return f.read()
    except OSError:
        return ""


def last_heartbeat():
    sess = sorted(glob.glob(f"{RAW}/session_*"), key=os.path.getmtime)
    if not sess:
        return None
    parts = sorted(glob.glob(f"{sess[-1]}/ctrl_*.jsonl.part"))
    if not parts:
        return None
    with open(parts[-1], "rb") as f:                     # the newest open ctrl chunk; read only its tail
        f.seek(0, 2)
        f.seek(max(0, f.tell() - 400_000))
        tail = f.read().decode("utf-8", "replace").splitlines()
    for line in reversed(tail):
        if "heartbeat" not in line:
            continue
        try:
            e = json.loads(line)
            d = json.loads(e["p"])
        except (ValueError, KeyError, TypeError):
            continue
        if d.get("event") != "heartbeat":
            continue
        s, p = d.get("sink", {}), d.get("book_poller") or {}
        return {"t": e.get("t"), "qsize": s.get("qsize"), "inflight": s.get("inflight"), "pending": s.get("pending"),
                "ordinal": s.get("ordinal"), "durable_ordinal": s.get("durable_ordinal"),
                "chunks_finalised": s.get("chunks_finalised"), "compress_backlog": s.get("compress_backlog"),
                "periodic_fsyncs": s.get("periodic_fsyncs"),
                "poller": {k: p.get(k) for k in ("open_polls", "triggers_waiting", "series_active", "inflight")},
                "outcome_markets": d.get("outcome_markets"), "feeds": len(d.get("feeds") or [])}
    return None


def registry_markets():
    sess = os.path.join(RAW, "market_registry.json")
    try:
        with open(sess) as f:
            return len(json.load(f).get("markets", {}))
    except (OSError, ValueError, AttributeError):
        return None


os.makedirs(os.path.dirname(OUT), mode=0o700, exist_ok=True)
for i in range(N):
    t0 = time.time()
    a = ident()
    pid = a.get("MainPID", "0")
    rec = {"t": round(t0, 1), "pid": pid, "inv": a.get("InvocationID"), "restarts": a.get("NRestarts")}
    if pid.isdigit() and pid != "0":
        rec["status_kB"] = kb_fields(f"/proc/{pid}/status", STATUS)
        rec["rollup_kB"] = kb_fields(f"/proc/{pid}/smaps_rollup", ROLLUP)
        try:
            rec["fds"] = len(os.listdir(f"/proc/{pid}/fd"))
        except OSError:
            rec["fds"] = None
    stat = {l.split()[0]: int(l.split()[1]) for l in cg("memory.stat").splitlines() if l.split()[0] in ("anon", "file")}
    rec["cgroup"] = {"current": cg("memory.current").strip(), **stat}
    rec["mem_available_kB"] = kb_fields("/proc/meminfo", ("MemAvailable",)).get("MemAvailable")
    rec["heartbeat"] = last_heartbeat()
    if i % 10 == 0:
        rec["registry_markets"] = registry_markets()
    b = ident()
    rec["same_process"] = (b.get("MainPID") == pid and b.get("InvocationID") == a.get("InvocationID"))
    with open(OUT, "a") as f:
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")
    time.sleep(max(0.0, 60 - (time.time() - t0)))
