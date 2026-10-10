"""Read-only live check of the production recorder_v4 session (run on the box as root: sudo python3 -I - < check_prod.py).

Reads the newest session's finalised chunks and open .jsonl.part files (complete lines only) and prints one JSON
summary: unit state and cgroup memory, the latest heartbeat (sink accounting, drops, failures, queue age, per-feed
connection state and payload age), connection events (opens, closes, reconnects and their reasons, absent windows,
reference-feed state), and per market window the time of its connection's first message and first book snapshot
relative to the window start.  Prints counts, states and times only, never payload contents."""
import glob, gzip, json, os, re, subprocess, sys, time
from collections import Counter, defaultdict

ROOT = sys.argv[1] if len(sys.argv) > 1 else "/srv/rv4prod/raw/dev"
UNIT = "recorder_v4.service"
CG = "/sys/fs/cgroup/system.slice/" + UNIT


READ_RACES = []


def lines(path):
    """Complete lines of a finalised chunk or an open part; a file that vanishes mid-read (finalisation) is recorded
    as a read race -- rerun the check after rotation settles rather than reading counts as a verdict."""
    try:
        if path.endswith(".gz"):
            with gzip.open(path, "rt", encoding="utf-8") as f:
                yield from f
        else:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    if line.endswith("\n"):                # complete lines only (the writer flushes every second)
                        yield line
    except (FileNotFoundError, EOFError, OSError) as e:
        READ_RACES.append((os.path.basename(path), type(e).__name__))


def stream_files(sd, st):
    """Each chunk once: a finalised .jsonl.gz wins over a still-present .jsonl.part of the same stem."""
    gz = sorted(glob.glob(f"{sd}/{st}_*.jsonl.gz"))
    done = {p[:-len(".jsonl.gz")] for p in gz}
    return gz + [p for p in sorted(glob.glob(f"{sd}/{st}_*.jsonl.part")) if p[:-len(".jsonl.part")] not in done]


def read(name):
    try:
        with open(os.path.join(CG, name)) as f:
            return f.read().strip()
    except OSError:
        return None


out = {"checked_at": time.time()}
try:
    out["unit"] = dict(l.split("=", 1) for l in subprocess.run(
        ["systemctl", "show", UNIT, "-p", "ActiveState", "-p", "SubState", "-p", "NRestarts", "-p", "Result",
         "-p", "ExecMainStartTimestamp"], capture_output=True, text=True, timeout=20).stdout.splitlines() if "=" in l)
except (OSError, subprocess.SubprocessError) as e:
    out["unit"] = {"error": type(e).__name__}
out["cgroup"] = {"memory_current": read("memory.current"), "memory_peak": read("memory.peak"),
                 "memory_events": read("memory.events"), "memory_pressure_some": (read("memory.pressure") or "")[:80]}
sessions = sorted(glob.glob(f"{ROOT}/session_*"), key=os.path.getmtime)
out["sessions"] = [os.path.basename(s) for s in sessions]
sd = sessions[-1]
out["files"] = {st: {"gz": len(glob.glob(f"{sd}/{st}_*.jsonl.gz")), "part": len(glob.glob(f"{sd}/{st}_*.jsonl.part"))}
                for st in ("pm", "pmb", "spot", "ref", "meta", "outcome", "ctrl", "book")}

ev, closes, reconnects, absent, ref_states, hb = Counter(), [], [], [], [], None
for p in stream_files(sd, "ctrl"):
    for line in lines(p):
        r = json.loads(line)
        try:
            d = json.loads(r["p"])
        except (ValueError, TypeError):
            continue
        e = d.get("event") or d.get("ev")
        ev[e] += 1
        if e == "heartbeat":
            hb = (r["t"], d)
        elif e == "ws_close":
            closes.append((round(r["t"], 1), d.get("feed"), d.get("code")))
        elif e in ("ws_reconnect", "force_reconnect"):
            reconnects.append((round(r["t"], 1), e, d.get("feed"), d.get("reason")))
        elif e == "absent_window":
            absent.append(d.get("window_ts"))
        elif e and ("reference" in e or "ref_" in e):
            ref_states.append((round(r["t"], 1), e, d.get("reason")))
out["ctrl_events"] = dict(ev)
out["ws_closes"] = closes
out["reconnects"] = reconnects
out["absent_windows"] = absent
out["reference_events"] = ref_states[-10:]
if hb:
    t, d = hb
    s = d["sink"]
    out["heartbeat"] = {"age_s": round(time.time() - t, 1), "state": s["state"],
                        "in_equals_out_at_heartbeat": all(v["closes"] for v in s["accounting"].values()), "pending": s["pending"],
                        "dropped": s["dropped"], "unwritten": s["unwritten"], "failures": s["failures"],
                        "max_queue_age_s": s["max_queue_age_s"], "qsize": s["qsize"],
                        "writer_alive": s["writer_alive"], "compressor_alive": s["compressor_alive"],
                        "chunks_finalised": s["chunks_finalised"], "periodic_fsyncs": s["periodic_fsyncs"],
                        "feeds": [{k: f.get(k) for k in ("feed", "connected", "epoch", "payload_age_s", "book_age_s",
                                                         "state", "reconnects")} for f in d["feeds"]]}

BOOK = re.compile(r'"event_type"\s*:\s*"book"')
first = defaultdict(dict)
for st in ("pm",):
    for p in stream_files(sd, st):
        for line in lines(p):
            r = json.loads(line)
            f = r.get("f") or ""
            if not f.startswith("PM:"):
                continue
            fr = first[f]
            k = r.get("k")
            fr.setdefault("kinds", Counter())[k] += 1
            if k != "msg":                                    # connection lifecycle of the main PM connections
                fr.setdefault("lifecycle", []).append((round(r["t"], 1), k, r.get("e")))
                continue
            fr["n"] = fr.get("n", 0) + 1
            fr.setdefault("first_t", r["t"])
            fr["last_t"] = r["t"]
            if "first_book_t" not in fr and BOOK.search(r.get("p") or ""):
                fr["first_book_t"] = r["t"]
windows = {}
for f, fr in sorted(first.items()):
    try:
        w = int(f.rsplit("-", 1)[1])
    except ValueError:
        continue
    windows[f] = {"messages": fr.get("n", 0), "kinds": dict(fr["kinds"]),
                  "lifecycle": [x for x in fr.get("lifecycle", []) if x[1] not in ("ping", "sent", "ctrl_pong")],
                  "first_msg_vs_start_s": round(fr["first_t"] - w, 1) if "first_t" in fr else None,
                  "first_book_vs_start_s": (round(fr["first_book_t"] - w, 1) if "first_book_t" in fr else None),
                  "last_msg_vs_end_s": round(fr["last_t"] - (w + 900), 1) if "last_t" in fr else None}
out["pm_windows"] = windows
# expected FULL windows: every window that started after the session start and before now, enumerated independently of
# what the recorder logged, so a never-observed window shows up as missing (the partial first window is not required)
try:
    t0 = int(os.path.basename(sd).split("_")[1])
except (IndexError, ValueError):
    t0 = None
if t0 is not None:
    now = time.time() if len(sys.argv) <= 2 else float(sys.argv[2])     # optional "as of" for offline tests
    expected = list(range((t0 // 900 + 1) * 900, int(now) - 0, 900))
    present = {int(f.rsplit("-", 1)[1]) for f in windows}
    out["expected_full_windows"] = {"session_start": t0, "expected": expected,
                                    "missing": [w for w in expected if w not in present],
                                    "connection_after_start": [w for w in expected if w in present and
                                                               (windows[f"PM:btc-updown-15m-{w}"]["first_msg_vs_start_s"]
                                                                or 0) > 0],
                                    "no_book_before_start": [w for w in expected if w in present and
                                                             ((windows[f"PM:btc-updown-15m-{w}"]["first_book_vs_start_s"]
                                                               is None) or
                                                              windows[f"PM:btc-updown-15m-{w}"]["first_book_vs_start_s"] > 0)]}
out["read_races"] = READ_RACES
legacy = sorted(glob.glob("/var/lib/polybot_recorder/raw_v4/recorder_*"))
out["legacy_files"] = [(os.path.basename(p), os.path.getsize(p), round(time.time() - os.path.getmtime(p), 1))
                       for p in legacy]
print(json.dumps(out, indent=1, default=str))
