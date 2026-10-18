"""coverage.py -- coverage and provenance of one UTC hour of one raw namespace (DESIGN_QUALITY_OPS.md section B;
QMS #129 R2, R3).  Descriptive: what was connected, subscribed and received.  It never claims completeness, and missing
evidence is reported as unknown, never as zero.

Inputs (read-only): every session directory of the namespace with a file of hour H (cross-session enumeration).  Per
session: the hour's chunks of every stream in one streaming pass (gz sha256, raw sha256 and line count checked
against the manifest); the session manifest; the market registry (dev); the hour's timing evidence when present; the
previous hour's coverage output (seeding).  QMS #130 Q130-1: every chunk is verified BEFORE it is read (gz sha256,
raw sha256, line count); only verified chunks contribute.  A missing or mismatching chunk or manifest, a chunk without
manifest, or a failure/recovery artefact of the hour makes the session's hour `input_incomplete`: its counts (from the
verified chunks only) are lower bounds, every feed's timeline of that session-hour (also of feeds without state
evidence) is `unknown` for the whole hour, and
nothing of it seeds the next hour (seeding uses only a previous session-hour with status ok).  Every input is
recorded with its gz and manifest sha256, the seed file with its sha256.

Per session and feed (feed = the envelope's `f` within a stream):
  epochs    the epochs seen in the hour with their open / sent / close / reconnect / error records (receive time t),
            the sha256 of every subscription payload sent, messages (kind msg) per epoch, first and last message time,
            the longest receive gap between consecutive messages of one epoch inside the hour;
            epoch-interval evidence in m (CLOCK_MONOTONIC ns, one boot; DESIGN_RESEARCH_READY.md H1, QMS #150r2):
            every record carries its m, an error record its `where` or `err` (and a server close's code); per epoch
            open_m (its first open record in the hour), term_m and term_kind (its first close OR error record in the
            hour: any error ends the interval, conservatively), first_env_m and last_env_m (its first and last
            envelope of any kind in the hour), m_missing (an envelope of the epoch without a valid m).  The union producer derives each epoch's half-open interval from these,
            never past the epoch's own evidence; an input_incomplete hour gives none;
  timeline  evidence points in time order -- open (connected), close (disconnected), and every 30-s heartbeat (it
            lists every active feed: a listed feed gives its `connected` flag, an unlisted one `disconnected`) -- and
            spans between them: two points of the same state give that state; a change record (open/close) ends a
            span in the state before it; two disagreeing heartbeats give `unknown`.  Heartbeat absence counts only
            for feeds the heartbeats track (listed at least once in the hour or in the seed); a source never listed
            (e.g. the REST book poller) has only its own records, and without open/close records its timeline is
            "no state evidence"; the span from the hour start
            to the first point is seeded from the previous hour's last point of the same session and feed when that
            point lies within SEED_MAX_S before the hour, else `unknown`; the span after the last point to the hour
            end is `unknown` unless the last point is within SEED_MAX_S of the hour end.  Silence is reported, never
            interpreted as loss.
Sink: the heartbeats' sink counters (received / written / dropped / unwritten / rejected_after_close) at the first and
  the last heartbeat of the hour and their difference; without two heartbeats they are unknown.
Markets (dev): every window starting in H with its registry entry (slug, token ids), its PM feed's epochs and
  subscriptions in the hour, and any absent_window census record; the registry file's sha256 (or `missing`).
Versions: build and envelope from the chunk manifests; args, sources_sha256, python, host and build from the session
  manifest with that file's sha256 at the time of reading.
Timing: the hour's timing evidence file (name, sha256) or `missing`.
Provenance: every input file (name, sha256), this tool's sha256 and its arguments.

Usage: coverage.py RAW_ROOT NAMESPACE YYYYMMDDHH OUT_DIR [--registry FILE] [--timing-dir DIR]
Output: OUT_DIR/coverage_<namespace>_<YYYYMMDDHH>.json, written once.  Exit 0 written or present, 3 not ready (an
open part of the hour or the next hour not started), 1 error.
"""
from __future__ import annotations

import calendar
import gzip
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))

SEED_MAX_S = 60.0
FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")
STATES = {"open": "connected", "close": "disconnected"}


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def field(ln: bytes, key: bytes, start: int = 0) -> tuple[Optional[bytes], int]:
    """The raw value of the first top-level `,"key":` at or after start (envelope fields precede the payload)."""
    i = ln.find(b',"' + key + b'":', start)
    if i < 0:
        return None, start
    j = i + len(key) + 4
    if ln[j:j + 1] == b'"':
        k = ln.find(b'"', j + 1)
        return ln[j + 1:k], k
    k = ln.find(b",", j)
    return ln[j:k], k


class Feed:
    def __init__(self) -> None:
        self.epochs: dict = {}
        self.points: list = []                                # (t, state, source)

    def epoch(self, e) -> dict:
        return self.epochs.setdefault(str(e), {"records": [], "subscriptions": [], "msgs": 0, "first_msg_t": None,
                                               "last_msg_t": None, "max_gap_s": 0.0, "_last_m": None,
                                               "open_m": None, "term_m": None, "term_kind": None,
                                               "first_env_m": None, "last_env_m": None, "m_missing": False})


def hour_bounds(hour: str) -> tuple[float, float]:
    t0 = calendar.timegm(time.strptime(hour, "%Y%m%d%H"))
    return float(t0), float(t0 + 3600)


def inventory(sd: Path, hour: str) -> tuple[list, list]:
    """(chunks [(stream, manifest dict, gz path)], problems) of the hour in one session directory."""
    names = sorted(os.listdir(sd))
    chunks, problems = [], []
    for n in names:
        m = FILE_RE.match(n)
        if not m or m.group("hour") != hour:
            continue
        rest = m.group("rest")
        if ".failed." in n or ".recovered." in n:
            problems.append(f"failure or recovery artefact {n}")
        elif rest == "jsonl.part":
            problems.append(f"open part {n}")
        elif rest == "jsonl.gz" and n[:-len("jsonl.gz")] + "manifest.json" not in names:
            problems.append(f"chunk without manifest {n}")
        elif rest == "manifest.json":
            try:
                man = json.load(open(sd / n))
            except (OSError, ValueError):
                problems.append(f"unreadable manifest {n}")
                continue
            if man.get("status") != "complete" or not (sd / str(man.get("gz"))).is_file():
                problems.append(f"manifest not complete or its gz missing {n}")
                continue
            chunks.append((m.group("stream"), man, sd / man["gz"]))
    return chunks, problems


def verify(gz: Path, man: dict) -> bool:
    """The chunk equals its manifest: gz sha256, raw sha256, newline count, no bytes after the last newline."""
    if sha256_file(gz) != man.get("gz_sha256"):
        return False
    hr, n, tail = hashlib.sha256(), 0, b""
    with gzip.open(gz, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            hr.update(b)
            n += b.count(b"\n")
            tail = b[-1:]
    return hr.hexdigest() == man.get("raw_sha256") and n == man.get("raw_lines") and tail in (b"", b"\n")


def scan_session(sd: Path, hour: str, seed: dict) -> dict:
    lo, hi = hour_bounds(hour)
    chunks, problems = inventory(sd, hour)
    feeds: dict = {}
    heartbeats, census, inputs, builds = [], [], [], set()
    for stream, man, gz in sorted(chunks, key=lambda c: (c[1].get("first_ordinal") or 0)):
        builds.add((man.get("build"), man.get("envelope")))
        mp = gz.with_name(gz.name[:-len(".jsonl.gz")] + ".manifest.json")
        rec = {"file": gz.name, "gz_sha256": man.get("gz_sha256"),
               "manifest_sha256": sha256_file(mp) if mp.is_file() else None}
        try:                                  # QMS #130 Q130-1: verify first; only a verified chunk contributes
            ok = verify(gz, man)
        except (OSError, EOFError, ValueError) as e:
            ok = False
            problems.append(f"unreadable chunk {gz.name}: {type(e).__name__}")
        inputs.append({**rec, "verified": ok})
        if not ok:
            problems.append(f"chunk does not match its manifest, excluded {gz.name}")
            continue
        with gzip.open(gz, "rb") as fh:
            carry = b""
            for b in iter(lambda: fh.read(1 << 20), b""):
                parts = (carry + b).split(b"\n")
                carry = parts.pop()
                for ln in parts:
                    line(ln, stream, feeds, heartbeats, census)
    tracked = {str(f.get("feed")) for hb in heartbeats for f in hb["feeds"]} | \
        {n for n, f in seed.items() if isinstance(f, dict) and f.get("heartbeat_tracked")
         and (f.get("last_point") or [None, None])[1] == "connected"}      # a feed retired earlier is not carried
    for name in tracked:
        feeds.setdefault(name, Feed())
    for hb in heartbeats:                     # every heartbeat lists every active feed: listed = its connected flag,
        listed = {str(f.get("feed")): bool(f.get("connected")) for f in hb["feeds"]}       # absent = not active;
        for name in tracked:                  # only for feeds the heartbeats track (not e.g. the REST book poller)
            feeds[name].points.append((hb["t"], "connected" if listed.get(name) else "disconnected", "heartbeat"))
    out_feeds = {}
    for name, fd in sorted(feeds.items(), key=lambda kv: str(kv[0])):
        pts = sorted(fd.points)
        sp = (seed.get(str(name)) or {}).get("last_point")
        prev = (lo, sp[1], "seeded") if (sp and lo - SEED_MAX_S <= sp[0] <= lo and not problems) \
            else (lo, "unknown", "hour_start")
        spans = []
        for p in pts:
            # same state on both ends: that state; a change record (open/close) at p: the state before it;
            # two disagreeing heartbeats or an unknown start: unknown
            if prev[1] != "unknown" and (prev[1] == p[1] or p[2] in ("open", "close")):
                spans.append([prev[0], p[0], prev[1]])
            else:
                spans.append([prev[0], p[0], "unknown"])
            prev = p
        spans.append([prev[0], hi, prev[1] if (hi - prev[0] <= SEED_MAX_S and prev[1] != "unknown") else "unknown"])
        merged = []
        for a, b, s in spans:
            if b <= a:
                continue
            if merged and merged[-1][2] == s and merged[-1][1] == a:
                merged[-1][1] = b
            else:
                merged.append([a, b, s])
        if problems:                          # Q130-1: with incomplete input the affected interval cannot be bounded
            merged = [[lo, hi, "unknown"]]
        totals = {}
        for a, b, s in merged:
            totals[s] = round(totals.get(s, 0.0) + (b - a), 3)
        eps = {}
        for e, d in fd.epochs.items():
            eps[e] = {k: v for k, v in d.items() if not k.startswith("_")}
        evidence = bool(pts) or str(name) in tracked or bool(problems)    # #130r1 N2: a bad hour is unknown for all
        out_feeds[str(name)] = {"epochs": eps, "heartbeat_tracked": str(name) in tracked,
                                "timeline": merged if evidence else "no state evidence",
                                "seconds_by_state": totals if evidence else None,
                                "last_point": [pts[-1][0], pts[-1][1]] if pts and not problems else None}
    sink = None
    if len(heartbeats) >= 2:
        a, b = heartbeats[0]["sink"], heartbeats[-1]["sink"]
        keys = ("received", "written", "dropped", "unwritten", "rejected_after_close")
        sink = {"first_t": heartbeats[0]["t"], "last_t": heartbeats[-1]["t"],
                "delta": {k: {s: (b.get(k) or {}).get(s, 0) - (a.get(k) or {}).get(s, 0)
                              for s in set(b.get(k) or {}) | set(a.get(k) or {})} for k in keys}}
    return {"status": "input_incomplete" if problems else "ok", "problems": problems[:50],
            "counts_are_lower_bounds": bool(problems),            # verified chunks only: never an overcount
            "inputs": inputs,
            "builds": sorted([list(x) for x in builds], key=str), "feeds": out_feeds,
            "heartbeats": len(heartbeats), "sink": sink if sink else "unknown (fewer than two heartbeats)",
            "absent_windows": census}


def line(ln: bytes, stream: str, feeds: dict, heartbeats: list, census: list) -> None:
    f, p = field(ln, b"f")
    e, p = field(ln, b"e", p)
    t, p = field(ln, b"t", p)
    m, p = field(ln, b"m", p)
    k, p = field(ln, b"k", p)
    if f is None or k is None:
        return
    name = f.decode("utf-8", "replace")
    kind = k.decode()
    try:
        tf = float(t)
    except (TypeError, ValueError):
        return
    if stream == "ctrl":
        if kind != "status":
            return
        try:
            env = json.loads(ln)
            pl = json.loads(env["p"]) if env.get("pt") == "json" else None
        except (ValueError, KeyError, TypeError):
            return
        if isinstance(pl, dict) and pl.get("event") == "heartbeat":
            heartbeats.append({"t": tf, "sink": pl.get("sink") or {}, "feeds": pl.get("feeds") or []})
        elif isinstance(pl, dict) and pl.get("event") == "absent_window":
            census.append({k_: pl.get(k_) for k_ in ("window_ts", "slug", "reason") if k_ in pl})
        return
    fd = feeds.setdefault(name, Feed())
    ep = fd.epoch(e.decode() if e is not None else None)
    try:
        mi: Optional[int] = int(m)
    except (TypeError, ValueError):
        mi = None
    if mi is not None:                                               # epoch-interval evidence (H1)
        ep["first_env_m"] = mi if ep["first_env_m"] is None else min(ep["first_env_m"], mi)
        ep["last_env_m"] = mi if ep["last_env_m"] is None else max(ep["last_env_m"], mi)
    else:
        ep["m_missing"] = True                                       # the producer treats this epoch as unknown
    if kind == "msg":
        ep["msgs"] += 1
        if ep["first_msg_t"] is None:
            ep["first_msg_t"] = tf
        ep["last_msg_t"] = tf
        if mi is None:
            return
        if ep["_last_m"] is not None:
            ep["max_gap_s"] = max(ep["max_gap_s"], round((mi - ep["_last_m"]) / 1e9, 3))
        ep["_last_m"] = mi
        return
    rec = {"kind": kind, "t": tf, "m": mi}
    if kind == "sent":
        rec["payload_sha256"] = hashlib.sha256(ln[ln.find(b',"p":'):]).hexdigest()
        ep["subscriptions"].append(rec["payload_sha256"])
    elif kind == "error":
        try:
            env = json.loads(ln)
            pl = json.loads(env["p"]) if env.get("pt") == "json" else None
        except (ValueError, KeyError, TypeError):
            pl = None
        if isinstance(pl, dict):
            rec["detail"] = str(pl.get("where") or pl.get("err") or "")[:60]
            if pl.get("close_code") is not None:
                rec["close_code"] = pl.get("close_code")
    if mi is not None and kind == "open" and (ep["open_m"] is None or mi < ep["open_m"]):
        ep["open_m"] = mi
    if mi is not None and kind in ("close", "error") and (ep["term_m"] is None or mi < ep["term_m"]):
        ep["term_m"], ep["term_kind"] = mi, kind
    ep["records"].append(rec)
    if kind in STATES:
        fd.points.append((tf, STATES[kind], kind))


def run(raw_root: str, ns: str, hour: str, out_dir: str, registry: Optional[str] = None,
        timing_dir: Optional[str] = None) -> tuple[str, Optional[dict]]:
    out = Path(out_dir)
    dest = out / f"coverage_{ns}_{hour}.json"
    if dest.exists():
        return "exists", None
    nsd = Path(raw_root) / ns
    sessions = []
    for sd in sorted(nsd.glob("session_*")):
        if sd.is_dir() and any((FILE_RE.match(n) or {}) and FILE_RE.match(n).group("hour") == hour
                               for n in os.listdir(sd)):
            sessions.append(sd)
    prev_h = time.strftime("%Y%m%d%H", time.gmtime(hour_bounds(hour)[0] - 3600))
    prev_p = out / f"coverage_{ns}_{prev_h}.json"
    try:
        prev = json.loads(prev_p.read_text())
    except (OSError, ValueError):
        prev = {}
    res = {"tool": "coverage.py", "tool_sha256": sha256_file(Path(__file__)), "namespace": ns, "hour": hour,
           "args": {"raw_root": raw_root, "registry": registry, "timing_dir": timing_dir, "seed_max_s": SEED_MAX_S},
           "made_at": time.time(), "note": "descriptive coverage; not a completeness certificate",
           "seeded_from": {"file": prev_p.name, "sha256": sha256_file(prev_p)} if prev else None, "sessions": {}}
    for sd in sessions:
        for n in os.listdir(sd):
            if n.endswith(".jsonl.part") and (FILE_RE.match(n) or {}) and FILE_RE.match(n).group("hour") == hour:
                return "not_ready", None
        ps = (prev.get("sessions") or {}).get(sd.name) or {}
        seed = (ps.get("feeds") or {}) if ps.get("status") == "ok" else {}     # Q130-1: never seed from bad input
        s = scan_session(sd, hour, seed)
        mp = sd / "session_manifest.json"
        try:
            sm = json.loads(mp.read_text())
            s["versions"] = {"session_manifest_sha256": sha256_file(mp),
                             **{k: sm.get(k) for k in ("build", "envelope", "args", "sources_sha256", "python", "host")}}
        except (OSError, ValueError):
            s["versions"] = "session manifest unreadable or missing"
        res["sessions"][sd.name] = s
    if registry:
        rp = Path(registry)
        try:
            reg = json.loads(rp.read_text())
            res["registry"] = {"file": rp.name, "sha256": sha256_file(rp)}
            lo, _ = hour_bounds(hour)
            res["markets"] = markets_of(reg, int(lo), res["sessions"])
        except (OSError, ValueError):
            res["registry"] = "missing or unreadable"
    if timing_dir:
        hits = sorted(Path(timing_dir).glob(f"*/timing_{hour}.json"))
        res["timing_evidence"] = [{"file": f"{h.parent.name}/{h.name}", "sha256": sha256_file(h)} for h in hits] \
            or "missing"
    res["status"] = "no_session" if not sessions else \
        ("ok" if all(s["status"] == "ok" for s in res["sessions"].values()) else "input_incomplete")
    out.mkdir(parents=True, exist_ok=True)
    tmp = out / f".{dest.name}.tmp{os.getpid()}"
    tmp.write_text(json.dumps(res, indent=1, default=str))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, dest)
    tmp.unlink()
    return res["status"], res


def markets_of(reg: dict, h0: int, sessions: dict) -> list:
    """The windows starting in the hour: registry entry (condition id, slug, legs and token ids, recorded captures),
    absent-window census records, and the PM feeds of the window seen in the hour (epochs, subscriptions)."""
    markets = reg.get("markets") if isinstance(reg.get("markets"), dict) else {}
    absent = reg.get("absent_windows") if isinstance(reg.get("absent_windows"), (dict, list)) else {}
    out = []
    for w in range(h0, h0 + 3600, 900):
        hits = [v for v in markets.values() if isinstance(v, dict) and v.get("window_ts") == w]
        feeds = {sn: {fn: {"epochs": sorted(f["epochs"]),
                           "subscriptions": sum(len(e["subscriptions"]) for e in f["epochs"].values())}
                      for fn, f in s["feeds"].items() if fn.endswith(f"-{w}")}
                 for sn, s in sessions.items()}
        ab = [a for a in (absent.values() if isinstance(absent, dict) else absent)
              if isinstance(a, dict) and a.get("window_ts") == w]
        out.append({"window_ts": w, "registered": len(hits),
                    "registry": [{"condition_id": v.get("condition_id"), "slug": v.get("slug"),
                                  "assets": [{k: a.get(k) for k in ("leg", "token_id")} for a in v.get("assets", [])],
                                  "captures": [{k: c.get(k) for k in ("feed", "session", "start_wall", "end_wall",
                                                                      "end_reason")} for c in v.get("captures", [])]}
                                 for v in hits],
                    "absent_window_census": ab, "pm_feeds": {sn: f for sn, f in feeds.items() if f}})
    return out


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_root")
    ap.add_argument("namespace")
    ap.add_argument("hour")
    ap.add_argument("out_dir")
    ap.add_argument("--registry")
    ap.add_argument("--timing-dir")
    a = ap.parse_args()
    try:
        st, _ = run(a.raw_root, a.namespace, a.hour, a.out_dir, a.registry, a.timing_dir)
    except Exception as e:  # noqa: BLE001
        print(f"coverage {a.namespace} {a.hour}: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    print(f"coverage {a.namespace} {a.hour}: {st}")
    sys.exit(3 if st == "not_ready" else 0)
