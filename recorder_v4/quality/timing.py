"""timing.py -- recorder v4 research-quality pipeline, part 3 A: timing evidence for one UTC hour (DESIGN_TIMING.md,
approved QMS #114r2).  Descriptive diagnostics only: observed clock differences, order, gaps, load and the local
reference-clock estimate.  It identifies no latency, no venue clock offset and no cross-feed lead.

Reads the hour's chunk files of one session (pm, spot, ref, ctrl) in one streaming pass: every gz is hashed while it is
decompressed and checked against its manifest at the end (a mismatch makes the hour FAILED).  Memory is bounded:
delays and gaps go into sparse 0.1 ms histograms, per-second values are reduced as each second closes.

Per feed x event type (T0-T3):
  T0 venue-time field presence, parse failures, digits, quantization (whole seconds, 10 ms), ties with the previous
     event of the same connection (within the hour);
  T1 d = t - venue_time in ms (an observed difference of two clocks, not a latency): n, p0.1/p1/p50/p95/p99/max,
     the counts below p1 and above p99, the share below zero; quantiles are exact to 0.1 ms (histogram resolution);
  T2 per connection: monotonic receive gaps (histogram), venue-time inversions (count, largest), bunching (receive
     gap < 1 ms while venue time advanced >= 50 ms);
  T3 per feed family: per-second counts; within-second spread of d (p99 - p50, seconds with >= 10 values); burst
     seconds by the frozen predicate (count >= 20 and >= 3 x the hour's median per-second count over all 3600
     seconds, OR, for venue-timed feeds, spread >= 3 x the hour's median spread) with the flagged fraction; heartbeat
     payload ages and sink queue ages as 30-s samples.
T4 local reference clock: each chrony record (offset, root delay, root dispersion, skew, update interval, leap status)
   with B_ref = |offset| + root_delay/2 + root_dispersion (chrony's estimate at the sample); the sampled (t - m)
   offset and its steps (segments.Clock rule).
Evidence status: local wall-clock error BOUNDED only under chrony's model at its samples; venue clock offset, path
and callback delay and differential latency UNBOUNDED.

Usage:  python timing.py SESSION_DIR YYYYMMDDHH OUT_JSON
"""
from __future__ import annotations

import datetime as dt
import glob
import hashlib
import json
import os
import re
import sys
import time
import zlib
from collections import Counter, defaultdict
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import segments as sg  # noqa: E402

STREAMS = ("pm", "spot", "ref", "ctrl")
RES = 10                                  # histogram units per ms (0.1 ms)
BUNCH_GAP_NS = 1_000_000
BUNCH_VENUE_MS = 50
SPREAD_MIN_N = 10
BURST_MIN_COUNT = 20
BURST_FACTOR = 3.0
QS = (0.001, 0.01, 0.5, 0.95, 0.99)
CHRONY = {"offset": r"System time\s*:\s*([\d.]+) seconds (slow|fast)", "root_delay": r"Root delay\s*:\s*([\d.]+)",
          "root_dispersion": r"Root dispersion\s*:\s*([\d.]+)", "skew_ppm": r"Skew\s*:\s*([\d.]+)",
          "update_interval_s": r"Update interval\s*:\s*([\d.]+)", "leap": r"Leap status\s*:\s*(\S+)"}


class Hist:
    """Sparse histogram in 0.1 ms units; exact quantiles to that resolution."""

    def __init__(self) -> None:
        self.c: Counter = Counter()
        self.n = 0

    def add(self, ms: float) -> None:
        self.c[int(round(ms * RES))] += 1
        self.n += 1

    def summary(self) -> dict:
        if not self.n:
            return {"n": 0}
        keys = sorted(self.c)
        out = {"n": self.n, "min_ms": keys[0] / RES, "max_ms": keys[-1] / RES,
               "share_below_zero": round(sum(v for k, v in self.c.items() if k < 0) / self.n, 6)}
        targets = [(q, max(1, int(-(-q * self.n // 1)))) for q in QS]      # rank ceil(q n), 1-based
        cum, ti = 0, 0
        for k in keys:
            cum += self.c[k]
            while ti < len(targets) and cum >= targets[ti][1]:
                out[f"p{targets[ti][0] * 100:g}_ms"] = k / RES
                ti += 1
        p1, p99 = out.get("p1_ms"), out.get("p99_ms")
        out["n_below_p1"] = sum(v for k, v in self.c.items() if k / RES < p1)
        out["n_above_p99"] = sum(v for k, v in self.c.items() if k / RES > p99)
        return out


def quantile(vals: list, q: float) -> float:
    s = sorted(vals)
    return s[max(0, -(-int(q * len(s) * 1000) // 1000) - 1)] if s else 0.0


class Second:
    """Per-second values of one feed family, reduced when the second closes."""

    def __init__(self) -> None:
        self.cur: dict[int, list] = {}
        self.counts: Counter = Counter()
        self.spread: dict[int, float] = {}

    def add(self, sec: int, d_ms: Optional[float]) -> None:
        self.counts[sec] += 1
        if d_ms is not None:
            self.cur.setdefault(sec, []).append(d_ms)

    def close_before(self, sec: int) -> None:
        for s in [s for s in self.cur if s < sec]:
            v = self.cur.pop(s)
            if len(v) >= SPREAD_MIN_N:
                self.spread[s] = quantile(v, 0.99) - quantile(v, 0.5)

    def bursts(self, secs: range, venue_timed: bool) -> dict:
        self.close_before(10 ** 15)
        counts = [self.counts.get(s, 0) for s in secs]
        med_c = sorted(counts)[(len(counts) - 1) // 2] if counts else 0
        spreads = sorted(self.spread.values())
        med_s = spreads[(len(spreads) - 1) // 2] if spreads else None
        flags = {}
        for s in secs:
            c = self.counts.get(s, 0)
            by_count = c >= BURST_MIN_COUNT and c >= BURST_FACTOR * med_c
            by_spread = venue_timed and s in self.spread and med_s is not None and self.spread[s] >= BURST_FACTOR * med_s
            if by_count or by_spread:
                flags[s] = "count" if by_count and not by_spread else ("spread" if by_spread and not by_count else "both")
        return {"seconds": len(counts), "median_count": med_c, "max_count": max(counts) if counts else 0,
                "seconds_with_spread": len(spreads), "median_spread_ms": med_s,
                "max_spread_ms": spreads[-1] if spreads else None,
                "burst_seconds": len(flags), "burst_fraction": round(len(flags) / len(counts), 6) if counts else None,
                "burst_by": dict(Counter(flags.values())), "burst_list": sorted(flags)[:200]}


class Conn:
    """T2 per connection (feed, epoch)."""

    def __init__(self) -> None:
        self.last_m: Optional[int] = None
        self.last_v: Optional[int] = None
        self.gaps = Hist()
        self.inversions = 0
        self.largest_inversion_ms = 0
        self.bunched = 0
        self.msgs = 0

    def step(self, m: int, v: Optional[int]) -> None:
        self.msgs += 1
        if self.last_m is not None:
            gap = m - self.last_m
            self.gaps.add(gap / 1e6)
            if v is not None and self.last_v is not None:
                if v < self.last_v:
                    self.inversions += 1
                    self.largest_inversion_ms = max(self.largest_inversion_ms, self.last_v - v)
                elif gap < BUNCH_GAP_NS and v - self.last_v >= BUNCH_VENUE_MS:
                    self.bunched += 1
        self.last_m = m
        if v is not None:
            self.last_v = v if self.last_v is None else max(self.last_v, v)


def inv_key() -> dict:
    return Counter()


def parse_iso_ms(s: str) -> Optional[float]:
    try:
        return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000.0
    except (ValueError, AttributeError):
        return None


class Hour:
    def __init__(self, hour: str) -> None:
        self.hour = hour
        self.inv: dict[tuple, Counter] = defaultdict(Counter)
        self.d: dict[tuple, Hist] = defaultdict(Hist)
        self.conns: dict[tuple, Conn] = defaultdict(Conn)
        self.last_ev_ts: dict[tuple, int] = {}
        self.sec: dict[str, Second] = defaultdict(Second)
        self.venue_timed = {"PM": True, "BIN_TRADE": True, "CB": True, "POLYBOLT": True, "BIN": False}
        self.offsets: list[tuple[int, float]] = []
        self.clock: list[dict] = []
        self.heartbeats: list[dict] = []
        self.lifecycle: Counter = Counter()

    def venue(self, key: tuple, conn: tuple, v: Optional[int], present: bool) -> None:
        c = self.inv[key]
        c["n"] += 1
        if not present:
            c["absent"] += 1
            return
        if v is None:
            c["unparseable"] += 1
            return
        c["digits_%d" % len(str(abs(v)))] += 1
        c["on_whole_second"] += v % 1000 == 0
        c["on_10ms"] += v % 10 == 0
        if self.last_ev_ts.get(conn) == v:
            c["tie_with_previous_event_of_connection"] += 1
        self.last_ev_ts[conn] = v

    def env(self, e: dict) -> None:
        st, k, f = e["st"], e["k"], e["f"]
        fam = f.split(":")[0]
        conn = (f, e["e"])
        if st == "ctrl":
            if k == "status":
                try:
                    p = json.loads(e["p"])
                except (ValueError, TypeError):
                    return
                if p.get("event") == "clock":
                    self.clock.append(chrony(p, e))
                elif p.get("event") == "heartbeat":
                    self.heartbeats.append({"t": e["t"], "feeds": {x.get("feed"): x.get("payload_age_s")
                                                                    for x in p.get("feeds") or []},
                                            "sink": {kk: vv for kk, vv in (p.get("sink") or {}).items()
                                                     if "age" in kk or "queue" in kk}})
            return
        if k in ("open", "close", "reconnect"):
            self.lifecycle[(fam, k)] += 1
            return
        if k != "msg":
            return
        m, t = e["m"], e["t"]
        sec = m // 1_000_000_000
        if not self.offsets or m - self.offsets[-1][0] >= 1_000_000_000:
            self.offsets.append((m, t))
        try:
            p = json.loads(e["p"]) if isinstance(e["p"], str) else None
        except ValueError:
            p = None
        msg_v: Optional[int] = None
        d_first: Optional[float] = None
        if fam == "PM":
            if p is None:
                self.inv[("PM", "unparseable_payload")]["n"] += 1
            for i, ev in enumerate(p if isinstance(p, list) else [p] if isinstance(p, dict) else []):
                if not isinstance(ev, dict):
                    continue
                et = str(ev.get("event_type"))
                raw = ev.get("timestamp")
                v = int(raw) if isinstance(raw, (int, str)) and str(raw).lstrip("-").isdigit() else None
                self.venue(("PM", et), conn, v, raw is not None)
                if v is not None:
                    d = t * 1000.0 - v
                    self.d[("PM", et)].add(d)
                    if msg_v is None:
                        msg_v, d_first = v, d
            if d_first is not None:
                self.d[("PM", "message")].add(d_first)
        elif f == "BIN_TRADE" and isinstance(p, dict):
            E, T = p.get("E"), p.get("T")
            self.venue(("BIN_TRADE", "E"), conn, E if isinstance(E, int) else None, "E" in p)
            if isinstance(E, int):
                msg_v, d_first = E, t * 1000.0 - E
                self.d[("BIN_TRADE", "t-E")].add(d_first)
                if isinstance(T, int):
                    self.d[("BIN_TRADE", "E-T")].add(float(E - T))
        elif f == "CB" and isinstance(p, dict) and p.get("type") == "ticker":
            ms = parse_iso_ms(p.get("time")) if p.get("time") else None
            self.venue(("CB", "ticker"), conn, int(ms) if ms is not None else None, "time" in p)
            if ms is not None:
                msg_v, d_first = int(ms), t * 1000.0 - ms
                self.d[("CB", "ticker")].add(d_first)
        elif f == "POLYBOLT" and isinstance(p, dict):
            ch = str(p.get("channel"))
            ts = p.get("ts")
            self.venue(("POLYBOLT", ch), conn, ts if isinstance(ts, int) else None, "ts" in p)
            if isinstance(ts, int):
                msg_v, d_first = ts, t * 1000.0 - ts
                self.d[("POLYBOLT", ch)].add(d_first)
        elif f == "BIN":
            self.inv[("BIN", "quote")]["n"] += 1
        self.conns[conn].step(m, msg_v)
        s = self.sec[fam]
        s.add(sec, d_first)
        if len(s.cur) > 8:
            s.close_before(sec - 3)

    def result(self) -> dict:
        h0 = sg.hour_start(self.hour)
        clock = sg.Clock(self.offsets)
        lo = min((m for m, _ in self.offsets), default=0) // 1_000_000_000
        secs = range(lo, lo + 3600) if self.offsets else range(0)
        fams = defaultdict(lambda: {"connections": 0, "msgs": 0, "inversions": 0, "largest_inversion_ms": 0,
                                    "bunched": 0, "gaps": Hist()})
        for (f, ep), c in self.conns.items():
            x = fams[f.split(":")[0]]
            x["connections"] += 1
            x["msgs"] += c.msgs
            x["inversions"] += c.inversions
            x["largest_inversion_ms"] = max(x["largest_inversion_ms"], c.largest_inversion_ms)
            x["bunched"] += c.bunched
            for kk, vv in c.gaps.c.items():
                x["gaps"].c[kk] += vv
            x["gaps"].n += c.gaps.n
        return {
            "hour": self.hour, "hour_start_unix": h0,
            "T0": {"/".join(k): dict(v) for k, v in sorted(self.inv.items())},
            "T1_delay_ms": {"/".join(k): v.summary() for k, v in sorted(self.d.items())},
            "T2_order_gaps": {f: {**{kk: vv for kk, vv in x.items() if kk != "gaps"},
                                  "receive_gap_ms": x["gaps"].summary()} for f, x in sorted(fams.items())},
            "T3_load": {"per_family": {f: s.bursts(secs, self.venue_timed.get(f, False)) for f, s in sorted(self.sec.items())},
                        "lifecycle": {"/".join(k): v for k, v in sorted(self.lifecycle.items())},
                        "heartbeats_30s_samples": self.heartbeats},
            "T4_clock": {"chrony": self.clock, "t_minus_m": clock.summary()},
            "evidence_status": {"local_wall_clock_error": "BOUNDED only under chrony's model at its samples"
                                if self.clock else "UNBOUNDED (no clock record in the hour)",
                                "venue_clock_offset": "UNBOUNDED", "path_and_callback_delay": "UNBOUNDED",
                                "differential_latency_between_feeds": "UNBOUNDED"},
        }


def chrony(p: dict, e: dict) -> dict:
    txt = p.get("chrony") or ""
    out = {"t": e["t"], "m": e["m"]}
    for k, rx in CHRONY.items():
        mm = re.search(rx, txt)
        if not mm:
            out[k] = None
        elif k == "offset":
            out[k] = float(mm.group(1)) * (-1 if mm.group(2) == "slow" else 1)
        elif k == "leap":
            out[k] = mm.group(1)
        else:
            out[k] = float(mm.group(1))
    if None not in (out.get("offset"), out.get("root_delay"), out.get("root_dispersion")):
        out["B_ref_s"] = abs(out["offset"]) + out["root_delay"] / 2 + out["root_dispersion"]
    return out


def run(view: str, hour: str, out_json: str) -> dict:
    t0 = time.time()
    sd = Path(view)
    try:                                         # on the recorder box the session manifest is readable by its owner only
        session = json.load(open(sd / "session_manifest.json", encoding="utf-8")).get("raw_session")
    except (PermissionError, FileNotFoundError):
        session = sd.name[len("session_"):] if sd.name.startswith("session_") else None
    files, bad = [], []
    H = Hour(hour)
    mans = []
    names = os.listdir(sd)                       # raises when the directory is unreadable (glob would return nothing)
    for n in sorted(names):
        mm = re.match(r"^([a-z]+)_.+_(\d{10})_\d{3}\.manifest\.json$", n)
        if mm and mm.group(1) in STREAMS and mm.group(2) == hour and ".failed." not in n and ".recovered." not in n:
            mans.append(json.load(open(sd / n, encoding="utf-8")))
    for m in sorted(mans, key=lambda x: (x["stream"], x["first_ordinal"])):
        h = hashlib.sha256()
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        rest, n = b"", 0
        with open(sd / m["gz"], "rb") as f:
            for blk in iter(lambda: f.read(1 << 20), b""):
                h.update(blk)
                data = dec.decompress(blk)
                while dec.eof and dec.unused_data:
                    extra = dec.unused_data
                    dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    data += dec.decompress(extra)
                parts = (rest + data).split(b"\n")
                rest = parts.pop()
                for ln in parts:
                    H.env(json.loads(ln))
                    n += 1
        if h.hexdigest() != m["gz_sha256"] or n != m["raw_lines"] or rest:
            bad.append(m["gz"])
        files.append({"gz": m["gz"], "gz_sha256": m["gz_sha256"], "lines": n})
    res = {"tool": "timing.py", "design": "DESIGN_TIMING.md section A (QMS #114r2)",
           "tool_sha256": sg.sha(Path(__file__)), "session": session,
           "status": "FAILED" if bad else ("OK" if files else "NO_INPUT"), "failed_files": bad, "files": files,
           **H.result(), "runtime_s": round(time.time() - t0, 1)}
    tmp = Path(out_json + ".tmp")
    tmp.write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    tmp.replace(out_json)
    return res


if __name__ == "__main__":
    r = run(*sys.argv[1:4])
    print(r["status"], r["hour"], "files", len(r["files"]), "runtime", r["runtime_s"], "s")
    sys.exit(0 if r["status"] == "OK" else 2)
