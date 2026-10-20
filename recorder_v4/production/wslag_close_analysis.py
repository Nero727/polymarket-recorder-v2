"""wslag_close_analysis.py -- the per-close receive-backlog analysis of DESIGN_QUALITY_OPS.md A17 (QMS #157 R1/R2):
for every server close of a recorder's PM/PMB websocket in the observation window, the closed connection's largest
rx_queue over the PRE_S seconds before the close and the recorder's CPU-pressure growth there.  Read-only.

Closes (from the hourly coverage files, the recorder's own records):
  - backup (namespace second, recorder_v4_aux): PMB-feed `error` records with detail "server_close" and a
    close_code (1013, 1001, ...);
  - main (namespace dev, recorder_v4, the 10-10 build that decodes no code): PM-feed `error` records whose detail is a
    websocket close frame ("<websocket._abnf.ABNF object ...>"); code "unknown".
  Every other error record (reassembly patch, subscribe, client exceptions, other feeds) is counted as excluded.
Join (#157 R2: by the unit and the time window): the candidates are the unit's sockets that were ESTABLISHED (state
01) in the last sample at or before the close and are in CLOSE_WAIT (08, the server's FIN received) in a sample within
JOIN_S after it (join "close_wait").  On the box such a socket disappears about 30 s later, so a disappearance alone is
not the key: other sockets come and go meanwhile.  Only when no socket shows CLOSE_WAIT, the sockets ESTABLISHED before
and absent from every sample within JOIN_S after are the candidates (join "established_then_gone"; a socket closed
within a second); several of them decide only when they agree.  A candidate's rx_queue series is its value in every sample over [close - PRE_S, close].
Per close (R1: no cause verdicts), one of:
  - observed backlog >= 1 MiB      every candidate's max rx_queue >= 1 MiB;
  - no observed backlog >= 64 KiB  every candidate's max rx_queue < 64 KiB;
  - between                        every candidate's max lies in [64 KiB, 1 MiB);
  - insufficient evidence          no candidate, candidates that disagree, a sampler pause or a unit read error in
                                   the window, or fewer than MIN_SAMPLES samples in it.
The 1 MiB / 64 KiB bounds are exploratory summaries (R1).  A low rx_queue does not exclude brief stalls, TLS or
userspace buffering, or path effects.
Output: one JSON line per close, then a summary per unit and code with eligible and excluded counts, the shares, and the
observation time (the sampled seconds).
Usage: python3 -I wslag_close_analysis.py WSLAG_DIR COVERAGE_DIR FROM_UTC TO_UTC   (e.g. 2026-10-20T12:57 ...)
"""
import calendar
import collections
import glob
import json
import os
import sys
import time

PRE_S, JOIN_S, MIN_SAMPLES = 30.0, 5.0, 24
KIB, MIB = 1024, 1024 * 1024
UNITS = {"dev": ("recorder_v4", "PM:"), "second": ("recorder_v4_aux", "PMB:")}


def utc(s: str) -> float:
    return float(calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M")))


def load_sampler(d: str, a: float, b: float):
    """(samples sorted by t, gone events [(t, unit, inode, remote)], pauses [(t0, t1)])"""
    samples, gone, pauses, open_pause = [], [], [], None
    for f in sorted(glob.glob(os.path.join(d, "wslag_*.jsonl"))):
        for ln in open(f, encoding="utf-8"):
            try:
                r = json.loads(ln)
            except ValueError:
                continue
            t = r.get("t")
            if t is None or t < a - 3600 or t > b + 3600:
                continue
            k = r.get("k")
            if k == "pause":
                open_pause = t
            elif k == "resume":
                pauses.append((open_pause if open_pause is not None else t - r.get("paused_s", 0), t))
                open_pause = None
            elif k == "s":
                samples.append(r)
                for e in r.get("ev") or []:
                    if e.get("ev") == "gone":
                        gone.append((t, e.get("unit"), e.get("inode"), e.get("remote")))
    if open_pause is not None:
        pauses.append((open_pause, float("inf")))
    samples.sort(key=lambda r: r["t"])
    return samples, gone, pauses


def load_closes(cov: str, a: float, b: float):
    closes, excluded = [], collections.Counter()
    for p in sorted(glob.glob(os.path.join(cov, "coverage_*_*.json"))):
        ns = os.path.basename(p).split("_")[1]
        if ns not in UNITS:
            continue
        unit, prefix = UNITS[ns]
        try:
            doc = json.load(open(p, encoding="utf-8"))
        except (OSError, ValueError):
            excluded[(unit, "unreadable coverage file")] += 1
            continue
        for sid, s in (doc.get("sessions") or {}).items():
            for feed, fx in (s.get("feeds") or {}).items():
                for ep, e in (fx.get("epochs") or {}).items():
                    for r in e.get("records") or []:
                        if r.get("kind") != "error" or not (a <= (r.get("t") or 0) < b):
                            continue
                        det = str(r.get("detail") or "")
                        if not feed.startswith(prefix):
                            excluded[(unit, "other feed " + feed.split(":")[0])] += 1
                        elif ns == "second" and det == "server_close":
                            closes.append({"unit": unit, "t": r["t"], "feed": feed, "session": sid,
                                           "code": str(r.get("close_code") if r.get("close_code") is not None else "unknown")})
                        elif ns == "dev" and det.startswith("<websocket._abnf.ABNF object"):
                            closes.append({"unit": unit, "t": r["t"], "feed": feed, "session": sid, "code": "unknown"})
                        else:
                            excluded[(unit, "not a server close: " + det[:40])] += 1
    seen, out = set(), []
    for c in sorted(closes, key=lambda c: c["t"]):             # an hour's file and the next may repeat an epoch
        key = (c["unit"], round(c["t"], 3), c["feed"])
        if key not in seen:
            seen.add(key)
            out.append(c)
    return out, excluded


def unit_error(s: dict, unit: str) -> bool:
    """A failed read for the unit in this sample (R2: null plus an error entry)."""
    e = s.get("err")
    if isinstance(e, dict):
        return bool(e.get(unit))
    if isinstance(e, list):
        return any((x.get("unit") == unit) if isinstance(x, dict) else (unit in str(x)) for x in e)
    return bool(e)


def category(maxes: list) -> str:
    if all(m >= MIB for m in maxes):
        return "observed backlog >= 1 MiB"
    if all(m < 64 * KIB for m in maxes):
        return "no observed backlog >= 64 KiB"
    if all(64 * KIB <= m < MIB for m in maxes):
        return "between 64 KiB and 1 MiB"
    return "insufficient evidence: the candidates disagree"


def analyse(c: dict, samples: list, gone: list, pauses: list) -> dict:
    t, unit = c["t"], c["unit"]
    out = dict(c)
    w0 = t - PRE_S
    if any(p0 < t + JOIN_S and p1 > w0 for p0, p1 in pauses):
        out["category"] = "insufficient evidence: a sampler pause in the window"
        return out
    win = [s for s in samples if w0 <= s["t"] <= t]
    us = [s["u"].get(unit) for s in win]
    if any(not isinstance(x, dict) for x in us) or any(unit_error(s, unit) for s in win):
        out["category"] = "insufficient evidence: a unit read error in the window"
        return out
    out["samples"] = len(win)
    if len(win) < MIN_SAMPLES:
        out["category"] = f"insufficient evidence: {len(win)} samples in the window"
        return out
    # the closed connection: ESTABLISHED (01) in the last sample at or before the close, CLOSE_WAIT (08) -- the
    # server's FIN received -- in a sample within JOIN_S after it (on the box the socket then disappears ~30 s later)
    before = {so[0] for so in (us[-1].get("socks") or []) if so[3] == "01"}
    after = [s["u"].get(unit) or {} for s in samples if t < s["t"] <= t + JOIN_S]
    cands = sorted({so[0] for x in after for so in (x.get("socks") or []) if so[3] == "08" and so[0] in before})
    out["join"] = "close_wait"
    if not cands and after:     # closed within a second: ESTABLISHED before, absent from every sample after
        present = {so[0] for x in after for so in (x.get("socks") or [])}
        cands, out["join"] = sorted(before - present), "established_then_gone"
    out["candidates"] = cands
    if not cands:
        out["category"] = "insufficient evidence: no socket of the unit went from ESTABLISHED to CLOSE_WAIT or gone"
        return out
    maxes = []
    for ino in cands:
        vals = [s2[1] for x in us for s2 in (x.get("socks") or []) if s2[0] == ino and s2[1] is not None]
        maxes.append(max(vals) if vals else -1)
    out["max_rx_by_candidate"] = maxes
    if any(m < 0 for m in maxes):
        out["category"] = "insufficient evidence: a candidate is not in the window's samples"
        return out
    cpu0, cpu1 = us[0].get("cpu_some_us"), us[-1].get("cpu_some_us")
    if isinstance(cpu0, int) and isinstance(cpu1, int) and win[-1]["t"] > win[0]["t"]:
        out["cpu_stall_share"] = round((cpu1 - cpu0) / 1e6 / (win[-1]["t"] - win[0]["t"]), 4)
    out["category"] = category(maxes)
    return out


def main(argv: list) -> int:
    wdir, cov, a_s, b_s = argv
    a, b = utc(a_s), utc(b_s)
    samples, gone, pauses = load_sampler(wdir, a, b)
    closes, excluded = load_closes(cov, a, b)
    rows = [analyse(c, samples, gone, pauses) for c in closes]
    for r in rows:
        print(json.dumps(r))
    obs = [s for s in samples if a <= s["t"] < b]
    paused = sum(min(p1, b) - max(p0, a) for p0, p1 in pauses if p1 > a and p0 < b)
    summary = {"from": a_s, "to": b_s, "window_s": b - a, "samples": len(obs), "paused_s": round(paused, 1),
               "pre_s": PRE_S, "join_s": JOIN_S, "min_samples": MIN_SAMPLES, "by_unit_code": {},
               "excluded_errors": {f"{u} | {why}": n for (u, why), n in sorted(excluded.items())}}
    groups = collections.defaultdict(list)
    for r in rows:
        groups[(r["unit"], r["code"])].append(r)
    for (unit, code), grp in sorted(groups.items()):
        cats = collections.Counter(r["category"] for r in grp)
        eligible = [r for r in grp if not r["category"].startswith("insufficient")]
        n = len(eligible)
        summary["by_unit_code"][f"{unit} code {code}"] = {
            "closes": len(grp), "eligible": n, "categories": dict(cats),
            "share_ge_1MiB": round(sum(1 for r in eligible if r["category"].startswith("observed")) / n, 3) if n else None,
            "share_lt_64KiB": round(sum(1 for r in eligible if r["category"].startswith("no observed")) / n, 3) if n else None,
        }
    print(json.dumps({"summary": summary}, indent=1))
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 5:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1:]))
