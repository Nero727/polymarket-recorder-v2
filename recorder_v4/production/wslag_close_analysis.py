"""wslag_close_analysis.py -- the per-close receive-queue analysis of DESIGN_QUALITY_OPS.md A17 (QMS #157 R1/R2;
#164 R1-R3): for every server close of a recorder's PM/PMB websocket in the observation window, the joined socket's
largest SAMPLED rx_queue over the PRE_S seconds before the close and the recorder's CPU-stall share there.  Read-only.
It reports sampled observations only: no backlog, cause or remedy statement (#157 R1, #164 R2).

Closes (from the hourly coverage files, the recorders' own records):
  - backup (namespace second, recorder_v4_aux): PMB-feed `error` records with detail "server_close", the code from
    close_code when recorded, else "unknown" (kept separate);
  - main (namespace dev, recorder_v4, the 10-10 build that decodes no code): PM-feed `error` records whose detail is a
    websocket close frame ("<websocket._abnf.ABNF object ...>"); code "unknown".
  Every other error record (client-side connection loss, ping/pong timeouts, the reassembly patch, subscribe, other
  feeds) is excluded.  Both lists are deduplicated across hourly files: the excluded counts are unique records.
Observations (#164 R1): every sample in [close - PRE_S, close + JOIN_S] must hold a VERIFIED observation of the unit:
an entry with no `unverified` flag, a socket list (not null) and no sampler read error for its PID, and the same
process identity (PID, start time, network namespace) throughout.  A missing, unverified or incomplete observation is
unknown, never "no socket": the close is then insufficient evidence.  At least MIN_SAMPLES samples before and MIN_AFTER
after the close are required, and no sampler pause may overlap the window.
Join (#157 R2, by the unit and the time window; a candidate join, not proof of the endpoint):
  - "close_wait": the unit's sockets ESTABLISHED (01) in the last sample at or before the close and in CLOSE_WAIT (08,
    the peer's FIN received) in a verified sample within JOIN_S after it;
  - "established_then_gone", only when no socket shows CLOSE_WAIT: the sockets ESTABLISHED before and absent from every
    verified sample within JOIN_S after.  This fallback does use disappearance, conditioned on a recorded close; the
    closed socket's descriptor otherwise lingers about 30 s.
  Several candidates decide only when they agree.
Per close: "sampled max rx_queue >= 1 MiB", "< 64 KiB", "in [64 KiB, 1 MiB)", or insufficient evidence (with the
reason).  The bounds are exploratory (#157 R1).  rx_queue is sampled once a second: a brief stall between samples, TLS
or client-library buffering, and path effects are not observed.
Output: one JSON line per close, then a summary per unit and code: closes, eligible, the categories, the joins, and
the shares; the window, the sampler's recorded pause seconds and the verified observations per unit.
Usage: python3 -I wslag_close_analysis.py WSLAG_DIR COVERAGE_DIR FROM_UTC TO_UTC   (e.g. 2026-10-20T12:57 ...)
"""
import calendar
import collections
import glob
import json
import os
import sys
import time

PRE_S, JOIN_S, MIN_SAMPLES, MIN_AFTER = 30.0, 5.0, 24, 4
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
    """(server closes, unique excluded error records by reason).  An hour's file and the next may repeat an epoch's
    records, so both lists are deduplicated by (unit, t, feed, detail)."""
    closes, excluded, seen_ex = [], collections.Counter(), set()

    def exclude(unit: str, why: str, r: dict, feed: str) -> None:
        key = (unit, round(r.get("t") or 0, 3), feed, str(r.get("detail")))
        if key not in seen_ex:
            seen_ex.add(key)
            excluded[(unit, why)] += 1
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
                            exclude(unit, "other feed " + feed.split(":")[0], r, feed)
                        elif ns == "second" and det == "server_close":
                            closes.append({"unit": unit, "t": r["t"], "feed": feed, "session": sid,
                                           "code": str(r.get("close_code") if r.get("close_code") is not None else "unknown")})
                        elif ns == "dev" and det.startswith("<websocket._abnf.ABNF object"):
                            closes.append({"unit": unit, "t": r["t"], "feed": feed, "session": sid, "code": "unknown"})
                        else:
                            exclude(unit, "not a server close: " + det[:40], r, feed)
    seen, out = set(), []
    for c in sorted(closes, key=lambda c: c["t"]):             # an hour's file and the next may repeat an epoch
        key = (c["unit"], round(c["t"], 3), c["feed"])
        if key not in seen:
            seen.add(key)
            out.append(c)
    return out, excluded


def observation(s: dict, unit: str):
    """The unit's VERIFIED observation in a sample (#164 R1), or None: no unit entry (no PID), an unverified
    observation (its two identity reads disagreed), an incomplete socket read (socks null), or a sampler read error for
    its PID (the error strings start with the PID).  None is unknown, never "no socket"."""
    x = s["u"].get(unit)
    if not isinstance(x, dict) or x.get("unverified") or not isinstance(x.get("socks"), list):
        return None
    pid = f"{x.get('pid')} "
    errs = s.get("err") or []
    if isinstance(errs, dict):
        errs = list(errs.values())
    if any(str(e).startswith(pid) for e in errs):
        return None
    return x


def ident(x: dict) -> tuple:
    return x.get("pid"), x.get("start"), x.get("netns")


def category(maxes: list) -> str:
    """The sampled maxima only (#164 R2): no backlog or cause statement."""
    if all(m >= MIB for m in maxes):
        return "sampled max rx_queue >= 1 MiB"
    if all(m < 64 * KIB for m in maxes):
        return "sampled max rx_queue < 64 KiB"
    if all(64 * KIB <= m < MIB for m in maxes):
        return "sampled max rx_queue in [64 KiB, 1 MiB)"
    return "insufficient evidence: the candidates disagree"


def analyse(c: dict, samples: list, pauses: list) -> dict:
    t, unit = c["t"], c["unit"]
    out = dict(c)
    w0 = t - PRE_S
    if any(p0 < t + JOIN_S and p1 > w0 for p0, p1 in pauses):
        out["category"] = "insufficient evidence: a sampler pause in the window"
        return out
    pre = [s for s in samples if w0 <= s["t"] <= t]
    post = [s for s in samples if t < s["t"] <= t + JOIN_S]
    out["samples"], out["samples_after"] = len(pre), len(post)
    pre_o, post_o = [observation(s, unit) for s in pre], [observation(s, unit) for s in post]
    if any(o is None for o in pre_o + post_o):
        out["category"] = "insufficient evidence: a missing, unverified or incomplete observation in the window"
        return out
    if len({ident(o) for o in pre_o + post_o}) != 1:
        out["category"] = "insufficient evidence: the process identity changed in the window"
        return out
    if len(pre) < MIN_SAMPLES or len(post) < MIN_AFTER:
        out["category"] = f"insufficient evidence: {len(pre)} samples before and {len(post)} after the close"
        return out
    # the closed connection: ESTABLISHED (01) in the last sample at or before the close, CLOSE_WAIT (08) -- the
    # peer's FIN received -- in a sample within JOIN_S after it (on the box the socket then disappears ~30 s later)
    before = {so[0] for so in pre_o[-1]["socks"] if so[3] == "01"}
    cands = sorted({so[0] for x in post_o for so in x["socks"] if so[3] == "08" and so[0] in before})
    out["join"] = "close_wait"
    if not cands:               # closed within a second: ESTABLISHED before, absent from every verified sample after
        present = {so[0] for x in post_o for so in x["socks"]}
        cands, out["join"] = sorted(before - present), "established_then_gone"
    out["candidates"] = cands
    if not cands:
        out["join"] = None
        out["category"] = "insufficient evidence: no socket of the unit went from ESTABLISHED to CLOSE_WAIT or gone"
        return out
    maxes = []
    for ino in cands:
        vals = [s2[1] for x in pre_o for s2 in x["socks"] if s2[0] == ino and s2[1] is not None]
        maxes.append(max(vals) if vals else -1)
    out["max_rx_by_candidate"] = maxes
    if any(m < 0 for m in maxes):
        out["category"] = "insufficient evidence: a candidate is not in the window's samples"
        return out
    cpu0, cpu1 = pre_o[0].get("cpu_some_us"), pre_o[-1].get("cpu_some_us")
    if isinstance(cpu0, int) and isinstance(cpu1, int) and pre[-1]["t"] > pre[0]["t"]:
        out["cpu_stall_share"] = round((cpu1 - cpu0) / 1e6 / (pre[-1]["t"] - pre[0]["t"]), 4)
    out["category"] = category(maxes)
    return out


def main(argv: list) -> int:
    wdir, cov, a_s, b_s = argv
    a, b = utc(a_s), utc(b_s)
    samples, gone, pauses = load_sampler(wdir, a, b)
    closes, excluded = load_closes(cov, a, b)
    rows = [analyse(c, samples, pauses) for c in closes]
    for r in rows:
        print(json.dumps(r))
    obs = [s for s in samples if a <= s["t"] < b]
    paused = sum(min(p1, b) - max(p0, a) for p0, p1 in pauses if p1 > a and p0 < b)
    valid = {u: sum(1 for s in obs if observation(s, u) is not None) for u, _ in UNITS.values()}
    summary = {"from": a_s, "to": b_s, "window_s": b - a, "samples": len(obs), "paused_s": round(paused, 1),
               "verified_observations_by_unit": valid,
               "pre_s": PRE_S, "join_s": JOIN_S, "min_samples": MIN_SAMPLES, "min_after": MIN_AFTER,
               "by_unit_code": {},
               "excluded_unique_error_records": {f"{u} | {why}": n for (u, why), n in sorted(excluded.items())}}
    groups = collections.defaultdict(list)
    for r in rows:
        groups[(r["unit"], r["code"])].append(r)
    for (unit, code), grp in sorted(groups.items()):
        cats = collections.Counter(r["category"] for r in grp)
        eligible = [r for r in grp if not r["category"].startswith("insufficient")]
        n = len(eligible)
        summary["by_unit_code"][f"{unit} code {code}"] = {
            "closes": len(grp), "eligible": n, "categories": dict(cats),
            "joins": dict(collections.Counter(str(r.get("join")) for r in grp)),
            "share_ge_1MiB": round(sum(1 for r in eligible if r["category"].endswith(">= 1 MiB")) / n, 3) if n else None,
            "share_lt_64KiB": round(sum(1 for r in eligible if r["category"].endswith("< 64 KiB")) / n, 3) if n else None,
        }
    print(json.dumps({"summary": summary}, indent=1))
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 5:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1:]))
