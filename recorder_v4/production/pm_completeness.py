"""pm_completeness.py -- daily trade-notification completeness report (DESIGN_RESEARCH_READY.md F1; QMS #139r2).

PARTIAL EVIDENCE, NOT A COMPLETENESS CERTIFICATE.  Reads only the chain check's outputs (pm_chain_<wts>.json and
state.json in its directory) and, for the book-message indicators, the validation results (segments directory).
Writes PM_DIR/pm_completeness_<YYYYMMDD>.json once (temporary file, fsync, hard link) when the day is final: every
hour of the day has been enqueued by the chain check (state.next_hour >= the next midnight) and no sampled window of
the day is pending.  Every enqueued sampled window ends with a result (an expired one as INCONCLUSIVE, inputs_expired).
  frame        the 96 windows of the day: sampled (one per hour: the smallest sha256(str(window_ts)), fixed in
               advance and independent of the data), checked, unavailable with the reason (before the check started,
               or no decided outcome for the source: INCONCLUSIVE with its reasons).
  per source   main, backup and union, over the windows with a decided outcome (MISSING or NO_CERTAIN_MISS):
               n windows, k windows with >= 1 certain miss, core groups, certain misses, the pooled proportion
               (DESCRIPTIVE only), the per-window distribution, capture-partial windows; the window-level share k/n
               and its one-sided Clopper-Pearson 95 % upper bound, CONDITIONAL on (a) the hash selection behaving like
               a random sample of the frame and (b) unavailable checks being unrelated to misses; n = 0 gives no bound.
               No population bound on the share of missed trades is stated (unknown).
  rolling      the same over the 7 and 30 days ending on the day, final days only (non-final days are listed).
  indicators   descriptive book-message indicators of the day from the validation results: windows by status,
               rebases and rebases that changed the rebuilt book, G10 comparable and mismatching polls.  Detected loss
               intervals and backup-only messages are not available in this version (stated).
Catch-up (no day without a report): `pm_completeness.py PM_DIR --catchup SINCE [SEGMENTS_DIR]` visits every day from
SINCE to yesterday, oldest first, writes each final day that has no report (at most CATCHUP_MAX per call; the next call
resumes) and reports each day that is still not final.
Usage: pm_completeness.py PM_DIR YYYYMMDD [SEGMENTS_DIR]
       pm_completeness.py PM_DIR --catchup SINCE [SEGMENTS_DIR]
Exit 0 = written, present or caught up; 3 = not final yet (single day); 1 = error.
"""
from __future__ import annotations

import calendar
import glob
import hashlib
import json
import math
import os
import sys
import time
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pm_chain_check as C  # noqa: E402

SOURCES = ("main", "backup", "union")
DECIDED = ("MISSING", "NO_CERTAIN_MISS")
ALPHA = 0.05
CATCHUP_MAX = 7
BINS = (("0", 0, 0), ("1-2", 1, 2), ("3-9", 3, 9), ("10-99", 10, 99), ("100+", 100, None))
ASSUMPTIONS = [
    "(a) the hash selection behaves like a random sample of the frame; it is fixed in advance and independent of the "
    "data, which does not prove randomness with respect to misses",
    "(b) unavailable checks are unrelated to misses",
]
LIMITS = [
    "only on-chain settlements are visible; quotes and book changes are not covered",
    "certain misses are lower bounds within the checked windows",
    "unsampled windows get no individual completeness statement",
    "the pooled proportion is descriptive; no population bound on the share of missed trades is stated",
    "a source with a partial capture counts settlements outside its capture span (they describe the capture)",
]


def binom_cdf(k: int, n: int, p: float) -> float:
    return sum(math.comb(n, i) * p ** i * (1 - p) ** (n - i) for i in range(k + 1))


def cp_upper(k: int, n: int, alpha: float = ALPHA) -> Optional[float]:
    """One-sided Clopper-Pearson upper bound: the p with P(X <= k | n, p) = alpha; None when n = 0."""
    if n == 0:
        return None
    if k >= n:
        return 1.0
    lo, hi = k / n, 1.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if binom_cdf(k, n, mid) > alpha:
            lo = mid
        else:
            hi = mid
    return hi


def day_rows(pm: Path, day: str, state: dict) -> Optional[list]:
    """The 96 windows of the day, or None while the day is not final."""
    d0 = calendar.timegm(time.strptime(day, "%Y%m%d"))
    if int(state.get("next_hour", 0)) < d0 + 86400:
        return None                                                   # an hour of the day is not enqueued yet
    pending = {int(w) for w in state.get("pending", {})}
    known = sorted({int(p.name[len("pm_chain_"):-len(".json")]) for p in pm.glob("pm_chain_*.json")
                    if p.name[len("pm_chain_"):-len(".json")].isdigit()} | pending)
    rows = []
    for k in range(96):
        wts = d0 + k * C.WINDOW_S
        sampled = wts in C.windows_of_hour(wts - wts % 3600, False)
        row = {"window_ts": wts, "sampled": sampled, "checked": False}
        rp = pm / f"pm_chain_{wts}.json"
        if rp.exists():
            r = json.loads(rp.read_text())
            row.update(checked=True, file=rp.name, sha256=hashlib.sha256(rp.read_bytes()).hexdigest(),
                       outcome={s: (r.get("outcome") or {}).get(s, {}) for s in SOURCES},
                       capture=r.get("capture") if isinstance(r.get("capture"), dict) else None)
        elif sampled and wts in pending:
            return None
        elif sampled:
            row["reason"] = "before the chain check started" if not known or wts < known[0] else "no result"
        rows.append(row)
    return rows


def stats(rows: list) -> dict:
    out = {}
    for s in SOURCES:
        n = k = groups = misses = partial = 0
        dist = {b[0]: 0 for b in BINS}
        unavailable: dict = {}
        for r in rows:
            if not r.get("sampled"):
                continue
            o = (r.get("outcome") or {}).get(s) or {}
            if o.get("outcome") not in DECIDED:
                why = (r.get("reason") or "; ".join(map(str, o.get("reasons") or [])) or str(o.get("outcome"))
                       if r.get("checked") else r.get("reason") or "no result")
                unavailable[why] = unavailable.get(why, 0) + 1
                continue
            m = int(o.get("missing_certain_groups") or 0)
            n += 1
            k += m > 0
            groups += int(o.get("core_groups") or 0)
            misses += m
            partial += bool(((r.get("capture") or {}).get(s) or {}).get("partial")) if s != "union" else 0
            for name, lo, hi in BINS:
                if m >= lo and (hi is None or m <= hi):
                    dist[name] += 1
        out[s] = {"windows_decided": n, "windows_with_certain_miss": k,
                  "window_share": (k / n) if n else None,
                  "window_share_upper_95_conditional": cp_upper(k, n),
                  "core_groups": groups, "certain_misses": misses,
                  "pooled_proportion_descriptive": (misses / groups) if groups else None,
                  "per_window_certain_misses": dist, "capture_partial_windows": partial if s != "union" else None,
                  "unavailable": unavailable}
    return out


def g10_counters(p: Path) -> Optional[tuple]:
    """(compatible, mismatch) of the primary stream from a G10 evidence file, or None unless the file is readable and
    carries evidence.classes.pm with both counters as non-negative integers (QMS #141 R1: a readable file is not by
    itself usable evidence; absent counters are never read as zero)."""
    try:
        cls = json.loads(p.read_text())["evidence"]["classes"]["pm"]
        a, b = cls["compatible"], cls["mismatch"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if any(isinstance(x, bool) or not isinstance(x, int) or x < 0 for x in (a, b)):
        return None
    return a, b


def indicators(seg_dir: Optional[Path], day: str) -> dict:
    """Descriptive.  Every count comes with its denominator, so missing evidence is never read as zero: the UTC hours
    of the day with at least one result, the results read and unreadable, and the G10 evidence files expected (results
    whose G10 status is "evidence used"), read and missing or unreadable."""
    if seg_dir is None or not seg_dir.is_dir():
        return {"status": "not available (no segments directory)"}
    by = {}
    reb = changed = comp = mism = 0
    hours, read, unreadable, g_expected, g_read, g_bad = set(), 0, 0, 0, 0, 0
    files = sorted(f for f in glob.glob(str(seg_dir / "session_*" / f"segments_*_{day}??.json"))
                   if not f.endswith(".g10.json"))
    for f in files:
        try:
            r = json.load(open(f, encoding="utf-8"))
        except (OSError, ValueError):
            unreadable += 1
            continue
        read += 1
        hours.add(f[-len("HH.json"):-len(".json")])
        for w in r.get("windows") or []:
            by[w.get("status")] = by.get(w.get("status"), 0) + 1
            for lg in w.get("legs") or []:
                reb += int(lg.get("rebases") or 0)
                changed += int(lg.get("rebases_depth_changed") or 0)
        if (r.get("g10") or {}).get("status") == "evidence used":
            g_expected += 1
            c = g10_counters(Path(f[:-len(".json")] + ".g10.json"))
            if c is None:
                g_bad += 1                                            # absent, unreadable or not the expected schema
            else:
                comp += c[0] + c[1]
                mism += c[1]
                g_read += 1
    complete = len(hours) == 24 and not unreadable and not g_bad
    return {"status": "descriptive, complete" if complete else "descriptive, PARTIAL (see the denominators)",
            "hours_with_results": len(hours), "hours_expected": 24, "results_read": read,
            "results_unreadable": unreadable, "windows_by_status": by, "rebases": reb, "rebases_depth_changed": changed,
            "g10_evidence_expected": g_expected, "g10_evidence_read": g_read, "g10_evidence_missing_or_unreadable": g_bad,
            "g10_comparable_polls": comp, "g10_mismatches": mism,
            "not_available": ["detected loss intervals", "backup-only messages"],
            "note": "views overlap (H-1..H+1), so G10 polls of an hour can also appear in its neighbours' evidence"}


def report(pm: Path, day: str, seg_dir: Optional[Path] = None) -> Optional[dict]:
    try:
        state = json.loads((pm / "state.json").read_text())
    except (OSError, ValueError):
        return None
    rows = day_rows(pm, day, state)
    if rows is None:
        return None
    d0 = calendar.timegm(time.strptime(day, "%Y%m%d"))
    rolling = {}
    for span in (7, 30):
        all_rows, final, open_days = [], [], []
        for j in range(span):
            d = time.strftime("%Y%m%d", time.gmtime(d0 - j * 86400))
            r = rows if d == day else day_rows(pm, d, state)
            if r is None:
                open_days.append(d)
            else:
                final.append(d)
                all_rows += r
        rolling[f"{span}d"] = {"days_final": sorted(final), "days_not_final": sorted(open_days),
                               "sources": stats(all_rows)}
    return {"tool": "pm_completeness.py", "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "design": "DESIGN_RESEARCH_READY.md F1 (QMS #139r2)", "day": day, "made_at": time.time(),
            "wording": "partial evidence, not a completeness certificate", "assumptions": ASSUMPTIONS,
            "detection_limits": LIMITS,
            "frame": {"windows": len(rows), "sampled": sum(r["sampled"] for r in rows),
                      "checked": sum(r["checked"] for r in rows)},
            "inputs": [{"file": r["file"], "sha256": r["sha256"]} for r in rows if r.get("checked")],
            "windows": [{k: v for k, v in r.items() if k not in ("file", "sha256")} for r in rows if r["sampled"]],
            "sources": stats(rows), "rolling": rolling, "indicators": indicators(seg_dir, day)}


def catchup(pm_dir: str, since: str, seg_dir: Optional[str] = None, now: Optional[float] = None) -> list:
    """(day, status) for every day from since to yesterday that has no report: written, pending (not final) or
    deferred (over CATCHUP_MAX this call)."""
    now = time.time() if now is None else now
    d = calendar.timegm(time.strptime(since, "%Y%m%d"))
    last = int(now // 86400) * 86400 - 86400
    out, n = [], 0
    while d <= last:
        day = time.strftime("%Y%m%d", time.gmtime(d))
        d += 86400
        if (Path(pm_dir) / f"pm_completeness_{day}.json").exists():
            continue
        if n >= CATCHUP_MAX:
            out.append((day, "deferred to the next run"))
            continue
        st = write(pm_dir, day, seg_dir)
        n += st == "written"
        out.append((day, st))
    return out


def write(pm_dir: str, day: str, seg_dir: Optional[str] = None) -> str:
    p = Path(pm_dir) / f"pm_completeness_{day}.json"
    if p.exists():
        return "exists"
    res = report(Path(pm_dir), day, Path(seg_dir) if seg_dir else None)
    if res is None:
        return "pending"
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    tmp.write_text(json.dumps(res, indent=1, default=str))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()
    return "written"


if __name__ == "__main__":
    if len(sys.argv) in (4, 5) and sys.argv[2] == "--catchup":
        try:
            for day, st in catchup(sys.argv[1], sys.argv[3], sys.argv[4] if len(sys.argv) == 5 else None):
                print(f"pm_completeness {day}: {st}")
        except Exception as e:  # noqa: BLE001
            print(f"pm_completeness catch-up: ERROR {type(e).__name__}: {e}")
            sys.exit(1)
        sys.exit(0)
    if len(sys.argv) not in (3, 4):
        print(__doc__)
        sys.exit(1)
    try:
        st = write(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) == 4 else None)
    except Exception as e:  # noqa: BLE001
        print(f"pm_completeness {sys.argv[2]}: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    print(f"pm_completeness {sys.argv[2]}: {st}")
    sys.exit(3 if st == "pending" else 0)
