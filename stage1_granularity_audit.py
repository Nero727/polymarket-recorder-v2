"""stage1_granularity_audit.py — adversarial RE-AUDIT of the March "slow book" reading.

Question: could the March-era slow-absorption result be an INSTRUMENT artifact of the legacy
tape (bursty row cadence p50~101ms/p90~533ms, possible book-column staleness), rather than a
real book property? If March was actually as fast as today, the era-change story collapses.

Method — deliberately DIFFERENT from stage1_lag_analysis (independent re-implementation):
  * RAW rows only: no 100ms grid, no forward-fill. Impulses and reactions are computed on the
    tape's actual sample points.
  * Impulse validity gate: the 0.5s BTC reference point must exist within (t-0.75, t-0.25)s —
    impulses in spot-sampling gaps are discarded, not interpolated.
  * Reaction base validity: last book mid before the impulse must be <=1.0s old, else skip.
  * DENSITY STRATIFICATION (the audit core): each impulse is labeled by how many book rows the
    tape actually has in the 1s after it (>=5 -> effective sampling <=200ms; 2-4; <2). If slow
    reactions were a sampling artifact, the well-sampled stratum would show fast reactions;
    if the book was genuinely slow, delays are ~flat across strata.
  * m5 CONTROL on the SAME rows: same capture path, same instrument, different market. If the
    instrument could see fast books, and m5 was faster, m5 reads faster. (One-sided control:
    m5 slow is uninformative; m5 fast exonerates the instrument.)

Usage:
  python stage1_granularity_audit.py --tape <legacy csv> [--impulse-abs-bps 2.0]
"""
from __future__ import annotations

import argparse
import bisect
import csv
import json
import math
import sys
from collections import defaultdict
from typing import Optional

csv.field_size_limit(1 << 27)

IMP_BPS = 2.0
IMP_H = 0.5                 # BTC return horizon (s)
REF_TOL = 0.25              # reference point must be within IMP_H +/- this
DEDUPE_S = 1.0
REACT_MAX = 4.0
REACT_MIN_DMID = 0.005
BASE_MAX_AGE = 1.0
LIVE_LO, LIVE_HI = 0.05, 0.95
HEAD_EXCL = {5: 10.0, 15: 15.0}
TAIL_EXCL = {5: 60.0, 15: 120.0}


def _pct(xs, q):
    if not xs:
        return None
    s = sorted(xs)
    return s[max(0, min(len(s) - 1, int(round(q / 100.0 * (len(s) - 1)))))]


def load(tape_paths):
    cols = ["timestamp", "binance_btc",
            "m5_window_ts", "m5_up_bid", "m5_up_ask",
            "m15_window_ts", "m15_up_bid", "m15_up_ask"]
    btc = []
    books = {5: defaultdict(list), 15: defaultdict(list)}   # span -> wts -> [(t, mid)]
    for p in tape_paths:
        with open(p, newline="", encoding="utf-8", errors="replace") as fh:
            rd = csv.reader(fh)
            hdr = next(rd)
            ix = {}
            for c in cols:
                try:
                    ix[c] = hdr.index(c)
                except ValueError:
                    ix[c] = None
            def g(row, c):
                i = ix[c]
                if i is None or i >= len(row) or not row[i]:
                    return None
                try:
                    return float(row[i])
                except ValueError:
                    return None
            for row in rd:
                t = g(row, "timestamp")
                if t is None:
                    continue
                px = g(row, "binance_btc")
                if px is not None and px > 0:
                    btc.append((t, px))
                for span, pre in ((5, "m5"), (15, "m15")):
                    wts = g(row, f"{pre}_window_ts")
                    b, a = g(row, f"{pre}_up_bid"), g(row, f"{pre}_up_ask")
                    if wts is not None and b is not None and a is not None:
                        books[span][int(wts)].append((t, (b + a) / 2.0))
    btc.sort(key=lambda x: x[0])
    return btc, books


def find_impulses(btc, thr_bps):
    """Raw-point impulses with a validity gate on the 0.5s reference sample."""
    ts = [t for t, _ in btc]
    out = []
    last = -1e18
    for i in range(len(btc)):
        t, px = btc[i]
        j = bisect.bisect_right(ts, t - IMP_H + REF_TOL) - 1
        if j < 0:
            continue
        t0, p0 = btc[j]
        if not (IMP_H - REF_TOL) <= (t - t0) <= (IMP_H + REF_TOL) or p0 <= 0:
            continue
        r = math.log(px / p0)
        if abs(r) >= thr_bps * 1e-4 and (t - last) >= DEDUPE_S:
            # spot density around the impulse (for reporting)
            n_spot = bisect.bisect_right(ts, t) - bisect.bisect_right(ts, t - 1.0)
            out.append((t, 1.0 if r > 0 else -1.0, n_spot))
            last = t
    return out


def audit_market(impulses, book_by_w, span):
    """Raw-row reaction delays, stratified by post-impulse book sampling density."""
    strata = {"dense_ge5rows_1s": [], "mid_2to4rows_1s": [], "sparse_lt2rows_1s": []}
    no_react = {k: 0 for k in strata}
    skipped_stale_base = 0
    matched = 0
    # window lookup
    keys = sorted(book_by_w.keys())
    for (t, sign, _ns) in impulses:
        k = bisect.bisect_right(keys, t) - 1
        if k < 0:
            continue
        wts = keys[k]
        if not (wts + HEAD_EXCL[span] <= t <= wts + span * 60 - TAIL_EXCL[span]):
            continue
        seq = book_by_w[wts]
        times = [x[0] for x in seq]
        j = bisect.bisect_right(times, t) - 1
        if j < 0:
            continue
        bt, bmid = seq[j]
        if (t - bt) > BASE_MAX_AGE or not (LIVE_LO <= bmid <= LIVE_HI):
            skipped_stale_base += 1
            continue
        matched += 1
        n1s = bisect.bisect_right(times, t + 1.0) - bisect.bisect_right(times, t)
        key = ("dense_ge5rows_1s" if n1s >= 5 else
               "mid_2to4rows_1s" if n1s >= 2 else "sparse_lt2rows_1s")
        delay = None
        for kk in range(j + 1, len(seq)):
            tt, mm = seq[kk]
            if tt - t > REACT_MAX:
                break
            if sign * (mm - bmid) >= REACT_MIN_DMID:
                delay = tt - t
                break
        if delay is None:
            no_react[key] += 1
        else:
            strata[key].append(delay)

    def stats(xs, nr):
        n = len(xs) + nr
        if n == 0:
            return None
        return {"impulses": n, "reacted": len(xs), "no_reaction_frac": round(nr / n, 3),
                "p50_ms": round(_pct(xs, 50) * 1000) if xs else None,
                "p90_ms": round(_pct(xs, 90) * 1000) if xs else None,
                "cdf_le_300ms": round(sum(1 for x in xs if x <= 0.3) / n, 3),
                "cdf_le_500ms": round(sum(1 for x in xs if x <= 0.5) / n, 3),
                "cdf_le_1s": round(sum(1 for x in xs if x <= 1.0) / n, 3),
                "cdf_le_2s": round(sum(1 for x in xs if x <= 2.0) / n, 3)}
    return {"impulses_matched": matched, "skipped_stale_base": skipped_stale_base,
            "by_density": {k: stats(strata[k], no_react[k]) for k in strata}}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--tape", nargs="+", required=True)
    ap.add_argument("--impulse-abs-bps", type=float, default=IMP_BPS)
    args = ap.parse_args(argv)
    btc, books = load(args.tape)
    print(f"btc pts={len(btc):,}  m15 windows={len(books[15])}  m5 windows={len(books[5])}",
          file=sys.stderr)
    impulses = find_impulses(btc, args.impulse_abs_bps)
    print(f"valid impulses={len(impulses)}", file=sys.stderr)
    spot_density = [ns for _, _, ns in impulses]
    report = {
        "tape": args.tape,
        "impulses": len(impulses),
        "spot_pts_in_1s_before_impulse": {"p50": _pct(spot_density, 50), "p10": _pct(spot_density, 10)},
        "m15": audit_market(impulses, books[15], 15),
        "m5_control": audit_market(impulses, books[5], 5),
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
