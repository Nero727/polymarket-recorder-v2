"""window_speed_metrics.py — PER-WINDOW book-speed metrics from a fine legacy tape.

For the window-level join of HIS ledger PnL vs measured book speed (the test of whether his
fast-DAY profits were actually fast-WINDOW profits). Raw rows, no grid (strict-audit method).

Per m15 window with >=600s coverage:
  - mid_cad_ms: p50 gap between consecutive UP-mid CHANGES (live band, head/tail excluded)
  - n_imp / frac_le_1s / med_delay_ms: raw-row reaction stats for 2bps impulses in the window

Usage: python window_speed_metrics.py --tape <csv> --out <csv>
"""
from __future__ import annotations

import argparse
import bisect
import csv
import sys

from stage1_granularity_audit import load, find_impulses, _pct

LIVE_LO, LIVE_HI = 0.05, 0.95
HEAD, TAIL = 15.0, 120.0
REACT_MAX, MIN_DMID, BASE_AGE = 4.0, 0.005, 1.0


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--tape", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)

    btc, books = load([a.tape])
    imps = find_impulses(btc, 2.0)
    win = books[15]
    rows_out = []
    for wts, seq in sorted(win.items()):
        if len(seq) < 50:
            continue
        t0, t1 = seq[0][0], seq[-1][0]
        cov = t1 - t0
        if cov < 600:
            continue
        lo, hi = wts + HEAD, wts + 900 - TAIL
        # mid-change cadence
        gaps = []
        last_m, last_t = None, None
        for t, m in seq:
            if not (lo <= t <= hi) or not (LIVE_LO <= m <= LIVE_HI):
                continue
            if last_m is None or m != last_m:
                if last_t is not None:
                    gaps.append((t - last_t) * 1000.0)
                last_m, last_t = m, t
        # reactions for impulses inside this window
        times = [x[0] for x in seq]
        delays, n_imp, n_react_1s = [], 0, 0
        for (ti, sign, _ns) in imps:
            if not (lo <= ti <= hi):
                continue
            j = bisect.bisect_right(times, ti) - 1
            if j < 0:
                continue
            bt, bm = seq[j]
            if (ti - bt) > BASE_AGE or not (LIVE_LO <= bm <= LIVE_HI):
                continue
            n_imp += 1
            delay = None
            for k in range(j + 1, len(seq)):
                tt, mm = seq[k]
                if tt - ti > REACT_MAX:
                    break
                if sign * (mm - bm) >= MIN_DMID:
                    delay = tt - ti
                    break
            if delay is not None:
                delays.append(delay * 1000.0)
                if delay <= 1.0:
                    n_react_1s += 1
        rows_out.append({
            "window_ts": wts, "coverage_s": round(cov, 0),
            "mid_cad_ms": round(_pct(gaps, 50), 0) if len(gaps) >= 20 else "",
            "n_imp": n_imp,
            "frac_le_1s": round(n_react_1s / n_imp, 3) if n_imp >= 3 else "",
            "med_delay_ms": round(_pct(delays, 50), 0) if len(delays) >= 3 else "",
        })
    with open(a.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["window_ts", "coverage_s", "mid_cad_ms",
                                           "n_imp", "frac_le_1s", "med_delay_ms"])
        w.writeheader()
        w.writerows(rows_out)
    print(f"{a.tape}: {len(rows_out)} windows -> {a.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
