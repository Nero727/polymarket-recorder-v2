"""his_impulse_response.py — did 0x8dxd actually ACT on the repricing delays? (March overlap)

The direct mechanism test the Stage-1 calibration implies: if his seat's income was the lagged
backwash (the >=1s tail we measured alive in March), his FILLS must cluster in the seconds right
after BTC impulses, on the stale-quote side. Combines the two most granular March records:
  - legacy 100ms book+spot tape (csv_original, ~101ms rows)  -> impulse times (2bps in 0.5s)
  - his on-chain fill tape (event_tape_full.csv.gz)          -> fill times (block-stamped, whole s)

Timestamp caveat: fills carry Polygon BLOCK times (whole seconds, ~0-2s after the true match),
so the measured response is the true response smeared right by ~0-2s; sub-second structure is
not resolvable, the 1-4s region is. All effects are judged against a +47s placebo (T6 convention).

Outputs (JSON):
  1. event-study: his fill rate (fills/impulse/s) in 1s bins tau in [-10,+10) around impulses,
     split MAKER/TAKER, with placebo bins; lift = rate(0..4] / baseline([-10..-3)).
  2. aligned-signature fraction in (0..4]: after a BTC-up impulse the stale-harvest fills are
     maker SELL UP + maker BUY DN (mirror for down); fraction vs baseline window and placebo.
  3. per-second correlation: corr(|1s BTC return|, his fill count) at lags 0..6s, vs placebo.

Usage:
  python his_impulse_response.py --tape ".../market_data_20260317_104516.csv" \
      --events "data/overlap_data_complete/event_tape_full.csv.gz" --impulse-abs-bps 2.0
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import sys
from collections import defaultdict
from typing import Optional

from stage1_lag_analysis import _ffill_grid, _live_spans
from stage1_legacy_csv import load_legacy

GRID_MS = 100
IMP_H_S = 0.5
DEDUPE_S = 1.0
PLACEBO_S = 47.0
BINS = list(range(-10, 10))          # 1s bins [tau, tau+1)
POST = (0, 4)                        # response window (0..4]
BASE = (-10, -3)                     # baseline window [-10..-3)


def find_impulses(btc, win, thr_bps: float):
    """Impulse times+signs on the 100ms grid inside live spans (same recipe as stage1)."""
    step = GRID_MS / 1000.0
    imp_h = int(round(IMP_H_S / step))
    thr = thr_bps * 1e-4
    out = []
    for wts, d in win.items():
        for (t0, t1) in _live_spans(d["up"], wts):
            bpx = _ffill_grid(btc, t0, t1, step)
            n = len(bpx)
            last = -1e18
            for i in range(imp_h, n):
                a, b = bpx[i - imp_h], bpx[i]
                if a is None or b is None or a <= 0:
                    continue
                r = math.log(b / a)
                t = t0 + i * step
                if abs(r) >= thr and (t - last) >= DEDUPE_S:
                    out.append((t, 1.0 if r > 0 else -1.0))
                    last = t
    out.sort()
    return out


def load_fills(path: str, market: str, wts_keys: set[int], t_lo: float, t_hi: float):
    op = gzip.open if path.endswith(".gz") else open
    fills = []
    with op(path, "rt", encoding="utf-8", errors="replace") as fh:
        rd = csv.DictReader(fh)
        for r in rd:
            if r["etype"] not in ("BUY", "SELL") or r["market"] != market or not r["ts_unix"]:
                continue
            wts = int(r["window_ts"])
            if wts not in wts_keys:
                continue
            t = float(r["ts_unix"])
            if not (t_lo <= t <= t_hi):
                continue
            fills.append((t, r["side"], r["role"], r["leg"], float(r["shares"] or 0)))
    fills.sort(key=lambda x: x[0])
    return fills


def aligned(sign: float, side: str, role: str, leg: str) -> Optional[bool]:
    """Stale-harvest signature for a MAKER fill after a BTC impulse of given sign.
    BTC up -> takers lift stale UP asks (his SELL UP) and hit stale DN bids (his BUY DN)."""
    if role != "MAKER":
        return None
    if sign > 0:
        return (side == "SELL" and leg == "UP") or (side == "BUY" and leg == "DN")
    return (side == "SELL" and leg == "DN") or (side == "BUY" and leg == "UP")


def event_study(impulses, fills, shift: float = 0.0):
    """1s-binned fill rate around (shifted) impulses + aligned fractions."""
    bins_mk = {b: 0 for b in BINS}
    bins_tk = {b: 0 for b in BINS}
    post_aln, post_tot, base_aln, base_tot = 0, 0, 0, 0
    post_shares_mk = 0.0
    ts = [t + shift for t, _ in impulses]
    signs = [s for _, s in impulses]
    import bisect
    times = [f[0] for f in fills]
    for (t_imp, sign) in zip(ts, signs):
        lo = bisect.bisect_left(times, t_imp + BINS[0])
        hi = bisect.bisect_right(times, t_imp + BINS[-1] + 1)
        for k in range(lo, hi):
            t, side, role, leg, sh = fills[k]
            b = math.floor(t - t_imp)
            if b not in bins_mk:
                continue
            (bins_mk if role == "MAKER" else bins_tk)[b] += 1
            a = aligned(sign, side, role, leg)
            if POST[0] < (t - t_imp) <= POST[1]:
                if a is not None:
                    post_tot += 1
                    post_aln += a
                if role == "MAKER":
                    post_shares_mk += sh
            elif BASE[0] <= (t - t_imp) < BASE[1]:
                if a is not None:
                    base_tot += 1
                    base_aln += a
    n = max(1, len(ts))
    rate_mk = {b: bins_mk[b] / n for b in BINS}
    rate_tk = {b: bins_tk[b] / n for b in BINS}
    base_mk = sum(rate_mk[b] for b in range(*BASE)) / (BASE[1] - BASE[0])
    post_mk = sum(rate_mk[b] for b in range(*POST)) / (POST[1] - POST[0])
    return {
        "n_impulses": len(ts),
        "maker_rate_per_bin": {str(b): round(rate_mk[b], 4) for b in BINS},
        "taker_rate_per_bin": {str(b): round(rate_tk[b], 4) for b in BINS},
        "maker_baseline_rate": round(base_mk, 4), "maker_post_rate": round(post_mk, 4),
        "maker_lift_post_vs_base": round(post_mk / base_mk, 3) if base_mk > 0 else None,
        "aligned_frac_post": round(post_aln / post_tot, 4) if post_tot else None,
        "aligned_frac_base": round(base_aln / base_tot, 4) if base_tot else None,
        "n_maker_fills_post": post_tot, "maker_shares_post": round(post_shares_mk, 1),
    }


def per_second_corr(btc, win, fills, max_lag: int = 6, shift: float = 0.0):
    """corr(|1s BTC return|, his fill count in second s+lag) over live-span seconds."""
    sec_fill = defaultdict(int)
    for t, *_ in fills:
        sec_fill[int(t)] += 1
    xs, secs = [], []
    for wts, d in win.items():
        for (t0, t1) in _live_spans(d["up"], wts):
            g = _ffill_grid(btc, t0, t1, 1.0)
            for i in range(1, len(g)):
                if g[i] is not None and g[i - 1] is not None and g[i - 1] > 0:
                    xs.append(abs(math.log(g[i] / g[i - 1])))
                    secs.append(int(t0 + i) )
    out = {}
    for lag in range(0, max_lag + 1):
        ys = [sec_fill.get(int(s + lag + shift), 0) for s in secs]
        n = len(xs)
        if n < 100:
            out[lag] = None
            continue
        mx = sum(xs) / n; my = sum(ys) / n
        cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
        vx = sum((x - mx) ** 2 for x in xs); vy = sum((y - my) ** 2 for y in ys)
        out[lag] = round(cov / math.sqrt(vx * vy), 4) if vx > 0 and vy > 0 else None
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Did 0x8dxd act on repricing delays? (March overlap)")
    ap.add_argument("--tape", nargs="+", required=True, help="legacy 100ms market_data CSV(s)")
    ap.add_argument("--events", default="../../data/overlap_data_complete/event_tape_full.csv.gz")
    ap.add_argument("--market", default="m15")
    ap.add_argument("--impulse-abs-bps", type=float, default=2.0)
    args = ap.parse_args(argv)

    btc, win, _gaps = load_legacy(args.tape)
    impulses = find_impulses(btc, win, args.impulse_abs_bps)
    t_lo = min(t for t, _ in btc) - 60; t_hi = max(t for t, _ in btc) + 60
    fills = load_fills(args.events, args.market, set(win.keys()), t_lo, t_hi)
    n_mk = sum(1 for f in fills if f[2] == "MAKER")
    print(f"impulses={len(impulses)}  his fills in tape coverage={len(fills)} "
          f"(maker {n_mk} / taker {len(fills)-n_mk})", file=sys.stderr)

    report = {
        "tape": args.tape, "market": args.market, "impulse_abs_bps": args.impulse_abs_bps,
        "coverage": {"windows": len(win), "impulses": len(impulses), "fills": len(fills),
                     "maker_fills": n_mk},
        "timestamp_caveat": "fill times are Polygon block times (whole s, ~0-2s late) -> "
                            "response smeared right; judge vs placebo, not absolute latency",
        "event_study": event_study(impulses, fills, 0.0),
        "event_study_placebo_+47s": event_study(impulses, fills, PLACEBO_S),
        "per_second_corr_by_lag": per_second_corr(btc, win, fills, 6, 0.0),
        "per_second_corr_placebo": per_second_corr(btc, win, fills, 6, PLACEBO_S),
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
