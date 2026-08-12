"""stage1_lag_analysis.py — T6 Stage-1 EXISTENCE analysis on recorder_v2 RAW event logs.

The go/no-go physics (BUILD_SPOT_PRESENCE §C1 / T6_GAP_ANALYSIS Stage 1). Reads the raw
JSONL event log DIRECTLY (gap-honest, per-event timestamps) — NOT the resampled grid — per
the T1_AUDIT guidance (the resampler forward-fills across gaps, which would fabricate lag
structure). This is the recorder-native adaptation of the (nonexistent) simcal
`lag_persistence.py` that T6 references.

Three metrics:
  1. VENUE REPRICING LAG (the KILL LINE): how fast does the m15 book absorb a BTC spot move?
     (a) reaction-time: for each significant BTC impulse, delay until the aligned m15-mid move.
     (b) cross-correlation: corr(btc_return[t], d_mid[t+lag]) by lag, 100 ms resolution.
     KILL LINE (T6): if absorption p50 < 500 ms AND the >=1 s tail correlation ~= 0, the backwash
     is sealed -> SEAT DEAD.
  2. INCUMBENT SPEED: top-of-book update cadence per window (anchors: his era 700-1050 ms p50;
     April post-rulebook 542-572 ms). NOTE floored by --pm-throttle-ms used at capture (120 ms
     in the production profile) — a measured cadence at the floor means "at least this fast".
  3. TRIGGER-FIRE FREQUENCY: aligned 10 s BTC log-return (bps) x delta_weight(mid) >= theta;
     fires/window at theta in {3,5} (T6 wants ~3-5/window at current vol).

Stage-1 EXISTENCE only. Stage-2 EDGE (the actual go/no-go number) needs >=250 windows and the
placebo replica — do NOT read an edge verdict from this.

Usage:
  python3 stage1_lag_analysis.py --in "G:/Meine Ablage/recorder_v2_raw/recorder_*_2026070*.jsonl*"
"""
from __future__ import annotations

import argparse
import glob
import gzip
import json
import math
import sys
from collections import defaultdict
from typing import Any, Iterator, Optional

GRID_MS = 100                      # analysis grid resolution
LIVE_LO, LIVE_HI = 0.05, 0.95      # m15 mid band treated as "live/repricing" (exclude pinned/decided)
EXCLUDE_HEAD_S = 15.0              # skip the first N s of a window (open noise)
EXCLUDE_TAIL_S = 120.0            # skip the last N s (outcome decided, book pins)
IMPULSE_HORIZON_S = 0.5           # BTC return horizon used to detect an impulse
IMPULSE_PCTL = 90                 # impulses = |ret| at/above this pctl of nonzero |returns|
REACT_MAX_S = 4.0                 # look this far after an impulse for the aligned mid reaction
REACT_MIN_DMID = 0.005           # a mid move must be at least this big to count as a reaction
LAGS_MS = list(range(-500, 3001, 100))   # cross-correlation lags


def _pct(xs: list[float], q: float) -> float:
    if not xs:
        return float("nan")
    s = sorted(xs)
    i = max(0, min(len(s) - 1, int(round(q / 100.0 * (len(s) - 1)))))
    return s[i]


def iter_events(patterns: list[str]) -> Iterator[dict]:
    files: list[str] = []
    for p in patterns:
        files.extend(glob.glob(p))
    files = sorted(set(files))
    if not files:
        print(f"no input files matched: {patterns}", file=sys.stderr)
        return
    print(f"reading {len(files)} file(s): " + ", ".join(f.split('/')[-1].split(chr(92))[-1] for f in files),
          file=sys.stderr)
    for f in files:
        opener = gzip.open if f.endswith(".gz") else open
        with opener(f, "rt", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except (json.JSONDecodeError, TypeError):
                    continue


def load(patterns: list[str]) -> tuple[list[tuple[float, float]], dict[int, dict[str, list]]]:
    """Return (btc[(t,px)] sorted, windows{wts: {'up':[(t,mid)], 'up_top':[(t,bid,ask)]}})."""
    btc: list[tuple[float, float]] = []
    # per window: real UP mids (t,mid), and UP top-of-book (t, best_bid, best_ask) for cadence
    win: dict[int, dict[str, list]] = defaultdict(lambda: {"up": [], "up_top": [], "dn_top": []})
    for d in iter_events(patterns):
        src = d.get("src")
        if src == "BIN":
            px = d.get("px")
            if px is not None:
                btc.append((d["t"], float(px)))
        elif src == "PM_BOOK" and int(d.get("span", 15)) == 15 and not d.get("k"):
            # real book events only (exclude k=1 keepalives — they carry no new information)
            wts = int(d.get("wts", 0))
            leg = d.get("leg")
            t = d["t"]
            if leg == "UP":
                m = d.get("mid")
                if m is not None:
                    win[wts]["up"].append((t, float(m)))
                win[wts]["up_top"].append((t, d.get("bid"), d.get("ask")))
            elif leg == "DN":
                win[wts]["dn_top"].append((t, d.get("bid"), d.get("ask")))
    btc.sort(key=lambda x: x[0])
    return btc, win


# ---------------------------------------------------------------------------
# metric 2 — incumbent top-of-book update cadence
# ---------------------------------------------------------------------------
def cadence(win: dict[int, dict[str, list]]) -> dict[str, Any]:
    per_window_p50: list[float] = []
    all_gaps: list[float] = []
    for wts, d in win.items():
        for key in ("up_top", "dn_top"):
            seq = d[key]
            if len(seq) < 5:
                continue
            gaps = []
            last_top = None
            last_t = None
            for t, bid, ask in seq:
                top = (bid, ask)
                if top != last_top:               # a genuine top-of-book change
                    if last_t is not None:
                        gaps.append((t - last_t) * 1000.0)
                    last_t = t
                    last_top = top
            if len(gaps) >= 4:
                per_window_p50.append(_pct(gaps, 50))
                all_gaps.extend(gaps)
    return {"windows_scored": len(per_window_p50),
            "median_of_perwindow_p50_ms": round(_pct(per_window_p50, 50), 1) if per_window_p50 else None,
            "pooled_p50_ms": round(_pct(all_gaps, 50), 1) if all_gaps else None,
            "pooled_p90_ms": round(_pct(all_gaps, 90), 1) if all_gaps else None,
            "n_top_changes": len(all_gaps)}


# ---------------------------------------------------------------------------
# gridding helpers
# ---------------------------------------------------------------------------
def _ffill_grid(series: list[tuple[float, float]], t0: float, t1: float, step_s: float) -> list[Optional[float]]:
    """Forward-fill (t,value) onto a [t0,t1] grid at step_s. Cells before the first sample = None."""
    n = int((t1 - t0) / step_s) + 1
    out: list[Optional[float]] = [None] * n
    if not series:
        return out
    j = 0
    cur = None
    for i in range(n):
        gt = t0 + i * step_s
        while j < len(series) and series[j][0] <= gt:
            cur = series[j][1]
            j += 1
        out[i] = cur
    return out


def _live_spans(up: list[tuple[float, float]], wts: int) -> list[tuple[float, float]]:
    """Contiguous [t0,t1] spans where the UP mid is in the live band, inside the window,
    excluding head/tail. Split when the mid leaves the band for a while."""
    lo = wts + EXCLUDE_HEAD_S
    hi = wts + 15 * 60 - EXCLUDE_TAIL_S
    pts = [(t, m) for t, m in up if lo <= t <= hi and LIVE_LO <= m <= LIVE_HI]
    if len(pts) < 20:
        return []
    spans = []
    s0 = pts[0][0]
    prev = pts[0][0]
    for t, _ in pts[1:]:
        if t - prev > 10.0:            # >10s gap in live mids -> break the span
            if prev - s0 > 30.0:
                spans.append((s0, prev))
            s0 = t
        prev = t
    if prev - s0 > 30.0:
        spans.append((s0, prev))
    return spans


# ---------------------------------------------------------------------------
# metric 1 — repricing lag: reaction-time + cross-correlation
# ---------------------------------------------------------------------------
def repricing_lag(btc: list[tuple[float, float]], win: dict[int, dict[str, list]],
                  *, react_min_dmid: float = REACT_MIN_DMID,
                  impulse_pctl: float = IMPULSE_PCTL,
                  impulse_abs_bps: Optional[float] = None) -> dict[str, Any]:
    """impulse_abs_bps: when set, impulses are |0.5s BTC return| >= this many bps (era-comparable
    FIXED threshold) instead of the per-tape percentile (which self-normalizes to each tape's own
    vol and makes quiet tapes read mechanically slow)."""
    step = GRID_MS / 1000.0
    imp_h = max(1, int(round(IMPULSE_HORIZON_S / step)))
    react_max = int(round(REACT_MAX_S / step))
    # cross-correlation accumulators per lag (Pearson pooled across spans)
    lags = [int(round(L / GRID_MS)) for L in LAGS_MS]
    acc = {L: [0.0, 0.0, 0.0, 0.0, 0.0, 0] for L in lags}  # Sx,Sy,Sxy,Sxx,Syy,n
    reaction_delays: list[float] = []
    no_reaction = 0
    impulses_total = 0
    spans_used = 0

    for wts, d in win.items():
        for (t0, t1) in _live_spans(d["up"], wts):
            spans_used += 1
            bpx = _ffill_grid(btc, t0, t1, step)
            umid = _ffill_grid(d["up"], t0, t1, step)
            n = len(bpx)
            # returns / mid-diffs on the grid (None where not yet primed)
            bret: list[Optional[float]] = [None] * n
            dmid: list[Optional[float]] = [None] * n
            for i in range(imp_h, n):
                if bpx[i] is not None and bpx[i - imp_h] is not None and bpx[i - imp_h] > 0:
                    bret[i] = math.log(bpx[i] / bpx[i - imp_h])
            for i in range(1, n):
                if umid[i] is not None and umid[i - 1] is not None:
                    dmid[i] = umid[i] - umid[i - 1]
            # ---- cross-correlation ----
            vals_b = [(i, bret[i]) for i in range(n) if bret[i] is not None]
            for L in lags:
                Sx = Sy = Sxy = Sxx = Syy = 0.0
                nn = 0
                for i, x in vals_b:
                    k = i + L
                    if 0 <= k < n and dmid[k] is not None:
                        y = dmid[k]
                        Sx += x; Sy += y; Sxy += x * y; Sxx += x * x; Syy += y * y; nn += 1
                a = acc[L]
                a[0] += Sx; a[1] += Sy; a[2] += Sxy; a[3] += Sxx; a[4] += Syy; a[5] += nn
            # ---- reaction-time: impulses = top-decile |bret| (or fixed abs bps) ----
            if impulse_abs_bps is not None:
                thr = impulse_abs_bps * 1e-4
            else:
                mags = sorted(abs(x) for _, x in vals_b if x != 0.0)
                if len(mags) < 20:
                    continue
                thr = mags[int(impulse_pctl / 100.0 * (len(mags) - 1))]
            last_imp = -10 ** 9
            for i, x in vals_b:
                if abs(x) < thr or (i - last_imp) < int(1.0 / step):   # dedupe impulses within 1s
                    continue
                last_imp = i
                impulses_total += 1
                s = 1.0 if x > 0 else -1.0
                found = None
                # first aligned mid move of >= REACT_MIN_DMID within REACT_MAX_S
                base = umid[i]
                if base is None:
                    continue
                for k in range(i + 1, min(n, i + react_max + 1)):
                    if umid[k] is None:
                        continue
                    if s * (umid[k] - base) >= react_min_dmid:
                        found = (k - i) * step
                        break
                if found is None:
                    no_reaction += 1
                else:
                    reaction_delays.append(found)

    # cross-correlation profile
    ccf = {}
    for L in lags:
        Sx, Sy, Sxy, Sxx, Syy, nn = acc[L]
        if nn > 30:
            num = nn * Sxy - Sx * Sy
            den = math.sqrt(max(0.0, nn * Sxx - Sx * Sx) * max(0.0, nn * Syy - Sy * Sy))
            ccf[L * GRID_MS] = (num / den) if den > 0 else 0.0
        else:
            ccf[L * GRID_MS] = None
    pos = {ms: c for ms, c in ccf.items() if c is not None and ms >= 0}
    peak_ms = max(pos, key=lambda k: pos[k]) if pos else None
    peak_c = pos.get(peak_ms) if peak_ms is not None else None
    tail = [c for ms, c in pos.items() if ms >= 1000]
    tail_mean = (sum(tail) / len(tail)) if tail else None

    return {
        "spans_used": spans_used,
        "reaction_time": {
            "impulses": impulses_total, "reacted": len(reaction_delays), "no_reaction": no_reaction,
            "no_reaction_frac": round(no_reaction / impulses_total, 3) if impulses_total else None,
            "delay_p50_ms": round(_pct(reaction_delays, 50) * 1000, 0) if reaction_delays else None,
            "delay_p90_ms": round(_pct(reaction_delays, 90) * 1000, 0) if reaction_delays else None,
            "frac_reactions_ge_1s": round(sum(1 for x in reaction_delays if x >= 1.0) / len(reaction_delays), 3)
                                    if reaction_delays else None,
            # cumulative fraction of impulses REACTED by each cutoff (denominator = all impulses,
            # so it never reaches 1.0 — the no-reaction share is the residual)
            "cdf_by_ms_of_all_impulses": {ms: round(sum(1 for x in reaction_delays if x * 1000 <= ms)
                                                    / impulses_total, 3) if impulses_total else None
                                          for ms in (100, 200, 300, 500, 700, 1000, 1500, 2000, 4000)},
        },
        "cross_correlation": {
            "peak_lag_ms": peak_ms, "peak_corr": round(peak_c, 4) if peak_c is not None else None,
            "tail_ge_1s_mean_corr": round(tail_mean, 4) if tail_mean is not None else None,
            "profile": {ms: (round(c, 4) if c is not None else None) for ms, c in sorted(ccf.items())},
        },
    }


# ---------------------------------------------------------------------------
# metric 3 — trigger-fire frequency
# ---------------------------------------------------------------------------
def trigger_fires(btc: list[tuple[float, float]], win: dict[int, dict[str, list]],
                  thetas=(3.0, 5.0)) -> dict[str, Any]:
    step = GRID_MS / 1000.0
    ret10 = max(1, int(round(10.0 / step)))
    fires = {th: [] for th in thetas}
    windows_scored = 0
    for wts, d in win.items():
        spans = _live_spans(d["up"], wts)
        if not spans:
            continue
        windows_scored += 1
        cnt = {th: 0 for th in thetas}
        for (t0, t1) in spans:
            bpx = _ffill_grid(btc, t0, t1, step)
            umid = _ffill_grid(d["up"], t0, t1, step)
            n = len(bpx)
            armed = {th: False for th in thetas}   # simple hysteresis: re-fire only after dropping below
            for i in range(ret10, n):
                if bpx[i] is None or bpx[i - ret10] is None or bpx[i - ret10] <= 0 or umid[i] is None:
                    continue
                r_bps = math.log(bpx[i] / bpx[i - ret10]) * 1e4
                dw = 1.0 - abs(2.0 * umid[i] - 1.0)          # delta weight
                value = abs(r_bps) * dw
                for th in thetas:
                    if value >= th and not armed[th]:
                        cnt[th] += 1; armed[th] = True
                    elif value < th * 0.6:
                        armed[th] = False
        for th in thetas:
            fires[th].append(cnt[th])
    return {"windows_scored": windows_scored,
            "fires_per_window": {f"theta_{int(th)}": round(sum(v) / len(v), 2) if v else None
                                 for th, v in fires.items()}}


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="T6 Stage-1 EXISTENCE analysis on recorder_v2 raw logs.")
    ap.add_argument("--in", dest="inputs", nargs="+", required=True, help="raw event-log file(s)/glob(s).")
    ap.add_argument("--react-min-dmid", type=float, default=REACT_MIN_DMID,
                    help="min aligned mid move to count as a reaction (0.005=half-tick default; 0.01=full tick).")
    ap.add_argument("--impulse-pctl", type=float, default=IMPULSE_PCTL,
                    help="percentile of |BTC return| that defines an impulse (90 default).")
    ap.add_argument("--impulse-abs-bps", type=float, default=None,
                    help="fixed |0.5s return| impulse threshold in bps (era-comparable; overrides percentile).")
    args = ap.parse_args(list(argv) if argv is not None else None)

    btc, win = load(args.inputs)
    n_windows = len(win)
    live_windows = sum(1 for wts, d in win.items() if _live_spans(d["up"], wts))
    print(f"loaded: {len(btc):,} BTC ticks, {n_windows} m15 windows ({live_windows} with a live span)\n",
          file=sys.stderr)

    cad = cadence(win)
    lag = repricing_lag(btc, win, react_min_dmid=args.react_min_dmid, impulse_pctl=args.impulse_pctl,
                        impulse_abs_bps=args.impulse_abs_bps)
    trg = trigger_fires(btc, win)

    rt = lag["reaction_time"]; cc = lag["cross_correlation"]
    # preliminary kill-line evaluation (T6): p50 absorption < 500ms AND >=1s tail corr ~= 0
    p50 = rt["delay_p50_ms"]
    tail = cc["tail_ge_1s_mean_corr"]
    peak = cc["peak_corr"]
    fast = (p50 is not None and p50 < 500)
    tail_dead = (tail is not None and peak is not None and abs(tail) < 0.15 * abs(peak)) if peak else None

    report = {
        "coverage": {"m15_windows": n_windows, "live_windows": live_windows,
                     "btc_ticks": len(btc), "note": "PRELIMINARY Stage-1 at ~11h; Stage-2 EDGE needs >=250 windows"},
        "metric1_repricing_lag": lag,
        "metric2_incumbent_cadence_ms": cad,
        "metric2_anchors_ms": {"his_era_p50": "700-1050", "april_post_rulebook_p50": "542-572",
                               "capture_throttle_floor": 120},
        "metric3_trigger_fires": trg,
        "preliminary_killline": {
            "absorption_p50_ms": p50, "absorption_lt_500ms": fast,
            "tail_ge_1s_corr": tail, "peak_corr": peak, "tail_effectively_zero": tail_dead,
            "reading": ("book FAST + tail dead -> leans SEAT SEALING (verify at n>=250)" if (fast and tail_dead)
                        else "book still SLOW or tail alive -> seat MAY persist (verify at n>=250)"
                        if (fast is False or tail_dead is False) else "INCONCLUSIVE at this n"),
        },
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
