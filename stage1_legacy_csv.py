"""stage1_legacy_csv.py — T6 Stage-1 metric CALIBRATION on legacy 100ms-era CSV tapes.

Runs the SAME three Stage-1 metrics as stage1_lag_analysis.py (imported, not re-implemented)
on the old recorder's market_data_*.csv tapes — the his-era / overlap-era reference the
current-era numbers must be compared against. Purpose (T6_STAGE1_PRELIM "before this is
trusted" #2): prove the lag metric DETECTS a live seat (slow book, live >=1s tail) on tapes
where the seat is known to have existed. If his-era tape also reads "fast", the metric is
an artifact and the current-era seal signal is untrustworthy.

Reader: legacy CSV rows are fixed-cadence state snapshots (state repeats when nothing
changed). The analysis functions detect top-of-book CHANGES and forward-fill mids onto a
100ms grid, so repeated rows are harmless — identical treatment to recorder events.

INSTRUMENT FLOOR: the old recorder wrote rows every ~0.5s (vs 120ms book throttle now).
Reaction times measured here are right-censored below the row cadence; the script measures
and reports the actual row cadence so the floor is explicit. Anchors (his-era top-of-book
p50 700-1050ms) were measured on these same tapes, so era-vs-era comparison inherits the
same instrument.

Usage:
  python stage1_legacy_csv.py --in "G:/Meine Ablage/polymarket-data/market_data_BTC_20260528_000047.csv"
  python stage1_legacy_csv.py --in "data/.../csv_original/market_data_20260317_104516.csv"
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import sys
from collections import defaultdict
from typing import Optional

from stage1_lag_analysis import _pct, cadence, repricing_lag, trigger_fires

csv.field_size_limit(1 << 27)   # depth columns are huge

REQUIRED = ["timestamp", "binance_btc", "m15_window_ts",
            "m15_up_bid", "m15_up_ask", "m15_down_bid", "m15_down_ask"]


def _f(row: list[str], i: int) -> Optional[float]:
    v = row[i] if i < len(row) else ""
    if not v:
        return None
    try:
        return float(v)
    except ValueError:
        return None


def load_legacy(patterns: list[str]):
    """Legacy CSV -> (btc[(t,px)], win{wts:{'up','up_top','dn_top'}}, row_gaps_ms)."""
    files: list[str] = []
    for p in patterns:
        files.extend(glob.glob(p))
    files = sorted(set(files))
    if not files:
        print(f"no input files matched: {patterns}", file=sys.stderr)
        sys.exit(2)
    print(f"reading {len(files)} file(s): " + ", ".join(f.replace(chr(92), '/').split('/')[-1] for f in files),
          file=sys.stderr)

    btc: list[tuple[float, float]] = []
    win: dict[int, dict[str, list]] = defaultdict(lambda: {"up": [], "up_top": [], "dn_top": []})
    row_gaps_ms: list[float] = []
    n_rows = 0

    for f in files:
        with open(f, "r", encoding="utf-8", errors="replace", newline="") as fh:
            rd = csv.reader(fh)
            header = next(rd)
            try:
                ix = {name: header.index(name) for name in REQUIRED}
            except ValueError as e:
                print(f"{f}: missing required column ({e}) — skipping", file=sys.stderr)
                continue
            last_t = None
            for row in rd:
                t = _f(row, ix["timestamp"])
                if t is None:
                    continue
                n_rows += 1
                if last_t is not None and 0 < (t - last_t) < 60:
                    row_gaps_ms.append((t - last_t) * 1000.0)
                last_t = t
                px = _f(row, ix["binance_btc"])
                if px is not None and px > 0:
                    btc.append((t, px))
                wts_f = _f(row, ix["m15_window_ts"])
                ub, ua = _f(row, ix["m15_up_bid"]), _f(row, ix["m15_up_ask"])
                db, da = _f(row, ix["m15_down_bid"]), _f(row, ix["m15_down_ask"])
                if wts_f is None or ub is None or ua is None:
                    continue
                wts = int(wts_f)
                win[wts]["up"].append((t, (ub + ua) / 2.0))
                win[wts]["up_top"].append((t, ub, ua))
                if db is not None and da is not None:
                    win[wts]["dn_top"].append((t, db, da))
    btc.sort(key=lambda x: x[0])
    print(f"parsed {n_rows:,} rows -> {len(btc):,} BTC ticks, {len(win)} m15 windows", file=sys.stderr)
    return btc, win, row_gaps_ms


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="T6 Stage-1 calibration on legacy CSV tapes.")
    ap.add_argument("--in", dest="inputs", nargs="+", required=True, help="legacy market_data CSV file(s)/glob(s).")
    ap.add_argument("--label", default="legacy", help="era label for the report header.")
    ap.add_argument("--react-min-dmid", type=float, default=0.005)
    ap.add_argument("--impulse-pctl", type=float, default=90.0)
    ap.add_argument("--impulse-abs-bps", type=float, default=None,
                    help="fixed |0.5s return| impulse threshold in bps (era-comparable; overrides percentile).")
    args = ap.parse_args(list(argv) if argv is not None else None)

    btc, win, row_gaps = load_legacy(args.inputs)
    from stage1_lag_analysis import _live_spans
    live_windows = sum(1 for wts, d in win.items() if _live_spans(d["up"], wts))

    cad = cadence(win)
    lag = repricing_lag(btc, win, react_min_dmid=args.react_min_dmid, impulse_pctl=args.impulse_pctl,
                        impulse_abs_bps=args.impulse_abs_bps)
    trg = trigger_fires(btc, win)

    rt = lag["reaction_time"]; cc = lag["cross_correlation"]
    p50 = rt["delay_p50_ms"]; tail = cc["tail_ge_1s_mean_corr"]; peak = cc["peak_corr"]
    fast = (p50 is not None and p50 < 500)
    tail_dead = (tail is not None and peak is not None and abs(tail) < 0.15 * abs(peak)) if peak else None

    report = {
        "era_label": args.label,
        "coverage": {"m15_windows": len(win), "live_windows": live_windows, "btc_ticks": len(btc)},
        "instrument_row_cadence_ms": {"p50": round(_pct(row_gaps, 50), 1) if row_gaps else None,
                                      "p90": round(_pct(row_gaps, 90), 1) if row_gaps else None,
                                      "note": "legacy rows are fixed-cadence snapshots; reaction times are "
                                              "right-censored below this floor"},
        "metric1_repricing_lag": lag,
        "metric2_incumbent_cadence_ms": cad,
        "metric3_trigger_fires": trg,
        "killline_readout": {"absorption_p50_ms": p50, "absorption_lt_500ms": fast,
                             "tail_ge_1s_corr": tail, "peak_corr": peak, "tail_effectively_zero": tail_dead},
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
