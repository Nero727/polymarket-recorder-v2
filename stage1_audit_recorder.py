"""stage1_audit_recorder.py — run the strict raw-event granularity audit on recorder_v2 data.

Same method as stage1_granularity_audit.py (raw points, validity gates, density strata) applied
to the current-era recorder jsonl, so the era comparison is method-identical end to end.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict

from stage1_lag_analysis import load as load_recorder
from stage1_granularity_audit import find_impulses, audit_market, _pct


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inputs", nargs="+", required=True)
    ap.add_argument("--impulse-abs-bps", type=float, default=2.0)
    args = ap.parse_args(argv)
    btc, win = load_recorder(args.inputs)
    books15 = defaultdict(list)
    for wts, d in win.items():
        books15[wts] = d["up"]                     # raw (t, mid) events, m15
    print(f"btc pts={len(btc):,}  m15 windows={len(books15)}", file=sys.stderr)
    impulses = find_impulses(btc, args.impulse_abs_bps)
    print(f"valid impulses={len(impulses)}", file=sys.stderr)
    spot_density = [ns for _, _, ns in impulses]
    report = {
        "source": "recorder_v2_current_era",
        "impulses": len(impulses),
        "spot_pts_in_1s_before_impulse": {"p50": _pct(spot_density, 50), "p10": _pct(spot_density, 10)},
        "m15": audit_market(impulses, books15, 15),
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
