"""entry_depth_compare.py — how deep below mid did HIS maker fills print vs OURS?

The Mode-B question: his calm-day pairs cost 0.83-0.93, ours ~0.96. This measures the per-fill
entry-depth distribution (mid_leg at fill time minus fill price for maker BUYs; fill price minus
mid for maker SELLs) for (a) his fills joined to a legacy tape, (b) our live fills from
logs_live (which record mid_at_fill directly).

Usage:
  python entry_depth_compare.py his --tape <legacy csv> [--events <event_tape.csv.gz>]
  python entry_depth_compare.py ours [--logs "v10/live_test/logs_live/faithful_*.jsonl"]
"""
from __future__ import annotations

import argparse
import bisect
import csv
import glob
import gzip
import json
import os
import sys
from collections import defaultdict

csv.field_size_limit(1 << 27)
EVENTS_DEFAULT = r"c:\Users\walte\OneDrive\Dokumente\Project_PolyBot\data\overlap_data_complete\event_tape_full.csv.gz"
LOGS_DEFAULT = r"c:\Users\walte\OneDrive\Dokumente\Project_PolyBot\v10\live_test\logs_live\faithful_*.jsonl"
MID_MAX_AGE = 2.0


def _pct(xs, q):
    if not xs:
        return None
    s = sorted(xs)
    return s[max(0, min(len(s) - 1, int(round(q / 100.0 * (len(s) - 1)))))]


def _stats(rows):
    """rows: (depth, shares). Returns count/percentiles + share-weighted mean depth."""
    if not rows:
        return None
    ds = [d for d, _ in rows]
    tot = sum(sh for _, sh in rows)
    wmean = sum(d * sh for d, sh in rows) / tot if tot > 0 else None
    return {"n": len(rows), "shares": round(tot, 0),
            "p25_cents": round(_pct(ds, 25) * 100, 2), "p50_cents": round(_pct(ds, 50) * 100, 2),
            "p75_cents": round(_pct(ds, 75) * 100, 2),
            "share_weighted_mean_cents": round(wmean * 100, 2) if wmean is not None else None,
            "frac_at_or_above_mid": round(sum(1 for d in ds if d <= 0) / len(ds), 3)}


def his(tape: str, events: str) -> dict:
    mids = {"UP": defaultdict(list), "DN": defaultdict(list)}   # leg -> wts -> [(t, mid)]
    with open(tape, newline="", encoding="utf-8", errors="replace") as fh:
        rd = csv.reader(fh)
        hdr = next(rd)
        ix = {c: hdr.index(c) for c in ("timestamp", "m15_window_ts", "m15_up_bid", "m15_up_ask",
                                        "m15_down_bid", "m15_down_ask")}
        for row in rd:
            try:
                t = float(row[ix["timestamp"]]); wts = int(float(row[ix["m15_window_ts"]]))
                ub, ua = float(row[ix["m15_up_bid"]]), float(row[ix["m15_up_ask"]])
                db, da = float(row[ix["m15_down_bid"]]), float(row[ix["m15_down_ask"]])
            except (ValueError, IndexError):
                continue
            mids["UP"][wts].append((t, (ub + ua) / 2.0))
            mids["DN"][wts].append((t, (db + da) / 2.0))
    times = {leg: {w: [x[0] for x in v] for w, v in d.items()} for leg, d in mids.items()}
    t_lo = min(min(v[0][0] for v in d.values()) for d in mids.values())
    t_hi = max(max(v[-1][0] for v in d.values()) for d in mids.values())

    out = {"BUY": [], "SELL": []}
    skipped = 0
    op = gzip.open if events.endswith(".gz") else open
    with op(events, "rt", encoding="utf-8", errors="replace") as fh:
        rd = csv.DictReader(fh)
        for r in rd:
            if r["etype"] not in ("BUY", "SELL") or r["market"] != "m15" or r["role"] != "MAKER":
                continue
            t = float(r["ts_unix"]) if r["ts_unix"] else None
            wts = int(r["window_ts"])
            leg = r["leg"]
            if t is None or not (t_lo <= t <= t_hi) or wts not in mids.get(leg, {}):
                continue
            seq = mids[leg][wts]; ts = times[leg][wts]
            j = bisect.bisect_right(ts, t) - 1
            if j < 0 or (t - ts[j]) > MID_MAX_AGE:
                skipped += 1
                continue
            mid = seq[j][1]
            px, sh = float(r["price"]), float(r["shares"] or 0)
            depth = (mid - px) if r["etype"] == "BUY" else (px - mid)
            out[r["etype"]].append((depth, sh))
    return {"source": os.path.basename(tape), "skipped_stale_mid": skipped,
            "maker_buy_depth": _stats(out["BUY"]), "maker_sell_depth": _stats(out["SELL"])}


def ours(logs_glob: str) -> dict:
    out = {"BUY": [], "SELL": []}
    nfiles = 0
    for f in glob.glob(logs_glob):
        nfiles += 1
        with open(f, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if '"fill"' not in line:
                    continue
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if d.get("event") != "fill" or d.get("role") not in ("maker_buy", "maker_sell"):
                    continue
                mid, px = d.get("mid_at_fill"), d.get("fill_px")
                sh = float(d.get("delta_filled") or 0)
                if mid is None or px is None:
                    continue
                if d["role"] == "maker_buy":
                    out["BUY"].append((mid - px, sh))
                else:
                    out["SELL"].append((px - mid, sh))
    return {"source": f"{nfiles} live logs (W1-W14 era)",
            "maker_buy_depth": _stats(out["BUY"]), "maker_sell_depth": _stats(out["SELL"])}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["his", "ours"])
    ap.add_argument("--tape")
    ap.add_argument("--events", default=EVENTS_DEFAULT)
    ap.add_argument("--logs", default=LOGS_DEFAULT)
    a = ap.parse_args(argv)
    rep = his(a.tape, a.events) if a.mode == "his" else ours(a.logs)
    print(json.dumps(rep, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
