"""verify_capture.py — compute the T1 acceptance evidence from a recorder_v2 event log.

Reads one or more event-log files and reports, per acceptance item:
  1. inter-event interval distribution per source (Binance p50 must be < 150ms),
     and evidence that book timestamps carry GENUINE sub-second deltas (not batch
     flushes) — the fraction of consecutive same-source events < 1s apart and the
     spread of the sub-second gaps.
  2. reconnect / forced-disconnect events, each with the staleness gap it covered.
  3. window boundaries crossed and the MAX coverage hole in the active m15 book
     stream around each boundary (must be <= 2s).
  5. on-disk bytes, bytes/event, and the extrapolated per-day size.

Prints a JSON report and a human checklist. Read-only.

Usage:
  python verify_capture.py --in "C:\\polybot_recorder\\raw\\recorder_*_2026*.jsonl*"
"""
from __future__ import annotations

import argparse
import glob
import gzip
import json
import os
import sys
from collections import defaultdict
from typing import Any, Iterator, Optional


def _pct(xs: list[float], q: float) -> float:
    if not xs:
        return float("nan")
    s = sorted(xs)
    i = max(0, min(len(s) - 1, round(q * (len(s) - 1))))
    return s[i]


def _iter(files: list[str]) -> Iterator[dict[str, Any]]:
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


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="T1 acceptance evidence from a recorder_v2 event log.")
    ap.add_argument("--in", dest="inputs", nargs="+", required=True, help="event-log file(s)/glob(s).")
    ap.add_argument("--binance-p50-ms", type=float, default=150.0, help="acceptance #1 threshold.")
    ap.add_argument("--boundary-hole-s", type=float, default=2.0, help="acceptance #3 threshold.")
    args = ap.parse_args(list(argv) if argv is not None else None)

    files: list[str] = []
    for pat in args.inputs:
        files.extend(glob.glob(pat))
    files = sorted(set(files))
    if not files:
        print(f"no input files matched: {args.inputs}", file=sys.stderr)
        return 2
    total_bytes = sum(os.path.getsize(f) for f in files)

    # per-source receive-time gaps
    last_t: dict[str, float] = {}
    gaps: dict[str, list[float]] = defaultdict(list)
    counts: dict[str, int] = defaultdict(int)
    real_counts: dict[str, int] = defaultdict(int)   # excludes keepalives
    # active-m15 book coverage: gaps between consecutive PM_BOOK events for the
    # window that is ACTIVE at each event's own time (this is what a live quoter sees)
    keepalive_pm = 0
    m15_active_last: Optional[float] = None
    m15_active_gaps: list[float] = []
    boundary_holes: list[dict[str, Any]] = []
    reconnects: list[dict[str, Any]] = []
    forced: list[dict[str, Any]] = []
    window_ts_seen: set[int] = set()
    t_first: Optional[float] = None
    t_last: Optional[float] = None

    for d in _iter(files):
        t = d.get("t")
        if isinstance(t, (int, float)):
            t_first = t if t_first is None else t_first
            t_last = t
        src = d.get("src")
        if src:
            is_ka = bool(d.get("k"))              # synthetic book keepalive snapshot
            counts[src] += 1
            # #1 GENUINE-delta distribution: real events only (exclude keepalives)
            if not is_ka:
                real_counts[src] += 1
                if src in last_t:
                    gaps[src].append((t - last_t[src]) * 1000.0)   # ms
                last_t[src] = t
            if src == "PM_BOOK":
                if is_ka:
                    keepalive_pm += 1
                # #3 COVERAGE: count ALL m15 book lines (real + keepalive) — keepalives
                # ARE coverage (they carry the current book onto the grid when quiet).
                if int(d.get("span", 15)) == 15:
                    wts = int(d.get("wts", 0))
                    secs = 15 * 60
                    active_wts = int(t // secs) * secs   # window active at this event's own time
                    if wts == active_wts:
                        if m15_active_last is not None:
                            gap = t - m15_active_last
                            m15_active_gaps.append(gap)
                            if gap > args.boundary_hole_s:
                                boundary_holes.append({"gap_s": round(gap, 3),
                                                       "from_t": round(m15_active_last, 3),
                                                       "to_t": round(t, 3), "wts": wts})
                        m15_active_last = t
                        window_ts_seen.add(wts)
            continue
        ev = d.get("ev")
        if ev == "ws_reconnect":
            reconnects.append({"t": t, "feed": d.get("feed"), "n": d.get("n")})
        elif ev == "force_reconnect":
            forced.append({"t": t, "feed": d.get("feed"), "reason": d.get("reason"),
                           "stale_s": d.get("stale_s")})

    dur_s = (t_last - t_first) if (t_first is not None and t_last is not None) else 0.0
    n_events = sum(counts.values())

    def dist(src: str) -> dict[str, Any]:
        g = gaps.get(src, [])
        sub1 = sum(1 for x in g if x < 1000.0)
        return {"events": real_counts.get(src, 0),
                "gap_ms_p50": round(_pct(g, 0.50), 1) if g else None,
                "gap_ms_p90": round(_pct(g, 0.90), 1) if g else None,
                "gap_ms_p99": round(_pct(g, 0.99), 1) if g else None,
                "frac_sub_second": round(sub1 / len(g), 4) if g else None}

    bin_p50 = dist("BIN")["gap_ms_p50"]
    boundaries_crossed = max(0, len(window_ts_seen) - 1)
    max_active_gap = round(max(m15_active_gaps), 3) if m15_active_gaps else None
    bytes_per_event = (total_bytes / n_events) if n_events else 0.0
    per_day_bytes = (total_bytes / dur_s * 86400.0) if dur_s > 0 else 0.0

    report = {
        "files": len(files), "duration_s": round(dur_s, 1), "total_events": n_events,
        "acceptance_1_sub_second": {
            "BIN": dist("BIN"), "CB": dist("CB"),
            "PM_BOOK_real": dist("PM_BOOK"), "PM_BOOK_keepalives": keepalive_pm,
            "note": "distributions exclude synthetic keepalives (k=1); those are coverage, not deltas.",
            "binance_p50_ms": bin_p50, "threshold_ms": args.binance_p50_ms,
            "PASS": (bin_p50 is not None and bin_p50 < args.binance_p50_ms)},
        "acceptance_2_reconnect": {
            "ws_reconnects": len(reconnects), "forced_reconnects": len(forced),
            "sample_forced": forced[:5], "sample_reconnect": reconnects[:5],
            "PASS": (len(reconnects) + len(forced)) > 0},
        "acceptance_3_rollover": {
            "windows_seen": len(window_ts_seen), "boundaries_crossed": boundaries_crossed,
            "max_active_m15_gap_s": max_active_gap, "threshold_s": args.boundary_hole_s,
            "holes_over_threshold": boundary_holes[:10],
            "PASS": (boundaries_crossed >= 1 and (max_active_gap is None
                     or max_active_gap <= args.boundary_hole_s))},
        "acceptance_5_disk": {
            "total_bytes": total_bytes, "total_mb": round(total_bytes / 1e6, 1),
            "bytes_per_event": round(bytes_per_event, 1),
            "extrapolated_mb_per_day": round(per_day_bytes / 1e6, 1),
            "note": "compare to old recorder ~475MB/half-day (~950MB/day); event-driven + "
                    "spot throttle lands well under when tuned (see RUNBOOK disk budget)."},
    }

    print(json.dumps(report, indent=2))
    print("\n==== ACCEPTANCE CHECKLIST (this capture) ====")
    for k in ("acceptance_1_sub_second", "acceptance_2_reconnect",
              "acceptance_3_rollover"):
        print(f"  [{'PASS' if report[k]['PASS'] else 'FAIL'}] {k}")
    print(f"  [INFO] acceptance_5_disk: {report['acceptance_5_disk']['extrapolated_mb_per_day']} MB/day "
          f"({report['acceptance_5_disk']['bytes_per_event']} B/event)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
