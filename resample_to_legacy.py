"""resample_to_legacy.py — convert a recorder_v2 event log to the LEGACY
`market_data_BTC_*.csv` row grid, so every existing analysis script in
`v10/analysis/simcal/` runs on new-era data unchanged.

The legacy schema is a wide 57-column row sampled on a time grid: BTC spot
(binance/coinbase/avg) + per-cadence (m5/m15/h1/d1) window metadata, BBO, and
depth ladders. This recorder captures the m15 (and optionally m5) BTC up/down book
+ BTC spot; those blocks are filled from the event log by FORWARD-FILLING the last
known state onto each grid tick. h1/d1 blocks are emitted as empty columns
(this recorder does not track the hourly/daily windows) — schema-compatible, and
the acceptance consumer (`regime_recent.py`) keys only off the m15 block.

Single streaming pass: events arrive in receive-time order; at each grid tick we
emit a row reflecting every event seen up to that instant.

  fv columns: BLANK by default. The legacy recorder's exact fair-value formula is
  not in the repo (it lived on the recording box). `--fv-vol-bps V` fills them with
  an APPROXIMATE normal model P(BTC_end>strike) — clearly not the legacy formula;
  off by default so we never silently emit a wrong fv (see project memory:
  verify-provenance-dont-overclaim).

Usage:
  python resample_to_legacy.py --in "C:\\polybot_recorder\\raw\\recorder_*_2026*.jsonl*" \
      --out market_data_BTC_v2_resampled.csv --grid-ms 500
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import glob
import gzip
import json
import math
import sys
from typing import Any, Iterator, Optional

# ---- exact legacy header (from real market_data_BTC_*.csv on the G: mount) ----
PREFIX = ["timestamp", "datetime_utc", "binance_btc", "coinbase_btc", "avg_btc"]


def _span_cols(prefix: str, *, depth: bool) -> list[str]:
    cols = [f"{prefix}_slug", f"{prefix}_window_ts", f"{prefix}_window_start_price",
            f"{prefix}_mins_left", f"{prefix}_up_bid", f"{prefix}_up_ask",
            f"{prefix}_down_bid", f"{prefix}_down_ask", f"{prefix}_fv_up", f"{prefix}_fv_down"]
    if depth:
        cols += [f"{prefix}_up_depth_bids", f"{prefix}_up_depth_asks",
                 f"{prefix}_down_depth_bids", f"{prefix}_down_depth_asks"]
    return cols


HEADER = (PREFIX
          + _span_cols("m5", depth=True)
          + _span_cols("m15", depth=True)
          + _span_cols("h1", depth=True)
          + _span_cols("d1", depth=False))
assert len(HEADER) == 57, f"legacy header must be 57 cols, got {len(HEADER)}"


def _utc_iso(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).isoformat()


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def iter_events(patterns: list[str]) -> Iterator[dict[str, Any]]:
    """Yield price + window_open events, chained across files in time (filename)
    order. Daily-rotated files are chronologically separate, so filename sort ==
    time order; intra-file thread jitter is < grid resolution and immaterial."""
    files: list[str] = []
    for pat in patterns:
        files.extend(glob.glob(pat))
    files = sorted(set(files))
    if not files:
        print(f"no input files matched: {patterns}", file=sys.stderr)
        return
    for f in files:
        opener = gzip.open if f.endswith(".gz") else open
        with opener(f, "rt", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except (json.JSONDecodeError, TypeError):
                    continue
                if ("src" in d) or (d.get("ev") == "window_open"):
                    yield d


class Resampler:
    def __init__(self, *, grid_s: float, fv_vol_bps: Optional[float]) -> None:
        self.grid_s = grid_s
        self.fv_vol_bps = fv_vol_bps
        self.bin_px: Optional[float] = None
        self.cb_px: Optional[float] = None
        # book[(span, wts, leg)] -> dict(bid, ask, bid_sz, ask_sz, bids, asks)
        self.book: dict[tuple[int, int, str], dict[str, Any]] = {}
        self.start_price: dict[tuple[int, int], float] = {}

    # ---- state application ----
    def apply(self, ev: dict[str, Any]) -> None:
        if ev.get("ev") == "window_open":
            sp = ev.get("start_price")
            if sp is not None:
                self.start_price[(int(ev["span"]), int(ev["wts"]))] = float(sp)
            return
        src = ev.get("src")
        if src == "BIN":
            if ev.get("px") is not None:
                self.bin_px = float(ev["px"])
        elif src == "CB":
            if ev.get("px") is not None:
                self.cb_px = float(ev["px"])
        elif src == "PM_BOOK":
            span, wts, leg = int(ev["span"]), int(ev["wts"]), ev["leg"]
            self.book[(span, wts, leg)] = {
                "bid": ev.get("bid"), "ask": ev.get("ask"),
                "bid_sz": ev.get("bid_sz"), "ask_sz": ev.get("ask_sz"),
                "bids": ev.get("bids") or [], "asks": ev.get("asks") or []}
            # capture start price from spot the first time a window becomes active
            key = (span, wts)
            if key not in self.start_price:
                avg = self._avg_btc()
                if avg is not None:
                    self.start_price[key] = avg

    def _avg_btc(self) -> Optional[float]:
        pxs = [p for p in (self.bin_px, self.cb_px) if p is not None]
        return sum(pxs) / len(pxs) if pxs else None

    # ---- fv (optional, approximate) ----
    def _fv_up(self, strike: Optional[float], btc: Optional[float], mins_left: float) -> Optional[float]:
        if self.fv_vol_bps is None or strike is None or btc is None or strike <= 0:
            return None
        tau = max(mins_left, 0.0) / 60.0                       # hours remaining
        if tau <= 0:
            return 1.0 if btc >= strike else 0.0
        sigma = (self.fv_vol_bps / 1e4) * math.sqrt(tau)       # vol over remaining horizon
        if sigma <= 0:
            return 1.0 if btc >= strike else 0.0
        z = math.log(btc / strike) / sigma
        return _norm_cdf(z)

    # ---- one span's 14 (or 10) columns ----
    def _span_block(self, span: int, tick: float, *, depth: bool) -> list[Any]:
        secs = span * 60
        wts = int(tick // secs) * secs
        slug = f"btc-updown-{span}m-{wts}"
        mins_left = round((wts + secs - tick) / 60.0, 4)
        sp = self.start_price.get((span, wts))
        up = self.book.get((span, wts, "UP"))
        dn = self.book.get((span, wts, "DN"))
        btc = self._avg_btc()
        fv_up = self._fv_up(sp, btc, mins_left)
        fv_dn = (None if fv_up is None else round(1.0 - fv_up, 6))
        row = [slug, wts, ("" if sp is None else round(sp, 2)), mins_left,
               (up or {}).get("bid", ""), (up or {}).get("ask", ""),
               (dn or {}).get("bid", ""), (dn or {}).get("ask", ""),
               ("" if fv_up is None else round(fv_up, 6)),
               ("" if fv_dn is None else fv_dn)]
        if depth:
            row += [json.dumps((up or {}).get("bids", [])), json.dumps((up or {}).get("asks", [])),
                    json.dumps((dn or {}).get("bids", [])), json.dumps((dn or {}).get("asks", []))]
        return row

    # ---- one grid row ----
    def emit_row(self, tick: float, has_m5: bool) -> list[Any]:
        avg = self._avg_btc()
        row = [round(tick, 6), _utc_iso(tick),
               ("" if self.bin_px is None else self.bin_px),
               ("" if self.cb_px is None else self.cb_px),
               ("" if avg is None else round(avg, 3))]
        # m5: only if captured (else empty block but keep the 14 columns)
        if has_m5:
            row += self._span_block(5, tick, depth=True)
        else:
            row += [""] * 14
        row += self._span_block(15, tick, depth=True)   # m15 (the acceptance block)
        row += [""] * 14                                 # h1 (not captured)
        row += [""] * 10                                 # d1 (not captured)
        assert len(row) == 57
        return row


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Resample a recorder_v2 event log to the legacy 57-col grid.")
    ap.add_argument("--in", dest="inputs", nargs="+", required=True,
                    help="event-log file(s)/glob(s) (.jsonl or .jsonl.gz).")
    ap.add_argument("--out", required=True, help="output CSV path (legacy market_data_BTC schema).")
    ap.add_argument("--grid-ms", type=float, default=500.0, help="grid interval in ms (default 500).")
    ap.add_argument("--start", type=float, default=None, help="epoch start (default: first event).")
    ap.add_argument("--end", type=float, default=None, help="epoch end (default: last event).")
    ap.add_argument("--fv-vol-bps", type=float, default=None,
                    help="fill fv_up/fv_down with an APPROXIMATE normal model at this per-sqrt-hour vol "
                         "(bps); OFF by default (fv left blank — not the legacy formula).")
    args = ap.parse_args(list(argv) if argv is not None else None)

    grid_s = args.grid_ms / 1000.0
    rs = Resampler(grid_s=grid_s, fv_vol_bps=args.fv_vol_bps)

    # First scan detects whether any m5 events exist (so the m5 block is filled).
    has_m5 = False
    for ev in iter_events(args.inputs):
        if ev.get("src") == "PM_BOOK" and int(ev.get("span", 0)) == 5:
            has_m5 = True
            break

    next_tick: Optional[float] = None
    rows = 0
    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(HEADER)
        for ev in iter_events(args.inputs):
            t = float(ev["t"])
            if next_tick is None:
                next_tick = args.start if args.start is not None else t
            while next_tick < t:
                if args.end is not None and next_tick > args.end:
                    break
                w.writerow(rs.emit_row(next_tick, has_m5))
                rows += 1
                next_tick += grid_s
            if args.end is not None and next_tick > args.end:
                break
            rs.apply(ev)
        # trailing tick (reflects all applied events)
        if next_tick is not None and (args.end is None or next_tick <= args.end):
            w.writerow(rs.emit_row(next_tick, has_m5))
            rows += 1

    print(json.dumps({"resampled": True, "out": args.out, "grid_ms": args.grid_ms,
                      "rows": rows, "has_m5": has_m5, "fv_filled": args.fv_vol_bps is not None},
                     indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
