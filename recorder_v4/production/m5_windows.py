"""m5_windows.py -- read-only usability check of the BTC Up/Down 5-minute windows in raw namespace "m5" (2026-11-16).

Operator rule: a window W (feed PM:btc-updown-5m-<W>, span 300 s) is usable only if its book is captured from at most
5 s after the start to at most 5 s before the end, with every gap marked.  Here, from the raw pm stream alone:

  connection epoch   one (session, epoch) of the window's feed, from its `open` record to its `close` record;
  covered from       the later of the two tokens' first `book` message inside that epoch (the book is known from then);
  covered until      the epoch's `close` record; an epoch without one (its session ended without closing it) is covered
                     until its last record and its end is an UNMARKED gap;
  usable             covered from <= W + 5 and covered until >= W + 295 (union of the epochs), and every hole of the
                     union inside [W, W + 300] is marked (a close record, then a new epoch); a hole only waiting for a
                     book after a reconnect is listed as marked (both ends are records).
Other record kinds of the feed (anything but msg, open, close, sent, ping, ctrl_pong, pong) are listed as markers.

Reads pm_*_<hour>_*.jsonl.gz of the hour before, the hour and the hour after (the prefetch opens about 120 s before W, the
linger closes about 10 s after W + 300).  Writes nothing; prints one JSON object (per window, and an hour summary).
Usage: python3 -I m5_windows.py RAW_NAMESPACE_DIR YYYYMMDDHH [YYYYMMDDHH ...]"""
from __future__ import annotations

import datetime as dt
import glob
import gzip
import json
import os
import sys

SPAN_S, EDGE_S = 300, 5
QUIET = {"msg", "open", "close", "sent", "ping", "ctrl_pong", "pong"}


def hour_ts(h: str) -> int:
    return int(dt.datetime.strptime(h, "%Y%m%d%H").replace(tzinfo=dt.timezone.utc).timestamp())


def hour_str(t: int) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y%m%d%H")


def chunks(ns_dir: str, hours: list[str]) -> list[str]:
    out = []
    for h in hours:
        out += glob.glob(os.path.join(ns_dir, "session_*", f"pm_*_{h}_*.jsonl.gz"))
    return sorted(out)


def book_assets(payload: str) -> list[str]:
    """asset ids of the `book` events in one market-channel frame (a dict or a list of dicts)."""
    if '"book"' not in payload:
        return []
    try:
        d = json.loads(payload)
    except ValueError:
        return []
    return [str(e.get("asset_id")) for e in (d if isinstance(d, list) else [d])
            if isinstance(e, dict) and e.get("event_type") == "book"]


def collect(files: list[str], feeds: set[str]) -> dict:
    """feed -> {(session, epoch): {open, close, last, books{asset: first t}, tokens, msgs}}, plus markers."""
    out: dict = {f: {"epochs": {}, "markers": []} for f in feeds}
    for path in files:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if '"f":"PM:btc-updown-5m-' not in line:
                    continue
                e = json.loads(line)
                f = e.get("f")
                if f not in out:
                    continue
                key = (e["s"], e["e"])
                ep = out[f]["epochs"].setdefault(key, {"open": None, "close": None, "last": None, "books": {},
                                                       "tokens": None, "msgs": 0})
                t, k = e["t"], e["k"]
                ep["last"] = t if ep["last"] is None else max(ep["last"], t)
                if k == "open":
                    ep["open"] = t
                elif k == "close":
                    ep["close"] = t
                elif k == "sent":
                    try:
                        ep["tokens"] = sorted(json.loads(e["p"]).get("assets_ids") or [])
                    except ValueError:
                        pass
                elif k == "msg":
                    ep["msgs"] += 1
                    for a in book_assets(e["p"] if isinstance(e.get("p"), str) else ""):
                        ep["books"].setdefault(a, t)
                elif k not in QUIET:
                    out[f]["markers"].append({"t": t, "kind": k, "session": e["s"], "epoch": e["e"]})
    return out


def judge(w: int, rec: dict) -> dict:
    ivals = []
    for (sess, epoch), ep in sorted(rec["epochs"].items(), key=lambda kv: kv[1]["open"] or kv[1]["last"] or 0):
        toks = ep["tokens"] or sorted(ep["books"])
        have = [ep["books"].get(a) for a in toks]
        start = max(have) if toks and all(x is not None for x in have) and len(toks) == 2 else None
        marked_end = ep["close"] is not None
        end = ep["close"] if marked_end else ep["last"]
        if start is not None and end is not None and end > start:
            ivals.append((start, end, marked_end, sess, epoch))
    lo, hi = w, w + SPAN_S
    first = min((a for a, *_ in ivals), default=None)
    last = max((b for _, b, *_ in ivals), default=None)
    gaps, cur, cur_marked = [], lo, True
    for a, b, marked_end, *_ in sorted(ivals):
        if a > cur and cur < hi and a > lo:
            gaps.append({"from_s": round(max(cur, lo) - w, 3), "to_s": round(min(a, hi) - w, 3),
                         "marked": cur_marked})
        if b > cur:
            cur, cur_marked = b, marked_end
    if cur < hi and ivals:
        gaps.append({"from_s": round(max(cur, lo) - w, 3), "to_s": round(hi - w, 3), "marked": cur_marked})
    inner = [g for g in gaps if g["from_s"] > EDGE_S and g["to_s"] < SPAN_S - EDGE_S]
    usable = (first is not None and first <= w + EDGE_S and last is not None and last >= hi - EDGE_S
              and all(g["marked"] for g in inner))
    return {"window_ts": w, "feed": f"PM:btc-updown-5m-{w}", "usable": usable,
            "covered_from_s": None if first is None else round(first - w, 3),
            "covered_until_s": None if last is None else round(last - w, 3),
            "gaps": gaps, "epochs": len(rec["epochs"]), "msgs": sum(ep["msgs"] for ep in rec["epochs"].values()),
            "markers": rec["markers"]}


def check_hour(ns_dir: str, h: str) -> dict:
    h0 = hour_ts(h)
    wins = [h0 + SPAN_S * k for k in range(12)]
    feeds = {f"PM:btc-updown-5m-{w}" for w in wins}
    data = collect(chunks(ns_dir, [hour_str(h0 - 3600), h, hour_str(h0 + 3600)]), feeds)
    rows = [judge(w, data[f"PM:btc-updown-5m-{w}"]) for w in wins]
    return {"hour": h, "windows": rows, "usable": sum(r["usable"] for r in rows),
            "not_usable": [r["window_ts"] for r in rows if not r["usable"]]}


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__, file=sys.stderr)
        return 1
    for h in argv[1:]:
        print(json.dumps(check_hour(argv[0], h), separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
