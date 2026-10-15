"""Investigate the G10 mismatch episode at REST ts 1791987301129 (2026-10-14 14:15:01.129 UTC): compare each REST
book of the mismatched polls with EVERY WS-rebuilt state of the same asset from 30 s before to 10 s after the REST
timestamp (book_verify only looks 1..50 ms after).  Usage: python episode_1415.py PKG SESSION_DIR G10_EVIDENCE"""
import datetime as dt
import json
import sys
from decimal import Decimal
from pathlib import Path

pkg, sd, ev_path = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
sys.path.insert(0, str(pkg))
import book_verify as bv  # noqa: E402
import raw_replay as rr  # noqa: E402

T = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%H:%M:%S.%f")[:-3]
ev = json.loads(ev_path.read_text())
mis = [m for m in ev["mismatches"] if m["stream"] == "pm"]
want = {m["poll_id"]: m for m in mis}
rest = {}
for e in rr.iter_envelopes(sd, "book"):
    if e.get("k") != "http":
        continue
    o = json.loads(e["p"])
    if o.get("poll_id") in want and o.get("attempt") is not None:
        m = want[o["poll_id"]]
        cls, why, book = bv.parse_rest_book(o, m["cid"], m["asset"])
        if cls == "valid" and book["ts"] == m["rest_ts"]:
            rest[m["asset"]] = {"book": book, "poll": o["poll_id"], "req": o.get("t_req"), "resp": o.get("t_resp")}
print("REST books found:", {a[-6:]: (r["poll"], T(r["req"]), T(r["resp"]), r["book"]["levels"]) for a, r in rest.items()})
lo = mis[0]["rest_ts"] / 1000 - 30
hi = mis[0]["rest_ts"] / 1000 + 10
seen = {a: [] for a in rest}
rep = rr.BookReplay(rr.loss_intervals(sd, "pm"), stream="pm")


def observe(env, idx, event, touched):
    if not (lo <= env["t"] <= hi):
        return
    for tok in touched:                                   # the observer receives token ids; books are keyed (f, e, tok)
        if tok not in rest:
            continue
        b = rep.books.get((env["f"], env["e"], tok))
        if b is None:
            continue
        bids = {p: Decimal(v[1]) for p, v in b["bids"].items()}     # as book_verify: level = (price text, size text)
        asks = {p: Decimal(v[1]) for p, v in b["asks"].items()}
        d = bv.diff_books(rest[tok]["book"], bids, asks, limit=3)
        seen[tok].append((env["t"], d["count"], b["valid"], env.get("e"), event.get("event_type")))


rep.observer = observe
for e in rr.iter_envelopes(sd, "pm"):
    rep.apply_envelope(e)
for tok, rows in seen.items():
    rt = mis[0]["rest_ts"] / 1000
    print(f"\nasset ...{tok[-6:]}: {len(rows)} WS states in [-30 s, +10 s]")
    best = sorted(rows, key=lambda r: (r[1], abs(r[0] - rt)))[:5]
    for t, n, valid, epoch, et in best:
        print(f"  best: {T(t)} ({t - rt:+.3f} s from REST ts) differing levels {n} valid {valid} epoch {epoch} {et}")
    at = [r for r in rows if r[0] <= rt]
    if at:
        t, n, valid, epoch, et = at[-1]
        print(f"  state in force at the REST ts: {T(t)} differing levels {n} valid {valid}")
    exact = [r for r in rows if r[1] == 0]
    print(f"  exact matches: {len(exact)}" + (f", nearest {exact[0][0] - rt:+.3f} s" if exact else ""))
    inval = [r for r in rows if not r[2]]
    print(f"  WS states marked invalid in the range: {len(inval)}" + (f" ({T(inval[0][0])} .. {T(inval[-1][0])})" if inval else ""))
