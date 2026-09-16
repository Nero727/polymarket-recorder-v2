#!/usr/bin/env python3
"""Deterministic replay test for recorder_pm_trade.patch (QMS #80 F-recorder).

Replays a RAW /ws/market capture (fixtures/ws_probe_raw_2026-09-15.jsonl.gz: 48,239 messages,
one m15 market, 90 s, receive-stamped) through MarketBookFeed._handle of BOTH the unpatched and the
patched recorder module, with identical (recv_wall, recv_mono_ns) per message, and asserts:

  1. PM_BOOK rows are BYTE-IDENTICAL (count, order, JSON content) between the two modules, for the
     AWS production throttle (100 ms) and for throttle 0;
  2. final BookState (full ladders, both legs) identical;
  3. PM_TRADE rows == the number of in-set `last_trade_price` events counted independently from the
     raw file (per leg too); every row carries a 0x+64-hex `tx`, side in {BUY, SELL}, finite px in
     (0,1), sz > 0, the raw payload, and the exchange timestamp;
  4. reject counters are zero on this capture; the health counter of the patched feed equals the
     unpatched one plus the trade count (the `_touch()` accounting is exactly one per logged trade);
  5. synthetic cases: a malformed trade (size "abc") and an out-of-set token each produce a
     PM_TRADE_REJECT row carrying the raw payload (why = field / token), never a PM_TRADE row; a
     missing hash gives tx null + no_txhash; a non-finite price is rejected; a malformed `timestamp`
     or `fee_rate_bps` is logged as PM_TRADE with the field null and listed in `inv` (raw kept).

Usage (from v10/recorder_v2):
  cp recorder.py /tmp/recorder_patched.py && patch /tmp/recorder_patched.py < proposed_2026-09-15/recorder_pm_trade.patch
  python proposed_2026-09-15/test_pm_trade_replay.py --original recorder.py --patched /tmp/recorder_patched.py \
         --probe proposed_2026-09-15/fixtures/ws_probe_raw_2026-09-15.jsonl.gz
"""
from __future__ import annotations
import argparse, gzip, importlib.util, json, sys, types


def load(path: str, name: str) -> types.ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def read_probe(path: str) -> list[tuple[float, str]]:
    op = gzip.open if path.endswith(".gz") else open
    out = []
    with op(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            out.append((float(d["recv"]), d["raw"]))
    return out


def expected_trades(msgs: list[tuple[float, str]], tokens: set[str]) -> dict[str, int]:
    per: dict[str, int] = {}
    for _, raw in msgs:
        m = json.loads(raw)
        for ev in (m if isinstance(m, list) else [m]):
            if isinstance(ev, dict) and str(ev.get("event_type") or "").lower() == "last_trade_price":
                a = str(ev.get("asset_id") or "")
                if a in tokens:
                    per[a] = per.get(a, 0) + 1
    return per


def discover_market(msgs: list[tuple[float, str]]) -> tuple[str, list[str]]:
    cid, toks = None, []
    for _, raw in msgs:
        m = json.loads(raw)
        for ev in (m if isinstance(m, list) else [m]):
            if isinstance(ev, dict) and ("bids" in ev or "asks" in ev):
                cid = cid or ev.get("market")
                a = str(ev.get("asset_id") or "")
                if a and a not in toks:
                    toks.append(a)
    if cid is None or len(toks) != 2:
        raise SystemExit(f"probe must contain one market with two book tokens; got {cid} {toks}")
    return cid, toks


def run(mod: types.ModuleType, mkt: dict, msgs: list[tuple[float, str]], throttle_ms: float):
    rows: list[dict] = []
    feed = mod.MarketBookFeed(mkt=mkt, log=rows.append, depth_n=999, throttle_ms=throttle_ms)
    for recv, raw in msgs:
        feed._handle(raw, recv, int(recv * 1e9))
    ladders = {t: (list(feed.book.bids.get(t, [])), list(feed.book.asks.get(t, [])))
               for t in mkt_tokens(mkt)}          # BookState stores sorted (price, size) lists per token
    depth = {t: feed.book.bbo_depth(t, 999) for t in mkt_tokens(mkt)}
    return feed, rows, ladders, depth


def mkt_tokens(mkt: dict) -> list[str]:
    return [str(mkt["up_token"]), str(mkt["dn_token"])]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--original", required=True)
    ap.add_argument("--patched", required=True)
    ap.add_argument("--probe", required=True)
    a = ap.parse_args()
    orig, patched = load(a.original, "recorder_orig"), load(a.patched, "recorder_patched")
    msgs = read_probe(a.probe)
    cid, toks = discover_market(msgs)
    wts = int(min(r for r, _ in msgs)) // 900 * 900
    mkt = {"condition_id": cid, "slug": f"btc-updown-15m-{wts}", "window_ts": wts, "span_min": 15,
           "end_ts": wts + 900, "up_token": toks[0], "dn_token": toks[1], "question": "replay"}
    exp = expected_trades(msgs, set(toks))
    fails = 0

    def check(cond: bool, label: str, detail: str = "") -> None:
        nonlocal fails
        print(("  ok   " if cond else "  FAIL ") + label + (f" — {detail}" if detail and not cond else ""))
        fails += 0 if cond else 1

    print(f"probe: {len(msgs)} messages, market {cid[:12]}…, tokens {[t[:10] + '…' for t in toks]}, "
          f"expected in-set trades {sum(exp.values())} {dict((k[:10], v) for k, v in exp.items())}")
    for thr in (100.0, 0.0):
        fo, ro, lo, do = run(orig, mkt, msgs, thr)
        fp, rp, lp, dp = run(patched, mkt, msgs, thr)
        bo = [json.dumps(r, sort_keys=True) for r in ro if r.get("src") == "PM_BOOK"]
        bp = [json.dumps(r, sort_keys=True) for r in rp if r.get("src") == "PM_BOOK"]
        check(len(bo) > 0 and bo == bp, f"throttle {thr:>5} ms: PM_BOOK byte-identical ({len(bo)} rows)",
              f"orig {len(bo)} vs patched {len(bp)}")
        check(lo == lp and do == dp, f"throttle {thr:>5} ms: final BookState identical")
        check(all(r.get("src") in ("PM_BOOK", "PM_TRADE") for r in rp),
              f"throttle {thr:>5} ms: only PM_BOOK/PM_TRADE rows emitted")
        tr = [r for r in rp if r.get("src") == "PM_TRADE"]
        per = {}
        for r in tr:
            per[r["tok"]] = per.get(r["tok"], 0) + 1
        check(per == exp, f"throttle {thr:>5} ms: PM_TRADE count == independent count ({len(tr)})", f"{per} vs {exp}")
        check(all(isinstance(r.get("tx"), str) and len(r["tx"]) == 66 and r["tx"].startswith("0x") for r in tr),
              f"throttle {thr:>5} ms: every PM_TRADE carries a 66-char tx hash")
        check(all(r["side"] in ("BUY", "SELL") and 0.0 < r["px"] < 1.0 and r["sz"] > 0 and r["exch"] is not None
                  and isinstance(r["raw"], dict) and r["leg"] in ("UP", "DN") for r in tr),
              f"throttle {thr:>5} ms: PM_TRADE field validity")
        check(fp.trade_stats == {"logged": len(tr), "rej_token": 0, "rej_field": 0, "no_txhash": 0, "inv_field": 0}
              and not any("inv" in r for r in tr),
              f"throttle {thr:>5} ms: trade_stats {fp.trade_stats}")
        check(fp.events == fo.events + len(tr), f"throttle {thr:>5} ms: health touches = book touches + trades",
              f"{fp.events} vs {fo.events}+{len(tr)}")
        # order: the k-th PM_TRADE row keeps its position relative to PM_BOOK rows (same input order)
        seq_p = [r["src"] for r in rp]
        check(seq_p.count("PM_TRADE") == len(tr) and len(rp) == len(ro) + len(tr),
              f"throttle {thr:>5} ms: row count = original + trades")

    # synthetic rejects
    rows: list[dict] = []
    f = patched.MarketBookFeed(mkt=mkt, log=rows.append, depth_n=999, throttle_ms=0.0)
    bad = {"event_type": "last_trade_price", "asset_id": toks[0], "price": "0.5", "size": "abc",
           "side": "BUY", "timestamp": "1789486597490", "fee_rate_bps": "0", "transaction_hash": "0x" + "a" * 64}
    f._handle(json.dumps(bad), 1.0, 1)
    out = dict(bad, asset_id="7" * 70, size="1")
    f._handle(json.dumps(out), 2.0, 2)
    notx = dict(bad, size="1"); notx.pop("transaction_hash")
    f._handle(json.dumps(notx), 3.0, 3)
    nan = dict(bad, size="1", price="nan")
    f._handle(json.dumps(nan), 4.0, 4)
    badts = dict(bad, size="1", timestamp="bad", fee_rate_bps="x")
    f._handle(json.dumps(badts), 5.0, 5)
    srcs = [(r["src"], r.get("why")) for r in rows]
    exp_srcs = [("PM_TRADE_REJECT", "field"), ("PM_TRADE_REJECT", "token"), ("PM_TRADE", None),
                ("PM_TRADE_REJECT", "field"), ("PM_TRADE", None)]
    check(srcs == exp_srcs and rows[2]["tx"] is None and all(isinstance(r["raw"], dict) for r in rows)
          and rows[1]["raw"]["asset_id"] == "7" * 70
          and rows[4]["exch"] is None and rows[4]["fee_bps"] is None and rows[4]["inv"] == ["fee_bps", "exch"]
          and f.trade_stats == {"logged": 2, "rej_token": 1, "rej_field": 2, "no_txhash": 1, "inv_field": 1},
          f"synthetic: rejects carry raw, no-tx, inv accounted {f.trade_stats} rows {srcs}")
    print("REPLAY TEST:", "PASS" if fails == 0 else f"FAIL ({fails})")
    return 0 if fails == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
