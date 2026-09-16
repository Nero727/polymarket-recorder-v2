#!/usr/bin/env python3
"""Acceptance check for a recorder_v2 schema-3 (PM_TRADE) smoke capture — QMS #80 r3 repairs.

`verify_capture.py` covers latency/reconnect/rollover/disk and ALWAYS exits 0; it knows nothing
about PM_TRADE. This script checks the trade semantics on ONE session's log(s) and exits 1 on any
FAIL. Each check name says what is tested, not what one wishes were proved:

  single_session            : exactly one session_start; its args supply linger_s for reap expectations
  session_schema_3          : session_start.schema_version == 3
  session_ntp_block_present : the ntp block EXISTS — presence only, not synchronization (a constant
                              wall-clock error is invisible here; on-box `timedatectl` is separate and
                              mandatory)
  discovery_subscription_consistent : per cid the SEMANTIC discovery tuple (slug, window_ts, end_ts,
                              span, ordered tokens_up_dn) is identical across repeated feed_start records
                              (receipt time / connected are ignored); tokens_up_dn = two DISTINCT CANONICAL
                              uint256 strings; >= 1 pm_subscribe for the cid whose token set equals the
                              pair, repeated subscribes identical; no subscribe without a feed_start;
                              slug == btc-updown-15m-<window_ts>, end_ts == window_ts + 60*span
  receipt_stamps_valid      : every PM_TRADE / PM_TRADE_REJECT / PM_BOOK row has a finite numeric wall
                              time `t` (not bool) and a positive integer monotonic `m` (not bool)
  trade_rows_match_discovery : every PM_TRADE / PM_TRADE_REJECT row's cid is discovered and its wts /
                              span / slug equal the discovery tuple; raw.market (when present) == cid
  pm_trade_rows_normalized_from_raw : every PM_TRADE row has the v3 keys and each normalized field is
                              re-derived from its own raw payload (tok/leg from the pair, side, px, sz,
                              tx, exch, fee_bps, inv == exactly the invalid secondary fields)
  reject_rows_justified_by_raw : why == "token" iff raw.asset_id not in the pair; why == "field" iff in
                              pair and the primary rules fail
  lifecycle_consistent      : a stop marker (session_stop / duration_reached) exists; session_start.t <=
                              every stamped row; the stop marker is not earlier than the last stamped row
                              (minus a shutdown tolerance) — moving the terminal stamps earlier fails
  window_reaps_complete     : EVERY window_reap present is validated (discovered cid, at most one per cid,
                              counters == re-derived row counts); every discovered window whose
                              end_ts + linger_s + discovery_poll_s + margin lies before the session end
                              (= max of stop marker and last stamped row) must have EXACTLY ONE reap;
                              tail windows are listed, not required — but a reap they carry is validated
  heartbeat_snapshots_have_trades
  pm_book_mandatory_keys_no_extras : every PM_BOOK row has all mandatory v2 keys and no key outside the
                              v2 set (k optional)
  pm_book_rows_match_discovery : every PM_BOOK row's cid is discovered and wts / span / slug agree
  reconnect_evidence        : drop_test_fire >= 1 and >= 1 forced or observed reconnect
  window_boundary_crossed   : >= 2 distinct discovered window_ts
  trades_observed           : >= 1 PM_TRADE row (unless --allow-zero-trades)
  no_malformed_lines
  no_wall_clock_step        : over rows with valid stamps, wall-minus-monotonic range < 1 s and no step
                              > 1 s between consecutive stamped rows (logging order; monotonicity across
                              threads is NOT demanded)

Usage: python smoke_check_pm_trade.py --in <smoke.jsonl[.gz] ...> [--allow-zero-trades]
"""
from __future__ import annotations
import argparse, glob, gzip, json, math, re, sys
from collections import Counter, defaultdict

TX_RE = re.compile(r"^0x[0-9a-f]{64}$")
SLUG_RE = re.compile(r"^btc-updown-15m-(\d{10})$")
V2_BOOK_MANDATORY = {"t", "m", "src", "cid", "slug", "wts", "span", "leg", "exch", "bid", "ask", "bid_sz",
                     "ask_sz", "mid", "spread", "xs", "bids", "asks"}
V2_BOOK_OPTIONAL = {"k"}
V3_TRADE_KEYS = {"t", "m", "src", "cid", "slug", "wts", "span", "leg", "tok", "exch", "side", "px", "sz",
                 "fee_bps", "tx", "raw"}
UINT256_MAX = 2 ** 256 - 1
REAP_MARGIN_S = 2.0      # added to linger_s + discovery_poll_s (the reap check runs once per poll tick)
STOP_TOLERANCE_S = 5.0   # rows logged during shutdown may carry t slightly after the stop marker


def rows(paths):
    for p in paths:
        op = gzip.open if p.endswith(".gz") else open
        with op(p, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    yield {"_malformed": True}


def _f(x):
    """float(x) or None — mirrors recorder._to_float (None for non-numeric)."""
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def is_num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def stamps_valid(r: dict) -> bool:
    t, m = r.get("t"), r.get("m")
    return is_num(t) and t > 0 and isinstance(m, int) and not isinstance(m, bool) and m > 0


def canonical_uint256(x) -> str | None:
    s = str(x)
    if not s.isdigit() or int(s) > UINT256_MAX:
        return None
    return str(int(s))


def expected_norm(raw: dict) -> dict:
    """Re-derive the normalized PM_TRADE fields from a raw last_trade_price payload (the patch's rules)."""
    px, sz = _f(raw.get("price")), _f(raw.get("size"))
    side = str(raw.get("side") or "").upper()
    primary_ok = (px is not None and sz is not None and math.isfinite(px) and math.isfinite(sz)
                  and 0.0 < px < 1.0 and sz > 0.0 and side in ("BUY", "SELL"))
    fee = _f(raw.get("fee_rate_bps")); inv = []
    if fee is None or not math.isfinite(fee) or fee < 0.0:
        fee = None; inv.append("fee_bps")
    exch = _f(raw.get("timestamp"))
    if exch is None or not math.isfinite(exch) or exch <= 0.0:
        exch = None; inv.append("exch")
    txh = str(raw.get("transaction_hash") or "").lower()
    tx = txh if TX_RE.match(txh) else None
    return {"primary_ok": primary_ok, "px": px, "sz": sz, "side": side, "fee_bps": fee, "exch": exch,
            "inv": inv, "tx": tx, "tok": str(raw.get("asset_id") or "")}


def sem_tuple(fs: dict):
    ud = fs.get("tokens_up_dn")
    return (fs.get("slug"), fs.get("window_ts"), fs.get("end_ts"), fs.get("span"),
            tuple(str(x) for x in ud) if isinstance(ud, list) else None)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inputs", nargs="+", required=True)
    ap.add_argument("--allow-zero-trades", action="store_true")
    a = ap.parse_args()
    paths = sorted(p for g in a.inputs for p in glob.glob(g))
    if not paths:
        print("no input files"); return 2
    checks: dict[str, tuple[bool, str]] = {}
    sessions: list[dict] = []; stops: list[float] = []
    feed_starts: dict[str, list] = defaultdict(list)      # cid -> [semantic tuple, ...]
    subs: dict[str, list] = defaultdict(list)             # cid -> [sorted token tuple, ...]
    trades = defaultdict(list); rejects = defaultdict(list); reaps = defaultdict(list)
    book_rows = 0; book_missing = Counter(); book_extra = Counter(); book_meta_bad = 0; book_rows_by_cid = Counter()
    malformed = 0; bad_stamps = Counter()
    reconnects = 0; forced = 0; drop_fire = 0; hb_with_trades = 0; hb_total = 0
    wm_lo = wm_hi = None; wm_prev = None; wm_steps = 0; last_t = None; first_t = None
    book_meta: dict[str, set] = defaultdict(set)      # cid -> {(slug, wts, span)} seen on PM_BOOK rows
    for r in rows(paths):
        if r.get("_malformed"):
            malformed += 1; continue
        ev, src = r.get("ev"), r.get("src")
        if is_num(r.get("t")):
            last_t = r["t"] if last_t is None else max(last_t, r["t"])
            first_t = r["t"] if first_t is None else min(first_t, r["t"])
        if src in ("PM_TRADE", "PM_TRADE_REJECT", "PM_BOOK"):
            if stamps_valid(r):
                d = r["t"] - r["m"] / 1e9
                wm_lo = d if wm_lo is None else min(wm_lo, d); wm_hi = d if wm_hi is None else max(wm_hi, d)
                if wm_prev is not None and abs(d - wm_prev) > 1.0:
                    wm_steps += 1
                wm_prev = d
            else:
                bad_stamps[src] += 1
        if ev == "session_start":
            sessions.append(r)
        elif ev in ("session_stop", "duration_reached"):
            if is_num(r.get("t")):
                stops.append(r["t"])
        elif ev == "feed_start":
            feed_starts[r.get("cid")].append(sem_tuple(r))
        elif ev == "pm_subscribe":
            subs[r.get("cid")].append(tuple(sorted(str(t) for t in (r.get("tokens") or []))))
        elif ev == "window_reap":
            reaps[r.get("cid")].append(r.get("trades"))
        elif ev == "ws_reconnect":
            reconnects += 1
        elif ev == "force_reconnect":
            forced += 1
        elif ev == "drop_test_fire":
            drop_fire += 1
        elif ev == "heartbeat":
            hb_total += 1
            snaps = [v for v in r.values() if isinstance(v, list) and v and isinstance(v[0], dict) and "slug" in v[0]]
            if snaps and all("trades" in s for s in snaps[0]):
                hb_with_trades += 1
        elif src == "PM_BOOK":
            book_rows += 1; book_rows_by_cid[r.get("cid")] += 1
            book_missing.update(V2_BOOK_MANDATORY - set(r)); book_extra.update(set(r) - V2_BOOK_MANDATORY - V2_BOOK_OPTIONAL)
            book_meta[r.get("cid")].add((r.get("slug"), r.get("wts"), r.get("span")))
        elif src == "PM_TRADE":
            trades[r.get("cid")].append(r)
        elif src == "PM_TRADE_REJECT":
            rejects[r.get("cid")].append(r)

    # --- session ---
    checks["single_session"] = (len(sessions) == 1, f"session_start records={len(sessions)}")
    s0 = sessions[0] if len(sessions) == 1 else {}
    checks["session_schema_3"] = (s0.get("schema_version") == 3, f"schema_version={s0.get('schema_version')}")
    ntp = s0.get("ntp")
    checks["session_ntp_block_present"] = (isinstance(ntp, dict) and bool(ntp),
                                           f"ntp={'present' if ntp else 'missing'} (presence only; sync is the on-box check)")
    args = s0.get("args") or {}
    linger, poll = _f(args.get("linger_s")), _f(args.get("discovery_poll_s"))
    args_known = linger is not None and poll is not None
    linger = linger if linger is not None else 10.0
    poll = poll if poll is not None else 8.0
    stop_marker = max(stops) if stops else None
    end_t = max([x for x in (stop_marker, last_t) if x is not None], default=None)   # cannot be earlier than the last row
    s_t = s0.get("t")
    checks["lifecycle_consistent"] = (stop_marker is not None and is_num(s_t) and first_t is not None and s_t <= first_t
                                      and last_t is not None and stop_marker >= last_t - STOP_TOLERANCE_S,
                                      f"stop_marker={stop_marker} last_row_t={last_t} session_start_t={s_t} first_row_t={first_t}")
    # --- discovery (semantic tuple) vs subscription, per cid ---
    disc: dict[str, dict] = {}; bad_disc = []
    for cid, lst in feed_starts.items():
        st = lst[0]; slug, wts, end_ts, span, ud = st
        canon = [canonical_uint256(x) for x in ud] if isinstance(ud, tuple) and len(ud) == 2 else [None, None]
        m = SLUG_RE.match(str(slug or ""))
        ok = (all(x == st for x in lst)                                            # repeated feed_start: same semantic tuple
              and None not in canon and canon[0] != canon[1]                       # two distinct canonical uint256
              and list(ud) == canon                                                # already canonical on the tape
              and is_num(wts) and is_num(end_ts) and is_num(span) and span > 0
              and m is not None and int(m.group(1)) == int(wts) and float(end_ts) == float(wts) + 60.0 * float(span)
              and cid in subs and len(subs[cid]) >= 1                               # subscription evidence REQUIRED
              and all(s == subs[cid][0] for s in subs[cid])                         # repeated subscribes identical
              and subs[cid][0] == tuple(sorted(canon)))                             # subscribed pair == discovered pair
        if ok:
            disc[cid] = {"pair": (canon[0], canon[1]), "slug": slug, "wts": wts, "end_ts": end_ts, "span": span}
        else:
            bad_disc.append({"cid": (cid or "")[:10], "feed_starts": len(lst), "distinct_tuples": len(set(lst)),
                             "subs": len(subs.get(cid, []))})
    extra_subs = [c[:10] for c in subs if c not in feed_starts]
    checks["discovery_subscription_consistent"] = (len(feed_starts) > 0 and not bad_disc and not extra_subs,
                                                   f"feed_starts={len(feed_starts)} bad={bad_disc[:2]} subs_without_feed_start={extra_subs[:2]}")
    # --- receipt stamps ---
    checks["receipt_stamps_valid"] = (not bad_stamps, f"rows with invalid t/m by src: {dict(bad_stamps) or 'none'}")
    # --- trade / reject rows vs discovery ---
    meta_bad = []
    for cid in set(trades) | set(rejects):
        d = disc.get(cid)
        for r in list(trades.get(cid, [])) + list(rejects.get(cid, [])):
            raw = r.get("raw") if isinstance(r.get("raw"), dict) else {}
            ok = (d is not None and r.get("wts") == d["wts"]
                  and (r.get("src") == "PM_TRADE_REJECT" or (r.get("span") == d["span"] and r.get("slug") == d["slug"]))
                  and ("market" not in raw or str(raw.get("market")) == str(cid)))
            if not ok:
                meta_bad.append({"src": r.get("src"), "cid": (cid or "")[:10], "wts": r.get("wts"), "span": r.get("span"), "slug": r.get("slug")})
    checks["trade_rows_match_discovery"] = (not meta_bad, f"bad={meta_bad[:2]}")
    # --- PM_TRADE rows re-derived from raw ---
    n_tr = sum(len(v) for v in trades.values()); n_tx = 0; n_inv = 0; bad_tr = []
    for cid, lst in trades.items():
        pr = disc[cid]["pair"] if cid in disc else None
        for r in lst:
            raw = r.get("raw")
            if not (V3_TRADE_KEYS <= set(r) and isinstance(raw, dict)
                    and str(raw.get("event_type", "")).lower() == "last_trade_price"):
                bad_tr.append({"cid": (cid or "")[:10], "why": "keys/raw"}); continue
            e = expected_norm(raw)
            exp_leg = None
            if pr is not None:
                exp_leg = "UP" if e["tok"] == pr[0] else "DN" if e["tok"] == pr[1] else None
            ok = (e["primary_ok"] and pr is not None and exp_leg is not None
                  and r.get("tok") == e["tok"] and r.get("leg") == exp_leg
                  and r.get("side") == e["side"] and r.get("px") == e["px"] and r.get("sz") == e["sz"]
                  and r.get("tx") == e["tx"] and r.get("exch") == e["exch"] and r.get("fee_bps") == e["fee_bps"]
                  and (r.get("inv") if "inv" in r else []) == e["inv"])
            if not ok:
                bad_tr.append({k: r.get(k) for k in ("cid", "tok", "side", "px", "sz", "tx", "exch", "fee_bps", "inv", "leg")})
            n_tx += 1 if r.get("tx") else 0; n_inv += 1 if r.get("inv") else 0
    checks["pm_trade_rows_normalized_from_raw"] = (not bad_tr, f"trades={n_tr} with_tx={n_tx} inv={n_inv} bad={bad_tr[:2]}")
    # --- rejects justified by raw ---
    n_rej = sum(len(v) for v in rejects.values()); bad_rej = []
    for cid, lst in rejects.items():
        pr = disc[cid]["pair"] if cid in disc else None
        for r in lst:
            raw = r.get("raw")
            if not isinstance(raw, dict) or pr is None:
                bad_rej.append("raw/pair"); continue
            e = expected_norm(raw)
            in_pair = e["tok"] in pr
            why_ok = ((r.get("why") == "token" and not in_pair) or (r.get("why") == "field" and in_pair and not e["primary_ok"]))
            if not why_ok:
                bad_rej.append({"why": r.get("why"), "in_pair": in_pair, "primary_ok": e["primary_ok"]})
    checks["reject_rows_justified_by_raw"] = (not bad_rej, f"rejects={n_rej} bad={bad_rej[:2]}")
    # --- reap completeness: every reap present is validated; expected reaps derived from end times ---
    def _exp_counts(cid):
        return {"logged": len(trades.get(cid, [])),
                "rej_token": sum(1 for r in rejects.get(cid, []) if r.get("why") == "token"),
                "rej_field": sum(1 for r in rejects.get(cid, []) if r.get("why") == "field"),
                "no_txhash": sum(1 for r in trades.get(cid, []) if not r.get("tx")),
                "inv_field": sum(1 for r in trades.get(cid, []) if r.get("inv"))}
    slack = linger + poll + REAP_MARGIN_S
    expected_reap = [cid for cid, d in disc.items() if end_t is not None and float(d["end_ts"]) + slack < end_t]
    tail = [cid for cid in disc if cid not in expected_reap]
    reap_bad = []
    for cid, lst in reaps.items():                      # validate EVERY reap present (expected or tail)
        if cid not in disc:
            reap_bad.append(((cid or "")[:10], "reap for undiscovered cid")); continue
        if len(lst) != 1 or lst[0] != _exp_counts(cid):
            reap_bad.append(((cid or "")[:10], "reaps=%d" % len(lst), lst[:1], _exp_counts(cid)))
    for cid in expected_reap:                           # expected windows must have exactly one
        if cid not in reaps:
            reap_bad.append(((cid or "")[:10], "missing reap", "end_ts=%s slack=%s end_t=%s" % (disc[cid]["end_ts"], slack, end_t)))
    checks["window_reaps_complete"] = (end_t is not None and len(expected_reap) > 0 and not reap_bad,
                                       f"expected={len(expected_reap)} tail={len(tail)} reaps_present={sum(len(v) for v in reaps.values())} slack={slack}{'' if args_known else ' (defaults; args missing)'} bad={reap_bad[:2]}")
    checks["heartbeat_snapshots_have_trades"] = (hb_total > 0 and hb_with_trades == hb_total, f"{hb_with_trades}/{hb_total}")
    checks["pm_book_mandatory_keys_no_extras"] = (book_rows > 0 and not book_missing and not book_extra,
                                                  f"rows={book_rows} missing={dict(book_missing)} extra={dict(book_extra)}")
    bm_bad = [(c[:10] if c else c, sorted(v)[:2]) for c, v in book_meta.items()
              if c not in disc or v != {(disc[c]["slug"], disc[c]["wts"], disc[c]["span"])}]
    checks["pm_book_rows_match_discovery"] = (book_rows > 0 and not bm_bad, f"cids={len(book_meta)} bad={bm_bad[:2]}")
    checks["reconnect_evidence"] = (drop_fire > 0 and (forced + reconnects) > 0, f"drop_fire={drop_fire} forced={forced} ws_reconnect={reconnects}")
    checks["window_boundary_crossed"] = (len({d['wts'] for d in disc.values()}) >= 2, f"windows_seen={len({d['wts'] for d in disc.values()})}")
    checks["trades_observed"] = (n_tr > 0 or a.allow_zero_trades, f"trades={n_tr}")
    checks["no_malformed_lines"] = (malformed == 0, f"malformed={malformed}")
    wm_range = (wm_hi - wm_lo) if wm_lo is not None else None
    checks["no_wall_clock_step"] = (wm_range is not None and wm_range < 1.0 and wm_steps == 0,
                                    f"wall-minus-mono range={None if wm_range is None else round(wm_range, 3)} s steps={wm_steps} (rows with valid stamps only)")
    fails = 0
    for k, (ok, d) in checks.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {k}: {d}"); fails += 0 if ok else 1
    print(json.dumps({"files": paths, "checks": {k: {"PASS": ok, "detail": d} for k, (ok, d) in checks.items()}}, indent=1))
    print("SMOKE CHECK:", "PASS" if fails == 0 else f"FAIL ({fails})")
    return 0 if fails == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
