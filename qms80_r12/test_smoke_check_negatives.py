#!/usr/bin/env python3
"""Negative fixtures for smoke_check_pm_trade.py (Astra QMS #80 r2 + r3 bypasses). Each case takes
the CLEAN capture (Run C), applies ONE alteration to a temporary copy, runs the checker as a
subprocess, and asserts exit 1 with the named check failing. Also asserts: Run C unaltered → PASS
(exit 0); Run A (clock step) → FAIL on no_wall_clock_step. These are the modes thought of so far,
not a coverage claim.

Usage (from v10/recorder_v2):
  python proposed_2026-09-15/test_smoke_check_negatives.py \
      --clean proposed_2026-09-15/fixtures/smoke_local_2026-09-15/runC_clean/recorder_1789490435_20260915.jsonl.gz \
      --clockstep proposed_2026-09-15/fixtures/smoke_local_2026-09-15/runA_clock_step/recorder_1789489085_20260915.jsonl.gz
"""
from __future__ import annotations
import argparse, gzip, json, os, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
CHECKER = os.path.join(HERE, "smoke_check_pm_trade.py")


def load(path):
    op = gzip.open if path.endswith(".gz") else open
    with op(path, "rt", encoding="utf-8") as fh:
        return [json.loads(l) for l in fh if l.strip()]


def run_checker(recs, tmpdir, name):
    p = os.path.join(tmpdir, name + ".jsonl")
    with open(p, "w", encoding="utf-8") as fh:
        for r in recs:
            fh.write(json.dumps(r) + "\n")
    cp = subprocess.run([sys.executable, CHECKER, "--in", p], capture_output=True, text=True)
    failing = [l.split("]")[1].split(":")[0].strip() for l in cp.stdout.splitlines() if l.strip().startswith("[FAIL]")]
    return cp.returncode, failing


def first_index(recs, pred):
    for i, r in enumerate(recs):
        if pred(r):
            return i
    raise SystemExit("fixture lacks the record needed for a case")


def copy(recs):
    return json.loads(json.dumps(recs))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--clean", required=True)
    ap.add_argument("--clockstep", required=True)
    a = ap.parse_args()
    clean = load(a.clean)
    fails = 0
    CASES = [0]                                          # derived count, printed at the end

    def case(name, recs, expect_fail_checks):
        nonlocal fails
        CASES[0] += 1
        with tempfile.TemporaryDirectory() as td:
            rc, failing = run_checker(recs, td, name)
        ok = (rc == 1 and all(c in failing for c in expect_fail_checks)) if expect_fail_checks else (rc == 0 and not failing)
        print(f"  {'ok  ' if ok else 'FAIL'} {name}: exit={rc} failing={failing}")
        fails += 0 if ok else 1

    case("clean_run_passes", clean, [])
    case("clockstep_run_fails", load(a.clockstep), ["no_wall_clock_step"])
    # --- r2 bypasses ---
    case("no_pm_subscribe", [r for r in clean if r.get("ev") != "pm_subscribe"], ["discovery_subscription_consistent"])
    i = first_index(clean, lambda r: r.get("ev") == "pm_subscribe")
    conflict = copy(clean[i]); conflict["tokens"] = [conflict["tokens"][0], "7" * 70]
    case("conflicting_pm_subscribe", clean[: i + 1] + [conflict] + clean[i + 1:], ["discovery_subscription_consistent"])
    j = first_index(clean, lambda r: r.get("ev") == "feed_start")
    recs = copy(clean); recs[j]["tokens_up_dn"] = [recs[j]["tokens_up_dn"][0]] * 2
    case("feed_start_duplicate_tokens", recs, ["discovery_subscription_consistent"])
    k = first_index(clean, lambda r: r.get("src") == "PM_TRADE")
    recs = copy(clean); t = recs[k]
    t["sz"] = float("inf"); t["exch"] = "bad"; t["fee_bps"] = -1.0; t["side"] = "SELL" if t["side"] == "BUY" else "BUY"
    case("corrupted_trade_raw_kept", recs, ["pm_trade_rows_normalized_from_raw"])
    recs = copy(clean); recs[k]["tx"] = "0x" + "a" * 64
    case("tx_not_from_raw", recs, ["pm_trade_rows_normalized_from_raw"])
    recs = copy(clean); recs[k]["inv"] = ["exch"]; recs[k]["exch"] = None
    case("inv_not_justified_by_raw", recs, ["pm_trade_rows_normalized_from_raw"])
    recs = copy(clean); rej = copy(recs[k])
    rej["src"] = "PM_TRADE_REJECT"; rej["why"] = "field"
    for key in ("side", "px", "sz", "fee_bps", "tx", "exch", "slug", "span", "leg"): rej.pop(key, None)
    case("unjustified_reject", recs[:k] + [rej] + recs[k:], ["reject_rows_justified_by_raw", "window_reaps_complete"])
    s = first_index(clean, lambda r: r.get("ev") == "session_start")
    case("two_sessions", clean + [copy(clean[s])], ["single_session"])
    m = first_index(clean, lambda r: r.get("ev") == "window_reap")
    recs = copy(clean); recs[m]["trades"]["logged"] += 1
    case("reap_counter_tampered", recs, ["window_reaps_complete"])
    b = first_index(clean, lambda r: r.get("src") == "PM_BOOK")
    recs = copy(clean); recs[b].pop("bids")
    case("pm_book_missing_key", recs, ["pm_book_mandatory_keys_no_extras"])
    recs = copy(clean); recs[s]["schema_version"] = 2
    case("schema_2", recs, ["session_schema_3"])
    # --- r3 bypasses ---
    recs = copy(clean)
    for r in recs:
        if r.get("src") == "PM_TRADE":
            r["t"] = None; r["m"] = None
    case("null_receipt_stamps_on_trades", recs, ["receipt_stamps_valid"])
    recs = copy(clean)
    for r in recs:
        if r.get("src") == "PM_TRADE":
            r["t"] = True; r["m"] = True
    case("bool_receipt_stamps_on_trades", recs, ["receipt_stamps_valid"])
    dup = copy(clean[j]); dup["window_ts"] = dup["window_ts"] + 900; dup["end_ts"] = dup["end_ts"] + 900
    dup["slug"] = f"btc-updown-15m-{dup['window_ts']}"
    case("feed_start_same_pair_conflicting_window", clean[: j + 1] + [dup] + clean[j + 1:], ["discovery_subscription_consistent"])
    recs = copy(clean); recs[k]["wts"] = -1; recs[k]["span"] = 5; recs[k]["slug"] = "wrong"
    case("trade_window_metadata_wrong", recs, ["trade_rows_match_discovery"])
    recs = copy(clean); recs[k]["raw"]["market"] = "0x" + "b" * 64
    case("trade_raw_market_mismatch", recs, ["trade_rows_match_discovery"])
    case("first_window_reap_removed", [r for n, r in enumerate(clean) if n != m], ["window_reaps_complete"])
    recs = copy(clean); extra = copy(clean[m]); extra["cid"] = "0x" + "c" * 64
    case("reap_for_unknown_cid", recs + [extra], ["window_reaps_complete"])
    recs = copy(clean); recs[b]["wts"] = recs[b]["wts"] + 900
    case("pm_book_window_mismatch", recs, ["pm_book_rows_match_discovery"])
    # --- r4 partial findings (tail reaps unchecked; terminal stamps moved earlier; poll-aware slack) ---
    reaped = {r.get("cid") for r in clean if r.get("ev") == "window_reap"}
    tail_cid = next(r["cid"] for r in clean if r.get("ev") == "feed_start" and r["cid"] not in reaped)
    bogus = copy(clean[m]); bogus["cid"] = tail_cid; bogus["trades"] = {"logged": 999, "rej_token": 0, "rej_field": 0, "no_txhash": 0, "inv_field": 0}
    case("tail_window_reap_bogus_counters", clean + [bogus], ["window_reaps_complete"])
    case("duplicate_reap", clean + [copy(clean[m])], ["window_reaps_complete"])
    recs = copy(clean); early = clean[m]["t"] - 1.0
    for r in recs:
        if r.get("ev") in ("session_stop", "duration_reached"):
            r["t"] = early
    case("terminal_stamps_moved_earlier", recs, ["lifecycle_consistent"])
    recs2 = [r for r in recs if not (r.get("ev") == "window_reap" and r.get("cid") == clean[m]["cid"])]
    case("terminal_stamps_moved_earlier_hiding_missing_reap", recs2, ["lifecycle_consistent", "window_reaps_complete"])
    case("no_stop_marker", [r for r in clean if r.get("ev") not in ("session_stop", "duration_reached")], ["lifecycle_consistent"])
    print("NEGATIVE FIXTURES:", "PASS" if fails == 0 else f"FAIL ({fails})", f"({CASES[0]} cases)")
    return 0 if fails == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
