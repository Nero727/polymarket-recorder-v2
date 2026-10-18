"""Offline tests for delta_measure.py: the greedy pairing, event extraction (object or list payloads, kinds, m type),
and the summary's counts.  Run from recorder_v4/production:  python -m pytest -q test_delta_measure.py"""
import json

import delta_measure as DM

E = {"market": "0x1", "asset_id": "7", "price": "0.5", "size": "1", "fee_rate_bps": "0", "side": "BUY",
     "timestamp": "1792357202267", "event_type": "last_trade_price", "transaction_hash": "0xab"}


def env(p, m=100, k="msg"):
    return (json.dumps({"st": "pm", "f": "PM:x", "m": m, "k": k, "pt": "text", "p": json.dumps(p)}) + "\n").encode()


def test_greedy_pairs_in_order_within_the_bound():
    pairs, ua, ub = DM.greedy([0, 10, 50], [3, 12, 100], 5)
    assert pairs == [(0, 3), (10, 12)] and (ua, ub) == (1, 1)


def test_events_object_list_and_filters():
    assert [m for m, _ in DM.events(env(E))] == [100]
    other = dict(E, event_type="book")
    assert len(list(DM.events(env([E, dict(E, size="2"), other], m=7)))) == 2
    assert list(DM.events(env(E, k="sent"))) == []
    assert list(DM.events(env(E, m=1.5))) == []                       # not an exact integer m
    a = next(DM.events(env(E)))[1]
    b = next(DM.events(env(dict(reversed(list(E.items()))))))[1]
    assert a == b                                                      # canonical JSON: key order does not matter


def test_summary_counts_and_signs():
    s = DM.summary({"x": [0, 10_000_000_000], "y": [5]}, {"x": [100_000_000], "z": [7]})
    assert s["pairs"] == 1 and s["main_only"] == 2 and s["backup_only"] == 1
    assert s["abs_d_s"]["max"] == 0.1 and s["backup_first_share"] == 0.0 and s["identities"]["repeated_main"] == 1
