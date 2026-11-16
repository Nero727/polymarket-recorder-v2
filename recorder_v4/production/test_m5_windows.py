"""Tests for m5_windows.py (the 5-minute window usability check) on synthetic raw chunks."""
import gzip
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import m5_windows as M  # noqa: E402

H = "2026111610"
H0 = M.hour_ts(H)
UP, DN = "111", "222"


def env(sess, feed, epoch, t, k, p, o=[0]):
    o[0] += 1
    pt = "json" if k != "msg" else "text"
    return {"v": "raw1", "b": "b", "s": sess, "st": "pm", "f": feed, "e": epoch, "o": o[0], "t": t, "m": 0, "k": k,
            "pt": pt, "n": len(p), "p": p}


def book(tok):
    return json.dumps({"market": "0xc", "asset_id": tok, "bids": [], "asks": [], "event_type": "book"})


def epoch_records(sess, w, epoch, t_open, t_books, t_close=None, tokens=(UP, DN), msgs=3):
    feed = f"PM:btc-updown-5m-{w}"
    r = [env(sess, feed, epoch, t_open, "open", json.dumps({"epoch": epoch})),
         env(sess, feed, epoch, t_open + 0.01, "sent", json.dumps({"assets_ids": list(tokens), "type": "market"}))]
    for tok, tb in zip(tokens, t_books):
        if tb is not None:
            r.append(env(sess, feed, epoch, tb, "msg", book(tok)))
    for i in range(msgs):
        r.append(env(sess, feed, epoch, t_open + 1 + i, "msg", json.dumps({"event_type": "price_change"})))
    if t_close is not None:
        r.append(env(sess, feed, epoch, t_close, "close", json.dumps({"code": 1000})))
    return r


def write(ns, sess, records):
    by_hour = {}
    for r in records:
        by_hour.setdefault(M.hour_str(int(r["t"])), []).append(r)
    d = ns / f"session_{sess}"
    d.mkdir(parents=True, exist_ok=True)
    for h, rs in by_hour.items():
        part = len(list(d.glob(f"pm_{sess}_{h}_*.jsonl.gz"))) + 1
        with gzip.open(d / f"pm_{sess}_{h}_{part:03d}.jsonl.gz", "wt", encoding="utf-8") as fh:
            for r in sorted(rs, key=lambda x: x["t"]):
                fh.write(json.dumps(r, separators=(",", ":")) + "\n")


def row(res, w):
    return next(x for x in res["windows"] if x["window_ts"] == w)


def test_prefetched_window_across_the_hour_boundary_is_usable(tmp_path):
    w = H0                                                     # opened in the previous hour's file
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 118, (w - 117.9, w - 117.8), w + 310))
    r = row(M.check_hour(str(tmp_path), H), w)
    assert r["usable"] is True and r["covered_from_s"] == -117.8 and r["covered_until_s"] == 310 and r["gaps"] == []


def test_late_subscription_early_close_and_one_sided_book_are_not_usable(tmp_path):
    w1, w2, w3 = H0 + 300, H0 + 600, H0 + 900
    write(tmp_path, "s1", epoch_records("s1", w1, 1, w1 + 20, (w1 + 20.5, w1 + 20.6), w1 + 310)
          + epoch_records("s1", w2, 1, w2 - 100, (w2 - 99, w2 - 99), w2 + 290)
          + epoch_records("s1", w3, 1, w3 - 100, (w3 - 99, None), w3 + 310))
    res = M.check_hour(str(tmp_path), H)
    assert [row(res, w)["usable"] for w in (w1, w2, w3)] == [False, False, False]
    assert row(res, w1)["covered_from_s"] == 20.6 and row(res, w2)["covered_until_s"] == 290
    assert row(res, w3)["covered_from_s"] is None
    assert set(res["not_usable"]) >= {w1, w2, w3}


def test_a_marked_reconnect_inside_the_window_keeps_it_usable_and_lists_the_gap(tmp_path):
    w = H0 + 1200
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), w + 100)
          + epoch_records("s1", w, 2, w + 101, (w + 101.5, w + 101.4), w + 310))
    r = row(M.check_hour(str(tmp_path), H), w)
    assert r["usable"] is True and r["epochs"] == 2
    assert r["gaps"] == [{"from_s": 100.0, "to_s": 101.5, "marked": True}]


def test_a_session_that_ends_without_a_close_record_leaves_an_unmarked_gap(tmp_path):
    w = H0 + 1500
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), None, msgs=150))   # last at w+39
    write(tmp_path, "s2", epoch_records("s2", w, 1, w + 60, (w + 61, w + 61), w + 310))
    r = row(M.check_hour(str(tmp_path), H), w)
    assert r["usable"] is False and r["gaps"] == [{"from_s": 40.0, "to_s": 61.0, "marked": False}]


def test_other_feeds_are_ignored_and_unusual_records_are_listed(tmp_path):
    w = H0 + 1800
    recs = epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), w + 310)
    recs.append(env("s1", f"PM:btc-updown-5m-{w}", 1, w + 50, "loss", json.dumps({"n": 3})))
    other = epoch_records("s1", 999, 1, w - 50, (w - 49, w - 49), w + 310)          # a 15-minute feed, same w
    for r in other:
        r["f"] = f"PM:btc-updown-15m-{w}"
    recs += other
    write(tmp_path, "s1", recs)
    r = row(M.check_hour(str(tmp_path), H), w)
    assert r["usable"] is True and [m["kind"] for m in r["markers"]] == ["loss"]
    assert r["msgs"] == 5                                                           # 2 books + 3 updates, 5m only


def test_an_hour_without_data_reports_every_window_not_usable(tmp_path):
    res = M.check_hour(str(tmp_path), H)
    assert res["usable"] == 0 and len(res["not_usable"]) == 12
