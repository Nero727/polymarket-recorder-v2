"""Tests for m5_windows.py (the 5-minute window usability check) on synthetic raw chunks; QMS #194 R1 included."""
import base64
import gzip
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import m5_windows as M  # noqa: E402

H = "2026111610"
H0 = M.hour_ts(H)
UP, DN = "111", "222"
_O = [0]


def env(sess, feed, epoch, t, k, p, st="pm", pt=None):
    _O[0] += 1
    pt = pt or ("text" if k == "msg" else "json")
    return {"v": "raw1", "b": "b", "s": sess, "st": st, "f": feed, "e": epoch, "o": _O[0], "t": t, "m": 0, "k": k,
            "pt": pt, "n": len(p), "p": p}


def book(tok):
    return json.dumps({"market": "0xc", "asset_id": tok, "bids": [], "asks": [], "event_type": "book"})


def feed(w):
    return f"PM:btc-updown-5m-{w}"


def epoch_records(sess, w, epoch, t_open, t_books, t_close=None, tokens=(UP, DN), msgs=3, open_rec=True,
                  sent=True, book_tokens=None):
    f = feed(w)
    r = []
    if open_rec:
        r.append(env(sess, f, epoch, t_open, "open", json.dumps({"epoch": epoch})))
    if sent:
        r.append(env(sess, f, epoch, t_open + 0.01, "sent", json.dumps({"assets_ids": list(tokens), "type": "market"})))
    for tok, tb in zip(book_tokens or tokens, t_books):
        if tb is not None:
            r.append(env(sess, f, epoch, tb, "msg", book(tok)))
    for i in range(msgs):
        r.append(env(sess, f, epoch, t_open + 1 + i, "msg", json.dumps({"event_type": "price_change"})))
    if t_close is not None:
        r.append(env(sess, f, epoch, t_close, "close", json.dumps({"code": 1000})))
    return r


def loss(sess, t, first_t, last_t, first_o=None, last_o=None):
    p = {"event": "overflow_invalid_interval", "stream": "pm", "count": 3, "first_t": first_t, "last_t": last_t}
    if first_o is not None:
        p.update(first_o=first_o, last_o=last_o)
    return env(sess, "recorder", 0, t, "status", json.dumps(p), st="ctrl")


def write(ns, sess, records):
    by = {}
    for r in records:
        by.setdefault((r["st"], M.hour_str(int(r["t"]))), []).append(r)
    d = ns / f"session_{sess}"
    d.mkdir(parents=True, exist_ok=True)
    for (st, h), rs in by.items():
        part = len(list(d.glob(f"{st}_{sess}_{h}_*.jsonl.gz"))) + 1
        with gzip.open(d / f"{st}_{sess}_{h}_{part:03d}.jsonl.gz", "wt", encoding="utf-8") as fh:
            for r in sorted(rs, key=lambda x: x["t"]):
                fh.write(json.dumps(r, separators=(",", ":")) + "\n")


def row(tmp_path, w):
    return next(x for x in M.check_hour(str(tmp_path), H)["windows"] if x["window_ts"] == w)


def test_prefetched_window_across_the_hour_boundary_is_usable(tmp_path):
    w = H0                                                     # opened in the previous hour's file
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 118, (w - 117.9, w - 117.8), w + 310))
    r = row(tmp_path, w)
    assert r["usable"] is True and r["covered_from_s"] == -117.8 and r["covered_until_s"] == 310
    assert r["holes_in_required_interval"] == [] and r["valid_at_start_plus_5"] and r["valid_at_end_minus_5"]


def test_late_subscription_early_close_and_one_sided_book_are_not_usable(tmp_path):
    w1, w2, w3 = H0 + 300, H0 + 600, H0 + 900
    write(tmp_path, "s1", epoch_records("s1", w1, 1, w1 + 20, (w1 + 20.5, w1 + 20.6), w1 + 310)
          + epoch_records("s1", w2, 1, w2 - 100, (w2 - 99, w2 - 99), w2 + 290)
          + epoch_records("s1", w3, 1, w3 - 100, (w3 - 99, None), w3 + 310))
    res = M.check_hour(str(tmp_path), H)
    rows = {x["window_ts"]: x for x in res["windows"]}
    assert [rows[w]["usable"] for w in (w1, w2, w3)] == [False, False, False]
    assert rows[w1]["covered_from_s"] == 20.6 and rows[w2]["covered_until_s"] == 290
    assert rows[w3]["covered_from_s"] is None
    assert set(res["not_usable"]) >= {w1, w2, w3}


def test_a_marked_reconnect_inside_the_window_keeps_it_usable_and_lists_the_hole(tmp_path):
    w = H0 + 1200
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), w + 100)
          + epoch_records("s1", w, 2, w + 101, (w + 101.5, w + 101.4), w + 310))
    r = row(tmp_path, w)
    assert r["usable"] is True and r["epochs"] == 2
    assert r["holes_in_required_interval"] == [{"from_s": 100.0, "to_s": 101.5, "marked": True, "after": "close"}]


def test_a_session_that_ends_without_a_close_record_leaves_an_unmarked_hole(tmp_path):
    w = H0 + 1500
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), None, msgs=150))   # last at w+40
    write(tmp_path, "s2", epoch_records("s2", w, 1, w + 60, (w + 61, w + 61), w + 310))
    r = row(tmp_path, w)
    assert r["usable"] is False
    assert r["holes_in_required_interval"] == [{"from_s": 40, "to_s": 61, "marked": False, "after": "no_close"}]


def test_r1_an_unmarked_hole_crossing_the_start_edge_is_not_usable(tmp_path):      # QMS #194 R1 example 1
    w = H0 + 1800
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), None, msgs=112)    # last w+2
          + epoch_records("s1", w, 2, w + 9, (w + 10, w + 10), w + 310))
    r = row(tmp_path, w)
    assert r["usable"] is False and r["valid_at_start_plus_5"] is False


def test_r1_an_unmarked_hole_crossing_the_end_edge_is_not_usable(tmp_path):        # QMS #194 R1 example 2
    w = H0 + 2100
    write(tmp_path, "s1", epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), None, msgs=400)    # last w+290
          + epoch_records("s1", w, 2, w + 298, (w + 299, w + 299), w + 310))
    r = row(tmp_path, w)
    assert r["usable"] is False and r["valid_at_end_minus_5"] is False
    assert r["holes_in_required_interval"][0]["marked"] is False


def test_r1_policy_an_unclosed_final_epoch_counts_only_up_to_its_last_record(tmp_path):   # QMS #194 R1 example 3
    w1, w2 = H0 + 2400, H0 + 2700
    write(tmp_path, "s1", epoch_records("s1", w1, 1, w1 - 110, (w1 - 109, w1 - 109), None, msgs=409))  # last w+299
    write(tmp_path, "s2", epoch_records("s2", w2, 1, w2 - 110, (w2 - 109, w2 - 109), None, msgs=404))  # last w+294
    assert row(tmp_path, w1)["usable"] is True                  # its unmarked end (w+299) lies outside [w+5, w+295]
    assert row(tmp_path, w2)["usable"] is False                 # it ends inside


def test_r1_an_epoch_needs_its_open_record_and_a_two_token_subscription(tmp_path):
    w1, w2, w3, w4 = H0 + 600, H0 + 900, H0 + 1200, H0 + 1500
    write(tmp_path, "s1", epoch_records("s1", w1, 1, w1 - 110, (w1 - 109, w1 - 109), w1 + 310, open_rec=False)
          + epoch_records("s1", w2, 1, w2 - 110, (w2 - 109, w2 - 109), w2 + 310, sent=False)
          + epoch_records("s1", w3, 1, w3 - 110, (w3 - 109,), w3 + 310, tokens=(UP,))
          + epoch_records("s1", w4, 1, w4 - 110, (w4 - 109, w4 - 109), w4 + 310, book_tokens=(UP, "333")))
    rows = {x["window_ts"]: x for x in M.check_hour(str(tmp_path), H)["windows"]}
    assert [rows[w]["usable"] for w in (w1, w2, w3, w4)] == [False] * 4
    assert rows[w1]["epochs_rejected"][0]["reason"] == "no open record"
    assert rows[w2]["epochs_rejected"][0]["reason"].startswith("no subscription record")
    assert rows[w3]["epochs_rejected"][0]["reason"].startswith("no subscription record")
    assert rows[w4]["epochs_rejected"] == [] and rows[w4]["covered_from_s"] is None   # a book of an unsubscribed id


def test_r1_a_recorded_loss_invalidates_until_a_snapshot_after_its_interval(tmp_path):
    w1, w2 = H0 + 600, H0 + 900
    recs = epoch_records("s1", w1, 1, w1 - 110, (w1 - 109, w1 - 109), w1 + 310)
    recs += [env("s1", feed(w1), 1, t, "msg", book(tok)) for t in (w1 + 100.5, w1 + 102) for tok in (UP, DN)]
    recs.append(loss("s1", w1 + 103, w1 + 100, w1 + 101))
    recs += epoch_records("s1", w2, 1, w2 - 110, (w2 - 109, w2 - 109), w2 + 310)
    recs.append(loss("s1", w2 + 104, w2 + 100, w2 + 101))       # no snapshot after it
    write(tmp_path, "s1", recs)
    r1, r2 = row(tmp_path, w1), row(tmp_path, w2)
    assert r1["usable"] is True                                 # the snapshot at +100.5 lies inside the interval
    assert r1["holes_in_required_interval"] == [{"from_s": 100.0, "to_s": 102.0, "marked": True, "after": "loss"}]
    assert r2["usable"] is False and r2["valid_at_end_minus_5"] is False


def test_r1_an_ordinal_bound_loss_blocks_snapshots_up_to_its_last_ordinal_and_other_sessions_are_unaffected(tmp_path):
    w = H0 + 1200
    recs = epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), w + 310)
    recs += [env("s1", feed(w), 1, w + 102, "msg", book(tok)) for tok in (UP, DN)]
    recs.append(loss("s1", w + 103, w + 100, w + 101, first_o=1, last_o=10 ** 9))
    write(tmp_path, "s1", recs)
    w2 = H0 + 1500
    write(tmp_path, "s2", epoch_records("s2", w2, 1, w2 - 110, (w2 - 109, w2 - 109), w2 + 310))
    assert row(tmp_path, w)["usable"] is False
    assert row(tmp_path, w2)["usable"] is True


def test_r1_unparseable_and_undecodable_messages_invalidate_the_epoch_until_the_next_snapshot(tmp_path):
    w1, w2 = H0 + 600, H0 + 900
    recs = epoch_records("s1", w1, 1, w1 - 110, (w1 - 109, w1 - 109), w1 + 310)
    recs.append(env("s1", feed(w1), 1, w1 + 50, "msg", '{"event_type": "price_change", '))
    recs += [env("s1", feed(w1), 1, w1 + 50.5, "msg", book(tok)) for tok in (UP, DN)]
    recs += epoch_records("s1", w2, 1, w2 - 110, (w2 - 109, w2 - 109), w2 + 310)
    recs.append(env("s1", feed(w2), 1, w2 + 60, "msg", base64.b64encode(b"\xff\xfe").decode(), pt="b64"))
    write(tmp_path, "s1", recs)
    r1, r2 = row(tmp_path, w1), row(tmp_path, w2)
    assert r1["usable"] is True
    assert r1["holes_in_required_interval"] == [{"from_s": 50.0, "to_s": 50.5, "marked": True,
                                                 "after": "unparseable_message"}]
    assert r2["usable"] is False                                # no snapshot after the undecodable message


def test_r1r1_an_invalidation_exactly_at_w_plus_295_makes_the_window_not_usable(tmp_path):     # QMS #194r1
    ws = [H0 + 300 * k for k in (2, 3, 4, 5, 6)]
    recs = []
    for w in ws:
        recs += epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), w + 310)
    w_loss, w_loss_cured, w_bad, w_bad_cured, w_inside = ws
    recs.append(loss("s1", w_loss + 300, w_loss + 295, w_loss + 295.2))                       # no snapshot after
    recs.append(loss("s1", w_loss_cured + 300, w_loss_cured + 295, w_loss_cured + 295.2))
    recs += [env("s1", feed(w_loss_cured), 1, w_loss_cured + 296, "msg", book(t)) for t in (UP, DN)]
    recs.append(env("s1", feed(w_bad), 1, w_bad + 295, "msg", "{not json"))
    recs.append(env("s1", feed(w_bad_cured), 1, w_bad_cured + 295, "msg", "{not json"))
    recs += [env("s1", feed(w_bad_cured), 1, w_bad_cured + 296, "msg", book(t)) for t in (UP, DN)]
    recs.append(loss("s1", w_inside + 300, w_inside + 200, w_inside + 200.2))
    recs += [env("s1", feed(w_inside), 1, w_inside + 201, "msg", book(t)) for t in (UP, DN)]
    write(tmp_path, "s1", recs)
    rows = {x["window_ts"]: x for x in M.check_hour(str(tmp_path), H)["windows"]}
    for w in (w_loss, w_loss_cured, w_bad, w_bad_cured):          # invalid at the instant W+295, cured or not
        assert rows[w]["usable"] is False and rows[w]["valid_at_end_minus_5"] is False, w
    assert rows[w_inside]["usable"] is True                      # a marked hole inside the interval
    assert rows[w_inside]["holes_in_required_interval"] == [{"from_s": 200, "to_s": 201, "marked": True,
                                                             "after": "loss"}]


def test_other_feeds_are_ignored_and_unusual_records_are_listed(tmp_path):
    w = H0 + 1800
    recs = epoch_records("s1", w, 1, w - 110, (w - 109, w - 109), w + 310)
    recs.append(env("s1", feed(w), 1, w + 50, "loss", json.dumps({"n": 3})))
    other = epoch_records("s1", 999, 1, w - 50, (w - 49, w - 49), w + 310)          # a 15-minute feed, same w
    for r in other:
        r["f"] = f"PM:btc-updown-15m-{w}"
    write(tmp_path, "s1", recs + other)
    r = row(tmp_path, w)
    assert r["usable"] is True and [m["kind"] for m in r["markers"]] == ["loss"]
    assert r["msgs"] == 5                                                           # 2 books + 3 updates, 5m only


def test_an_hour_without_data_reports_every_window_not_usable(tmp_path):
    res = M.check_hour(str(tmp_path), H)
    assert res["usable"] == 0 and len(res["not_usable"]) == 12
