"""Acceptance fixtures for segments.py (QMS #112 R1-R3): valid-to-invalid-to-snapshot, valid-to-valid snapshot
resets with and without depth change, epoch end and reconnect gap, missing context, quarantine, exposure closing to
the nominal window, view-edge ordinals that are not losses, an undeclared gap inside the view, a declared loss, a bad
message, and a tampered chunk.  Offline.

Run: python -m pytest -q test_segments.py
"""
import gzip
import hashlib
import json
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
PKG = HERE.parent / "package"
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(PKG))
import raw_replay as rr  # noqa: E402
import segments as sg  # noqa: E402

W = 1791983700                       # a window start (multiple of 900)
SLUG = f"btc-updown-15m-{W}"
FEED = "PM:" + SLUG
A, B = "111", "222"
BASE = W - 1000                      # monotonic zero: m = (t - BASE) s, so wall -> monotonic is exact
NS = 10 ** 9


class View:
    """Builds a synthetic raw v4 session directory: envelopes with global ordinals, chunked per stream."""

    def __init__(self, first_o: int = 1) -> None:
        self.o = first_o - 1
        self.envs: list[dict] = []

    def add(self, st: str, t: float, k: str, p, f: str = FEED, e: int = 1, skip: int = 0) -> int:
        self.o += 1 + skip
        self.envs.append({"v": "raw1", "b": "x", "s": "S", "st": st, "f": f, "e": e, "o": self.o, "t": t,
                          "m": int(round((t - BASE) * NS)), "k": k, "pt": "text" if isinstance(p, str) else "json",
                          "n": 0, "p": p if isinstance(p, str) else json.dumps(p)})
        return self.o

    def ctrl(self, t: float, rec: dict | None = None, skip: int = 0) -> int:
        return self.add("ctrl", t, "status", rec or {"event": "heartbeat"}, f="recorder", e=0, skip=skip)

    def pm(self, t: float, events, e: int = 1, skip: int = 0) -> int:
        return self.add("pm", t, "msg", json.dumps(events), e=e, skip=skip)

    def pm_kind(self, t: float, k: str, e: int = 1) -> int:
        return self.add("pm", t, k, "", e=e)

    def write(self, sd: Path) -> Path:
        sd.mkdir(parents=True)
        (sd / "session_manifest.json").write_text(json.dumps({"raw_session": "S"}))
        for st in sorted({x["st"] for x in self.envs}):
            rows = [x for x in self.envs if x["st"] == st]
            raw = "".join(json.dumps(x, separators=(",", ":")) + "\n" for x in rows).encode()
            gz = f"{st}_S_2026101413_001.jsonl.gz"
            (sd / gz).write_bytes(gzip.compress(raw))
            man = {"gz": gz, "gz_sha256": hashlib.sha256((sd / gz).read_bytes()).hexdigest(),
                   "raw_sha256": hashlib.sha256(raw).hexdigest(), "raw_lines": len(rows), "stream": st,
                   "first_ordinal": rows[0]["o"], "last_ordinal": rows[-1]["o"],
                   "first_recv_wall": min(x["t"] for x in rows), "last_recv_wall": max(x["t"] for x in rows),
                   "status": "complete", "part_kept": False}
            (sd / gz.replace(".jsonl.gz", ".manifest.json")).write_text(json.dumps(man))
        return sd


def book(asset, bids, asks):
    return {"event_type": "book", "asset_id": asset, "market": "0xc",
            "bids": [{"price": p, "size": s} for p, s in bids], "asks": [{"price": p, "size": s} for p, s in asks]}


def change(asset, side, price, size, best_bid, best_ask):
    return {"event_type": "price_change", "market": "0xc",
            "price_changes": [{"asset_id": asset, "side": side, "price": price, "size": size,
                               "best_bid": best_bid, "best_ask": best_ask}]}


BOOK = ([("0.48", "10"), ("0.47", "20")], [("0.52", "10"), ("0.53", "20")])


def registry(path: Path) -> str:
    path.write_text(json.dumps({"markets": {"0xc": {"window_ts": W, "slug": SLUG, "span_min": 15,
                                                   "assets": [{"token_id": A, "leg": "UP"},
                                                              {"token_id": B, "leg": "DN"}]}}}))
    return str(path)


def tail(v: View) -> View:
    """Other markets' pm traffic and a ctrl record after the window, so the view covers it as in production."""
    v.add("pm", W + 990, "msg", "PONG", f="PM:next")
    v.ctrl(W + 1000)
    return v


def main_view() -> View:
    v = View()
    v.ctrl(W - 200)
    v.add("pm", W - 199, "msg", "PONG", f="PM:prev")
    v.pm_kind(W - 120, "open")
    v.pm(W - 119, [book(A, *BOOK), book(B, *BOOK)])                   # subscription snapshots: provisional
    v.pm(W - 100, [book(A, *BOOK), book(B, *BOOK)])                   # trusted: both valid
    v.pm(W + 10, change(A, "BUY", "0.49", "5", "0.49", "0.52"))      # applied, venue agrees
    v.pm(W + 20, book(A, [("0.49", "5")] + BOOK[0], BOOK[1]))         # rebase, same depth
    v.pm(W + 30, book(A, [("0.49", "6")] + BOOK[0], BOOK[1]))         # rebase, one level changed
    v.pm(W + 40, change(A, "BUY", "0.50", "1", "0.49", "0.52"))      # venue disagrees -> invalid
    v.pm(W + 45, change(A, "BUY", "0.50", "0", "0.49", "0.52"))      # kept raw-only while invalid
    v.pm(W + 50, book(A, *BOOK))                                      # trusted snapshot: valid again
    v.pm_kind(W + 300, "reconnect")                                   # end of epoch 1
    v.add("pm", W + 300.5, "open", "", e=2)                           # 0.5 s without a connection
    v.pm(W + 301, [book(A, *BOOK), book(B, *BOOK)], e=2)              # provisional
    v.pm(W + 310, book(A, *BOOK), e=2)                                # A valid; B stays provisional
    v.pm_kind(W + 915, "close", e=2)
    return tail(v)


def run(tmp_path: Path, v: View, evidence: dict | None = None, name: str = "out", day: int | None = None) -> dict:
    sd = v.write(tmp_path / "view" / "session_S")
    ev = None
    if evidence is not None:
        ev = tmp_path / "g10.json"
        ev.write_text(json.dumps(evidence))
    return sg.run(str(PKG), str(sd), registry(tmp_path / "reg.json"), str(tmp_path / name), str(ev) if ev else None,
                  day)


def asset_row(res: dict, asset: str) -> dict:
    [w] = [w for w in res["windows"] if w["window_ts"] == W]
    return w["assets"][asset]


def segs(tmp_path: Path, name: str = "out") -> list[dict]:
    return [json.loads(x) for x in gzip.open(tmp_path / f"{name}.segments.jsonl.gz", "rt")]


def test_segments_and_exposure_close_to_the_nominal_window(tmp_path):
    res = run(tmp_path, main_view())
    assert res["losses_applied"] == []                                # ordinals 1.. are contiguous
    assert res["counts"]["invariant_violations"] == 0
    assert [w["inside_view"] for w in res["windows"] if w["window_ts"] == W] == [True]
    a, b = asset_row(res, A), asset_row(res, B)
    assert a["nominal_ns"] == 900 * NS
    assert a["admitted_ns"] == 880 * NS                               # [0,40) + [50,300) + [310,900)
    assert a["excluded_ns"] == int(19.5 * NS)                         # [40,50) + [300.5,310)
    assert a["unknown_ns"] == NS // 2                                 # the reconnect gap
    assert a["excluded_s_by_reason"] == {"before_first_valid": 9.5, "venue_best_disagrees": 10.0}
    assert b["admitted_ns"] == 300 * NS and b["excluded_ns"] == int(599.5 * NS) and b["unknown_ns"] == NS // 2
    for x in (a, b):
        assert x["admitted_ns"] + x["quarantined_ns"] + x["excluded_ns"] + x["unknown_ns"] == x["nominal_ns"]
    assert (a["rebases"], a["rebases_depth_changed"]) == (2, 1)


def test_segment_boundaries_reasons_and_provenance(tmp_path):
    run(tmp_path, main_view())
    sa = sorted((s for s in segs(tmp_path) if s["asset"] == A), key=lambda s: s["start"]["o"])
    got = [(s["epoch"], s["start"]["t"] - W, s["end"]["t"] - W, s["start_reason"], s["end_reason"],
            s.get("rebase_levels_differing")) for s in sa]
    assert got == [(1, -100, 20, "snapshot", "rebase", 0),
                   (1, 20, 30, "rebase", "rebase", 1),
                   (1, 30, 40, "rebase", "venue_best_disagrees", None),
                   (1, 50, 300, "snapshot", "epoch_end", None),
                   (2, 310, 915, "snapshot", "epoch_end", None)]
    s0 = sa[0]
    assert s0["session"] == "S" and s0["feed"] == FEED and s0["start"]["i"] == 0 and s0["end"]["i"] == 0
    assert s0["change_events"] == 1
    assert sa[3]["end"]["i"] == -1                                    # ended by the reconnect record itself
    sb = [s for s in segs(tmp_path) if s["asset"] == B]
    assert [(s["start"]["i"], s["end_reason"]) for s in sb] == [(1, "epoch_end")]


def test_quarantine_takes_the_whole_asset_epoch_out_of_admitted(tmp_path):
    ev = {"mismatches": [{"poll_id": 7, "stream": "pm", "asset": A}],
          "per_poll": {"7": {"pm": {"class": "mismatch", "feed": FEED, "epoch": 2}}}}
    res = run(tmp_path, main_view(), ev)
    a = asset_row(res, A)
    assert a["quarantined_ns"] == 590 * NS and a["admitted_ns"] == 290 * NS
    assert a["quarantined_epochs"] == [2]
    assert a["admitted_ns"] + a["quarantined_ns"] + a["excluded_ns"] + a["unknown_ns"] == a["nominal_ns"]
    assert asset_row(res, B)["quarantined_ns"] == 0                   # the other asset is not quarantined
    assert res["quarantine"] == [[FEED, 2, A]]


def test_missing_context_is_unknown_not_excluded(tmp_path):
    v = View()
    v.ctrl(W - 60)                                                    # the view starts after the prefetch point
    v.pm_kind(W - 50, "open")
    v.pm(W - 49, [book(A, *BOOK), book(B, *BOOK)])
    v.pm(W - 40, [book(A, *BOOK), book(B, *BOOK)])
    res = run(tmp_path, tail(v), day=W - W % 86400)                  # day mode: all 96 windows are expected
    assert len(res["windows"]) == 96
    [w] = [w for w in res["windows"] if w["window_ts"] == W]
    assert w["inside_view"] is False
    assert w["assets"][A]["unknown_ns"] == 900 * NS and w["assets"][A]["admitted_ns"] == 0
    assert res["totals"]["windows_missing_market"] == 95 and res["totals"]["admitted_s"] == 0.0


def test_view_edge_ordinals_are_not_losses_and_match_the_pinned_rule(tmp_path):
    v = main_view()
    for x in v.envs:                                                  # the view starts mid-session (ordinal 1001)
        x["o"] += 1000
    res = run(tmp_path, v)
    assert res["losses_applied"] == []
    pinned = rr.loss_intervals(tmp_path / "view" / "session_S", "pm")
    assert [x["why"] for x in pinned] == ["undeclared_ordinal_gap"]   # the pinned rule counts 1..1000 as a gap
    assert asset_row(res, A)["admitted_ns"] == 880 * NS


def test_an_undeclared_gap_inside_the_view_invalidates_every_book(tmp_path):
    v = main_view()
    v.envs = [x for x in v.envs if x["t"] < W + 60]
    v.o = v.envs[-1]["o"]
    v.pm(W + 100, change(A, "BUY", "0.49", "7", "0.49", "0.52"), skip=3)   # ordinals lost before this message
    v.pm(W + 200, [book(A, *BOOK), book(B, *BOOK)])                   # trusted again after the gap
    res = run(tmp_path, tail(v))
    gap = [x for x in res["losses_applied"] if x["why"] == "undeclared_ordinal_gap"]
    assert len(gap) == 1 and gap[0]["last_o"] - gap[0]["first_o"] == 2
    pinned = [x for x in rr.loss_intervals(tmp_path / "view" / "session_S", "pm")]
    assert pinned == res["losses_applied"]                            # the view starts at ordinal 1: identical
    ends = {s["asset"]: [] for s in segs(tmp_path)}
    for s in segs(tmp_path):
        ends[s["asset"]].append((s["end"]["t"] - W, s["end"]["i"], s["end_reason"]))
    why = "loss: undeclared_ordinal_gap from ordinal %d / t None" % gap[0]["first_o"]
    assert (100, -1, why) in ends[A] and (100, -1, why) in ends[B]
    assert asset_row(res, A)["excluded_s_by_reason"][why] == 100.0
    assert asset_row(res, B)["excluded_s_by_reason"][why] == 100.0


def test_a_declared_loss_explains_its_gap(tmp_path):
    v = main_view()
    v.envs = [x for x in v.envs if x["t"] < W + 60]
    v.o = v.envs[-1]["o"]
    first = v.o + 1
    v.pm(W + 100, change(A, "BUY", "0.49", "7", "0.49", "0.52"), skip=2)
    v.ctrl(W + 101, {"event": "overflow_invalid_interval", "stream": "pm", "first_o": first, "last_o": first + 1,
                     "count": 2, "first_t": W + 99, "last_t": W + 100})
    res = run(tmp_path, tail(v))
    assert [x["why"] for x in res["losses_applied"]] == ["overflow_invalid_interval"]
    assert rr.loss_intervals(tmp_path / "view" / "session_S", "pm") == res["losses_applied"]


def test_a_bad_message_invalidates_only_its_epoch(tmp_path):
    v = main_view()
    v.envs = [x for x in v.envs if x["t"] < W + 60]
    v.o = v.envs[-1]["o"]
    v.pm_kind(W + 70, "msg")                                          # an empty payload is control text: harmless
    v.add("pm", W + 80, "msg", "{not json")
    run(tmp_path, tail(v))
    last = {s["asset"]: s for s in segs(tmp_path)}
    assert last[A]["end_reason"].startswith("invalidated: unparseable_message at ordinal")
    assert last[B]["end_reason"].startswith("invalidated: unparseable_message at ordinal")
    assert last[A]["end"]["t"] == W + 80 and last[A]["end"]["i"] == -1


def test_a_tampered_chunk_stops_the_run(tmp_path):
    v = main_view()
    sd = v.write(tmp_path / "view" / "session_S")
    gz = sd / "pm_S_2026101413_001.jsonl.gz"
    data = bytearray(gz.read_bytes())
    data[-12] ^= 1
    gz.write_bytes(bytes(data))
    with pytest.raises(SystemExit, match="STOP"):
        sg.run(str(PKG), str(sd), registry(tmp_path / "reg.json"), str(tmp_path / "out"))
