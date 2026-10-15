"""Acceptance fixtures for segments.py (QMS #112 R1-R3; QMS #113 B1-B7 and (b), (c), (e)).  Offline.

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

W = 1791983700                       # a window start (multiple of 900), 2026-10-14 13:15 UTC
SLUG = f"btc-updown-15m-{W}"
FEED = "PM:" + SLUG
CID = "0xc"
A, B = "111", "222"
BASE = W - 1000                      # monotonic zero: m = (t - BASE) s, so wall -> monotonic is exact
NS = 10 ** 9
CONTEXT = ("spot", "ref", "meta", "outcome", "book")
REGISTRY = {"markets": {CID: {"condition_id": CID, "window_ts": W, "slug": SLUG, "span_min": 15,
                              "assets": [{"token_id": A, "leg": "UP"}, {"token_id": B, "leg": "DN"}]}}}


def mono(t: float) -> int:
    return int(round((t - BASE) * NS))


class View:
    """A synthetic raw v4 session directory: envelopes with global ordinals, one chunk per stream (hour 13)."""

    def __init__(self, first_o: int = 1) -> None:
        self.o = first_o - 1
        self.envs: list[dict] = []

    def add(self, st: str, t: float, k: str, p, f: str = FEED, e: int = 1, skip: int = 0) -> dict:
        self.o += 1 + skip
        env = {"v": "raw1", "b": "x", "s": "S", "st": st, "f": f, "e": e, "o": self.o, "t": t, "m": mono(t), "k": k,
               "pt": "text" if isinstance(p, str) else "json", "n": 0, "p": p if isinstance(p, str) else json.dumps(p)}
        self.envs.append(env)
        return env

    def ctrl(self, t: float, rec: dict | None = None, skip: int = 0) -> dict:
        return self.add("ctrl", t, "status", rec or {"event": "heartbeat"}, f="recorder", e=0, skip=skip)

    def pm(self, t: float, events, e: int = 1, skip: int = 0) -> dict:
        return self.add("pm", t, "msg", json.dumps(events), e=e, skip=skip)

    def pm_kind(self, t: float, k: str, e: int = 1) -> dict:
        return self.add("pm", t, k, "", e=e)

    def book(self, t: float, k: str, p: dict) -> dict:
        return self.add("book", t, k, p, f="BOOK", e=0)

    def other(self, st: str, t: float) -> dict:
        if st == "book":                                              # another market's poll series around the window
            ev = "series_start" if t < W else "series_end"
            return self.book(t, "poll", {"event": ev, "cid": "0xprev", "asset": "9", "period_s": 15.0,
                                         "t0_m": mono(t), "end_m": mono(t), "window_ts": W - 900, "end_ts": W})
        return self.add(st, t, "msg", "x", f=st.upper(), e=0)

    def write(self, sd: Path, drop: tuple = ()) -> Path:
        sd.mkdir(parents=True)
        (sd / "session_manifest.json").write_text(json.dumps({"raw_session": "S", "build": "x",
                                                              "pm_backup_pilot": False}))
        for st in sorted({x["st"] for x in self.envs} - set(drop)):
            rows = [x for x in self.envs if x["st"] == st]
            raw = "".join(json.dumps(x, separators=(",", ":")) + "\n" for x in rows).encode()
            gz = f"{st}_S_2026101413_001.jsonl.gz"
            (sd / gz).write_bytes(gzip.compress(raw))
            man = {"gz": gz, "gz_sha256": hashlib.sha256((sd / gz).read_bytes()).hexdigest(),
                   "raw_sha256": hashlib.sha256(raw).hexdigest(), "raw_lines": len(rows), "stream": st,
                   "first_ordinal": rows[0]["o"], "last_ordinal": rows[-1]["o"],
                   "first_recv_wall": min(x["t"] for x in rows), "last_recv_wall": max(x["t"] for x in rows),
                   "status": "complete", "part_kept": False, "hour": "2026101413", "part": 1, "session": "S",
                   "build": "x", "envelope": "raw1"}
            (sd / gz.replace(".jsonl.gz", ".manifest.json")).write_text(json.dumps(man))
        return sd


def book(asset, bids, asks):
    return {"event_type": "book", "asset_id": asset, "market": CID,
            "bids": [{"price": p, "size": s} for p, s in bids], "asks": [{"price": p, "size": s} for p, s in asks]}


def change(asset, side, price, size, best_bid, best_ask):
    return {"event_type": "price_change", "market": CID,
            "price_changes": [{"asset_id": asset, "side": side, "price": price, "size": size,
                               "best_bid": best_bid, "best_ask": best_ask}]}


BOOK = ([("0.48", "10"), ("0.47", "20")], [("0.52", "10"), ("0.53", "20")])


def begin() -> View:
    """Context before the window: every stream has a record before the prefetch point."""
    v = View()
    v.ctrl(W - 200)
    for st in CONTEXT:
        v.other(st, W - 199)
    v.add("pm", W - 199, "msg", "PONG", f="PM:prev")
    return v


def opening(v: View) -> View:
    v.pm_kind(W - 120, "open")
    v.pm(W - 119, [book(A, *BOOK), book(B, *BOOK)])                   # subscription snapshots: provisional
    v.pm(W - 100, [book(A, *BOOK), book(B, *BOOK)])                   # trusted: both valid
    return v


def main_content(v: View) -> View:
    opening(v)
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
    return v


def add_ledger(v: View, reconnects=(), window_end: bool = True, zero_attempt: bool = False, ghost_owner: bool = False,
               expired: bool = False) -> None:
    """A closed poll ledger for both assets: series, registration, two periodic slots, reconnects, window end.
    Variants for A: a completed registration poll with no attempt; periodic slot 1 owned by a poll that does not
    exist; an extra registration poll that expired (a legal zero-attempt outcome)."""
    pid = iter(range(100, 1000))
    for a in (A, B):
        t0 = W - 119
        v.book(t0, "poll", {"event": "series_start", "cid": CID, "asset": a, "slug": SLUG, "window_ts": W,
                            "end_ts": W + 900.0, "period_s": 600.0, "t0_m": mono(t0)})
        polls = [("registration", None, W - 118, {}), ("periodic", 0, t0, {}), ("periodic", 1, t0 + 600, {})]
        polls += [("reconnect", None, W + 301, {"feed": f, "epoch": e}) for f, e in reconnects]
        if window_end:
            polls.append(("window_end", None, W + 901, {}))
        if expired and a == A:
            polls.append(("registration", None, W - 117, {"_state": "expired"}))
        for reason, slot, t, extra in polls:
            if ghost_owner and a == A and slot == 1:
                v.book(t, "poll", {"event": "coalesced", "poll_id": 998, "cid": CID, "asset": a, "reason": reason,
                                   "slot": 1, "due_m": mono(t), "into": 999})
                continue
            p = next(pid)
            base = {"poll_id": p, "cid": CID, "asset": a}
            extra = dict(extra)
            state = extra.pop("_state", "completed")
            v.book(t, "poll", {**base, "event": "created", "reason": reason, "slot": slot, "due_m": mono(t), **extra})
            if state == "expired" or (zero_attempt and a == A and reason == "registration"):
                v.book(t + 0.2, "poll", {**base, "event": "terminal", "attempts": 0, "state": state})
                continue
            v.book(t + 0.1, "http", {**base, "attempt": 1, "status": 200, "complete": True})
            v.book(t + 0.2, "poll", {**base, "event": "terminal", "attempts": 1, "state": "completed"})
        if window_end:
            v.book(W + 925, "poll", {"event": "series_end", "cid": CID, "asset": a, "end_m": mono(W + 921),
                                     "reason": "unregistered"})


def finish(v: View, reconnects=(), ledger: bool = True, window_end: bool = True, **variant) -> View:
    """The window's poll ledger, then context after the window for every stream."""
    if ledger:
        add_ledger(v, reconnects, window_end, **variant)
    v.add("pm", W + 990, "msg", "PONG", f="PM:next")
    for st in CONTEXT:
        v.other(st, W + 995)
    v.ctrl(W + 1000)
    return v


def main_view() -> View:
    return finish(main_content(begin()), reconnects=[(FEED, 2)])


def g10_doc(sd: Path, full=True, frac=1.0, mismatches=(), per_poll=None, tamper=False, result=True,
            session=None, build=None, no_session=False) -> dict:
    sm = json.loads((sd / "session_manifest.json").read_text())
    b = sg.g10_binding(sd, sm, PKG)
    if tamper:
        b["files"][0]["gz_sha256"] = "0" * 64
    if session is not None:
        b["session"] = session
    if build is not None:
        b["build"] = build
    if no_session:
        b.pop("session")
    ev = {"result": result, "floors": {"identity_valid": 0.95, "comparable_primary": 0.9},
          "windows": {CID: {"full": full, "assets": {a: {"slots": 60, "valid_fraction": frac,
                                                         "comparable_fraction": frac} for a in (A, B)}}},
          "mismatches": list(mismatches), "per_poll": per_poll or {}, "identity_failures": []}
    return {"binding": b, "evidence": ev}


def run(tmp_path: Path, v: View, g10: str | None = "bound", registry: dict | None = None, day: int | None = None,
        drop: tuple = (), name: str = "out", extra_g10: tuple = (), **g10kw) -> dict:
    sd = v.write(tmp_path / "view" / "session_S", drop=drop)
    paths = []
    if g10 == "bound":
        p = tmp_path / "g10.json"
        p.write_text(json.dumps(g10_doc(sd, **g10kw)))
        paths = [str(p)]
    for i, kw in enumerate(extra_g10):                                # further evidence files
        p = tmp_path / f"g10_extra{i}.json"
        p.write_text(json.dumps(g10_doc(sd, **kw)))
        paths.append(str(p))
    reg = tmp_path / "reg.json"
    reg.write_text(json.dumps(REGISTRY if registry is None else registry))
    return sg.run(str(PKG), str(sd), str(reg), str(tmp_path / name), paths, day)


def window(res: dict) -> dict:
    [w] = [w for w in res["windows"] if w["window_ts"] == W]
    return w


def leg(res: dict, asset: str) -> dict:
    [x] = [x for x in window(res)["legs"] if x["asset"] == asset]
    return x


def segs(tmp_path: Path, name: str = "out") -> list[dict]:
    return [json.loads(x) for x in gzip.open(tmp_path / f"{name}.segments.jsonl.gz", "rt")]


def closes(x: dict) -> bool:
    return x["valid_ns"] + x["quarantined_ns"] + x["excluded_ns"] + x["unknown_ns"] == x["mapped_elapsed_ns"]


# ---------------------------------------------------------------- R2 / R3 core
def test_qualified_window_exposure_closes(tmp_path):
    res = run(tmp_path, main_view())
    assert res["status"] == "OK" and res["losses_applied"] == [] and res["counts"]["invariant_violations"] == 0
    assert res["inventory"]["complete"] and window(res)["qualified"], window(res)["unqualified_reasons"]
    a, b = leg(res, A), leg(res, B)
    assert a["nominal_ns"] == 900 * NS and a["mapped_elapsed_ns"] == 900 * NS
    assert a["admitted_ns"] == a["valid_ns"] == 880 * NS                # [0,40) + [50,300) + [310,900)
    assert a["excluded_s_by_reason"] == {"before_first_valid": 9.5, "venue_best_disagrees": 10.0}
    assert a["unknown_s_by_reason"] == {"no_connection": 0.5}         # the reconnect gap
    assert b["admitted_ns"] == 300 * NS and b["excluded_ns"] == int(599.5 * NS) and b["unknown_ns"] == NS // 2
    assert closes(a) and closes(b)
    assert (a["rebases"], a["rebases_depth_changed"]) == (2, 1)


def test_segment_boundaries_reasons_provenance_and_stretches(tmp_path):
    run(tmp_path, main_view())
    sa = sorted((s for s in segs(tmp_path) if s["asset"] == A), key=lambda s: s["start"]["o"])
    got = [(s["epoch"], s["start"]["t"] - W, s["end"]["t"] - W, s["start_reason"], s["end_reason"],
            s.get("rebase_levels_differing"), s["stretch"].rsplit("|", 1)[1]) for s in sa]
    assert got == [(1, -100, 20, "snapshot", "rebase", 0, "0"),        # joined across the depth-confirming rebase
                   (1, 20, 30, "rebase", "rebase", 1, "0"),
                   (1, 30, 40, "rebase", "venue_best_disagrees", None, "1"),
                   (1, 50, 300, "snapshot", "epoch_end", None, "2"),
                   (2, 310, 915, "snapshot", "epoch_end", None, "0")]
    assert sa[0]["session"] == "S" and sa[0]["feed"] == FEED and (sa[0]["start"]["i"], sa[0]["end"]["i"]) == (0, 0)
    assert sa[0]["change_events"] == 1 and sa[3]["end"]["i"] == -1    # ended by the reconnect record itself
    sb = [s for s in segs(tmp_path) if s["asset"] == B]
    assert [(s["start"]["i"], s["end_reason"]) for s in sb] == [(1, "epoch_end")]


def test_quarantine_takes_the_whole_asset_epoch_out_of_admitted(tmp_path):
    ev = dict(mismatches=[{"poll_id": 7, "stream": "pm", "asset": A}],
              per_poll={"7": {"pm": {"class": "mismatch", "feed": FEED, "epoch": 2}}})
    res = run(tmp_path, main_view(), **ev)
    a = leg(res, A)
    assert window(res)["qualified"] and a["quarantined_ns"] == 590 * NS and a["admitted_ns"] == 290 * NS
    assert a["quarantined_epochs"] == [2] and closes(a) and leg(res, B)["quarantined_ns"] == 0
    assert res["quarantine"] == [[FEED, 2, A]]


# ---------------------------------------------------------------- B1 markets and identities
def test_missing_markets_keep_both_legs_as_unknown(tmp_path):
    res = run(tmp_path, main_view(), registry={"markets": {}}, day=W - W % 86400)
    t = res["totals"]
    assert (t["windows"], t["legs"], t["nominal_s"], t["unknown_s"], t["admitted_s"]) == (96, 192, 172800.0,
                                                                                           172800.0, 0.0)
    assert window(res)["market_status"] == "missing_market" and not window(res)["qualified"]


@pytest.mark.parametrize("markets, status", [
    ({CID: REGISTRY["markets"][CID], "0xd": {**REGISTRY["markets"][CID], "condition_id": "0xd"}},
     "registry_conflict: 2 markets"),
    ({CID: {**REGISTRY["markets"][CID], "assets": [{"token_id": A, "leg": "UP"}]}}, "invalid_asset_pair"),
    ({CID: {**REGISTRY["markets"][CID], "assets": [{"token_id": A, "leg": "UP"}, {"token_id": A, "leg": "DN"}]}},
     "invalid_asset_pair"),
])
def test_conflicting_or_malformed_markets_are_unknown(tmp_path, markets, status):
    res = run(tmp_path, main_view(), registry={"markets": markets})
    w = window(res)
    assert w["market_status"] == status and not w["qualified"]
    assert [x["asset"] for x in w["legs"]] == [None, None]
    assert all(x["unknown_ns"] == 900 * NS and x["admitted_ns"] == 0 for x in w["legs"])


# ---------------------------------------------------------------- B2 loss onset
@pytest.mark.parametrize("declared", [True, False])
def test_a_loss_is_not_admitted_between_its_onset_bound_and_its_detection(tmp_path, declared):
    v = opening(begin())
    v.pm(W + 50, book(A, *BOOK))
    v.pm(W + 90, change(A, "BUY", "0.49", "5", "0.49", "0.52"))      # the connection's last message before the loss
    first = v.o + 1
    v.pm(W + 100, change(A, "BUY", "0.49", "7", "0.49", "0.52"), skip=2)   # two ordinals lost; detected here
    if declared:
        v.ctrl(W + 101, {"event": "overflow_invalid_interval", "stream": "pm", "first_o": first, "last_o": first + 1,
                         "count": 2, "first_t": W + 99, "last_t": W + 100})
    v.pm(W + 200, [book(A, *BOOK), book(B, *BOOK)])                   # trusted again after the loss
    res = run(tmp_path, finish(v))
    why = (f"loss: overflow_invalid_interval from ordinal {first} / t {W + 99}" if declared
           else f"loss: undeclared_ordinal_gap from ordinal {first} / t None")
    for x in (leg(res, A), leg(res, B)):
        assert x["unknown_s_by_reason"] == {"loss_onset_uncertain": 10.0}     # [90, 100): never admitted
        assert x["excluded_s_by_reason"][why] == 100.0                        # [100, 200)
        assert x["admitted_ns"] == (90 + 700) * NS and closes(x)
    s = [s for s in segs(tmp_path) if s["end_reason"] == why]
    assert {(x["end"]["t"] - W, x["end"]["i"], x["loss_onset_lower"]["t"] - W) for x in s} == {(100, -1, 90)}


# ---------------------------------------------------------------- B3 overlapping epochs
def test_a_new_open_ends_an_epoch_without_a_close_record(tmp_path):
    v = opening(begin())
    v.add("pm", W + 100, "open", "", e=2)                             # epoch 1 never closed
    v.pm(W + 101, [book(A, *BOOK), book(B, *BOOK)], e=2)              # provisional
    v.pm(W + 200, [book(A, *BOOK), book(B, *BOOK)], e=2)              # valid from here
    res = run(tmp_path, finish(v, reconnects=[(FEED, 2)]))
    a = leg(res, A)
    assert window(res)["qualified"], window(res)["unqualified_reasons"]
    assert a["admitted_ns"] == 800 * NS and a["excluded_s_by_reason"] == {"before_first_valid": 100.0}
    assert res["superseded_epochs"] == [{"feed": FEED, "epoch": 1, "by_epoch": 2, "o": res["superseded_epochs"][0]["o"],
                                         "t": W + 100}]
    assert {s["end_reason"] for s in segs(tmp_path) if s["epoch"] == 1} == {"superseded_by_epoch_2"}


def test_messages_after_an_epochs_end_disqualify_the_window(tmp_path):
    v = opening(begin())
    v.add("pm", W + 100, "open", "", e=2)
    v.pm(W + 101, [book(A, *BOOK), book(B, *BOOK)], e=2)
    v.pm(W + 200, [book(A, *BOOK), book(B, *BOOK)], e=2)
    v.pm(W + 300, change(A, "BUY", "0.49", "5", "0.49", "0.52"), e=1)   # the old connection still talks
    res = run(tmp_path, finish(v, reconnects=[(FEED, 2)]))
    assert any("after an epoch's end" in r for r in window(res)["unqualified_reasons"])
    assert leg(res, A)["admitted_ns"] == 0 and leg(res, A)["valid_unqualified_ns"] == 800 * NS


# ---------------------------------------------------------------- B4 inventory and per-window ledger
def test_a_missing_stream_disqualifies_the_view(tmp_path):
    res = run(tmp_path, main_view(), drop=("spot",))
    assert res["inventory"]["missing_streams"] == ["spot"] and not res["inventory"]["complete"]
    assert "inventory incomplete" in window(res)["unqualified_reasons"]
    assert leg(res, A)["admitted_ns"] == 0                            # the ordinal range ignores it; the inventory does not


def test_an_orphan_chunk_disqualifies_its_hour(tmp_path):
    v = main_view()
    sd = v.write(tmp_path / "view" / "session_S")
    (sd / "spot_S_2026101413_002.jsonl.gz").write_bytes(gzip.compress(b""))
    reg = tmp_path / "reg.json"
    reg.write_text(json.dumps(REGISTRY))
    res = sg.run(str(PKG), str(sd), str(reg), str(tmp_path / "out"), [], None)
    assert res["inventory"]["orphans"] == ["spot_S_2026101413_002.jsonl.gz"]
    assert "missing or unresolved chunks in hours 2026101413" in window(res)["unqualified_reasons"]


def test_an_envelope_of_another_session_stops_the_run(tmp_path):
    v = main_view()
    v.envs[5]["s"] = "T"
    with pytest.raises(SystemExit, match="not an envelope of this session"):
        run(tmp_path, v, g10=None)


def test_a_duplicate_global_ordinal_stops_the_run(tmp_path):
    v = main_view()
    pm_last = [x for x in v.envs if x["st"] == "pm"][-1]
    spot_last = [x for x in v.envs if x["st"] == "spot"][-1]
    spot_last["o"] = pm_last["o"]                                     # still increasing within spot
    with pytest.raises(SystemExit, match="appears more than once"):
        run(tmp_path, v, g10=None)


def test_an_open_poll_ledger_disqualifies_the_window(tmp_path):
    res = run(tmp_path, finish(main_content(begin()), reconnects=[(FEED, 2)], window_end=False))
    reasons = window(res)["unqualified_reasons"]
    assert any("no recorded scheduling end" in r for r in reasons) and any("no window_end trigger" in r for r in reasons)
    assert leg(res, A)["admitted_ns"] == 0 and leg(res, A)["valid_unqualified_ns"] == 880 * NS


@pytest.mark.parametrize("variant, text", [
    ({"zero_attempt": True}, "completed with no attempt"),
    ({"ghost_owner": True}, "owned by no closed poll"),
    ({"ghost_owner": True}, "points into 999"),
])
def test_a_malformed_poll_ledger_disqualifies_the_window(tmp_path, variant, text):
    res = run(tmp_path, finish(main_content(begin()), reconnects=[(FEED, 2)], **variant))
    assert any(text in r for r in window(res)["unqualified_reasons"]), window(res)["unqualified_reasons"]
    assert leg(res, A)["admitted_ns"] == 0


def test_a_legal_zero_attempt_outcome_is_counted_not_an_error(tmp_path):
    res = run(tmp_path, finish(main_content(begin()), reconnects=[(FEED, 2)], expired=True))
    assert window(res)["qualified"], window(res)["unqualified_reasons"]
    assert window(res)["poll_ledger"]["UP"]["terminal_states"] == {"completed": 5, "expired": 1}   # +reg, 2 slots, rc, end


@pytest.mark.parametrize("kind, rec", [
    ("poll", {"event": "mystery"}),
    ("http", {"poll_id": 999, "attempt": 1, "status": 200, "complete": True}),      # a known kind without identity
])
def test_an_unattributable_book_record_disqualifies_every_window(tmp_path, kind, rec):
    v = main_content(begin())
    v.book(W + 500, kind, rec)
    res = run(tmp_path, finish(v, reconnects=[(FEED, 2)]))
    assert any("cannot be attributed" in r for r in window(res)["unqualified_reasons"])


def test_a_poll_id_named_by_two_identities_implicates_both(tmp_path):
    v = finish(main_content(begin()), reconnects=[(FEED, 2)])
    first = next(x for x in v.envs if x["st"] == "book" and '"event": "created"' in x["p"] and f'"asset": "{A}"' in x["p"])
    pid = json.loads(first["p"])["poll_id"]
    v.book(W + 500, "poll", {"event": "created", "poll_id": pid, "cid": "OTHER", "asset": "999",
                             "reason": "registration", "slot": None, "due_m": mono(W + 500)})
    res = run(tmp_path, v)
    reasons = window(res)["unqualified_reasons"]
    assert any(f"poll id {pid} is named by 2" in r and f"..{A[-6:]}" in r for r in reasons), reasons
    assert leg(res, A)["admitted_ns"] == 0


def test_a_missing_reconnect_trigger_disqualifies_the_window(tmp_path):
    res = run(tmp_path, finish(main_content(begin()), reconnects=()))
    assert any("no reconnect trigger" in r for r in window(res)["unqualified_reasons"])


# ---------------------------------------------------------------- B5 G10 binding and scope
def test_absent_g10_is_not_zero_mismatches(tmp_path):
    res = run(tmp_path, main_view(), g10=None)
    assert window(res)["unqualified_reasons"] == ["no G10 evidence"]
    assert leg(res, A)["admitted_ns"] == 0 and leg(res, A)["valid_unqualified_ns"] == 880 * NS


MISMATCH = dict(mismatches=[{"poll_id": 7, "stream": "pm", "cid": CID, "asset": A}],
                per_poll={"7": {"pm": {"class": "mismatch", "feed": FEED, "epoch": 2}}})


def test_foreign_session_evidence_changes_nothing(tmp_path):
    res = run(tmp_path, main_view(), extra_g10=[dict(session="OTHER", **MISMATCH)])
    assert res["quarantine"] == [] and window(res)["qualified"]
    assert leg(res, A)["admitted_ns"] == 880 * NS and leg(res, A)["quarantined_ns"] == 0
    assert [g["bound"] for g in res["inputs"]["g10"]] == [True, False]


def test_evidence_of_unresolved_provenance_disqualifies_without_quarantining(tmp_path):
    res = run(tmp_path, main_view(), extra_g10=[dict(tamper=True, **MISMATCH)])
    assert res["quarantine"] == [] and leg(res, A)["quarantined_ns"] == 0
    assert any("unresolved provenance" in r for r in window(res)["unqualified_reasons"])
    assert leg(res, A)["admitted_ns"] == 0 and leg(res, A)["valid_unqualified_ns"] == 880 * NS


@pytest.mark.parametrize("kw", [dict(build="y"), dict(no_session=True)])
def test_same_session_other_build_or_no_session_is_unresolved_not_foreign(tmp_path, kw):
    res = run(tmp_path, main_view(), extra_g10=[dict(**kw, **MISMATCH)])
    assert res["quarantine"] == [] and leg(res, A)["quarantined_ns"] == 0
    assert any("unresolved provenance" in r for r in window(res)["unqualified_reasons"])


def test_another_session_with_another_build_is_still_foreign(tmp_path):
    res = run(tmp_path, main_view(), extra_g10=[dict(session="OTHER", build="y", **MISMATCH)])
    assert res["quarantine"] == [] and window(res)["qualified"]


def test_only_unbound_evidence_is_not_qualification(tmp_path):
    res = run(tmp_path, main_view(), tamper=True)
    assert any("unresolved provenance" in r for r in window(res)["unqualified_reasons"])


def test_g10_window_scope_survives_unrelated_boundary_problems(tmp_path):
    res = run(tmp_path, main_view(), result=False)                    # e.g. edge windows without a poll_summary
    assert window(res)["qualified"]


def test_g10_coverage_below_the_floors_disqualifies(tmp_path):
    res = run(tmp_path, main_view(), frac=0.5)
    assert any("below the floors" in r for r in window(res)["unqualified_reasons"])


# ---------------------------------------------------------------- B6 clock
def test_a_clock_step_disqualifies_and_nominal_is_kept_apart_from_elapsed(tmp_path):
    v = main_content(begin())
    for t in (W + 600, W + 601):
        env = v.add("pm", t, "msg", "PONG", f="PM:other")
        env["m"] -= 2 * NS                                            # wall time jumps 2 s ahead of monotonic
    res = run(tmp_path, finish(v, reconnects=[(FEED, 2)]))
    assert res["clock"]["step_count"] >= 1
    assert "clock step or reversal" in window(res)["unqualified_reasons"]
    a = leg(res, A)
    assert a["nominal_ns"] == 900 * NS and a["mapped_elapsed_ns"] is not None and closes(a)


# ---------------------------------------------------------------- B7 failures
def test_an_invariant_violation_fails_the_run(tmp_path, monkeypatch):
    orig = sg.Segmenter._check_invariant

    def broken(self):
        orig(self)
        self.counts["invariant_violations"] += 1

    monkeypatch.setattr(sg.Segmenter, "_check_invariant", broken)
    res = run(tmp_path, main_view())
    assert res["status"] == "FAILED" and not any(w["qualified"] for w in res["windows"])
    assert leg(res, A)["admitted_ns"] == 0
    reg = tmp_path / "reg.json"
    assert sg.main([str(PKG), str(tmp_path / "view" / "session_S"), str(reg), str(tmp_path / "again"),
                    "--g10-evidence", str(tmp_path / "g10.json")]) == 2


# ---------------------------------------------------------------- (b) the clipped loss rule
def loss_view(tmp_path: Path, recs: list, first_o: int = 1, gap: int = 2) -> tuple[Path, int]:
    v = View(first_o)
    v.ctrl(W - 200)
    v.add("spot", W - 199, "msg", "x", f="SPOT", e=0)
    v.add("pm", W - 198, "msg", "PONG", f="PM:x")
    g = v.o + 1
    v.add("pm", W - 100, "msg", "PONG", f="PM:x", skip=gap)
    for r in recs:
        v.ctrl(W - 90, {k: (val(g) if callable(val) else val) for k, val in r.items()})
    v.add("spot", W - 80, "msg", "x", f="SPOT", e=0)
    v.add("pm", W - 70, "msg", "PONG", f="PM:x")
    v.ctrl(W - 60)
    return v.write(tmp_path / "v" / "session_S"), g


def rec(stream, lo=lambda g: g, hi=lambda g: g + 1, count=2, bounded=True):
    r = {"event": "overflow_invalid_interval", "stream": stream, "count": count, "first_t": W - 101, "last_t": W - 100}
    if bounded:
        r.update({"first_o": lo, "last_o": hi})
    return r


@pytest.mark.parametrize("name, recs", [
    ("non-pm declared, counts close: explained", [rec("spot")]),
    ("non-pm declared, counts do not close: undeclared", [rec("spot", count=1)]),
    ("time-only pm record: declared, gap undeclared", [rec("pm", bounded=False)]),
    ("overlapping pm declarations", [rec("pm"), rec("pm", hi=lambda g: g + 3, count=1)]),
    ("duplicate pm record", [rec("pm"), rec("pm")]),
    ("mixed pm and non-pm", [rec("pm", hi=lambda g: g), rec("spot", lo=lambda g: g + 1, count=1)]),
])
def test_the_clipped_loss_rule_equals_the_pinned_rule_on_views_from_ordinal_1(tmp_path, name, recs):
    sd, g = loss_view(tmp_path, recs)
    sm = json.loads((sd / "session_manifest.json").read_text())
    scan = sg.scan_view(sd, sm, [])
    assert sg.view_losses(rr, scan) == rr.loss_intervals(sd, "pm"), name


def test_a_record_crossing_the_view_edge_cannot_reconcile_counts(tmp_path):
    sd, g = loss_view(tmp_path, [rec("spot", lo=lambda g: 5, count=2)], first_o=1001)
    sm = json.loads((sd / "session_manifest.json").read_text())
    scan = sg.scan_view(sd, sm, [])
    mine = sg.view_losses(rr, scan)
    assert [(x["first_o"], x["last_o"], x["why"]) for x in mine] == [(g, g + 1, "undeclared_ordinal_gap")]
    lo, hi = scan["range"]["o_lo"], scan["range"]["o_hi"]
    assert mine == [x for x in rr.loss_intervals(sd, "pm") if x["first_o"] >= lo and x["last_o"] <= hi]


def test_view_edge_ordinals_are_not_losses(tmp_path):
    v = main_view()
    for x in v.envs:                                                  # the view starts mid-session (ordinal 1001)
        x["o"] += 1000
    res = run(tmp_path, v)
    assert res["losses_applied"] == [] and leg(res, A)["admitted_ns"] == 880 * NS
    assert [x["why"] for x in rr.loss_intervals(tmp_path / "view" / "session_S", "pm")] == ["undeclared_ordinal_gap"]


# ---------------------------------------------------------------- (e) further fixtures
def test_events_of_one_envelope_have_exact_event_index_boundaries(tmp_path):
    v = opening(begin())
    v.pm(W + 10, [change(A, "BUY", "0.49", "5", "0.49", "0.52"), book(A, [("0.49", "5")] + BOOK[0], BOOK[1])])
    v.pm(W + 20, [book(A, [("0.49", "6")] + BOOK[0], BOOK[1]), change(A, "BUY", "0.50", "1", "0.49", "0.52")])
    run(tmp_path, finish(v))
    sa = sorted((s for s in segs(tmp_path) if s["asset"] == A), key=lambda s: (s["start"]["o"], s["start"]["i"]))
    got = [(s["start"]["t"] - W, s["start"]["i"], s["end"]["t"] - W, s["end"]["i"], s["end_reason"]) for s in sa]
    assert got == [(-100, 0, 10, 1, "rebase"), (10, 1, 20, 0, "rebase"), (20, 0, 20, 1, "venue_best_disagrees")]


def test_a_snapshot_inside_a_loss_interval_does_not_start_a_segment(tmp_path):
    v = opening(begin())
    x = v.o + 1
    v.pm(W + 60, book(A, *BOOK))                                      # written, but inside the declared interval
    v.pm(W + 61, change(A, "BUY", "0.49", "5", "0.49", "0.52"), skip=1)
    v.ctrl(W + 62, {"event": "overflow_invalid_interval", "stream": "pm", "first_o": x, "last_o": x + 2,
                    "count": 1, "first_t": W + 60, "last_t": W + 61})
    v.pm(W + 80, [book(A, *BOOK), book(B, *BOOK)])                    # after the interval: trusted
    res = run(tmp_path, finish(v))
    starts = sorted((s["start"]["t"] - W, s["start_reason"]) for s in segs(tmp_path) if s["asset"] == A)
    assert starts == [(-100, "snapshot"), (80, "snapshot")]
    assert res["replay_summary"]["stats"]["snapshot_inside_loss_interval"] == 1


def test_a_transient_missing_update_with_agreeing_endpoints_is_invisible(tmp_path):
    """A change to 0.48 x 15 that never arrived, undone by a later change, leaves both snapshots in agreement: the
    tool reports a depth-confirming rebase; it cannot and does not claim the intervening states were complete."""
    v = opening(begin())
    v.pm(W + 10, change(A, "BUY", "0.48", "10", "0.48", "0.52"))     # the one that restores 0.48 x 10
    v.pm(W + 20, book(A, *BOOK))
    run(tmp_path, finish(v))
    s0 = sorted((s for s in segs(tmp_path) if s["asset"] == A), key=lambda s: s["start"]["o"])[0]
    assert (s0["end_reason"], s0["rebase_levels_differing"]) == ("rebase", 0)


def test_a_bad_message_invalidates_only_its_epoch(tmp_path):
    v = opening(begin())
    v.pm(W + 50, book(A, *BOOK))
    v.pm_kind(W + 70, "msg")                                          # an empty payload is control text: harmless
    v.add("pm", W + 80, "msg", "{not json")
    v.add("pm", W + 85, "msg", "PONG", f="PM:other")
    run(tmp_path, finish(v))
    last = {s["asset"]: s for s in segs(tmp_path) if s["feed"] == FEED}
    for a in (A, B):
        assert last[a]["end_reason"].startswith("invalidated: unparseable_message at ordinal")
        assert (last[a]["end"]["t"], last[a]["end"]["i"]) == (W + 80, -1)


def test_a_tampered_chunk_stops_the_run(tmp_path):
    sd = main_view().write(tmp_path / "view" / "session_S")
    gz = sd / "pm_S_2026101413_001.jsonl.gz"
    data = bytearray(gz.read_bytes())
    data[-12] ^= 1
    gz.write_bytes(bytes(data))
    reg = tmp_path / "reg.json"
    reg.write_text(json.dumps(REGISTRY))
    with pytest.raises(SystemExit, match="STOP"):
        sg.run(str(PKG), str(sd), str(reg), str(tmp_path / "out"))
