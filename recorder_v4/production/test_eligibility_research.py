"""Tests of eligibility.py and rv4_research.py: part 1 book_m, part 2 trades_tape_main, part 3 binance_trades
(DESIGN_RESEARCH_READY.md C1-C5, E1-E4, H4; QMS #139r2, #142, #143r1, #150r2).

A fixture session with three hours of pm and spot chunks for one market, its validation result and segments file,
coverage files, the day seal, a Drive md5 listing and a chain-check report.
Run: python -m pytest -q test_eligibility_research.py
"""
import calendar
import gzip
import hashlib
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import eligibility as E  # noqa: E402
import rv4_research as R  # noqa: E402
import pytest  # noqa: E402

SID, H = "1792300000_aaaa0001", "2026101614"
H0 = calendar.timegm(time.strptime(H, "%Y%m%d%H"))
W = H0                                                     # the window under test
SLUG, UP, DN = f"btc-updown-15m-{W}", "111", "222"
FEED = f"PM:{SLUG}"
NOW = H0 + 3600 + E.DEADLINE_S + 60


def m(t):
    return int(t * 1e9)


def ev_book(a):
    return {"event_type": "book", "asset_id": a, "bids": [], "asks": []}


def ev_pc(*assets):
    return {"event_type": "price_change", "price_changes": [{"asset_id": a, "price": "0.5", "size": "1"} for a in assets]}


def ev_ltp(a):
    return {"event_type": "last_trade_price", "asset_id": a, "price": "0.5", "size": "3", "side": "BUY"}


ENVS = [  # (o, t offset from W, payload); the trades never touch a book, so the book blocks are those of part 1
    (0, -70, ev_book(DN)), (1, -60, ev_book(UP)), (2, -30, [ev_pc(UP), ev_ltp(UP)]), (3, 10, [ev_pc(UP), ev_ltp(UP)]),
    (4, 20, [ev_pc(DN), ev_pc(UP)]), (5, 30, ev_book(UP)), (6, 40, ev_pc(UP)), (7, 50, ev_pc(UP)),
    (8, 60, ev_pc(UP)), (9, 70, ev_book(UP)), (10, 80, ev_pc(UP)), (11, 90, ev_ltp(DN)),
    (12, 100, [ev_pc(UP, DN), ev_ltp(DN)]), (13, 1000, ev_ltp(UP)),
]
def trade(i, dt):
    return {"e": "trade", "s": "BTCUSDT", "t": i, "T": int((W + dt) * 1000) - 120, "p": "1", "q": "1"}


SPOT = [  # (o, t offset from W, feed, payload): ids 2..3 inside W, 1 before it, 4 after it
    (100, -5, "BIN_TRADE", trade(1, -5)), (101, 5, "BIN_TRADE", trade(2, 5)),
    (102, 10, "BIN", {"e": "bookTicker"}), (103, 899, "BIN_TRADE", trade(3, 899)),
    (104, 900, "BIN_TRADE", trade(4, 900)),
]
SEGS = [
    {"asset": UP, "start": (1, 0), "end": (5, 0), "end_reason": "rebase"},
    {"asset": UP, "start": (5, 0), "end": (7, 0), "end_reason": "venue_best_disagrees"},
    {"asset": UP, "start": (9, 0), "end": (12, -1), "end_reason": "loss: overflow", "onset": 10},
    {"asset": DN, "start": (0, 0), "end": (13, None), "end_reason": "end_of_view"},
]


def tof(o):
    return W + next(dt for oo, dt, _ in ENVS if oo == o)


def world(tmp, quarantined_up=(), cov_status="ok", seal_status="complete", qualified=True, reasons=(), unknown_up=0,
          chain=("NO_CERTAIN_MISS", 0), tokens=None, bw="contiguous"):
    roots = {k: tmp / k for k in ("seg", "cov", "raw", "seals", "chain", "bw")}
    for p in roots.values():
        p.mkdir(parents=True, exist_ok=True)
    sd = roots["raw"] / f"session_{SID}"
    sd.mkdir()
    chunks = []
    for hh, lo, hi in ((E.hname(H0 - 3600), -10 ** 9, 0), (H, 0, 3600), (E.hname(H0 + 3600), 3600, 10 ** 9)):
        for stream, rows in (("pm", [(o, dt, FEED, p) for o, dt, p in ENVS]), ("spot", SPOT)):
            lines = [json.dumps({"v": "raw1", "s": SID, "st": stream, "f": f, "e": 1, "o": o, "t": W + dt,
                                 "m": m(W + dt), "k": "msg", "pt": "text", "p": json.dumps(p)}, separators=(",", ":"))
                     for o, dt, f, p in rows if lo <= (W + dt) - H0 < hi]
            f = sd / f"{stream}_{SID}_{hh}_001.jsonl.gz"
            with gzip.open(f, "wt", encoding="utf-8") as fh:
                fh.write("".join(x + "\n" for x in lines))
            chunks.append({"file": f.name, "gz_sha256": hashlib.sha256(f.read_bytes()).hexdigest()})
    ss = roots["seg"] / f"session_{SID}"
    ss.mkdir()
    sf = ss / f"segments_{SID}_{H}.segments.jsonl.gz"
    with gzip.open(sf, "wt", encoding="utf-8") as fh:
        for x in SEGS:
            rec = {"session": SID, "feed": FEED, "epoch": 1, "asset": x["asset"],
                   "start": {"o": x["start"][0], "i": x["start"][1], "t": tof(x["start"][0]), "m": m(tof(x["start"][0]))},
                   "start_reason": "snapshot",
                   "end": {"o": x["end"][0], "i": x["end"][1], "t": tof(x["end"][0]), "m": m(tof(x["end"][0]))},
                   "end_reason": x["end_reason"]}
            if "onset" in x:
                rec["loss_onset_lower"] = {"o": x["onset"], "t": tof(x["onset"]), "m": m(tof(x["onset"]))}
            fh.write(json.dumps(rec) + "\n")
    span = m(W + 900) - m(W)
    wins = [{"window_ts": W, "status": "validated", "qualified": qualified, "unqualified_reasons": list(reasons),
             "slug": SLUG, "cid": "0xabc", "mapped": {"m0": m(W), "m1": m(W + 900), "mapped_elapsed_ns": span},
             "legs": [{"leg": "UP", "asset": UP, "quarantined_epochs": list(quarantined_up), "admitted_ns": 1,
                       "mapped_elapsed_ns": span, "unknown_ns": unknown_up,
                       "unknown_s_by_reason": {"no epoch open": unknown_up / 1e9} if unknown_up else {}},
                      {"leg": "DN", "asset": DN, "quarantined_epochs": [], "admitted_ns": 1,
                       "mapped_elapsed_ns": span, "unknown_ns": 0, "unknown_s_by_reason": {}}]}]
    wins += [{"window_ts": W + k * 900, "status": "unvalidated", "reason": "not inside the view"} for k in (1, 2, 3)]
    rp = ss / f"segments_{SID}_{H}.json"
    rp.write_text(json.dumps({
        "session": SID, "hour": H, "inputs": chunks, "windows": wins,
        "segments_file": {"file": sf.name, "sha256": hashlib.sha256(sf.read_bytes()).hexdigest()}}))
    if bw:                                                    # bin_windows.py's evidence (H4)
        spot = [dict(c, verified=True) for c in chunks if c["file"].startswith("spot_")]
        entry = {"window_ts": W, "status": bw, "reason": None if bw == "contiguous" else "gap", "m0": m(W),
                 "m1": m(W + 900), "first": 2, "last": 3, "count": 2, "unique": 2,
                 "predecessor": {"id": 1, "m": m(W - 5)}, "successor": {"id": 4, "m": m(W + 900)}}
        (roots["bw"] / f"bin_windows_{SID}_{H}.json").write_text(json.dumps({
            "tool": "bin_windows.py", "binding": {"session": SID, "hour": H, "segments_result": {
                "file": rp.name, "sha256": hashlib.sha256(rp.read_bytes()).hexdigest()}, "chunks": spot},
            "windows": [entry] + [{"window_ts": W + k * 900, "status": "unknown"} for k in (1, 2, 3)]}))
    for hh in (E.hname(H0 - 3600), H):
        (roots["cov"] / f"coverage_dev_{hh}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {
            "status": cov_status, "problems": []}}}))
    seal = roots["seals"] / f"{H[:8]}.json"
    seal.write_text(json.dumps({"day": H[:8], "sessions": {SID: {"status": seal_status, "chunks": [
        {"stream": "pm", "hour": H, "gz": "x"}]}}}))
    drive = {seal.name: hashlib.md5(seal.read_bytes()).hexdigest()}
    if chain:
        (roots["chain"] / f"pm_chain_{W}.json").write_text(json.dumps({
            "tool": "pm_chain_check.py", "window_ts": W, "tokens": tokens or {"UP": UP, "DN": DN},
            "outcome": {"main": {"outcome": chain[0], "core_groups": 100, "missing_certain_groups": chain[1]}}}))
    return roots, drive


def store(roots, drive):
    return E.Store(roots["seg"], roots["cov"], roots["raw"], roots["seals"], drive, roots["chain"], roots["bw"])


@pytest.fixture(autouse=True)
def since(monkeypatch):
    monkeypatch.setattr(E, "SINCE", H)


def produce(tmp, roots, drive, now=NOW):
    return E.run(tmp / "labels", store(roots, drive), now=now)


def label(tmp, k=1):
    return json.loads(dict(E.versions(tmp / "labels", H))[k].read()[0])         # either stored form (#178)


# ---------------------------------------------------------------- producer
def test_published_only_after_the_deadline_with_every_input_recorded(tmp_path):
    roots, drive = world(tmp_path)
    assert produce(tmp_path, roots, drive, now=H0 + 3600 + E.DEADLINE_S - 60) == []
    assert produce(tmp_path, roots, drive) == [(H, "v1")]
    d = label(tmp_path)
    assert d["version"] == 1 and d["supersedes"] is None and d["sessions"] == [SID] and d["not_captured_windows"] == []
    w0 = next(x for x in d["windows"] if x["window_ts"] == W)
    kinds = {x["kind"]: x["state"] for x in w0["inputs"]}
    assert kinds == {"segments_result": "passed", "segments_file": "passed", "coverage_dev": "passed", "seal": "passed"}
    assert all(":" in x["file"] and not x["file"].startswith(str(tmp_path)) for x in w0["inputs"])   # root-relative keys
    up = w0["legs"]["UP"]["admitted"]
    assert up["state"] == "passed" and [s["start"]["o"] for s in up["segments"]] == [1, 5, 9]
    assert up["segments"][2]["end"] == {"o": 10, "i": None, "m": m(tof(10)), "kind": "loss_onset"}
    w1 = next(x for x in d["windows"] if x["window_ts"] == W + 900)
    assert w1["inputs"][0]["state"] == "failed" and w1["legs"] == {}
    assert produce(tmp_path, roots, drive) == []                                   # nothing changed


def test_input_failures_are_recorded_with_their_states(tmp_path):
    roots, drive = world(tmp_path / "a", quarantined_up=[1], cov_status="input_incomplete", seal_status="incomplete")
    produce(tmp_path / "a", roots, drive)
    w0 = next(x for x in label(tmp_path / "a")["windows"] if x["window_ts"] == W)
    st = {x["kind"]: x["state"] for x in w0["inputs"]}
    assert st["coverage_dev"] == "failed" and st["seal"] == "failed" and w0["legs"]["UP"]["admitted"]["state"] == "failed"
    roots, drive = world(tmp_path / "b")
    produce(tmp_path / "b", roots, None)                                           # no Drive listing
    w0 = next(x for x in label(tmp_path / "b")["windows"] if x["window_ts"] == W)
    assert next(x for x in w0["inputs"] if x["kind"] == "seal")["state"] == "missing"
    roots, drive = world(tmp_path / "c")
    produce(tmp_path / "c", roots, {k: "0" * 32 for k in drive})                    # md5 differs on Drive
    w0 = next(x for x in label(tmp_path / "c")["windows"] if x["window_ts"] == W)
    assert next(x for x in w0["inputs"] if x["kind"] == "seal")["state"] == "invalid"


def test_changed_evidence_gives_a_new_version_that_names_the_old_one(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    cov = roots["cov"] / f"coverage_dev_{H}.json"
    os.utime(cov, ns=(cov.stat().st_atime_ns, cov.stat().st_mtime_ns + 5_000_000_000))   # same content, new mtime
    assert produce(tmp_path, roots, drive) == [(H, "unchanged")]
    cov.write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "unknown", "problems": ["x"]}}}))
    assert produce(tmp_path, roots, drive) == [(H, "v2")]
    v1 = tmp_path / "labels" / f"eligibility_{H}_v1.json.gz"                   # stored gzip, named logically (#178)
    assert v1.is_file() and not v1.with_suffix("").exists()
    assert label(tmp_path, 2)["supersedes"] == {"file": f"eligibility_{H}_v1.json",
                                                "sha256": hashlib.sha256(gzip.decompress(v1.read_bytes())).hexdigest()}


def test_a_window_without_a_session_is_not_captured(tmp_path):
    roots, drive = world(tmp_path)
    for p in (roots["raw"] / f"session_{SID}").iterdir():
        p.unlink()
    (roots["seals"] / f"{H[:8]}.json").write_text(json.dumps({"sessions": {}}))
    produce(tmp_path, roots, {f"{H[:8]}.json": hashlib.md5((roots["seals"] / f"{H[:8]}.json").read_bytes()).hexdigest()})
    d = label(tmp_path)
    assert d["sessions"] == [] and d["not_captured_windows"] == [W + k * 900 for k in range(4)]


# ---------------------------------------------------------------- reader
def items(tmp, roots, **kw):
    return R.select(tmp / "labels", roots, W, W + 3600, **kw)


def get(its, w, leg):
    return next(x for x in its if x["window_ts"] == w and x["leg"] == leg)


def test_select_recomputes_states_and_counts_every_expected_window(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    its = R.select(tmp_path / "labels", roots, W, W + 2 * 3600)
    assert get(its, W, "UP")["state"] == "eligible" and get(its, W, "DN")["state"] == "eligible"
    assert {get(its, W + 900, leg)["state"] for leg in ("UP", "DN")} == {"not_eligible"}   # its result failed
    later = [x for x in its if x["window_ts"] >= H0 + 3600]
    assert len(later) == 4 and {x["state"] for x in later} == {"unknown"}            # no label for the next hour
    with pytest.raises(ValueError):
        R.select(tmp_path / "labels", roots, W, W + 900, use="trades_tape")


def test_events_reset_per_segment_exactly_once_and_never_across_gaps(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    up = list(R.events(get(items(tmp_path, roots), W, "UP"), roots))
    seq = [(r["kind"], r.get("o"), r.get("i"), r.get("anchor", False)) for r in up]
    assert seq == [("reset", None, None, False), ("init", 1, 0, True), ("init", 2, 0, False), ("data", 3, 0, False),
                   ("data", 4, 1, False),
                   ("reset", None, None, False), ("init", 5, 0, True), ("data", 6, 0, False),
                   ("reset", None, None, False), ("init", 9, 0, True), ("data", 10, 0, False)]
    dn = list(R.events(get(items(tmp_path, roots), W, "DN"), roots))
    assert [(r["kind"], r.get("o"), r.get("i")) for r in dn] == [("reset", None, None), ("init", 0, 0), ("data", 4, 0),
                                                                 ("data", 12, 0)]


def test_freshness_current_versus_historical(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    sha = get(items(tmp_path, roots), W, "UP")["label_sha256"]
    (roots["cov"] / f"coverage_dev_{H}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "ok",
                                                                                                    "problems": [1]}}}))
    it = get(items(tmp_path, roots), W, "UP")
    assert it["state"] == "stale" and it["mode"] == "current"
    with pytest.raises(R.NotEligible):
        list(R.events(it, roots))
    hist = get(items(tmp_path, roots, as_of={H: sha}), W, "UP")
    assert hist["state"] == "eligible" and hist["mode"] == "historical"
    roots2, drive2 = world(tmp_path / "n")
    produce(tmp_path / "n", roots2, drive2)
    other = roots2["seg"] / "session_1792300001_bbbb0002"
    other.mkdir()
    (other / f"segments_1792300001_bbbb0002_{H}.json").write_text("{}")             # a result the label lacks
    assert get(items(tmp_path / "n", roots2), W, "UP")["state"] == "stale"


def test_an_invalid_newest_version_never_falls_back(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    (tmp_path / "labels" / f"eligibility_{H}_v2.json").write_text("{broken")
    assert {x["state"] for x in items(tmp_path, roots) if x["hour"] == H} == {"invalid"}
    (tmp_path / "labels" / f"eligibility_{H}_v2.json").write_text(json.dumps({**label(tmp_path), "version": 2,
                                                                             "supersedes": {"file": "x", "sha256": "y"}}))
    assert {x["state"] for x in items(tmp_path, roots) if x["hour"] == H} == {"invalid"}   # a broken chain


def test_integrity_and_overrides(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    it = get(items(tmp_path, roots), W + 900, "UP")
    with pytest.raises(R.NotEligible):
        list(R.events(it, roots))
    ok = get(items(tmp_path, roots), W, "UP")
    man = R.export(tmp_path / "out", [ok], roots)
    assert man["status"] == "conforming" and man["read"][0]["records"] == 11 and (tmp_path / "out" / "manifest.json").exists()
    man = R.export(tmp_path / "out2", [ok], roots, override=R.Override("study X needs it"))
    assert man["status"] == "nonconforming" and (tmp_path / "out2" / "manifest.json.nonconforming").exists()
    f = roots["raw"] / f"session_{SID}" / f"pm_{SID}_{H}_001.jsonl.gz"
    f.write_bytes(f.read_bytes() + b"\0")
    with pytest.raises(R.IntegrityError):
        list(R.events(ok, roots))


def test_a_missing_anchor_is_an_integrity_error(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    it = get(items(tmp_path, roots), W, "UP")
    it["_win"]["legs"]["UP"]["admitted"]["segments"][1]["start"]["o"] = 6              # not a book
    with pytest.raises(R.IntegrityError):
        list(R.events(it, roots))


def test_a_session_that_started_inside_the_window_span_is_not_invalid(tmp_path):
    roots, drive = world(tmp_path)
    (roots["cov"] / f"coverage_dev_{E.hname(H0 - 3600)}.json").write_text(json.dumps({"sessions": {}}))
    for p in (roots["raw"] / f"session_{SID}").glob(f"*_{SID}_{E.hname(H0 - 3600)}_*"):
        p.unlink()                                                       # the session has no chunks in H-1
    produce(tmp_path, roots, drive)
    w0 = next(x for x in label(tmp_path)["windows"] if x["window_ts"] == W)
    prev = next(x for x in w0["inputs"] if x["kind"] == "coverage_dev" and x["hour"] == E.hname(H0 - 3600))
    assert prev["state"] == "failed" and "no capture" in prev["detail"]
    roots2, drive2 = world(tmp_path / "b")
    (roots2["cov"] / f"coverage_dev_{E.hname(H0 - 3600)}.json").write_text(json.dumps({"sessions": {}}))
    produce(tmp_path / "b", roots2, drive2)                              # chunks in H-1, yet not in its coverage
    w0 = next(x for x in label(tmp_path / "b")["windows"] if x["window_ts"] == W)
    prev = next(x for x in w0["inputs"] if x["kind"] == "coverage_dev" and x["hour"] == E.hname(H0 - 3600))
    assert prev["state"] == "invalid"


def test_historical_reads_need_a_pin_for_every_hour(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    sha = get(items(tmp_path, roots), W, "UP")["label_sha256"]
    (roots["cov"] / f"coverage_dev_{H}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "ok",
                                                                                                    "problems": [2]}}}))
    empty = items(tmp_path, roots, as_of={})                                     # R1: {} is historical, not current
    assert {x["state"] for x in empty} == {"unknown"} and {x["mode"] for x in empty} == {"historical"}
    part = R.select(tmp_path / "labels", roots, W, W + 2 * 3600, as_of={H: sha})
    assert get(part, W, "UP")["state"] == "eligible" and get(part, W, "UP")["mode"] == "historical"
    later = [x for x in part if x["window_ts"] >= H0 + 3600]
    assert later and all(x["state"] == "unknown" and x["label_file"] is None for x in later)   # never the newest label
    assert get(items(tmp_path, roots), W, "UP")["state"] == "stale"                # current mode still checks


def test_a_not_captured_hour_becomes_stale_when_capture_appears(tmp_path):
    roots, drive = world(tmp_path)
    for p in list((roots["raw"] / f"session_{SID}").iterdir()) + list((roots["seg"] / f"session_{SID}").iterdir()):
        p.unlink()                                                                # no capture evidence at all
    seal = roots["seals"] / f"{H[:8]}.json"
    real = seal.read_text()
    seal.write_text(json.dumps({"sessions": {}}))
    produce(tmp_path, roots, {seal.name: hashlib.md5(seal.read_bytes()).hexdigest()})
    assert {x["state"] for x in items(tmp_path, roots)} == {"not_captured"}
    seal.write_text(real)                                                         # the seal now names a session
    its = items(tmp_path, roots)
    assert {x["state"] for x in its} == {"stale"} and all(x["reasons"] for x in its)   # R2


def test_evidence_replaced_during_a_build_is_bound_to_the_bytes_used(tmp_path, monkeypatch):
    roots, drive = world(tmp_path)
    cov = roots["cov"] / f"coverage_dev_{H}.json"
    original = cov.read_bytes()
    calls = []
    real = E.window_record

    def racing(st, sid, hour, w):                                                # the file changes between windows
        out = real(st, sid, hour, w)
        calls.append(w)
        if len(calls) == 1:
            cov.write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "unknown", "problems": ["x"]}}}))
        return out
    monkeypatch.setattr(E, "window_record", racing)
    produce(tmp_path, roots, drive)
    d = label(tmp_path)
    g = d["evidence_generation"][f"cov:coverage_dev_{H}.json"]
    assert g["sha256"] == hashlib.sha256(original).hexdigest()                    # R3: the bytes the decisions used
    states = {x["window_ts"]: next(i["state"] for i in x["inputs"] if i["kind"] == "coverage_dev" and i["hour"] == H)
              for x in d["windows"]}
    assert set(states.values()) == {"passed"}                                    # every window saw the same snapshot
    assert get(items(tmp_path, roots), W, "UP")["state"] == "stale"              # and the reader rejects it now


def test_a_null_or_malformed_pin_never_selects_the_newest_label(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    sha = get(items(tmp_path, roots), W, "UP")["label_sha256"]
    (roots["cov"] / f"coverage_dev_{H}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {"status": "ok",
                                                                                                    "problems": [3]}}}))
    for bad in (None, "", "abc", sha.upper(), 123, sha + "0"):
        its = items(tmp_path, roots, as_of={H: bad})
        assert {x["state"] for x in its} == {"unknown"} and all(x["label_file"] is None for x in its), repr(bad)
    assert get(items(tmp_path, roots, as_of={H: sha}), W, "UP")["state"] == "eligible"     # the exact label only


# ---------------------------------------------------------------- QMS #143: part 1 fix
def test_a_failed_validation_with_legs_is_not_eligible_not_unknown(tmp_path):
    roots, drive = world(tmp_path, qualified=False, reasons=["no G10 evidence"])
    produce(tmp_path, roots, drive)
    w0 = next(x for x in label(tmp_path)["windows"] if x["window_ts"] == W)
    assert w0["legs"]["UP"]["admitted"]["state"] == "not_evaluated"
    it = get(items(tmp_path, roots), W, "UP")
    assert it["state"] == "not_eligible" and {r["input"] for r in it["reasons"]} == {"segments_result"}


def test_an_input_the_use_needs_but_the_label_lacks_is_invalid(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    win = get(items(tmp_path, roots), W, "UP")["_win"]
    win["inputs"] = [x for x in win["inputs"] if not (x["kind"] == "coverage_dev" and x["hour"] != H)]
    assert R.evaluate(win, "UP")[0] == "invalid"                               # the pre-roll hour's coverage
    sec = win["trades_tape_main"]
    sec["inputs"] = [x for x in sec["inputs"] if x["kind"] != "chain_check_main"]
    assert R.evaluate(win, "UP", "trades_tape_main")[0] == "invalid"


# ---------------------------------------------------------------- part 2: trades_tape_main
def test_trades_tape_main_reads_the_receive_time_tape_with_its_statement(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    its = items(tmp_path, roots, use="trades_tape_main")
    up, dn = get(its, W, "UP"), get(its, W, "DN")
    assert up["state"] == dn["state"] == "eligible" and up["statement"] == "checked_no_certain_misses_main"
    assert [(r["kind"], r["o"], r["i"]) for r in R.events(up, roots)] == [("data", 3, 1)]      # not o2 (before W), o13
    assert [(r["o"], r["i"]) for r in R.events(dn, roots)] == [(11, 0), (12, 1)]
    man = R.export(tmp_path / "out", [up, dn], roots, universe={"start_ts": W, "end_ts": W + 900})      # #179r1 F4
    assert man["status"] == "nonconforming" and any("chain coverage pending" in x for x in man["nonconforming_reasons"])
    assert man["chain_check"]["universe"]["windows"] == 1 and man["read"][0]["category"] is None
    assert [x["records"] for x in man["read"]] == [1, 2] and man["read"][0]["statement"] == "checked_no_certain_misses_main"
    assert man["use"] == "trades_tape_main" and man["windows"][0]["statement"] == "checked_no_certain_misses_main"
    assert "not a completeness certificate" in man["read"][0]["statement_scope"]                  # QMS #143 Q3


@pytest.mark.parametrize("chain,tokens,state,statement", [
    (("MISSING", 2), None, "not_eligible", "checked_certain_misses_main"),   # 2 of 100 core groups: > 1% (r3)
    (("MISSING", 1), None, "eligible", "checked_misses_within_1pct_main"),  # 1 of 100: at most 1% (#190, r3)
    (("INCONCLUSIVE", 0), None, "eligible", "not_checked"),
    (("MISSING", 0), None, "invalid", None),                                 # outcome and counts disagree
    (("SOMETHING", 0), None, "invalid", None),
    (("NO_CERTAIN_MISS", -1), None, "invalid", None),                        # #143 note: counts are non-negative
    (("NO_CERTAIN_MISS", False), None, "invalid", None),                     # and not booleans
    (("NO_CERTAIN_MISS", 0), {"UP": UP, "DN": "999"}, "invalid", None),      # not this window's tokens
])
def test_chain_check_outcomes(tmp_path, chain, tokens, state, statement):
    roots, drive = world(tmp_path, chain=chain, tokens=tokens)
    produce(tmp_path, roots, drive)
    it = get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")
    assert it["state"] == state and it["statement"] == statement
    assert get(items(tmp_path, roots), W, "UP")["state"] == "eligible"      # book_m does not use the chain check


def test_unchecked_windows_and_the_chain_day_label(tmp_path, monkeypatch):
    roots, drive = world(tmp_path / "a", chain=None)
    monkeypatch.setattr(E, "sampled", lambda w: False)
    produce(tmp_path / "a", roots, drive)
    it = get(items(tmp_path / "a", roots, use="trades_tape_main"), W, "UP")
    assert it["state"] == "eligible" and it["statement"] == "not_checked"
    (roots["chain"] / f"pm_chain_{W}.json").write_text(json.dumps({                 # a report appears later
        "tool": "pm_chain_check.py", "window_ts": W, "tokens": {"UP": UP, "DN": DN},
        "outcome": {"main": {"outcome": "MISSING", "core_groups": 100, "missing_certain_groups": 2}}}))   # > 1% (r3)
    assert get(items(tmp_path / "a", roots, use="trades_tape_main"), W, "UP")["state"] == "stale"
    assert get(items(tmp_path / "a", roots), W, "UP")["state"] == "eligible"     # not evidence of book_m
    produce(tmp_path / "a", roots, drive)
    it = get(items(tmp_path / "a", roots, use="trades_tape_main"), W, "UP")
    assert it["state"] == "not_eligible" and it["statement"] == "checked_certain_misses_main"
    roots, drive = world(tmp_path / "b", chain=None)
    monkeypatch.setattr(E, "sampled", lambda w: w == W)
    produce(tmp_path / "b", roots, drive)
    assert get(items(tmp_path / "b", roots, use="trades_tape_main"), W, "UP")["state"] == "unknown"   # pending
    (roots["chain"] / f"pm_chain_coverage_{H[:8]}.json").write_text(json.dumps({"windows": [
        {"window_ts": W + k * 900, "checked": False, "reason": "no result"} for k in range(4)]}))
    assert get(items(tmp_path / "b", roots, use="trades_tape_main"), W, "UP")["state"] == "unknown"   # C3: missing
    # outranks stale until the label is rebuilt
    produce(tmp_path / "b", roots, drive)
    it = get(items(tmp_path / "b", roots, use="trades_tape_main"), W, "UP")
    assert it["state"] == "eligible" and it["statement"] == "not_checked" and it["label_version"] == 2
    (roots["chain"] / f"pm_chain_coverage_{H[:8]}_v2.json").write_text(json.dumps({"windows": [
        {"window_ts": W, "checked": True, "sources": {"main": {"outcome": "MISSING"}}}]}))
    produce(tmp_path / "b", roots, drive)
    assert get(items(tmp_path / "b", roots, use="trades_tape_main"), W, "UP")["state"] == "invalid"   # result absent


def test_the_trade_gate_ignores_book_only_reasons_but_not_the_clock(tmp_path):
    roots, drive = world(tmp_path / "a", qualified=False, reasons=["no G10 evidence", "ledger ..123456: open poll",
                                                                   "G10 coverage below the floors for ..000111"])
    produce(tmp_path / "a", roots, drive)
    assert get(items(tmp_path / "a", roots), W, "UP")["state"] == "not_eligible"
    assert get(items(tmp_path / "a", roots, use="trades_tape_main"), W, "UP")["state"] == "eligible"
    for bad in ("clock step or reversal", "inventory incomplete", "run failed", "a reason nobody listed"):
        d = tmp_path / bad.replace(" ", "_")
        roots, drive = world(d, qualified=False, reasons=["no G10 evidence", bad])
        produce(d, roots, drive)
        for use in ("book_m", "trades_tape_main"):
            assert get(items(d, roots, use=use), W, "UP")["state"] == "not_eligible", (bad, use)


def test_unknown_time_on_one_leg_fails_only_that_legs_tape(tmp_path):
    roots, drive = world(tmp_path, unknown_up=5_000_000)
    produce(tmp_path, roots, drive)
    its = items(tmp_path, roots, use="trades_tape_main")
    assert get(its, W, "UP")["state"] == "not_eligible" and get(its, W, "DN")["state"] == "eligible"
    assert get(its, W, "UP")["reasons"] == [{"input": "epochs", "state": "failed"}]


# ---------------------------------------------------------------- part 2: format, refusals
def test_an_older_format_label_is_superseded_and_reads_unknown_meanwhile(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    gz = tmp_path / "labels" / f"eligibility_{H}_v1.json.gz"
    p = gz.with_suffix("")                                                 # plain .json, as part 1 wrote it
    d = json.loads(gzip.decompress(gz.read_bytes()))
    gz.unlink()
    for x in d["windows"]:
        x.pop("trades_tape_main")
    d["uses_supported"] = ["book_m"]
    p.write_text(json.dumps(d))                                            # as part 1 wrote it
    assert get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")["state"] == "unknown"
    assert get(items(tmp_path, roots), W, "UP")["state"] == "eligible"
    assert produce(tmp_path, roots, drive) == [(H, "v2")]                  # the same evidence, the newer format
    assert get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")["state"] == "eligible"
    assert produce(tmp_path, roots, drive) == []


def test_unsupported_uses_are_refused(tmp_path):
    with pytest.raises(ValueError, match="union tape"):
        R.select(tmp_path, {}, W, W + 900, use="trades_tape_backup")
    for use in ("book_utc", "trades_tape", "binance_trades_tau"):
        with pytest.raises(ValueError):
            R.select(tmp_path, {}, W, W + 900, use=use)



# ---------------------------------------------------------------- part 3: binance_trades (H4)
def bt_item(tmp, roots):
    return next(x for x in R.select(tmp / "labels", roots, W, W + 3600, use="binance_trades")
                if x["window_ts"] == W and x["session"] == SID)


def test_binance_label_inputs_and_the_reader(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    rec = next(x for x in label(tmp_path)["windows"] if x["window_ts"] == W)["binance_trades"]
    kinds = {x["kind"]: x["state"] for x in rec["inputs"]}
    assert kinds == {"segments_gate": "passed", "coverage_dev": "passed", "seal": "passed", "bin_windows": "passed"}
    assert (rec["ids"]["first"], rec["ids"]["last"], rec["ids"]["count"]) == (2, 3, 2)
    it = bt_item(tmp_path, roots)
    assert it["state"] == "eligible" and it["leg"] is None
    evs = list(R.events(it, roots))
    assert [e["event"]["t"] for e in evs] == [2, 3] and all(e["kind"] == "data" for e in evs)
    others = [x for x in R.select(tmp_path / "labels", roots, W, W + 3600, use="binance_trades") if x["window_ts"] != W]
    assert {x["state"] for x in others} <= {"not_eligible", "unknown"}


def test_binance_evidence_states(tmp_path):
    roots, drive = world(tmp_path / "a", bw="not_eligible")
    produce(tmp_path / "a", roots, drive)
    assert bt_item(tmp_path / "a", roots)["state"] == "not_eligible"
    roots, drive = world(tmp_path / "b", bw=None)                           # no evidence, a disposition
    (roots["bw"] / f"bin_windows_{SID}_{H}.absent.json").write_text("{}")
    produce(tmp_path / "b", roots, drive)
    rec = next(x for x in label(tmp_path / "b")["windows"] if x["window_ts"] == W)["binance_trades"]
    b = next(x for x in rec["inputs"] if x["kind"] == "bin_windows")
    assert b["state"] == "missing" and "absent" in b["detail"]
    assert bt_item(tmp_path / "b", roots)["state"] == "unknown"


def test_binance_evidence_bound_to_another_result_is_invalid(tmp_path):
    roots, drive = world(tmp_path)
    p = roots["bw"] / f"bin_windows_{SID}_{H}.json"
    doc = json.loads(p.read_text())
    doc["binding"]["segments_result"]["sha256"] = "0" * 64                 # computed on another segments result
    p.write_text(json.dumps(doc))
    produce(tmp_path, roots, drive)
    assert bt_item(tmp_path, roots)["state"] == "invalid"


def test_the_binance_reader_checks_the_chunks_and_ids(tmp_path):
    roots, drive = world(tmp_path)
    produce(tmp_path, roots, drive)
    it = bt_item(tmp_path, roots)
    it["_win"]["binance_trades"]["ids"]["count"] = 3                         # the label and the chunks disagree
    with pytest.raises(R.IntegrityError):
        list(R.events(it, roots))
    it = bt_item(tmp_path, roots)
    f = roots["raw"] / f"session_{SID}" / f"spot_{SID}_{H}_001.jsonl.gz"
    f.write_bytes(f.read_bytes() + b"x")                                     # a tampered chunk
    with pytest.raises(R.IntegrityError):
        list(R.events(it, roots))


def add_duplicate(roots, same):
    """Adds a second receipt of trade 2 inside W (same or other content) to H's spot chunk, and rebinds bin_windows'
    evidence to the changed chunk with count 3 -- a label that matches the chunks except for the conflict."""
    f = roots["raw"] / f"session_{SID}" / f"spot_{SID}_{H}_001.jsonl.gz"
    lines = [x.rstrip("\r") for x in gzip.decompress(f.read_bytes()).decode().splitlines()]
    p = trade(2, 5) if same else dict(trade(2, 5), p="2")
    lines.append(json.dumps({"v": "raw1", "s": SID, "st": "spot", "f": "BIN_TRADE", "e": 1, "o": 105, "t": W + 6,
                             "m": m(W + 6), "k": "msg", "pt": "text", "p": json.dumps(p)}, separators=(",", ":")))
    f.write_bytes(gzip.compress("".join(x + "\n" for x in lines).encode()))     # bytes: LF on every platform
    bp = roots["bw"] / f"bin_windows_{SID}_{H}.json"
    doc = json.loads(bp.read_text())
    for c in doc["binding"]["chunks"]:
        if c["file"] == f.name:
            c["gz_sha256"] = hashlib.sha256(f.read_bytes()).hexdigest()
    doc["windows"][0]["count"] = 3
    bp.write_text(json.dumps(doc))


def test_the_binance_reader_rejects_conflicting_duplicates_and_keeps_identical_ones(tmp_path):    # #158 R1
    roots, drive = world(tmp_path / "a")
    add_duplicate(roots, same=False)
    produce(tmp_path / "a", roots, drive)
    it = bt_item(tmp_path / "a", roots)
    assert it["state"] == "eligible"                                           # the (fake) evidence missed it
    got = []
    with pytest.raises(R.IntegrityError, match="conflicting content"):
        for e in R.events(it, roots):
            got.append(e)
    assert got == []                                                           # nothing yielded before the error
    roots, drive = world(tmp_path / "b")
    add_duplicate(roots, same=True)                                            # the control: an identical duplicate
    produce(tmp_path / "b", roots, drive)
    evs = list(R.events(bt_item(tmp_path / "b", roots), roots))
    assert [e["event"]["t"] for e in evs] == [2, 2, 3]


def test_write_once_streams_the_same_bytes_as_dumps(tmp_path):                       # QMS #161
    roots, drive = world(tmp_path)
    assert produce(tmp_path, roots, drive) == [(H, "v1")]
    doc = label(tmp_path)
    doc["extra"] = {"path": tmp_path / "x", "text": "\u00e9\u2013 non-ASCII", "big": 2 ** 70, "f": 0.1, "n": None}
    q = tmp_path / "again" / "x.json"
    E.write_once(q, doc)
    text = q.read_bytes().replace(os.linesep.encode(), b"\n")          # as write_text did: os.linesep on disk
    assert text == json.dumps(doc, indent=1, default=str).encode("ascii") and len(doc["windows"]) == 4


# ---------------------------------------------------------------- #190: rule r3 (main misses <= 1%) and the relabel
def test_190_a_window_within_1pct_is_eligible_with_its_counts_disclosed(tmp_path):
    roots, drive = world(tmp_path, chain=("MISSING", 1))                       # 1 of 100 core groups
    produce(tmp_path, roots, drive)
    d = label(tmp_path)
    assert d["rule_version"] == "r3"
    w0 = next(x for x in d["windows"] if x["window_ts"] == W)
    ch = next(x for x in w0["trades_tape_main"]["inputs"] if x["kind"] == "chain_check_main")
    assert ch["state"] == "passed" and ch["statement"] == "checked_misses_within_1pct_main"
    assert ch["detail"]["missing_certain_groups"] == 1 and ch["detail"]["core_groups"] == 100
    assert ch["detail"]["miss_ratio"] == 0.01 and ch["detail"]["max_pct"] == 1
    up = get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")
    assert up["state"] == "eligible" and up["statement"] == "checked_misses_within_1pct_main"
    man = R.export(tmp_path / "out", [up], roots, universe={"start_ts": W, "end_ts": W + 900})
    it = man["chain_check"]["items"][0]
    assert it["statement"] == "checked_misses_within_1pct_main" and it["chain_detail"]["missing_certain_groups"] == 1
    assert man["label_rules_read"] == ["r2", "r3"] and man["in_certified_scope"] is True


def test_190_the_reader_refuses_an_inconsistent_within_statement(tmp_path):
    roots, drive = world(tmp_path, chain=("MISSING", 1))
    produce(tmp_path, roots, drive)
    win = get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")["_win"]
    assert R.evaluate(win, "UP", "trades_tape_main")[0] == "eligible"
    ch = next(x for x in win["trades_tape_main"]["inputs"] if x["kind"] == "chain_check_main")
    for detail in ({"outcome": "MISSING", "core_groups": 100, "missing_certain_groups": 2},     # > 1%
                   {"outcome": "MISSING", "core_groups": 100, "missing_certain_groups": 0},     # no miss
                   {"outcome": "NO_CERTAIN_MISS", "core_groups": 100, "missing_certain_groups": 1},
                   {"outcome": "MISSING", "core_groups": 100.0, "missing_certain_groups": 1},  # not integers
                   None):
        ch["detail"] = detail
        assert R.evaluate(win, "UP", "trades_tape_main")[0] == "invalid", detail


def test_190_the_relabel_rebuilds_older_rule_labels_from_relabel_from_only(tmp_path, monkeypatch):
    roots, drive = world(tmp_path, chain=("MISSING", 1))
    monkeypatch.setattr(E, "RULE", "r2")                                       # a label made by the r2 producer:
    monkeypatch.setattr(E, "MAIN_MISS_MAX_PCT", -1)                            # any certain miss fails
    assert produce(tmp_path, roots, drive) == [(H, "v1")]
    assert label(tmp_path)["rule_version"] == "r2"
    up = get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")          # the reader reads r2 labels
    assert up["state"] == "not_eligible" and up["statement"] == "checked_certain_misses_main"
    monkeypatch.setattr(E, "RULE", "r3")
    monkeypatch.setattr(E, "MAIN_MISS_MAX_PCT", 1)
    monkeypatch.setattr(E, "RELABEL_FROM", "2026101615")                       # after H: an r2 label stays
    assert produce(tmp_path, roots, drive) == []
    monkeypatch.setattr(E, "RELABEL_FROM", H)                                  # H and later: superseded under r3
    assert produce(tmp_path, roots, drive) == [(H, "v2")]
    d = label(tmp_path, 2)
    assert d["rule_version"] == "r3" and d["supersedes"]["file"].startswith(f"eligibility_{H}_v1")
    up = get(items(tmp_path, roots, use="trades_tape_main"), W, "UP")
    assert up["state"] == "eligible" and up["statement"] == "checked_misses_within_1pct_main" \
        and up["label_version"] == 2
    assert produce(tmp_path, roots, drive) == []                               # once


def test_190_a_within_statement_in_an_older_rule_label_makes_it_invalid(tmp_path, monkeypatch):
    roots, drive = world(tmp_path, chain=("MISSING", 1))
    monkeypatch.setattr(E, "RULE", "r2")                                       # a forged r2 label with the r3 rule
    produce(tmp_path, roots, drive)
    assert {x["state"] for x in items(tmp_path, roots, use="trades_tape_main")} == {"invalid"}
