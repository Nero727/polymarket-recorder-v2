"""Tests of eligibility.py and rv4_research.py, part 1: book_m (DESIGN_RESEARCH_READY.md C1-C5, E1-E4; QMS #139r2).

A fixture session with three hours of pm chunks for one market, its validation result and segments file, coverage
files, the day seal and a Drive md5 listing.  Run: python -m pytest -q test_eligibility_research.py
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


ENVS = [  # (o, t offset from W, payload)
    (0, -70, ev_book(DN)), (1, -60, ev_book(UP)), (2, -30, ev_pc(UP)), (3, 10, ev_pc(UP)),
    (4, 20, [ev_pc(DN), ev_pc(UP)]), (5, 30, ev_book(UP)), (6, 40, ev_pc(UP)), (7, 50, ev_pc(UP)),
    (8, 60, ev_pc(UP)), (9, 70, ev_book(UP)), (10, 80, ev_pc(UP)), (11, 90, ev_pc(UP)), (12, 100, ev_pc(UP, DN)),
    (13, 1000, ev_pc(UP)),
]
SEGS = [
    {"asset": UP, "start": (1, 0), "end": (5, 0), "end_reason": "rebase"},
    {"asset": UP, "start": (5, 0), "end": (7, 0), "end_reason": "venue_best_disagrees"},
    {"asset": UP, "start": (9, 0), "end": (12, -1), "end_reason": "loss: overflow", "onset": 10},
    {"asset": DN, "start": (0, 0), "end": (13, None), "end_reason": "end_of_view"},
]


def tof(o):
    return W + next(dt for oo, dt, _ in ENVS if oo == o)


def world(tmp, quarantined_up=(), cov_status="ok", seal_status="complete"):
    roots = {k: tmp / k for k in ("seg", "cov", "raw", "seals")}
    for p in roots.values():
        p.mkdir(parents=True, exist_ok=True)
    sd = roots["raw"] / f"session_{SID}"
    sd.mkdir()
    chunks = []
    for hh, lo, hi in ((E.hname(H0 - 3600), -10 ** 9, 0), (H, 0, 3600), (E.hname(H0 + 3600), 3600, 10 ** 9)):
        lines = [json.dumps({"v": "raw1", "s": SID, "st": "pm", "f": FEED, "e": 1, "o": o, "t": W + dt, "m": m(W + dt),
                             "k": "msg", "pt": "text", "p": json.dumps(p)}, separators=(",", ":"))
                 for o, dt, p in ENVS if lo <= (W + dt) - H0 < hi]
        f = sd / f"pm_{SID}_{hh}_001.jsonl.gz"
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
    wins = [{"window_ts": W, "status": "validated", "qualified": True, "slug": SLUG, "cid": "0xabc",
             "mapped": {"m0": m(W), "m1": m(W + 900)},
             "legs": [{"leg": "UP", "asset": UP, "quarantined_epochs": list(quarantined_up), "admitted_ns": 1},
                      {"leg": "DN", "asset": DN, "quarantined_epochs": [], "admitted_ns": 1}]}]
    wins += [{"window_ts": W + k * 900, "status": "unvalidated", "reason": "not inside the view"} for k in (1, 2, 3)]
    (ss / f"segments_{SID}_{H}.json").write_text(json.dumps({
        "session": SID, "hour": H, "inputs": chunks, "windows": wins,
        "segments_file": {"file": sf.name, "sha256": hashlib.sha256(sf.read_bytes()).hexdigest()}}))
    for hh in (E.hname(H0 - 3600), H):
        (roots["cov"] / f"coverage_dev_{hh}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {
            "status": cov_status, "problems": []}}}))
    seal = roots["seals"] / f"{H[:8]}.json"
    seal.write_text(json.dumps({"day": H[:8], "sessions": {SID: {"status": seal_status, "chunks": [
        {"stream": "pm", "hour": H, "gz": "x"}]}}}))
    drive = {seal.name: hashlib.md5(seal.read_bytes()).hexdigest()}
    return roots, drive


def store(roots, drive):
    return E.Store(roots["seg"], roots["cov"], roots["raw"], roots["seals"], drive)


@pytest.fixture(autouse=True)
def since(monkeypatch):
    monkeypatch.setattr(E, "SINCE", H)


def produce(tmp, roots, drive, now=NOW):
    return E.run(tmp / "labels", store(roots, drive), now=now)


def label(tmp, k=1):
    return json.loads((tmp / "labels" / f"eligibility_{H}_v{k}.json").read_text())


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
    v1 = tmp_path / "labels" / f"eligibility_{H}_v1.json"
    assert label(tmp_path, 2)["supersedes"] == {"file": v1.name, "sha256": hashlib.sha256(v1.read_bytes()).hexdigest()}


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
    for p in (roots["raw"] / f"session_{SID}").glob(f"pm_{SID}_{E.hname(H0 - 3600)}_*"):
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

