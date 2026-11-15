"""Tests of the soak tools (DESIGN_SOAK.md E1/E2; QMS #182 R1-R7; the capture amendment of #182d): soak_check.py on a
fixture tree, soak_declare.py's measurements and E0 state, soak_identity.py, soak_sampler.py.
Run: python -m pytest -q test_soak.py
"""
import calendar
import json
import sys
import time
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import soak_check as C  # noqa: E402
import soak_declare as SD  # noqa: E402
import soak_identity as SI  # noqa: E402
import soak_sampler as SS  # noqa: E402

D = "20261105"
T0 = calendar.timegm(time.strptime(D, "%Y%m%d"))
H0 = time.strftime("%Y%m%d%H", time.gmtime(T0))
SID, NEW, AUX, AUXNEW = "1793567054_06dca8d3", "1793600000_bbbb0001", "1793600000_aaaa0001", "1793600000_aaaa0002"
LATE = T0 + 30 * 3600


def hname(t):
    return time.strftime("%Y%m%d%H", time.gmtime(t))


def decl(hours=1, items=None):
    hs = [hname(T0 + 3600 * k) for k in range(hours)]
    return {"t0": T0, "expected": {"hours": {"dev": hs, "second": hs}}, "criteria": SD.CRITERIA,
            "configuration": {"identity": "ID", "items": items or {"code:rv4_quality/coverage.py": "a"}}}


def ws_ok(max_b=200 << 20, cap_b=600 << 20, **kw):
    """A launched stage's working-set record (#183) that passes unless changed."""
    return {"metric": "ws_proxy_v1", "scope": "rv4-seg-x.scope", "launched": True, "launch_id": "L", "cap_b": cap_b,
            "poll_s": 2.0, "polls": 10, "samples": 9, "first_t": T0 + 1, "last_t": T0 + 20, "max_b": max_b,
            "events": {"low": 0, "high": 0, "max": 3, "oom": 0, "oom_kill": 0}, "events_terminal": False, **kw}


def write(p: Path, doc):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(doc))


def ws(lo, hi, gaps=()):
    """A websocket feed's timeline: connected over [lo, hi) except the given (a, b, state) spans."""
    tl, t = [], lo
    for a, b, st in sorted(gaps):
        if a > t:
            tl.append([t, a, "connected"])
        tl.append([a, b, st])
        t = b
    if t < hi:
        tl.append([t, hi, "connected"])
    return {"timeline": tl, "epochs": {}}


def acq(ts):
    return {"timeline": "no state evidence", "epochs": {"1": {"records": [{"kind": "poll", "t": t} for t in ts]}}}


def market(w, hits=1, registered=1):
    return {"window_ts": w, "registered": registered, "absent_window_census": [],
            "registry": [{"slug": "btc-updown-15m-%d" % w}] * hits}


def hour_doc(ns, lo, sessions, markets):
    return {"namespace": ns, "hour": hname(lo), "registry": {"file": "market_registry.json", "sha256": "x"},
            "sessions": sessions, "markets": markets}


def dev_feeds(lo, hi, overrides=None):
    feeds = {f: ws(lo, hi) for f in ("BIN", "BIN_TRADE", "CB", "POLYBOLT")}
    for f, g in (("BOOK", 10), ("clob", 60), ("clob_markets", 60), ("gamma", 60), ("ledger", 600)):
        feeds[f] = acq(list(range(int(lo), int(hi) + 1, g)))
    for w in range(int(lo), int(hi), 900):
        feeds["PM:btc-updown-15m-%d" % w] = ws(w, w + 900)
    feeds.update(overrides or {})
    return feeds


def full_dev(lo, hi, overrides=None):
    return hour_doc("dev", lo, {f"session_{SID}": {"status": "ok", "absent_windows": [],
                                                   "feeds": dev_feeds(lo, hi, overrides)}},
                    [market(w) for w in range(int(lo), int(hi), 900)])


def full_second(lo, hi, overrides=None):
    feeds = {"BIN_TRADE": ws(lo, hi),
             **{"PMB:btc-updown-15m-%d" % w: ws(w, w + 900) for w in range(int(lo), int(hi), 900)}}
    feeds.update(overrides or {})
    return hour_doc("second", lo, {f"session_{AUX}": {"status": "ok", "absent_windows": [], "feeds": feeds}},
                    [market(w) for w in range(int(lo), int(hi), 900)])


def dev_cb(lo, *spans):
    return full_dev(lo, lo + 3600, {"CB": ws(lo, lo + 3600, list(spans))})


@pytest.fixture
def P(tmp_path):
    p = C.Paths(str(tmp_path))
    for t in (T0 - 3600, T0, T0 + 3600):
        write(p.cov / f"coverage_dev_{hname(t)}.json", full_dev(t, t + 3600))
        write(p.cov / f"coverage_second_{hname(t)}.json", full_second(t, t + 3600))
    return p


def cap(p, now=LATE, hours=1):
    return C.check_capture(p, decl(hours), D, now)


def bad_of(r, ns="dev", H=None):
    return r["detail"]["hours"][f"{ns}/{H or H0}"]["uncovered"]


# ---------------------------------------------------------------- capture (#182d)
def test_a_clean_hour_passes(P):
    r = cap(P)
    assert r["status"] == "pass", json.dumps(r["detail"])[:600]
    assert r["evidence"] and all(e["sha256"] for e in r["evidence"])


def test_a_short_resumed_disconnect_is_a_reconnect(P):
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (T0 + 100, T0 + 102, "disconnected")))
    r = cap(P)
    assert r["status"] == "pass" and r["detail"]["exposure_by_feed"]["dev/CB"]["reconnect"]["count"] == 1


@pytest.mark.parametrize("spans", [[(100, 140, "disconnected")], [(100, 102, "unknown")],
                                   [(100, 102, "disconnected"), (102, 105, "unknown")]])
def test_long_unknown_or_mixed_spans_are_faults(P, spans):
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, *[(T0 + a, T0 + b, s) for a, b, s in spans]))
    assert cap(P)["status"] == "fail"


def test_spans_are_maximal_across_hours(P):
    b = T0 + 3600
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (b - 20, b, "disconnected")))
    write(P.cov / f"coverage_dev_{hname(b)}.json", dev_cb(b, (b, b + 20, "disconnected")))
    r = cap(P)
    assert r["status"] == "fail" and bad_of(r)[0]["s"] == 40


def test_a_reconnect_needs_evidenced_resumption(P):
    b = T0 + 3600
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (b - 10, b, "disconnected")))
    (P.cov / f"coverage_dev_{hname(b)}.json").unlink()
    assert cap(P, now=b + 3600)["status"] == "pending"
    assert cap(P, now=b + 9 * 3600)["status"] == "fail"


# ---------------------------------------------------------------- R3: the terminal exception
def term(P, gap, extra_session=False):
    w = T0
    doc = full_dev(T0, T0 + 3600, {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, gap)})
    if extra_session:
        doc["sessions"]["session_1_aa"] = {"status": "input_incomplete", "absent_windows": [], "feeds": {}}
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    return cap(P)


def test_r3_terminal_unknown_exposure_only_with_evidence_in_an_intact_verified_window(P):
    r = term(P, [(T0 + 885, T0 + 900, "unknown")])
    assert r["status"] == "pass"
    assert r["detail"]["exposure_by_feed"]["dev/market"]["terminal_unknown_exposure"]["count"] == 1
    assert term(P, [(T0 + 400, T0 + 415, "unknown")])["status"] == "fail"            # mid-window
    assert term(P, [(T0 + 860, T0 + 900, "unknown")])["status"] == "fail"            # over 30 s
    assert term(P, [(T0 + 885, T0 + 900, "disconnected")])["status"] == "fail"       # disconnected, not resumed
    assert term(P, [(T0 + 885, T0 + 900, "unknown")], extra_session=True)["status"] == "fail"   # hour not intact
    w = T0                                                                        # no evidence at all over the span
    doc = full_dev(T0, T0 + 3600, {"PM:btc-updown-15m-%d" % w: {"timeline": [[w, w + 885, "connected"]], "epochs": {}}})
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert cap(P)["status"] == "fail"
    assert SD.CRITERIA["exposure_tolerance_s"] == 30 and "terminal_unknown_exposure" in SD.CRITERIA["capture_classes"]


def test_a_session_unknown_before_it_existed_is_no_evidence(P):
    """11-02 06:00 (real): the old aux session's 0.14 s pure disconnect inside a window; the session started at 06:07
    marks the window `unknown` from 06:00.  Only states inside a session's lifetime label a hole."""
    w = T0
    old = dev_feeds(T0, T0 + 3600, {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, [(w + 32.9, w + 33.1, "disconnected")])})
    new = {"PM:btc-updown-15m-%d" % w: {"timeline": [[w, w + 437, "unknown"]], "epochs": {}}}
    doc = hour_doc("dev", T0, {f"session_{SID}": {"status": "ok", "absent_windows": [], "feeds": old},
                               f"session_{NEW}": {"status": "ok", "absent_windows": [], "feeds": new}},
                   [market(x) for x in range(T0, T0 + 3600, 900)])
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert cap(P)["status"] == "fail"                                   # no lifetimes known: mixed, fails closed
    write(P.raw / "dev" / f"session_{SID}" / "session_manifest.json", {"anchor_wall": T0 - 86400})
    write(P.raw / "dev" / f"session_{NEW}" / "session_manifest.json", {"anchor_wall": w + 435})
    r = cap(P)
    assert r["status"] == "pass", json.dumps(bad_of(r))[:400]
    assert r["detail"]["exposure_by_feed"]["dev/market"]["reconnect"]["count"] == 1
    old["PM:btc-updown-15m-%d" % w] = {"timeline": [[w, w + 32.9, "connected"], [w + 33.1, w + 900, "connected"]],
                                      "epochs": {}}                     # the old session has no evidence of the hole
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert any("no_evidence" in b.get("states", []) for b in bad_of(cap(P)))


# ---------------------------------------------------------------- R1: structure from independent evidence
def test_r1_markets_registry_and_identity(P):
    doc = full_dev(T0, T0 + 3600)
    del doc["markets"]
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert sum("no single market entry" in b.get("why", "") for b in bad_of(cap(P))) == 4
    doc = full_dev(T0, T0 + 3600)
    doc["markets"] = doc["markets"][:3]                                          # one of four deleted
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert cap(P)["status"] == "fail"
    doc = full_dev(T0, T0 + 3600)
    doc["markets"][2] = market(T0 + 1800, hits=2)                                # ambiguous registration
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert any("registry hit" in b.get("why", "") for b in bad_of(cap(P)))
    doc = full_dev(T0, T0 + 3600)
    doc["registry"] = "missing or unreadable"
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert any("registry missing" in b.get("why", "") for b in bad_of(cap(P)))
    doc = full_dev(T0, T0 + 3600)
    doc["hour"] = hname(T0 + 3600)                                               # another hour's file
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert any("not this namespace and hour" in b.get("why", "") for b in bad_of(cap(P)))


def test_r1_a_session_intersecting_the_hour_by_its_manifest_needs_coverage(P):
    man9 = P.raw / "dev" / "session_9_ab" / "session_manifest.json"
    write(man9, {"anchor_wall": T0 - 7200, "stopped_wall": T0 + 600})
    r = cap(P)
    assert any(b.get("session") == "session_9_ab" for b in bad_of(r))
    write(P.raw / "dev" / "session_9_ab" / "session_manifest.json", {"anchor_wall": T0 - 7200, "stopped_wall": T0 + 30})
    assert not any(b.get("session") == "session_9_ab" for b in bad_of(cap(P)))      # under 60 s inside the hour


# ---------------------------------------------------------------- R2: the waiver bound to the actual restart
def restart_world(P, op_extra=None, new_span_from=90, stop_cmd=0, new_start=4, new_owner=NEW, issued=0):
    """issued: the operation's stop_issued stage time relative to a (#190: the waiver's lower bound; None: absent)."""
    a = T0 + 600
    old = dev_feeds(T0, T0 + 3600, {"CB": {"timeline": [[T0, a + 1, "connected"], [a + 1, T0 + 3600, "disconnected"]],
                                          "epochs": {}}})
    new = {"CB": {"timeline": [[T0, a + new_span_from, "unknown"], [a + new_span_from, T0 + 3600, "connected"]],
                  "epochs": {}}}
    doc = hour_doc("dev", T0, {f"session_{SID}": {"status": "ok", "absent_windows": [], "feeds": old},
                               f"session_{new_owner}": {"status": "ok", "absent_windows": [], "feeds": new}},
                   [market(w) for w in range(T0, T0 + 3600, 900)])
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": True, "stop_command_t": a + stop_cmd,
                                                             "stopped_t": a + 3})
    op = {"namespace": "dev", "old_session": SID, "mode": "restart", "start_rc": 0, "new_session": NEW,
          "start_reference": a + new_start,
          "stages": [{"stage": "stop_issued", **({"t": a + issued} if issued is not None else {})},
                     {"stage": "stopped"}, {"stage": "started"}]}
    op.update(op_extra or {})
    write(P.stopev / "operations" / "1.json", op)
    return cap(P)


def test_r2_the_waiver_needs_the_actual_planned_restart_and_its_own_boundaries(P):
    r = restart_world(P)
    assert r["status"] == "pass", json.dumps(bad_of(r))[:400]
    assert r["detail"]["exposure_by_feed"]["dev/CB"]["planned_restart"]["count"] == 1
    assert restart_world(P, {"stages": [{"stage": "precheck_failed"}]})["status"] == "fail"   # precheck only
    assert restart_world(P, {"mode": "stop"})["status"] == "fail"                             # a stop operation
    assert restart_world(P, new_start=95)["status"] == "fail"           # the hole ends before the new lifecycle
    assert restart_world(P, issued=2)["status"] == "fail"               # the hole starts before the issue record
    assert restart_world(P, new_owner="1793600000_cccc0009")["status"] == "fail"   # not the new session's span
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": False, "stop_command_t": T0 + 600,
                                                             "stopped_t": T0 + 603})
    assert cap(P)["status"] == "fail"                                   # G failed


def test_r2_a_watch_restart_is_planned_only_with_its_resolved_pair(P):
    rs = lambda: C.restarts(P, "second")                                # noqa: E731
    write(P.stops / "second" / f"session_{AUX}" / "gate.json", {"pass": True, "stop_command_t": 1, "stopped_t": 2})
    assert rs()[0]["planned"] is False
    (P.health).mkdir(parents=True, exist_ok=True)
    (P.health / "aux_interruptions.jsonl").write_text(
        json.dumps({"kind": "planned", "id": "planned-1", "old_session": f"session_{AUX}", "restart_rc": 0,
                    "active_t": 3}) + "\n")
    assert rs()[0]["planned"] is False                                  # no resolved record yet
    with open(P.health / "aux_interruptions.jsonl", "a") as fh:
        fh.write(json.dumps({"kind": "resolved", "of": "planned", "id": "planned-1", "old_session": f"session_{AUX}",
                             "new_session": f"session_{AUXNEW}"}) + "\n")
    r = rs()[0]
    assert r["planned"] and r["new_session"] == AUXNEW and r["new_start_t"] == 3


def test_r2_inactivity_is_exempt_only_for_the_restarted_unit(P):
    write(P.stops / "second" / f"session_{AUX}" / "gate.json", {"pass": True, "stop_command_t": T0 + 600,
                                                                "stopped_t": T0 + 603})
    write(P.stopev / "operations" / "2.json", {"namespace": "second", "old_session": AUX, "mode": "restart",
                                               "start_rc": 0, "new_session": AUXNEW, "start_reference": T0 + 604,
                                               "stages": [{"stage": "stop_issued"}, {"stage": "started"}]})
    rows = [{"t": T0 + 60 * k, "units": {"recorder_v4": {"active": "active"}, "recorder_v4_aux": {"active": "active"}}}
            for k in range(1440)]
    rows[10]["units"]["recorder_v4_aux"]["active"] = "deactivating"     # the aux, inside its own restart: exempt
    P.samples.mkdir(parents=True, exist_ok=True)
    (P.samples / f"samples_{D}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_stops(P, decl(), D, T0 + 86400 + 7200)["status"] == "pass"
    rows[10]["units"]["recorder_v4"]["active"] = "inactive"             # the main, during the aux's restart: a fault
    (P.samples / f"samples_{D}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_stops(P, decl(), D, T0 + 86400 + 7200)["status"] == "fail"


# ---------------------------------------------------------------- R4: durable evidence
def test_r4_a_bad_peak_only_in_the_rotation_stays_visible(P):
    P.seg.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0 + 99))
    (P.seg / "decisions.1.jsonl").write_text(
        json.dumps({"utc": stamp, "stage": "segments_launch", "attempt": "x", "scope": "rv4-seg-x.scope"}) + "\n"
        + json.dumps({"utc": stamp, "stage": "segments", "attempt": "x", "cap_mib": 600,
                      "ws": ws_ok(max_b=600 << 20, first_t=T0 + 99, last_t=T0 + 120)}) + "\n")
    r = C.check_pipeline(P, decl(), D, LATE)
    assert r["status"] == "fail" and any("reached the cap" in b["why"] for b in r["detail"]["bad"])


def test_r4_no_verified_journal_is_never_zero_ooms(P):
    r = C.check_pipeline(P, decl(), D, T0 + 2 * 86400)
    assert r["status"] != "pass"
    r = C.check_pipeline(P, decl(), D, T0 + 4 * 86400)
    assert any("no verified daily journal" in b["why"] for b in r["detail"]["bad"])


def test_r4_sampler_daily_retries_a_failed_journal_and_copies_the_real_rotation(tmp_path):
    out, seg = tmp_path / "out", tmp_path / "seg"
    seg.mkdir()
    (seg / "decisions.jsonl").write_text('{"a": 1}\n')
    (seg / "decisions.1.jsonl").write_text('{"b": 2}\n')
    t = T0 + 5 * 3600
    D0 = time.strftime("%Y%m%d", time.gmtime(T0 - 86400))
    kw = dict(decisions=seg / "decisions.jsonl", sync_log=tmp_path / "x", stage3=tmp_path / "s3",
              service_check=tmp_path / "x")
    assert SS.daily(out, None, T0 + 3600, proc=lambda a: (0, "", ""), **kw) is None          # not due
    assert SS.daily(out, None, t, proc=lambda a: (1, "", "Failed to open journal"), **kw) is None
    assert not (out / "daily" / D0 / "done").exists() and (out / "daily" / D0 / "journal_error.txt").exists()
    assert SS.daily(out, None, t + 60, proc=lambda a: (1, "", ""), **kw) == D0                # verified empty
    assert (out / "daily" / D0 / "decisions.1.jsonl").read_text() == '{"b": 2}\n'
    assert SS.daily(out, None, t + 120, proc=lambda a: (0, "", ""), **kw) is None             # once


def test_r4_m_index_attention_is_carried_forward(P):
    write(P.samples / "mindex_status" / "status_20261104T120000Z.json",
          {"needs_attention": [{"manifest": "dev/x", "reason": "new"}]})
    r = C.check_index(P, decl(), D, LATE)
    assert r["status"] == "fail" and "beyond the declared" in json.dumps(r["detail"])


def test_r4_uploads_replay_from_the_saved_log(P):
    nxt = time.strftime("%Y-%m-%d", time.gmtime(T0 + 86400))
    d = P.samples / "daily" / time.strftime("%Y%m%d", time.gmtime(T0 + 86400))
    d.mkdir(parents=True)
    (d / "sync_rv4raw.log").write_text(f"[{nxt} 00:35:01 UTC] rv4raw sync START\n"
                                       "  md5 check: 10 files, missing on Drive 0, different 0 (rclone check exit 0)\n"
                                       "  md5 check: 5 files, missing on Drive 0, different 0 (rclone check exit 0)\n"
                                       f"[{nxt} 00:50:00 UTC] rv4raw sync DONE\n")
    write(d / "stage3" / "remote_rebuild_x.json", {"supervised_at": T0 + 86400 + 8100, "result": "pass"})
    r = C.check_uploads(P, D, T0 + 2 * 86400)                          # the live log and results are gone
    assert r["status"] == "pass" and len(r["evidence"]) == 2


# ---------------------------------------------------------------- R5: union completeness
def decl_union(**kw):
    """A declaration made before #190: its criteria still declare union obligations."""
    d = decl(**kw)
    d["criteria"] = json.loads(json.dumps(SD.CRITERIA))
    d["criteria"]["f3"]["union_by_s_after_session_close"] = 86400
    return d


def test_r5_every_hour_of_a_closed_session_needs_its_union_result(P):
    write(P.raw / "dev" / f"session_{SID}" / "session_manifest.json",
          {"anchor_wall": T0 - 3600, "stopped_wall": T0 + 1800})
    r = C.check_pipeline(P, decl_union(), D, T0 + 1800 + 3600)
    assert r["status"] != "pass"
    r = C.check_pipeline(P, decl_union(), D, T0 + 1800 + 86400 + 60)
    assert any("no complete union result" in b.get("why", "") and "(no union file)" in b["why"]
               for b in r["detail"]["bad"])
    r = C.check_pipeline(P, decl(), D, T0 + 1800 + 86400 + 60)       # #190: the current criteria owe no union result
    assert not any("union" in str(b) for b in r["detail"]["bad"])
    assert "union_by_s_after_session_close" not in SD.CRITERIA["f3"]


# ---------------------------------------------------------------- R6: identity
def test_r6_only_a_typed_disposition_of_a_quality_tool_change_may_continue(P):
    items0 = {"code:rv4_quality/coverage.py": "a", "code:rv4/recorder_v4_proposed.py": "r"}
    d = decl(items=items0)
    write(P.identity / f"identity_{D}T010000Z.json", {"t": T0 + 3600, "identity": "Q",
                                                      "items": {**items0, "code:rv4_quality/coverage.py": "b"}})
    assert C.check_identity(P, d, D, LATE)["status"] == "fail"           # no disposition
    write(P.soak / "deviations.json", {"Q": None})
    assert C.check_identity(P, d, D, LATE)["status"] == "fail"           # a null disposition
    write(P.soak / "deviations.json", {"Q": {"disposition": "quality_tool_reviewed", "review": "QMS #190"}})
    assert C.check_identity(P, d, D, LATE)["status"] == "pass"
    write(P.identity / f"identity_{D}T020000Z.json", {"t": T0 + 7200, "identity": "R",
                                                      "items": {**items0, "code:rv4/recorder_v4_proposed.py": "s"}})
    write(P.soak / "deviations.json", {"Q": {"disposition": "quality_tool_reviewed", "review": "QMS #190"},
                                       "R": {"disposition": "quality_tool_reviewed", "review": "QMS #191"}})
    r = C.check_identity(P, d, D, LATE)
    assert r["status"] == "fail" and r["class"] == "recorder_or_data" and r["detail"]["fatal"]


# ---------------------------------------------------------------- R7: E0 state
def test_r7_e0_needs_no_unresolved_rollback_and_the_live_rev7(tmp_path):
    e0, rv4, sb, raw = tmp_path / "e0", tmp_path / "rv4", tmp_path / "sb", tmp_path / "raw"
    (e0 / "rollbacks" / "1").mkdir(parents=True)
    (e0 / "done").write_text("x")
    rv4.mkdir()
    (rv4 / "a.py").write_text("a")
    import hashlib
    (rv4 / "SHA256SUMS").write_text(hashlib.sha256(b"a").hexdigest() + " *a.py\n")
    sums = hashlib.sha256((rv4 / "SHA256SUMS").read_bytes()).hexdigest()
    sb.mkdir()
    (sb / "session_boot_20261105.jsonl").write_text(json.dumps(
        {"units": {"recorder_v4": {"status": "observed", "sessions": [f"dev/session_{NEW}"]}}}) + "\n")
    write(raw / "dev" / f"session_{NEW}" / "session_manifest.json", {"sources_sha256": {"r": "7"}})
    st = lambda: SD.e0_state(e0, rv4, sb, raw, lock=None, rv4_sums=sums, rev7={"r": "7"})   # noqa: E731
    assert not st()["ok"] and st()["unresolved_attempts"] == ["1"]
    (e0 / "rollbacks" / "1" / "nostop").write_text("x")
    assert st()["ok"]
    (rv4 / "a.py").write_text("b")
    assert not st()["ok"]                                                # not rev 7 anymore
    (rv4 / "a.py").write_text("a")
    (e0 / "rolled_back.ok").write_text("x")
    assert not st()["ok"]


# ---------------------------------------------------------------- the day and other criteria
def test_failures_stay_failed_and_keep_their_history(P):
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (T0 + 100, T0 + 200, "unknown")))
    C.check_day(P, decl(), D, LATE)
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, T0 + 3600))
    d2 = C.check_day(P, decl(), D, LATE + 3600)
    c = d2["criteria"]["capture"]
    assert c["status"] == "fail" and c["later_status"] == "pass" and len(c["history"]) == 1
    d3 = C.check_day(P, decl(), D, LATE + 7200)
    assert len(d3["criteria"]["capture"]["history"]) == 2 and d3["s5"]["recorder_or_data_faults"] == ["capture"]


def test_resources_from_minute_samples(P):
    rows = [{"t": T0 + 60 * k, "free_b": 20_000_000_000, "mem_available_mib": 900,
             "units": {"recorder_v4": {"active": "active", "headroom_mib": 400}}} for k in range(1440)]
    P.samples.mkdir(parents=True, exist_ok=True)
    f = P.samples / f"samples_{D}.jsonl"
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_resources(P, decl(), D, T0 + 86400 + 60)["status"] == "pass"
    rows[500]["units"]["recorder_v4"]["headroom_mib"] = 30
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_resources(P, decl(), D, T0 + 86400 + 60)["status"] == "fail"
    rows[500]["units"]["recorder_v4"]["headroom_mib"] = 400
    rows[700]["free_b"] = 7_999_999_999                                    # 1 B inside the 2 GB margin (#186)
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    r = C.check_resources(P, decl(), D, T0 + 86400 + 60)
    assert r["status"] == "fail" and "margin above the aux guard" in json.dumps(r["detail"])
    rows[700]["free_b"] = 8_000_000_000                                    # exactly the margin passes
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_resources(P, decl(), D, T0 + 86400 + 60)["status"] == "pass"
    for bad_free in (None, "20000000000", 2.5e10, -1, True):                # #186r1 R2: unknown is never a pass
        rows[701]["free_b"] = bad_free
        f.write_text("".join(json.dumps(r) + "\n" for r in rows))
        r = C.check_resources(P, decl(), D, T0 + 86400 + 60)
        assert r["status"] == "fail" and "missing or invalid" in json.dumps(r["detail"]), bad_free
    del rows[701]["free_b"]                                                # missing
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_resources(P, decl(), D, T0 + 86400 + 60)["status"] == "fail"
    rows[701]["free_b"] = 20_000_000_000
    del rows[600:700]
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert "sampling gaps" in json.dumps(C.check_resources(P, decl(), D, T0 + 86400 + 60)["detail"])


def test_seals_and_health_allow_list(P):
    assert C.check_seals(P, D, T0 + 86400)["status"] == "pending"
    for ns in ("dev", "second"):
        write(P.seals / ns / f"{D}.json", {"status": "complete", "sessions": {}})
    assert C.check_seals(P, D, T0 + 86400 + 7200)["status"] == "pass"
    P.health.mkdir(parents=True, exist_ok=True)
    (P.health / "service_check.jsonl").write_text(json.dumps(
        {"t": T0 + 100, "warnings": ["m-index: 1 record(s) need attention",
                                     "expected_not_active: trades_sidecar.service"]}) + "\n")
    assert C.check_health(P, decl(), D, T0 + 86400 + 60)["status"] == "pass"
    (P.health / "service_check.jsonl").write_text(json.dumps(
        {"t": T0 + 100, "warnings": ["expected_not_active: recorder_v4_aux.service"]}) + "\n")
    assert C.check_health(P, decl(), D, T0 + 86400 + 60)["status"] == "fail"


def test_disk_margin_and_daily_upload(tmp_path):
    now = T0 + 12 * 3600                                                   # low at T0 + 86400 + 2100: 12.6 h ahead
    s = [{"t": now - 86400 + 60 * k, "free_b": 20_000_000_000} for k in range(1441)]
    for k in range(300, 330):                                              # a 1.2 GB temporary burst, freed again
        s[k]["free_b"] -= 1_200_000_000
    g = 2_000_000_000
    m = SD.disk_margin(s, now, 6_000_000_000, 2_600_000_000, g)            # 8.6 GB/day: 4.5 GB until the low
    assert m["burst_b"] == 1_200_000_000 and m["ok"]
    assert m["projected_low_free_b"] == pytest.approx(20e9 - 8.6e9 * (86400 + 2100 - 12 * 3600) / 86400 - 1.2e9)
    assert not SD.disk_margin(s, now, 20_000_000_000, 2_600_000_000, g)["ok"]   # a larger daily write: no margin
    assert not SD.disk_margin(s, now, None, 2_600_000_000, g)["ok"]               # unknown: never a pass
    assert not SD.disk_margin(s[:50], now, 6_000_000_000, 2_600_000_000, g)["ok"]


def legacy(d, name, t, size):
    """A legacy day file whose first record is at t, padded to size bytes."""
    head = json.dumps({"t": t}).encode() + b"\n"
    (d / name).write_bytes(head + b"x" * (size - len(head)))


def test_186r1_the_legacy_log_s_daily_size(tmp_path):
    d = tmp_path / "a"
    d.mkdir()
    noon = T0 + 12 * 3600
    legacy(d, f"recorder_1_{D}.jsonl", T0 + 1, 600)                          # a day split across two sessions
    legacy(d, f"recorder_2_{D}.jsonl", T0 + 8 * 3600, 600)
    (d / "recorder_0_20261103.jsonl.gz").write_bytes(b"x" * 9999)            # rotated files are not counted
    assert SD.legacy_day_b(d, noon) == pytest.approx(1200 * 86400 / (noon - T0 - 1), abs=1)   # 2400, not 1200
    legacy(d, "recorder_0_20261104.jsonl", T0 - 9 * 3600, 5000)              # an older day can only raise it
    assert SD.legacy_day_b(d, noon) == 5000
    assert SD.legacy_day_b(d, T0 + 3600) is None                              # before 02:00: unknown, not scaled
    e = tmp_path / "b"
    e.mkdir()
    legacy(e, f"recorder_3_{D}.jsonl", noon - 3600, 300)                     # a new start 1 h ago, nothing older
    assert SD.legacy_day_b(e, noon) is None and SD.legacy_day_b(tmp_path / "none", noon) is None
    s = [{"t": noon - 86400 + 60 * k, "free_b": 20_000_000_000} for k in range(1441)]
    assert not SD.disk_margin(s, noon, 6_000_000_000, SD.legacy_day_b(e, noon), 2_000_000_000)["ok"]   # unknown
    seals = tmp_path / "seals"
    for ns, n in (("dev", 3), ("second", 2)):
        write(seals / ns / "20261101.json", {"sessions": {"a": {"chunks": [{"gz_bytes": 10}] * n}}})
    assert SD.daily_upload_b(seals, ["20261101", "20261102"]) == 50


def test_identity_inventory_and_snapshots(tmp_path):
    root = tmp_path / "r"
    (root / "home/ubuntu/rv4").mkdir(parents=True)
    (root / "home/ubuntu/rv4/a.py").write_text("x")
    (root / "home/ubuntu/rv4/SHA256SUMS").write_text("0" * 64 + " *a.py\n")
    items = SI.inventory(root, run=lambda a: "TEXT")
    assert items["code:rv4/a.py"] and items["code:rv4_7b/SHA256SUMS"] is None
    d = tmp_path / "snap"
    assert SI.snapshot(d, items, 1000.0) and not SI.snapshot(d, items, 1060.0)
    assert SI.snapshot(d, {**items, "x": "y"}, 1120.0) and SI.snapshot(d, items, 1180.0)
    assert not SI.snapshot(d, items, 86399.0)                           # same UTC day, unchanged
    assert SI.snapshot(d, items, 86400.0 + 300) and not SI.snapshot(d, items, 86400.0 + 3900)   # each day its own


def test_sampler_headroom(tmp_path):
    cg = tmp_path / "cg" / "recorder_v4.service"
    cg.mkdir(parents=True)
    (cg / "memory.max").write_text("552599552\n")
    (cg / "memory.current").write_text("300000000\n")
    (cg / "memory.stat").write_text("anon 70000000\nfile 200000000\nkernel 7000000\nshmem 0\n")
    u = SS.unit_mem(tmp_path / "cg", "recorder_v4")
    assert u["nonreclaimable"] == 77_000_000 and u["headroom_mib"] == (552599552 - 77_000_000) // (1 << 20)
    assert SS.unit_mem(tmp_path / "cg", "absent") == {"present": False}


# ---------------------------------------------------------------- #182r1 R1: every member classified, explicitly
# The box's inventory on 2026-11-02 (113 members: 17 code:rv4/ and 19 code:rv4_7b/ files, shown by examples), plus the
# soak installation's own members.  Q: = code:rv4_quality/, P: = code:rv4prod/, %20 = a space.
MEMBERS_20261102 = """
code:rv4/SHA256SUMS code:rv4/recorder_v4_proposed.py code:rv4/reference_v3/recorder_v3_proposed.py
code:rv4_7b/rv4_aux.py code:rv4_7b/SHA256SUMS
code:gdrive/prune_csv.sh code:gdrive/rotate_and_upload.sh code:gdrive/sync_intraday.sh code:gdrive/sync_recorder.sh
code:gdrive/sync_rv4raw.sh code:gdrive/sync_task7.sh Q:bin_continuity.py Q:bin_delay_probe.py Q:bin_windows.py
Q:bin_windows_hourly.sh Q:chain_recovered.py Q:chunk_mindex.py Q:chunk_mindex_hourly.sh Q:continuity_hourly.sh
Q:convert_labels.py Q:coverage.py Q:coverage_hourly.sh Q:cpu_sampler.py Q:eligibility.py Q:eligibility_run.sh
Q:g10_bound.py Q:gate_day20261015.sh Q:health_upload.py Q:ntp_check.py Q:ntp_hourly.sh Q:pm_chain_check.py
Q:pm_chain_coverage.py Q:pm_chain_hourly.sh Q:pm_completeness.py Q:pmb_identity_probe.py Q:pmb_ref_hourly.sh
Q:pmb_ref_poc.py Q:pmb_stage3.sh Q:prune_rpc.py Q:prune_rpc.sh Q:restore_monthly.sh Q:restore_test.sh
Q:rollback_worker.sh Q:rv4_research.py Q:rv4_summary.py Q:segments.py Q:segments_hourly.sh Q:segments_unit.py
Q:service_check.py Q:session_boot.py Q:timing.py Q:timing_hourly.sh Q:union_windows.py Q:union_windows_hourly.sh
Q:worker_report.py P:aux_mem_watch.py P:health_chrony.sh P:legacy_prune.py P:memdiag.py P:pmb_ref.py
P:pmb_stage3.py P:restore_test.py P:rv4_seal.py P:rv4prod_watch.py P:session_boot.py P:stop_evidence.py
P:ws_lag_sampler.py code:venv%20pip%20freeze config:/etc/chrony/chrony.conf
config:/etc/needrestart/conf.d/rv4_recorders.conf config:/etc/recorder_v4.env config:cron.d/rv4-aux-mem-watch
config:cron.d/rv4-health-chrony config:cron.d/rv4-legacy-prune config:cron.d/rv4-session-boot
config:cron.d/rv4-stop-evidence config:crontab%20ubuntu config:systemctl%20cat%20recorder_v4.service
config:systemctl%20cat%20recorder_v4_aux.service config:systemctl%20cat%20rv4-wslag.service
config:systemctl%20cat%20rv4prod-watch.service config:systemctl%20cat%20rv4prod-watch.timer
P:soak_sampler.py P:soak_identity.py P:soak_declare.py P:soak_check.py P:restart_staggered.sh
config:cron.d/rv4-soak-sampler config:cron.d/rv4-soak-identity config:cron.d/rv4-soak-check
"""
MEMBERS = [m.replace("%20", " ").replace("Q:", "code:rv4_quality/", 1).replace("P:", "code:rv4prod/", 1)
           for m in MEMBERS_20261102.split()]
CONTROL = ["config:systemctl cat rv4prod-watch.service", "config:systemctl cat rv4prod-watch.timer",
           "code:rv4prod/aux_mem_watch.py", "config:cron.d/rv4-aux-mem-watch", "code:rv4prod/rv4prod_watch.py",
           "code:rv4prod/stop_evidence.py", "config:cron.d/rv4-stop-evidence", "code:rv4prod/restart_staggered.sh"]
RETENTION = ["config:crontab ubuntu", "config:cron.d/rv4-legacy-prune", "code:gdrive/sync_rv4raw.sh",
             "code:rv4_quality/prune_rpc.sh", "code:rv4_quality/pmb_ref_hourly.sh", "code:rv4prod/pmb_ref.py",
             "code:rv4_quality/rollback_worker.sh", "code:rv4_quality/convert_labels.py"]
# The reviewed class of every real member (#182r2 R1: coverage alone is not correctness).  Only these may continue
# after a reviewed change; each was checked for what it deletes or acts on.
EXPECTED_QUALITY = {
    *("code:rv4_quality/" + n for n in (
        "bin_continuity.py bin_delay_probe.py bin_windows.py bin_windows_hourly.sh chunk_mindex.py "
        "chunk_mindex_hourly.sh continuity_hourly.sh coverage.py coverage_hourly.sh cpu_sampler.py eligibility.py "
        "eligibility_run.sh g10_bound.py health_upload.py ntp_check.py ntp_hourly.sh pm_chain_check.py "
        "pm_chain_coverage.py pm_chain_hourly.sh pm_completeness.py pmb_identity_probe.py pmb_ref_poc.py "
        "rv4_research.py rv4_summary.py segments.py segments_hourly.sh segments_unit.py service_check.py "
        "session_boot.py timing.py timing_hourly.sh union_windows.py union_windows_hourly.sh "
        "worker_report.py").split()),
    *("code:rv4prod/" + n for n in ("health_chrony.sh memdiag.py session_boot.py soak_sampler.py soak_identity.py "
                                    "soak_declare.py soak_check.py").split()),
    *("config:cron.d/" + n for n in "rv4-health-chrony rv4-session-boot rv4-soak-sampler rv4-soak-identity "
                                    "rv4-soak-check".split())}
EXPECTED_RETENTION = {
    *("code:gdrive/" + n for n in ("prune_csv.sh rotate_and_upload.sh sync_intraday.sh sync_recorder.sh "
                                   "sync_rv4raw.sh sync_task7.sh").split()),
    *("code:rv4_quality/" + n for n in ("chain_recovered.py convert_labels.py gate_day20261015.sh pmb_ref_hourly.sh "
                                        "pmb_stage3.sh prune_rpc.py prune_rpc.sh restore_monthly.sh restore_test.sh "
                                        "rollback_worker.sh").split()),
    *("code:rv4prod/" + n for n in "legacy_prune.py pmb_ref.py pmb_stage3.py restore_test.py rv4_seal.py".split()),
    "config:cron.d/rv4-legacy-prune", "config:crontab ubuntu"}


def test_r1b_every_real_member_has_its_reviewed_class():
    assert len(set(MEMBERS)) == len(MEMBERS) == 5 + 77 + 8              # rv4 examples, the other 77, the soak's 8
    got = {m: C.classify_member(m) for m in MEMBERS}
    assert {m for m, c in got.items() if c == "quality_tool"} == EXPECTED_QUALITY
    assert {m for m, c in got.items() if c == "retention"} == EXPECTED_RETENTION
    assert {c for m, c in got.items() if m not in EXPECTED_QUALITY | EXPECTED_RETENTION} == {"recorder_unit_capture"}
    assert {C.classify_member(m) for m in CONTROL} == {"recorder_unit_capture"}
    assert {C.classify_member(m) for m in RETENTION} == {"retention"}
    assert C.classify_member("code:rv4_quality/coverage.py") == "quality_tool"
    assert C.classify_member("code:rv4_quality/new_tool.py") == "unclassified"
    assert C.classify_member("config:cron.d/rv4-new") == "unclassified"


@pytest.mark.parametrize("member", CONTROL + ["config:cron.d/rv4-legacy-prune", "config:crontab ubuntu",
                                              "code:rv4_quality/rollback_worker.sh",
                                              "code:rv4_quality/convert_labels.py",
                                              "code:rv4_quality/new_tool.py"])
def test_r1b_a_control_retention_or_unknown_change_fails_even_with_a_typed_disposition(P, member):
    items0 = {member: "a", "code:rv4_quality/coverage.py": "a"}
    write(P.identity / f"identity_{D}T010000Z.json",
          {"t": T0 + 3600, "identity": "Q", "items": {**items0, member: "b"}})
    write(P.soak / "deviations.json", {"Q": {"disposition": "quality_tool_reviewed", "review": "QMS #190"}})
    r = C.check_identity(P, decl(items=items0), D, LATE)
    assert r["status"] == "fail" and r["class"] == "recorder_or_data"
    write(P.identity / f"identity_{D}T010000Z.json", {"t": T0 + 3600, "identity": "Q",
                                                      "items": {**items0, "code:rv4_quality/coverage.py": "b"}})
    assert C.check_identity(P, decl(items=items0), D, LATE)["status"] == "pass"     # a genuine quality tool


# ---------------------------------------------------------------- #182r1 R2: the evidence of every deciding input
def read_ids(fn) -> dict:
    with C.reads() as r:
        out = fn()
    return out, {e["path"]: e["sha256"] for e in r.evidence()}


def test_r2_absent_and_unreadable_are_told_apart(tmp_path, monkeypatch):
    there, gone = tmp_path / "there.json", tmp_path / "gone.json"
    there.write_text("{}")
    real = Path.read_bytes
    monkeypatch.setattr(Path, "read_bytes", lambda self: (_ for _ in ()).throw(PermissionError(13, "denied"))
                        if self == there else real(self))
    _, e = read_ids(lambda: (C.jload(there), C.jload(gone)))
    assert e == {str(there): "unreadable: PermissionError", str(gone): None}


def test_r2_a_manifest_only_or_operation_only_change_changes_the_evidence(P):
    w = T0
    old = dev_feeds(T0, T0 + 3600, {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, [(w + 32.9, w + 33.1, "disconnected")])})
    new = {"PM:btc-updown-15m-%d" % w: {"timeline": [[w, w + 437, "unknown"]], "epochs": {}}}
    write(P.cov / f"coverage_dev_{H0}.json",
          hour_doc("dev", T0, {f"session_{SID}": {"status": "ok", "absent_windows": [], "feeds": old},
                               f"session_{NEW}": {"status": "ok", "absent_windows": [], "feeds": new}},
                   [market(x) for x in range(T0, T0 + 3600, 900)]))
    man = P.raw / "dev" / f"session_{NEW}" / "session_manifest.json"
    write(P.raw / "dev" / f"session_{SID}" / "session_manifest.json", {"anchor_wall": T0 - 86400})
    write(man, {"anchor_wall": w + 435})
    r1, e1 = read_ids(lambda: cap(P))
    write(man, {"anchor_wall": w})                                      # only the manifest changes ...
    r2, e2 = read_ids(lambda: cap(P))
    assert r1["status"] == "pass" and r2["status"] == "fail"           # ... and with it the attribution
    assert e1[str(man)] and e2[str(man)] and e1[str(man)] != e2[str(man)]
    assert any("session_boot" in k for k in e1)                         # the census input is recorded (absent here)
    restart_world(P)
    op = P.stopev / "operations" / "1.json"
    r3, e3 = read_ids(lambda: cap(P))
    write(op, {**json.loads(op.read_text()), "start_rc": 1})            # only the operation changes
    r4, e4 = read_ids(lambda: cap(P))
    assert r3["status"] == "pass" and r4["status"] == "fail" and e3[str(op)] != e4[str(op)]


def test_r2_index_and_union_name_their_inputs_and_history_keeps_them(P):
    sid = SID
    write(P.seals / "dev" / f"{D}.json", {"status": "complete", "sealed_at": T0 + 86400 + 600,
                                          "sessions": {sid: {"chunks": [{"stream": "pm", "hour": H0, "part": 0}]}}})
    led = P.mindex / ".ledger" / "dev" / f"session_{sid}" / f"pm_{H0}_000.json"
    ent = P.mindex / "dev" / f"session_{sid}" / f"pm_{H0}_000.json"
    write(led, {"state": "written"})
    write(ent, {"status": "ok", "indexed_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0 + 86400 + 900))})
    _, e = read_ids(lambda: C.check_index(P, decl(), D, LATE))
    assert e[str(led)] and e[str(ent)]
    man = P.raw / "dev" / f"session_{sid}" / "session_manifest.json"
    write(man, {"anchor_wall": T0 - 3600, "stopped_wall": T0 + 1800})
    _, e = read_ids(lambda: C.check_pipeline(P, decl_union(), D, T0 + 3 * 86400))
    assert e[str(man)] and str(P.union / f"session_{sid}" / f"union_{sid}_{H0}_v*.json") in e
    d1 = C.check_day(P, decl_union(), D, T0 + 3 * 86400)
    d2 = C.check_day(P, decl_union(), D, T0 + 3 * 86400 + 60)
    h = d2["criteria"]["pipeline"]["history"][0]
    assert d1["criteria"]["pipeline"]["status"] == "fail" and {x["path"] for x in h["evidence"]} >= {str(man)}


def test_r2_an_earlier_fatal_failure_stays_fatal(P):
    items0 = {"code:rv4/recorder_v4_proposed.py": "a", "code:rv4_quality/coverage.py": "a"}
    snap = P.identity / f"identity_{D}T010000Z.json"
    write(snap, {"t": T0 + 3600, "identity": "R", "items": {**items0, "code:rv4/recorder_v4_proposed.py": "b"}})
    assert C.check_day(P, decl(items=items0), D, LATE)["criteria"]["identity"]["class"] == "recorder_or_data"
    write(snap, {"t": T0 + 3600, "identity": "Q", "items": {**items0, "code:rv4_quality/coverage.py": "b"}})
    d = C.check_day(P, decl(items=items0), D, LATE + 60)                # now a quality-tool failure (no disposition)
    assert d["criteria"]["identity"]["class"] == "recorder_or_data" and "identity" in d["s5"]["recorder_or_data_faults"]


# ---------------------------------------------------------------- #182r1 R3: the declared acquisition bounds
def acq_world(P, last_old, first_new, new_owner=NEW, issued=0, stop_cmd=0):
    """BOOK split by a planned restart: issue record S + issued (#190; None: absent), journal stop S + stop_cmd,
    S = T0+600, stopped S+3, new start S+4; everything else whole."""
    S = T0 + 600
    old = dev_feeds(T0, T0 + 3600, {"BOOK": acq(list(range(T0, S + last_old + 1, 10)) if last_old % 10 == 0 else
                                                [*range(T0, S + last_old, 10), S + last_old])})
    newf = {"BOOK": acq(list(range(S + first_new, T0 + 3601, 10)))}
    write(P.cov / f"coverage_dev_{H0}.json",
          hour_doc("dev", T0, {f"session_{SID}": {"status": "ok", "absent_windows": [], "feeds": old},
                               f"session_{new_owner}": {"status": "ok", "absent_windows": [], "feeds": newf}},
                   [market(w) for w in range(T0, T0 + 3600, 900)]))
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": True, "stop_command_t": S + stop_cmd,
                                                             "stopped_t": S + 3})
    write(P.stopev / "operations" / "1.json",
          {"namespace": "dev", "old_session": SID, "mode": "restart", "start_rc": 0, "new_session": NEW,
           "start_reference": S + 4,
           "stages": [{"stage": "stop_issued", **({"t": S + issued} if issued is not None else {})},
                      {"stage": "started"}]})
    r = cap(P)
    return r["status"], r["detail"]["exposure_by_feed"].get("dev/BOOK", {})


def test_r3_acquisition_waiver_at_and_just_outside_the_declared_bounds(P):
    b = SD.CRITERIA["restart_waiver"]["acquisition_bounds_s"]
    assert b["BOOK"] == {"old_attempt_before_issue": 30, "new_attempt_after_new_start": 120}          # #190
    assert b["ledger"] == {"old_attempt_before_issue": 960, "new_attempt_after_new_start": 960}
    assert {k: v["old_attempt_before_issue"] for k, v in b.items()} == {"BOOK": 30, "clob": 120, "clob_markets": 120,
                                                                         "gamma": 120, "ledger": 960}
    assert "acquisition_bounds_s.old_attempt_before_issue before I" in SD.CRITERIA["restart_waiver"]["bound_to"]
    st, ex = acq_world(P, last_old=-30, first_new=4 + 120)              # both exactly at the bounds
    assert st == "pass" and ex["planned_restart"]["count"] == 1
    assert acq_world(P, last_old=-31, first_new=4 + 120)[0] == "fail"   # 31 s before the issue record
    assert acq_world(P, last_old=-30, first_new=4 + 121)[0] == "fail"   # 121 s after the new start
    assert acq_world(P, last_old=-30, first_new=4 + 60, new_owner="1793600000_cccc0009")[0] == "fail"   # not NEW's


# ---------------------------------------------------------------- #183: the working set and the OOM count
WSM = "ws_proxy_v1"


WSDEF = SD.CRITERIA["f3"]["working_set"]
CAPS_B = {k: v << 20 for k, v in SD.CRITERIA["f3"]["caps_in_force_mib"].items()}


def rec(stage="segments", attempt="x", t=T0 + 100, **ws):
    scope = ("rv4-g10-" if stage.startswith("g10") else "rv4-seg-") + attempt + ".scope"
    cap = CAPS_B["g10" if stage.startswith("g10") else "segments"]
    extra = {k: v for k, v in ws.items() if k != "ws"}
    w = None if ws.get("ws") is False else ws_ok(**{"scope": scope, "cap_b": cap, **extra})
    return {"utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t)), "stage": stage, "attempt": attempt,
            **({"ws": w} if w else {})}


@pytest.mark.parametrize("r, why", [
    (rec(ws=False), "no working-set evidence"),                                        # legacy, no ws
    (rec(stage="result", ws=False), "no working-set evidence"),                        # a result without ws
    (rec(metric="v0"), "not the declared"),
    ({**rec(), "attempt": "y"}, "of another launch"),                                  # copied from another attempt
    (rec(cap_b=900 << 20), "is not the declared"),                                     # an enlarged cap
    (rec(max_b=-1), "no valid working-set sample"),
    (rec(samples=0, max_b=None), "no valid working-set sample"),                       # a sub-poll launch
    (rec(first_t=T0 + 30, last_t=T0 + 20), "not ordered"),                             # reversed
    (rec(first_t=T0 - 4000, last_t=T0 + 20), "not ordered"),                           # an old sample
    (rec(stage="g10", max_b=800 << 20), "reached the cap"),                            # equality fails
    (rec(launched=None), "no record of this launch"),
])
def test_185_working_set_evidence_is_bound_to_its_own_launch(r, why):
    assert why in C.ws_problem(r, WSDEF, CAPS_B, T0 + 1)


def test_185_working_set_passes_for_its_own_launch_and_an_explicit_no_launch():
    assert C.ws_problem(rec(max_b=(600 << 20) - 1), WSDEF, CAPS_B, T0 + 1) is None
    assert C.ws_problem(rec(events_terminal=False, events=None), WSDEF, CAPS_B, T0 + 1) is None      # a vanished scope
    assert "without its launch record" in C.ws_problem(rec(), WSDEF, CAPS_B, None)
    assert "not ordered" in C.ws_problem(rec(), WSDEF, CAPS_B, T0 + 10)                # sampled before its launch
    nl = {**rec(stage="result"), "ws": {"metric": WSM, "scope": "rv4-seg-x.scope", "launched": False,
                                        "reason": "no stage ran"}}
    assert C.ws_problem(nl, WSDEF, CAPS_B, T0 + 1) is None
    nl["ws"].pop("reason")
    assert "without its reason" in C.ws_problem(nl, WSDEF, CAPS_B, T0 + 1)


def test_185_every_launch_needs_its_terminal_record(P):
    t = T0 + 100
    launch = lambda a, stage="segments_launch": {"utc": rec(t=t)["utc"], "stage": stage, "attempt": a,  # noqa: E731
                                                 "scope": f"rv4-seg-{a}.scope"}
    alive = {**rec(stage="segments_scope", attempt="b"), "outcome": "deferred_scope_alive"}
    rows = [launch("a"), rec(stage="result", attempt="a"),                            # launched and ended
            launch("b"), alive,                                                       # only a scope-alive record
            launch("c"),                                                              # its decision lost
            launch("d"), {**rec(stage="segments", attempt="d", samples=0, max_b=None), "outcome": "deferred"},
            launch("e"), rec(stage="result", attempt="e")]                            # d failed, e the retry
    out = C.launch_inventory(rows, T0, T0 + 86400, LATE, WSDEF)
    assert {x["scope"] for x in out if not x.get("pending")} == {"rv4-seg-b.scope", "rv4-seg-c.scope"}
    assert any("not confirmed empty" in x["why"] for x in out if x["scope"] == "rv4-seg-b.scope")
    g = [{"utc": rec(t=t)["utc"], "stage": "g10_launch", "attempt": "f", "scope": "rv4-g10-f.scope"},
         {**rec(stage="g10", attempt="f"), "outcome": "evidence"},
         {**rec(stage="g10_scope", attempt="f"), "outcome": "deferred_scope_alive"}]
    assert [x["scope"] for x in C.launch_inventory(g, T0, T0 + 86400, LATE, WSDEF)] == ["rv4-g10-f.scope"]
    early = C.launch_inventory(rows, T0, T0 + 86400, t + 600, WSDEF)                 # before the deadline
    assert {x["scope"] for x in early if not x.get("pending")} == {"rv4-seg-b.scope"}   # scope-alive: at once
    bad = [C.ws_problem(r, WSDEF, CAPS_B, T0 + 1) for r in rows if r["stage"] in C.STAGE_OF]
    assert bad.count(None) == 3 and any(b and "no valid" in b for b in bad)          # the retry does not cover d


def test_183_oom_kills_counted_once_per_scope_union_included_and_runtime_stops_listed(P):
    d = P.samples / "daily" / D
    d.mkdir(parents=True)
    (d / "done").write_text("{}")
    sc = "rv4-union-1793600000.scope"
    lines = [{"MESSAGE": f"{sc}: Failed with result 'oom-kill'.", "UNIT": sc},
             {"MESSAGE": "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/system.slice/" + sc + ",task=python3"},
             {"MESSAGE": "run-rabc.scope: Scope reached runtime time limit. Stopping.", "UNIT": "run-rabc.scope"}]
    (d / "journal.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
    P.seg.mkdir(parents=True, exist_ok=True)
    (P.seg / "decisions.jsonl").write_text(json.dumps(
        {"utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0 + 99)), "stage": "g10", "attempt": "a",
         "ws": ws_ok(scope="rv4-g10-a.scope", events={"oom": 1, "oom_kill": 1})}) + "\n")
    r = C.check_pipeline(P, decl(), D, LATE)
    kills = [b for b in r["detail"]["bad"] if "OOM kill" in b["why"]]
    assert {b["scope"] for b in kills} == {sc, "rv4-g10-a.scope"}
    assert [b["sources"] for b in kills if b["scope"] == sc] == [["kernel", "unit result"]]
    assert r["detail"]["runtime_limit_stops"][0]["unit"] == "run-rabc.scope"


# ---------------------------------------------------------------- #184r1: per-window dispositions
def seg_result(windows, t_lo, t_hi, g10="evidence used"):
    return {"g10": {"status": g10}, "windows": windows, "segments": {"view": {"t_lo": t_lo, "t_hi": t_hi}}}


def row(w, status="validated", reason=None):
    return {"window_ts": w, "status": status, **({"reason": reason} if reason else {})}


def restart_pipeline_world(P, warm=608, new_reason="not reported by segments", t_hi_new=None, planned=True,
                           w2_status="validated", ledger_at=None):
    """The main restarted at S = T0 + 600 (minute 10 of window T0): old SID stops at S + 3, NEW starts at S + 5;
    NEW's view starts `warm` s later (set by the ledger feed's first record)."""
    S, na = T0 + 600, T0 + 605
    tlo = na + warm
    write(P.raw / "dev" / f"session_{SID}" / "session_manifest.json",
          {"anchor_wall": T0 - 86400, "stopped_wall": S + 3})
    write(P.raw / "dev" / f"session_{NEW}" / "session_manifest.json", {"anchor_wall": na})
    P.sb.mkdir(parents=True, exist_ok=True)
    (P.sb / f"session_boot_{D}.jsonl").write_text(json.dumps(
        {"t": T0 + 700, "units": {"recorder_v4": {"status": "observed", "sessions": [f"dev/session_{NEW}"]}}}) + "\n")
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": True, "stop_command_t": S, "stopped_t": S + 3})
    if planned:
        write(P.stopev / "operations" / "1.json", {"namespace": "dev", "old_session": SID, "mode": "restart",
                                                   "start_rc": 0, "new_session": NEW, "start_reference": S + 4,
                                                   "stages": [{"stage": "stop_issued"}, {"stage": "started"}]})
    W = [T0 + 900 * k for k in range(4)]
    write(P.seg / f"session_{SID}" / f"segments_{SID}_{H0}.json",
          seg_result([row(W[0], "unvalidated", "not inside the view")], T0 - 3000, S + 2))
    write(P.seg / f"session_{NEW}" / f"segments_{NEW}_{H0}.json",
          seg_result([row(W[0], "unvalidated", "not reported by segments"), row(W[1], "unvalidated", new_reason),
                      row(W[2], w2_status), row(W[3])], tlo, t_hi_new or T0 + 7000))
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0 + 4000))
    P.seg.mkdir(parents=True, exist_ok=True)
    (P.seg / "decisions.jsonl").write_text("".join(json.dumps(
        {"utc": stamp, "stage": "result", "session": s, "hour": H0, "ws": ws_ok()}) + "\n" for s in (SID, NEW)))
    cov = full_dev(T0, T0 + 3600)
    cov["sessions"][f"session_{NEW}"] = {"status": "ok", "absent_windows": [],
                                         "feeds": {"ledger": acq([ledger_at or tlo]), "BOOK": acq([na + 4])}}
    write(P.cov / f"coverage_dev_{H0}.json", cov)
    return C.check_pipeline(P, decl(), D, LATE)


def windows_of(r):
    ex = {e["window"]: e["cause"] for e in r["detail"]["restart_exposure"]}
    bad = {b["window"] for b in r["detail"]["bad"] if b.get("why", "").startswith("not validated")}
    return ex, bad


def test_184_a_planned_restart_exempts_its_straddle_and_warm_up_windows_only(P):
    r = restart_pipeline_world(P)
    ex, bad = windows_of(r)
    assert ex == {T0: "straddle", T0 + 900: "warm-up"} and bad == set()
    assert r["detail"]["stats"]["windows"] == {"exempt": 2, "validated": 2}
    w = [e for e in r["detail"]["restart_exposure"] if e["cause"] == "warm-up"][0]
    assert w["set_by"] == ["ledger"] and w["warmup_s"] == 608 and w["restart_of"] == SID


@pytest.mark.parametrize("kw", [dict(warm=1021),                              # warm-up beyond the allowance
                                dict(new_reason="inventory incomplete"),      # an independent failure
                                dict(t_hi_new=T0 + 1500),                     # W + 930 > t_hi
                                dict(ledger_at=T0 + 5000)])                   # the view's start set by no feed
def test_184_a_warm_up_without_its_proven_cause_fails(P, kw):
    ex, bad = windows_of(restart_pipeline_world(P, **kw))
    assert T0 + 900 in bad and T0 + 900 not in ex and ex.get(T0) == "straddle"


def test_184_no_planned_restart_no_exemption_and_other_windows_must_validate(P):
    ex, bad = windows_of(restart_pipeline_world(P, planned=False))
    assert ex == {} and {T0, T0 + 900} <= bad
    ex, bad = windows_of(restart_pipeline_world(P, w2_status="unvalidated"))
    assert T0 + 1800 in bad and T0 + 1800 not in ex


def test_184_session_hour_obligations_stay_with_exempt_windows_and_pending_before_the_deadline(P):
    restart_pipeline_world(P)
    write(P.seg / f"session_{SID}" / f"segments_{SID}_{H0}.json",
          seg_result([row(T0, "unvalidated", "not inside the view")], T0 - 3000, T0 + 602, g10="G10 off (fallback C)"))
    r = C.check_pipeline(P, decl(), D, LATE)
    assert any(b.get("session_hour") == f"{SID}/{H0}" for b in r["detail"]["bad"])          # G10 still required
    (P.seg / f"session_{NEW}" / f"segments_{NEW}_{H0}.json").unlink()
    r = C.check_pipeline(P, decl(), D, T0 + 3600 + 3600)
    assert r["detail"]["stats"]["windows"].get("pending", 0) >= 1


# ---------------------------------------------------------------- #185 R3: the declaration's resize condition
def rz_doc(**over):
    d = {"tool": "rz_record.py", "tool_sha256": SD.RZ_TOOL_SHA, "status": "done",
         "checks": {k: {"ok": True} for k in SD.RZ_REQUIRED},
         "resize": {"old_boot": "b1", "new_boot": "b2", "instance_type": "t3a.medium"}}
    d.update(over)
    return d


def rz_state(tmp_path, doc, boots=("b0", "b1", "b2"), itype="t3a.medium", caps=(600, 800)):
    write(tmp_path / "resize_20261103T200000Z" / "summary.json", doc)
    (tmp_path / "meminfo").write_text("MemTotal:        3936496 kB\n")
    return SD.resize_state(run=lambda a: json.dumps([{"boot_id": b} for b in boots]), out=tmp_path,
                           itype=lambda: itype, caps=lambda: list(caps), meminfo=tmp_path / "meminfo")


def test_185_only_the_reviewed_record_of_this_resize_satisfies_the_declaration(tmp_path):
    assert rz_state(tmp_path / "a", rz_doc())["ok"]                                   # later restarts do not matter
    assert not rz_state(tmp_path / "b", {"status": "done"})["ok"]                     # a legacy or minimal summary
    assert not rz_state(tmp_path / "c", rz_doc(tool_sha256="0" * 64))["ok"]           # another tool version
    assert not rz_state(tmp_path / "d", rz_doc(checks={"host": {"ok": True}}))["ok"]  # a required check missing
    assert not rz_state(tmp_path / "e", rz_doc(), boots=("b1", "bx", "b2"))["ok"]     # not this resize's boots
    assert not rz_state(tmp_path / "f", rz_doc(), itype="t3.small")["ok"]              # the host now differs
    assert not rz_state(tmp_path / "g", rz_doc(), caps=(300, 500))["ok"]


def test_185r2_a_g10_launch_completes_only_after_its_scope_was_confirmed_empty():
    """#185r2 R1: the g10 evidence record precedes the empty-scope wait and completes nothing."""
    t = T0 + 100
    stamp = rec(t=t)["utc"]
    launch = lambda a: {"utc": stamp, "stage": "g10_launch", "attempt": a, "scope": f"rv4-g10-{a}.scope"}  # noqa
    ev = lambda a, outcome="evidence", **k: {**rec(stage="g10", attempt=a, **k), "outcome": outcome}  # noqa: E731
    done = lambda a: {**rec(stage="g10_done", attempt=a), "outcome": "scope_empty"}  # noqa: E731
    cut = [launch("p"), ev("p")]                                    # killed in the wait, or the alive row not written
    retry = [launch("q"), ev("q"), done("q"), rec(stage="result", attempt="q")]
    late = C.launch_inventory(cut + retry, T0, T0 + 86400, LATE, WSDEF)
    assert [x["scope"] for x in late if not x.get("pending")] == ["rv4-g10-p.scope"]   # the retry clears nothing
    assert all(x.get("pending") for x in C.launch_inventory(cut, T0, T0 + 86400, t + 600, WSDEF))
    refused = [launch("r"), {**rec(stage="g10", attempt="r"), "outcome": "deferred",
                             "ws": {"metric": WSM, "scope": "rv4-g10-r.scope", "launched": False,
                                    "reason": "refused before the launch: pressure"}}]
    stopped = [launch("s"), ev("s", outcome="deferred")]           # a confirmed pressure stop
    normal = [launch("n"), ev("n"), done("n")]
    assert C.launch_inventory(refused + stopped + normal, T0, T0 + 86400, LATE, WSDEF) == []
    assert C.ws_problem(done("n"), WSDEF, CAPS_B, T0 + 1) is None


# ---------------------------------------------------------------- #187: the declared interval, not the UTC day
T15 = T0 + 15 * 3600                                                    # T0 at 15:00 UTC, as declared on 2026-11-04


def decl15(**kw):
    d = decl(**kw)
    d["t0"] = T15
    d["expected"]["hours"] = {ns: [hname(T15 + 3600 * k) for k in range(168)] for ns in ("dev", "second")}
    return d


def test_187_the_first_and_the_last_day_are_partial():
    d = {"t0": T15}
    day = lambda k: time.strftime("%Y%m%d", time.gmtime(T0 + k * 86400))  # noqa: E731
    assert C.span(d, D) == (T15, T0 + 86400)
    assert C.span(d, day(3)) == (T0 + 3 * 86400, T0 + 4 * 86400)
    assert C.span(d, day(7)) == (T0 + 7 * 86400, T15 + 7 * 86400)
    assert C.span(decl(), D) == (T0, T0 + 86400)                       # a T0 at 00:00: whole days, as before


def test_187_identity_judges_the_snapshot_in_force_at_t0_and_later_ones_only(P):
    items0 = {"code:rv4_quality/coverage.py": "a", "code:rv4prod/legacy_prune.py": "p"}
    d = decl15(items=items0)
    prev = time.strftime("%Y%m%d", time.gmtime(T0 - 86400))
    write(P.identity / f"identity_{prev}T200000Z.json", {"t": T0 - 4 * 3600, "identity": "ID", "items": items0})
    old = {"t": T0 + 300, "identity": "OLD", "items": {**items0, "code:rv4prod/legacy_prune.py": "q"}}
    write(P.identity / f"identity_{D}T000500Z.json", old)                 # before the install, before T0
    write(P.identity / f"identity_{D}T140500Z.json", {"t": T0 + 14 * 3600, "identity": "ID", "items": items0})
    r = C.check_identity(P, d, D, T0 + 86400 + 60)
    assert r["status"] == "pass", r["detail"]
    assert [Path(e["path"]).name for e in r["evidence"][:-1]] == [f"identity_{D}T140500Z.json"]
    (P.identity / f"identity_{D}T140500Z.json").unlink()                # then the 00:05 one is in force at T0
    r = C.check_identity(P, d, D, T0 + 86400 + 60)
    assert r["status"] == "fail" and r["class"] == "recorder_or_data"
    write(P.identity / f"identity_{D}T140500Z.json", {"t": T0 + 14 * 3600, "identity": "ID", "items": items0})
    write(P.identity / f"identity_{D}T200500Z.json", {**old, "t": T0 + 20 * 3600})   # a change after T0
    assert C.check_identity(P, d, D, T0 + 86400 + 60)["status"] == "fail"


def test_187_identity_still_needs_the_daily_snapshot_of_d(P):
    items0 = {"code:rv4_quality/coverage.py": "a"}
    prev = time.strftime("%Y%m%d", time.gmtime(T0 - 86400))
    write(P.identity / f"identity_{prev}T200000Z.json", {"t": T0 - 4 * 3600, "identity": "ID", "items": items0})
    r = C.check_identity(P, decl15(items=items0), D, T0 + 86400 + 60)    # in force, but no snapshot of D itself
    assert r["status"] == "fail" and "no identity snapshot" in r["detail"]["why"]


def test_187_health_resources_and_stops_ignore_evidence_before_t0(P):
    union = "union: last run failed: exit 143 (timeout)"
    P.health.mkdir(parents=True, exist_ok=True)
    rows = [{"t": T0 + 13 * 3600, "warnings": [union]}, {"t": T15 + 100, "warnings": []}]
    (P.health / "service_check.jsonl").write_text("".join(json.dumps(x) + "\n" for x in rows))
    assert C.check_health(P, decl15(), D, T0 + 86400 + 60)["status"] == "pass"
    rows.append({"t": T15 + 7200, "warnings": [union]})
    (P.health / "service_check.jsonl").write_text("".join(json.dumps(x) + "\n" for x in rows))
    assert C.check_health(P, decl15(), D, T0 + 86400 + 60)["status"] == "fail"

    s = [{"t": T0 + 60 * k, "free_b": 20_000_000_000, "mem_available_mib": 900,
          "units": {"recorder_v4": {"active": "active", "headroom_mib": 400}}} for k in range(1440)]
    s[60]["units"]["recorder_v4"]["headroom_mib"] = 30                 # 01:00, before T0
    P.samples.mkdir(parents=True, exist_ok=True)
    f = P.samples / f"samples_{D}.jsonl"
    f.write_text("".join(json.dumps(x) + "\n" for x in s))
    r = C.check_resources(P, decl15(), D, T0 + 86400 + 60)
    assert r["status"] == "pass" and r["detail"]["samples"] == 540, r["detail"]
    s[960]["units"]["recorder_v4"]["headroom_mib"] = 30                # 16:00, after T0
    f.write_text("".join(json.dumps(x) + "\n" for x in s))
    assert C.check_resources(P, decl15(), D, T0 + 86400 + 60)["status"] == "fail"
    s[960]["units"]["recorder_v4"]["headroom_mib"] = 400
    f.write_text("".join(json.dumps(x) + "\n" for x in s[:900] + s[911:]))  # nothing from T0 until 15:11: an edge gap
    assert "sampling gaps" in json.dumps(C.check_resources(P, decl15(), D, T0 + 86400 + 60)["detail"])

    s[120]["units"]["recorder_v4"]["active"] = "inactive"              # 02:00, before T0
    f.write_text("".join(json.dumps(x) + "\n" for x in s))
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": False, "stop_command_t": T0 + 7200,
                                                             "stopped_t": T0 + 7203})
    assert C.check_stops(P, decl15(), D, T0 + 86400 + 7200)["status"] == "pass"
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": False, "stop_command_t": T15 + 7200,
                                                             "stopped_t": T15 + 7203})
    assert C.check_stops(P, decl15(), D, T0 + 86400 + 7200)["status"] == "fail"


def test_187_oom_kills_and_attempts_before_t0_are_not_the_soak_s(P):
    d = P.samples / "daily" / D
    d.mkdir(parents=True)
    (d / "done").write_text("{}")
    kill = "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/system.slice/{},task=python3"
    us = lambda t: str(int(t * 1e6))  # noqa: E731
    lines = [{"MESSAGE": kill.format("rv4-seg-early.scope"), "__REALTIME_TIMESTAMP": us(T0 + 3600)},
             {"MESSAGE": kill.format("rv4-seg-late.scope"), "__REALTIME_TIMESTAMP": us(T15 + 3600)},
             {"MESSAGE": kill.format("rv4-seg-untimed.scope")}]
    (d / "journal.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
    P.seg.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0 + 99))   # a bad attempt record before T0
    (P.seg / "decisions.jsonl").write_text(json.dumps(
        {"utc": stamp, "stage": "segments", "attempt": "x", "cap_mib": 600,
         "ws": ws_ok(max_b=600 << 20, first_t=T0 + 99, last_t=T0 + 120)}) + "\n")
    r = C.check_pipeline(P, decl15(), D, LATE)
    assert r["detail"]["oom_kills"] == ["rv4-seg-late.scope", "rv4-seg-untimed.scope"]
    assert not any("reached the cap" in b.get("why", "") for b in r["detail"]["bad"])


def test_187_m_index_in_force_at_t0(P):
    write(P.samples / "mindex_status" / f"status_{D}T010000Z.json",
          {"needs_attention": [{"manifest": "dev/x", "reason": "new"}]})          # before T0, superseded
    write(P.samples / "mindex_status" / f"status_{D}T140000Z.json", {"needs_attention": []})
    assert "beyond the declared" not in json.dumps(C.check_index(P, decl15(), D, LATE)["detail"])
    (P.samples / "mindex_status" / f"status_{D}T140000Z.json").unlink()
    assert "beyond the declared" in json.dumps(C.check_index(P, decl15(), D, LATE)["detail"])


def test_187_day_files_are_per_declaration_and_another_declaration_s_file_is_never_touched(P):
    d = decl15()
    C.check_day(P, d, D, LATE, "sha-a")
    f = P.soak / f"checks_{T15}" / f"day_{D}.json"
    assert json.loads(f.read_text())["declaration_sha256"] == "sha-a"
    before = f.read_bytes()
    with pytest.raises(RuntimeError):
        C.check_day(P, d, D, LATE + 60, "sha-b")
    assert f.read_bytes() == before
    C.check_day(P, decl(), D, LATE, "sha-c")                            # another T0: its own directory
    assert (P.soak / f"checks_{T0}" / f"day_{D}.json").is_file() and f.read_bytes() == before


def test_187r1_a_fatal_deviation_in_force_stays_fatal_without_the_daily_snapshot(P):
    """187-R1: no identity snapshot of D, and the previous day's snapshot in force differs in a retention member."""
    items0 = {"code:rv4_quality/coverage.py": "a", "code:rv4prod/legacy_prune.py": "p"}
    d = decl15(items=items0)
    prev = time.strftime("%Y%m%d", time.gmtime(T0 - 86400))
    write(P.identity / f"identity_{prev}T200000Z.json",
          {"t": T0 - 4 * 3600, "identity": "OLD", "items": {**items0, "code:rv4prod/legacy_prune.py": "q"}})
    r = C.check_identity(P, d, D, T0 + 86400 + 60)                     # the first check after D ends
    assert r["status"] == "fail" and r["class"] == "recorder_or_data", r
    assert r["detail"]["fatal"][0]["changed"] == ["code:rv4prod/legacy_prune.py"]
    assert "no identity snapshot" in r["detail"]["why"]
    doc = C.check_day(P, d, D, T0 + 86400 + 60, "sha")
    assert "identity" in doc["s5"]["recorder_or_data_faults"] and doc["s5"]["decision"].startswith("the soak FAILS")


def test_187r1_the_last_day_ignores_evidence_from_the_interval_s_end_on(P):
    D7 = time.strftime("%Y%m%d", time.gmtime(T0 + 7 * 86400))
    day7, end = T0 + 7 * 86400, T15 + 7 * 86400                        # the last day: [00:00, 15:00)
    assert C.span(decl15(), D7) == (day7, end)
    union = "union: last run failed: exit 143 (timeout)"
    P.health.mkdir(parents=True, exist_ok=True)
    rows = [{"t": day7 + 100, "warnings": []}, {"t": end + 600, "warnings": [union]}]
    (P.health / "service_check.jsonl").write_text("".join(json.dumps(x) + "\n" for x in rows))
    assert C.check_health(P, decl15(), D7, day7 + 86400 + 60)["status"] == "pass"
    rows.append({"t": end - 600, "warnings": [union]})
    (P.health / "service_check.jsonl").write_text("".join(json.dumps(x) + "\n" for x in rows))
    assert C.check_health(P, decl15(), D7, day7 + 86400 + 60)["status"] == "fail"

    s = [{"t": day7 + 60 * k, "free_b": 20_000_000_000, "mem_available_mib": 900,
          "units": {"recorder_v4": {"active": "active", "headroom_mib": 400}}} for k in range(1440)]
    s[960]["units"]["recorder_v4"]["headroom_mib"] = 30                # 16:00, after the interval
    P.samples.mkdir(parents=True, exist_ok=True)
    f = P.samples / f"samples_{D7}.jsonl"
    f.write_text("".join(json.dumps(x) + "\n" for x in s))
    r = C.check_resources(P, decl15(), D7, day7 + 86400 + 60)
    assert r["status"] == "pass" and r["detail"]["samples"] == 900, r["detail"]
    f.write_text("".join(json.dumps(x) + "\n" for x in s[:900]))       # no samples after the end: no edge gap
    assert C.check_resources(P, decl15(), D7, day7 + 86400 + 60)["status"] == "pass"
    s[800]["units"]["recorder_v4"]["headroom_mib"] = 30                # 13:20, inside
    f.write_text("".join(json.dumps(x) + "\n" for x in s))
    assert C.check_resources(P, decl15(), D7, day7 + 86400 + 60)["status"] == "fail"


# ---------------------------------------------------------------- #188 R1: each unit's own observation time
def test_188_the_sampler_times_each_query_and_the_state_s_start():
    ticks = iter([100.0, 100.25])
    out = "ActiveState=deactivating\nStateChangeTimestamp=Sat 2026-11-07 14:42:01.715234 UTC\n"
    v = SS.active("recorder_v4_aux", lambda a: out, clock=lambda: next(ticks))
    assert v["active"] == "deactivating" and (v["q0"], v["q1"]) == (100.0, 100.25)
    assert v["since"] == pytest.approx(calendar.timegm((2026, 11, 7, 14, 42, 1)) + 0.715234, abs=1e-6)

    def boom(a):
        raise OSError("no systemctl")
    v = SS.active("recorder_v4", boom)
    assert v["active"] is None and v["since"] is None and v["q0"] <= v["q1"]
    assert SS.since_t("n/a") is None and SS.since_t("") is None and SS.since_t(None) is None
    assert SS.since_t("Sat 2026-11-07 14:42:01 UTC") is None                       # no microseconds: not trusted


def aux_restart_world(P, issued, stop_cmd=None, new_start=None, run_start=None, intent=True):
    """A planned aux_mem_watch restart of AUX as its producer records it (#188r1 R1): issued_t = the watch run's start
    (run_start, by default 1 s before), intent_t = `issued` (after the checks, before the restart call; absent with
    intent=False), the journal's Stopping, a new start."""
    stop_cmd, new_start = stop_cmd or issued + 0.06, new_start or issued + 12
    write(P.stops / "second" / f"session_{AUX}" / "gate.json",
          {"pass": True, "stop_command_t": stop_cmd, "stopped_t": stop_cmd + 11})
    P.health.mkdir(parents=True, exist_ok=True)
    (P.health / "aux_interruptions.jsonl").write_text(
        json.dumps({"kind": "planned", "id": "planned-1", "old_session": f"session_{AUX}", "restart_rc": 0,
                    "issued_t": issued - 1 if run_start is None else run_start, "active_t": new_start,
                    **({"intent_t": issued} if intent else {})}) + "\n"
        + json.dumps({"kind": "resolved", "of": "planned", "id": "planned-1", "old_session": f"session_{AUX}",
                      "new_session": f"session_{AUXNEW}"}) + "\n")


def samples(P, day, rows):
    P.samples.mkdir(parents=True, exist_ok=True)
    (P.samples / f"samples_{day}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))


def obs(t, aux, main="active", aux_q=(0.04, 0.06), since=None):
    a = {"active": aux, "q0": t + aux_q[0], "q1": t + aux_q[1], "since": since}
    return {"t": t, "units": {"recorder_v4": {"active": main, "q0": t + 0.001, "q1": t + 0.03, "since": T0 - 9e5},
                              "recorder_v4_aux": a}}


def test_188_the_11_07_case_is_planned_when_the_state_began_after_the_issue_record(P):
    I = T0 + 600.656                                                    # aux_mem_watch's issue record (11-07: .656)
    aux_restart_world(P, I)
    rows = [obs(T0 + 60 * k, "active") for k in range(1440)]
    rows[10] = obs(I + 0.026, "deactivating", since=I + 0.059)         # t .682, the stop job began at .715
    samples(P, D, rows)
    late = T0 + 86400 + 7200
    assert C.check_stops(P, decl(), D, late)["status"] == "pass"
    rows[10] = obs(I + 0.026, "deactivating", since=I - 0.5)           # began BEFORE the issue record: a straddle
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, late)["status"] == "fail"
    rows[10] = obs(I + 0.026, None, since=None)                        # a failed query is not planned inactivity
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, late)["status"] == "fail"
    rows[10] = obs(I + 0.026, "deactivating", main="inactive", since=I + 0.059)
    rows[10]["units"]["recorder_v4"]["since"] = I + 0.05               # the main, inside the AUX's window: a fault
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, late)["status"] == "fail"
    rows[10] = obs(I + 200, "activating", since=I + 20)                # seen after the window's end (new start + 120)
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, late)["status"] == "fail"


def test_188_a_window_across_midnight_and_an_observation_in_the_previous_day_s_file(P):
    I = T0 - 20                                                         # issued 23:59:40 of D-1, stopped 23:59:51
    aux_restart_world(P, I, stop_cmd=I + 0.06)
    prev = time.strftime("%Y%m%d", time.gmtime(T0 - 86400))
    samples(P, prev, [obs(T0 - 0.01, "deactivating", aux_q=(0.02, 0.03), since=I + 0.06)])   # q0 on D, in D-1's file
    samples(P, D, [obs(T0 + 60 * k, "active") for k in range(1, 1440)] + [obs(T0 + 3, "activating", since=I + 7)])
    r = C.check_stops(P, decl(), D, T0 + 86400 + 7200)
    assert r["status"] == "pass", r["detail"]                         # the D-1 restart's window covers D's start
    assert r["detail"]["planned"] == []                               # its stop is judged on D-1, not on D
    samples(P, prev, [obs(T0 - 0.01, "deactivating", aux_q=(0.02, 0.03), since=I - 3)])
    assert C.check_stops(P, decl(), D, T0 + 86400 + 7200)["status"] == "fail"   # read from D-1's file, judged on D


def test_188_samples_from_before_188_are_judged_as_then(P):
    write(P.stops / "second" / f"session_{AUX}" / "gate.json", {"pass": True, "stop_command_t": T0 + 600,
                                                                "stopped_t": T0 + 603})
    write(P.stopev / "operations" / "2.json", {"namespace": "second", "old_session": AUX, "mode": "restart",
                                               "start_rc": 0, "new_session": AUXNEW, "start_reference": T0 + 604,
                                               "stages": [{"stage": "stop_issued", "t": T0 + 599.9},
                                                          {"stage": "started"}]})
    rows = [{"t": T0 + 60 * k, "units": {"recorder_v4": {"active": "active"}, "recorder_v4_aux": {"active": "active"}}}
            for k in range(1440)]
    rows[10]["units"]["recorder_v4_aux"]["active"] = "deactivating"   # t = the stop command: exempt, as before
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, T0 + 86400 + 7200)["status"] == "pass"
    rows[10]["t"] = T0 + 599.95                                        # before the stop command: a fault, as before
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, T0 + 86400 + 7200)["status"] == "fail"
    assert C.restarts(P, "second")[0]["issued_t"] == T0 + 599.9      # E3's stop_issued time is the new start


def test_188r1_a_state_begun_after_the_watch_run_started_but_before_its_intent_is_not_waived(P):
    """#188r1 R1: the run starts at a, the restart intent is recorded at b > a; a state beginning in (a, b) is not
    waived even though the planned restart passes G; one beginning at or after b and seen in time is."""
    a, b = T0 + 600.0, T0 + 600.4
    aux_restart_world(P, b, run_start=a)
    rows = [obs(T0 + 60 * k, "active") for k in range(1440)]
    rows[10] = obs(b + 0.03, "deactivating", since=a + 0.2)             # began between the run's start and the intent
    samples(P, D, rows)
    late = T0 + 86400 + 7200
    assert C.check_stops(P, decl(), D, late)["status"] == "fail"
    rows[10] = obs(b + 0.03, "deactivating", since=b + 0.05)            # began after the intent
    samples(P, D, rows)
    assert C.check_stops(P, decl(), D, late)["status"] == "pass"
    aux_restart_world(P, b, run_start=a, intent=False)                  # a record without intent_t: no waiver
    assert C.check_stops(P, decl(), D, late)["status"] == "fail"


# ---------------------------------------------------------------- #190 (QMS #189): the waiver from the issue record
def test_190_the_11_13_case_a_close_before_the_journal_stopping_but_after_the_issue_is_planned(P):
    r = restart_world(P, stop_cmd=2, issued=0)       # the hole starts at a + 1: after I = a, before the journal a + 2
    assert r["status"] == "pass", json.dumps(bad_of(r))[:400]
    assert r["detail"]["exposure_by_feed"]["dev/CB"]["planned_restart"]["count"] == 1
    assert restart_world(P, stop_cmd=2, issued=None)["status"] == "fail"      # no issue record: no waiver, no fallback
    assert restart_world(P, stop_cmd=0, issued=None)["status"] == "fail"      # not even after the journal time
    st = lambda t: {"stages": [{"stage": "stop_issued", **t}, {"stage": "stopped"}, {"stage": "started"}]}  # noqa
    assert restart_world(P, st({"t": "x"}))["status"] == "fail"                # a non-numeric issue time
    assert restart_world(P, st({"t": None}))["status"] == "fail"
    two = {"stages": [{"stage": "stop_issued", "t": T0 + 600}, {"stage": "stop_issued", "t": T0 + 600},
                      {"stage": "started"}]}
    assert restart_world(P, two)["status"] == "fail"                           # an ambiguous issue record
    assert restart_world(P, stop_cmd=2, issued=2)["status"] == "fail"          # a failure before the issue record
    assert restart_world(P, stop_cmd=2, issued=0, new_start=95)["status"] == "fail"   # resumption beyond the bound
    assert restart_world(P, stop_cmd=2, issued=0, new_owner="1793600000_cccc0009")["status"] == "fail"
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": False, "stop_command_t": T0 + 602,
                                                             "stopped_t": T0 + 603})
    assert cap(P)["status"] == "fail"                                          # G failed


def aux_cap_world(P, intent_shift=0.0, intent=True, run_start=None):
    """The 11-13 19:22 aux case in the second namespace: the old session's PMB close c = T0+600, the watch's intent
    c - 0.05 + intent_shift (absent with intent=False), the journal's Stopping c + 0.0047, BIN_TRADE closed c + 0.27,
    the new lifecycle at c + 10 and its connections from c + 12; the stop record via aux_restart_world."""
    c = T0 + 600.0
    n = c + 10
    ws_ = [T0 + 900 * k for k in range(4)]
    old = {"BIN_TRADE": {"timeline": [[T0, c + 0.27, "connected"], [c + 0.27, T0 + 3600, "unknown"]], "epochs": {}},
           f"PMB:btc-updown-15m-{ws_[0]}": {"timeline": [[T0, c, "connected"], [c, T0 + 900, "unknown"]],
                                             "epochs": {}}}
    new = {"BIN_TRADE": {"timeline": [[T0, n + 2, "unknown"], [n + 2, T0 + 3600, "connected"]], "epochs": {}},
           f"PMB:btc-updown-15m-{ws_[0]}": {"timeline": [[T0, n + 2, "unknown"], [n + 2, T0 + 900, "connected"]],
                                             "epochs": {}}}
    for w in ws_[1:]:
        new[f"PMB:btc-updown-15m-{w}"] = ws(w, w + 900)
    write(P.cov / f"coverage_second_{H0}.json",
          hour_doc("second", T0, {f"session_{AUX}": {"status": "ok", "absent_windows": [], "feeds": old},
                                  f"session_{AUXNEW}": {"status": "ok", "absent_windows": [], "feeds": new}},
                   [market(w) for w in ws_]))
    aux_restart_world(P, c - 0.05 + intent_shift, stop_cmd=c + 0.0047, new_start=n, intent=intent,
                      run_start=run_start)
    h = C.check_capture(P, decl(1), D, LATE)["detail"]["hours"][f"second/{H0}"]
    return h["status"], h


def test_190_an_aux_restart_is_waived_from_its_fsynced_intent(P):
    st, h = aux_cap_world(P)
    assert st == "pass", json.dumps(h["uncovered"])[:400]
    assert {x["feed"] for x in h["exposure"] if x.get("class") == "planned_restart"} == \
        {"BIN_TRADE", f"PMB:btc-updown-15m-{T0}"}
    assert aux_cap_world(P, intent=False)[0] == "fail"                         # no intent_t: no waiver
    assert aux_cap_world(P, intent_shift=0.051)[0] == "fail"                   # the intent after the PMB close
    assert aux_cap_world(P, intent_shift=0.051, run_start=T0 + 599)[0] == "fail"   # never the watch run's start


def test_190_the_acquisition_bound_counts_from_the_issue_record(P):
    st, ex = acq_world(P, last_old=-35, first_new=4 + 120, issued=-5)         # 30 s before I, 35 s before the journal
    assert st == "pass" and ex["planned_restart"]["count"] == 1
    assert acq_world(P, last_old=-36, first_new=4 + 120, issued=-5)[0] == "fail"
    assert acq_world(P, last_old=-30, first_new=4 + 120, issued=None)[0] == "fail"   # no issue record


def test_190_the_declared_scope_has_three_uses():
    assert list(SD.USES) == ["book_m", "trades_tape_main", "binance_trades"]
    sc = SD.CRITERIA["certified_scope"]
    assert sc["uses"] == list(SD.USES) and "trades_tape_union" in sc["excluded"]
    assert "union" not in SD.CRITERIA["f3"]["cpu_quota_pct"]
    assert "Drive-only restore of one soak day per namespace" in SD.E4_RULE
    assert C.QUALITY_ITEMS.match("code:rv4prod/soak_report.py") and C.QUALITY_ITEMS.match(
        "code:rv4prod/soak_e4_reader.py")
