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
            "configuration": {"identity": "ID", "items": items or {"code:rv4_quality/x.py": "a"}}}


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
    feeds = {"BIN_TRADE": ws(lo, hi), **{"PMB:btc-updown-15m-%d" % w: ws(w, w + 900) for w in range(int(lo), int(hi), 900)}}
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
    write(P.raw / "dev" / "session_9_ab" / "session_manifest.json", {"anchor_wall": T0 - 7200, "stopped_wall": T0 + 600})
    r = cap(P)
    assert any(b.get("session") == "session_9_ab" for b in bad_of(r))
    write(P.raw / "dev" / "session_9_ab" / "session_manifest.json", {"anchor_wall": T0 - 7200, "stopped_wall": T0 + 30})
    assert not any(b.get("session") == "session_9_ab" for b in bad_of(cap(P)))      # under 60 s inside the hour


# ---------------------------------------------------------------- R2: the waiver bound to the actual restart
def restart_world(P, op_extra=None, new_span_from=90, stop_cmd=0, new_start=4, new_owner=NEW):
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
          "start_reference": a + new_start, "stages": [{"stage": s} for s in ("stop_issued", "stopped", "started")]}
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
    assert restart_world(P, stop_cmd=2)["status"] == "fail"             # the hole starts before the stop command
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
    (P.seg / "decisions.1.jsonl").write_text(json.dumps({"utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0 + 99)),
                                                         "stage": "segments", "attempt": "x", "peak_mib": 400,
                                                         "cap_mib": 300}) + "\n")
    r = C.check_pipeline(P, decl(), D, LATE)
    assert r["status"] == "fail" and any("peak" in b["why"] for b in r["detail"]["bad"])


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
def test_r5_every_hour_of_a_closed_session_needs_its_union_result(P):
    write(P.raw / "dev" / f"session_{SID}" / "session_manifest.json", {"anchor_wall": T0 - 3600, "stopped_wall": T0 + 1800})
    r = C.check_pipeline(P, decl(), D, T0 + 1800 + 3600)
    assert r["status"] != "pass"
    r = C.check_pipeline(P, decl(), D, T0 + 1800 + 86400 + 60)
    assert any("no complete union result" in b.get("why", "") and "(no union file)" in b["why"]
               for b in r["detail"]["bad"])


# ---------------------------------------------------------------- R6: identity
def test_r6_only_a_typed_disposition_of_a_quality_tool_change_may_continue(P):
    items0 = {"code:rv4_quality/x.py": "a", "code:rv4/recorder_v4_proposed.py": "r"}
    d = decl(items=items0)
    write(P.identity / f"identity_{D}T010000Z.json", {"t": T0 + 3600, "identity": "Q",
                                                      "items": {**items0, "code:rv4_quality/x.py": "b"}})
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
    now = T0 + 12 * 3600
    s = [{"t": now - 86400 + 60 * k, "free_b": 20_000_000_000 - 100_000 * k} for k in range(1440)]
    m = SD.disk_margin(s, now)
    assert m["peak_b_per_h"] == pytest.approx(6_000_000, rel=0.01) and m["ok"]
    assert not SD.disk_margin(s[:50], now)["ok"]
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
