"""Tests of the soak tools (DESIGN_SOAK.md E1/E2, QMS #182; the capture amendment of #182d): soak_check.py on a
fixture tree, soak_declare.py's measurements, soak_identity.py, soak_sampler.py.  Run: python -m pytest -q test_soak.py
"""
import calendar
import gzip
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
SID, AUX = "1793567054_06dca8d3", "1793600000_aaaa0001"


def hname(t):
    return time.strftime("%Y%m%d%H", time.gmtime(t))


def decl(hours=1):
    hs = [hname(T0 + 3600 * k) for k in range(hours)]
    return {"t0": T0, "expected": {"hours": {"dev": hs, "second": hs}}, "criteria": SD.CRITERIA,
            "configuration": {"identity": "ID"}}


def write(p: Path, doc):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(doc))


def cov_doc(lo, feeds, markets=None, status="ok", sess=f"session_{SID}"):
    return {"sessions": {sess: {"status": status, "absent_windows": [], "feeds": feeds}}, "markets": markets or []}


def ws(lo, hi, gaps=()):
    """A websocket feed connected over [lo, hi) except the given (a, b, state) spans."""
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


def market(w, slug="btc-updown-15m-%d", registered=1):
    return {"window_ts": w, "registered": registered, "absent_window_census": [],
            "registry": [{"slug": slug % w}] if registered else []}


def full_dev(lo, hi, overrides=None):
    feeds = {f: ws(lo, hi) for f in ("BIN", "BIN_TRADE", "CB", "POLYBOLT")}
    for f, g in (("BOOK", 10), ("clob", 60), ("clob_markets", 60), ("gamma", 60), ("ledger", 600)):
        feeds[f] = acq(list(range(int(lo), int(hi) + 1, g)))
    ms = []
    for w in range(int(lo), int(hi), 900):
        feeds["PM:btc-updown-15m-%d" % w] = ws(w, w + 900)
        ms.append(market(w))
    feeds.update(overrides or {})
    return cov_doc(lo, feeds, ms)


def full_second(lo, hi, overrides=None):
    feeds = {"BIN_TRADE": ws(lo, hi)}
    ms = []
    for w in range(int(lo), int(hi), 900):
        feeds["PMB:btc-updown-15m-%d" % w] = ws(w, w + 900)
        ms.append(market(w))
    feeds.update(overrides or {})
    return cov_doc(lo, feeds, ms, sess=f"session_{AUX}")


def dev_cb(lo, *spans):
    """A full dev hour whose CB feed has the given (a, b, state) spans."""
    return full_dev(lo, lo + 3600, {"CB": ws(lo, lo + 3600, list(spans))})


@pytest.fixture
def P(tmp_path):
    p = C.Paths(str(tmp_path))
    for t in (T0 - 3600, T0, T0 + 3600):
        write(p.cov / f"coverage_dev_{hname(t)}.json", full_dev(t, t + 3600))
        write(p.cov / f"coverage_second_{hname(t)}.json", full_second(t, t + 3600))
    return p


def cap(p, now=T0 + 30 * 3600, hours=1):
    return C.check_capture(p, decl(hours), D, now, lambda a: "")


# ---------------------------------------------------------------- capture (#182d)
def test_a_clean_hour_passes(P):
    r = cap(P)
    assert r["status"] == "pass", json.dumps(r["detail"])[:600]


def test_a_short_resumed_disconnect_is_a_reconnect_not_a_fault(P):
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (T0 + 100, T0 + 102, "disconnected")))
    r = cap(P)
    assert r["status"] == "pass"
    assert r["detail"]["exposure_by_feed"]["dev/CB"]["reconnect"]["count"] == 1
    assert T0 in r["detail"]["affected_windows"]


@pytest.mark.parametrize("gap,why", [((100, 140, "disconnected"), "over the tolerance"),
                                     ((100, 102, "unknown"), "unknown"),
                                     ((100, 105, "mixed"), "mixed")])
def test_long_unknown_or_mixed_spans_are_faults(P, gap, why):
    a, b, st = gap
    mixed = [(T0 + a, T0 + a + 2, "disconnected"), (T0 + a + 2, T0 + b, "unknown")]
    spans = [(T0 + a, T0 + b, st)] if st != "mixed" else mixed
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, *spans))
    assert cap(P)["status"] == "fail", why


def test_spans_are_maximal_across_hours_so_splitting_makes_no_exception(P):
    """20 s before and 20 s after an hour boundary: one 40 s disconnect, a fault (not two 20 s reconnects)."""
    b = T0 + 3600
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, b, {"CB": ws(T0, b, [(b - 20, b, "disconnected")])}))
    write(P.cov / f"coverage_dev_{hname(b)}.json", dev_cb(b, (b, b + 20, "disconnected")))
    r = cap(P)
    bad = r["detail"]["hours"][f"dev/{H0}"]["uncovered"]
    assert r["status"] == "fail" and bad[0]["s"] == 40


def test_a_reconnect_needs_evidenced_resumption(P):
    b = T0 + 3600
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, b, {"CB": ws(T0, b, [(b - 10, b, "disconnected")])}))
    (P.cov / f"coverage_dev_{hname(b)}.json").unlink()                       # the next hour not written yet
    assert cap(P, now=b + 3600)["status"] == "pending"
    assert cap(P, now=b + 9 * 3600)["status"] == "fail"                    # and never resumed in evidence


def test_terminal_unknown_exposure_needs_the_window_end_and_an_intact_hour(P):
    w = T0
    feeds = {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, [(w + 885, w + 900, "unknown")])}
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, T0 + 3600, feeds))
    r = cap(P)
    assert r["status"] == "pass"
    assert r["detail"]["exposure_by_feed"]["dev/market"]["terminal_unknown_exposure"]["count"] == 1
    feeds = {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, [(w + 400, w + 415, "unknown")])}     # mid-window
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, T0 + 3600, feeds))
    assert cap(P)["status"] == "fail"
    feeds = {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, [(w + 860, w + 900, "unknown")])}     # 40 s
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, T0 + 3600, feeds))
    assert cap(P)["status"] == "fail"
    doc = full_dev(T0, T0 + 3600, {"PM:btc-updown-15m-%d" % w: ws(w, w + 900, [(w + 885, w + 900, "unknown")])})
    doc["sessions"]["session_x_aa"] = {"status": "input_incomplete", "absent_windows": [], "feeds": {}}
    write(P.cov / f"coverage_dev_{H0}.json", doc)                           # the hour is not intact
    r = cap(P)
    assert r["status"] == "fail"


def test_structural_faults(P):
    doc = full_dev(T0, T0 + 3600)
    doc["markets"][1] = market(T0 + 900, registered=0)
    write(P.cov / f"coverage_dev_{H0}.json", doc)
    assert any(u.get("why") == "window not registered" for u in cap(P)["detail"]["hours"][f"dev/{H0}"]["uncovered"])
    (P.cov / f"coverage_dev_{H0}.json").unlink()
    assert cap(P, now=T0 + 3600 + 3600)["status"] == "pending"
    assert cap(P, now=T0 + 3600 + 9 * 3600)["status"] == "fail"


def test_acquisition_gaps_over_their_maximum_are_faults(P):
    ts = [t for t in range(T0, T0 + 3601, 10) if not T0 + 1000 < t < T0 + 1100]
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, T0 + 3600, {"BOOK": acq(ts)}))
    r = cap(P)
    bad = r["detail"]["hours"][f"dev/{H0}"]["uncovered"]
    assert r["status"] == "fail" and any(u.get("feed") == "BOOK" for u in bad)


def test_only_a_gated_planned_restart_waives_its_own_interruption(P, tmp_path):
    a = T0 + 600
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (a + 1, a + 90, "unknown")))
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": True, "stop_command_t": a, "stopped_t": a + 3})
    write(P.stopev / "operations" / "1.json", {"namespace": "dev", "old_session": SID, "start_reference": a + 4})
    r = cap(P)
    assert r["status"] == "pass" and r["detail"]["exposure_by_feed"]["dev/CB"]["planned_restart"]["count"] == 1
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": False, "stop_command_t": a, "stopped_t": a + 3})
    assert cap(P)["status"] == "fail"                                       # G failed: no waiver
    write(P.stops / "dev" / f"session_{SID}" / "gate.json", {"pass": True, "stop_command_t": a, "stopped_t": a + 3})
    (P.stopev / "operations" / "1.json").unlink()
    assert cap(P)["status"] == "fail"                         # not planned (no operation, no watch record)


# ---------------------------------------------------------------- the day, stickiness, other criteria
def test_a_failure_is_never_later_turned_into_a_pass(P):
    write(P.cov / f"coverage_dev_{H0}.json", dev_cb(T0, (T0 + 100, T0 + 200, "unknown")))
    d1 = C.check_day(P, decl(), D, T0 + 30 * 3600, run=lambda a: "")
    assert d1["criteria"]["capture"]["status"] == "fail"
    write(P.cov / f"coverage_dev_{H0}.json", full_dev(T0, T0 + 3600))       # evidence "improves" later
    d2 = C.check_day(P, decl(), D, T0 + 31 * 3600, run=lambda a: "")
    assert d2["criteria"]["capture"]["status"] == "fail" and d2["criteria"]["capture"]["later"]["status"] == "pass"
    assert d2["s5"]["recorder_or_data_faults"] == ["capture"]


def test_uploads_parse_the_sync_run_of_the_next_day(P):
    nxt = time.strftime("%Y-%m-%d", time.gmtime(T0 + 86400))
    P.sync_log.parent.mkdir(parents=True, exist_ok=True)
    P.sync_log.write_text(f"[{nxt} 00:35:01 UTC] rv4raw sync START\n"
                          "  md5 check: 10 files, missing on Drive 0, different 0 (rclone check exit 0)\n"
                          "  md5 check: 5 files, missing on Drive 0, different 0 (rclone check exit 0)\n"
                          f"[{nxt} 00:50:00 UTC] rv4raw sync DONE\n")
    write(P.stage3 / "remote_rebuild_x.json", {"supervised_at": T0 + 86400 + 8100, "result": "pass"})
    assert C.check_uploads(P, D, T0 + 2 * 86400)["status"] == "pass"
    P.sync_log.write_text(P.sync_log.read_text().replace("different 0 (rclone check exit 0)\n  md5 check: 5",
                                                         "different 2 (rclone check exit 1)\n  md5 check: 5"))
    assert C.check_uploads(P, D, T0 + 2 * 86400)["status"] == "fail"


def test_resources_from_minute_samples(P):
    rows = [{"t": T0 + 60 * k, "free_b": 20_000_000_000, "mem_available_mib": 900,
             "units": {"recorder_v4": {"active": "active", "headroom_mib": 400}}} for k in range(1440)]
    P.samples.mkdir(parents=True, exist_ok=True)
    (P.samples / f"samples_{D}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_resources(P, decl(), D, T0 + 86400 + 60)["status"] == "pass"
    rows[500]["units"]["recorder_v4"]["headroom_mib"] = 30
    (P.samples / f"samples_{D}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert C.check_resources(P, decl(), D, T0 + 86400 + 60)["status"] == "fail"
    del rows[600:700]                                                       # a 100-minute sampling gap
    rows[500]["units"]["recorder_v4"]["headroom_mib"] = 400
    (P.samples / f"samples_{D}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    r = C.check_resources(P, decl(), D, T0 + 86400 + 60)
    assert r["status"] == "fail" and "sampling gaps" in json.dumps(r["detail"])


def test_seals_identity_and_health(P):
    assert C.check_seals(P, D, T0 + 86400)["status"] == "pending"
    for ns in ("dev", "second"):
        write(P.seals / ns / f"{D}.json", {"status": "complete", "sessions": {}})
    assert C.check_seals(P, D, T0 + 86400 + 7200)["status"] == "pass"
    write(P.identity / f"identity_{D}T010000Z.json", {"t": T0 + 3600, "identity": "OTHER"})
    assert C.check_identity(P, decl(), D, T0 + 86400 + 60)["status"] == "fail"
    write(P.soak / "deviations.json", {"OTHER": {"disposition": "a reviewed quality-tool install"}})
    assert C.check_identity(P, decl(), D, T0 + 86400 + 60)["status"] == "pass"
    write(P.health / "service_check.jsonl", {})
    (P.health / "service_check.jsonl").write_text(
        json.dumps({"t": T0 + 100, "warnings": ["m-index: 1 record(s) need attention"]}) + "\n")
    assert C.check_health(P, decl(), D, T0 + 86400 + 60)["status"] == "pass"
    (P.health / "service_check.jsonl").write_text(
        json.dumps({"t": T0 + 100, "warnings": ["failed: run-rabc.scope"]}) + "\n")
    assert C.check_health(P, decl(), D, T0 + 86400 + 60)["status"] == "fail"


# ---------------------------------------------------------------- declaration, identity, sampler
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
    assert items["code:rv4/a.py"] and items["code:rv4_7b/SHA256SUMS"] is None   # a missing member is null
    assert items["config:/etc/recorder_v4.env"] is None
    d = tmp_path / "snap"
    assert SI.snapshot(d, items, 1000.0) and not SI.snapshot(d, items, 1060.0)
    assert SI.snapshot(d, {**items, "x": "y"}, 1120.0) and SI.snapshot(d, items, 1120.0 + 86400)


def test_sampler_headroom_and_daily_snapshot(tmp_path):
    cg = tmp_path / "cg" / "recorder_v4.service"
    cg.mkdir(parents=True)
    (cg / "memory.max").write_text("552599552\n")
    (cg / "memory.current").write_text("300000000\n")
    (cg / "memory.stat").write_text("anon 70000000\nfile 200000000\nkernel 7000000\nshmem 0\n")
    u = SS.unit_mem(tmp_path / "cg", "recorder_v4")
    assert u["nonreclaimable"] == 77_000_000 and u["headroom_mib"] == (552599552 - 77_000_000) // (1 << 20)
    assert SS.unit_mem(tmp_path / "cg", "absent") == {"present": False}
    out, dec = tmp_path / "out", tmp_path / "dec.jsonl"
    dec.write_text('{"x": 1}\n')
    t = T0 + 5 * 3600
    D0 = time.strftime("%Y%m%d", time.gmtime(T0 - 86400))
    assert SS.daily(out, None, T0 + 3600, run=lambda a: "") is None         # before 04:20: not due
    assert SS.daily(out, None, t, run=lambda a: "{}\n", decisions=dec, sync_log=tmp_path / "none",
                    stage3=tmp_path / "s3", service_check=tmp_path / "none") == D0
    assert (out / "daily" / D0 / "decisions.jsonl").exists() and (out / "daily" / D0 / "done").exists()
    assert SS.daily(out, None, t + 60, run=lambda a: "") is None            # once
