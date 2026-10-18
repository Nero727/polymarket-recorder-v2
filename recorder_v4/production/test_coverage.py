"""Tests of coverage.py (DESIGN_QUALITY_OPS.md section B; QMS #129 R2, R3).  Offline: one session's hour of envelopes
in the recorder's format (ctrl heartbeats, a spot feed, a market feed opening and closing, the REST book poller).

Run: python -m pytest -q test_coverage.py
"""
import gzip
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import coverage as V  # noqa: E402
import test_pmb_ref as F  # noqa: E402  (env; T0 = 2026-10-15 14:00 UTC)

SID, HOUR, W = "1792070000_aaaa0001", "2026101514", 1792073700
PM = f"PM:btc-updown-15m-{W}"


def chunk(sd, stream, lines, part=1, bad=False):
    stem = f"{stream}_{SID}_{HOUR}_{part:03d}"
    raw = "".join(lines).encode()
    gz = gzip.compress(raw, mtime=0)
    (sd / f"{stem}.jsonl.gz").write_bytes(gz)
    envs = [json.loads(x) for x in lines]
    (sd / f"{stem}.manifest.json").write_text(json.dumps({
        "stream": stream, "hour": HOUR, "part": part, "status": "complete", "gz": f"{stem}.jsonl.gz",
        "gz_bytes": len(gz), "gz_sha256": hashlib.sha256(gz).hexdigest(), "build": "b" * 64, "envelope": "raw1",
        "raw_sha256": "0" * 64 if bad else hashlib.sha256(raw).hexdigest(), "raw_lines": len(lines),
        "first_ordinal": envs[0]["o"], "last_ordinal": envs[-1]["o"]}))


def hb(o, dt, feeds, sink=None):
    p = {"event": "heartbeat", "sink": sink or {}, "feeds": [{"feed": f, "connected": c, "epoch": 1} for f, c in feeds]}
    return F.env("ctrl", "recorder", SID, o, dt, k="status", pt="json", p=json.dumps(p), pf=False)


def world(tmp_path, bin_flip=False, bad=False, part=False, registry=True, err=False):
    sd = tmp_path / "raw" / "dev" / f"session_{SID}"
    sd.mkdir(parents=True)
    ctrl, o = [], 1
    for i, dt in enumerate(range(10, 3600, 30)):
        feeds = [("BIN", not (bin_flip and dt == 1000))]
        if 600 <= dt <= 1600:
            feeds.append((PM, True))
        sink = {"received": {"pm": 100 * i}, "written": {"pm": 100 * i}, "dropped": {}, "unwritten": {}}
        ctrl.append(hb(o, dt, feeds, sink))
        o += 1
    chunk(sd, "ctrl", ctrl, bad=bad)
    spot = [F.env("spot", "BIN", SID, 10_000 + i, 0.5 + i * 2.0, p="{}") for i in range(1700)]
    chunk(sd, "spot", spot)
    pm = [F.env("pm", PM, SID, 20_000, 590, k="open", pt="json", p='{"epoch":1}', pf=False),
          F.env("pm", PM, SID, 20_001, 591, k="sent", pt="json", p='{"assets_ids":["1","2"]}', pf=False)]
    pm += [F.env("pm", PM, SID, 20_002 + i, 600 + i, p="{}") for i in range(900)]
    if err:                                                        # a server close frame, then the close record
        pm.append(F.env("pm", PM, SID, 29_999, 1605, k="error", pt="json",
                        p='{"err":"server_close","opcode":8,"close_code":1006,"close_reason":"","close_data_len":2}',
                        pf=False))
    pm.append(F.env("pm", PM, SID, 30_000, 1610, k="close", pt="json", p='{"code":1000}', pf=False))
    chunk(sd, "pm", pm)
    chunk(sd, "book", [F.env("book", "BOOK", SID, 40_000 + i, 100 + i * 60, k="poll", pt="json", p="{}", pf=False)
                       for i in range(50)])
    (sd / "session_manifest.json").write_text(json.dumps({"build": "b" * 64, "envelope": "raw1", "args": {"x": 1},
                                                          "sources_sha256": {"a": "1"}, "python": "3.12", "host": "h"}))
    if part:
        (sd / f"pm_{SID}_{HOUR}_002.jsonl.part").write_text("")
    reg = tmp_path / "raw" / "dev" / "market_registry.json"
    if registry:
        reg.write_text(json.dumps({"version": 1, "absent_windows": [{"window_ts": W + 900, "reason": "x"}],
                                   "markets": {"0xc": {"condition_id": "0xc", "slug": f"btc-updown-15m-{W}",
                                                       "window_ts": W, "assets": [{"leg": "UP", "token_id": "1"}],
                                                       "captures": [{"feed": PM, "session": SID}]}}}))
    return tmp_path / "raw", reg


def run(tmp_path, **kw):
    raw, reg = world(tmp_path, **kw)
    st, res = V.run(str(raw), "dev", HOUR, str(tmp_path / "out"), registry=str(reg))
    return st, res


def secs(res, feed):
    return res["sessions"][f"session_{SID}"]["feeds"][feed]["seconds_by_state"]


def test_heartbeats_and_change_records_give_the_timeline(tmp_path):
    st, res = run(tmp_path)
    assert st == "ok" and res["status"] == "ok"
    assert secs(res, "BIN") == {"unknown": 10.0, "connected": 3590.0}             # no seed: unknown until evidence
    assert secs(res, PM) == {"unknown": 10.0, "disconnected": 2570.0, "connected": 1020.0}   # open 590, close 1610
    ep = res["sessions"][f"session_{SID}"]["feeds"][PM]["epochs"]["1"]
    assert ep["msgs"] == 900 and [r["kind"] for r in ep["records"]] == ["open", "sent", "close"] and ep["subscriptions"]
    book = res["sessions"][f"session_{SID}"]["feeds"]["BOOK"]
    assert book["timeline"] == "no state evidence" and book["heartbeat_tracked"] is False
    s = res["sessions"][f"session_{SID}"]
    assert s["sink"]["delta"]["received"]["pm"] == 100 * 119 and s["versions"]["args"] == {"x": 1}   # 120 heartbeats
    assert V.run(str(tmp_path / "raw"), "dev", HOUR, str(tmp_path / "out"))[0] == "exists"   # written once


def test_epoch_interval_evidence_in_m(tmp_path):                       # DESIGN_RESEARCH_READY.md H1
    m = lambda dt: F.M0 + int(dt * 1e9)                                # noqa: E731
    st, res = run(tmp_path)
    ep = res["sessions"][f"session_{SID}"]["feeds"][PM]["epochs"]["1"]
    assert (ep["open_m"], ep["term_m"], ep["term_kind"]) == (m(590), m(1610), "close")
    assert (ep["first_env_m"], ep["last_env_m"], ep["m_missing"]) == (m(590), m(1610), False)
    assert [r["m"] for r in ep["records"]] == [m(590), m(591), m(1610)]
    st, res = run(tmp_path / "err", err=True)                          # the first close OR error ends it
    ep = res["sessions"][f"session_{SID}"]["feeds"][PM]["epochs"]["1"]
    assert (ep["term_m"], ep["term_kind"]) == (m(1605), "error")
    e = [r for r in ep["records"] if r["kind"] == "error"][0]
    assert e["detail"] == "server_close" and e["close_code"] == 1006
    spot = res["sessions"][f"session_{SID}"]["feeds"]["BIN"]["epochs"]["1"]
    assert spot["open_m"] is None and spot["term_m"] is None and spot["first_env_m"] == m(0.5)   # open before the hour


def test_a_disagreeing_heartbeat_without_a_record_is_unknown(tmp_path):
    st, res = run(tmp_path, bin_flip=True)
    assert secs(res, "BIN")["unknown"] == 10.0 + 60.0                                 # 970..1030 around the flip


def test_the_previous_hour_seeds_the_start(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    prev = {"sessions": {f"session_{SID}": {"status": "ok", "feeds": {"BIN": {"heartbeat_tracked": True,
                                                                              "last_point": [F.T0 - 20, "connected"]}}}}}
    (out / "coverage_dev_2026101513.json").write_text(json.dumps(prev))
    st, res = run(tmp_path)
    assert secs(res, "BIN") == {"connected": 3600.0} and res["seeded_from"]["file"] == "coverage_dev_2026101513.json"
    assert len(res["seeded_from"]["sha256"]) == 64


def test_a_bad_previous_hour_never_seeds(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    prev = {"sessions": {f"session_{SID}": {"status": "input_incomplete", "feeds": {
        "BIN": {"heartbeat_tracked": True, "last_point": [F.T0 - 20, "connected"]}}}}}
    (out / "coverage_dev_2026101513.json").write_text(json.dumps(prev))
    st, res = run(tmp_path)
    assert secs(res, "BIN")["unknown"] == 10.0


def test_missing_or_mismatching_input_is_never_zero(tmp_path):
    st, res = run(tmp_path / "bad", bad=True)                                     # the ctrl chunk does not verify
    s = res["sessions"][f"session_{SID}"]
    assert st == "input_incomplete" and s["counts_are_lower_bounds"] and any("excluded" in p for p in s["problems"])
    assert s["heartbeats"] == 0 and s["sink"].startswith("unknown")                 # nothing of it was counted
    assert secs(res, PM) == {"unknown": 3600.0} and s["feeds"][PM]["last_point"] is None   # whole hour, no seed
    assert s["feeds"]["BOOK"]["timeline"] == [[F.T0, F.T0 + 3600, "unknown"]]      # also without state evidence
    assert s["feeds"][PM]["epochs"]["1"]["msgs"] == 900                             # verified chunks still count
    st, res = run(tmp_path / "part", part=True)
    assert st == "not_ready" and res is None and not (tmp_path / "part" / "out").exists()


def test_markets_and_provenance(tmp_path):
    st, res = run(tmp_path)
    m = {x["window_ts"]: x for x in res["markets"]}
    assert m[W]["registered"] == 1 and m[W]["registry"][0]["slug"] == f"btc-updown-15m-{W}"
    assert list(m[W]["pm_feeds"][f"session_{SID}"]) == [PM]
    assert m[W + 900]["registered"] == 0 and m[W + 900]["absent_window_census"]
    assert res["registry"]["sha256"] and res["tool_sha256"] and res["sessions"][f"session_{SID}"]["inputs"]
    assert all(i["verified"] for i in res["sessions"][f"session_{SID}"]["inputs"])
