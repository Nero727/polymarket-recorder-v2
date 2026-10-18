"""Tests of worker_report.py (QMS #147 g): denominators from the day seal, outcomes and latency from the results,
decision counts and swept hours, written once.  Run: python -m pytest -q test_worker_report.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import worker_report as W  # noqa: E402

DAY, SID = "20261017", "1792238196_b6ad44f2"
H0 = 1792195200                                         # 2026-10-17 00:00 UTC


def world(tmp):
    seals, out = tmp / "seals", tmp / "segments"
    seals.mkdir()
    (out / f"session_{SID}").mkdir(parents=True)
    (seals / f"{DAY}.json").write_text(json.dumps({"sessions": {SID: {"chunks": [
        {"hour": f"{DAY}{h:02d}"} for h in range(4)] + [{"hour": "2026101800"}]}}}))
    for h, status, g10, lat in ((0, "validated", "evidence used", 2.0), (1, "partly_unvalidated", "evidence used", 4.0),
                                (2, "unvalidated", "G10 deferred: memory", 19.6)):
        (out / f"session_{SID}" / f"segments_{SID}_{DAY}{h:02d}.json").write_text(json.dumps({
            "status": status, "g10": {"status": g10}, "made_at": H0 + (h + 1) * 3600 + lat * 3600,
            "windows": [{"reason": "memory not admitted before the chunks age out"}] if status == "unvalidated" else []}))
    (out / "decisions.jsonl").write_text("\n".join(json.dumps(d) for d in [
        {"utc": "2026-10-17T05:00:00Z", "stage": "admission_g10", "outcome": "deferred"},
        {"utc": "2026-10-17T06:00:00Z", "stage": "result", "outcome": "validated"},
        {"utc": "2026-10-17T23:59:00Z", "stage": "sweep", "outcome": "unvalidated", "session": SID,
         "hour": "2026101603"},
        {"utc": "2026-10-18T01:00:00Z", "stage": "result", "outcome": "validated"}]) + "\n")
    return out, seals


def test_the_report_states_the_denominators_and_is_written_once(tmp_path):
    out, seals = world(tmp_path)
    p = W.run(out, seals, DAY, now=H0 + 2 * 86400)
    r = json.loads(p.read_text())
    assert r["expected"] == 4 and r["by_status"] == {"validated": 1, "partly_unvalidated": 1, "unvalidated": 1,
                                                     "missing": 1}
    assert r["g10_by_status"] == {"evidence used": 2, "G10 deferred: memory": 1}
    assert r["latency_h"] == {"p50": 4.0, "p90": 19.6, "max": 19.6}
    assert r["decisions"]["count"] == 3 and r["decisions"]["by_stage_outcome"]["admission_g10:deferred"] == 1
    assert r["decisions"]["swept_unvalidated"] == [f"{SID}/2026101603"]
    assert next(x for x in r["hours"] if x["status"] == "unvalidated")["reasons"] == [
        "memory not admitted before the chunks age out"]
    assert W.run(out, seals, DAY, now=H0 + 2 * 86400) is None


def test_catchup_fills_the_series_and_lists_days_without_a_seal(tmp_path):
    out, seals = world(tmp_path)
    w, sk = W.catchup(out, seals, "20261016", now=H0 + 2 * 86400 + 3600)               # yesterday = 20261018
    assert w == [DAY] and sk == ["20261016", "20261018"]
    assert W.catchup(out, seals, "20261016", now=H0 + 2 * 86400 + 3600)[0] == []        # nothing missing now
    r = json.loads((out / f"worker_report_{DAY}.json").read_text())
    assert r["cohorts"]["decisions"] == "decisions taken on the day"

