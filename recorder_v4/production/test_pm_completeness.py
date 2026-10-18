"""Tests of pm_completeness.py (DESIGN_RESEARCH_READY.md F1; QMS #139r2).

Run: python -m pytest -q test_pm_completeness.py
"""
import calendar
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pm_chain_check as C  # noqa: E402
import pm_completeness as P  # noqa: E402

D0 = calendar.timegm((2026, 10, 17, 0, 0, 0))


def sampled(day0, h):
    return C.windows_of_hour(day0 + h * 3600, False)[0]


def result(pm, wts, missed=(0, 0, 0), core=100, union_outcome=None, partial=False):
    out = {}
    for s, m in zip(P.SOURCES, missed):
        out[s] = {"outcome": "MISSING" if m else "NO_CERTAIN_MISS", "core_groups": core, "missing_certain_groups": m}
    if union_outcome:
        out = {s: {"outcome": union_outcome, "reasons": ["inputs_expired", "None"]} for s in P.SOURCES}
    (pm / f"pm_chain_{wts}.json").write_text(json.dumps({"window_ts": wts, "outcome": out, "capture": {
        "main": {"partial": partial}, "backup": {"partial": False}}}))


def state(pm, next_hour, pending=()):
    (pm / "state.json").write_text(json.dumps({"next_hour": next_hour, "pending": {str(w): {} for w in pending}}))


def test_clopper_pearson():
    assert P.cp_upper(0, 0) is None
    assert abs(P.cp_upper(0, 23) - (1 - 0.05 ** (1 / 23))) < 1e-9
    assert P.cp_upper(23, 23) == 1.0
    u = P.cp_upper(2, 20)
    assert 0.2 < u < 0.3 and abs(P.binom_cdf(2, 20, u) - 0.05) < 1e-6


def test_not_final_until_every_hour_is_enqueued_and_nothing_is_pending(tmp_path):
    for h in range(23):
        result(tmp_path, sampled(D0, h))
    state(tmp_path, D0 + 23 * 3600)                                  # hour 23 not enqueued yet (the 00:40 case)
    assert P.write(str(tmp_path), "20261017") == "pending"
    state(tmp_path, D0 + 86400, pending=[sampled(D0, 23)])
    assert P.write(str(tmp_path), "20261017") == "pending"
    result(tmp_path, sampled(D0, 23))
    state(tmp_path, D0 + 86400 + 3600)
    assert P.write(str(tmp_path), "20261017") == "written"
    assert P.write(str(tmp_path), "20261017") == "exists"


def test_statistics_per_source_with_unavailable_and_partial_windows(tmp_path):
    for h in range(3, 24):                                           # the check started at 03:00
        if h == 5:
            result(tmp_path, sampled(D0, h), missed=(93, 108, 93), core=5564)
        elif h == 6:
            result(tmp_path, sampled(D0, h), union_outcome="INCONCLUSIVE")
        elif h == 7:
            result(tmp_path, sampled(D0, h), missed=(1, 0, 0), partial=True)
        else:
            result(tmp_path, sampled(D0, h))
    state(tmp_path, D0 + 2 * 86400)
    r = P.report(tmp_path, "20261017")
    assert r["frame"] == {"windows": 96, "sampled": 24, "checked": 21}
    m, u = r["sources"]["main"], r["sources"]["union"]
    assert m["windows_decided"] == 20 and m["windows_with_certain_miss"] == 2 and m["certain_misses"] == 94
    assert m["capture_partial_windows"] == 1 and m["per_window_certain_misses"] == {"0": 18, "1-2": 1, "3-9": 0,
                                                                                    "10-99": 1, "100+": 0}
    assert m["unavailable"] == {"before the chain check started": 3, "inputs_expired; None": 1}
    assert u["windows_with_certain_miss"] == 1 and abs(u["window_share_upper_95_conditional"] - P.cp_upper(1, 20)) < 1e-12
    assert abs(u["pooled_proportion_descriptive"] - 93 / (19 * 100 + 5564)) < 1e-12
    assert "not a completeness certificate" in r["wording"] and len(r["assumptions"]) == 2
    assert len(r["windows"]) == 24 and r["inputs"] and all("sha256" in x for x in r["inputs"])


def test_rolling_lists_days_that_are_not_final(tmp_path):
    prev = D0 - 86400
    for h in range(24):
        result(tmp_path, sampled(prev, h), missed=(1, 1, 1))
        result(tmp_path, sampled(D0, h))
    state(tmp_path, D0 + 86400, pending=[sampled(D0 - 2 * 86400, 5)])
    r = P.report(tmp_path, "20261017")
    seven = r["rolling"]["7d"]
    assert "20261016" in seven["days_final"] and "20261015" in seven["days_not_final"]
    assert seven["sources"]["union"]["windows_with_certain_miss"] == 24


def test_indicators_from_validation_results(tmp_path):
    seg = tmp_path / "seg" / "session_1_a"
    seg.mkdir(parents=True)
    (seg / "segments_1_a_2026101705.json").write_text(json.dumps({"g10": {"status": "evidence used"}, "windows": [
        {"status": "validated", "legs": [{"rebases": 10, "rebases_depth_changed": 1}, {"rebases": 5}]},
        {"status": "unvalidated"}]}))
    (seg / "segments_1_a_2026101706.json").write_text(json.dumps({"g10": {"status": "evidence used"}, "windows": []}))
    (seg / "segments_1_a_2026101707.json").write_text("{broken")
    (seg / "segments_1_a_2026101705.g10.json").write_text(json.dumps({"evidence": {"classes": {"pm": {
        "compatible": 1400, "mismatch": 12}}}}))
    i = P.indicators(tmp_path / "seg", "20261017")
    assert i["windows_by_status"] == {"validated": 1, "unvalidated": 1} and i["rebases"] == 15
    assert i["rebases_depth_changed"] == 1 and i["g10_comparable_polls"] == 1412 and i["g10_mismatches"] == 12
    assert i["hours_with_results"] == 2 and i["hours_expected"] == 24 and i["results_unreadable"] == 1
    assert i["g10_evidence_expected"] == 2 and i["g10_evidence_read"] == 1 and i["g10_evidence_missing_or_unreadable"] == 1
    assert "PARTIAL" in i["status"]                                       # missing evidence is never read as zero
    assert P.indicators(None, "20261017")["status"].startswith("not available")


def test_catchup_writes_every_final_day_since_the_start_and_resumes(tmp_path, monkeypatch):
    days = [calendar.timegm((2026, 10, d, 0, 0, 0)) for d in (15, 16, 17)]
    for d0 in days:
        for h in range(24):
            result(tmp_path, sampled(d0, h))
    state(tmp_path, days[2] + 86400)
    now = days[2] + 86400 + 3600                                         # 2026-10-18 01:00
    monkeypatch.setattr(P, "CATCHUP_MAX", 2)
    first = P.catchup(str(tmp_path), "20261015", now=now)
    assert first == [("20261015", "written"), ("20261016", "written"), ("20261017", "deferred to the next run")]
    assert P.catchup(str(tmp_path), "20261015", now=now) == [("20261017", "written")]
    assert P.catchup(str(tmp_path), "20261015", now=now) == []
    state(tmp_path, days[2] + 23 * 3600)                                 # an unfinished day is reported, not skipped
    (tmp_path / "pm_completeness_20261017.json").unlink()
    assert P.catchup(str(tmp_path), "20261015", now=now) == [("20261017", "pending")]


def test_g10_evidence_needs_its_structure_and_counters(tmp_path):
    seg = tmp_path / "seg" / "session_1_a"
    seg.mkdir(parents=True)
    for h, ev in (("00", {}), ("01", {"evidence": {"classes": {"pm": {"compatible": 5}}}}),
                  ("02", {"evidence": {"classes": {"pm": {"compatible": -1, "mismatch": 0}}}}),
                  ("03", {"evidence": {"classes": {"pm": {"compatible": 0, "mismatch": 0}}}})):
        (seg / f"segments_1_a_20261017{h}.json").write_text(json.dumps({"g10": {"status": "evidence used"},
                                                                        "windows": []}))
        (seg / f"segments_1_a_20261017{h}.g10.json").write_text(json.dumps(ev))
    for h in range(4, 24):
        (seg / f"segments_1_a_20261017{h:02d}.json").write_text(json.dumps({"windows": []}))
    i = P.indicators(tmp_path / "seg", "20261017")
    assert i["hours_with_results"] == 24 and i["g10_evidence_expected"] == 4
    assert i["g10_evidence_read"] == 1 and i["g10_evidence_missing_or_unreadable"] == 3     # {} and partial are not read
    assert "PARTIAL" in i["status"] and i["g10_comparable_polls"] == 0                      # a valid zero stays a zero
