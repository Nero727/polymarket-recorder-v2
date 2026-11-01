"""Tests of DESIGN_READINESS.md F3b (the reason classifier) and F4 (the chain-check disclosure of trade-tape exports),
QMS #179r1.  Run: python -m pytest -q test_readiness.py
"""
import calendar
import hashlib
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rv4_research as R  # noqa: E402
import pytest  # noqa: E402
from test_eligibility_research import H, W, get, items, produce, since, world  # noqa: E402,F401


def seg(status, **kw):
    return {"input": "segments_result", "state": "failed", "detail": {"status": status, **kw}}


# ---------------------------------------------------------------- F3b: the classifier
@pytest.mark.parametrize("reason,cls", [
    (seg("unvalidated", reason="not validated within 20 h (backlog, repeated deferral, or before hourly validation "
                               "started)"), "not_assessed"),
    (seg("unvalidated", reason="run failed"), "not_assessed"),
    (seg("unvalidated", reason="not reported by segments"), "not_assessed"),
    (seg("unvalidated", reason="not inside the view"), "not_assessed"),
    (seg("unvalidated", reason="memory not admitted before the chunks age out"), "not_assessed"),
    (seg("unvalidated", reason="context hour missing ['2026101613']"), "evidence_incomplete"),
    (seg("unvalidated", reason="inventory incomplete"), "evidence_incomplete"),
    (seg("unvalidated", reason="something new"), "unclassified"),
    (seg("validated", unqualified_reasons=["no G10 evidence"]), "not_assessed"),
    (seg("validated", unqualified_reasons=["G10 deferred: memory"]), "not_assessed"),
    (seg("validated", unqualified_reasons=["G10 run failed: -9"]), "not_assessed"),
    (seg("validated", unqualified_reasons=["G10 coverage below the floors for ..868852"]), "predicate_failed"),
    (seg("validated", unqualified_reasons=["no G10 evidence", "G10 coverage below the floors for ..1"]),
     "predicate_failed"),                                           # mixed: the proven failure wins
    (seg("validated", unqualified_reasons=[]), "unclassified"),
    ({"input": "segments_gate", "state": "failed", "detail": {"blocking_reasons": ["clock step or reversal"]}},
     "predicate_failed"),
    ({"input": "segments_gate", "state": "failed", "detail": {"reason": "not mapped to the monotonic clock"}},
     "integrity"),
    ({"input": "admitted", "state": "failed"}, "predicate_failed"),
    ({"input": "epochs", "state": "failed"}, "predicate_failed"),
    ({"input": "chain_check_main", "state": "failed", "detail": {"outcome": "MISSING"}}, "predicate_failed"),
    ({"input": "chain_check_union", "state": "failed", "detail": {"outcome": "INCONCLUSIVE",
                                                                  "missing_certain_groups": 2}}, "predicate_failed"),
    ({"input": "chain_check_main", "state": "missing"}, "not_assessed"),
    ({"input": "coverage_dev", "state": "failed", "detail": "the session has no capture in that hour"},
     "predicate_failed"),
    ({"input": "seal", "state": "failed"}, "predicate_failed"),
    ({"input": "seal_second", "state": "missing"}, "not_assessed"),
    ({"input": "union_record", "state": "missing", "detail": "no union record yet"}, "not_assessed"),
    ({"input": "bin_windows", "state": "failed", "detail": "gap"}, "predicate_failed"),
    ({"input": "bin_windows", "state": "missing"}, "not_assessed"),
    ({"input": "union", "state": "not_eligible"}, "predicate_failed"),
    ({"input": "union", "state": "unknown"}, "evidence_incomplete"),
    ({"input": "union", "state": "invalid"}, "integrity"),
    ({"input": "chain_check_main", "state": "its statement does not match its state"}, "integrity"),
    ({"input": "seal", "at": "20261016", "state": "absent from the label"}, "integrity"),
    ({"input": "epochs", "state": "leg UP absent from a passed result"}, "integrity"),
    ({"input": "trades_tape_main", "state": "absent from the label (an older label format; a newer version "
                                            "follows)"}, "label_absent"),
    ({"input": "seal", "state": "invalid"}, "integrity"),
    ({"label": "absent", "detail": None}, "label_absent"),
    ({"label": "invalid", "detail": {}}, "integrity"),
    ({"label": "unpinned", "detail": {}}, "request"),
    ({"label": "the window is neither covered nor not_captured"}, "integrity"),
    ({"freshness": "evidence changed since the label", "keys": []}, "freshness"),
    ({"input": "a new kind", "state": "failed"}, "unclassified"),
    ("not a dict", "unclassified"),
])
def test_every_reason_has_its_class(reason, cls):
    assert R.classify_reason(reason) == cls


def test_the_item_category_and_its_precedence():
    assert R.categorize("eligible", []) == (None, [])
    assert R.categorize("not_eligible", []) == ("unclassified", [])          # empty never means not_assessed
    assert R.categorize("not_captured", []) == ("no_capture", [])
    assert R.categorize("stale", [{"freshness": "x"}])[0] == "freshness"
    a = {"input": "admitted", "state": "failed"}
    tool = seg("unvalidated", reason="run failed")
    new = {"input": "a new kind", "state": "failed"}
    inc = seg("unvalidated", reason="inventory incomplete")
    assert R.categorize("not_eligible", [tool, a]) == ("predicate_failed", ["not_assessed", "predicate_failed"])
    assert R.categorize("not_eligible", [tool, new])[0] == "unclassified"  # unknown causes stay visible
    assert R.categorize("not_eligible", [tool, inc])[0] == "evidence_incomplete"
    assert R.categorize("invalid", [a, {"input": "seal", "state": "invalid"}])[0] == "integrity"


def test_select_and_export_carry_the_categories(tmp_path):
    roots, drive = world(tmp_path, cov_status="unknown")
    produce(tmp_path, roots, drive)
    it = get(items(tmp_path, roots), W, "UP")
    assert it["state"] == "not_eligible" and it["category"] == "predicate_failed" and "predicate_failed" in \
        it["reason_classes"]
    man = R.export(tmp_path / "out", [it], roots)
    assert man["excluded"][0]["category"] == "predicate_failed" and man["classification_version"] == 1


# ---------------------------------------------------------------- F4: the chain disclosure
D1, D2 = "20261016", "20261017"
T1 = calendar.timegm(time.strptime(D1, "%Y%m%d"))


def row(w, outcome=None, core=100, miss=0, sampled=True, reason=None):
    if outcome is None:
        return {"window_ts": w, "sampled": sampled, "checked": False, "reason": reason or "not sampled"}
    src = {s: {"outcome": outcome, "core_groups": core, "missing_certain_groups": miss} for s in R.CHAIN_SOURCES}
    return {"window_ts": w, "sampled": True, "checked": True, "sources": src}


def day_label(chain, day, special=None, name=None, extra=None):
    t0 = calendar.timegm(time.strptime(day, "%Y%m%d"))
    rows = [(special or {}).get(t0 + 900 * k) or row(t0 + 900 * k) for k in range(96)]
    doc = {"tool": "pm_chain_coverage.py", "day": day, "windows": rows, **(extra or {})}
    p = chain / (name or f"pm_chain_coverage_{day}.json")
    p.write_text(json.dumps(doc))
    for r in rows:
        if r.get("checked"):
            (chain / f"pm_chain_{r['window_ts']}.json").write_text(json.dumps({
                "tool": "pm_chain_check.py", "window_ts": r["window_ts"], "outcome": r["sources"]}))
    return p


def item(chain, w, leg="UP", day=D1, label_name=None):
    rp = chain / f"pm_chain_{w}.json"
    lab = chain / (label_name or f"pm_chain_coverage_{day}.json")
    inp = {"kind": "chain_check_main", "file": f"chain:{rp.name}",
           "sha256": hashlib.sha256(rp.read_bytes()).hexdigest() if rp.exists() else None,
           "day_label": f"chain:{lab.name}", "day_label_sha256": hashlib.sha256(lab.read_bytes()).hexdigest()}
    return {"use": "trades_tape_main", "window_ts": w, "session": "1_aa", "leg": leg, "statement": "x",
            "_win": {"trades_tape_main": {"inputs": [inp]}}}


@pytest.fixture
def chain(tmp_path):
    c = tmp_path / "chain"
    c.mkdir()
    return c


def disclose(chain, start, end, its):
    return R.chain_disclosure({"chain": str(chain)}, {"start_ts": start, "end_ts": end}, its)


def test_totals_are_pre_selection_and_count_each_window_once(chain):
    a, b = T1 + 900, T1 + 4 * 900
    day_label(chain, D1, {a: row(a, "MISSING", 200, 3), b: row(b, "NO_CERTAIN_MISS", 100, 0)})
    day_label(chain, D2)
    full = disclose(chain, T1, T1 + 2 * 86400, [item(chain, a), item(chain, a, "DN"), item(chain, b)])
    one = disclose(chain, T1, T1 + 2 * 86400, [item(chain, b)])           # filtered items; a whole day excluded
    assert full["totals"] == one["totals"] and full["problems"] == one["problems"] == []
    t = full["totals"]["main"]
    assert (t["expected"], t["checked"], t["conclusive"], t["missing"]) == (192, 2, 2, 1)
    assert (t["core_groups"], t["missing_certain_groups"], t["ratio"]) == (300, 3, 0.01)
    part = disclose(chain, T1 + 900, T1 + 1800, [item(chain, a)])          # a partial day: one window
    assert part["totals"]["main"]["expected"] == 1 and part["totals"]["main"]["core_groups"] == 200


def test_zero_denominators_and_inconclusive_with_verified_misses(chain):
    a = T1 + 900
    day_label(chain, D1, {a: row(a, "INCONCLUSIVE", 0, 4)})
    t = disclose(chain, T1, T1 + 86400, [])["totals"]["main"]
    assert t["ratio"] is None and t["conclusive"] == 0
    assert (t["inconclusive"], t["inconclusive_with_verified_misses"], t["inconclusive_verified_missing_groups"]) == \
        (1, 1, 4)


def test_a_missing_day_label_is_pending(chain):
    d = disclose(chain, T1, T1 + 86400, [])
    assert any("chain coverage pending" in x for x in d["problems"]) and d["day_labels"][0]["pending"]


def test_v2_is_preferred_only_when_valid(chain):
    a = T1 + 900
    base = day_label(chain, D1)
    v2 = chain / f"pm_chain_coverage_{D1}_v2.json"
    v2.write_text("{corrupt")
    assert disclose(chain, T1, T1 + 86400, [])["problems"]                 # corrupt v2: no fallback to the base
    day_label(chain, D1, {a: row(a, "NO_CERTAIN_MISS")}, name=v2.name, extra={"supersedes": {
        "file": base.name, "sha256": "0" * 64}})
    assert any("does not name the existing base" in x for x in disclose(chain, T1, T1 + 86400, [])["problems"])
    day_label(chain, D1, {a: row(a, "NO_CERTAIN_MISS")}, name=v2.name, extra={"supersedes": {
        "file": base.name, "sha256": hashlib.sha256(base.read_bytes()).hexdigest()}})
    d = disclose(chain, T1, T1 + 86400, [])
    assert d["problems"] == [] and d["day_labels"][0]["version"] == 2 and d["totals"]["main"]["checked"] == 1


def test_disagreements_are_problems(chain):
    a, b = T1 + 900, T1 + 1800
    day_label(chain, D1, {a: row(a, "MISSING", 100, 1)})
    (chain / f"pm_chain_{a}.json").write_text(json.dumps({"tool": "pm_chain_check.py", "window_ts": a, "outcome": {
        s: {"outcome": "NO_CERTAIN_MISS", "core_groups": 100, "missing_certain_groups": 0} for s in R.CHAIN_SOURCES}}))
    assert any("disagree" in x for x in disclose(chain, T1, T1 + 86400, [])["problems"])
    (chain / f"pm_chain_{b}.json").write_text("{}")                        # a report the day label calls unchecked
    it = item(chain, b)
    assert any("unchecked whose report" in x for x in disclose(chain, T1, T1 + 86400, [it])["problems"])
    other = item(chain, b)
    other["_win"]["trades_tape_main"]["inputs"][0]["day_label_sha256"] = "f" * 64
    assert any("another chain day label" in x for x in disclose(chain, T1, T1 + 86400, [other])["problems"])
    assert any("outside the universe" in x for x in disclose(chain, T1, T1 + 900, [item(chain, b)])["problems"])


def test_evidence_that_changes_or_appears_during_the_export_is_detected(chain):
    a = T1 + 900
    day_label(chain, D1, {a: row(a, "MISSING", 100, 1)})
    d = disclose(chain, T1, T1 + 2 * 86400, [item(chain, a)])
    assert R.chain_recheck({"chain": str(chain)}, d) == []
    (chain / f"pm_chain_{a}.json").write_text((chain / f"pm_chain_{a}.json").read_text() + " ")
    (chain / f"pm_chain_coverage_{D1}_v2.json").write_text("{}")
    day_label(chain, D2)                                                   # the pending day's label appears
    late = R.chain_recheck({"chain": str(chain)}, d)
    assert any("changed during the export" in x for x in late) and any("newer chain coverage" in x for x in late)
    assert any("appeared during the export" in x for x in late)


def test_a_trade_tape_export_needs_its_universe_and_is_conforming_only_with_valid_chain_evidence(tmp_path):
    roots, drive = world(tmp_path)
    chain = Path(roots["chain"])
    rp = chain / f"pm_chain_{W}.json"
    rep = json.loads(rp.read_text())
    src = {s: {"outcome": "NO_CERTAIN_MISS", "core_groups": 100, "missing_certain_groups": 0}
           for s in R.CHAIN_SOURCES}
    rp.write_text(json.dumps({**rep, "outcome": src}))
    day = time.strftime("%Y%m%d", time.gmtime(W))
    t0 = calendar.timegm(time.strptime(day, "%Y%m%d"))
    rows = [row(t0 + 900 * k) for k in range(96)]
    rows[(W - t0) // 900] = {"window_ts": W, "sampled": True, "checked": True, "sources": src}
    (chain / f"pm_chain_coverage_{day}.json").write_text(json.dumps({"tool": "pm_chain_coverage.py", "day": day,
                                                                      "windows": rows}))
    produce(tmp_path, roots, drive)                                         # the labels bind that day label
    its = items(tmp_path, roots, use="trades_tape_main")
    up = get(its, W, "UP")
    with pytest.raises(ValueError, match="universe"):
        R.export(tmp_path / "x", [up], roots)
    man = R.export(tmp_path / "out", [up], roots, universe={"start_ts": W, "end_ts": W + 900})
    assert man["status"] == "conforming", man["nonconforming_reasons"]
    assert man["chain_check"]["totals"]["main"]["conclusive"] == 1 and (tmp_path / "out" / "manifest.json").exists()
    assert "Binance" in R.export(tmp_path / "b", [get(items(tmp_path, roots, use="binance_trades"), W, None)],
                                 roots)["claim_scope"]                     # B3
