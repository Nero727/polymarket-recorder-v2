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
    assert min(R.reason_classes(reason), key=R.CLASS_ORDER.index) == cls      # its smallest class is its class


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
    mixed = seg("validated", unqualified_reasons=["no G10 evidence", "G10 coverage below the floors for ..1"])
    assert R.categorize("not_eligible", [mixed]) == ("predicate_failed", ["predicate_failed", "not_assessed"])


def test_select_and_export_carry_the_categories(tmp_path):
    roots, drive = world(tmp_path, cov_status="unknown")
    produce(tmp_path, roots, drive)
    it = get(items(tmp_path, roots), W, "UP")
    assert it["state"] == "not_eligible" and it["category"] == "predicate_failed" and "predicate_failed" in \
        it["reason_classes"]
    man = R.export(tmp_path / "out", [it], roots)
    assert man["excluded"][0]["category"] == "predicate_failed" and man["classification_version"] == 1
    ov = R.export(tmp_path / "ov", [it], roots, override=R.Override("study X needs it"))   # read entries too
    assert ov["read"][0]["reasons"] == it["reasons"] and ov["read"][0]["category"] == "predicate_failed"


# ---------------------------------------------------------------- F4: the chain disclosure
D1, D2 = "20261016", "20261017"
T1 = calendar.timegm(time.strptime(D1, "%Y%m%d"))


def row(w, outcome=None, core=100, miss=0, sampled=None, reason=None):
    sampled = R.chain_sampled(w) if sampled is None else sampled          # the sampling rule (#179r2 R1)
    if outcome is None:
        return {"window_ts": w, "sampled": sampled, "checked": False, "reason": reason or "not sampled"}
    src = {s: {"outcome": outcome, "core_groups": core, "missing_certain_groups": miss} for s in R.CHAIN_SOURCES}
    return {"window_ts": w, "sampled": sampled, "checked": True, "sources": src}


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
    day_label(chain, D1, {a: row(a, "INCONCLUSIVE", 4, 4)})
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
    rows[(W - t0) // 900] = {"window_ts": W, "sampled": R.chain_sampled(W), "checked": True, "sources": src}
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


# ---------------------------------------------------------------- #179r2 R1-R3
A = next(T1 + 900 * k for k in range(4) if R.chain_sampled(T1 + 900 * k))   # the sampled window of D1's first hour
U1 = {"start_ts": T1, "end_ts": T1 + 86400}


def _src(rows, i, s, **kw):
    rows[i]["sources"][s].update(kw)


def _drop(rows, i, k):
    for o in rows[i]["sources"].values():
        o.pop(k)


MALFORMED = {                                       # (the rows, the index of A) -> mutated in place
    "sampled absent": lambda rows, i: rows[i].pop("sampled"),
    "sampled a string": lambda rows, i: rows[i].update(sampled="true"),
    "sampled an integer": lambda rows, i: rows[i].update(sampled=1),
    "sampled against the rule": lambda rows, i: rows[i].update(sampled=False),
    "checked absent": lambda rows, i: rows[i].pop("checked"),
    "checked a string": lambda rows, i: rows[i].update(checked="true"),
    "checked an integer": lambda rows, i: rows[i].update(checked=1),
    "core_groups absent": lambda rows, i: _drop(rows, i, "core_groups"),
    "missing_certain_groups absent": lambda rows, i: _drop(rows, i, "missing_certain_groups"),
    "both counts absent": lambda rows, i: [_drop(rows, i, k) for k in ("core_groups", "missing_certain_groups")],
    "core_groups a string": lambda rows, i: _src(rows, i, "main", core_groups="100"),
    "core_groups a boolean": lambda rows, i: _src(rows, i, "backup", core_groups=True),
    "core_groups a float": lambda rows, i: _src(rows, i, "union", core_groups=100.0),
    "a negative count": lambda rows, i: _src(rows, i, "union", missing_certain_groups=-1),
    "misses above core": lambda rows, i: _src(rows, i, "main", outcome="MISSING", missing_certain_groups=101),
    "MISSING without misses": lambda rows, i: _src(rows, i, "main", outcome="MISSING"),
    "NO_CERTAIN_MISS with misses": lambda rows, i: _src(rows, i, "backup", missing_certain_groups=2),
    "INCONCLUSIVE with one count": lambda rows, i: (_src(rows, i, "main", outcome="INCONCLUSIVE"),
                                                    rows[i]["sources"]["main"].pop("core_groups")),
    "an unknown outcome": lambda rows, i: _src(rows, i, "main", outcome="OK"),
    "a source absent": lambda rows, i: rows[i]["sources"].pop("union"),
    "an extra source": lambda rows, i: rows[i]["sources"].update(other={"outcome": "INCONCLUSIVE"}),
    "sources not a dict": lambda rows, i: rows[i].update(sources=[]),
    "an unchecked row without its reason": lambda rows, i: rows[i + 1].pop("reason"),
    "an unchecked row with an empty reason": lambda rows, i: rows[i + 1].update(reason=""),
    "window_ts a string": lambda rows, i: rows[i].update(window_ts=str(A)),
    "window_ts absent": lambda rows, i: rows[i].pop("window_ts"),
    "window_ts duplicated": lambda rows, i: rows[i + 1].update(window_ts=A),
    "a row not a dict": lambda rows, i: rows.__setitem__(i, [A]),
    "95 rows": lambda rows, i: rows.pop(),
}


@pytest.mark.parametrize("case", sorted(MALFORMED))
def test_malformed_chain_evidence_is_never_conforming_and_never_counted(chain, tmp_path, case):
    p = day_label(chain, D1, {A: row(A, "NO_CERTAIN_MISS", 100, 0)})
    doc = json.loads(p.read_text())
    i = (A - T1) // 900
    MALFORMED[case](doc["windows"], i)
    r = doc["windows"][i]
    if isinstance(r, dict) and isinstance(r.get("sources"), dict):     # the report agrees: only the schema is wrong
        (chain / f"pm_chain_{A}.json").write_text(json.dumps({"tool": "pm_chain_check.py", "window_ts": A,
                                                              "outcome": r["sources"]}))
    p.write_text(json.dumps(doc))
    d = disclose(chain, T1, T1 + 86400, [])                           # no exception, whatever the row holds
    assert d["problems"]
    for s in R.CHAIN_SOURCES:                                          # nothing invented: no zero is a measurement
        t = d["totals"][s]
        assert (t["sampled"], t["checked"], t["core_groups"], t["ratio"]) == (0, 0, 0, None)
        assert t["unchecked"] == {"day label invalid": 96}
    man = R.export(tmp_path / "x", [], {"chain": str(chain)}, universe=U1, use="trades_tape_main")
    assert man["status"] == "nonconforming" and (tmp_path / "x" / "manifest.json.nonconforming").exists()


def test_an_inconclusive_source_without_counts_is_valid_and_verifies_no_miss(chain):
    r = row(A, "INCONCLUSIVE")
    for o in r["sources"].values():                                    # pm_chain_check's early outcomes: no counts
        del o["core_groups"], o["missing_certain_groups"]
    day_label(chain, D1, {A: r})
    d = disclose(chain, T1, T1 + 86400, [])
    t = d["totals"]["union"]
    assert d["problems"] == []
    assert (t["sampled"], t["checked"], t["inconclusive"], t["inconclusive_with_verified_misses"]) == (24, 1, 1, 0)
    assert (t["conclusive"], t["core_groups"], t["ratio"]) == (0, 0, None)


def test_a_v2_base_or_an_items_absent_report_that_changes_during_the_export_is_detected(chain, tmp_path,
                                                                                       monkeypatch):
    base = day_label(chain, D1)
    good = base.read_bytes()
    day_label(chain, D1, {A: row(A, "NO_CERTAIN_MISS")}, name=f"pm_chain_coverage_{D1}_v2.json",
              extra={"supersedes": {"file": base.name, "sha256": hashlib.sha256(good).hexdigest()}})
    roots = {"chain": str(chain)}
    man = R.export(tmp_path / "ok", [], roots, universe=U1, use="trades_tape_main")
    assert man["status"] == "conforming", man["nonconforming_reasons"]
    assert man["chain_check"]["day_labels"][0]["base"] == {"file": base.name,
                                                          "sha256": hashlib.sha256(good).hexdigest()}
    real = R.chain_disclosure
    b = A + 900                                                        # unchecked; the item used no report
    it = {**item(chain, b), "state": "not_eligible"}                   # excluded; its chain evidence still bound
    acts ={"changed": lambda: base.write_bytes(good + b" "), "removed": base.unlink,
            "report": lambda: (chain / f"pm_chain_{b}.json").write_text("{}")}
    for name, act in acts.items():
        base.write_bytes(good)
        (chain / f"pm_chain_{b}.json").unlink(missing_ok=True)

        def during(*a, act=act):
            d = real(*a)
            act()                                                      # while the events are written
            return d
        monkeypatch.setattr(R, "chain_disclosure", during)
        man = R.export(tmp_path / name, [it] if name == "report" else [], roots, universe=U1, use="trades_tape_main")
        assert man["status"] == "nonconforming" and any("changed during the export" in x
                                                        for x in man["nonconforming_reasons"]), name
        assert not (tmp_path / name / "manifest.json").exists()
        assert (tmp_path / name / "events.jsonl.gz.nonconforming").exists()


def test_an_empty_trade_selection_keeps_its_disclosure_and_ambiguous_uses_are_refused(chain, tmp_path):
    roots = {"chain": str(chain)}
    man = R.export(tmp_path / "pending", [], roots, universe=U1, use="trades_tape_main")
    assert man["status"] == "nonconforming" and any("pending" in x for x in man["nonconforming_reasons"])
    assert man["chain_check"]["totals"]["main"]["expected"] == 96
    day_label(chain, D1, {A: row(A, "MISSING", 100, 2)})
    man = R.export(tmp_path / "valid", [], roots, universe=U1, use="trades_tape_union")
    assert man["status"] == "conforming" and man["use"] == "trades_tape_union"
    assert man["chain_check"]["totals"]["union"]["missing_certain_groups"] == 2 and man["claim"]
    trade = item(chain, A)
    (chain / f"pm_chain_coverage_{D1}.json").write_text("{not json")
    man = R.export(tmp_path / "invalid", [], roots, universe=U1, use="trades_tape_main")
    assert man["status"] == "nonconforming" and man["chain_check"]["totals"]["main"]["unchecked"] == {
        "day label invalid": 96}
    book = {**trade, "use": "book_m"}
    refused = {"no use": ([], {"universe": U1}), "book first": ([book, trade], {"universe": U1}),
               "trade first": ([trade, book], {"universe": U1}),
               "use against items": ([trade], {"universe": U1, "use": "book_m"}),
               "unknown use": ([], {"use": "trades_tape_backup"}), "no use key": ([{"window_ts": A}], {}),
               "no universe": ([], {"use": "trades_tape_main"}),
               "inverted universe": ([], {"use": "trades_tape_main", "universe": {"start_ts": T1, "end_ts": T1}}),
               "boolean universe": ([], {"use": "trades_tape_main", "universe": {"start_ts": True, "end_ts": T1}}),
               "infinite universe": ([], {"use": "trades_tape_main",
                                          "universe": {"start_ts": T1, "end_ts": float("inf")}})}
    for name, (its, kw) in refused.items():
        with pytest.raises(ValueError):
            R.export(tmp_path / "r" / name, its, roots, **kw)
        assert not (tmp_path / "r" / name).exists(), name              # refused before anything is written
