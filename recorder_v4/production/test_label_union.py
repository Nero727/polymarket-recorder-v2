"""Tests of label format 4 (eligibility.py: trades_tape_union, boundary_clock) and the reader's trades_tape_union use
(rv4_research.py), over a real union record of union_windows.py (DESIGN_RESEARCH_READY.md H1-H3; QMS #174 L1-L7 with
R1-R3).  Run: python -m pytest -q test_label_union.py"""
import hashlib
import json
import math
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import eligibility as E  # noqa: E402
import rv4_research as R  # noqa: E402
import union_windows as U  # noqa: E402
from test_union_windows import BOOT, H, OTHER, T0, TODAY, UP, DN, W, World, mono, trade  # noqa: E402,F401

DAY = H[:8]


def md5s(d: Path) -> dict:
    return {p.name: hashlib.md5(p.read_bytes()).hexdigest() for p in d.glob("*.json")}


def csv(t, f5=2e-6, f6=-3e-6, f11=3e-4, f12=3e-4, leap="Normal"):
    return json.dumps({"t": t, "chrony_tracking_csv": f"A9FEA97B,169.254.169.123,4,{t - 10},{f5},{f6},5e-06,-12.3,"
                                                       f"0.001,0.2,{f11},{f12},16.2,{leap}"})


class LW:
    """A union world with its union record, the label inputs around it, a label and the reader's roots."""

    def __init__(self, tmp: Path):
        self.w = World(tmp / "u")
        self.w.S = self.w.add("dev", -3600, 7200)
        self.w.B = self.w.add("second", -3599, 7200)
        self.tmp = tmp
        self.chain, self.bw, self.ntp, self.labels = (tmp / k for k in ("chain", "bw", "ntp", "labels"))
        for d in (self.chain, self.bw, self.ntp, self.labels):
            d.mkdir(parents=True, exist_ok=True)
        self.chrony = [csv(W - 30), csv(W + 30), csv(W + 900 - 20), csv(W + 900 + 50)]
        self.chain_outcome = {"main": {"outcome": "NO_CERTAIN_MISS", "core_groups": 10, "missing_certain_groups": 0},
                              "union": {"outcome": "NO_CERTAIN_MISS", "core_groups": 10, "missing_certain_groups": 0}}
        self.tokens = {"UP": UP, "DN": DN}

    def build(self, union=True):
        w = self.w
        w.both(1000, "0xa", lag=0.5)
        w.both(1200, "0xb", lag=-2)
        w.msg(w.S, 1300, trade("0xc"))
        w.both(1100, "0xd", asset=DN)
        w.build()
        res = json.loads(w.result.read_text())
        res["windows"][0].update(qualified=True, unqualified_reasons=[])
        res["inputs"] = []
        w.result.write_text(json.dumps(res))
        if union:
            w.run()
        self.inputs()

    def inputs(self):
        (self.w.boot / f"chrony_{DAY}.jsonl").write_text("".join(x + "\n" for x in self.chrony))
        (self.chain / f"pm_chain_{W}.json").write_text(json.dumps({"tool": "pm_chain_check.py", "window_ts": W,
                                                                  "tokens": self.tokens, "outcome": self.chain_outcome}))

    def store(self, drive2=True):
        w = self.w
        return E.Store(w.seg, w.cov, w.raw / "dev", w.seals / "dev", md5s(w.seals / "dev"), self.chain, bw=self.bw,
                       union=w.out, health=w.boot, ntp=self.ntp, seals2=w.seals / "second",
                       drive2_md5=md5s(w.seals / "second") if drive2 else None)

    def label(self, **kw):
        vs = E.versions(self.labels, H)
        prev = (vs[-1][0], vs[-1][1].name, vs[-1][1].digest()) if vs else None   # (k, name, content sha)
        doc = E.build(self.store(**kw), H, prev, T0 + 10 ** 6)
        E.write_once(self.labels / f"eligibility_{H}_v{doc['version']}.json", doc)
        return doc

    @property
    def roots(self):
        w = self.w
        return {"seg": w.seg, "cov": w.cov, "raw": w.raw / "dev", "seals": w.seals / "dev", "chain": self.chain,
                "bw": self.bw, "union": w.out, "health": w.boot, "ntp": self.ntp, "seals2": w.seals / "second",
                "union_raw": w.raw, "union_mindex": w.mindex, "union_seals": w.seals}

    def items(self, **kw):
        return {it["leg"]: it for it in R.select(self.labels, self.roots, W, W + 1, use="trades_tape_union", **kw)}


def rec_of(doc, kind, w=W):
    win = next(x for x in doc["windows"] if x["window_ts"] == w)
    return next(x for x in win["trades_tape_union"]["inputs"] if x["kind"] == kind)


def tape_of(doc, w=W):
    return next(x for x in doc["windows"] if x["window_ts"] == w)["trades_tape_union"]


@pytest.fixture
def lw(tmp_path):
    x = LW(tmp_path)
    x.build()
    return x


# ------------------------------------------------------------------ the label (L1-L3)
def test_the_label_carries_the_union_use_and_a_covered_leg_is_eligible(lw):
    doc = lw.label()
    assert doc["label_format"] == 4 and "trades_tape_union" in doc["uses_supported"]
    t = tape_of(doc)
    assert {x["kind"]: x["state"] for x in t["inputs"]} == {
        "segments_gate": "passed", "coverage_dev": "passed", "seal": "passed", "union_record": "passed",
        "seal_second": "passed", "chain_check_union": "passed"}
    assert t["statement"] == "checked_no_certain_misses_union"
    assert t["legs"]["UP"]["state"] == "covered" and t["legs"]["UP"]["counts"]["main_only"] == 1
    its = lw.items()
    assert its["UP"]["state"] == "eligible" and its["DN"]["state"] == "eligible"
    assert its["UP"]["statement"] == "checked_no_certain_misses_union"


def test_the_events_are_the_recomputed_outputs_with_both_receipts(lw):
    lw.label()
    ev = list(R.events(lw.items()["UP"], lw.roots))
    assert [(e["provenance"], e["event"]["transaction_hash"]) for e in ev] == [("pair", "0xa"), ("pair", "0xb"),
                                                                              ("main_only", "0xc")]
    assert (ev[1]["m"], ev[1]["m_main"], ev[1]["m_backup"]) == (mono(1198), mono(1200), mono(1198))
    man = R.export(lw.tmp / "exp", [lw.items()["UP"]], lw.roots, universe={"start_ts": W, "end_ts": W + 900})
    assert man["read"][0]["records"] == 3 and man["read"][0]["union_record"]["sha256"]


def test_no_union_record_is_missing_and_unknown(tmp_path):
    x = LW(tmp_path)
    x.build(union=False)
    doc = x.label()
    assert rec_of(doc, "union_record")["state"] == "missing" and x.items()["UP"]["state"] == "unknown"


def test_a_union_record_bound_to_another_segments_result_is_invalid(lw):
    res = json.loads(lw.w.result.read_text())
    res["note"] = "changed after the union record"
    lw.w.result.write_text(json.dumps(res))
    doc = lw.label()
    assert rec_of(doc, "union_record")["state"] == "invalid" and "stale" in rec_of(doc, "union_record")["detail"]
    assert lw.items()["UP"]["state"] == "invalid"


def test_an_unknown_union_leg_is_unknown(tmp_path):
    x = LW(tmp_path)
    x.w.ss[x.w.B]["attributed"] = False
    x.build()
    x.label()
    assert x.items()["UP"]["state"] == "unknown"


def test_a_backup_not_complete_in_the_second_seal_is_not_eligible(lw):
    p = lw.w.seals / "second" / f"{DAY}.json"
    d = json.loads(p.read_text())
    d["sessions"][lw.w.B[1]]["status"] = "incomplete"
    p.write_text(json.dumps(d))
    doc = lw.label()
    assert rec_of(doc, "seal_second")["state"] == "failed"


def test_an_unavailable_second_seal_listing_is_missing(lw):
    doc = lw.label(drive2=False)
    assert rec_of(doc, "seal_second")["state"] == "missing" and lw.items()["UP"]["state"] == "unknown"


def test_an_inconclusive_chain_report_without_tokens_passes_not_checked_for_both_sources(tmp_path):
    x = LW(tmp_path)
    x.tokens = None
    x.chain_outcome = {s: {"outcome": "INCONCLUSIVE", "reasons": ["inputs_expired"]} for s in ("main", "backup",
                                                                                               "union")}
    x.build()
    doc = x.label()
    win = next(w for w in doc["windows"] if w["window_ts"] == W)
    main = next(i for i in win["trades_tape_main"]["inputs"] if i["kind"] == "chain_check_main")
    assert (main["state"], main["statement"]) == ("passed", "not_checked")          # format 3 made this invalid
    assert (rec_of(doc, "chain_check_union")["state"], tape_of(doc)["statement"]) == ("passed", "not_checked")
    assert x.items()["UP"]["state"] == "eligible" and x.items()["UP"]["statement"] == "not_checked"


def test_a_union_miss_fails_the_union_use(tmp_path):
    x = LW(tmp_path)
    x.chain_outcome["union"] = {"outcome": "MISSING", "core_groups": 10, "missing_certain_groups": 2}
    x.build()
    x.label()
    assert x.items()["UP"]["state"] == "not_eligible"


# ------------------------------------------------------------------ the reader's freshness and replay (R1, R2)
def test_valid_new_coverage_with_the_same_counts_makes_the_item_stale(lw):
    lw.label()
    f = lw.w.cov / f"coverage_second_{H}.json"
    f.write_text(f.read_text().replace('"namespace"', '"note": "x", "namespace"'))
    it = lw.items()["UP"]
    assert it["state"] == "stale" and any("dependency file:" in k for r in it["reasons"] for k in r.get("keys", []))
    with pytest.raises(R.IntegrityError):
        list(R.events(it, lw.roots, override=R.Override("test")))


def test_an_old_relevant_session_added_before_any_rerun_refuses_admission(lw):
    lw.label()
    old = lw.w.raw / "second" / f"session_{T0 - 50000}_cc"
    old.mkdir()
    (old / "session_manifest.json").write_text(json.dumps({"anchor_mono_ns": mono(-3000)}))
    it = lw.items()["UP"]
    assert it["state"] == "stale"
    with pytest.raises(R.IntegrityError):
        list(R.events(it, lw.roots, override=R.Override("test")))


def test_a_newer_union_version_makes_the_hour_stale_with_no_fallback(lw):
    lw.label()
    f = lw.w.cov / f"coverage_second_{H}.json"
    f.write_text(f.read_text().replace('"namespace"', '"note": "x", "namespace"'))
    lw.w.run()                                                     # v2
    it = lw.items()["UP"]
    assert it["state"] == "stale" and any("union_" in k and "_v2.json" in k
                                          for r in it["reasons"] for k in r.get("keys", []))
    with pytest.raises(R.IntegrityError):
        list(R.events(it, lw.roots, override=R.Override("test")))


def test_a_historical_pin_refuses_changed_evidence(lw):
    lw.label()
    pin = R.sha256(lw.labels / f"eligibility_{H}_v1.json")
    assert len(list(R.events(lw.items(as_of={H: pin})["UP"], lw.roots))) == 3
    f = lw.w.cov / f"coverage_second_{H}.json"
    f.write_text(f.read_text().replace('"namespace"', '"note": "x", "namespace"'))
    it = lw.items(as_of={H: pin})["UP"]
    assert it["mode"] == "historical"
    with pytest.raises(R.IntegrityError):
        list(R.events(it, lw.roots))


def test_conflicting_main_boot_evidence_is_refused_before_any_output(lw):
    lw.label()
    rec = {"format": 2, "generation": "0" * 32, "boot_id": OTHER, "t": float(T0), "m_ns": 2, "reason": "change",
           "units": {"recorder_v4": {"status": "observed", "pid": 99, "start_ticks": 5,
                                     "sessions": [f"dev/session_{lw.w.S[1]}"]},
                     "recorder_v4_aux": {"status": "inactive"}}}
    with open(lw.w.boot / "session_boot_20261015.jsonl", "a") as fh:
        fh.write(json.dumps(rec, sort_keys=True) + "\n")
    with pytest.raises(R.IntegrityError):
        list(R.events(lw.items()["UP"], lw.roots, override=R.Override("test")))


def test_a_mapping_or_asset_that_differs_from_the_recomputation_is_refused(lw):
    doc = lw.label()
    p = lw.labels / f"eligibility_{H}_v1.json"
    win = next(x for x in doc["windows"] if x["window_ts"] == W)
    win["mapped"]["m0"] += 1
    p.write_text(json.dumps(doc))
    with pytest.raises(R.IntegrityError, match="m0"):
        list(R.events(lw.items()["UP"], lw.roots, override=R.Override("test")))
    win["mapped"]["m0"] -= 1
    win["trades_tape_union"]["legs"]["UP"]["asset"] = DN
    p.write_text(json.dumps(doc))
    with pytest.raises(R.IntegrityError, match="asset"):
        list(R.events(lw.items()["UP"], lw.roots, override=R.Override("test")))


def test_a_union_record_of_another_producer_version_is_refused(lw, monkeypatch, tmp_path):
    lw.label()
    other = tmp_path / "other_union_windows.py"
    other.write_text("# another version\n")
    monkeypatch.setattr(U, "__file__", str(other))
    with pytest.raises(R.IntegrityError, match="another union_windows.py"):
        list(R.events(lw.items()["UP"], lw.roots))


# ------------------------------------------------------------------ H2 (L4, R3)
def bc(doc, k=0):
    return tape_of(doc)["boundary_clock"]["boundaries"][k]


def test_the_boundary_clock_is_estimated_from_the_samples_around_each_boundary(lw):
    doc = lw.label()
    b0 = bc(doc)
    assert b0["state"] == "estimated" and b0["before"]["t"] == W - 30 and b0["after"]["t"] == W + 30
    assert b0["figure_s"] == pytest.approx(2e-6 + 3e-4 / 2 + 3e-4)
    assert b0["before"]["offset"] == 0 and len(b0["before"]["sha256"]) == 64
    assert bc(doc, 1)["state"] == "estimated"
    assert "Not a certified tolerance" in tape_of(doc)["boundary_clock"]["wording"]


@pytest.mark.parametrize("bad", [dict(f12="nan"), dict(f11="inf"), dict(f12=-1e-4), dict(f11=-1e-4),
                                 dict(leap="Insert second")])
def test_a_malformed_or_abnormal_sample_never_gives_an_estimate(tmp_path, bad):
    x = LW(tmp_path)
    x.chrony = [csv(W - 30, **bad), csv(W + 30), csv(W + 900 - 20), csv(W + 900 + 50)]
    x.build()
    assert bc(x.label())["state"] == "unknown"


def test_a_malformed_sample_time_never_gives_an_estimate(tmp_path):
    x = LW(tmp_path)
    x.chrony = [csv(W - 30).replace(f'"t": {W - 30}', '"t": "soon"'), csv(W + 30), csv(W + 900 - 20)]
    x.build()
    b0 = bc(x.label())
    assert b0["state"] == "unknown" and b0["before"] is None


@pytest.mark.parametrize("sign", [1, -1])
def test_a_last_offset_jump_larger_than_the_figure_is_unknown_in_either_direction(tmp_path, sign):
    x = LW(tmp_path)
    x.chrony = [csv(W - 30, f6=0.0), csv(W + 30, f6=sign * 0.01), csv(W + 900 - 20), csv(W + 900 + 50)]
    x.build()
    b0 = bc(x.label())
    assert b0["state"] == "unknown" and "last offset" in b0["reasons"][0]


def test_a_sample_further_than_60_s_does_not_count(tmp_path):
    x = LW(tmp_path)
    x.chrony = [csv(W - 61), csv(W + 30), csv(W + 900 - 20), csv(W + 900 + 50)]
    x.build()
    assert bc(x.label())["state"] == "unknown"


def test_the_f2_run_is_recorded_and_a_consistent_run_without_a_bound_is_malformed(lw):
    (lw.ntp / f"ntp_{H}.json").write_text(json.dumps({"run": {"t_start": W + 600}, "assumptions": {"e_ref_s": 0.001},
                                                     "wording": "w", "result": {"status": "consistent",
                                                                                "bound_s": 0.01}}))
    f2 = bc(lw.label())["f2"]
    assert (f2["state"], f2["bound_s"]) == ("consistent", 0.01) and f2["assumptions"] == {"e_ref_s": 0.001}
    (lw.ntp / f"ntp_{H}.json").write_text(json.dumps({"run": {"t_start": W + 600}, "result": {"status": "consistent",
                                                                                              "bound_s": None}}))
    assert bc(lw.label())["f2"]["state"] == "malformed"


def test_the_boundary_clock_is_in_no_predicate(tmp_path):
    x = LW(tmp_path)
    x.chrony = []
    x.build()
    x.label()
    assert x.items()["UP"]["state"] == "eligible"


def test_finite_helper():
    assert E.finite(1.0, 0.0) and not E.finite(math.nan) and not E.finite(-1.0, 0.0) and not E.finite(True)


# ------------------------------------------------------------------ #175 R1: the authoritative newest version
def test_a_fresh_v2_label_with_v1_retained_is_eligible_and_a_v3_makes_it_stale(lw):
    f = lw.w.cov / f"coverage_second_{H}.json"
    f.write_text(f.read_text().replace('"namespace"', '"note": "x", "namespace"'))
    lw.w.run()                                                     # union v2; v1 is retained
    lw.label()
    assert lw.items()["UP"]["state"] == "eligible"
    assert len(list(R.events(lw.items()["UP"], lw.roots))) == 3
    f.write_text(f.read_text().replace('"note": "x"', '"note": "y"'))
    lw.w.run()                                                     # v3
    it = lw.items()["UP"]
    assert it["state"] == "stale"
    with pytest.raises(R.IntegrityError):
        list(R.events(it, lw.roots, override=R.Override("test")))


def test_a_version_published_during_the_recomputation_blocks_the_first_output(lw, monkeypatch):
    lw.label()
    real = U.leg_tape

    def racing(*a, **k):
        t = real(*a, **k)
        d = lw.w.out / f"session_{lw.w.S[1]}"
        src = d / f"union_{lw.w.S[1]}_{H}_v1.json"
        (d / f"union_{lw.w.S[1]}_{H}_v2.json").write_bytes(src.read_bytes())
        return t
    monkeypatch.setattr(U, "leg_tape", racing)
    with pytest.raises(R.IntegrityError, match="authority"):
        next(R.events(lw.items()["UP"], lw.roots))


def test_an_unreadable_newer_version_is_refused_without_fallback(lw):
    lw.label()
    (lw.w.out / f"session_{lw.w.S[1]}" / f"union_{lw.w.S[1]}_{H}_v2.json").write_text("{broken")
    assert lw.items()["UP"]["state"] == "stale"


# ------------------------------------------------------------------ #175 R2: drive2 metadata in the rebuild trigger
def test_bounded_label_runs_advance_and_then_skip_with_drive2_entries(lw, monkeypatch):
    monkeypatch.setattr(E, "SINCE", U.hour_add(H, -2))
    now = T0 + 3600 + E.DEADLINE_S + 60
    first = E.run(lw.labels, lw.store(), now=now, max_builds=2)
    assert [h for h, _ in first] == [U.hour_add(H, -2), U.hour_add(H, -1), H] and first[-1][1].startswith("deferred")
    doc = json.loads(E.versions(lw.labels, U.hour_add(H, -2))[-1][1].read()[0])
    second = E.run(lw.labels, lw.store(), now=now, max_builds=2)
    assert [h for h, _ in second] == [H]                            # the built hours are skipped, the last is built
    assert E.run(lw.labels, lw.store(), now=now, max_builds=2) == []
    stats = json.loads((lw.labels / ".stats" / f"{H}.json").read_text())
    assert any(k.startswith("drive2:") for k in stats) and not E.changed(lw.store(), stats)
    assert doc["label_format"] == 4


# ------------------------------------------------------------------ #175 R3: the nearest sample, then validation
@pytest.mark.parametrize("bad", [dict(f12="nan"), dict(f11=-1e-4), dict(f12=-1e-4), dict(f11="inf")])
def test_a_malformed_nearest_sample_is_unknown_even_with_farther_valid_ones(tmp_path, bad):
    x = LW(tmp_path)
    x.chrony = [csv(W - 50), csv(W - 10, **bad), csv(W + 30), csv(W + 900 - 20), csv(W + 900 + 50)]
    x.build()
    b0 = bc(x.label())
    assert b0["state"] == "unknown" and "nearest sample before" in b0["reasons"][0]
    x2 = LW(tmp_path / "after")
    x2.chrony = [csv(W - 30), csv(W + 10, **bad), csv(W + 50), csv(W + 900 - 20), csv(W + 900 + 50)]
    x2.build()
    assert bc(x2.label())["state"] == "unknown"


def test_a_line_without_a_readable_time_makes_the_boundary_unknown(tmp_path):
    x = LW(tmp_path)
    x.chrony = [csv(W - 50), '{"t": "soon", "chrony_tracking_csv": "x"}', csv(W + 30), csv(W + 900 - 20),
                csv(W + 900 + 50)]
    x.build()
    b0 = bc(x.label())
    assert b0["state"] == "unknown" and "no readable time" in b0["reasons"][-1]


# ------------------------------------------------------------------ #175 R4: INCONCLUSIVE with and without evidence
def chain_case(tmp_path, union_out, tokens=True):
    x = LW(tmp_path)
    if not tokens:
        x.tokens = None
    x.chain_outcome["union"] = union_out
    x.build()
    return x, x.label()


def test_an_inconclusive_report_with_verified_certain_misses_is_never_admitted(tmp_path):
    x, doc = chain_case(tmp_path, {"outcome": "INCONCLUSIVE", "core_groups": 10, "missing_certain_groups": 2,
                                   "reasons": ["receipt_contradicts_settlement"]})
    r = rec_of(doc, "chain_check_union")
    assert (r["state"], r["statement"]) == ("failed", "checked_certain_misses_union")
    assert x.items()["UP"]["state"] == "not_eligible"


def test_an_inconclusive_report_with_counts_and_no_certain_miss_is_not_checked(tmp_path):
    x, doc = chain_case(tmp_path, {"outcome": "INCONCLUSIVE", "core_groups": 10, "missing_certain_groups": 0,
                                   "reasons": ["receipts_unresolved"]})
    assert (rec_of(doc, "chain_check_union")["state"], tape_of(doc)["statement"]) == ("passed", "not_checked")


@pytest.mark.parametrize("out", [{"outcome": "INCONCLUSIVE", "core_groups": -1, "missing_certain_groups": 0},
                                 {"outcome": "INCONCLUSIVE", "core_groups": 10, "missing_certain_groups": "2"},
                                 {"outcome": "INCONCLUSIVE", "core_groups": 10}])
def test_an_inconclusive_report_with_malformed_counts_is_invalid(tmp_path, out):
    _, doc = chain_case(tmp_path, out)
    assert rec_of(doc, "chain_check_union")["state"] == "invalid"


def test_an_inconclusive_report_with_the_wrong_tokens_is_invalid(tmp_path):
    x = LW(tmp_path)
    x.tokens = {"UP": "999", "DN": DN}
    x.chain_outcome["union"] = {"outcome": "INCONCLUSIVE", "core_groups": 10, "missing_certain_groups": 0}
    x.build()
    assert rec_of(x.label(), "chain_check_union")["state"] == "invalid"


@pytest.mark.parametrize("source,kind", [("main", None), ("union", "chain_check_union")])
@pytest.mark.parametrize("label_outcome,state", [("INCONCLUSIVE", "passed"), ("NO_CERTAIN_MISS", "invalid")])
def test_the_day_label_must_agree_with_an_unavailable_check(tmp_path, source, kind, label_outcome, state):
    x = LW(tmp_path)
    x.tokens = None
    x.chain_outcome = {s: {"outcome": "INCONCLUSIVE", "reasons": ["inputs_expired"]} for s in ("main", "backup",
                                                                                               "union")}
    x.build()
    srcs = {s: {"outcome": "INCONCLUSIVE"} for s in ("main", "backup", "union")}
    srcs[source] = {"outcome": label_outcome}
    (x.chain / f"pm_chain_coverage_{DAY}_v2.json").write_text(json.dumps(
        {"windows": [{"window_ts": W, "checked": True, "sources": srcs}]}))
    doc = x.label()
    win = next(w for w in doc["windows"] if w["window_ts"] == W)
    r = next(i for i in win["trades_tape_main"]["inputs"] if i["kind"] == "chain_check_main") if kind is None \
        else rec_of(doc, kind)
    assert r["state"] == state


# ------------------------------------------------------------------ #175r1 R1: retained versions and the build budget
def test_retained_union_versions_do_not_consume_the_build_budget_and_a_new_one_does(lw, monkeypatch):
    f = lw.w.cov / f"coverage_second_{H}.json"
    f.write_text(f.read_text().replace('"namespace"', '"note": "x", "namespace"'))
    lw.w.run()                                                     # v2 beside v1
    monkeypatch.setattr(E, "SINCE", U.hour_add(H, -2))
    now = T0 + 3600 + E.DEADLINE_S + 60
    acted = []
    for _ in range(3):                                             # budget 1: every hour is reached
        acted += [h for h, what in E.run(lw.labels, lw.store(), now=now, max_builds=1) if not what.startswith("def")]
    assert acted == [U.hour_add(H, -2), U.hour_add(H, -1), H]
    rec = rec_of(json.loads(E.versions(lw.labels, H)[-1][1].read()[0]), "union_record")
    assert rec["file"].endswith("_v2.json")
    for _ in range(3):                                             # unchanged: nothing is rebuilt, v1 retained
        assert E.run(lw.labels, lw.store(), now=now, max_builds=1) == []
    (lw.w.out / f"session_{lw.w.S[1]}" / f"union_{lw.w.S[1]}_{H}_v3.json").write_text("{broken")
    assert [h for h, _ in E.run(lw.labels, lw.store(), now=now, max_builds=1)] == [H]
    rec = rec_of(json.loads(E.versions(lw.labels, H)[-1][1].read()[0]), "union_record")
    assert rec["file"].endswith("_v3.json") and rec["state"] == "invalid"     # no fallback to v2
