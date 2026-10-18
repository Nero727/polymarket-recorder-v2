"""Tests of pm_chain_coverage.py (DESIGN_RESTORE.md section 3; QMS #127r1).

Run: python -m pytest -q test_pm_chain_coverage.py
"""
import calendar
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pm_chain_check as C  # noqa: E402
import pm_chain_coverage as V  # noqa: E402

D0 = calendar.timegm((2026, 10, 15, 0, 0, 0))


def sampled(h):
    return C.windows_of_hour(D0 + h * 3600, False)[0]


def result(out, wts, union="NO_CERTAIN_MISS", core=10, missed=0):
    o = {"outcome": union, "core_groups": core, "missing_certain_groups": missed, "notified_undecided_buckets": 2}
    if union == "INCONCLUSIVE":
        o["reasons"] = ["no_capture_files"]
    (out / f"pm_chain_{wts}.json").write_text(json.dumps({"window_ts": wts, "outcome": {
        "main": {**o, "outcome": "NO_CERTAIN_MISS" if union != "INCONCLUSIVE" else union}, "backup": o, "union": o}}))


def test_every_window_is_labelled_and_totals_cover_decided_windows_only(tmp_path):
    for h in range(3, 24):                                           # the check started at 03:00
        result(tmp_path, sampled(h), **({"union": "MISSING", "missed": 1} if h == 5 else
                                       {"union": "INCONCLUSIVE"} if h == 6 else {}))
    (tmp_path / "state.json").write_text(json.dumps({"next_hour": D0 + 86400, "pending": {}}))
    (tmp_path / "pm_chain_coverage_20261014.json").write_text("{}")                 # other days are ignored
    r = V.coverage(str(tmp_path), "20261015")
    assert len(r["windows"]) == 96 and r["windows_checked"] == 21
    why = [w.get("reason") for w in r["windows"] if not w["checked"]]
    assert why.count("before the chain check started") == 3 and why.count("not sampled (one window per hour)") == 72
    u = r["totals"]["union"]
    assert u["windows"] == {"NO_CERTAIN_MISS": 19, "MISSING": 1, "INCONCLUSIVE": 1}
    assert u["core_groups_decided"] == 200 and u["missing_certain_groups"] == 1    # the INCONCLUSIVE window excluded
    assert "lower bounds within the checked windows only" in r["note"]


def test_written_once_and_only_when_no_sampled_window_is_pending(tmp_path):
    for h in range(24):
        if h != 20:
            result(tmp_path, sampled(h))
    (tmp_path / "state.json").write_text(json.dumps({"next_hour": D0 + 86400, "pending": {str(sampled(20)): {}}}))
    assert V.write(str(tmp_path), "20261015") == "pending"
    result(tmp_path, sampled(20))
    (tmp_path / "state.json").write_text(json.dumps({"next_hour": D0 + 86400, "pending": {}}))
    assert V.write(str(tmp_path), "20261015") == "written"
    assert V.write(str(tmp_path), "20261015") == "exists"
    assert json.loads((tmp_path / "pm_chain_coverage_20261015.json").read_text())["windows_checked"] == 24


def test_not_final_before_the_last_hour_is_enqueued_and_an_early_label_is_superseded_once(tmp_path):
    for h in range(23):
        result(tmp_path, sampled(h))
    (tmp_path / "state.json").write_text(json.dumps({"next_hour": D0 + 23 * 3600, "pending": {}}))
    assert V.write(str(tmp_path), "20261015") == "pending"                  # the 00:40 case is no longer final
    old = {"day": "20261015", "windows": [{"window_ts": sampled(23), "sampled": True, "checked": False,
                                           "reason": "no result"}]}
    (tmp_path / "pm_chain_coverage_20261015.json").write_text(json.dumps(old))   # a label written too early
    assert V.write(str(tmp_path), "20261015") == "exists"                  # its window has no result yet
    result(tmp_path, sampled(23))
    assert V.write(str(tmp_path), "20261015") == "pending"                  # still not final
    (tmp_path / "state.json").write_text(json.dumps({"next_hour": D0 + 86400 + 3600, "pending": {}}))
    assert V.write(str(tmp_path), "20261015") == "superseded"
    v2 = json.loads((tmp_path / "pm_chain_coverage_20261015_v2.json").read_text())
    assert v2["windows_checked"] == 24 and v2["supersedes"]["file"] == "pm_chain_coverage_20261015.json"
    assert len(v2["supersedes"]["sha256"]) == 64 and str(sampled(23)) in v2["supersedes"]["reason"]
    assert json.loads((tmp_path / "pm_chain_coverage_20261015.json").read_text()) == old       # never changed
    assert V.write(str(tmp_path), "20261015") == "exists"


def test_catchup_labels_and_supersedes_every_day_since_the_start(tmp_path, monkeypatch):
    for h in range(24):
        result(tmp_path, sampled(h))
    (tmp_path / "state.json").write_text(json.dumps({"next_hour": D0 + 2 * 86400, "pending": {}}))
    old = {"day": "20261015", "windows": [{"window_ts": sampled(23), "sampled": True, "checked": False,
                                           "reason": "no result"}]}
    (tmp_path / "pm_chain_coverage_20261015.json").write_text(json.dumps(old))
    now = D0 + 2 * 86400 + 600
    got = V.catchup(str(tmp_path), "20261014", now=now)
    assert got == [("20261014", "written"), ("20261015", "superseded"), ("20261016", "written")]
    assert V.catchup(str(tmp_path), "20261014", now=now) == []
    monkeypatch.setattr(V, "CATCHUP_MAX", 0)
    (tmp_path / "pm_chain_coverage_20261016.json").unlink()
    assert V.catchup(str(tmp_path), "20261014", now=now)[-1] == ("20261016", "deferred to the next run")
