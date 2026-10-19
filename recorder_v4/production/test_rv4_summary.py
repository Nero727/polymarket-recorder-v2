"""Tests of rv4_summary.py (QMS #147 f): a day is summarized once, only when all 24 hours have a label, with the
denominators of every expected window per use and the labels it read.  The day is built by the real producer from the
fixture of test_eligibility_research.py.  Run: python -m pytest -q test_rv4_summary.py
"""
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rv4_summary as S  # noqa: E402
import test_eligibility_research as T  # noqa: E402

DAY0 = T.H0 - T.H0 % 86400
DAY = time.strftime("%Y%m%d", time.gmtime(DAY0))
NOW = DAY0 + 86400 + 3600 + T.E.DEADLINE_S + 60                  # the day's last hour is past its deadline


def build(tmp_path, monkeypatch, now=NOW):
    monkeypatch.setattr(T.E, "SINCE", time.strftime("%Y%m%d%H", time.gmtime(DAY0)))
    monkeypatch.setattr(S, "SINCE_DAY", DAY)
    roots, drive = T.world(tmp_path)
    T.E.run(tmp_path / "labels", T.store(roots, drive), now=now, max_builds=40)
    return roots


def test_a_day_is_summarized_once_with_every_denominator(tmp_path, monkeypatch):
    roots = build(tmp_path, monkeypatch)
    assert S.run(tmp_path / "labels", roots, now=NOW) == [DAY]
    s = json.loads((tmp_path / "labels" / f"summary_{DAY}.json").read_text())
    assert s["day"] == DAY and s["read_mode"].startswith("current") and len(s["labels"]) == 24
    for use in ("book_m", "trades_tape_main"):
        u = s["uses"][use]
        assert u["windows"] == 96 and sum(u["windows_by_best_state"].values()) == 96
        assert sum(u["items_by_state"].values()) == u["items"]
        assert u["windows_by_best_state"]["eligible"] == 1                       # the fixture's validated window
        assert u["windows_by_best_state"]["not_captured"] >= 84                  # the 21 hours without capture
    assert s["uses"]["trades_tape_main"]["eligible_statements"] == {"checked_no_certain_misses_main": 2}
    assert S.run(tmp_path / "labels", roots, now=NOW) == []                      # once


def test_an_incomplete_day_waits(tmp_path, monkeypatch):
    roots = build(tmp_path, monkeypatch, now=NOW - 3 * 3600)                     # the last hours have no label yet
    assert S.run(tmp_path / "labels", roots, now=NOW - 3 * 3600) == []
    assert not (tmp_path / "labels" / f"summary_{DAY}.json").exists()


def test_the_observed_states_are_stored_and_the_semantics_stated(tmp_path, monkeypatch):
    roots = build(tmp_path, monkeypatch)
    S.run(tmp_path / "labels", roots, now=NOW)
    s = json.loads((tmp_path / "labels" / f"summary_{DAY}.json").read_text())
    assert "one-time observation" in s["read_mode"] and "not complete-window" in s["window_count_semantics"]
    u = s["uses"]["book_m"]
    assert len(u["observed_items"]) == u["items"] and u["stale_hours"] == []
    assert sum(1 for x in u["observed_items"] if x["st"] == "eligible") == u["items_by_state"]["eligible"]


def test_hourly_reads_give_the_same_items_as_one_day_read(tmp_path, monkeypatch):     # QMS #155
    roots = build(tmp_path, monkeypatch)
    for use in ("book_m", "trades_tape_main"):
        day = [{k: it.get(k) for k in S.SLIM}
               for it in S.R.select(tmp_path / "labels", roots, DAY0, DAY0 + 86400, use=use)]
        hourly = [{k: it.get(k) for k in S.SLIM}
                  for h in range(24) for it in S.R.select(tmp_path / "labels", roots, DAY0 + 3600 * h,
                                                          DAY0 + 3600 * (h + 1), use=use)]
        assert day == hourly and len(day) >= 96
