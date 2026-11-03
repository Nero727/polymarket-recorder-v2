"""Tests of rz_record.py's boundary reconstruction (QMS #184r1 R1), on a fixture tree.
Run: python -m pytest -q test_rz_record.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rz_record as R  # noqa: E402

S = "1793567054_06dca8d3"


def world(tmp_path, monkeypatch, gz="g1", last=200):
    monkeypatch.setattr(R, "SEALS", tmp_path / "seals")
    monkeypatch.setattr(R, "Q", tmp_path / "q")
    (tmp_path / "seals" / "dev").mkdir(parents=True)
    (tmp_path / "seals" / "dev" / "20261102.json").write_text(json.dumps({"sessions": {S: {"chunks": [
        {"stream": "pm", "hour": "2026110216", "part": 4, "gz_sha256": "g0", "first_ordinal": 1, "last_ordinal": 99},
        {"stream": "pm", "hour": "2026110216", "part": 5, "gz_sha256": "g1", "first_ordinal": 100,
         "last_ordinal": 200}]}}}))
    e = tmp_path / "q" / "mindex" / "dev" / f"session_{S}"
    e.mkdir(parents=True)
    (e / "pm_2026110216_005.json").write_text(json.dumps({"gz_sha256": gz, "first_ordinal": 100,
                                                           "last_ordinal": last, "min_m": 10 ** 12,
                                                           "max_m": 10 ** 12 + 5 * 10 ** 9}))
    pairs = [[1000.0, 10 ** 12 + 8 * 10 ** 9, 0], [1000.000002, 10 ** 12 + 8 * 10 ** 9 + 1000, 0]]
    return {"clocks_at_stop": {"pairs_wall_mono_ns_perf_ns": pairs}}


def test_the_last_market_chunk_is_reconstructed_through_the_sessions_own_clock_pair(tmp_path, monkeypatch):
    m = world(tmp_path, monkeypatch)
    b = R.reconstruct("dev", S, m, True, [])
    assert b["status"] == "reconstructed" and b["chunk"] == "pm_2026110216_005.json" and b["ordinal"] == 200
    assert abs(b["wall"] - 997.0) < 1e-6                              # 3 s before the pair
    assert 0 < b["uncertainty_s"] < 0.001 and b["clock_domain"].startswith("CLOCK_MONOTONIC")


def test_a_chunk_the_index_does_not_match_stays_unknown(tmp_path, monkeypatch):
    m = world(tmp_path, monkeypatch, gz="other")
    assert R.reconstruct("dev", S, m, True, [])["status"] == "unknown"
    m = world(tmp_path / "b", monkeypatch, last=199)                  # ordinal endpoint differs
    assert R.reconstruct("dev", S, m, True, [])["status"] == "unknown"
    assert R.reconstruct("dev", S, {}, True, [])["status"] == "unknown"   # no clock pairs


def test_a_clock_step_between_the_pair_and_the_boundary_widens_the_uncertainty(tmp_path, monkeypatch):
    m = world(tmp_path, monkeypatch)
    step = {"m_after": 10 ** 12 + 6 * 10 ** 9, "offset_change_s": 1.094}
    b = R.reconstruct("dev", S, m, True, [step])
    assert b["steps_crossed"] == [step] and b["uncertainty_s"] > 1.094
