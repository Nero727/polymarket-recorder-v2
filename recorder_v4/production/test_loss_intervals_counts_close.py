"""QMS #160 (non-blocking note): loss_intervals against the verbatim old function (the package's
test_recorder_v4._old_loss_intervals) on fixtures whose declared counts account for every missing ordinal
(counts_close true), so a gap inside a declared interval of ANY stream is explained.  The package fixtures place their
ctrl records at ordinal 10000+, which leaves counts_close false; here the ctrl records sit inside the sequence.  This
file is outside the package, so the package and its manifest are unchanged.
Run from recorder_v4/production:  python -m pytest -q test_loss_intervals_counts_close.py"""
import json
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "package"))
import raw_capture as rc  # noqa: E402
import raw_replay as RR  # noqa: E402
from test_recorder_v4 import _old_loss_intervals  # noqa: E402


def streams(ords: dict, ctrl: list) -> dict:
    out = {s: [{"o": o, "t": float(o), "k": "msg", "p": "{}"} for o in ords.get(s, [])] for s in rc.STREAMS}
    out["ctrl"] = sorted(out["ctrl"] + [{"o": o, "t": float(o), "k": "status", "p": json.dumps(rec)} for o, rec in ctrl],
                         key=lambda e: e["o"])
    return out


CASES = {
    "a spot loss explains the gap for pm and pmb": (
        {"pm": [1, 2, 3, 8, 9], "spot": [10]},
        [(11, {"event": "overflow_invalid_interval", "stream": "spot", "first_o": 4, "last_o": 7, "count": 4})]),
    "a pm loss and a pmb loss explain both gaps": (
        {"pm": [1, 2, 5, 6, 10], "pmb": [11]},
        [(12, {"event": "overflow_invalid_interval", "stream": "pm", "first_o": 3, "last_o": 4, "count": 2}),
         (13, {"event": "write_failure_invalid_interval", "stream": "pmb", "first_o": 7, "last_o": 9, "count": 3})]),
    "a mixed dropped_by_stream loss": (
        {"pm": [1, 2, 6], "spot": [7]},
        [(8, {"event": "write_failure_invalid_interval", "dropped_by_stream": {"pm": 1, "spot": 2}, "first_o": 3,
              "last_o": 5, "count": 3})]),
}


@pytest.mark.parametrize("name", sorted(CASES))
def test_counts_close_true_matches_the_old_function(name):
    ords, ctrl = CASES[name]
    st = streams(ords, ctrl)
    gaps, missing = RR.ordinal_gaps(None, st)
    assert gaps and missing == sum(rec["count"] for _, rec in ctrl)              # counts_close is true here
    for stream in ("pm", "pmb"):
        new = RR.loss_intervals(None, stream, st)
        assert new == _old_loss_intervals(None, stream, st)
        assert not [x for x in new if x["why"] == "undeclared_ordinal_gap"]       # every gap explained
