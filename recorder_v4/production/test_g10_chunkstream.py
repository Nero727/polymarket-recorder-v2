"""QMS #159 R2: the lean raw_replay.ordinal_gaps over g10_bound's ChunkStreams (the G10 path) gives the original set
enumeration's result on ordered chunks, and ChunkStream's STOP on a non-increasing ordinal (a repeat inside a stream, or
chunk files that overlap) still propagates -- it is never taken for the lean merge's fallback signal.
Run from recorder_v4/production:  python -m pytest -q test_g10_chunkstream.py"""
import gzip
import json
import sys
import types
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "package"))
sys.path.insert(0, str(HERE))
sys.modules.setdefault("segments", types.ModuleType("segments"))   # g10_bound uses segments only in main()
import g10_bound as G  # noqa: E402
import raw_capture  # noqa: E402
import raw_replay as RR  # noqa: E402


def chunk(sd: Path, name: str, ords: list, k: str = "x") -> None:
    with gzip.open(sd / name, "wt", encoding="utf-8") as fh:
        for o in ords:
            fh.write(json.dumps({"o": o, "k": k, "p": "{}", "t": 0}) + "\n")


def view(tmp: Path, pm_files: list) -> Path:
    sd = tmp / "view"
    sd.mkdir()
    for i, ords in enumerate(pm_files):
        chunk(sd, f"pm_{i:03d}.jsonl.gz", ords)
    chunk(sd, "spot_000.jsonl.gz", [2, 9, 10, 30])
    chunk(sd, "ctrl_000.jsonl.gz", [1, 31])
    chunk(sd, "pmb_000.jsonl.gz", [12, 13])
    return sd


def streams(sd: Path) -> dict:
    return {s: G.ChunkStream(sd, s) for s in raw_capture.STREAMS}


def legacy(sd: Path) -> tuple:
    lists = {s: list(G.ChunkStream(sd, s)) for s in raw_capture.STREAMS}
    return RR._gaps_legacy([lists[s] for s in raw_capture.STREAMS])


def test_ordered_chunkstreams_take_the_lean_path_with_the_original_result(tmp_path, monkeypatch):
    sd = view(tmp_path, [[3, 4, 7], [8, 11, 20, 25]])
    called = []
    monkeypatch.setattr(RR, "_gaps_legacy", lambda src: called.append(1) or (_ for _ in ()).throw(AssertionError))
    got = RR.ordinal_gaps(sd, streams(sd))
    monkeypatch.undo()
    assert not called and got == legacy(sd) == ([(5, 6), (14, 19), (21, 24), (26, 29)], 16)
    assert RR.loss_intervals(sd, "pm", streams(sd)) == [
        {"first_o": a, "last_o": b, "first_t": None, "last_t": None, "why": "undeclared_ordinal_gap"}
        for a, b in got[0]]


@pytest.mark.parametrize("pm_files", [[[3, 4, 4, 7]],                  # a repeat inside one chunk
                                      [[3, 4, 7], [7, 8]],              # a repeat across two chunks
                                      [[3, 4, 9], [5, 8]]])             # chunks that overlap
def test_a_non_increasing_ordinal_is_a_stop_not_the_fallback(tmp_path, monkeypatch, pm_files):
    sd = view(tmp_path, pm_files)
    monkeypatch.setattr(RR, "_gaps_legacy", lambda src: pytest.fail("the fallback ran"))
    with pytest.raises(SystemExit, match="STOP: pm_"):
        RR.ordinal_gaps(sd, streams(sd))
    with pytest.raises(SystemExit, match="STOP: pm_"):
        RR.loss_intervals(sd, "pm", streams(sd))
