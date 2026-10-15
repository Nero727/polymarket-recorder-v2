"""g10_bound.ChunkStream yields what raw_replay.iter_envelopes yields (the pinned verifier's input), from disk.

Run: python -m pytest -q test_g10_bound.py
"""
import gzip
import json
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "package"))
import g10_bound as gb  # noqa: E402
import raw_replay as rr  # noqa: E402


def chunk(sd: Path, name: str, ordinals: list) -> None:
    rows = [{"v": "raw1", "o": o, "t": float(o), "m": o, "k": "msg", "f": "F", "e": 1, "pt": "text", "p": str(o)}
            for o in ordinals]
    (sd / name).write_bytes(gzip.compress("".join(json.dumps(r) + "\n" for r in rows).encode()))


def test_same_envelopes_in_the_same_order_as_iter_envelopes(tmp_path):
    chunk(tmp_path, "pm_S_2026101414_001.jsonl.gz", [20, 22, 25])         # file names out of ordinal order
    chunk(tmp_path, "pm_S_2026101413_002.jsonl.gz", [10, 12])
    chunk(tmp_path, "pm_S_2026101413_001.jsonl.gz", [1, 3, 5])
    chunk(tmp_path, "pm_S_2026101415_001.jsonl.gz", [])                  # empty chunk
    chunk(tmp_path, "spot_S_2026101413_001.jsonl.gz", [2, 4])
    s = gb.ChunkStream(tmp_path, "pm")
    assert list(s) == list(rr.iter_envelopes(tmp_path, "pm"))
    assert list(s) == list(s)                                             # re-iterable
    assert bool(s) and not gb.ChunkStream(tmp_path, "pmb")                # emptiness, as verify() tests pmb


def test_out_of_order_input_stops(tmp_path):
    chunk(tmp_path, "pm_S_2026101413_001.jsonl.gz", [1, 5])
    chunk(tmp_path, "pm_S_2026101413_002.jsonl.gz", [3, 7])               # overlaps the first chunk
    with pytest.raises(SystemExit, match="STOP"):
        list(gb.ChunkStream(tmp_path, "pm"))
