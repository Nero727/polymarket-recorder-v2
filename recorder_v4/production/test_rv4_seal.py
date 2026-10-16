"""Tests of rv4_seal.py (DESIGN_RESTORE.md revision 1; QMS #127r1).  Offline fixtures of a raw namespace.

Run: python -m pytest -q test_rv4_seal.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rv4_seal as R  # noqa: E402


def chunk(sd, stream, hour, part, first, lines, gz=True, status="complete"):
    sid = sd.name[len("session_"):]
    stem = f"{stream}_{sid}_{hour}_{part:03d}"
    if gz:
        (sd / f"{stem}.jsonl.gz").write_bytes(b"x" * 10)
    (sd / f"{stem}.manifest.json").write_text(json.dumps({
        "stream": stream, "hour": hour, "part": part, "gz": f"{stem}.jsonl.gz", "gz_bytes": 10, "gz_sha256": "a" * 64,
        "raw_sha256": "b" * 64, "raw_lines": lines, "first_ordinal": first, "last_ordinal": first + lines * 2 - 2,
        "status": status}))


def session(root, ns, sid, rows, final=None):
    """rows: (stream, hour, part, first, lines); ordinals of two streams interleave (step 2)."""
    sd = root / ns / f"session_{sid}"
    sd.mkdir(parents=True, exist_ok=True)
    for r in rows:
        chunk(sd, *r)
    if final is not None:
        (sd / "session_manifest.json").write_text(json.dumps({"final_sink_status": {"ordinal": final}}))
    return sd


def interleaved(day, hours, start=1, per=5):
    """pm takes odd and spot even ordinals within each hour: both streams' ranges interleave."""
    rows, o = [], start
    for h in hours:
        rows += [("pm", f"{day}{h:02d}", 1, o, per), ("spot", f"{day}{h:02d}", 1, o + 1, per)]
        o += 2 * per
    return rows, o - 1


def test_a_session_starting_in_the_day_is_sealed_complete(tmp_path):
    rows, last = interleaved("20261015", [13, 14])
    session(tmp_path, "dev", "S1", rows)
    r = R.seal(str(tmp_path), "dev", "20261015", str(tmp_path / "seal"))
    s = r["sessions"]["S1"]
    assert r["status"] == "complete" and s["first_ordinal"] == 1 and s["last_ordinal"] == last and s["lines"] == last
    assert s["streams"] == {"pm": 10, "spot": 10} and len(s["chunks"]) == 4
    again = R.seal(str(tmp_path), "dev", "20261015", str(tmp_path / "seal"))
    assert again["status"] == "exists"                                  # written once


def test_the_next_day_must_adjoin_the_previous_seal(tmp_path):
    rows, last = interleaved("20261015", [22, 23])
    rows2, last2 = interleaved("20261016", [0], start=last + 1)
    session(tmp_path, "dev", "S1", rows + rows2)
    assert R.seal(str(tmp_path), "dev", "20261015", str(tmp_path / "seal"))["status"] == "complete"
    r = R.seal(str(tmp_path), "dev", "20261016", str(tmp_path / "seal"))
    assert r["status"] == "complete" and r["sessions"]["S1"]["adjacency"]["previous_day_last"] == last


def test_a_lost_last_ordinal_is_caught_by_the_next_seal(tmp_path):
    rows, last = interleaved("20261015", [23])
    rows2, _ = interleaved("20261016", [0], start=last + 2)              # ordinal last+1 never reached a chunk
    session(tmp_path, "dev", "S1", rows + rows2)
    R.seal(str(tmp_path), "dev", "20261015", str(tmp_path / "seal"))
    r = R.seal(str(tmp_path), "dev", "20261016", str(tmp_path / "seal"))
    assert r["status"] == "incomplete" and any("does not adjoin" in x for x in r["sessions"]["S1"]["reasons"])


def test_a_gap_at_the_day_start_without_a_previous_seal_is_incomplete(tmp_path):
    rows, last = interleaved("20261016", [0], start=101)                 # earlier day exists but was never sealed
    rows0, _ = interleaved("20261015", [23], start=91)
    session(tmp_path, "dev", "S1", rows0 + rows)
    r = R.seal(str(tmp_path), "dev", "20261016", str(tmp_path / "seal"))
    assert r["status"] == "incomplete" and any("adjacency" in x for x in r["sessions"]["S1"]["reasons"])


def test_missing_lines_parts_gz_and_open_chunks_are_incomplete(tmp_path):
    cases = {
        "lines": [("pm", "2026101513", 1, 1, 5), ("spot", "2026101513", 1, 4, 4)],      # ordinal 2 missing
        "parts": [("pm", "2026101513", 1, 1, 5), ("pm", "2026101513", 3, 11, 5), ("spot", "2026101513", 1, 2, 10)],
    }
    for name, rows in cases.items():
        root = tmp_path / name
        session(root, "dev", "S1", rows)
        r = R.seal(str(root), "dev", "20261015", str(root / "seal"))
        assert r["status"] == "incomplete", name
    root = tmp_path / "gz"
    sd = session(root, "dev", "S1", interleaved("20261015", [13])[0])
    next(sd.glob("pm_*.jsonl.gz")).unlink()
    assert any("gz missing" in x for x in R.seal(str(root), "dev", "20261015", str(root / "seal"))["sessions"]["S1"]["reasons"])
    root = tmp_path / "part"
    sd = session(root, "dev", "S1", interleaved("20261015", [13])[0])
    (sd / "pm_S1_2026101514_001.jsonl.part").write_text("")
    assert any("open chunk" in x for x in R.seal(str(root), "dev", "20261015", str(root / "seal"))["sessions"]["S1"]["reasons"])


def test_catch_up_seals_every_unsealed_day_with_files_holes_and_older_days_included(tmp_path):
    import calendar
    now = calendar.timegm((2026, 10, 18, 0, 40, 0))
    raw, seals = tmp_path / "raw" / "dev", tmp_path / "s" / "dev"
    assert R.catch_up_days(raw, seals, now) == []                                   # nothing on the box
    session(tmp_path / "raw", "dev", "S1", [("pm", h, 1, 1, 1) for h in ("2026101223", "2026101500", "2026101615",
                                                                          "2026101700", "2026101800")])
    (raw / "session_S1" / "pm_S1_2026101400_001.failed.manifest.json").write_text("{}")   # an artefact only
    seals.mkdir(parents=True)
    (seals / "20261016.json").write_text("{}")
    assert R.catch_up_days(raw, seals, now) == ["20261012", "20261014", "20261015", "20261017"]   # hole + older
    assert R.CATCH_UP_DAYS >= 7
    (tmp_path / "raw" / "second").mkdir(parents=True)
    assert R.seal(str(tmp_path / "raw"), "second", "20261015", str(tmp_path / "seal"))["status"] == "empty"


def test_day_evidence_without_a_valid_chunk_is_incomplete_never_empty(tmp_path):
    for name, make in {
        "orphan_gz": lambda sd: (sd / "pm_S1_2026101513_001.jsonl.gz").write_bytes(b"x"),
        "open_part": lambda sd: (sd / "pm_S1_2026101513_001.jsonl.part").write_text(""),
        "failed": lambda sd: (sd / "pm_S1_2026101513_001.failed.manifest.json").write_text("{}"),
        "bad_manifest": lambda sd: (sd / "pm_S1_2026101513_001.manifest.json").write_text("{"),
        "tmp_leftover": lambda sd: (sd / "pm_S1_2026101513_001.jsonl.gz.tmp").write_bytes(b"x"),
        "ref_only": lambda sd: [(sd / f"pmb_S1_2026101513_001.ref.{x}").write_bytes(b"x") for x in ("gz", "manifest.json")],
        "ref_body_only": lambda sd: (sd / "pmb_S1_2026101513_001.ref.gz").write_bytes(b"x"),
        "refwip_leftover": lambda sd: (sd / "pmb_S1_2026101513_001.ref.gz.refwip").write_bytes(b"x"),
        "odd_ref_name": lambda sd: (sd / "pm_S1_2026101513_001.ref.junk").write_bytes(b"x"),
    }.items():
        sd = tmp_path / name / "dev" / "session_S1"
        sd.mkdir(parents=True)
        make(sd)
        r = R.seal(str(tmp_path / name), "dev", "20261015", str(tmp_path / name / "seal"))
        assert r["status"] == "incomplete" and r["sessions"]["S1"]["status"] == "incomplete", name
        assert r["sessions"]["S1"]["reasons"], name


def test_a_backup_chunk_with_its_reference_pair_seals_complete_a_stray_reference_does_not(tmp_path):
    rows = [("pmb", "2026101513", 1, 1, 5), ("ctrl", "2026101513", 1, 2, 5)]
    sd = session(tmp_path, "second", "S1", rows)
    for x in ("gz", "manifest.json"):
        (sd / f"pmb_S1_2026101513_001.ref.{x}").write_bytes(b"x")                      # beside its source
    assert R.seal(str(tmp_path), "second", "20261015", str(tmp_path / "seal"))["status"] == "complete"
    (sd / "pmb_S1_2026101513_002.ref.gz").write_bytes(b"x")                              # no source for part 2
    r = R.seal(str(tmp_path), "second", "20261015", str(tmp_path / "seal2"))
    assert r["status"] == "incomplete" and any("without its source" in x for x in r["sessions"]["S1"]["reasons"])


def test_a_closed_session_is_anchored_by_its_final_manifest(tmp_path):
    rows, last = interleaved("20261015", [12, 13], start=501)            # began on an earlier day
    session(tmp_path, "dev", "OLD", rows, final=last)
    r = R.seal(str(tmp_path), "dev", "20261015", str(tmp_path / "seal"))
    s = r["sessions"]["OLD"]
    assert s["status"] == "complete" and s["adjacency"]["closed_session_anchor"] and s["end"]["final_ordinal"] == last
    root = tmp_path / "bad"
    session(root, "dev", "OLD", rows, final=last + 7)                    # the final ordinal disagrees
    assert R.seal(str(root), "dev", "20261015", str(root / "seal"))["status"] == "incomplete"
