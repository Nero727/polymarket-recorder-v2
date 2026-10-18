"""Offline tests for bin_windows.py (DESIGN_RESEARCH_READY.md H4): a fake main session with spot chunks of hours H-1, H
and H+1 holding BIN_TRADE trade events, and a segments result with mapped windows.
Run from recorder_v4/production:  python -m pytest -q test_bin_windows.py"""
import gzip
import hashlib
import json
from pathlib import Path

import bin_windows as BW

SID, H = "1792350000_abcd0001", "2026101819"
H0, H1, H2 = "2026101818", "2026101819", "2026101820"
M0 = 111_810_000_000_000                       # m at the start of H (ns)
SEC = 1_000_000_000
W = [1792350000 + 900 * k for k in range(4)]


def trade(o, m, i, T=None, sym="BTCUSDT", ev="trade", extra=""):
    p = json.dumps({"e": ev, "E": 1, "s": sym, "t": i, "p": "1.0" + extra, "q": "1", "T": T or 1792350000000 + i,
                    "m": False, "M": True}, separators=(",", ":"))
    e = {"v": "raw1", "b": "b" * 64, "s": SID, "st": "spot", "f": "BIN_TRADE", "e": 1, "o": o, "t": 1792350000.0 + i / 1000,
         "m": m, "k": "msg", "pt": "text", "n": len(p), "p": p}
    return json.dumps(e, separators=(",", ":")) + "\n"


def chunk(sd, hour, lines, bad=False, part=False, sid=SID):
    stem = f"spot_{sid}_{hour}_001"
    raw = "".join(lines).encode()
    if part:
        (sd / f"{stem}.jsonl.part").write_bytes(raw)
        return
    gz = gzip.compress(raw, mtime=0)
    (sd / f"{stem}.jsonl.gz").write_bytes(gz)
    (sd / f"{stem}.manifest.json").write_text(json.dumps({
        "stream": "spot", "status": "complete", "gz": f"{stem}.jsonl.gz", "gz_sha256": hashlib.sha256(gz).hexdigest(),
        "raw_sha256": "0" * 64 if bad else hashlib.sha256(raw).hexdigest(), "raw_lines": len(lines),
        "first_ordinal": json.loads(lines[0])["o"] if lines else 0}))


def world(tmp_path, ids=None, prev=True, nxt=True, extra=(), bad_hour=None, part_next=False, unmapped=False,
          sid=SID, later=False, cur=True):
    """One trade per second: ids 1000.. in H-1's last 10 s, H, and H+1's first 10 s; `ids` overrides H's ids."""
    sd = tmp_path / "raw" / "dev" / f"session_{sid}"
    sd.mkdir(parents=True)
    o = 1
    before = [trade(o + k, M0 - (10 - k) * SEC, 990 + k) for k in range(10)]
    hid = ids if ids is not None else list(range(1000, 1000 + 3600))
    inh = [trade(100 + k, M0 + k * SEC + 1, i) for k, i in enumerate(hid)] + list(extra)
    after = [trade(10_000 + k, M0 + 3600 * SEC + k * SEC, hid[-1] + 1 + k) for k in range(10)]
    if prev:
        chunk(sd, H0, before, bad=bad_hour == H0, sid=sid)
    if cur:
        chunk(sd, H1, inh, bad=bad_hour == H1, sid=sid)
    if nxt:
        chunk(sd, H2, after, bad=bad_hour == H2, part=part_next, sid=sid)
    if later:
        chunk(sd, "2026101821", after, sid=sid)
    seg = tmp_path / f"segments_{sid}_{H}.json"
    seg.write_text(json.dumps({"session": sid, "hour": H, "status": "validated", "windows": [
        {"window_ts": w, "status": "validated",
         "mapped": None if (unmapped and k == 1) else {"m0": M0 + 900 * k * SEC, "m1": M0 + 900 * (k + 1) * SEC}}
        for k, w in enumerate(W)]}))
    return tmp_path / "raw" / "dev", seg


def run(tmp_path, **kw):
    ns, seg = world(tmp_path, **kw)
    st, res = BW.run(str(ns), str(seg), str(tmp_path / "out"))
    return st, res


def test_contiguous_windows_chain(tmp_path):
    st, res = run(tmp_path)
    assert st == "written" and not res["problems"] and len(res["binding"]["chunks"]) == 3
    ws = res["windows"]
    assert [w["status"] for w in ws] == ["contiguous"] * 4
    assert ws[0]["predecessor"]["id"] == 999 and ws[0]["first"] == 1000 and ws[0]["count"] == 900
    assert all(ws[k]["successor"]["id"] == ws[k + 1]["first"] for k in range(3))
    assert ws[3]["successor"]["id"] == 4600 and ws[0]["delay_ms"]["p50"] is not None
    assert BW.run(str(tmp_path / "raw" / "dev"), str(tmp_path / f"segments_{SID}_{H}.json"), str(tmp_path / "out"))[0] \
        == "exists"


def test_gap_is_not_eligible_with_its_range(tmp_path):
    ids = [i for i in range(1000, 4600) if not 1200 <= i <= 1204]
    st, res = run(tmp_path, ids=ids)
    w = res["windows"][0]
    assert (w["status"], w["reason"], w["missing_ids"], w["missing_ranges"]) == ("not_eligible", "gap", 5, [[1200, 1204]])


def test_missing_witnesses(tmp_path):
    st, res = run(tmp_path / "a", prev=False)                      # the session started in H: no predecessor
    assert res["windows"][0]["reason"] == "no_predecessor" and res["windows"][1]["status"] == "contiguous"
    st, res = run(tmp_path / "b", nxt=False)                       # the session ended in H: no successor
    assert res["windows"][3]["reason"] == "no_successor" and res["windows"][2]["status"] == "contiguous"


def test_duplicates_and_conflicts(tmp_path):
    dup = trade(99_000, M0 + 5 * SEC + 7, 1005)                     # the same payload again: counted, still contiguous
    st, res = run(tmp_path / "a", extra=[dup])
    w = res["windows"][0]
    assert w["status"] == "contiguous" and w["dups_in_window"] == 1
    other = trade(99_001, M0 + 6 * SEC + 7, 1006, extra="1")        # the same id with another payload
    st, res = run(tmp_path / "b", extra=[other])
    assert res["windows"][0]["reason"] == "conflict" and res["windows"][0]["conflicting_ids"] == [1006]


def test_malformed_or_foreign_messages_in_w_are_invalid(tmp_path):
    st, res = run(tmp_path / "a", extra=[trade(99_000, M0 + 10 * SEC, 77, sym="ETHUSDT")])
    assert res["windows"][0]["status"] == "invalid" and res["windows"][1]["status"] == "contiguous"
    st, res = run(tmp_path / "b", extra=[trade(99_000, M0 + 950 * SEC, 77, ev="aggTrade")])
    assert res["windows"][1]["status"] == "invalid" and res["windows"][0]["status"] == "contiguous"


def test_an_unverified_chunk_makes_every_window_invalid(tmp_path):
    for h in (H0, H1, H2):
        st, res = run(tmp_path / h, bad_hour=h)
        assert all(w["status"] == "invalid" for w in res["windows"]) and res["problems"]
        assert any(not c["verified"] for c in res["binding"]["chunks"])


def test_open_next_hour_is_not_ready(tmp_path):
    st, res = run(tmp_path, part_next=True)
    assert st == "not_ready" and res is None and not (tmp_path / "out").exists()


def test_unmapped_and_empty_windows(tmp_path):
    st, res = run(tmp_path / "a", unmapped=True)
    assert res["windows"][1]["status"] == "unknown" and res["windows"][2]["status"] == "contiguous"
    ids = list(range(1000, 1900)) + list(range(1900, 2800))                # trades only in the first 1800 s
    st, res = run(tmp_path / "b", ids=ids)
    assert res["windows"][2]["reason"] == "empty" and res["windows"][3]["reason"] == "empty"


def test_absent_neighbours_s_should_have_are_unknown(tmp_path):     # C3: absent evidence, not a failed predicate
    early = "1792340000_abcd0002"                                    # this session started before H
    st, res = run(tmp_path / "a", prev=False, sid=early)
    w = res["windows"][0]
    assert w["status"] == "unknown" and w["reason"].startswith("no_predecessor")
    st, res = run(tmp_path / "b", nxt=False, later=True)            # H+1 gone although a later hour exists
    w = res["windows"][3]
    assert w["status"] == "unknown" and w["reason"].startswith("no_successor")


def test_no_chunk_of_h_writes_nothing(tmp_path):
    st, res = run(tmp_path, cur=False)
    assert st == "no_input" and res is None and not (tmp_path / "out").exists()


def test_a_file_vanishing_meanwhile_writes_nothing(tmp_path, monkeypatch):    # the raw sync's cleanup
    def gone(gz, man):
        raise FileNotFoundError(gz)
    monkeypatch.setattr(BW, "verify", gone)
    st, res = run(tmp_path)
    assert st == "inputs_changed" and res is None and not (tmp_path / "out").exists()


def test_a_conflicting_edge_witness_is_rejected(tmp_path):              # #153 R1
    other = trade(99_000, M0 - 3 * SEC + 5, 999, extra="9")           # the predecessor id 999 again, other content
    ns, seg = world(tmp_path)
    sd = ns / f"session_{SID}"
    lines = gzip.decompress((sd / f"spot_{SID}_{H0}_001.jsonl.gz").read_bytes()).decode().splitlines(keepends=True)
    for f in sd.glob(f"spot_{SID}_{H0}_001.*"):
        f.unlink()
    chunk(sd, H0, lines + [other])
    st, res = BW.run(str(ns), str(seg), str(tmp_path / "out"))
    w = res["windows"][0]
    assert w["reason"] == "conflict" and w["conflicting_ids"] == [999] and res["windows"][1]["status"] == "contiguous"


def test_unparseable_or_inexact_lines_make_every_window_invalid(tmp_path):    # #153 R3
    st, res = run(tmp_path / "a", extra=["{not json\n"])
    assert all(w["status"] == "invalid" for w in res["windows"])
    bad_m = trade(99_000, M0 + 5 * SEC, 1005).replace(f'"m":{M0 + 5 * SEC},', f'"m":{M0 + 5 * SEC}.0,')
    st, res = run(tmp_path / "b", extra=[bad_m])
    assert all(w["status"] == "invalid" for w in res["windows"])


def test_spacing_does_not_hide_a_trade(tmp_path):                       # #153 R3: structural classification
    spaced = trade(99_000, M0 + 5 * SEC + 3, 1005).replace('"f":"BIN_TRADE"', '"f": "BIN_TRADE"')
    st, res = run(tmp_path, extra=[spaced])
    assert res["windows"][0]["dups_in_window"] == 1                   # seen, not silently skipped
