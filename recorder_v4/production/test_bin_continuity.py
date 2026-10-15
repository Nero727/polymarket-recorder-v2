"""Fixtures for bin_continuity.py version 2 (rev 7 stage 1; QMS #118 R5).  Offline: a fake Binance REST venue.

Run: python -m pytest -q test_bin_continuity.py
"""
import gzip
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import bin_continuity as bc  # noqa: E402

HOUR = "2026101513"
T0_MS = 1792069200000                                              # 13:00 UTC
IDS = range(280, 2080)                                             # 360 trades per hour from 11:00 to 15:59


def T(i):                                                          # trade time: one trade every 10 s, id 1000 at 13:00
    return T0_MS + (i - 1000) * 10_000


class Venue:
    """/api/v3/aggTrades over one aggregate per trade (a = id + 10**6), or over the given aggregates."""

    def __init__(self, aggs=None, fail_pages=False):
        self.aggs = aggs or [{"a": i + 10 ** 6, "p": "1", "q": "1", "f": i, "l": i, "T": T(i), "m": False} for i in IDS]
        self.fail_pages, self.calls = fail_pages, []

    def __call__(self, url):
        self.calls.append(url)
        q = dict(x.split("=") for x in url.split("?")[1].split("&"))
        lim = int(q["limit"])
        if self.fail_pages and lim == 1000:
            raise OSError("network")
        if "fromId" in q:
            rows = [r for r in self.aggs if r["a"] >= int(q["fromId"])]
        else:
            rows = [r for r in self.aggs if int(q["startTime"]) <= r["T"] <= int(q["endTime"])]
        return 200, json.dumps(rows[:lim])


def write(root, ns, hour, idx, trades, part=False, sess="S"):
    """trades: (id, trade time ms, receive wall s)."""
    sd = root / ns / f"session_{sess}"
    sd.mkdir(parents=True, exist_ok=True)
    rows = [{"st": "spot", "f": "BIN", "e": 1, "o": 0, "t": 0.0, "m": 0, "k": "msg", "pt": "text", "p": "{}"}]
    for k, (i, t_ms, wall) in enumerate(trades):
        rows.append({"st": "spot", "f": "BIN_TRADE", "e": 1, "o": k + 1, "t": wall, "m": k, "k": "msg", "pt": "text",
                     "p": json.dumps({"e": "trade", "E": t_ms + 1, "s": "BTCUSDT", "t": i, "p": "1", "q": "1",
                                      "T": t_ms})})
    text = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows)
    name = f"spot_{sess}_{hour}_{idx:03d}.jsonl"
    if part:
        (sd / (name + ".part")).write_text(text)
    else:
        (sd / (name + ".gz")).write_bytes(gzip.compress(text.encode()))


def capture(root, ns, ids, delay_ms=50):
    """One chunk per receive hour."""
    by_hour: dict = {}
    for i in ids:
        wall = (T(i) + delay_ms) / 1000.0
        by_hour.setdefault(bc.hour_add(HOUR, int((wall * 1000 - T0_MS) // 3_600_000)), []).append((i, T(i), wall))
    for h, tr in by_hour.items():
        write(root, ns, h, 1, tr)


def run(tmp_path, until=HOUR, venue=None, state=None):
    out = tmp_path / "out"
    if state is not None:
        out.mkdir(exist_ok=True)
        (out / "state.json").write_text(json.dumps(state))
    s = bc.catch_up(str(tmp_path / "raw"), str(out), until, get=venue or Venue(), pause_s=0)
    return s, out


def report(out, hour=HOUR):
    return json.loads((out / f"continuity_{hour}.json").read_text())


def test_hour_bounds():
    assert bc.hour_ms(HOUR) == T0_MS and bc.hour_add(HOUR, 11) == "2026101600"


def test_a_complete_hour_is_ok_with_exact_bounds_and_delays(tmp_path):
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, IDS)
    s, out = run(tmp_path)
    r = report(out)
    assert s["ok"] and r["status"] == "OK" and r["expected_ids"] == [1000, 1359] and r["expected_count"] == 360
    sec = r["namespaces"]["second"]
    assert sec["complete"] and sec["messages"] == 360 and sec["duplicates"] == 0 and sec["delay_ms"]["p50"] == 49.0
    assert sec["longest_receive_gap_s"] == 10.0


def test_an_empty_aux_hour_is_flagged_even_when_main_holds_every_trade(tmp_path):
    capture(tmp_path / "raw", "dev", IDS)
    s, out = run(tmp_path)
    r = report(out)
    assert r["status"] == "OK" and r["namespaces"]["second"]["complete"] is False
    assert r["namespaces"]["second"]["missing"] == [[1000, 1359]] and r["namespaces"]["second"]["missing_ids"] == 360


def test_a_missing_tail_is_found_and_recovered_only_as_aggregates(tmp_path):
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, [i for i in IDS if not 1301 <= i <= 1400])
    s, out = run(tmp_path)
    r = report(out)
    assert r["missing_everywhere"] == [[1301, 1359]] and r["status"] == "AGG_ONLY" and not s["ok"]
    assert r["backfill"][0]["covered_by_aggregates"] == 59 and r["backfill"][0]["complete"]
    assert "not the original trade messages" in r["backfill_note"]
    rows = [json.loads(x) for x in gzip.open(out / r["rest_file"]["name"], "rt")]
    assert all(x["status"] == 200 and x["body_sha256"] for x in rows) and len(rows) >= 3


def test_a_trade_received_in_the_next_hour_counts_for_its_own_hour(tmp_path):
    for ns in ("second", "dev"):
        late = [i for i in IDS if i != 1359]
        capture(tmp_path / "raw", ns, late)
        write(tmp_path / "raw", ns, bc.hour_add(HOUR, 1), 0, [(1359, T(1359), T0_MS / 1000 + 3600.5)])
    s, out = run(tmp_path)
    assert report(out)["status"] == "OK" and report(out)["namespaces"]["second"]["complete"]


def test_unrecovered_gaps_stay_open_and_are_retried_with_their_own_evidence(tmp_path):
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, [i for i in IDS if not 1100 <= i <= 1104])
    s, out = run(tmp_path, venue=Venue(fail_pages=True))
    assert report(out)["status"] == "GAPS" and s["open_ranges"] == 1 and not s["ok"]
    s2, _ = run(tmp_path, until=HOUR)                                  # nothing new to process; the retry succeeds
    assert s2["retried"][0]["range"] == [1100, 1104] and s2["retried"][0]["complete"] and s2["open_ranges"] == 0
    assert list(out.glob("retry_*.json")) and list(out.glob("rest_retry_*.jsonl.gz"))
    assert report(out)["status"] == "GAPS"                             # the hour's own report is never rewritten


def test_missed_hours_are_processed_in_order_and_an_open_chunk_stops_the_run(tmp_path):
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, IDS)
    write(tmp_path / "raw", "second", bc.hour_add(HOUR, 1), 0, [], part=True)   # hour 14 still open
    s, out = run(tmp_path, until=bc.hour_add(HOUR, 1), state={"done_through": bc.hour_add(HOUR, -2)})
    assert [p["hour"] for p in s["processed"]] == [bc.hour_add(HOUR, -1)]       # hour 13 needs hour 14's chunks
    assert s["not_ready"]["hour"] == HOUR and not s["ok"]
    assert json.loads((out / "state.json").read_text())["done_through"] == bc.hour_add(HOUR, -1)


def test_backfill_pages_by_aggregate_id_through_equal_timestamps(tmp_path):
    same = T(1100)                                                    # 2500 trades in one millisecond
    aggs = [{"a": i + 10 ** 6, "p": "1", "q": "1", "f": i, "l": i, "T": T(i)} for i in range(280, 1100)] + \
           [{"a": 5 * 10 ** 6 + k, "p": "1", "q": "1", "f": 1100 + k, "l": 1100 + k, "T": same} for k in range(2500)] + \
           [{"a": 6 * 10 ** 6 + i, "p": "1", "q": "1", "f": i + 2500, "l": i + 2500, "T": T(i) + 1}
            for i in range(1100, 2080)]
    v = Venue(aggs=aggs)
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, [i for i in range(280, 1100)])  # every trade from 13:00:00 + 1000 s is missing
    s, out = run(tmp_path, venue=v)
    r = report(out)
    assert r["expected_ids"] == [1000, 1359 + 2500]
    assert r["missing_everywhere"] == [[1100, 3859]] and r["status"] == "AGG_ONLY"
    assert any("fromId=" in u for u in v.calls) and r["backfill"][0]["covered_by_aggregates"] == 2760


def test_duplicates_are_counted(tmp_path):
    capture(tmp_path / "raw", "dev", IDS)
    capture(tmp_path / "raw", "second", IDS)
    write(tmp_path / "raw", "second", HOUR, 2, [(1005, T(1005), T(1005) / 1000 + 0.06)])
    s, out = run(tmp_path)
    sec = report(out)["namespaces"]["second"]
    assert sec["duplicates"] == 1 and sec["messages"] == 361 and sec["complete"]


def test_an_initial_not_ready_hour_keeps_the_cursor(tmp_path):
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, IDS)
    part = tmp_path / "raw" / "second" / "session_S" / f"spot_S_{bc.hour_add(HOUR, 1)}_000.jsonl.part"
    write(tmp_path / "raw", "second", bc.hour_add(HOUR, 1), 0, [], part=True)
    s, out = run(tmp_path)                                             # no state: the cursor starts at --until
    assert s["not_ready"]["hour"] == HOUR and json.loads((out / "state.json").read_text())["next"] == HOUR
    part.unlink()                                                     # the chunk was finalised meanwhile
    s, out = run(tmp_path, until=bc.hour_add(HOUR, 1))
    assert [p["hour"] for p in s["processed"]] == [HOUR, bc.hour_add(HOUR, 1)] and s["ok"]


def test_an_hour_published_before_an_interruption_is_recovered_not_rewritten(tmp_path):
    for ns in ("second", "dev"):
        capture(tmp_path / "raw", ns, [i for i in IDS if not 1100 <= i <= 1104])
    s, out = run(tmp_path, venue=Venue(fail_pages=True))
    published = (out / f"continuity_{HOUR}.json").read_bytes()
    (out / "state.json").write_text(json.dumps({"next": HOUR, "open": []}))   # interrupted before the checkpoint
    s, _ = run(tmp_path, venue=Venue(fail_pages=True))
    st = json.loads((out / "state.json").read_text())
    assert s["processed"] == [{"hour": HOUR, "status": "GAPS", "recovered": True, "second": 5, "dev": 5}]
    assert (out / f"continuity_{HOUR}.json").read_bytes() == published
    assert st["next"] == bc.hour_add(HOUR, 1) and [o["range"] for o in st["open"]] == [[1100, 1104]]


def test_evidence_is_never_overwritten(tmp_path):
    p = tmp_path / "x.json"
    bc.durable_write(p, b"first", overwrite=False)
    try:
        bc.durable_write(p, b"second", overwrite=False)
        raise AssertionError("overwrote")
    except FileExistsError:
        pass
    assert p.read_bytes() == b"first" and [f.name for f in tmp_path.iterdir()] == ["x.json"]
    bc.durable_write(tmp_path / "state.json", b"a", overwrite=True)
    bc.durable_write(tmp_path / "state.json", b"b", overwrite=True)
    assert (tmp_path / "state.json").read_bytes() == b"b"
