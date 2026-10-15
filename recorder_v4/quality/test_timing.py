"""Fixtures for timing.py (DESIGN_TIMING.md section A, QMS #114r2).  Offline, seconds.

Run: python -m pytest -q test_timing.py
"""
import gzip
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import timing as tm  # noqa: E402

HOUR = "2026101413"
H0 = 1791982800                                  # 2026-10-14 13:00 UTC
CHRONY = ("Reference ID    : A9FEA97B (169.254.169.123)\nSystem time     : 0.000002997 seconds slow of NTP time\n"
          "Root delay      : 0.000402153 seconds\nRoot dispersion : 0.000189543 seconds\nSkew            : 0.227 ppm\n"
          "Update interval : 16.3 seconds\nLeap status     : Normal\n")


class Hour:
    def __init__(self) -> None:
        self.o = 0
        self.rows: dict[str, list] = {}

    def add(self, st: str, f: str, t: float, k: str, p, e: int = 1) -> None:
        self.o += 1
        self.rows.setdefault(st, []).append({"v": "raw1", "b": "x", "s": "S", "st": st, "f": f, "e": e, "o": self.o,
                                             "t": t, "m": int(round((t - H0 + 1000) * 1e9)), "k": k, "pt": "text",
                                             "n": 0, "p": p if isinstance(p, str) else json.dumps(p)})

    def pm(self, t: float, ts_ms: int, et: str = "price_change") -> None:
        self.add("pm", "PM:btc-updown-15m-1", t, "msg", [{"event_type": et, "timestamp": str(ts_ms)}])

    def write(self, sd: Path, tamper: bool = False) -> Path:
        sd.mkdir(parents=True)
        (sd / "session_manifest.json").write_text(json.dumps({"raw_session": "S", "build": "x"}))
        for st, rows in self.rows.items():
            raw = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode()
            gz = f"{st}_S_{HOUR}_001.jsonl.gz"
            (sd / gz).write_bytes(gzip.compress(raw))
            sha = hashlib.sha256((sd / gz).read_bytes()).hexdigest()
            (sd / gz.replace(".jsonl.gz", ".manifest.json")).write_text(json.dumps(
                {"gz": gz, "gz_sha256": "0" * 64 if tamper else sha, "raw_lines": len(rows), "stream": st,
                 "first_ordinal": rows[0]["o"], "hour": HOUR, "part": 1}))
        return sd


def run(tmp_path: Path, h: Hour, **kw) -> dict:
    sd = h.write(tmp_path / "S", **kw)
    return tm.run(str(sd), HOUR, str(tmp_path / "out.json"))


def test_quantiles_are_exact_to_the_histogram_resolution():
    x = tm.Hist()
    for v in range(1, 101):
        x.add(float(v))
    s = x.summary()
    assert (s["n"], s["p1_ms"], s["p50_ms"], s["p95_ms"], s["p99_ms"], s["max_ms"]) == (100, 1.0, 50.0, 95.0, 99.0, 100.0)
    assert (s["n_below_p1"], s["n_above_p99"], s["share_below_zero"]) == (0, 1, 0.0)


def test_a_constant_delay_with_zero_jitter_stays_unbounded(tmp_path):
    h = Hour()
    for i in range(300):
        t = H0 + 10 + i * 0.5
        h.pm(t, int(round(t * 1000)) - 200)                      # every message exactly 200 ms behind
    r = run(tmp_path, h)
    d = r["T1_delay_ms"]["PM/price_change"]
    assert r["status"] == "OK" and d["p0.1_ms"] == d["p50_ms"] == d["p99_ms"] == 200.0
    assert r["evidence_status"]["path_and_callback_delay"] == "UNBOUNDED"
    assert r["evidence_status"]["differential_latency_between_feeds"] == "UNBOUNDED"


def test_ties_inversions_and_bunching(tmp_path):
    h = Hour()
    base = H0 + 100
    h.pm(base, 1000)
    h.pm(base + 0.010, 1000)                                     # tie with the previous event
    h.pm(base + 0.020, 900)                                      # inversion of 100 ms
    h.pm(base + 0.0205, 1060)                                    # received 0.5 ms later, venue +60 ms: bunched
    r = run(tmp_path, h)
    assert r["T0"]["PM/price_change"]["tie_with_previous_event_of_connection"] == 1
    t2 = r["T2_order_gaps"]["PM"]
    assert (t2["inversions"], t2["largest_inversion_ms"], t2["bunched"]) == (1, 100, 1)


def burst_hour(offset_ms: int = 0) -> Hour:
    h = Hour()
    for s in range(60):                                           # 60 quiet seconds: 2 messages each
        for j in range(2):
            t = H0 + s + j * 0.4
            h.pm(t, int(t * 1000) - 50 + offset_ms)
    for j in range(40):                                           # one busy second: 40 messages, delays 50-54 ms
        t = H0 + 60 + j * 0.02
        h.pm(t, int(round(t * 1000)) - 50 - j % 5 + offset_ms)
    return h


def test_burst_flags_follow_the_frozen_or_rule_and_ignore_a_constant_offset(tmp_path):
    a = run(tmp_path / "a", burst_hour())["T3_load"]["per_family"]["PM"]
    b = run(tmp_path / "b", burst_hour(offset_ms=200))["T3_load"]["per_family"]["PM"]
    assert a["burst_seconds"] == 1 and a["burst_by"] == {"count": 1}
    assert (a["burst_list"], a["burst_seconds"], a["median_count"]) == (b["burst_list"], b["burst_seconds"],
                                                                        b["median_count"])


def test_a_zero_median_spread_flags_every_spread_second_literally(tmp_path):
    h = Hour()
    for s in range(30):                                           # 12 messages a second, identical delays
        for j in range(12):
            t = H0 + s + j * 0.05
            h.pm(t, int(round(t * 1000)) - 30)
    p = run(tmp_path, h)["T3_load"]["per_family"]["PM"]
    assert p["median_spread_ms"] == 0.0 and p["burst_seconds"] == 30 and p["burst_by"] == {"spread": 30}


def test_chrony_record_and_reference_bound(tmp_path):
    h = Hour()
    h.pm(H0 + 5, int((H0 + 5) * 1000) - 10)
    h.add("ctrl", "recorder", H0 + 6, "status", {"event": "clock", "chrony": CHRONY}, e=0)
    c = run(tmp_path, h)["T4_clock"]["chrony"][0]
    assert c["offset"] == -0.000002997 and c["leap"] == "Normal" and c["skew_ppm"] == 0.227
    assert abs(c["B_ref_s"] - (0.000002997 + 0.000402153 / 2 + 0.000189543)) < 1e-12


def test_no_clock_record_leaves_the_local_clock_unbounded(tmp_path):
    h = Hour()
    h.pm(H0 + 5, int((H0 + 5) * 1000) - 10)
    assert run(tmp_path, h)["evidence_status"]["local_wall_clock_error"].startswith("UNBOUNDED")


def test_a_tampered_chunk_fails_the_hour(tmp_path):
    h = Hour()
    h.pm(H0 + 5, int((H0 + 5) * 1000) - 10)
    assert run(tmp_path, h, tamper=True)["status"] == "FAILED"


def test_venue_time_parsing_for_binance_coinbase_and_polybolt(tmp_path):
    h = Hour()
    t = H0 + 7.0
    h.add("spot", "BIN_TRADE", t, "msg", {"e": "trade", "E": int(t * 1000) - 40, "T": int(t * 1000) - 45})
    h.add("spot", "CB", t, "msg", {"type": "ticker", "time": "2026-10-14T13:00:06.950000Z"})
    h.add("ref", "POLYBOLT", t, "msg", {"channel": "price.crypto", "ts": (H0 + 6) * 1000})
    h.add("spot", "BIN", t, "msg", {"u": 1, "b": "1", "a": "2"})
    r = run(tmp_path, h)["T1_delay_ms"]
    assert r["BIN_TRADE/t-E"]["p50_ms"] == 40.0 and r["BIN_TRADE/E-T"]["p50_ms"] == 5.0
    assert r["CB/ticker"]["p50_ms"] == 50.0 and r["POLYBOLT/price.crypto"]["p50_ms"] == 1000.0
