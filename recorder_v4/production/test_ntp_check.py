"""Tests of ntp_check.py (DESIGN_RESEARCH_READY.md F2; QMS #139r2).  Offline: fake servers, fake chrony, a temporary
leap-second table.

Run: python -m pytest -q test_ntp_check.py
"""
import json
import struct
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import ntp_check as N  # noqa: E402

CSV = ("A9FEA97B,169.254.169.123,4,1792324699.067810791,0.000005808,-0.000005299,0.000008381,-11.152,-0.006,"
       "0.315,0.000418659,0.000282042,16.3,Normal")


def resp(tx, t2, t3, li=0, mode=4, stratum=2, root_delay=0.001, root_disp=0.0005, origin=None):
    head = bytes([(li << 6) | (4 << 3) | mode, stratum, 6, 0xEC])
    return (head + struct.pack("!II", int(root_delay * 65536), int(root_disp * 65536)) + b"GOOG" + bytes(8)
            + (tx if origin is None else origin) + N.to_ntp(t2) + N.to_ntp(t3))


def chrony_ok(system_time=0.000006, residual=-0.006, skew=0.315, leap="Normal"):
    return {"system_time_s": system_time, "residual_freq_ppm": residual, "skew_ppm": skew, "leap_status": leap}


def test_a_valid_packet_and_its_interval():
    tx = N.to_ntp(1000.0)
    p = N.evaluate(resp(tx, 1000.011, 1000.0105), tx, 1000.0, 1000.02, 0, 20_000_000)
    assert p["valid"] and p["problems"] == []
    assert abs(p["theta_s"] - 0.00075) < 1e-6 and abs(p["delta_s"] - 0.0205) < 1e-6
    e = p["root_delay_s"] / 2 + p["root_dispersion_s"] + N.E_REF_S                 # 16.16 short format, quantized
    assert abs(p["root_delay_s"] - 0.001) < 2 ** -16 and abs(p["root_dispersion_s"] - 0.0005) < 2 ** -16
    assert abs(p["interval_s"][0] - (0.00075 - 0.01025 - e)) < 1e-5 and abs(p["interval_s"][1] - (0.00075 + 0.01025 + e)) < 1e-5


def test_every_validation_rule_rejects():
    tx = N.to_ntp(1000.0)
    ok = dict(t1=1000.0, t4=1000.02, m1=0, m4=20_000_000)
    cases = {
        "mode": resp(tx, 1000.011, 1000.0105, mode=3),
        "stratum": resp(tx, 1000.011, 1000.0105, stratum=0),
        "unsynchronized": resp(tx, 1000.011, 1000.0105, li=3),
        "leap second announced": resp(tx, 1000.011, 1000.0105, li=1),
        "origin": resp(tx, 1000.011, 1000.0105, origin=N.to_ntp(999.0)),
        "root delay": resp(tx, 1000.011, 1000.0105, root_delay=0.02),
    }
    for word, data in cases.items():
        p = N.evaluate(data, tx, **ok)
        assert not p["valid"] and any(word in x for x in p["problems"]), word
    p = N.evaluate(resp(tx, 1000.15, 1000.15), tx, 1000.0, 1000.3, 0, 300_000_000)            # round trip 0.3 s
    assert not p["valid"] and any("round trip" in x for x in p["problems"])
    p = N.evaluate(resp(tx, 1000.011, 1000.0105), tx, 1000.0, 1000.02, 0, 10_000_000)          # wall 20 ms, mono 10 ms
    assert not p["valid"] and any("step" in x for x in p["problems"])
    assert not N.evaluate(b"\x24" * 20, tx, **ok)["valid"]


def server(name, theta, m_mid, delta=0.02, valid=True):
    return {"server": name, "packets": [{"valid": valid, "m_mid": m_mid, "interval_s": [theta - delta / 2 - 0.002,
                                                                                         theta + delta / 2 + 0.002]}]}


def test_consistent_intersection_is_transported_to_the_median_instant():
    s = [server("a", 0.0005, 1_000_000_000), server("b", 0.0010, 3_000_000_000)]
    r = N.combine(s, chrony_ok(), chrony_ok(), 4.0, 0.0001, None)
    assert r["status"] == "consistent" and r["m_star"] == 2_000_000_000
    rate = (0.006 + 0.315 + N.SLEW_MARGIN_PPM) * 1e-6
    w = rate * 1.0 + 0.000006                                              # each packet is 1 s from m*
    assert abs(r["intersection_s"][0] - (0.0010 - 0.012 - w)) < 1e-9 and abs(r["intersection_s"][1] - (0.0005 + 0.012 + w)) < 1e-9
    assert r["bound_s"] == max(abs(x) for x in r["intersection_s"])


def test_inconsistent_and_every_fail_closed_condition():
    far = [server("a", 0.0, 1_000_000_000), server("b", 0.5, 1_000_000_000)]
    assert N.combine(far, chrony_ok(), chrony_ok(), 2.0, 0.0, None)["status"] == "inconsistent"
    two = [server("a", 0.0, 1_000_000_000), server("b", 0.001, 1_000_000_000)]
    checks = {
        "chrony tracking missing": N.combine(two, None, chrony_ok(), 2.0, 0.0, None),
        "slew is pending": N.combine(two, chrony_ok(system_time=0.002), chrony_ok(), 2.0, 0.0, None),
        "leap status": N.combine(two, chrony_ok(leap="Insert second"), chrony_ok(), 2.0, 0.0, None),
        "spans": N.combine(two, chrony_ok(), chrony_ok(), 11.0, 0.0, None),
        "step": N.combine(two, chrony_ok(), chrony_ok(), 2.0, 0.002, None),
        "leap second": N.combine(two, chrony_ok(), chrony_ok(), 2.0, 0.0, "a listed leap second is within ±24 h"),
        "2 needed": N.combine([server("a", 0.0, 1), server("b", 0.0, 1, valid=False)], chrony_ok(), chrony_ok(),
                              2.0, 0.0, None),
    }
    for word, r in checks.items():
        assert r["status"] == "inconclusive" and any(word in x for x in r["reasons"]), word


def test_the_leap_table(tmp_path):
    p = tmp_path / "leap.list"
    assert "unreadable" in N.leap_problem(1792324699.0, p)
    p.write_text("#@\t4023129600\n3692217600\t37\t# 1 Jan 2017\n")
    assert N.leap_problem(1792324699.0, p) is None
    assert "expired" in N.leap_problem(4023129600 - N.NTP_EPOCH + 1, p)
    assert "within" in N.leap_problem(3692217600 - N.NTP_EPOCH + 3600, p)
    p.write_text("3692217600\t37\n")
    assert "expired" in N.leap_problem(1792324699.0, p)                   # no expiry line: fail closed


def test_chrony_parsing_and_failure():
    class R:
        def __init__(self, out):
            self.stdout = out
    c = N.chrony(run=lambda *a, **k: R(CSV))
    assert c["system_time_s"] == 0.000005808 and c["skew_ppm"] == 0.315 and c["leap_status"] == "Normal"
    assert N.chrony(run=lambda *a, **k: R("garbage")) is None

    def boom(*a, **k):
        raise OSError("no chronyc")
    assert N.chrony(run=boom) is None


def test_query_with_a_fake_server_and_a_timeout():
    clock = {"t": 1000.0, "m": 0}

    def now():
        clock["t"] += 0.005
        return clock["t"]

    def mono():
        clock["m"] += 5_000_000
        return clock["m"]

    class Sock:
        def __init__(self, *a):
            self.req = None

        def settimeout(self, t):
            pass

        def sendto(self, data, addr):
            self.req = data

        def recvfrom(self, n):
            tx = self.req[40:48]
            t = N.from_ntp(tx)
            return resp(tx, t + 0.004, t + 0.0045), ("1.2.3.4", 123)

        def close(self):
            pass
    r = N.query("x", now=now, mono=mono, sock=Sock, resolve=lambda *a: [(0, 0, 0, "", ("1.2.3.4", 123))])
    assert len(r["packets"]) == N.REQUESTS and all(p["valid"] for p in r["packets"])

    class Mute(Sock):
        def recvfrom(self, n):
            raise TimeoutError("timed out")
    r = N.query("x", now=now, mono=mono, sock=Mute, resolve=lambda *a: [(0, 0, 0, "", ("1.2.3.4", 123))])
    assert all(p["error"] == "TimeoutError" and not p["valid"] for p in r["packets"])

    def nodns(*a):
        raise OSError("dns")
    assert N.query("x", resolve=nodns)["error"].startswith("resolve")


def test_run_writes_once_with_the_assumptions(tmp_path):
    srv = [server("a", 0.0005, 1_000_000_000), server("b", 0.001, 1_000_000_000)]
    it = iter(srv * 2)
    t = {"v": 1792324800.0}

    def now():
        t["v"] += 0.5
        return t["v"]
    m = {"v": 0}

    def mono():
        m["v"] += 500_000_000
        return m["v"]
    st = N.run(tmp_path, now=now, mono=mono, q=lambda h: next(it), tracking=chrony_ok, leap=lambda x: None)
    files = list(tmp_path.glob("ntp_*.json"))
    assert st == "consistent" and len(files) == 1
    d = json.loads(files[0].read_text())
    assert d["assumptions"]["e_ref_s"] == 0.001 and "not a certified UTC bound" in d["wording"]
    assert d["result"]["status"] == "consistent" and d["chrony_before"] and d["servers"]
    t["v"] = 1792324800.0
    assert N.run(tmp_path, now=now, mono=mono, q=lambda h: next(it), tracking=chrony_ok, leap=lambda x: None) == "exists"


def test_a_failed_run_leaves_a_failure_record(tmp_path):
    assert N.record_failure(tmp_path, "2026101812", "the run did not finish (exit 137)") == "failed"
    d = json.loads((tmp_path / "ntp_2026101812.json").read_text())
    assert d["result"]["status"] == "failed" and "137" in d["result"]["reasons"][0] and d["hour"] == "2026101812"
    assert N.record_failure(tmp_path, "2026101812", "again") == "exists"           # an existing record is kept


def test_non_finite_or_invalid_tracking_fails_closed():
    class R:
        def __init__(self, out):
            self.stdout = out
    for bad in (CSV.replace("0.000005808", "nan"), CSV.replace(",0.315,", ",inf,"), CSV.replace(",0.315,", ",-0.3,"),
                CSV.replace("-0.006", "-inf")):
        assert N.chrony(run=lambda *a, **k: R(bad)) is None
    two = [server("a", 0.0, 1_000_000_000), server("b", 0.001, 1_000_000_000)]
    for c in (chrony_ok(system_time=float("nan")), chrony_ok(residual=float("inf")), chrony_ok(skew=-1.0)):
        r = N.combine(two, c, chrony_ok(), 2.0, 0.0, None)
        assert r["status"] == "inconclusive" and "invalid" in r["reasons"][0] and "intersection_s" not in r
    inf = [server("a", float("inf"), 1), server("b", 0.0, 1)]
    r = N.combine(inf, chrony_ok(), chrony_ok(), 2.0, 0.0, None)
    assert r["status"] == "inconclusive"
