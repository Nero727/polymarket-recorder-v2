"""ntp_check.py -- independent-reference clock consistency measurement (DESIGN_RESEARCH_READY.md F2; QMS #139r2).

REPORT ONLY: never used for admission (r2 supports no UTC-dependent use).  Wording of every result: an
"independent-reference consistency measurement, conditional on e_ref = 1 ms and the declared rate assumptions"; not a
certified UTC bound.

One run (hourly at :03, a few seconds): chrony tracking, then REQUESTS SNTP v4 client requests to each SERVER, then
chrony tracking again.  Per request: wall time and CLOCK_MONOTONIC ns at send and receive, and the server's leap
indicator, version, mode, stratum, reference id, root delay, root dispersion and timestamps.
  validation  mode 4; stratum 1-15; leap indicator 0 (3 = unsynchronized and 1/2 = a leap second announced both
              fail); the origin timestamp echoes ours; non-zero receive and transmit timestamps; round trip
              0 <= δ < MAX_RTT_S; root delay/2 + root dispersion < MAX_ROOT_S; |Δwall - Δmono| < MAX_STEP_S across the
              request.  Failing packets are kept with their problems.
  per packet  θ = ((T2 - T1) + (T3 - T4)) / 2 (server minus local), δ = (T4 - T1) - (T3 - T2), at its monotonic
              midpoint m_p; the interval for (UTC - local) is [θ - δ/2 - e_srv, θ + δ/2 + e_srv] with
              e_srv = root delay/2 + root dispersion + E_REF_S (a declared ASSUMPTION, not a validated accuracy).
  transport   to m* = the median m_p of the valid packets: each interval is widened by r × |m* - m_p| + sys_offset,
              r = (max |residual freq| + max skew + SLEW_MARGIN_PPM) × 1e-6 over the chrony readings before and
              after, sys_offset = the larger |system time| of those readings (the slew still pending).
  fail closed (status inconclusive) when a chrony reading is missing, sys_offset > MAX_SYS_OFFSET_S, a leap status is
              not Normal, the run spans more than MAX_SPAN_S of monotonic time, |Δwall - Δmono| over the whole run
              >= MAX_STEP_S, the leap-second table is missing or expired or a listed leap second is within ±24 h, or
              fewer than 2 servers have a valid packet.
  result      consistent (the intersection of the transported intervals is non-empty: reported with its larger
              |endpoint|), inconsistent (empty), or inconclusive (with every reason).  Chrony's own values are
              reported beside it, never merged.
Output: OUT_DIR/ntp_<YYYYMMDDHH>.json (UTC hour of the run), written once (temporary file, fsync, hard link).

A run that fails writes a failure record instead (status failed, with the error), and ntp_hourly.sh writes one with
--record-failure HOUR RC when the process did not finish (e.g. killed by its scope).  Hours in which the job did not
run at all have no file and are counted as missing by readers (report only).
Usage: ntp_check.py OUT_DIR                              Exit 0 = written or present; 1 = error.
       ntp_check.py OUT_DIR --record-failure YYYYMMDDHH RC
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import socket
import statistics
import struct
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

SERVERS = ("time.cloudflare.com", "time.google.com", "ptbtime1.ptb.de")
REQUESTS = 4
TIMEOUT_S = 2.0
E_REF_S = 0.001                       # declared assumption: the servers' UTC error beyond their root values
SLEW_MARGIN_PPM = 100.0               # declared margin for slew in the transport rate
MAX_RTT_S, MAX_ROOT_S, MAX_STEP_S = 0.2, 0.010, 0.001
MAX_SYS_OFFSET_S, MAX_SPAN_S = 0.001, 10.0
LEAP_LIST = Path("/usr/share/zoneinfo/leap-seconds.list")
LEAP_GUARD_S = 24 * 3600
NTP_EPOCH = 2208988800                # 1900-01-01 to 1970-01-01
WORDING = ("independent-reference consistency measurement, conditional on e_ref = 1 ms and the declared rate "
           "assumptions; not a certified UTC bound; report only, never used for admission")


def to_ntp(t: float) -> bytes:
    sec = int(t)
    return struct.pack("!II", (sec + NTP_EPOCH) & 0xFFFFFFFF, int((t - sec) * 2 ** 32) & 0xFFFFFFFF)


def from_ntp(b: bytes) -> float:
    sec, frac = struct.unpack("!II", b)
    return sec - NTP_EPOCH + frac / 2 ** 32


def short(b: bytes) -> float:
    """NTP short format (unsigned 16.16 seconds)."""
    return struct.unpack("!I", b)[0] / 65536.0


def evaluate(data: bytes, tx: bytes, t1: float, t4: float, m1: int, m4: int) -> dict:
    out = {"t1": t1, "t4": t4, "m1": m1, "m4": m4, "m_mid": (m1 + m4) // 2, "length": len(data)}
    problems = []
    step = abs((t4 - t1) - (m4 - m1) / 1e9)
    out["wall_mono_step_s"] = step
    if step >= MAX_STEP_S:
        problems.append("wall/monotonic step during the request")
    if len(data) < 48:
        out.update(problems=problems + ["short response"], valid=False)
        return out
    li, vn, mode, stratum = data[0] >> 6, (data[0] >> 3) & 7, data[0] & 7, data[1]
    root_delay, root_disp = short(data[4:8]), short(data[8:12])
    t2, t3 = from_ntp(data[32:40]), from_ntp(data[40:48])
    theta = ((t2 - t1) + (t3 - t4)) / 2
    delta = (t4 - t1) - (t3 - t2)
    if mode != 4:
        problems.append(f"mode {mode}")
    if not 1 <= stratum <= 15:
        problems.append(f"stratum {stratum}")
    if li == 3:
        problems.append("leap indicator 3 (unsynchronized)")
    elif li in (1, 2):
        problems.append(f"leap second announced (leap indicator {li})")
    if data[24:32] != tx:
        problems.append("origin timestamp does not echo ours")
    if data[32:40] == bytes(8) or data[40:48] == bytes(8):
        problems.append("zero server timestamp")
    if not 0 <= delta < MAX_RTT_S:
        problems.append(f"round trip {delta:.6f} s outside [0, {MAX_RTT_S})")
    if root_delay / 2 + root_disp >= MAX_ROOT_S:
        problems.append(f"root delay/2 + dispersion {root_delay / 2 + root_disp:.6f} s >= {MAX_ROOT_S}")
    e_srv = root_delay / 2 + root_disp + E_REF_S
    refid = data[12:16]
    out.update(leap_indicator=li, version=vn, mode=mode, stratum=stratum, root_delay_s=root_delay,
               root_dispersion_s=root_disp, reference_id=(refid.decode("ascii", "replace").strip("\0")
                                                          if stratum == 1 else refid.hex()),
               t2=t2, t3=t3, theta_s=theta, delta_s=delta, e_srv_s=e_srv,
               interval_s=[theta - delta / 2 - e_srv, theta + delta / 2 + e_srv], problems=problems,
               valid=not problems)
    return out


def query(host: str, now: Callable = time.time, mono: Callable = time.monotonic_ns,
          sock: Callable = socket.socket, resolve: Callable = socket.getaddrinfo) -> dict:
    res = {"server": host, "packets": []}
    try:
        addr = resolve(host, 123, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
    except OSError as e:
        res["error"] = f"resolve: {type(e).__name__}"
        return res
    res["address"] = addr[0]
    for i in range(REQUESTS):
        s = sock(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.settimeout(TIMEOUT_S)
            t1, m1 = now(), mono()
            tx = to_ntp(t1)
            s.sendto(b"\x23" + bytes(39) + tx, addr)                 # LI 0, VN 4, mode 3 (client)
            data = s.recvfrom(512)[0]
            t4, m4 = now(), mono()
        except OSError as e:
            res["packets"].append({"i": i, "error": type(e).__name__, "valid": False})
            continue
        finally:
            s.close()
        res["packets"].append({"i": i, **evaluate(data, tx, t1, t4, m1, m4)})
    return res


def chrony(run: Callable = subprocess.run) -> Optional[dict]:
    """chronyc -c tracking, or None when it is unavailable or malformed (fail closed).  Every numeric field must be
    finite and the skew non-negative (QMS #141 R2: NaN or infinities would bypass the thresholds)."""
    try:
        f = run(["chronyc", "-c", "tracking"], capture_output=True, text=True, timeout=5).stdout.strip().split(",")
        c = {"reference_id": f[0], "reference": f[1], "stratum": int(f[2]), "ref_time": float(f[3]),
             "system_time_s": float(f[4]), "last_offset_s": float(f[5]), "rms_offset_s": float(f[6]),
             "frequency_ppm": float(f[7]), "residual_freq_ppm": float(f[8]), "skew_ppm": float(f[9]),
             "root_delay_s": float(f[10]), "root_dispersion_s": float(f[11]), "update_interval_s": float(f[12]),
             "leap_status": f[13]}
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return None
    if not all(math.isfinite(v) for v in c.values() if isinstance(v, float)) or c["skew_ppm"] < 0:
        return None
    return c


def tracking_problem(c: Optional[dict]) -> Optional[str]:
    """Why a tracking reading cannot be used (also for readings that did not come from chrony())."""
    if c is None:
        return "missing"
    try:
        vals = [float(c["system_time_s"]), float(c["residual_freq_ppm"]), float(c["skew_ppm"])]
    except (KeyError, TypeError, ValueError):
        return "malformed"
    if not all(math.isfinite(v) for v in vals):
        return "non-finite value"
    if vals[2] < 0:
        return "negative skew"
    return None


def leap_problem(t: float, path: Path = LEAP_LIST) -> Optional[str]:
    """None, or why the leap-second condition fails closed: no readable table, an expired one, or a leap second
    listed within ±LEAP_GUARD_S of t."""
    try:
        lines = path.read_text().splitlines()
    except OSError as e:
        return f"leap-second table unreadable ({type(e).__name__})"
    expires = None
    leaps = []
    for ln in lines:
        if ln.startswith("#@"):
            try:
                expires = int(ln.split()[1]) - NTP_EPOCH
            except (IndexError, ValueError):
                pass
        elif ln.strip() and not ln.startswith("#"):
            try:
                leaps.append(int(ln.split()[0]) - NTP_EPOCH)
            except (IndexError, ValueError):
                pass
    if expires is None or expires <= t:
        return "leap-second table expired or without an expiry line"
    if any(abs(t - x) <= LEAP_GUARD_S for x in leaps):
        return "a listed leap second is within ±24 h"
    return None


def combine(servers: list, before: Optional[dict], after: Optional[dict], span_s: float, run_step_s: float,
            leap: Optional[str]) -> dict:
    reasons = []
    bad = [f"{w}: {p}" for w, p in (("before", tracking_problem(before)), ("after", tracking_problem(after))) if p]
    if bad:
        reasons.append("chrony tracking missing or invalid (" + "; ".join(bad) + ")")
        sys_off = None
    else:
        sys_off = max(abs(before["system_time_s"]), abs(after["system_time_s"]))
        if sys_off > MAX_SYS_OFFSET_S:
            reasons.append(f"chrony system time offset {sys_off:.6f} s > {MAX_SYS_OFFSET_S} s (a slew is pending)")
        if before["leap_status"] != "Normal" or after["leap_status"] != "Normal":
            reasons.append(f"chrony leap status {before['leap_status']} / {after['leap_status']}")
    if span_s > MAX_SPAN_S:
        reasons.append(f"run spans {span_s:.3f} s of monotonic time > {MAX_SPAN_S} s")
    if run_step_s >= MAX_STEP_S:
        reasons.append(f"wall/monotonic step {run_step_s:.6f} s over the run")
    if leap:
        reasons.append(leap)
    valid = [p for s in servers for p in s["packets"] if p.get("valid")]
    agreeing = {s["server"] for s in servers if any(p.get("valid") for p in s["packets"])}
    if len(agreeing) < 2:
        reasons.append(f"{len(agreeing)} server(s) with a valid packet (2 needed)")
    res = {"status": "inconclusive", "reasons": reasons, "servers_with_valid_packets": sorted(agreeing),
           "valid_packets": len(valid)}
    if reasons:
        return res
    r = (max(abs(before["residual_freq_ppm"]), abs(after["residual_freq_ppm"]))
         + max(before["skew_ppm"], after["skew_ppm"]) + SLEW_MARGIN_PPM) * 1e-6
    m_star = int(statistics.median(p["m_mid"] for p in valid))
    lo, hi = float("-inf"), float("inf")
    for p in valid:
        w = r * abs(m_star - p["m_mid"]) / 1e9 + sys_off
        lo, hi = max(lo, p["interval_s"][0] - w), min(hi, p["interval_s"][1] + w)
    res.update(m_star=m_star, rate=r, sys_offset_s=sys_off)
    if not all(math.isfinite(x) for x in (r, sys_off, lo, hi)) or r < 0 or sys_off < 0:
        res.update(status="inconclusive", reasons=["non-finite or negative transport terms or endpoints"])
        return res
    if lo <= hi:
        res.update(status="consistent", intersection_s=[lo, hi], bound_s=max(abs(lo), abs(hi)))
    else:
        res.update(status="inconsistent", intersection_s=None, gap_s=lo - hi)
    return res


def write_once(p: Path, doc: dict) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    tmp.write_text(json.dumps(doc, indent=1))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()


def record_failure(out_dir: Path, hour: str, why: str) -> str:
    """A failure record for the hour, unless the hour already has a record."""
    dest = out_dir / f"ntp_{hour}.json"
    if dest.exists():
        return "exists"
    write_once(dest, {"tool": "ntp_check.py", "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                      "design": "DESIGN_RESEARCH_READY.md F2 (QMS #139r2)", "wording": WORDING, "hour": hour,
                      "result": {"status": "failed", "reasons": [why[:500]]}})
    return "failed"


def run(out_dir: Path, now: Callable = time.time, mono: Callable = time.monotonic_ns, q: Callable = query,
        tracking: Callable = chrony, leap: Callable = leap_problem) -> str:
    t0 = now()
    dest = out_dir / f"ntp_{time.strftime('%Y%m%d%H', time.gmtime(t0))}.json"
    if dest.exists():
        return "exists"
    m0 = mono()
    before = tracking()
    servers = [q(h) for h in SERVERS]
    after = tracking()
    t9, m9 = now(), mono()
    span = (m9 - m0) / 1e9
    result = combine(servers, before, after, span, abs((t9 - t0) - span), leap(t0))
    write_once(dest, {"tool": "ntp_check.py", "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                      "design": "DESIGN_RESEARCH_READY.md F2 (QMS #139r2)", "wording": WORDING,
                      "assumptions": {"e_ref_s": E_REF_S, "slew_margin_ppm": SLEW_MARGIN_PPM, "sign": "UTC - local",
                                      "servers": list(SERVERS), "requests_per_server": REQUESTS},
                      "limits": {"max_rtt_s": MAX_RTT_S, "max_root_s": MAX_ROOT_S, "max_step_s": MAX_STEP_S,
                                 "max_sys_offset_s": MAX_SYS_OFFSET_S, "max_span_s": MAX_SPAN_S},
                      "run": {"t_start": t0, "m_start": m0, "t_end": t9, "m_end": m9, "span_s": span},
                      "chrony_before": before, "chrony_after": after, "servers": servers, "result": result})
    return result["status"]


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[2] == "--record-failure":
        print(f"ntp_check: {record_failure(Path(sys.argv[1]), sys.argv[3], f'the run did not finish (exit {sys.argv[4]})')}")
        sys.exit(0)
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(1)
    try:
        st = run(Path(sys.argv[1]))
    except Exception as e:  # noqa: BLE001
        hour = time.strftime("%Y%m%d%H", time.gmtime())
        print(f"ntp_check: ERROR {type(e).__name__}: {e}; {record_failure(Path(sys.argv[1]), hour, f'{type(e).__name__}: {e}')}")
        sys.exit(1)
    print(f"ntp_check: {st}")
    sys.exit(0)
