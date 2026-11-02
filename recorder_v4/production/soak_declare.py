"""soak_declare.py -- the declaration of the prospective seven-day soak (DESIGN_SOAK.md E1; #176 R1/R2, #177 Q2).

Start conditions, each checked and recorded with its value; the declaration is written only when every one passes:
  e0_done          E0 verified (install_main_rev7 done) and not rolled back;
  l_running        L's newest lifecycle record at most 3700 s old, its cron line present;
  sampler_running  soak_sampler's newest sample at most 180 s old;
  resize           A approved: RZ's record present; otherwise the recorded operator decision (declined/undecided);
  drive_capacity   (#176 R1) Drive free >= 9 x the measured daily upload + 20 GiB.  The daily upload is the largest
                   sum of gz_bytes over both namespaces' day seals of the last 7 sealed days;
  disk_margin      (S3) the projected free space at the next nightly low (now -> 00:35 UTC at the peak hourly write
                   rate of the last 24 h of samples), minus the aux guard (6.0 GB), lasts >= 24 h at that peak rate;
  memory           the newest sample's MemAvailable >= 300 MiB;
  recorders        both units active;
  mindex           no m-index attention item beyond the declared known ones (the 10-24 absent second seal);
  readiness_179    the four #179 files installed at their pins.
The declaration (soak_declaration_<T0>.json in OUT, copied to HEALTH_DIR) fixes, before T0:
  the capture interval [T0, T0 + 168 h); the S4 slot [T0 + 84 h 4 min, T0 + 96 h) and the closure from
  T0 + 168 h 4 min; the expected hours per namespace, the windows, and the items per use, enumerated from T0 alone;
  the E4 sample rule; the criteria version (the design file's sha256 and commit) and the criteria parameters; the
  service_check allow list; the configuration inventory and identity (soak_identity.py).
Usage (root): soak_declare.py --t0 EPOCH --resize approved|declined|undecided --design-sha256 H --design-commit C
              [--dry-run]
Exit 0 = declared (or, with --dry-run, every condition passed), 2 = a condition failed (nothing written), 1 = error.
"""
from __future__ import annotations

import argparse
import calendar
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import soak_identity as SI  # noqa: E402

H = Path("/home/ubuntu")
Q = H / "rv4_quality"
OUT = H / "rv4prod_records" / "soak"
HEALTH_DIR = Q / "health"
SAMPLES = OUT / "samples"
STOPEV = Path("/var/lib/rv4_stopev")
SEALS = Path("/var/lib/rv4_seal")
E0 = H / "rv4prod_records" / "install_main_rev7"
MINDEX_STATUS = Q / "mindex" / ".status" / "ledger.json"
GIB = 1 << 30
AUX_GUARD_B = 6_000_000_000
KNOWN_ATTENTION = [{"manifest": "second/seals/20261024.json", "reason": "an expected seal is absent"}]
PINS_179 = {"union_windows.py": "a2407f205de2392dce4787abc662790a552a245b4db0c111bc3556f43fa81d86",
            "rv4_research.py": "8165316387a2837b2f857e89bf53f8e5f38f086a6e1d02cf6f957c82b0b9388d",
            "rv4_summary.py": "be31dd8914d685fd0f0344e076585f732de403886c72d811ccd97df00bc7fc06",
            "segments_unit.py": "835aaaecc04b770ba2fe3c0aef179a954d59cfc91d19998533556df86474a339"}
USES = {"book_m": ["UP", "DN"], "trades_tape_main": ["UP", "DN"], "trades_tape_union": ["UP", "DN"],
        "binance_trades": [None]}
CRITERIA = {
    "feeds": {"dev": {"pm": "PM:<market of each registered window>", "spot": ["BIN", "BIN_TRADE", "CB"],
                      "ref": ["POLYBOLT"], "book": ["BOOK"], "meta": ["clob", "clob_markets", "gamma"],
                      "outcome": ["ledger"], "ctrl": "the session's sink span"},
              "second": {"pmb": "PMB:<market of each registered window>", "spot": ["BIN_TRADE"],
                         "ctrl": "the session's sink span"}},
    "websocket_feeds_available_state": "connected (coverage timeline)",
    "acquisition_max_gap_s": {"BOOK": 30, "clob": 120, "clob_markets": 120, "gamma": 120, "ledger": 960},
    "acquisition_gap_basis": "40 coverage hours 2026-10-30..11-01: max gaps BOOK 15.1 s, clob/clob_markets/gamma "
                             "<= 69.8 s, ledger 843.3 s",
    "restart_waiver": {"initial_epoch_within_s": 120, "bound_to": "a restart record whose old session passed G"},
    "f3": {"assessed_by_s_after_hour_end": 72000, "label_by_s_after_hour_end": 100800,
           "chain_by_s_after_window_end": 72000, "union_by_s_after_session_close": 86400,
           "peaks_below_caps": True, "missing_peak": "unknown, never a pass", "zero_pipeline_oom_kills": True},
    "resources": {"min_hours_to_aux_guard": 24, "min_mem_available_mib": 300, "min_main_headroom_mib": 40,
                  "aux_guard_b": AUX_GUARD_B, "sampling": "soak_sampler.py, every minute"},
    "service_check_allowed_warnings": ["m-index: 1 record(s) need attention (the known 10-24 absent second seal)"],
    "mindex_known_attention": KNOWN_ATTENTION,
}
E4_RULE = ("per use and soak day 4-7: the eligible item with the lowest sha256(f'{window_ts}:{leg}') among that day's "
           "eligible items in the final labels; exported from the box and from a Drive-only restored copy with the "
           "same universe (the window) and use; both conforming and nonempty, with equal selection identities, chain "
           "disclosure files and digests, item and event counts and event-file sha256; at least one passing sample "
           "per use over days 4-7")


def jload(p: Path, default=None):
    try:
        return json.loads(p.read_text())
    except (OSError, ValueError):
        return default


def run_cmd(args: list) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=300).stdout


def last_line(p: Path) -> Optional[dict]:
    try:
        lines = p.read_bytes().split(b"\n")[:-1]
        return json.loads(lines[-1]) if lines else None
    except (OSError, ValueError):
        return None


def newest(d: Path, pattern: str) -> Optional[Path]:
    fs = sorted(d.glob(pattern))
    return fs[-1] if fs else None


def daily_upload_b(seals: Path, days: list) -> Optional[int]:
    """The largest sum of gz_bytes over both namespaces' seals of the given days (None without any seal)."""
    best = None
    for d in days:
        tot, seen = 0, False
        for ns in ("dev", "second"):
            s = jload(seals / ns / f"{d}.json")
            if s:
                seen = True
                tot += sum(c.get("gz_bytes") or 0 for v in (s.get("sessions") or {}).values()
                           for c in v.get("chunks") or [])
        if seen:
            best = tot if best is None else max(best, tot)
    return best


def disk_margin(samples: list, now: float) -> dict:
    """S3: the peak hourly fall of free space over the last 24 h of samples; the free space projected to the next
    00:35 UTC; the hours that projection, minus the aux guard, lasts at the peak rate."""
    s = sorted((x["t"], x["free_b"]) for x in samples if now - 86400 <= x.get("t", 0) <= now)
    if len(s) < 120:
        return {"ok": False, "why": f"only {len(s)} samples in the last 24 h"}
    peak = 0.0
    j = 0
    for i in range(len(s)):
        while s[i][0] - s[j][0] > 3600:
            j += 1
        if s[i][0] - s[j][0] >= 1800:
            peak = max(peak, (s[j][1] - s[i][1]) * 3600 / (s[i][0] - s[j][0]))
    day0 = now - now % 86400
    low_at = day0 + 35 * 60 if now < day0 + 35 * 60 else day0 + 86400 + 35 * 60
    free = s[-1][1]
    projected = free - peak * (low_at - now) / 3600
    hours = float("inf") if peak <= 0 else (projected - AUX_GUARD_B) / peak
    return {"ok": hours >= 24, "peak_b_per_h": round(peak), "free_b": free, "low_at": low_at,
            "projected_low_free_b": round(projected), "hours_to_aux_guard_at_low": round(hours, 1)}


def conditions(args, now: float, run: Callable = run_cmd) -> dict:
    c = {}
    c["e0_done"] = {"ok": (E0 / "done").exists() and not (E0 / "rolled_back.ok").exists()}
    lf = newest(STOPEV, "lifecycle_*.jsonl")
    lt = (last_line(lf) or {}).get("t") if lf else None
    c["l_running"] = {"ok": bool(lt) and now - lt <= 3700 and Path("/etc/cron.d/rv4-stop-evidence").exists(),
                      "newest_t": lt}
    sf = newest(SAMPLES, "samples_*.jsonl")
    last = last_line(sf) if sf else None
    c["sampler_running"] = {"ok": bool(last) and now - last["t"] <= 180, "newest_t": (last or {}).get("t")}
    if args.resize == "approved":
        rz = sorted(OUT.glob("resize_*/summary.json"))
        c["resize"] = {"ok": bool(rz) and (jload(rz[-1], {}) or {}).get("status") == "done", "decision": "approved"}
    else:
        c["resize"] = {"ok": True, "decision": args.resize,
                       "note": "F3 is measured on the 2 GiB host with the 300/500 MiB caps"}
    t_day = now - now % 86400
    days = [time.strftime("%Y%m%d", time.gmtime(t_day - 86400 * k)) for k in range(2, 9)]
    up = daily_upload_b(SEALS, days)
    try:
        about = json.loads(run(["sudo", "-n", "-u", "ubuntu", "rclone", "about", "drive:", "--json"]))
        free = about.get("free")
    except Exception as e:  # noqa: BLE001
        free, about = None, {"error": type(e).__name__}
    need = None if up is None else 9 * up + 20 * GIB
    c["drive_capacity"] = {"ok": free is not None and need is not None and free >= need, "drive_free_b": free,
                           "daily_upload_b_max7": up, "days": days, "need_b": need}
    samples = []
    for f in sorted(SAMPLES.glob("samples_*.jsonl"))[-2:]:
        samples += [json.loads(x) for x in f.read_bytes().split(b"\n")[:-1]]
    c["disk_margin"] = disk_margin(samples, now)
    mem = (last or {}).get("mem_available_mib")
    c["memory"] = {"ok": isinstance(mem, int) and mem >= 300, "mem_available_mib": mem}
    act = {u: run(["systemctl", "show", f"{u}.service", "-p", "ActiveState", "--value"]).strip()
           for u in ("recorder_v4", "recorder_v4_aux")}
    c["recorders"] = {"ok": all(v == "active" for v in act.values()), "units": act}
    na = (jload(MINDEX_STATUS, {}) or {}).get("needs_attention")
    known = [{k: x.get(k) for k in ("manifest", "reason")} for x in (na or [])]
    c["mindex"] = {"ok": isinstance(na, list) and all(k in KNOWN_ATTENTION for k in known), "attention": na}
    got = {f: SI.sha_file(Q / f) for f in PINS_179}
    c["readiness_179"] = {"ok": got == PINS_179, "installed": got}
    return c


def declaration(args, now: float, cond: dict, items: dict) -> dict:
    t0 = args.t0
    wins = [t0 + 900 * k for k in range(672)]
    return {
        "tool": "soak_declare.py", "made_at": now, "t0": t0, "t0_utc": time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(t0)),
        "interval": [t0, t0 + 168 * 3600],
        "slots": {"S4": [t0 + 84 * 3600 + 240, t0 + 96 * 3600],
                  "closure_from": t0 + 168 * 3600 + 240,
                  "rule": "the first moment at minute 4-9 of a 15-minute window, outside 00:00-03:30 UTC, at which "
                          "E3's preconditions hold (restart_staggered.sh --slot-end)"},
        "expected": {"hours": {ns: [time.strftime("%Y%m%d%H", time.gmtime(t0 + 3600 * k)) for k in range(168)]
                               for ns in ("dev", "second")},
                     "windows": wins,
                     "items": {u: {"legs": legs, "count": len(wins) * len(legs)} for u, legs in USES.items()}},
        "e4_rule": E4_RULE,
        "criteria": {"version": {"design": "recorder_v4/production/DESIGN_SOAK.md", "sha256": args.design_sha256,
                                 "commit": args.design_commit}, **CRITERIA},
        "start_conditions": cond,
        "configuration": {"identity": SI.identity(items), "items": items},
        "tools": {n: SI.sha_file(Path(__file__).resolve().parent / n)
                  for n in ("soak_declare.py", "soak_identity.py", "soak_sampler.py", "stop_evidence.py",
                            "restart_staggered.sh")},
    }


def main(argv: Optional[list] = None, now: Callable = time.time) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--t0", type=int, required=True)
    ap.add_argument("--resize", choices=("approved", "declined", "undecided"), required=True)
    ap.add_argument("--design-sha256", required=True)
    ap.add_argument("--design-commit", required=True)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    t = now()
    if a.t0 % 3600 or a.t0 < t + 3600:
        print("STOP: T0 must be a full UTC hour at least 1 h from now")
        return 1
    cond = conditions(a, t)
    bad = [k for k, v in cond.items() if not v.get("ok")]
    print(json.dumps({"conditions": cond, "failed": bad}, indent=1, sort_keys=True, default=str))
    if bad:
        print(f"STOP: start conditions failed: {bad}; nothing declared")
        return 2
    if a.dry_run:
        return 0
    doc = declaration(a, t, cond, SI.inventory())
    data = (json.dumps(doc, indent=1, sort_keys=True, default=str) + "\n").encode()
    p = OUT / f"soak_declaration_{a.t0}.json"
    if p.exists():
        print(f"STOP: {p} exists")
        return 1
    OUT.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name("." + p.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, p)
    if HEALTH_DIR.is_dir():
        (HEALTH_DIR / p.name).write_bytes(data)
    print(f"declared: {p} (T0 {doc['t0_utc']}, identity {doc['configuration']['identity'][:12]})")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # noqa: BLE001
        print(f"soak_declare: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
