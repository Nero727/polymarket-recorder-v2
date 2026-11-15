"""service_check.py -- service drift and local storage margin, hourly and after every boot (QMS #147 Q2 b and the
retention margin; DESIGN_QUALITY_OPS.md A8).  Report only: it never starts, stops or changes anything.

Why: recorder_v2 and its sidecar, plus idle docker/containerd/multipathd/ModemManager/udisks2/fwupd, ran unnoticed after
the 2026-10-17 power-offs because they were enabled at boot (~110-120 MiB RSS, ~1.8 GB/day of writes).

Every run appends one line to HEALTH/service_check.jsonl (rotated once at 5 MB) and prints a WARN line per finding:
  - drift against the baseline (HEALTH/service_baseline.json, written once by `--baseline` from a reviewed state):
      services running now that the baseline lacks (`new_running`; a unit active for less than TRANSIENT_S, e.g. a
      daily oneshot, is listed apart as `transient` and not warned), unit files enabled now that the baseline lacks
      (`new_enabled`, services, sockets and timers), and failed units;
  - the expected units (EXPECTED) that are not active;
  - the boot time, and whether this is the first run since that boot;
  - the local storage margin: free space on /, the write rate (the decline of free space over the last 2-6 h of this
    check's own records, outside the 00:00-02:59 UTC delete window), and the hours until the aux disk guard (6 GB) and
    the main disk guard (1.5 GB) would trip if the nightly delete stopped (e.g. uploads failing).  Below
    MARGIN_WARN_H hours to the main guard is a warning;
  - memory: MemAvailable and swap in use;
  - the research pipeline (2026-10-23), from its own status files under QUALITY: m-index records that need
    attention, its last run failed, the union runner's last run failed or had results that raised, a union result
    whose attempt record says error, and either runner's last run older than RUNNER_STALE_H (cron not running it).
Usage: service_check.py [--baseline]        Exit 0 = no warning; 2 = warnings; 1 = error.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

HEALTH = Path("/home/ubuntu/rv4_quality/health")
QUALITY = Path("/home/ubuntu/rv4_quality")
RUNNER_STALE_H = 4.0                    # the runners run twice an hour, silent 00:00-02:59 UTC
EXPECTED = ["recorder_v4.service", "recorder_v4_aux.service", "trades_sidecar.service", "rv4prod-watch.timer",
            "cron.service", "chrony.service", "ssh.service"]
TRANSIENT_S = 600
AUX_GUARD_B, MAIN_GUARD_B = 6_000_000_000, 1_500_000_000
MARGIN_WARN_H = 24
LOG_MAX_B = 5_000_000


def sh(run: Callable, *cmd) -> str:
    out = run(list(cmd), capture_output=True, text=True, timeout=30)
    if out.returncode not in (0, 1, 3):                               # list-units can exit 1 for none, show 3
        raise RuntimeError(f"{' '.join(cmd[:3])} exit {out.returncode}")
    return out.stdout


def names(text: str) -> list:
    return sorted({ln.split()[0] for ln in text.splitlines() if ln.strip() and not ln.startswith(" ")})


def state(run: Callable = subprocess.run) -> dict:
    running = names(sh(run, "systemctl", "list-units", "--type=service", "--state=running", "--no-legend",
                       "--plain", "--no-pager"))
    enabled = names(sh(run, "systemctl", "list-unit-files", "--type=service,socket,timer", "--state=enabled",
                       "--no-legend", "--no-pager"))
    failed = names(sh(run, "systemctl", "list-units", "--state=failed", "--no-legend", "--plain", "--no-pager"))
    active = {u: sh(run, "systemctl", "is-active", u).strip() for u in EXPECTED}
    since = {}
    for u in running:
        v = sh(run, "systemctl", "show", u, "--timestamp=unix", "-p", "ActiveEnterTimestamp", "--value").strip()
        since[u] = float(v[1:]) if v.startswith("@") else None
    return {"running": running, "enabled": enabled, "failed": failed, "active": active, "active_since": since}


def boot_time(stat: Path = Path("/proc/stat")) -> Optional[float]:
    try:
        return float(next(ln.split()[1] for ln in stat.read_text().splitlines() if ln.startswith("btime ")))
    except (OSError, StopIteration, ValueError, IndexError):
        return None


def meminfo(p: Path = Path("/proc/meminfo")) -> dict:
    d = {}
    try:
        for ln in p.read_text().splitlines():
            k, _, v = ln.partition(":")
            if k in ("MemAvailable", "SwapTotal", "SwapFree"):
                d[k] = int(v.split()[0]) // 1024
    except (OSError, ValueError, IndexError):
        pass
    return {"mem_available_mib": d.get("MemAvailable"),
            "swap_used_mib": (d["SwapTotal"] - d["SwapFree"]) if "SwapTotal" in d and "SwapFree" in d else None}


def margin(history: list, t: float, free_b: int) -> dict:
    """Hours until the guards would trip at the current write rate, from this check's own earlier records."""
    def outside(x):                                                   # not in the 00:00-02:59 UTC delete window
        return time.gmtime(x).tm_hour >= 3
    pts = [(r["t"], r["free_b"]) for r in history if isinstance(r.get("free_b"), int)
           and 2 * 3600 <= t - r["t"] <= 6 * 3600 and outside(r["t"]) and outside(t)]
    out = {"free_b": free_b, "rate_b_per_h": None, "hours_to_aux_guard": None, "hours_to_main_guard": None}
    if pts:
        t0, f0 = min(pts)
        rate = (f0 - free_b) / ((t - t0) / 3600)
        if all(time.gmtime(x).tm_hour >= 3 for x in (t0, t)) and time.gmtime(t0).tm_yday == time.gmtime(t).tm_yday \
                and rate > 0:
            out["rate_b_per_h"] = int(rate)
            out["hours_to_aux_guard"] = round(max(0, free_b - AUX_GUARD_B) / rate, 1)
            out["hours_to_main_guard"] = round(max(0, free_b - MAIN_GUARD_B) / rate, 1)
    return out


def load(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def utc_s(x) -> Optional[float]:
    try:
        return float(time.mktime(time.strptime(x, "%Y-%m-%dT%H:%M:%SZ")) - time.timezone)
    except (TypeError, ValueError, OverflowError):
        return None


def pipeline(t: float, q: Path = QUALITY) -> tuple:
    """(fields, warnings) of the research pipeline's status files (report only)."""
    led, mr, ur = load(q / "mindex/.status/ledger.json"), load(q / "mindex/.status/last_run.json"), \
        load(q / "union/.status/last_run.json")
    raised = sorted(f.stem for f in (q / "union/.attempts").glob("*.json") if (load(f) or {}).get("outcome") == "error")
    rec = {"mindex_attention": None if not isinstance(led, dict) else len(led.get("needs_attention") or []),
           "mindex_last_run": (mr or {}).get("outcome") if isinstance(mr, dict) else None,
           "union_last_run": (ur or {}).get("outcome") if isinstance(ur, dict) else None,
           "union_results_raised": raised[:20], "union_results_raised_n": len(raised)}
    warns = []
    if rec["mindex_attention"]:
        warns.append(f"m-index: {rec['mindex_attention']} record(s) need attention")
    for name, r in (("m-index", mr), ("union", ur)):
        if not isinstance(r, dict):
            warns.append(f"{name}: no last-run status")
            continue
        if name == "union" and r.get("outcome") == "retired":     # #190 (QMS #189 Q2): install_r190.sh retired the
            continue                                               # producer and wrote this final status
        if r.get("outcome") in ("failed", "errors"):
            warns.append(f"{name}: last run {r.get('outcome')}: {str(r.get('detail'))[:120]}")
        at = utc_s(r.get("at_utc"))
        if at is not None and (t - at) / 3600 > RUNNER_STALE_H:
            warns.append(f"{name}: last run {round((t - at) / 3600, 1)} h ago")
    if raised:
        warns.append(f"union: {len(raised)} result(s) raised (attempt records)")
    return rec, warns


def check(run: Callable = subprocess.run, now: Callable = time.time, health: Path = HEALTH,
          free: Callable = lambda: os.statvfs("/").f_bavail * os.statvfs("/").f_frsize,
          btime: Callable = boot_time, mem: Callable = meminfo, quality: Path = QUALITY) -> tuple:
    t = now()
    base = json.loads((health / "service_baseline.json").read_text())
    s = state(run)
    log = health / "service_check.jsonl"
    history = []
    try:
        history = [json.loads(x) for x in log.read_text().splitlines()[-12:] if x.strip()]
    except (OSError, ValueError):
        pass
    bt = btime()
    new_running = [u for u in s["running"] if u not in base["running"]]
    transient = [u for u in new_running if s["active_since"].get(u) and t - s["active_since"][u] < TRANSIENT_S]
    rec = {"t": t, "boot_t": bt, "first_since_boot": not any(r.get("boot_t") == bt for r in history),
           "new_running": [u for u in new_running if u not in transient], "transient": transient,
           "new_enabled": [u for u in s["enabled"] if u not in base["enabled"]],
           "no_longer_enabled": [u for u in base["enabled"] if u not in s["enabled"]],
           "failed": s["failed"], "expected_not_active": [u for u, v in s["active"].items() if v != "active"],
           **margin(history, t, free()), **mem(), "baseline_t": base.get("t")}
    warns = [f"{k}: {', '.join(rec[k])}" for k in ("new_running", "new_enabled", "failed", "expected_not_active")
             if rec[k]]
    if rec["hours_to_main_guard"] is not None and rec["hours_to_main_guard"] < MARGIN_WARN_H:
        warns.append(f"local margin {rec['hours_to_main_guard']} h to the main disk guard if the nightly delete "
                     f"stopped (< {MARGIN_WARN_H} h)")
    prec, pwarns = pipeline(t, quality)
    rec.update(prec)
    warns += pwarns
    rec["warnings"] = warns
    health.mkdir(parents=True, exist_ok=True)
    if log.exists() and log.stat().st_size > LOG_MAX_B:
        os.replace(log, health / "service_check.1.jsonl")
    with open(log, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
    return rec, warns


def baseline(run: Callable = subprocess.run, now: Callable = time.time, health: Path = HEALTH) -> dict:
    s = state(run)
    b = {"t": now(), "running": s["running"], "enabled": s["enabled"]}
    p = health / "service_baseline.json"
    if p.exists():
        raise SystemExit(f"{p} exists; a new baseline is a reviewed change (move the old one aside first)")
    health.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(b, indent=1))
    return b


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["--baseline"]:
            b = baseline()
            print(f"baseline: {len(b['running'])} running services, {len(b['enabled'])} enabled unit files")
            sys.exit(0)
        rec, warns = check()
        stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(rec["t"]))
        for w in warns:
            print(f"{stamp} WARN {w}")
        print(f"{stamp} services ok={not warns} margin_h(main)={rec['hours_to_main_guard']} "
              f"mem_available={rec['mem_available_mib']} MiB", flush=True)
        sys.exit(2 if warns else 0)
    except Exception as e:  # noqa: BLE001
        print(f"service_check: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
