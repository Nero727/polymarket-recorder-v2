"""worker_report.py -- the validation worker's daily report (QMS #147 Q2 g: sustained validation evidence).

For the UTC day D (default: yesterday; run at 23:30, when every hour of D is past the worker's 20 h look-back), one
file OUT_DIR/worker_report_<D>.json (written once).  Read-only inputs:
  - the expected session-hours: every (session, hour of D) with chunks in the dev day seal of D (SEALS/<D>.json);
  - the outcome of each: its segments result (OUT_DIR/session_<S>/segments_<S>_<H>.json): status (validated,
    partly_unvalidated, unvalidated with the reason), its G10 status, and the latency from the end of the hour to the
    result (made_at); `missing` when there is no result;
  - the worker's decisions of D (OUT_DIR/decisions.jsonl and decisions.1.jsonl): counts by stage and outcome, the
    deferral reasons, and the sweep's `unvalidated` records (hours that left the look-back unvalidated).
The report states the denominators: expected, validated, partly_unvalidated, unvalidated, missing.  Two cohorts
(#148): `hours` are the capture day's session-hours; `decisions` are the decisions taken on day D (execution day),
which also concern other days' hours.  `--catchup SINCE` writes every missing report from SINCE to yesterday (at most
CATCHUP_MAX per call, oldest first) so the daily series has no hole; a day without its seal is skipped and listed.
Usage: worker_report.py OUT_DIR --seals SEAL_DEV_DIR [--day YYYYMMDD | --catchup YYYYMMDD]
Exit 0 = ok; 1 = error.
"""
from __future__ import annotations

import calendar
import json
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Optional

HOUR_RE = re.compile(r"^\d{10}$")
CATCHUP_MAX = 7


def pct(xs: list, q: float) -> Optional[float]:
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * (len(xs) - 1) + 0.5))], 1)


def expected(seal_dir: Path, day: str) -> list:
    """(session, hour) pairs with chunks in the day seal, sorted."""
    seal = json.loads((seal_dir / f"{day}.json").read_text())
    out = set()
    for sid, s in (seal.get("sessions") or {}).items():
        for c in s.get("chunks") or []:
            h = c.get("hour") if isinstance(c, dict) else None
            if isinstance(h, str) and HOUR_RE.match(h) and h.startswith(day):
                out.add((sid, h))
    return sorted(out)


def decisions(out_dir: Path, day: str) -> list:
    rows = []
    for name in ("decisions.1.jsonl", "decisions.jsonl"):
        try:
            for ln in open(out_dir / name, encoding="utf-8", errors="replace"):
                try:
                    d = json.loads(ln)
                except ValueError:
                    continue
                if str(d.get("utc", "")).replace("-", "").startswith(day):
                    rows.append(d)
        except OSError:
            continue
    return rows


def report(out_dir: Path, seal_dir: Path, day: str, now: float) -> dict:
    exp = expected(seal_dir, day)
    hours = []
    for sid, h in exp:
        p = out_dir / f"session_{sid}" / f"segments_{sid}_{h}.json"
        try:
            r = json.loads(p.read_text())
        except (OSError, ValueError):
            hours.append({"session": sid, "hour": h, "status": "missing"})
            continue
        end = calendar.timegm(time.strptime(h, "%Y%m%d%H")) + 3600
        reasons = sorted({w.get("reason") for w in r.get("windows") or [] if w.get("reason")})
        hours.append({"session": sid, "hour": h, "status": r.get("status"), "reasons": reasons,
                      "g10": (r.get("g10") or {}).get("status"),
                      "latency_h": round((float(r["made_at"]) - end) / 3600, 2) if r.get("made_at") else None})
    dec = decisions(out_dir, day)
    lat = [x["latency_h"] for x in hours if x.get("latency_h") is not None and x["status"] != "missing"]
    return {"tool": "worker_report.py", "day": day, "made_at": now,
            "cohorts": {"hours": "session-hours captured on the day", "decisions": "decisions taken on the day"},
            "expected": len(exp),
            "by_status": dict(Counter(x["status"] for x in hours)),
            "g10_by_status": dict(Counter(x.get("g10") for x in hours if x["status"] != "missing")),
            "latency_h": {"p50": pct(lat, 0.5), "p90": pct(lat, 0.9), "max": max(lat) if lat else None},
            "decisions": {"count": len(dec),
                          "by_stage_outcome": dict(Counter(f"{d.get('stage')}:{d.get('outcome')}" for d in dec)),
                          "deferral_reasons": dict(Counter((d.get("reason") or d.get("stage") or "?")[:80]
                                                           for d in dec if d.get("outcome") == "deferred")),
                          "swept_unvalidated": sorted({f"{d.get('session')}/{d.get('hour')}" for d in dec
                                                       if d.get("stage") == "sweep"
                                                       and d.get("outcome") == "unvalidated"})},
            "hours": hours}


def run(out_dir: Path, seal_dir: Path, day: Optional[str] = None, now: Optional[float] = None) -> Optional[Path]:
    now = time.time() if now is None else now
    day = day or time.strftime("%Y%m%d", time.gmtime(now - 86400))
    p = out_dir / f"worker_report_{day}.json"
    if p.exists():
        return None
    doc = report(out_dir, seal_dir, day, now)
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    tmp.write_text(json.dumps(doc, indent=1))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()
    return p


def catchup(out_dir: Path, seal_dir: Path, since: str, now: Optional[float] = None) -> tuple:
    """(written days, days skipped for a missing seal): every missing report from since to yesterday."""
    now = time.time() if now is None else now
    t, last = calendar.timegm(time.strptime(since, "%Y%m%d")), now - 86400
    written, skipped = [], []
    while t <= last and len(written) < CATCHUP_MAX:
        day = time.strftime("%Y%m%d", time.gmtime(t))
        t += 86400
        if (out_dir / f"worker_report_{day}.json").exists():
            continue
        if not (seal_dir / f"{day}.json").exists():
            skipped.append(day)
            continue
        run(out_dir, seal_dir, day, now)
        written.append(day)
    return written, skipped


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir")
    ap.add_argument("--seals", required=True)
    ap.add_argument("--day")
    ap.add_argument("--catchup")
    a = ap.parse_args()
    try:
        if a.catchup:
            w, sk = catchup(Path(a.out_dir), Path(a.seals), a.catchup)
            print(f"worker reports written: {w or 'none'}; no seal: {sk or 'none'}", flush=True)
        else:
            p = run(Path(a.out_dir), Path(a.seals), a.day)
            print(f"worker report: {p.name if p else 'exists'}", flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"worker_report: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    sys.exit(0)
