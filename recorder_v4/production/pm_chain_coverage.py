"""pm_chain_coverage.py -- the chain check's coverage labels for one UTC day (DESIGN_RESTORE.md revision 1, section 3;
QMS #127r1).

Reads only the chain check's own outputs (pm_chain_<wts>.json and state.json in its output directory) and writes
pm_chain_coverage_<YYYYMMDD>.json there, once (temporary file, fsync, hard link), and only when none of the day's
sampled windows is still pending: every 15-minute window of the day, checked or not; per checked window its outcome per
source (main, backup, union), core groups, certain misses and undecided buckets; per unchecked window its reason
(not sampled, before the chain check started, or no result).  Totals per source count the windows by outcome and sum
core groups and certain misses over the decided windows (MISSING or NO_CERTAIN_MISS) only.  Certain-miss counts are
lower bounds within the checked windows only; no rate is stated for unsampled windows, the day or the market.

QMS #141 (found 2026-10-18): a day is final only when every hour of it has been enqueued by the chain check
(state.next_hour >= the next midnight) AND none of its sampled windows is pending.  Before, the label of "yesterday"
was written at 00:40, when the day's last hour was not enqueued yet, so its sampled window was labelled "no result"
for good.  A label written that early is superseded ONCE: when the day is final and a window it calls "no result" now
has a result, pm_chain_coverage_<YYYYMMDD>_v2.json is written, naming the sha256 of the label it supersedes.  The first
label is never changed; a reader takes the v2 file when it exists.

Catch-up (no day without a label): `pm_chain_coverage.py OUT_DIR --catchup SINCE` visits every day from SINCE to
yesterday, oldest first (write() for each: written, superseded, pending or exists), at most CATCHUP_MAX writes per call.
Usage: pm_chain_coverage.py OUT_DIR (YYYYMMDD | --yesterday | --catchup SINCE)
Exit 0 = written, superseded, already present or caught up; 3 = not final yet (single day); 1 = error.
"""
from __future__ import annotations

import calendar
import hashlib
import json
import re
import sys
import time
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pm_chain_check as C  # noqa: E402

SOURCES = ("main", "backup", "union")
CATCHUP_MAX = 7
FIELDS = ("outcome", "reasons", "core_groups", "missing_certain_groups", "missing_certain_buckets",
          "notified_undecided_buckets", "boundary_groups", "ws_only")
NOTE = ("Certain-miss counts are lower bounds within the checked windows only; no rate is stated for unsampled "
        "windows, the day or the market.  NO_CERTAIN_MISS is not a completeness certificate (QMS #122r2).  Where a "
        "source's capture is partial (it started, ended or paused inside the receive interval), its certain misses "
        "include settlements outside its capture span: they describe the capture, not the connection's quality.")


def coverage(out_dir: str, day: str) -> Optional[dict]:
    """The day's labels, or None while a sampled window of the day is still pending."""
    out = Path(out_dir)
    try:
        state = json.loads((out / "state.json").read_text())
    except (OSError, ValueError):
        state = {}
    pending = {int(w) for w in state.get("pending", {})}
    if int(state.get("next_hour", 0)) < calendar.timegm(time.strptime(day, "%Y%m%d")) + 86400:
        return None                                                   # an hour of the day is not enqueued yet (#141)
    results = {}
    for p in out.glob("pm_chain_*.json"):
        m = re.fullmatch(r"pm_chain_(\d+)\.json", p.name)
        if m:
            results[int(m.group(1))] = p
    known = sorted(set(results) | pending)
    d0 = calendar.timegm(time.strptime(day, "%Y%m%d"))
    wins, totals = [], {s: {"windows": {}, "core_groups_decided": 0, "missing_certain_groups": 0} for s in SOURCES}
    for k in range(96):
        wts = d0 + k * C.WINDOW_S
        sampled = wts in C.windows_of_hour(wts - wts % 3600, False)
        rec = {"window_ts": wts, "utc": time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(wts)), "sampled": sampled}
        if wts in results:
            r = json.loads(results[wts].read_text())
            rec["checked"] = True
            rec["sources"] = {s: {f: o.get(f) for f in FIELDS if f in o} for s, o in r.get("outcome", {}).items()}
            rec["capture"] = ({s: {k: c.get(k) for k in ("partial", "first_recv", "last_recv", "gaps")}
                               for s, c in r["capture"].items()} if isinstance(r.get("capture"), dict)
                              else "not recorded (checked before the capture-span field, QMS #129)")
            for s, o in rec["sources"].items():
                t = totals.setdefault(s, {"windows": {}, "core_groups_decided": 0, "missing_certain_groups": 0})
                t["windows"][o.get("outcome")] = t["windows"].get(o.get("outcome"), 0) + 1
                if o.get("outcome") in ("MISSING", "NO_CERTAIN_MISS"):
                    t["core_groups_decided"] += o.get("core_groups") or 0
                    t["missing_certain_groups"] += o.get("missing_certain_groups") or 0
        elif wts in pending:
            return None
        else:
            rec["checked"] = False
            rec["reason"] = ("not sampled (one window per hour)" if not sampled else
                             "before the chain check started" if not known or wts < known[0] else "no result")
        wins.append(rec)
    return {"tool": "pm_chain_coverage.py", "day": day, "made_at": time.time(), "note": NOTE,
            "windows_checked": sum(w["checked"] for w in wins), "windows": wins, "totals": totals}


def write(out_dir: str, day: str) -> str:
    p = Path(out_dir) / f"pm_chain_coverage_{day}.json"
    if p.exists():
        v2 = p.with_name(f"pm_chain_coverage_{day}_v2.json")
        if v2.exists():
            return "exists"
        old = json.loads(p.read_text())
        late = [w["window_ts"] for w in old.get("windows", []) if w.get("sampled") and not w.get("checked")
                and w.get("reason") == "no result" and (Path(out_dir) / f"pm_chain_{w['window_ts']}.json").exists()]
        if not late:
            return "exists"
        res = coverage(out_dir, day)
        if res is None:
            return "pending"
        res["supersedes"] = {"file": p.name, "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                             "reason": "written before every hour of the day was enqueued (QMS #141); "
                                       f"windows it called 'no result' that have a result now: {late}"}
        C.durable_write(v2, json.dumps(res, indent=1).encode(), overwrite=False)
        return "superseded"
    res = coverage(out_dir, day)
    if res is None:
        return "pending"
    C.durable_write(p, json.dumps(res, indent=1).encode(), overwrite=False)
    return "written"


def catchup(out_dir: str, since: str, now: Optional[float] = None) -> list:
    now = time.time() if now is None else now
    d = calendar.timegm(time.strptime(since, "%Y%m%d"))
    last = int(now // 86400) * 86400 - 86400
    out, n = [], 0
    while d <= last:
        day = time.strftime("%Y%m%d", time.gmtime(d))
        d += 86400
        if n >= CATCHUP_MAX:
            out.append((day, "deferred to the next run"))
            continue
        st = write(out_dir, day)
        n += st in ("written", "superseded")
        if st != "exists":
            out.append((day, st))
    return out


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[2] == "--catchup":
        try:
            for day, st in catchup(sys.argv[1], sys.argv[3]):
                print(f"pm_chain_coverage {day}: {st}")
        except Exception as e:  # noqa: BLE001
            print(f"pm_chain_coverage catch-up: ERROR {type(e).__name__}: {e}")
            sys.exit(1)
        sys.exit(0)
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(1)
    d = sys.argv[2] if sys.argv[2] != "--yesterday" else time.strftime("%Y%m%d", time.gmtime(time.time() - 86400))
    try:
        st = write(sys.argv[1], d)
    except Exception as e:  # noqa: BLE001
        print(f"pm_chain_coverage {d}: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    print(f"pm_chain_coverage {d}: {st}")
    sys.exit(3 if st == "pending" else 0)
