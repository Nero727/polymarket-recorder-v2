"""rv4_summary.py -- the E1 daily summary of the research labels (DESIGN_RESEARCH_READY.md E1; QMS #147 Q2 f).

For every UTC day D from SINCE_DAY on whose 24 hours all have a label (any version), and only once: one file
LABEL_DIR/summary_<D>.json (temporary file, fsync, hard link; never rewritten).  Per supported use of rv4_research.py,
read through its select() in current mode (the same predicate, freshness check and calendar enumeration as any
research read):
  - items by state (eligible, not_eligible, unknown, stale, invalid, not_captured): the denominators, including the
    windows the producer never covered;
  - windows: the 96 expected windows by the best state of their items (`windows_by_best_state`: a window with ANY
    eligible item -- one session, one leg -- counts as eligible; this is not complete-window coverage across
    sessions and legs), and the number with no item of a session;
  - trades_tape_main and trades_tape_union: the chain-check statements of the eligible items
    (checked_no_certain_misses_main / _union, or not_checked);
  - the observed state of every item (`observed_items`: window, session, leg, state, category c -- #179r1 F3b) and the
    hours whose items were `stale` at this read;
  - the label (file, version, sha256) of each hour read.
It is a ONE-TIME CURRENT-MODE OBSERVATION at made_at (#148 R2): current mode re-checks freshness, a historical read
(as_of=...) does not, so the freshness-dependent counts (stale) cannot be reconstructed from the label pins alone; the
observed item states are therefore stored here.  At most MAX_DAYS days per run, oldest first.
Usage: rv4_summary.py LABEL_DIR --seg SEG --cov COV --raw RAW --seals SEALS --chain CHAIN
Exit 0 = ok; 1 = error.
"""
from __future__ import annotations

import calendar
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rv4_research as R  # noqa: E402

SINCE_DAY = "20261016"
MAX_DAYS = 2
STATES = ("eligible", "not_eligible", "unknown", "stale", "invalid", "not_captured")
RANK = {s: i for i, s in enumerate(("eligible", "not_eligible", "stale", "not_captured", "unknown", "invalid"))}
SLIM = ("window_ts", "hour", "session", "leg", "state", "statement", "label_file", "label_version", "label_sha256",
        "category", "reason_classes")


def day_start(day: str) -> int:
    return calendar.timegm(time.strptime(day, "%Y%m%d"))


def complete(label_dir: Path, day: str) -> bool:
    t0 = day_start(day)
    return all(R.versions(label_dir, time.strftime("%Y%m%d%H", time.gmtime(t0 + h * 3600))) for h in range(24))


def summarize(label_dir: Path, roots: dict, day: str, now: float) -> dict:
    t0 = day_start(day)
    out = {"tool": "rv4_summary.py", "tool_sha256": R.sha256(Path(__file__)),
           "reader_sha256": R.sha256(Path(R.__file__)),
           "rule_version": R.RULE, "day": day, "made_at": now,
           "read_mode": "current (a one-time observation; stale counts are not reproducible from the label pins)",
           "window_count_semantics": "best item state per window (any eligible session-leg); not complete-window "
                                     "coverage", "uses": {},
           "classification_version": R.CLASSIFICATION_VERSION,          # F3b (#179r1); older summaries lack it
           "exposure_units": "items: session x window x leg (leg None for Binance); never unique elapsed time"}
    for use in R.USES:
        # QMS #155: hour by hour (windows_between is half-open, so the 24 reads partition the day into the same
        # items), keeping only the fields used below, so at most one hour's label document is held at a time
        # (labels reach 19 MB; a whole day's parsed documents exceeded the 200 MB scope)
        items = [{k: it.get(k) for k in SLIM}
                 for h in range(24) for it in R.select(label_dir, roots, t0 + 3600 * h, t0 + 3600 * (h + 1), use=use)]
        by_window: dict = {}
        for it in items:
            by_window.setdefault(it["window_ts"], []).append(it)
        best = Counter(min((x["state"] for x in its), key=lambda s: RANK.get(s, 99)) for its in by_window.values())
        u = {"items": len(items), "items_by_state": {s: sum(1 for x in items if x["state"] == s) for s in STATES},
             "windows": len(by_window), "windows_by_best_state": {s: best.get(s, 0) for s in STATES},
             "windows_without_session_items": sum(1 for its in by_window.values()
                                                  if all(x.get("session") is None for x in its))}
        if use in ("trades_tape_main", "trades_tape_union"):
            u["eligible_statements"] = dict(Counter(x.get("statement") for x in items if x["state"] == "eligible"))
        u["stale_hours"] = sorted({x["hour"] for x in items if x["state"] == "stale"})
        u["items_by_state_category"] = dict(Counter(f"{x['state']}/{x.get('category')}" for x in items))
        u["reason_classes"] = dict(Counter(c for x in items for c in (x.get("reason_classes") or [])))
        u["observed_items"] = [{"w": x["window_ts"], "s": x.get("session"), "l": x.get("leg"), "st": x["state"],
                                "c": x.get("category")} for x in items]
        out["uses"][use] = u
        labels = {}
        for it in items:
            if it.get("label_file") and it["hour"] not in labels:
                labels[it["hour"]] = {"file": it["label_file"], "version": it.get("label_version"),
                                      "sha256": it.get("label_sha256")}
        out.setdefault("labels", {}).update(labels)
    return out


def write_once(p: Path, doc: dict) -> None:
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    tmp.write_text(json.dumps(doc, indent=1, default=str))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()


def run(label_dir: Path, roots: dict, now: Optional[float] = None, max_days: int = MAX_DAYS) -> list:
    now = time.time() if now is None else now
    done, t = [], day_start(SINCE_DAY)
    while t + 86400 <= now and len(done) < max_days:
        day = time.strftime("%Y%m%d", time.gmtime(t))
        t += 86400
        p = label_dir / f"summary_{day}.json"
        if p.exists() or not complete(label_dir, day):
            continue
        write_once(p, summarize(label_dir, roots, day, now))
        done.append(day)
    return done


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("label_dir")
    for k in ("seg", "cov", "raw", "seals", "chain"):
        ap.add_argument(f"--{k}", required=True)
    ap.add_argument("--bw", help="the bin_windows evidence directory (default: SEG's parent / bin_windows)")
    a = ap.parse_args()
    try:
        roots = {k: getattr(a, k) for k in ("seg", "cov", "raw", "seals", "chain")}
        roots["bw"] = a.bw or str(Path(a.seg).parent / "bin_windows")    # the producer's layout (eligibility.py)
        for d in run(Path(a.label_dir), roots):
            print(f"summary {d}: written", flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"rv4_summary: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    sys.exit(0)
