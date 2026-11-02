"""soak_check.py -- the daily criteria of a declared soak (DESIGN_SOAK.md E2; #180r1).

For one UTC day D of the declared interval it writes OUT/day_<D>.json: per criterion `pass`, `fail` or `pending`,
its S5 class (recorder_or_data | quality_tool), its detail and evidence.  A criterion that failed in an earlier run
stays failed (the earlier detail is kept); `pending` becomes pass or fail when its evidence or deadline arrives.  It
reads evidence only, never acts.  Criteria (the declaration's parameters):
  capture   per namespace and hour of D: a coverage file (pending until the hour end + 8 h), every session that
            session_boot observed in the hour or that stopped in it present with status ok, no absent window, every
            registered window; per required feed the uncovered spans: websocket feeds (BIN, BIN_TRADE, CB, POLYBOLT;
            PM:/PMB:<slug> over each registered window) outside `connected` timeline spans of every session;
            acquisition feeds (BOOK, clob, clob_markets, gamma, ledger) where consecutive attempts, across the
            neighbouring hours too, are further apart than their declared maximum gap.  The ONLY waiver is a planned
            restart's own interruption: the span starts between its stop command and its old lifecycle's end and ends
            within 120 s (an acquisition feed: its maximum gap) of the new lifecycle's start, and its old session
            passed G.  Every touched window is listed as affected exposure.
  stops     every stop of D gated and passing G and planned (an operation record, or aux_mem_watch's planned
            restart); no lifecycle failure record; both units active in every minute sample outside planned restarts.
  seals     both namespaces' seal of D complete (pending until D + 1 day 01:00 UTC).
  index     every pm/pmb chunk of D's seals indexed (ledger `written`, entry `ok`) within 24 h of the seal; no
            m-index attention item beyond the declared ones in the day's status snapshots.
  uploads   the sync run of D + 1 00:35 DONE with both md5 checks 0 missing / 0 different / exit 0; the stage-3 run
            supervised on D + 1 `pass`.
  pipeline  F3(a), dev session-hours of D: the segments result written (decisions.jsonl) by the hour end + 20 h, every
            window validated, g10 "evidence used", no G10 off; the hour's first label by the hour end + 28 h; the
            sampled window's chain result by its end + 20 h, not expired; union results of closed sessions by the
            close + 24 h; zero OOM kills of pipeline scopes (the sampler's daily journal); every peak_mib of D below its
            cap_mib (None is unknown: a failure); no union republication with an unchanged dependency digest (F1).
  resources the minute samples of D: hours to the aux guard at the trailing-24-h peak fall rate >= 24; MemAvailable
            >= 300 MiB; the main's non-reclaimable headroom >= 40 MiB while it is active; no sampling gap > 10 min.
  identity  every identity snapshot of D equal to the declaration's, or each deviation has a disposition.
  health    service_check warnings of D only from the declaration's allow list.
Usage (root): soak_check.py --declaration FILE (--day YYYYMMDD | --all) | --latest (the newest declaration, all days)
Exit 0 = written, 1 = error.
"""
from __future__ import annotations

import argparse
import calendar
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

MIB = 1 << 20
DAY = 86400
MSG_STARTED = "39f53479d3a045ac8e11786248231fbf"
PIPELINE_UNITS = re.compile(r"^(rv4-seg-|rv4-g10-|run-r[0-9a-f]+\.scope)")
RECORDER_OR_DATA = ("capture", "stops")


class Paths:
    def __init__(self, root: str = "/"):
        r = Path(root)
        h = r / "home/ubuntu"
        self.q = h / "rv4_quality"
        self.cov, self.seg, self.labels = self.q / "coverage", self.q / "segments", self.q / "labels"
        self.chain, self.union, self.mindex = self.q / "pm_chain", self.q / "union", self.q / "mindex"
        self.health = self.q / "health"
        self.stage3 = self.q / "pmb_stage3" / "results"
        self.raw = r / "srv/rv4prod/raw"
        self.seals = r / "var/lib/rv4_seal"
        self.sb = r / "var/lib/rv4_sessionboot"
        self.stopev = r / "var/lib/rv4_stopev"
        self.stops = h / "rv4prod_records/stops"
        self.soak = h / "rv4prod_records/soak"
        self.samples = self.soak / "samples"
        self.identity = self.soak / "identity"
        self.sync_log = h / ".config/gdrive/sync_rv4raw.log"


def jload(p: Path, default=None):
    try:
        if p.name.endswith(".gz"):
            with gzip.open(p, "rt") as fh:
                return json.load(fh)
        return json.loads(p.read_text())
    except (OSError, ValueError, EOFError):
        return default


def jsonl(p: Path) -> list:
    try:
        return [json.loads(x) for x in p.read_bytes().split(b"\n")[:-1] if x.strip()]
    except (OSError, ValueError):
        return []


def hour_t(h: str) -> int:
    return calendar.timegm(time.strptime(h, "%Y%m%d%H"))


def day_t(d: str) -> int:
    return calendar.timegm(time.strptime(d, "%Y%m%d"))


def utc(s) -> Optional[float]:
    try:
        return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ"))
    except (TypeError, ValueError):
        return None


def hours_of(decl: dict, D: str) -> list:
    return [h for h in decl["expected"]["hours"]["dev"] if h.startswith(D)]


def result(status: str, cls: str, detail, evidence=None) -> dict:
    return {"status": status, "class": cls, "detail": detail, "evidence": evidence or []}


def worst(*ss) -> str:
    return "fail" if "fail" in ss else "pending" if "pending" in ss else "pass"


def merge(spans: list) -> list:
    out = []
    for a, b in sorted(spans):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return out


def complement(lo: float, hi: float, covered: list) -> list:
    out, t = [], lo
    for a, b in merge([[max(lo, a), min(hi, b)] for a, b in covered if b > lo and a < hi]):
        if a > t:
            out.append([t, a])
        t = max(t, b)
    if t < hi:
        out.append([t, hi])
    return out


# ---------------------------------------------------------------- restarts (the only waiver)
def restarts(p: Paths, ns: str, run: Callable) -> list:
    """Every gated stop of the namespace: its old session, G, the stop command, the old lifecycle's end, the new
    lifecycle's start (the operation's start reference, else the unit's next journal `Started` record), and whether
    it was planned (an operation record, or aux_mem_watch's planned restart of that session)."""
    planned_aux = {r.get("old_session") for r in jsonl(p.health / "aux_interruptions.jsonl")
                   if r.get("kind") == "planned"}
    ops = {}
    for f in sorted((p.stopev / "operations").glob("*.json")):
        op = jload(f, {}) or {}
        if op.get("namespace") == ns and op.get("old_session"):
            ops[op["old_session"]] = op
    out = []
    unit = "recorder_v4" if ns == "dev" else "recorder_v4_aux"
    for g in sorted((p.stops / ns).glob("session_*/gate.json")):
        gate = jload(g, {}) or {}
        sid = g.parent.name[len("session_"):]
        op = ops.get(sid)
        start = (op or {}).get("start_reference")
        if start is None and gate.get("stopped_t"):
            start = journal_started(unit, gate["stopped_t"], run)
        out.append({"session": sid, "pass": gate.get("pass"), "stop_command_t": gate.get("stop_command_t"),
                    "stopped_t": gate.get("stopped_t"), "new_start_t": start,
                    "planned": op is not None or f"session_{sid}" in planned_aux or sid in planned_aux,
                    "gate": str(g)})
    return out


def journal_started(unit: str, after: float, run: Callable) -> Optional[float]:
    try:
        out = run(["journalctl", "-o", "json", "--no-pager", "-u", f"{unit}.service", "--since", f"@{int(after)}",
                   "--until", f"@{int(after) + 600}", f"MESSAGE_ID={MSG_STARTED}"])
    except Exception:  # noqa: BLE001
        return None
    for line in out.splitlines():
        try:
            return int(json.loads(line)["__REALTIME_TIMESTAMP"]) / 1e6
        except (ValueError, KeyError):
            continue
    return None


def waiver(span: list, rs: list, back_within: float) -> Optional[str]:
    a, b = span
    for r in rs:
        if not (r["pass"] and r["planned"] and r["stop_command_t"] and r["stopped_t"] and r["new_start_t"]):
            continue
        if r["stop_command_t"] - 5 <= a <= r["stopped_t"] + 5 and b <= r["new_start_t"] + back_within:
            return r["session"]
    return None


# ---------------------------------------------------------------- capture (E2 as amended at #182d)
WS_FEEDS = {"dev": ("BIN", "BIN_TRADE", "CB", "POLYBOLT"), "second": ("BIN_TRADE",)}
MARKET_PREFIX = {"dev": "PM:", "second": "PMB:"}
ACQ_FEEDS = {"dev": ("BOOK", "clob", "clob_markets", "gamma", "ledger"), "second": ()}


def hname(t: float) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(t))


def timeline(covs: list, feed: str) -> list:
    """[a, b, state] from every session's timeline of the feed in the given coverage files."""
    out = []
    for cov in covs:
        for s in ((cov or {}).get("sessions") or {}).values():
            tl = ((s.get("feeds") or {}).get(feed) or {}).get("timeline")
            if isinstance(tl, list):
                out += [[a, b, st] for a, b, st in tl]
    return out


def attempts(cov: Optional[dict], feed: str) -> list:
    out = []
    for s in ((cov or {}).get("sessions") or {}).values():
        for e in (((s.get("feeds") or {}).get(feed) or {}).get("epochs") or {}).values():
            out += [r["t"] for r in e.get("records") or [] if r.get("kind") in ("http", "poll", "status")]
    return sorted(out)


def hole_states(spans: list, a: float, b: float) -> set:
    """The non-connected states evidenced over [a, b]; `no_evidence` when any part of it has no timeline span."""
    parts = [[max(x, a), min(y, b), s] for x, y, s in spans if x < b and y > a and s != "connected"]
    st = {s for _, _, s in parts}
    cov = merge([[x, y] for x, y, _ in parts])
    if not cov or cov[0][0] > a or cov[-1][1] < b or len(cov) > 1:
        st.add("no_evidence")
    return st


def observed_sessions(p: Paths, ns: str, lo: float, hi: float) -> set:
    out = set()
    for f in sorted(p.sb.glob("session_boot_*.jsonl")):
        for rec in jsonl(f):
            if lo <= rec.get("t", 0) < hi:
                for u in (rec.get("units") or {}).values():
                    if u.get("status") == "observed":
                        out |= {s.split("/", 1)[1] for s in u.get("sessions") or [] if s.startswith(f"{ns}/")}
    return out


def check_capture(p: Paths, decl: dict, D: str, now: float, run: Callable) -> dict:
    """E2 capture (#180r1-R4, 180r1-R1, as amended at #182d).  Maximal uncovered spans are classified before any
    split: planned_restart (the approved waiver), reconnect (wholly `disconnected`, <= tolerance, resumed), terminal
    unknown exposure (a market feed's span ending at its registered window's end, <= tolerance, the window's
    session-hours ok); anything else is a fault."""
    crit = decl["criteria"]
    gaps, back = crit["acquisition_max_gap_s"], crit["restart_waiver"]["initial_epoch_within_s"]
    tol = crit.get("exposure_tolerance_s", 30)
    hours = hours_of(decl, D)
    detail, statuses, affected = {}, [], set()
    exposure = {}

    def note(ns, feed, kind, h):
        e = exposure.setdefault(f"{ns}/{feed.split(':')[0] if ':' in feed else feed}", {}).setdefault(
            kind, {"count": 0, "total_s": 0.0, "max_s": 0.0})
        d = h[1] - h[0]
        e["count"] += 1
        e["total_s"] = round(e["total_s"] + d, 3)
        e["max_s"] = round(max(e["max_s"], d), 3)

    def touch(h):                                           # every window the span overlaps
        w = h[0] - h[0] % 900
        while w < h[1]:
            affected.add(int(w))
            w += 900

    for ns in ("dev", "second"):
        if not hours:
            continue
        rs = restarts(p, ns, run)
        lo_d, hi_d = hour_t(hours[0]), hour_t(hours[-1]) + 3600
        ev_lo, ev_hi = lo_d - 3600, hi_d + 3600
        covs = {hname(t): jload(p.cov / f"coverage_{ns}_{hname(t)}.json") for t in range(int(ev_lo), int(ev_hi), 3600)}
        last_file = max((hour_t(h) + 3600 for h, c in covs.items() if c is not None), default=ev_lo)
        missing = [hour_t(h) for h, c in covs.items() if c is None and h in hours]

        def unseen(h):                                      # overlaps a declared hour without a coverage file
            return any(m < h[1] and m + 3600 > h[0] for m in missing)
        per_hour = {H: {"bad": [], "exposure": [], "pending": False} for H in hours}
        windows_ok = {}
        # structure, per declared hour of D
        for H in hours:
            lo, hi = hour_t(H), hour_t(H) + 3600
            cov = covs.get(H)
            if cov is None:
                per_hour[H]["missing"] = True
                if now < hi + 8 * 3600:
                    per_hour[H]["pending"] = True
                else:
                    per_hour[H]["bad"].append({"why": "no coverage file"})
                continue
            sess = cov.get("sessions") or {}
            need = set(observed_sessions(p, ns, lo, hi))                       # already "session_<id>"
            need |= {f"session_{r['session']}" for r in rs if r["stopped_t"] and lo <= r["stopped_t"] < hi}
            for s in sorted(need - set(sess)):
                per_hour[H]["bad"].append({"why": "a session observed or stopped in the hour has no coverage",
                                           "session": s})
            hour_ok = all(v.get("status") == "ok" for v in sess.values()) and bool(sess)
            for s, v in sorted(sess.items()):
                if v.get("status") != "ok":
                    per_hour[H]["bad"].append({"why": f"session-hour status {v.get('status')}", "session": s})
                if v.get("absent_windows"):
                    per_hour[H]["bad"].append({"why": "absent windows", "session": s, "windows": v["absent_windows"]})
            for m in cov.get("markets") or []:
                w = m.get("window_ts")
                slug = ((m.get("registry") or [{}])[0] or {}).get("slug")
                if m.get("absent_window_census"):
                    per_hour[H]["bad"].append({"why": "absent window census", "window": w})
                if not m.get("registered") or not slug:
                    per_hour[H]["bad"].append({"why": "window not registered", "window": w})
                    affected.add(w)
                    continue
                windows_ok[w] = (slug, hour_ok, H)

        def place(h, item, fault):
            H = hname(max(h[0], lo_d)) if h[0] < hi_d else hours[-1]
            H = H if H in per_hour else hours[0]
            per_hour[H]["bad" if fault else "exposure"].append(item)
            touch([max(h[0], lo_d), min(h[1], hi_d)])

        # websocket feeds: maximal spans over the evaluation interval
        for feed in WS_FEEDS[ns]:
            spans = timeline([c for c in covs.values() if c is not None], feed)
            conn = [[a, b] for a, b, st in spans if st == "connected"]
            for h in complement(ev_lo, ev_hi, conn):
                if h[1] <= lo_d or h[0] >= hi_d or unseen(h):
                    continue
                item = {"feed": feed, "span": [round(h[0], 3), round(h[1], 3)], "s": round(h[1] - h[0], 3)}
                if h[1] >= ev_hi or h[1] > last_file:                   # its end is not evidenced yet
                    if now < hi_d + 8 * 3600:
                        per_hour[hours[-1]]["pending"] = True
                        continue
                st = hole_states(spans, h[0], h[1])
                who = waiver(h, rs, back)
                if who:
                    kind = "planned_restart"
                elif st == {"disconnected"} and h[1] - h[0] <= tol and h[1] < ev_hi and h[1] <= last_file:
                    kind = "reconnect"
                else:
                    kind = None
                item.update(states=sorted(st), **({"class": kind} if kind else {}),
                            **({"restart_of": who} if who else {}))
                if kind:
                    note(ns, feed, kind, h)
                place(h, item, kind is None)
        # market feeds: per registered window of D
        for w, (slug, hour_ok, H) in sorted(windows_ok.items()):
            feed = MARKET_PREFIX[ns] + slug
            spans = timeline([covs.get(H)], feed)
            conn = [[a, b] for a, b, st in spans if st == "connected"]
            for h in complement(w, w + 900, conn):
                st = hole_states(spans, h[0], h[1])
                who = waiver(h, rs, back)
                if who:
                    kind = "planned_restart"
                elif st == {"disconnected"} and h[1] - h[0] <= tol and h[1] < w + 900:
                    kind = "reconnect"
                elif h[1] >= w + 900 and h[1] - h[0] <= tol and hour_ok:
                    kind = "terminal_unknown_exposure"
                else:
                    kind = None
                item = {"feed": feed, "window": w, "span": [round(h[0], 3), round(h[1], 3)],
                        "s": round(h[1] - h[0], 3), "states": sorted(st), **({"class": kind} if kind else {}),
                        **({"restart_of": who} if who else {})}
                if kind:
                    note(ns, "market", kind, h)
                per_hour[H]["bad" if kind is None else "exposure"].append(item)
                affected.add(w)
        # acquisition feeds: gaps between consecutive attempts over the evaluation interval
        for feed in ACQ_FEEDS[ns]:
            maxgap = gaps[feed]
            pts = sorted(t for c in covs.values() if c is not None for t in attempts(c, feed))
            edges = ([ev_lo] if not pts or pts[0] > ev_lo else []) + pts
            for x, y in zip(edges, edges[1:] + [min(ev_hi, last_file)]):
                if y - x <= maxgap or y <= lo_d or x >= hi_d or unseen([x, y]):
                    continue
                h = [x, y]
                item = {"feed": feed, "span": [round(x, 3), round(y, 3)], "s": round(y - x, 3)}
                if y >= min(ev_hi, last_file) and now < hi_d + 8 * 3600:
                    per_hour[hours[-1]]["pending"] = True
                    continue
                who = waiver(h, rs, max(back, maxgap))
                if who:
                    item.update({"class": "planned_restart", "restart_of": who})
                    note(ns, feed, "planned_restart", h)
                place(h, item, who is None)
        for H in hours:
            v = per_hour[H]
            st = "fail" if v["bad"] else "pending" if v["pending"] else "pass"
            detail[f"{ns}/{H}"] = {"status": st, "uncovered": v["bad"], "exposure": v["exposure"]}
            statuses.append(st)
    return result(worst(*statuses) if statuses else "pending", "recorder_or_data",
                  {"hours": detail, "exposure_by_feed": exposure, "affected_windows": sorted(affected)})


# ---------------------------------------------------------------- stops
def check_stops(p: Paths, decl: dict, D: str, now: float, run: Callable) -> dict:
    t0, t1 = day_t(D), day_t(D) + DAY
    bad, ok, statuses = [], [], []
    windows = []
    for ns in ("dev", "second"):
        for r in restarts(p, ns, run):
            if r["stopped_t"] is None or not t0 <= r["stopped_t"] < t1:
                continue
            if r["pass"] and r["planned"]:
                ok.append(r)
                windows.append((r["stop_command_t"], (r["new_start_t"] or r["stopped_t"]) + 120))
            else:
                bad.append({**r, "why": "G failed" if not r["pass"] else "not a planned restart"})
        for f in sorted((p.stops / ns).glob("lifecycle_*.json")):
            rec = jload(f, {}) or {}
            if t0 <= rec.get("t", 0) < t1:
                bad.append({"why": "an observed lifecycle without a session", "record": str(f)})
    pend = jload(p.stopev / "pending.json", {}) or {}
    if pend:
        statuses.append("pending")
    inactive = []
    for s in jsonl(p.samples / f"samples_{D}.jsonl"):
        for u, v in (s.get("units") or {}).items():
            if v.get("active") != "active" and not any(a - 5 <= s["t"] <= b for a, b in windows):
                inactive.append({"t": s["t"], "unit": u, "active": v.get("active")})
    if inactive:
        bad.append({"why": "a unit not active outside a planned restart", "samples": inactive[:20],
                    "n": len(inactive)})
    st = "fail" if bad else worst(*statuses) if statuses else ("pending" if now < t1 + 3600 else "pass")
    return result(st, "recorder_or_data", {"bad": bad, "planned": ok, "queued": sorted(pend)})


# ---------------------------------------------------------------- seals and index
def check_seals(p: Paths, D: str, now: float) -> dict:
    out, sts = {}, []
    due = day_t(D) + DAY + 3600
    for ns in ("dev", "second"):
        s = jload(p.seals / ns / f"{D}.json")
        st = "pending" if s is None and now < due else "fail" if s is None else \
            "pass" if s.get("status") == "complete" else "fail"
        out[ns] = {"status": st, "seal_status": (s or {}).get("status")}
        sts.append(st)
    return result(worst(*sts), "quality_tool", out)


def check_index(p: Paths, decl: dict, D: str, now: float) -> dict:
    bad, sts = [], []
    for ns, stream in (("dev", "pm"), ("second", "pmb")):
        s = jload(p.seals / ns / f"{D}.json")
        if s is None:
            sts.append("pending")
            continue
        sealed = s.get("sealed_at") or 0
        for sid, v in (s.get("sessions") or {}).items():
            for c in v.get("chunks") or []:
                if c.get("stream") != stream:
                    continue
                name = f"{stream}_{c['hour']}_{int(c['part']):03d}.json"
                led = jload(p.mindex / ".ledger" / ns / f"session_{sid}" / name)
                ent = jload(p.mindex / ns / f"session_{sid}" / name)
                okd = led and led.get("state") == "written" and ent and ent.get("status") == "ok"
                if okd:
                    try:
                        t = calendar.timegm(time.strptime(ent["indexed_utc"], "%Y-%m-%dT%H:%M:%SZ"))
                    except (KeyError, ValueError):
                        t = None
                    if t is None or t > sealed + DAY:
                        bad.append({"chunk": f"{ns}/{sid}/{name}", "why": "indexed after the seal + 24 h"})
                elif now < sealed + DAY:
                    sts.append("pending")
                else:
                    bad.append({"chunk": f"{ns}/{sid}/{name}", "why": "not indexed ok within 24 h of the seal"})
    known = decl["criteria"]["mindex_known_attention"]
    new = []
    for f in sorted((p.samples / "mindex_status").glob(f"status_{D}T*.json")):
        for x in (jload(f, {}) or {}).get("needs_attention") or []:
            k = {"manifest": x.get("manifest"), "reason": x.get("reason")}
            if k not in known and k not in new:
                new.append(k)
    if new:
        bad.append({"why": "new m-index attention items", "items": new})
    return result("fail" if bad else worst(*sts) if sts else "pass", "quality_tool", {"bad": bad[:50],
                                                                                      "n_bad": len(bad)})


# ---------------------------------------------------------------- uploads
def check_uploads(p: Paths, D: str, now: float) -> dict:
    nxt = time.strftime("%Y-%m-%d", time.gmtime(day_t(D) + DAY))
    lines, run_lines, inrun = [], [], False
    try:
        lines = p.sync_log.read_text(errors="replace").splitlines()
    except OSError:
        pass
    for ln in lines:
        if ln.startswith(f"[{nxt} ") and "rv4raw sync START" in ln:
            inrun, run_lines = True, [ln]
        elif inrun:
            run_lines.append(ln)
            if re.search(r"rv4raw sync (DONE|ABORTED|SKIPPED)", ln):
                inrun = False
    md5 = [re.search(r"missing on Drive (\d+), different (\d+) \(rclone check exit (\d+)\)", x) for x in run_lines]
    md5 = [m.groups() for m in md5 if m]
    done = any("rv4raw sync DONE" in x for x in run_lines)
    due = day_t(D) + DAY + 3 * 3600
    if not run_lines:
        sync = "pending" if now < due else "fail"
    else:
        sync = "pass" if done and len(md5) == 2 and all(g == ("0", "0", "0") for g in md5) else \
            "pending" if not done and now < due else "fail"
    s3, s3st = None, "pending" if now < due + 3600 else "fail"
    t1 = day_t(D) + DAY
    for f in sorted(p.stage3.glob("remote_rebuild_*.json")):
        r = jload(f, {}) or {}
        if isinstance(r.get("supervised_at"), (int, float)) and t1 <= r["supervised_at"] < t1 + DAY:
            s3 = {"file": f.name, "result": r.get("result")}
            s3st = "pass" if r.get("result") == "pass" else "fail"
    return result(worst(sync, s3st), "quality_tool", {"sync": {"status": sync, "lines": run_lines[-6:]},
                                                      "stage3": {"status": s3st, "result": s3}})


# ---------------------------------------------------------------- pipeline (F3a)
def check_pipeline(p: Paths, decl: dict, D: str, now: float) -> dict:
    f3 = decl["criteria"]["f3"]
    bad, sts, stats = [], [], {"session_hours": 0, "assessed": 0}
    dec = []
    for f in (p.samples / "daily" / D / "decisions.jsonl", p.seg / "decisions.jsonl"):
        dec += jsonl(f)
    written = {}
    for r in dec:
        if r.get("stage") == "result":
            try:
                t = calendar.timegm(time.strptime(r["utc"], "%Y-%m-%dT%H:%M:%SZ"))
            except (KeyError, ValueError):
                continue
            k = (r.get("session"), r.get("hour"))
            written[k] = min(written.get(k, t), t)
    g10_off = (p.seg / "G10_OFF").exists()
    for H in hours_of(decl, D):
        end = hour_t(H) + 3600
        cov = jload(p.cov / f"coverage_dev_{H}.json") or {}
        for s in sorted(cov.get("sessions") or {}):
            sid = s[len("session_"):]
            stats["session_hours"] += 1
            res = jload(p.seg / s / f"segments_{sid}_{H}.json")
            wt = written.get((sid, H))
            deadline = end + f3["assessed_by_s_after_hour_end"]
            if res is None or wt is None:
                if now < deadline:
                    sts.append("pending")
                else:
                    bad.append({"session_hour": f"{sid}/{H}", "why": "no segments result by the deadline"})
                continue
            g = res.get("g10") or {}
            why = []
            if wt > deadline:
                why.append("written after the hour end + 20 h")
            ws = res.get("windows") or []
            if len(ws) != 4 or any(w.get("status") != "validated" for w in ws):
                why.append("not every window validated")
            if g.get("status") != "evidence used" or g.get("off_reason") or g10_off:
                why.append(f"g10 {g.get('status')!r}")
            if why:
                bad.append({"session_hour": f"{sid}/{H}", "why": why})
            else:
                stats["assessed"] += 1
        labels = sorted(p.labels.glob(f"eligibility_{H}_v*.json*"))
        first = None
        for lf in labels:
            d = jload(lf) or {}
            if d.get("version") == 1:
                first = d.get("made_at")
        if first is None:
            (sts.append("pending") if now < end + f3["label_by_s_after_hour_end"] else
             bad.append({"hour": H, "why": "no label by the hour end + 28 h"}))
        elif first > end + f3["label_by_s_after_hour_end"]:
            bad.append({"hour": H, "why": "label v1 after the hour end + 28 h"})
        w = min((hour_t(H) + 900 * k for k in range(4)), key=lambda x: hashlib.sha256(str(x).encode()).hexdigest())
        rep = jload(p.chain / f"pm_chain_{w}.json")
        cdl = w + 900 + f3["chain_by_s_after_window_end"]
        if rep is None:
            (sts.append("pending") if now < cdl else bad.append({"window": w, "why": "no chain result"}))
        elif not isinstance(rep.get("checked_at"), (int, float)) or rep["checked_at"] > cdl:
            bad.append({"window": w, "why": "chain result late or expired"})
    # union of closed sessions, F1
    for d in sorted(p.union.glob("session_*")):
        sid = d.name[len("session_"):]
        man = jload(p.raw / "dev" / d.name / "session_manifest.json") or {}
        close = man.get("stopped_wall")
        versions = {}
        for f in sorted(d.glob("union_*_v*.json")):
            m = re.match(rf"union_{re.escape(sid)}_(\d{{10}})_v(\d+)\.json$", f.name)
            if m and m.group(1) in hours_of(decl, D):
                versions.setdefault(m.group(1), []).append((int(m.group(2)), f))
        for H, vs in versions.items():
            vs.sort()
            prev = None
            for k, f in vs:
                u = jload(f, {}) or {}
                if prev is not None and prev.get("dependency_digest") == u.get("dependency_digest"):
                    bad.append({"union": f.name, "why": "republished with an unchanged dependency digest (F1)"})
                prev = u
            if close:
                okv = [jload(f, {}) for _, f in vs]
                good = [u for u in okv if (u.get("main_session") or {}).get("state") == "complete"
                        and utc(u.get("made_utc")) is not None
                        and utc(u.get("made_utc")) <= close + f3["union_by_s_after_session_close"]]
                if not good:
                    (sts.append("pending") if now < close + f3["union_by_s_after_session_close"] else
                     bad.append({"session_hour": f"{sid}/{H}", "why": "no complete union result by close + 24 h"}))
    # OOM kills and peaks
    j = jsonl(p.samples / "daily" / D / "journal.jsonl")
    if not (p.samples / "daily" / D / "done").exists():
        sts.append("pending")
    for r in j:
        msg, unit = str(r.get("MESSAGE") or ""), str(r.get("UNIT") or r.get("_SYSTEMD_UNIT") or "")
        if ("Failed with result 'oom-kill'" in msg and PIPELINE_UNITS.match(unit)) or \
                ("oom-kill:" in msg and re.search(r"(rv4-seg-|rv4-g10-|run-r[0-9a-f]+\.scope)", msg)):
            bad.append({"why": "an OOM kill of a pipeline scope", "message": msg[:200], "unit": unit})
    t0, t1 = day_t(D), day_t(D) + DAY
    for r in dec:
        try:
            t = calendar.timegm(time.strptime(r["utc"], "%Y-%m-%dT%H:%M:%SZ"))
        except (KeyError, ValueError):
            continue
        if t0 <= t < t1 and "cap_mib" in r and r.get("stage") in ("g10", "segments", "result"):
            if not isinstance(r.get("peak_mib"), int) or r["peak_mib"] >= r["cap_mib"]:
                if r.get("peak_mib") is None and r.get("stage") == "result":
                    continue                                    # no segments stage ran for this result
                bad.append({"why": "peak not below its cap, or unknown", "attempt": r.get("attempt"),
                            "stage": r.get("stage"), "peak_mib": r.get("peak_mib"), "cap_mib": r.get("cap_mib")})
    return result("fail" if bad else worst(*sts) if sts else "pass", "quality_tool",
                  {"bad": bad[:80], "n_bad": len(bad), "stats": stats})


# ---------------------------------------------------------------- resources, identity, health
def check_resources(p: Paths, decl: dict, D: str, now: float) -> dict:
    c = decl["criteria"]["resources"]
    t0, t1 = day_t(D), day_t(D) + DAY
    prev = jsonl(p.samples / f"samples_{time.strftime('%Y%m%d', time.gmtime(t0 - DAY))}.jsonl")
    cur = jsonl(p.samples / f"samples_{D}.jsonl")
    s = sorted((x for x in prev + cur), key=lambda x: x["t"])
    day = [x for x in s if t0 <= x["t"] < t1]
    if not day:
        return result("pending" if now < t1 else "fail", "quality_tool", {"why": "no samples"})
    bad = []
    gaps = [(a["t"], b["t"]) for a, b in zip(day, day[1:]) if b["t"] - a["t"] > 600]
    if day[0]["t"] - t0 > 600 or (now >= t1 and t1 - day[-1]["t"] > 600):
        gaps.append(("edge", None))
    if gaps:
        bad.append({"why": "sampling gaps over 10 min", "gaps": gaps[:20]})
    mins = {"hours_to_aux_guard": None, "mem_available_mib": None, "main_headroom_mib": None}
    for x in day:
        win = [y for y in s if x["t"] - DAY <= y["t"] <= x["t"]]
        peak = 0.0
        j = 0
        for i in range(len(win)):
            while win[i]["t"] - win[j]["t"] > 3600:
                j += 1
            if win[i]["t"] - win[j]["t"] >= 1800:
                peak = max(peak, (win[j]["free_b"] - win[i]["free_b"]) * 3600 / (win[i]["t"] - win[j]["t"]))
        hrs = float("inf") if peak <= 0 else (x["free_b"] - c["aux_guard_b"]) / peak
        m = x.get("mem_available_mib")
        hr = ((x.get("units") or {}).get("recorder_v4") or {})
        for k, v in (("hours_to_aux_guard", hrs), ("mem_available_mib", m),
                     ("main_headroom_mib", hr.get("headroom_mib") if hr.get("active") == "active" else None)):
            if v is not None and (mins[k] is None or v < mins[k]):
                mins[k] = v
    if mins["hours_to_aux_guard"] is not None and mins["hours_to_aux_guard"] < c["min_hours_to_aux_guard"]:
        bad.append({"why": "hours to the aux guard below 24", "min": mins["hours_to_aux_guard"]})
    if mins["mem_available_mib"] is None or mins["mem_available_mib"] < c["min_mem_available_mib"]:
        bad.append({"why": "MemAvailable below 300 MiB or unknown", "min": mins["mem_available_mib"]})
    if mins["main_headroom_mib"] is None or mins["main_headroom_mib"] < c["min_main_headroom_mib"]:
        bad.append({"why": "the main's headroom below 40 MiB or unknown", "min": mins["main_headroom_mib"]})
    st = "fail" if bad else "pending" if now < t1 else "pass"
    mins = {k: (round(v, 1) if isinstance(v, float) and v != float("inf") else v) for k, v in mins.items()}
    return result(st, "quality_tool", {"bad": bad, "minima": mins, "samples": len(day)})


def check_identity(p: Paths, decl: dict, D: str, now: float) -> dict:
    want = decl["configuration"]["identity"]
    dispositions = jload(p.soak / "deviations.json", {}) or {}
    t0, t1 = day_t(D), day_t(D) + DAY
    snaps = [jload(f, {}) or {} for f in sorted(p.identity.glob(f"identity_{D}T*.json"))]
    dev = [{"t": s.get("t"), "identity": s.get("identity")} for s in snaps if s.get("identity") != want]
    undisposed = [x for x in dev if x["identity"] not in dispositions]
    if not snaps and now >= t1:
        return result("fail", "quality_tool", {"why": "no identity snapshot of the day"})
    st = "fail" if undisposed else "pending" if now < t1 else "pass"
    return result(st, "quality_tool", {"deviations": dev, "undisposed": undisposed, "snapshots": len(snaps)})


def check_health(p: Paths, decl: dict, D: str, now: float) -> dict:
    allow = decl["criteria"]["service_check_allowed_warnings"]
    t0, t1 = day_t(D), day_t(D) + DAY
    bad, n = [], 0
    for r in jsonl(p.health / "service_check.jsonl"):
        if t0 <= r.get("t", 0) < t1:
            n += 1
            for w in r.get("warnings") or []:
                if not any(w.startswith(a.split(" (")[0]) for a in allow):
                    bad.append({"t": r["t"], "warning": w[:240]})
    if n == 0:
        return result("pending" if now < t1 + 3600 else "fail", "quality_tool", {"why": "no service_check record"})
    return result("fail" if bad else "pending" if now < t1 else "pass", "quality_tool",
                  {"bad": bad[:40], "n_bad": len(bad), "records": n})


# ---------------------------------------------------------------- the day
def run_cmd(args: list) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=300).stdout


def check_day(p: Paths, decl: dict, D: str, now: float, run: Callable = run_cmd) -> dict:
    crit = {"capture": check_capture(p, decl, D, now, run), "stops": check_stops(p, decl, D, now, run),
            "seals": check_seals(p, D, now), "index": check_index(p, decl, D, now),
            "uploads": check_uploads(p, D, now), "pipeline": check_pipeline(p, decl, D, now),
            "resources": check_resources(p, decl, D, now), "identity": check_identity(p, decl, D, now),
            "health": check_health(p, decl, D, now)}
    out_f = p.soak / f"day_{D}.json"
    old = (jload(out_f, {}) or {}).get("criteria") or {}
    for k, v in crit.items():                                   # a failure is never later turned into a pass
        if (old.get(k) or {}).get("status") == "fail" and v["status"] != "fail":
            crit[k] = {**old[k], "later": v}
    s5 = sorted(k for k, v in crit.items() if v["status"] == "fail" and v["class"] == "recorder_or_data")
    doc = {"tool": "soak_check.py", "day": D, "t0": decl["t0"], "checked_at": now, "criteria": crit,
           "status": worst(*(v["status"] for v in crit.values())),
           "s5": {"recorder_or_data_faults": s5,
                  "decision": "the soak FAILS (declare again after the fix)" if s5 else "continue"}}
    p.soak.mkdir(parents=True, exist_ok=True)
    tmp = out_f.with_name("." + out_f.name + ".tmp")
    tmp.write_text(json.dumps(doc, indent=1, sort_keys=True, default=str) + "\n")
    os.replace(tmp, out_f)
    if p.health.is_dir():
        (p.health / f"soak_{out_f.name}").write_text(out_f.read_text())
    return doc


def main(argv: Optional[list] = None, p: Optional[Paths] = None, now: Callable = time.time) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--declaration")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--day")
    g.add_argument("--all", action="store_true")
    g.add_argument("--latest", action="store_true")
    a = ap.parse_args(argv)
    p = p or Paths()
    if a.latest:                                                # the daily cron: the newest declaration, every day
        decls = sorted(p.soak.glob("soak_declaration_*.json"))
        if not decls:
            print("soak_check: no declaration; nothing to check")
            return 0
        a.declaration, a.all = str(decls[-1]), True
    if not a.declaration:
        print("STOP: --declaration is required with --day or --all")
        return 1
    decl = jload(Path(a.declaration))
    if not decl:
        print("STOP: the declaration cannot be read")
        return 1
    t = now()
    days = sorted({h[:8] for h in decl["expected"]["hours"]["dev"]})
    for D in ([a.day] if a.day else [d for d in days if day_t(d) <= t]):
        doc = check_day(p, decl, D, t)
        print(f"{D}: {doc['status']} "
              f"{ {k: v['status'] for k, v in doc['criteria'].items()} } S5: {doc['s5']['decision']}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # noqa: BLE001
        print(f"soak_check: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
