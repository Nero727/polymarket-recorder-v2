"""soak_check.py -- the daily criteria of a declared soak (DESIGN_SOAK.md E2; #180r1; the capture amendment #182d;
revised for #182 R1-R6).

For one UTC day D of the declared interval it writes OUT/day_<D>.json: per criterion `pass`, `fail` or `pending`,
its S5 class (recorder_or_data | quality_tool), its detail and the evidence it read (path and sha256), plus the
declaration's sha256.  A failure is never later turned into a pass, and every earlier failure record is kept in the
criterion's history.  It reads evidence only, never acts.  Criteria (the declaration's parameters):
  capture   per namespace and hour of D (#182 R1): a coverage file of that namespace and hour (pending until the hour
            end + 8 h) with a readable registry; every session intersecting the hour by its manifest (anchor_wall ..
            stopped_wall, at least 60 s inside the hour), observed by session_boot in it or stopped in it, present
            with status ok; the four expected windows each with exactly one market entry, registered, with exactly
            one registry hit; no absent window.  Feed availability over maximal uncovered spans (#182d): websocket
            feeds (BIN, BIN_TRADE, CB, POLYBOLT) across the declared hours plus one hour each side; each registered
            window's PM:/PMB:<slug> feed over [W, W+900); the acquisition feeds (BOOK, clob, clob_markets, gamma,
            ledger) by the gaps between consecutive attempts across hour files.  Each session's non-connected states
            count only inside its manifest lifetime.  Classes: planned_restart (#182 R2; the declaration's
            restart_waiver: an evidenced planned restart, exactly one per old session, whose old session passed G; a
            websocket/market span starts between the stop command and the old session's stop where an OLD-session
            connected span ends, and ends within initial_epoch_within_s after the new lifecycle's start where a
            NEW-session connected span starts; an acquisition gap runs from an OLD-session attempt at most
            acquisition_bounds_s[feed].old_attempt_before_stop_command before the stop command (up to the old
            session's stop) to a NEW-session attempt at most .new_attempt_after_new_start after the new start);
            reconnect (wholly `disconnected`, <= the tolerance, resumed); terminal_unknown_exposure (#182 R3:
            `unknown` evidenced, no part without evidence, ends at its verified window's end, <= the tolerance, the
            hour's structure intact); anything else is a fault.
  stops     every stop of D gated, passing G and planned as above; no lifecycle failure record; each unit active in
            every minute sample outside ITS OWN planned restarts.
  seals     both namespaces' seal of D complete (pending until D + 1 day 01:00 UTC).
  index     every pm/pmb chunk of D's seals indexed (ledger `written`, entry `ok`) within 24 h of the seal; no
            m-index attention item beyond the declared ones in the status in force during D (the last snapshot before
            D carried forward, and every snapshot of D).
  uploads   the sync run of D + 1 00:35 (the live log or a saved copy) DONE with both md5 checks 0 / 0 / exit 0; the
            stage-3 run supervised on D + 1 `pass` (live results or saved copies).
  pipeline  F3(a), dev session-hours of D: the segments result written by the hour end + 20 h (decisions from the
            live decisions.jsonl and decisions.1.jsonl and every saved copy), every window validated, g10 "evidence
            used", no G10 off; the hour's first label by the hour end + 28 h; the sampled window's chain result by its
            end + 20 h, not expired; union results for every hour of every CLOSED session intersecting D (by the
            manifests, #182 R5) by the close + 24 h; zero OOM kills of pipeline scopes (the sampler's verified daily
            journal; a collection error is not a zero); every peak_mib of D below its cap (None: a failure); no union
            republication with an unchanged dependency digest (F1).
  resources the minute samples of D: hours to the aux guard at the trailing-24-h peak fall rate >= 24; MemAvailable
            >= 300 MiB; the main's non-reclaimable headroom >= 40 MiB while it is active; no sampling gap > 10 min.
  identity  (#182 R6, #182r1 R1) every identity snapshot of D equal to the declaration's; otherwise the changed
            inventory members are classified by explicit lists: any recorder, unit, capture, control (what stops or
            starts a recorder) or retention member, or a member in no list, fails the soak (a new declaration is
            needed); a change of listed quality tools only passes with a typed disposition
            {"disposition": "quality_tool_reviewed", "review": "<QMS id>"} in OUT/deviations.json.
  health    service_check warnings of D (the live file and saved copies) equal to an allow-list entry.
Evidence (#182r1 R2): every file a criterion reads, with the sha256 of the bytes it consumed (None: absent;
"unreadable: <error>"; a list: changed between two reads), and an expected input no glob found as an absent pattern;
a failure's evidence is kept in its history.  A criterion that once failed as recorder_or_data stays recorder_or_data.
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
import sys
import time
from pathlib import Path
from typing import Callable, Optional

DAY = 86400
PIPELINE_UNITS = re.compile(r"^(rv4-seg-|rv4-g10-|run-r[0-9a-f]+\.scope)")
WS_FEEDS = {"dev": ("BIN", "BIN_TRADE", "CB", "POLYBOLT"), "second": ("BIN_TRADE",)}
MARKET_PREFIX = {"dev": "PM:", "second": "PMB:"}
ACQ_FEEDS = {"dev": ("BOOK", "clob", "clob_markets", "gamma", "ledger"), "second": ()}
UNIT_OF = {"dev": "recorder_v4", "second": "recorder_v4_aux"}
MIN_OVERLAP_S = 60
# The inventory members by class (#182r1 R1), each list explicit; a member in none of them is `unclassified`, which is
# fatal like a recorder change.  Recorder, unit, capture and CONTROL: the recorders' code, venv and units, the clock
# configuration, and everything that stops, starts or restarts them (the disk guard and its timer, aux_mem_watch and
# its cron, stop_evidence and its cron, E3's restart script).  Retention: uploads, compaction and its reference pairs,
# seals, pruning, deletion gates, restores, the ubuntu crontab (it schedules sync, prune and stage 3), and the tools
# that restore or replace those (rollback_worker.sh puts back restore_test.sh and the whole crontab, #182r2 R1) or
# delete label copies (convert_labels.py, local and on Drive).  The quality list was checked by what each member
# deletes or acts on: its own temporary and output files only, uploads by copy, its own scopes' reset-failed.
RECORDER_ITEMS = re.compile(
    r"^(code:rv4/.+|code:rv4_7b/.+|code:venv pip freeze"
    r"|config:systemctl cat (recorder_v4|recorder_v4_aux|rv4-wslag|rv4prod-watch)\.service"
    r"|config:systemctl cat rv4prod-watch\.timer|config:/etc/recorder_v4\.env"
    r"|config:/etc/needrestart/conf\.d/rv4_recorders\.conf|config:/etc/chrony/chrony\.conf"
    r"|code:rv4prod/(aux_mem_watch\.py|rv4prod_watch\.py|stop_evidence\.py|restart_staggered\.sh|ws_lag_sampler\.py)"
    r"|config:cron\.d/(rv4-aux-mem-watch|rv4-stop-evidence))$")
RETENTION_ITEMS = re.compile(
    r"^(code:gdrive/[^/]+\.sh|code:rv4prod/(legacy_prune|pmb_stage3|rv4_seal|pmb_ref|restore_test)\.py"
    r"|code:rv4_quality/(prune_rpc\.py|prune_rpc\.sh|pmb_stage3\.sh|chain_recovered\.py|pmb_ref_hourly\.sh"
    r"|restore_test\.sh|restore_monthly\.sh|gate_day\d{8}\.sh|rollback_worker\.sh|convert_labels\.py)"
    r"|config:cron\.d/rv4-legacy-prune|config:crontab ubuntu)$")
QUALITY_ITEMS = re.compile(
    r"^(code:rv4_quality/(bin_continuity|bin_delay_probe|bin_windows|chunk_mindex|coverage|cpu_sampler"
    r"|eligibility|g10_bound|health_upload|ntp_check|pm_chain_check|pm_chain_coverage|pm_completeness"
    r"|pmb_identity_probe|pmb_ref_poc|rv4_research|rv4_summary|segments|segments_unit|service_check|session_boot"
    r"|timing|union_windows|worker_report)\.py"
    r"|code:rv4_quality/(bin_windows_hourly|chunk_mindex_hourly|continuity_hourly|coverage_hourly|eligibility_run"
    r"|ntp_hourly|pm_chain_hourly|segments_hourly|timing_hourly|union_windows_hourly)\.sh"
    r"|code:rv4prod/(session_boot|memdiag|soak_sampler|soak_identity|soak_declare|soak_check)\.py"
    r"|code:rv4prod/health_chrony\.sh"
    r"|config:cron\.d/(rv4-session-boot|rv4-health-chrony|rv4-soak-sampler|rv4-soak-identity|rv4-soak-check))$")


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


# ---------------------------------------------------------------- helpers
# Every file a criterion reads is recorded with the sha256 of the bytes it consumed, None when it was absent, or
# "unreadable: <error>" when it exists but could not be read (#182r1 R2, #182r2 note): check_day runs each criterion
# inside reads() and stores the record as its evidence.  An expected input found by no glob is recorded as an absent
# pattern (absent()).
_READS: Optional[dict] = None


def _consumed(p, data, error: Optional[str] = None) -> None:
    if _READS is not None:
        h = error if error else None if data is None else hashlib.sha256(data).hexdigest()
        seen = _READS.setdefault(str(p), [])
        if h not in seen:
            seen.append(h)                      # a file read twice in different states keeps both identities


def absent(pattern) -> None:
    _consumed(pattern, None)


def globbed(d: Path, pattern: str) -> list:
    """sorted(d.glob(pattern)); a pattern that finds nothing is recorded as absent (its absence decides too)."""
    out = sorted(d.glob(pattern))
    if not out:
        absent(d / pattern)
    return out


class reads:
    """with reads() as r: ... ; r.evidence() -> [{path, sha256}] in reading order (sha256 None: absent; "unreadable:
    <error>"; a list: the file changed between two reads)."""

    def __enter__(self):
        global _READS
        self.prev, _READS = _READS, {}
        self.got = _READS
        return self

    def __exit__(self, *exc):
        global _READS
        _READS = self.prev
        return False

    def evidence(self) -> list:
        return [{"path": k, "sha256": v[0] if len(v) == 1 else v} for k, v in self.got.items()]


def read_bytes(p: Path) -> Optional[bytes]:
    try:
        data = p.read_bytes()
    except FileNotFoundError:
        _consumed(p, None)
        return None
    except OSError as e:
        _consumed(p, None, f"unreadable: {type(e).__name__}")
        return None
    _consumed(p, data)
    return data


def jload(p: Path, default=None):
    data = read_bytes(p)
    if data is None:
        return default
    try:
        return json.loads(gzip.decompress(data) if p.name.endswith(".gz") else data)
    except (OSError, ValueError, EOFError):
        return default


def jsonl(p: Path) -> list:
    data = read_bytes(p)
    try:
        return [json.loads(x) for x in (data or b"").split(b"\n")[:-1] if x.strip()]
    except ValueError:
        return []


def ev(p: Path) -> dict:
    data = read_bytes(p)
    return {"path": str(p), "sha256": None if data is None else hashlib.sha256(data).hexdigest()}


def hour_t(h: str) -> int:
    return calendar.timegm(time.strptime(h, "%Y%m%d%H"))


def day_t(d: str) -> int:
    return calendar.timegm(time.strptime(d, "%Y%m%d"))


def hname(t: float) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(t))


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


def alive_sessions(p: Paths, ns: str) -> set:
    """The sessions session_boot's newest record observes in the namespace (alive now)."""
    files = globbed(p.sb, "session_boot_*.jsonl")
    rec = (jsonl(files[-1]) or [{}])[-1] if files else {}
    return {s.split("/", 1)[1] for u in (rec.get("units") or {}).values() if u.get("status") == "observed"
            for s in u.get("sessions") or [] if s.startswith(f"{ns}/")}


def session_spans(p: Paths, ns: str, now: float) -> dict:
    """{"session_<id>": (anchor_wall, end, closed)} from the session manifests: a closed session ends at its
    stopped_wall; an open one counts (ending now) only while session_boot observes it alive (a session that died
    without a final manifest is the stop evidence's fault, not an endless span)."""
    out, alive = {}, alive_sessions(p, ns)
    for d in globbed(p.raw / ns, "session_*"):
        m = jload(d / "session_manifest.json") or {}
        a, s = m.get("anchor_wall"), m.get("stopped_wall")
        if not isinstance(a, (int, float)):
            continue
        if isinstance(s, (int, float)):
            out[d.name] = (a, s, True)
        elif d.name in alive:
            out[d.name] = (a, now, False)
    return out


# ---------------------------------------------------------------- restarts (the only waiver, #182 R2)
def restarts(p: Paths, ns: str) -> list:
    """Every gated stop of the namespace with its planned evidence: an operation record (mode restart, `started`
    with start_rc 0, a new session; start reference = the new lifecycle's start), or aux_mem_watch's `planned` record
    (restart_rc 0) and its `resolved` record (old and new session; active_t = the new lifecycle's start)."""
    plans = {}
    for f in globbed(p.stopev / "operations", "*.json"):
        op = jload(f, {}) or {}
        stages = [s.get("stage") for s in op.get("stages") or []]
        if op.get("namespace") == ns and op.get("mode") == "restart" and "stop_issued" in stages \
                and "started" in stages and op.get("start_rc") == 0 and op.get("new_session") \
                and isinstance(op.get("start_reference"), (int, float)):
            plans.setdefault(op["old_session"], []).append(
                {"by": f"operation {f.name}", "new_session": op["new_session"], "new_start_t": op["start_reference"]})
    if ns == "second":
        recs = jsonl(p.health / "aux_interruptions.jsonl")
        resolved = {r.get("id"): r for r in recs if r.get("kind") == "resolved" and r.get("of") == "planned"}
        for r in recs:
            res = resolved.get(r.get("id"))
            if r.get("kind") == "planned" and r.get("restart_rc") == 0 and res and \
                    isinstance(r.get("active_t"), (int, float)) and res.get("old_session") == r.get("old_session"):
                old = str(r["old_session"]).replace("session_", "", 1)
                plans.setdefault(old, []).append({"by": f"aux_mem_watch {r['id']}",
                                                  "new_session": str(res.get("new_session")).replace("session_", "", 1),
                                                  "new_start_t": r["active_t"]})
    out = []
    for g in globbed(p.stops / ns, "session_*/gate.json"):
        gate = jload(g, {}) or {}
        sid = g.parent.name[len("session_"):]
        pl = plans.get(sid) or []
        one = pl[0] if len(pl) == 1 else None
        out.append({"session": sid, "pass": gate.get("pass") is True, "stop_command_t": gate.get("stop_command_t"),
                    "stopped_t": gate.get("stopped_t"), "planned": one is not None,
                    "planned_by": one["by"] if one else (f"{len(pl)} candidate records" if pl else None),
                    "new_session": one["new_session"] if one else None,
                    "new_start_t": one["new_start_t"] if one else None, "gate": ev(g)})
    return out


def owns_end(spans: dict, sess: str, t: float) -> bool:
    return any(abs(b - t) < 1e-6 for a, b, st in spans.get(f"session_{sess}", []) if st == "connected")


def owns_start(spans: dict, sess: str, t: float) -> bool:
    return any(abs(a - t) < 1e-6 for a, b, st in spans.get(f"session_{sess}", []) if st == "connected")


def waiver_ws(h: list, by_sess: dict, rs: list, back: float) -> Optional[str]:
    for r in rs:
        if r["pass"] and r["planned"] and r["stop_command_t"] and r["stopped_t"] \
                and r["stop_command_t"] <= h[0] <= r["stopped_t"] \
                and r["new_start_t"] <= h[1] <= r["new_start_t"] + back \
                and owns_end(by_sess, r["session"], h[0]) and owns_start(by_sess, r["new_session"], h[1]):
            return r["session"]
    return None


def waiver_acq(h: list, by_sess: dict, rs: list, bounds: dict) -> Optional[str]:
    """bounds: the declaration's restart_waiver.acquisition_bounds_s of the feed (#182r1 R3)."""
    pre, post = bounds["old_attempt_before_stop_command"], bounds["new_attempt_after_new_start"]
    for r in rs:
        if r["pass"] and r["planned"] and r["stop_command_t"] and r["stopped_t"] \
                and r["stop_command_t"] - pre <= h[0] <= r["stopped_t"] \
                and r["new_start_t"] <= h[1] <= r["new_start_t"] + post \
                and h[0] in by_sess.get(f"session_{r['session']}", ()) \
                and h[1] in by_sess.get(f"session_{r['new_session']}", ()):
            return r["session"]
    return None


# ---------------------------------------------------------------- capture
def lifetimes(p: Paths, ns: str) -> dict:
    """{"session_<id>": (anchor_wall, stopped_wall or +inf)} from the session manifests."""
    out = {}
    for d in globbed(p.raw / ns, "session_*"):
        m = jload(d / "session_manifest.json") or {}
        a, s = m.get("anchor_wall"), m.get("stopped_wall")
        if isinstance(a, (int, float)):
            out[d.name] = (a, s if isinstance(s, (int, float)) else float("inf"))
    return out


def timeline_by_session(covs: list, feed: str, life: Optional[dict] = None) -> dict:
    """Each session's timeline of the feed.  A non-connected span is kept only inside the session's lifetime: the
    coverage marks a session `unknown` from the window start before it existed (11-02 06:00, the aux restart), which
    is no evidence of the feed's state.  Connected spans are kept as they are, so the holes do not move."""
    out = {}
    for cov in covs:
        for s, v in ((cov or {}).get("sessions") or {}).items():
            tl = ((v.get("feeds") or {}).get(feed) or {}).get("timeline")
            if not isinstance(tl, list):
                continue
            la, lb = (life or {}).get(s, (float("-inf"), float("inf")))
            for a, b, st in tl:
                if st == "connected":
                    out.setdefault(s, []).append([a, b, st])
                elif min(b, lb) > max(a, la):
                    out.setdefault(s, []).append([max(a, la), min(b, lb), st])
    return out


def attempts_by_session(covs: list, feed: str) -> dict:
    out = {}
    for cov in covs:
        for s, v in ((cov or {}).get("sessions") or {}).items():
            for e in (((v.get("feeds") or {}).get(feed) or {}).get("epochs") or {}).values():
                out.setdefault(s, set()).update(r["t"] for r in e.get("records") or []
                                                if r.get("kind") in ("http", "poll", "status"))
    return out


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
    for f in globbed(p.sb, "session_boot_*.jsonl"):
        for rec in jsonl(f):
            if lo <= rec.get("t", 0) < hi:
                for u in (rec.get("units") or {}).values():
                    if u.get("status") == "observed":
                        out |= {s.split("/", 1)[1] for s in u.get("sessions") or [] if s.startswith(f"{ns}/")}
    return out


def check_capture(p: Paths, decl: dict, D: str, now: float) -> dict:
    crit = decl["criteria"]
    gaps, back = crit["acquisition_max_gap_s"], crit["restart_waiver"]["initial_epoch_within_s"]
    acq_bounds = crit["restart_waiver"]["acquisition_bounds_s"]
    tol = crit["exposure_tolerance_s"]
    hours = hours_of(decl, D)
    detail, statuses, affected, exposure, evidence = {}, [], set(), {}, []

    def note(key, kind, h):
        e = exposure.setdefault(key, {}).setdefault(kind, {"count": 0, "total_s": 0.0, "max_s": 0.0})
        e["count"] += 1
        e["total_s"] = round(e["total_s"] + h[1] - h[0], 3)
        e["max_s"] = round(max(e["max_s"], h[1] - h[0]), 3)

    def touch(h):
        w = h[0] - h[0] % 900
        while w < h[1]:
            affected.add(int(w))
            w += 900

    for ns in ("dev", "second"):
        if not hours:
            continue
        rs = restarts(p, ns)
        evidence += [r["gate"] for r in rs]
        spans_of, life = session_spans(p, ns, now), lifetimes(p, ns)
        lo_d, hi_d = hour_t(hours[0]), hour_t(hours[-1]) + 3600
        ev_lo, ev_hi = lo_d - 3600, hi_d + 3600
        covs = {}
        for t in range(int(ev_lo), int(ev_hi), 3600):
            f = p.cov / f"coverage_{ns}_{hname(t)}.json"
            covs[hname(t)] = jload(f)
            if covs[hname(t)] is not None:
                evidence.append(ev(f))
        last_file = max((hour_t(h) + 3600 for h, c in covs.items() if c is not None), default=ev_lo)
        missing = [hour_t(h) for h, c in covs.items() if c is None and h in hours]
        per_hour = {H: {"bad": [], "exposure": [], "pending": False} for H in hours}
        windows_ok, intact = {}, {}

        def unseen(h):
            return any(m < h[1] and m + 3600 > h[0] for m in missing)

        for H in hours:                                  # structure (#182 R1)
            lo, hi = hour_t(H), hour_t(H) + 3600
            cov, bad = covs.get(H), per_hour[H]["bad"]
            if cov is None:
                if now < hi + 8 * 3600:
                    per_hour[H]["pending"] = True
                else:
                    bad.append({"why": "no coverage file"})
                intact[H] = False
                continue
            if cov.get("namespace") != ns or cov.get("hour") != H:
                bad.append({"why": "the coverage file is not this namespace and hour",
                            "namespace": cov.get("namespace"), "hour": cov.get("hour")})
            if not isinstance(cov.get("registry"), dict):
                bad.append({"why": "registry missing or unreadable", "registry": cov.get("registry")})
            sess = cov.get("sessions") or {}
            need = set(observed_sessions(p, ns, lo, hi))
            need |= {f"session_{r['session']}" for r in rs if r["stopped_t"] and lo <= r["stopped_t"] < hi}
            need |= {s for s, (a, b, _) in spans_of.items() if min(b, hi) - max(a, lo) >= MIN_OVERLAP_S}
            for s in sorted(need - set(sess)):
                bad.append({"why": "a session intersecting the hour has no coverage", "session": s})
            for s, v in sorted(sess.items()):
                if v.get("status") != "ok":
                    bad.append({"why": f"session-hour status {v.get('status')}", "session": s})
                if v.get("absent_windows"):
                    bad.append({"why": "absent windows", "session": s, "windows": v["absent_windows"]})
            by_w = {}
            for m in cov.get("markets") or []:
                by_w.setdefault(m.get("window_ts"), []).append(m)
            for w in [lo + 900 * k for k in range(4)]:
                ms = by_w.get(w) or []
                if len(ms) != 1:
                    bad.append({"why": "the expected window has no single market entry", "window": w,
                                "entries": len(ms)})
                    affected.add(w)
                    continue
                m = ms[0]
                reg = m.get("registry") or []
                if m.get("absent_window_census"):
                    bad.append({"why": "absent window census", "window": w})
                if not m.get("registered") or len(reg) != 1 or not (reg[0] or {}).get("slug"):
                    bad.append({"why": "window not registered, or not exactly one registry hit", "window": w,
                                "hits": len(reg)})
                    affected.add(w)
                    continue
                windows_ok[w] = (reg[0]["slug"], H)
            intact[H] = not bad and bool(sess)

        def place(h, item, fault):
            H = hname(max(h[0], lo_d)) if h[0] < hi_d else hours[-1]
            H = H if H in per_hour else hours[0]
            per_hour[H]["bad" if fault else "exposure"].append(item)
            touch([max(h[0], lo_d), min(h[1], hi_d)])

        all_covs = [c for c in covs.values() if c is not None]
        for feed in WS_FEEDS[ns]:                        # websocket feeds: maximal spans (#182d)
            by_sess = timeline_by_session(all_covs, feed, life)
            spans = [x for v in by_sess.values() for x in v]
            for h in complement(ev_lo, ev_hi, [[a, b] for a, b, st in spans if st == "connected"]):
                if h[1] <= lo_d or h[0] >= hi_d or unseen(h):
                    continue
                if (h[1] >= ev_hi or h[1] > last_file) and now < hi_d + 8 * 3600:
                    per_hour[hours[-1]]["pending"] = True        # its end (resumption) is not evidenced yet
                    continue
                st = hole_states(spans, h[0], h[1])
                who = waiver_ws(h, by_sess, rs, back)
                kind = "planned_restart" if who else \
                    "reconnect" if st == {"disconnected"} and h[1] - h[0] <= tol and h[1] < min(ev_hi, last_file) \
                    else None
                item = {"feed": feed, "span": [round(h[0], 3), round(h[1], 3)], "s": round(h[1] - h[0], 3),
                        "states": sorted(st), **({"class": kind} if kind else {}),
                        **({"restart_of": who} if who else {})}
                if kind:
                    note(f"{ns}/{feed}", kind, h)
                place(h, item, kind is None)
        for w, (slug, H) in sorted(windows_ok.items()):  # market feeds over each verified window
            feed = MARKET_PREFIX[ns] + slug
            by_sess = timeline_by_session([covs.get(H)], feed, life)
            spans = [x for v in by_sess.values() for x in v]
            for h in complement(w, w + 900, [[a, b] for a, b, st in spans if st == "connected"]):
                st = hole_states(spans, h[0], h[1])
                who = waiver_ws(h, by_sess, rs, back)
                if who:
                    kind = "planned_restart"
                elif st == {"disconnected"} and h[1] - h[0] <= tol and h[1] < w + 900:
                    kind = "reconnect"
                elif "unknown" in st and "no_evidence" not in st and h[1] >= w + 900 and h[1] - h[0] <= tol \
                        and intact.get(H):
                    kind = "terminal_unknown_exposure"
                else:
                    kind = None
                item = {"feed": feed, "window": w, "span": [round(h[0], 3), round(h[1], 3)],
                        "s": round(h[1] - h[0], 3), "states": sorted(st), **({"class": kind} if kind else {}),
                        **({"restart_of": who} if who else {})}
                if kind:
                    note(f"{ns}/market", kind, h)
                per_hour[H]["bad" if kind is None else "exposure"].append(item)
                affected.add(w)
        for feed in ACQ_FEEDS[ns]:                       # acquisition feeds across hour files
            maxgap = gaps[feed]
            by_sess = attempts_by_session(all_covs, feed)
            pts = sorted({t for v in by_sess.values() for t in v})
            edges = ([ev_lo] if not pts or pts[0] > ev_lo else []) + pts
            end = min(ev_hi, last_file)
            for x, y in zip(edges, edges[1:] + [end]):
                if y - x <= maxgap or y <= lo_d or x >= hi_d or unseen([x, y]):
                    continue
                if y >= end and now < hi_d + 8 * 3600:
                    per_hour[hours[-1]]["pending"] = True
                    continue
                who = waiver_acq([x, y], by_sess, rs, acq_bounds[feed])
                item = {"feed": feed, "span": [round(x, 3), round(y, 3)], "s": round(y - x, 3),
                        **({"class": "planned_restart", "restart_of": who} if who else {})}
                if who:
                    note(f"{ns}/{feed}", "planned_restart", [x, y])
                place([x, y], item, who is None)
        for H in hours:
            v = per_hour[H]
            st = "fail" if v["bad"] else "pending" if v["pending"] else "pass"
            detail[f"{ns}/{H}"] = {"status": st, "uncovered": v["bad"], "exposure": v["exposure"]}
            statuses.append(st)
    return result(worst(*statuses) if statuses else "pending", "recorder_or_data",
                  {"hours": detail, "exposure_by_feed": exposure, "affected_windows": sorted(affected)}, evidence)


# ---------------------------------------------------------------- stops
def check_stops(p: Paths, decl: dict, D: str, now: float) -> dict:
    t0, t1 = day_t(D), day_t(D) + DAY
    bad, ok, evidence = [], [], []
    windows = {u: [] for u in UNIT_OF.values()}
    for ns in ("dev", "second"):
        for r in restarts(p, ns):
            evidence.append(r["gate"])
            if r["stopped_t"] is None or not t0 <= r["stopped_t"] < t1:
                continue
            if r["pass"] and r["planned"]:
                ok.append(r)
                windows[UNIT_OF[ns]].append((r["stop_command_t"], r["new_start_t"] + 120))
            else:
                bad.append({**r, "why": "G failed" if not r["pass"] else "not a planned restart (#182 R2)"})
        for f in globbed(p.stops / ns, "lifecycle_*.json"):
            rec = jload(f, {}) or {}
            if t0 <= rec.get("t", 0) < t1:
                bad.append({"why": "an observed lifecycle without a session", "record": ev(f)})
    pend = jload(p.stopev / "pending.json", {}) or {}
    inactive = []
    sf = p.samples / f"samples_{D}.jsonl"
    evidence.append(ev(sf))
    for s in jsonl(sf):
        for u, v in (s.get("units") or {}).items():
            if v.get("active") != "active" and not any(a <= s["t"] <= b for a, b in windows.get(u, [])):
                inactive.append({"t": s["t"], "unit": u, "active": v.get("active")})
    if inactive:
        bad.append({"why": "a unit not active outside its own planned restart", "samples": inactive[:20],
                    "n": len(inactive)})
    st = "fail" if bad else "pending" if pend or now < t1 + 3600 else "pass"
    return result(st, "recorder_or_data", {"bad": bad, "planned": ok, "queued": sorted(pend)}, evidence)


# ---------------------------------------------------------------- seals and index
def check_seals(p: Paths, D: str, now: float) -> dict:
    out, sts, evidence = {}, [], []
    due = day_t(D) + DAY + 3600
    for ns in ("dev", "second"):
        f = p.seals / ns / f"{D}.json"
        s = jload(f)
        evidence.append(ev(f))
        st = "pending" if s is None and now < due else "fail" if s is None else \
            "pass" if s.get("status") == "complete" else "fail"
        out[ns] = {"status": st, "seal_status": (s or {}).get("status")}
        sts.append(st)
    return result(worst(*sts), "quality_tool", out, evidence)


def check_index(p: Paths, decl: dict, D: str, now: float) -> dict:
    bad, sts, evidence = [], [], []
    for ns, stream in (("dev", "pm"), ("second", "pmb")):
        f = p.seals / ns / f"{D}.json"
        s = jload(f)
        if s is None:
            sts.append("pending")
            continue
        evidence.append(ev(f))
        sealed = s.get("sealed_at") or 0
        for sid, v in (s.get("sessions") or {}).items():
            for c in v.get("chunks") or []:
                if c.get("stream") != stream:
                    continue
                name = f"{stream}_{c['hour']}_{int(c['part']):03d}.json"
                led = jload(p.mindex / ".ledger" / ns / f"session_{sid}" / name)
                ent = jload(p.mindex / ns / f"session_{sid}" / name)
                if led and led.get("state") == "written" and ent and ent.get("status") == "ok":
                    t = utc(ent.get("indexed_utc"))
                    if t is None or t > sealed + DAY:
                        bad.append({"chunk": f"{ns}/{sid}/{name}", "why": "indexed after the seal + 24 h"})
                elif now < sealed + DAY:
                    sts.append("pending")
                else:
                    bad.append({"chunk": f"{ns}/{sid}/{name}", "why": "not indexed ok within 24 h of the seal"})
    known = decl["criteria"]["mindex_known_attention"]
    t0 = day_t(D)
    snaps = globbed(p.samples / "mindex_status", "status_*.json")
    before = [f for f in snaps if f.name < f"status_{D}T"]
    in_force = before[-1:] + [f for f in snaps if f.name.startswith(f"status_{D}T")]   # carried forward (#182 R4)
    if not in_force and now >= t0 + DAY:
        bad.append({"why": "no m-index status snapshot in force during the day"})
    new = []
    for f in in_force:
        evidence.append(ev(f))
        for x in (jload(f, {}) or {}).get("needs_attention") or []:
            k = {"manifest": x.get("manifest"), "reason": x.get("reason")}
            if k not in known and k not in new:
                new.append(k)
    if new:
        bad.append({"why": "m-index attention items beyond the declared ones", "items": new})
    return result("fail" if bad else worst(*sts) if sts else "pass", "quality_tool",
                  {"bad": bad[:50], "n_bad": len(bad)}, evidence)


# ---------------------------------------------------------------- uploads
def sync_run(lines: list, day: str) -> list:
    run_lines, inrun = [], False
    for ln in lines:
        if ln.startswith(f"[{day} ") and "rv4raw sync START" in ln:
            inrun, run_lines = True, [ln]
        elif inrun:
            run_lines.append(ln)
            if re.search(r"rv4raw sync (DONE|ABORTED|SKIPPED)", ln):
                inrun = False
    return run_lines


def check_uploads(p: Paths, D: str, now: float) -> dict:
    nxt = time.strftime("%Y-%m-%d", time.gmtime(day_t(D) + DAY))
    evidence, run_lines = [], []
    for f in [p.sync_log] + globbed(p.samples / "daily", "*/sync_rv4raw.log"):
        data = read_bytes(f)
        if data is None:
            continue
        rl = sync_run(data.decode(errors="replace").splitlines(), nxt)
        if rl:
            run_lines = rl
            evidence.append(ev(f))
            break
    md5 = [m.groups() for m in (re.search(r"missing on Drive (\d+), different (\d+) \(rclone check exit (\d+)\)", x)
                                for x in run_lines) if m]
    done = any("rv4raw sync DONE" in x for x in run_lines)
    due = day_t(D) + DAY + 3 * 3600
    if not run_lines:
        sync = "pending" if now < due else "fail"
    else:
        sync = "pass" if done and len(md5) == 2 and all(g == ("0", "0", "0") for g in md5) else \
            "pending" if not done and now < due else "fail"
    s3, s3st = None, "pending" if now < due + 3600 else "fail"
    t1 = day_t(D) + DAY
    seen = {}
    for f in globbed(p.stage3, "remote_rebuild_*.json") + globbed(p.samples / "daily", "*/stage3/*.json"):
        seen.setdefault(f.name, f)
    for name, f in sorted(seen.items()):
        r = jload(f, {}) or {}
        if isinstance(r.get("supervised_at"), (int, float)) and t1 <= r["supervised_at"] < t1 + DAY:
            s3 = {"file": name, "result": r.get("result")}
            s3st = "pass" if r.get("result") == "pass" else "fail"
            evidence.append(ev(f))
    return result(worst(sync, s3st), "quality_tool", {"sync": {"status": sync, "lines": run_lines[-6:]},
                                                      "stage3": {"status": s3st, "result": s3}}, evidence)


# ---------------------------------------------------------------- pipeline (F3a)
def decisions(p: Paths) -> tuple:
    """Every decision record from the live files and every saved copy, deduplicated (#182 R4), and the files."""
    files = [p.seg / "decisions.jsonl", p.seg / "decisions.1.jsonl"]
    for d in globbed(p.samples / "daily", "*"):
        files += [d / "decisions.jsonl", d / "decisions.1.jsonl"]
    seen, out, used = set(), [], []
    for f in files:
        rows = jsonl(f)
        if rows:
            used.append(ev(f))
        for r in rows:
            k = json.dumps(r, sort_keys=True)
            if k not in seen:
                seen.add(k)
                out.append(r)
    return out, used


def check_pipeline(p: Paths, decl: dict, D: str, now: float) -> dict:
    f3 = decl["criteria"]["f3"]
    bad, sts, stats = [], [], {"session_hours": 0, "assessed": 0}
    dec, evidence = decisions(p)
    written = {}
    for r in dec:
        t = utc(r.get("utc"))
        if r.get("stage") == "result" and t is not None:
            k = (r.get("session"), r.get("hour"))
            written[k] = min(written.get(k, t), t)
    g10_off = read_bytes(p.seg / "G10_OFF") is not None
    spans_dev = session_spans(p, "dev", now)
    for H in hours_of(decl, D):
        lo, end = hour_t(H), hour_t(H) + 3600
        for s, (a, b, _) in sorted(spans_dev.items()):
            if min(b, end) - max(a, lo) < MIN_OVERLAP_S:
                continue
            sid = s[len("session_"):]
            stats["session_hours"] += 1
            rf = p.seg / s / f"segments_{sid}_{H}.json"
            res, wt = jload(rf), written.get((sid, H))
            deadline = end + f3["assessed_by_s_after_hour_end"]
            if res is None or wt is None:
                if now < deadline:
                    sts.append("pending")
                else:
                    bad.append({"session_hour": f"{sid}/{H}", "why": "no segments result by the deadline"})
                continue
            evidence.append(ev(rf))
            g, ws, why = res.get("g10") or {}, res.get("windows") or [], []
            if wt > deadline:
                why.append("written after the hour end + 20 h")
            if len(ws) != 4 or any(w.get("status") != "validated" for w in ws):
                why.append("not every window validated")
            if g.get("status") != "evidence used" or g.get("off_reason") or g10_off:
                why.append(f"g10 {g.get('status')!r}")
            if why:
                bad.append({"session_hour": f"{sid}/{H}", "why": why})
            else:
                stats["assessed"] += 1
        first = None
        for lf in globbed(p.labels, f"eligibility_{H}_v*.json*"):
            d = jload(lf) or {}
            if d.get("version") == 1:
                first = d.get("made_at")
                evidence.append(ev(lf))
        if first is None:
            (sts.append("pending") if now < end + f3["label_by_s_after_hour_end"] else
             bad.append({"hour": H, "why": "no label by the hour end + 28 h"}))
        elif first > end + f3["label_by_s_after_hour_end"]:
            bad.append({"hour": H, "why": "label v1 after the hour end + 28 h"})
        w = min((lo + 900 * k for k in range(4)), key=lambda x: hashlib.sha256(str(x).encode()).hexdigest())
        cf = p.chain / f"pm_chain_{w}.json"
        rep = jload(cf)
        cdl = w + 900 + f3["chain_by_s_after_window_end"]
        if rep is None:
            (sts.append("pending") if now < cdl else bad.append({"window": w, "why": "no chain result"}))
        else:
            evidence.append(ev(cf))
            if not isinstance(rep.get("checked_at"), (int, float)) or rep["checked_at"] > cdl:
                bad.append({"window": w, "why": "chain result late or expired"})
    # union: every hour of every CLOSED session intersecting D, from the manifests (#182 R5)
    hours_d = set(hours_of(decl, D))
    for s, (a, b, closed) in sorted(spans_dev.items()):
        if not closed:
            continue
        sid = s[len("session_"):]
        due = b + f3["union_by_s_after_session_close"]
        hs = [hname(t) for t in range(int(a - a % 3600), int(b), 3600) if hname(t) in hours_d]
        for H in hs:
            vs = sorted(((int(m.group(1)), f) for f in (p.union / s).glob(f"union_{sid}_{H}_v*.json")
                         if (m := re.search(r"_v(\d+)\.json$", f.name))))
            prev, good = None, False
            if not vs:
                absent(p.union / s / f"union_{sid}_{H}_v*.json")
            for k, f in vs:
                u = jload(f, {}) or {}
                evidence.append(ev(f))
                if prev is not None and prev.get("dependency_digest") == u.get("dependency_digest"):
                    bad.append({"union": f.name, "why": "republished with an unchanged dependency digest (F1)"})
                prev = u
                if (u.get("main_session") or {}).get("state") == "complete" and utc(u.get("made_utc")) is not None \
                        and utc(u.get("made_utc")) <= due:
                    good = True
            if not good:
                (sts.append("pending") if now < due else
                 bad.append({"session_hour": f"{sid}/{H}", "why": "no complete union result by the close + 24 h"
                             + ("" if vs else " (no union file)")}))
    # OOM kills, from the sampler's verified daily journal (#182 R4)
    dd = p.samples / "daily" / D
    if read_bytes(dd / "done") is None:
        sts.append("pending") if now < day_t(D) + 3 * DAY else \
            bad.append({"why": "no verified daily journal snapshot (collection failed or missing)"})
    else:
        evidence.append(ev(dd / "journal.jsonl"))
        for r in jsonl(dd / "journal.jsonl"):
            msg, unit = str(r.get("MESSAGE") or ""), str(r.get("UNIT") or r.get("_SYSTEMD_UNIT") or "")
            if ("Failed with result 'oom-kill'" in msg and PIPELINE_UNITS.match(unit)) or \
                    ("oom-kill:" in msg and re.search(r"(rv4-seg-|rv4-g10-|run-r[0-9a-f]+\.scope)", msg)):
                bad.append({"why": "an OOM kill of a pipeline scope", "message": msg[:200], "unit": unit})
    t0, t1 = day_t(D), day_t(D) + DAY
    for r in dec:
        t = utc(r.get("utc"))
        if t is not None and t0 <= t < t1 and "cap_mib" in r and r.get("stage") in ("g10", "segments", "result"):
            if r.get("peak_mib") is None and r.get("stage") == "result":
                continue                                    # no segments stage ran for this result
            if not isinstance(r.get("peak_mib"), int) or r["peak_mib"] >= r["cap_mib"]:
                bad.append({"why": "peak not below its cap, or unknown", "attempt": r.get("attempt"),
                            "stage": r.get("stage"), "peak_mib": r.get("peak_mib"), "cap_mib": r.get("cap_mib")})
    return result("fail" if bad else worst(*sts) if sts else "pass", "quality_tool",
                  {"bad": bad[:80], "n_bad": len(bad), "stats": stats}, evidence)


# ---------------------------------------------------------------- resources, identity, health
def check_resources(p: Paths, decl: dict, D: str, now: float) -> dict:
    c = decl["criteria"]["resources"]
    t0, t1 = day_t(D), day_t(D) + DAY
    fp = p.samples / f"samples_{time.strftime('%Y%m%d', time.gmtime(t0 - DAY))}.jsonl"
    fc = p.samples / f"samples_{D}.jsonl"
    s = sorted(jsonl(fp) + jsonl(fc), key=lambda x: x["t"])
    day = [x for x in s if t0 <= x["t"] < t1]
    evidence = [ev(fp), ev(fc)]
    if not day:
        return result("pending" if now < t1 else "fail", "quality_tool", {"why": "no samples"}, evidence)
    bad = []
    gaps = [(a["t"], b["t"]) for a, b in zip(day, day[1:]) if b["t"] - a["t"] > 600]
    if day[0]["t"] - t0 > 600 or (now >= t1 and t1 - day[-1]["t"] > 600):
        gaps.append(("edge", None))
    if gaps:
        bad.append({"why": "sampling gaps over 10 min", "gaps": gaps[:20]})
    mins = {"hours_to_aux_guard": None, "mem_available_mib": None, "main_headroom_mib": None}
    for x in day:
        win = [y for y in s if x["t"] - DAY <= y["t"] <= x["t"]]
        peak, j = 0.0, 0
        for i in range(len(win)):
            while win[i]["t"] - win[j]["t"] > 3600:
                j += 1
            if win[i]["t"] - win[j]["t"] >= 1800:
                peak = max(peak, (win[j]["free_b"] - win[i]["free_b"]) * 3600 / (win[i]["t"] - win[j]["t"]))
        hrs = float("inf") if peak <= 0 else (x["free_b"] - c["aux_guard_b"]) / peak
        hr = (x.get("units") or {}).get("recorder_v4") or {}
        for k, v in (("hours_to_aux_guard", hrs), ("mem_available_mib", x.get("mem_available_mib")),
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
    return result(st, "quality_tool", {"bad": bad, "minima": mins, "samples": len(day)}, evidence)


def classify_member(name: str) -> str:
    if RECORDER_ITEMS.match(name):
        return "recorder_unit_capture"
    if RETENTION_ITEMS.match(name):
        return "retention"
    if QUALITY_ITEMS.match(name):
        return "quality_tool"
    return "unclassified"


def check_identity(p: Paths, decl: dict, D: str, now: float) -> dict:
    """#182 R6: the inventory delta decides; only a reviewed quality-tool-only change may continue."""
    want, items0 = decl["configuration"]["identity"], decl["configuration"]["items"]
    dispositions = jload(p.soak / "deviations.json", {}) or {}
    t1 = day_t(D) + DAY
    files = globbed(p.identity, f"identity_{D}T*.json")
    snaps = [(f, jload(f, {}) or {}) for f in files]
    dev, fatal, undisposed = [], [], []
    for f, s in snaps:
        if s.get("identity") == want:
            continue
        items = s.get("items") or {}
        changed = sorted(k for k in set(items) | set(items0) if items.get(k) != items0.get(k))
        classes = sorted({classify_member(k) for k in changed}) or ["unexplained"]
        rec = {"t": s.get("t"), "identity": s.get("identity"), "changed": changed, "classes": classes,
               "snapshot": ev(f)}
        dev.append(rec)
        if classes != ["quality_tool"]:
            fatal.append(rec)
            continue
        d = dispositions.get(s.get("identity"))
        if not (isinstance(d, dict) and d.get("disposition") == "quality_tool_reviewed"
                and isinstance(d.get("review"), str) and d["review"].strip()):
            undisposed.append(rec)
    if not snaps and now >= t1:
        return result("fail", "quality_tool", {"why": "no identity snapshot of the day"})
    st = "fail" if fatal or undisposed else "pending" if now < t1 else "pass"
    return result(st, "recorder_or_data" if fatal else "quality_tool",
                  {"deviations": dev, "fatal": fatal, "undisposed": undisposed, "snapshots": len(snaps)},
                  [ev(f) for f in files] + [ev(p.soak / "deviations.json")])


def check_health(p: Paths, decl: dict, D: str, now: float) -> dict:
    allow = {a["warning"] for a in decl["criteria"]["service_check_allowed_warnings"]}
    t0, t1 = day_t(D), day_t(D) + DAY
    files = [p.health / "service_check.jsonl"] + globbed(p.samples / "daily", "*/service_check.jsonl")
    recs = {}
    for f in files:
        for r in jsonl(f):
            if t0 <= r.get("t", 0) < t1:
                recs.setdefault(r["t"], r)
    bad = [{"t": t, "warning": w[:240]} for t, r in sorted(recs.items()) for w in r.get("warnings") or []
           if w not in allow]
    if not recs:
        return result("pending" if now < t1 + 3600 else "fail", "quality_tool", {"why": "no service_check record"})
    return result("fail" if bad else "pending" if now < t1 else "pass", "quality_tool",
                  {"bad": bad[:40], "n_bad": len(bad), "records": len(recs)}, [ev(f) for f in files])


# ---------------------------------------------------------------- the day
def check_day(p: Paths, decl: dict, D: str, now: float, decl_sha: Optional[str] = None) -> dict:
    checks = {"capture": lambda: check_capture(p, decl, D, now), "stops": lambda: check_stops(p, decl, D, now),
              "seals": lambda: check_seals(p, D, now), "index": lambda: check_index(p, decl, D, now),
              "uploads": lambda: check_uploads(p, D, now), "pipeline": lambda: check_pipeline(p, decl, D, now),
              "resources": lambda: check_resources(p, decl, D, now),
              "identity": lambda: check_identity(p, decl, D, now), "health": lambda: check_health(p, decl, D, now)}
    crit = {}
    for k, fn in checks.items():
        with reads() as r:
            v = fn()
        v["evidence"] = r.evidence()            # every input read, by the bytes consumed (#182r1 R2)
        crit[k] = v
    out_f = p.soak / f"day_{D}.json"
    old = (jload(out_f, {}) or {}).get("criteria") or {}
    for k, v in crit.items():                                   # failures are never lost or turned into a pass
        o = old.get(k) or {}
        hist = list(o.get("history") or [])
        if o.get("status") == "fail":
            hist.append({x: o.get(x) for x in ("status", "class", "detail", "evidence", "checked_at")})
        v["checked_at"] = now
        if hist:
            v["history"] = hist
            if v["status"] != "fail":
                v["later_status"], v["status"], v["class"] = v["status"], "fail", hist[-1]["class"]
                v["note"] = "failed earlier; a failure is never later turned into a pass"
            if any(h.get("class") == "recorder_or_data" for h in hist):
                v["class"] = "recorder_or_data"             # an earlier fatal failure stays fatal (#182r1 note)
    s5 = sorted(k for k, v in crit.items() if v["status"] == "fail" and v["class"] == "recorder_or_data")
    doc = {"tool": "soak_check.py", "day": D, "t0": decl["t0"], "declaration_sha256": decl_sha, "checked_at": now,
           "criteria": crit, "status": worst(*(v["status"] for v in crit.values())),
           "s5": {"recorder_or_data_faults": s5,
                  "decision": "the soak FAILS (declare again after the fix)" if s5 else "continue"}}
    p.soak.mkdir(parents=True, exist_ok=True)
    data = json.dumps(doc, indent=1, sort_keys=True, default=str) + "\n"
    tmp = out_f.with_name("." + out_f.name + ".tmp")
    tmp.write_text(data)
    os.replace(tmp, out_f)
    if p.health.is_dir():
        (p.health / f"soak_{out_f.name}").write_text(data)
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
        decls = globbed(p.soak, "soak_declaration_*.json")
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
    sha = ev(Path(a.declaration))["sha256"]
    t = now()
    days = sorted({h[:8] for h in decl["expected"]["hours"]["dev"]})
    for D in ([a.day] if a.day else [d for d in days if day_t(d) <= t]):
        doc = check_day(p, decl, D, t, sha)
        print(f"{D}: {doc['status']} "
              f"{ {k: v['status'] for k, v in doc['criteria'].items()} } S5: {doc['s5']['decision']}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # noqa: BLE001
        print(f"soak_check: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
