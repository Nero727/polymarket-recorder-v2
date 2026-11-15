"""soak_declare.py -- the declaration of the prospective seven-day soak (DESIGN_SOAK.md E1; #176 R1/R2, #177 Q2).

Start conditions, each checked and recorded with its value; the declaration is written only when every one passes:
  e0_done          (#182 R7) E0 verified and nothing undone, observed under aux_mem_watch's lock: done, no
                   rolled_back.ok, every rollback attempt resolved as stopping nothing, /home/ubuntu/rv4 at rev 7,
                   and the live main session's manifest naming the rev 7 code;
  l_running        L's newest lifecycle record at most 3700 s old, its cron line present;
  sampler_running  soak_sampler's newest sample at most 180 s old;
  resize           A approved: RZ's record present; otherwise the recorded operator decision (declined/undecided);
  drive_capacity   (#176 R1) Drive free >= 9 x the measured daily upload + 20 GiB.  The daily upload is the largest
                   sum of gz_bytes over both namespaces' day seals of the last 7 sealed days;
  disk_margin      (S3, amended at #186) the free space projected to the next nightly low (00:35 UTC), consuming
                   the recorders' largest daily write of the last 7 sealed days plus the legacy log's daily size and
                   then the largest 1-h fall of the last 24 h of samples, stays >= the aux guard (6.0 GB) + 2 GB;
  memory           the newest sample's MemAvailable >= 300 MiB;
  recorders        both units active;
  mindex           no m-index attention item beyond the declared known ones (the 10-24 absent second seal);
  readiness_179    the four #179 files installed at their pins (segments_unit.py with the G10 race fix and #183);
  g10_on           (#182r1) no G10_OFF: F3(a) needs G10 in use from the first hour.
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
            "rv4_research.py": "62902e839ae017f3d686d90a1dc68ce34866ddd0be00dc3018d216787aa4d935",   # #190
            "eligibility.py": "92aee5b20cbcdd37713f0b7e3400867c29ee7d61e4e06b4e2b75c2d4b7356977",    # #190, r3
            "service_check.py": "8031974b30a8069097d496e10d0fad35c27dc864474a4af8dbe0165ea1a21ec3",  # #190
            "rv4_summary.py": "be31dd8914d685fd0f0344e076585f732de403886c72d811ccd97df00bc7fc06",
            "segments_unit.py": "0462b72078f23abf53dea5944bd451eb459fb35599548e836595844e4da984a6"}  # + #183/#185/#188r2
G10_OFF = Q / "segments" / "G10_OFF"
USES = {"book_m": ["UP", "DN"], "trades_tape_main": ["UP", "DN"],     # #190 (QMS #189 Q2): trades_tape_union is
        "binance_trades": [None]}                                       # outside the certified scope
ACQ_MAX_GAP_S = {"BOOK": 30, "clob": 120, "clob_markets": 120, "gamma": 120, "ledger": 960}
CRITERIA = {
    "feeds": {"dev": {"pm": "PM:<market of each registered window>", "spot": ["BIN", "BIN_TRADE", "CB"],
                      "ref": ["POLYBOLT"], "book": ["BOOK"], "meta": ["clob", "clob_markets", "gamma"],
                      "outcome": ["ledger"], "ctrl": "the session's sink span"},
              "second": {"pmb": "PMB:<market of each registered window>", "spot": ["BIN_TRADE"],
                         "ctrl": "the session's sink span"}},
    "websocket_feeds_available_state": "connected (coverage timeline)",
    "acquisition_max_gap_s": ACQ_MAX_GAP_S,
    "acquisition_gap_basis": "40 coverage hours 2026-10-30..11-01: max gaps BOOK 15.1 s, clob/clob_markets/gamma "
                             "<= 69.8 s, ledger 843.3 s",
    "restart_waiver": {
        "initial_epoch_within_s": 120,
        "acquisition_bounds_s": {f: {"old_attempt_before_issue": g, "new_attempt_after_new_start": max(120, g)}
                                 for f, g in ACQ_MAX_GAP_S.items()},
        "bound_to": "an evidenced planned restart (an operation record: mode restart, stop_issued and started with "
                    "exit 0, a new session and its start reference; or aux_mem_watch's planned record with exit 0 and "
                    "its resolved record naming the same old session and the new one), exactly one per old session, "
                    "whose old session passed G.  The issue record I is E3's stop_issued stage time or aux_mem_watch's "
                    "fsynced intent_t (#190, QMS #189 Q3; none: no waiver; never the journal's \"Stopping\" time, "
                    "which is kept as an observation only).  A websocket or market span starts between I and the "
                    "old session's stop, exactly where an OLD-session connected span ends, and ends between the new "
                    "lifecycle's start and initial_epoch_within_s after it, exactly where a NEW-session connected span "
                    "starts.  An acquisition gap runs from an OLD-session attempt no earlier than "
                    "acquisition_bounds_s.old_attempt_before_issue before I (and no later than "
                    "the old session's stop) to a NEW-session attempt between the new lifecycle's start and "
                    "acquisition_bounds_s.new_attempt_after_new_start after it (the larger of 120 s and the feed's "
                    "maximum gap)"},
    "exposure_tolerance_s": 30,
    "capture_classes": {
        "reconnect": "a maximal uncovered span of a websocket feed wholly `disconnected` in the timelines, <= 30 s, "
                     "with evidenced resumption (#182d P1)",
        "terminal_unknown_exposure": "a market feed's span with `unknown` evidence and no part without evidence, "
                                     "ending at its verified window's end W+900, <= 30 s, the hour's structure intact "
                                     "(#182d P2(b); geometry does not prove retirement)",
        "planned_restart": "the restart waiver above",
        "fault": "anything else, including no_evidence spans, unresumed disconnects, missing or ambiguous windows "
                 "and sessions without coverage"},
    "f3": {"assessed_by_s_after_hour_end": 72000, "label_by_s_after_hour_end": 100800,
           "chain_by_s_after_window_end": 72000,     # union_by_s_after_session_close: removed (#190)
           "window_rule": "each of the four windows W of every declared dev hour, enumerated independently: validated "
                          "in the result of a session whose lifetime contains [W - 180, W + 930]; else exempt only "
                          "through a planned main restart (validation_exemption); else pending until the hour end + "
                          "20 h, then failed.  Every dev session-hour with >= 60 s of overlap keeps its result, "
                          "deadline, G10 and G10_OFF obligations, also when its windows are all exempt (#184r1)",
           "validation_exemption": {
               "view_interval_s": [-180, 930], "warmup_max_s": 1020, "determining_tolerance_s": 2,
               "reasons": ["not reported by segments", "not inside the view"],
               "causes": {"straddle": "the gated planned main restart's adjacent old/new transition cuts [W - 180, "
                                      "W + 930] and no session's lifetime contains it",
                          "warm-up": "the new session's lifetime contains it, its view has finite t_lo <= t_hi, "
                                     "0 <= t_lo - its anchor_wall <= warmup_max_s, W - 180 < t_lo, W + 930 <= t_hi, "
                                     "the row unvalidated for an allowed reason (or absent), and a feed whose first "
                                     "evidence is t_lo within determining_tolerance_s"},
               "limits": "a validation-exposure allowance only: the per-feed capture and restart bounds stay binding; "
                         "exempt windows stay in the denominators as planned_restart validation exposure"},
           "working_set": {
               "metric": "ws_proxy_v1",
               "definition": "the largest anon + kernel + shmem of the stage scope's memory.stat over polls every 2 s "
                             "(a sampled non-cache working-set proxy; kernel includes reclaimable memory; a spike "
                             "between polls is not seen); memory.peak stays recorded as cache-inclusive",
               "rule": "every g10 or segments attempt record of the day carries the evidence of its OWN launch (the "
                       "attempt's scope): >= 1 valid sample, max_b >= 0, cap_b equal to caps_in_force_mib in exact "
                       "bytes, sample times ordered inside [record - max_stage_s - 600 s, record + 60 s], and max_b < "
                       "cap_b; an explicit no-launch record (with its reason) is exempt; a missing, malformed, foreign "
                       "or legacy record fails.  Every launch record (written before its stage starts; no record, no "
                       "launch) needs a terminal record of its scope; a scope-alive record alone fails (#183, #185 R4)",
               "max_stage_s": {"segments": 2400, "g10": 3000}},                 # g10 1800 -> 3000 (#188 R2)
           "caps_in_force_mib": {"segments": 600, "g10": 800},
           "cpu_quota_pct": {"g10": 100, "segments": 100, "eligibility": 50, "summary": 50},  # #188; union retired #190
           "oom_scopes": ["rv4-seg-", "rv4-g10-", "rv4-union-", "rv4-elig-", "rv4-summ-", "run-r"],
           "zero_pipeline_oom_kills": "counted once per scope from the verified daily journal (unit results and "
                                      "kernel OOM records) and the launches' memory.events; zero OBSERVED kills, "
                                      "not a proof that no spike reached a cap",
           "runtime_limit_stops": "recorded and counted; non-blocking when the work still meets its deadlines",
           "capacity_claim_scope": "the measured workload, configuration (instance type and caps in force) and "
                                   "interval only; sampled observations, no proven maximum or guaranteed headroom"},
    "resources": {"min_free_above_aux_guard_b": 2_000_000_000, "min_mem_available_mib": 300,
                  "min_main_headroom_mib": 40, "aux_guard_b": AUX_GUARD_B, "sampling": "soak_sampler.py, every minute",
                  "disk_rule": "every minute sample of the day keeps free space >= the aux guard + "
                               "min_free_above_aux_guard_b; the nightly push and cleanup are the reserve, and a "
                               "missed nightly sync fails the uploads criterion (#186; operator, 2026-11-04)"},
    "service_check_allowed_warnings": [
        {"warning": "m-index: 1 record(s) need attention", "why": "the known 10-24 absent second seal"},
        {"warning": "expected_not_active: trades_sidecar.service",
         "why": "the operator retired trades_sidecar on 2026-11-01; service_check.py's EXPECTED still lists it"}],
    "mindex_known_attention": KNOWN_ATTENTION,
    "certified_scope": {                                          # #190 (QMS #189 Q2)
        "uses": ["book_m", "trades_tape_main", "binance_trades"],
        "excluded": {"trades_tape_union": "outside the certified scope (QMS #189 Q2); its producer "
                                          "union_windows_hourly.sh is retired from the ubuntu crontab (#190); "
                                          "label format 4 keeps the record as an uncertified use, which never "
                                          "decides another use"},
        "trades_tape_main_chain_rule": "label rule r3 (#190, operator 2026-11-15): a sampled window whose main "
                                       "certain misses are > 0 and <= 1% of its core groups stays eligible as "
                                       "checked_misses_within_1pct_main, with the counts disclosed per item; "
                                       "more than 1%, or INCONCLUSIVE with certain misses, fails"},
}
E4_RULE = ("per use and soak day 4-7: the eligible item with the lowest sha256(f'{window_ts}:{leg}') among that day's "
           "eligible items in the final labels; exported from the box and from a Drive-only restored copy with the "
           "same universe (the window) and use; both conforming and nonempty, with equal selection identities, chain "
           "disclosure files and digests, item and event counts and event-file sha256; at least one passing sample "
           "per use over days 4-7.  Inside the interval (QMS #189 Q4): one manual Drive-only restore of one "
           "soak day per namespace with the existing restore machinery (restore_test.sh / restore_test.py, "
           "unchanged retention members), recorded")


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


LEGACY_DIR = Path("/var/lib/polybot_recorder/raw_v4")


LEGACY_MIN_OBS_S = 7200


def first_t(f: Path) -> Optional[float]:
    """The wall time `t` of a legacy file's first record, or None."""
    try:
        with open(f, "rb") as fh:
            t = json.loads(fh.readline()).get("t")
    except (OSError, ValueError, AttributeError):
        return None
    return t if isinstance(t, (int, float)) else None


def legacy_day_b(d: Path = LEGACY_DIR, now: Optional[float] = None) -> Optional[int]:
    """The legacy log's daily size (#186r1 R1): today's uncompressed day files of every session, summed, over the time
    they cover (from the earliest first record to now), scaled to a whole day; at least LEGACY_MIN_OBS_S of that
    observation is required.  Older uncompressed day files, summed per day, can only raise the estimate.  None (an
    unknown, which fails the start condition) without a sufficient observation of today."""
    now = time.time() if now is None else now
    today = time.strftime("%Y%m%d", time.gmtime(now))
    by_day: dict = {}
    starts = []
    for f in d.glob("recorder_*_*.jsonl"):
        day = f.name.rsplit("_", 1)[-1][:-len(".jsonl")]
        try:
            by_day[day] = by_day.get(day, 0) + f.stat().st_size
        except OSError:
            return None
        if day == today:
            starts.append(first_t(f))
    if today not in by_day or not starts or None in starts or now - min(starts) < LEGACY_MIN_OBS_S:
        return None
    est = int(by_day[today] * 86400 / (now - min(starts)))
    return max([est] + [b for k, b in by_day.items() if k != today])


def disk_margin(samples: list, now: float, daily_write_b: Optional[int], legacy_b: Optional[int],
                margin_b: int) -> dict:
    """S3, as amended at #186 (the operator, 2026-11-04: "just make sure the disk doesn't run full; that's why we
    have the G Drive"; the nightly push and cleanup are the reserve).  The free space projected to the next nightly
    low (00:35 UTC) consumes the recorders' largest daily write of the last 7 sealed days (both namespaces' gz_bytes)
    plus the legacy log's daily size, at their mean rate, and then the largest fall of free space within any hour of
    the last 24 h of samples (the pipeline's temporary files); it must stay at least margin_b above the aux guard.
    (The #180 rule, 24 h at the peak hourly fall, extrapolated those temporary bursts over a day.)"""
    s = sorted((x["t"], x["free_b"]) for x in samples if now - 86400 <= x.get("t", 0) <= now)
    if len(s) < 120:
        return {"ok": False, "why": f"only {len(s)} samples in the last 24 h"}
    if daily_write_b is None or legacy_b is None:
        return {"ok": False, "why": "the daily write or the legacy log's size is unknown",
                "daily_write_b": daily_write_b, "legacy_day_b": legacy_b}
    burst, j = 0, 0
    for i in range(len(s)):
        while s[i][0] - s[j][0] > 3600:
            j += 1
        burst = max(burst, max(f for _, f in s[j:i + 1]) - s[i][1])
    day0 = now - now % 86400
    low_at = day0 + 35 * 60 if now < day0 + 35 * 60 else day0 + 86400 + 35 * 60
    free = s[-1][1]
    rate = (daily_write_b + legacy_b) / 86400
    projected = free - rate * (low_at - now) - burst
    return {"ok": projected - AUX_GUARD_B >= margin_b, "free_b": free, "low_at": low_at,
            "daily_write_b": daily_write_b, "legacy_day_b": legacy_b, "burst_b": burst,
            "projected_low_free_b": round(projected), "above_aux_guard_b": round(projected - AUX_GUARD_B),
            "margin_b": margin_b}


REV7_SOURCES = {"recorder_v4_proposed.py": "dd6d87260615e4fbbbd17fbe494001c5e53aa7b4f87ddd532ca806b05cba762b",
                "raw_capture.py": "94afcf9b4c7ae31955cc2c51e617add3323c9035ba642bf855c59f290bd7ba12",
                "book_poller.py": "63bae580e56bff69e0768cc95919036ab4fc9aba3099a36b21f8ef509fac3e6a",
                "ref_meta_outcome.py": "72b08394b764673dcf0366f8fa3865e78b3a03fa1eab2665301404a60234810c"}
RV4_SUMS = "761704717659dc60ff884bcf1fccab4f560bfb06ee0fdc53a0766ff58198e054"
WATCH_LOCK = Path("/var/lib/rv4_auxwatch/.lock")
SB_DIR = Path("/var/lib/rv4_sessionboot")
RAW = Path("/srv/rv4prod/raw")


def e0_state(e0: Path = E0, rv4: Path = H / "rv4", sb: Path = SB_DIR, raw: Path = RAW,
             lock: Optional[Path] = WATCH_LOCK, rv4_sums: str = RV4_SUMS, rev7: Optional[dict] = None) -> dict:
    """#182 R7: E0 verified and nothing undone since, observed under aux_mem_watch's lock (which every E0 rollback
    holds): done, no rolled_back.ok, every rollback attempt resolved as stopping nothing, /home/ubuntu/rv4 at rev 7
    (its manifest's pin and every listed file), and the live main session's manifest naming the rev 7 code."""
    def observe() -> dict:
        attempts = sorted(d.name for d in (e0 / "rollbacks").glob("*") if d.is_dir())
        unresolved = [a for a in attempts if not (e0 / "rollbacks" / a / "nostop").exists()]
        sums = SI.sha_file(rv4 / "SHA256SUMS")
        files_ok = sums == rv4_sums
        if files_ok:
            for line in (rv4 / "SHA256SUMS").read_text().splitlines():
                h, n = line.split(None, 1)
                files_ok = files_ok and SI.sha_file(rv4 / n.lstrip("*")) == h
        rec = last_line(sorted(sb.glob("session_boot_*.jsonl"))[-1]) if list(sb.glob("session_boot_*.jsonl")) else None
        u = ((rec or {}).get("units") or {}).get("recorder_v4") or {}
        ss = u.get("sessions") or []
        man = jload(raw / ss[0] / "session_manifest.json") if u.get("status") == "observed" and len(ss) == 1 else None
        sources = (man or {}).get("sources_sha256")
        out = {"done": (e0 / "done").exists(), "rolled_back": (e0 / "rolled_back.ok").exists(),
               "rollback_attempts": attempts, "unresolved_attempts": unresolved, "rv4_manifest": sums,
               "rv4_files_rev7": files_ok, "main_session": ss[0] if len(ss) == 1 else None,
               "main_sources_rev7": sources == (rev7 or REV7_SOURCES)}
        out["ok"] = out["done"] and not out["rolled_back"] and not unresolved and files_ok and out["main_sources_rev7"]
        return out
    if lock is None:
        return observe()
    import fcntl
    with open(lock, "a") as lk:
        for _ in range(120):
            try:
                fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                time.sleep(1)
        else:
            return {"ok": False, "why": "aux_mem_watch's lock not obtained within 120 s"}
        return observe()


RZ_TOOL_SHA = "23b375ef05422711c4a51964d3fb652b4733af69db2b6451295d96636b4f875b"   # rz_record.py as reviewed (#185)
RZ_REQUIRED = ("host", "identity", "unit_dev", "unit_second", "old_dev", "old_second", "new_dev", "new_second",
               "interrupted_work")


def imds_type() -> Optional[str]:
    import urllib.request
    try:
        tok = urllib.request.urlopen(urllib.request.Request(
            "http://169.254.169.254/latest/api/token", method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}), timeout=3).read().decode()
        return urllib.request.urlopen(urllib.request.Request(
            "http://169.254.169.254/latest/meta-data/instance-type",
            headers={"X-aws-ec2-metadata-token": tok}), timeout=3).read().decode()
    except OSError:
        return None


def resize_state(run: Callable = run_cmd, out: Path = OUT, itype: Callable = imds_type,
                 caps: Optional[Callable] = None, meminfo: Path = Path("/proc/meminfo")) -> dict:
    """#185 R3: the newest record made by the reviewed rz_record.py with every required check passed, bound to
    this box's boot history (its old boot listed immediately before its new boot), and still true of the host now:
    the same instance type, MemTotal >= 3500 MiB and the caps in force.  The resize's sessions need not be live."""
    def doc_ok(d: dict) -> bool:
        ch = d.get("checks") or {}
        return (d.get("tool") == "rz_record.py" and d.get("tool_sha256") == RZ_TOOL_SHA and d.get("status") == "done"
                and all((ch.get(k) or {}).get("ok") is True for k in RZ_REQUIRED))
    recs = [(f, jload(f, {}) or {}) for f in sorted(out.glob("resize_*/summary.json"))]
    good = [(f, d) for f, d in recs if doc_ok(d)]
    if not good:
        return {"ok": False, "decision": "approved", "why": "no record by the reviewed rz_record.py with every "
                "required check passed", "records_seen": len(recs)}
    f, d = good[-1]
    rz = d.get("resize") or {}
    try:
        boots = [b.get("boot_id") for b in json.loads(run(["journalctl", "--list-boots", "-o", "json", "--no-pager"]))]
    except Exception:  # noqa: BLE001
        boots = []
    i = boots.index(rz.get("new_boot")) if rz.get("new_boot") in boots else None
    chained = i is not None and i > 0 and boots[i - 1] == rz.get("old_boot")
    mem = next((int(x.split()[1]) // 1024 for x in meminfo.read_text().splitlines()
                if x.startswith("MemTotal:")), None)
    if caps is None:
        sys.path.insert(0, str(Q))
        import segments_unit as G                 # read-only: the caps the pipeline computes on this host
        cap_now = list(G.stage_caps(G.host_mem_mib()))
    else:
        cap_now = caps()
    want = [CRITERIA["f3"]["caps_in_force_mib"][k] for k in ("segments", "g10")]
    now_type = itype()
    ok = chained and now_type is not None and now_type == rz.get("instance_type") and isinstance(mem, int) \
        and mem >= 3500 and cap_now == want
    return {"ok": ok, "decision": "approved", "record": str(f), "record_sha256": SI.sha_file(f),
            "boots_chained": chained, "instance_type_now": now_type, "mem_total_mib_now": mem, "caps_now_mib": cap_now,
            "caps_declared_mib": want, "resize": rz, "deviations": d.get("deviations"),
            "obligations": d.get("obligations")}


def conditions(args, now: float, run: Callable = run_cmd) -> dict:
    c = {}
    c["e0_done"] = e0_state()
    lf = newest(STOPEV, "lifecycle_*.jsonl")
    lt = (last_line(lf) or {}).get("t") if lf else None
    c["l_running"] = {"ok": bool(lt) and now - lt <= 3700 and Path("/etc/cron.d/rv4-stop-evidence").exists(),
                      "newest_t": lt}
    sf = newest(SAMPLES, "samples_*.jsonl")
    last = last_line(sf) if sf else None
    c["sampler_running"] = {"ok": bool(last) and now - last["t"] <= 180, "newest_t": (last or {}).get("t")}
    if args.resize == "approved":                # #184r1 R4, #185 R3: the authorized record, and the host now
        c["resize"] = resize_state(run)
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
    c["disk_margin"] = disk_margin(samples, now, up, legacy_day_b(LEGACY_DIR, now),
                                   CRITERIA["resources"]["min_free_above_aux_guard_b"])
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
    try:                                                  # #190: the union producer retired, its final status
        tab = run(["crontab", "-u", "ubuntu", "-l"])
    except Exception:  # noqa: BLE001
        tab = None
    st = (jload(Q / "union" / ".status" / "last_run.json", {}) or {}).get("outcome")
    c["union_retired"] = {"ok": isinstance(tab, str) and "eligibility_run.sh" in tab
                          and "union_windows_hourly.sh" not in tab and st == "retired",
                          "last_run": st, "crontab_read": isinstance(tab, str)}
    try:                                       # F3(a) needs G10 in use from the first hour (#182r1)
        off = G10_OFF.read_text()[:300]
    except FileNotFoundError:
        off = None
    except OSError as e:
        off = f"unreadable: {type(e).__name__}"
    c["g10_on"] = {"ok": off is None, "g10_off": off}
    return c


def declaration(args, now: float, cond: dict, items: dict) -> dict:
    t0 = args.t0
    wins = [t0 + 900 * k for k in range(672)]
    return {
        "tool": "soak_declare.py", "made_at": now, "t0": t0,
        "t0_utc": time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(t0)),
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
