"""rz_record.py -- the after-the-fact record of the 2026-11-02 resize (DESIGN_SOAK.md RZ; QMS #184r1 R1, R4; #185
R1-R3).

The operator approved option A for one month and did the console step (t3.small -> t3a.medium) before
resize_outage.sh existed: systemd stopped both recorders at the shutdown.  This tool records what the evidence on the
box shows and lists the skipped steps as deviations; it repairs nothing and acts on nothing.  root, read-only except
OUT/resize_<UTC>/ (summary.json and the journal records it consumed, with their sha256).

The resize's identity, joined from the evidence (#185 R3), never taken from arguments alone:
  - the boots: the new boot is the current one, the old boot the one listed immediately before it;
  - B, the shutdown's start: the earliest "Stopping" record of either recorder unit in the old boot's last 30 min;
  - the old sessions: those session_boot's LAST record on the old boot lists for each recorder unit; each manifest's
    stopped_wall lies in [B, the old boot's last entry], and its gate.json stop times too;
  - the new sessions: those session_boot's FIRST record on the new boot lists; each anchor_wall lies after the new
    boot's first entry and at most 120 s after its unit's "Started" record there.
  Sessions given as arguments are only cross-checked against these.
Checks (summary `done` only when every one passes): host (the instance type by IMDSv2, MemTotal >= 3500 MiB,
segments_unit's caps 600/800); identity (above); units (per recorder unit the old boot's "Stopping", "Deactivated
successfully" and "Stopped" after B, no "Failed with result" / "Main process exited", and the new boot's "Started");
old (per old session: G passes; the final manifest clean, final_sink_status closed with dropped, unwritten and
rejected_after_close empty, pending 0, received == written and accounting in == out per stream); new (the first
coverage hour listing the session `ok`); interrupted work (#185 R2): over [B - 24 h, the old boot's end], every
pipeline scope or rv4 service unit (systemd's own records) and every cron session; one that was running at B (started
before it, not ended before it), or that ended at or after B, is interrupted, which keeps the summary incomplete until
a reviewed step resolves it.  24 h exceeds every scope's runtime limit and every cron job's run.
Boundaries (#185 R1): only what the evidence records:
  - recorded: the main recorder's segments views (the scan over the actual envelopes of all required streams): the
    old session's last-hour t_hi and the new session's first-hour t_lo, with the results' sha256;
  - every other boundary unknown: the chunks are deleted after the Drive md5 check, and the m-index keeps chunk
    extrema, not endpoint times;
  - per recorder the conservative interval from recorded bounds, else open (unknown);
  - availability fields separately: stopped_wall, anchor_wall, final_sink_status.last_write_wall.
Deviations: resize_outage.sh steps 1 (locks, HOLD) and 2 (gated resize-mode stops) did not happen; G passing for the
ordinary stops does not establish those controls.  Obligation kept: RZ step 6, the backlog after the resize, measured
under the soak's F3(a) rules.
Usage: rz_record.py [--old-main S --old-aux S --new-main S --new-aux S] [--out DIR]
Exit 0 = done, 2 = recorded but not done, 1 = error.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Optional

H = Path("/home/ubuntu")
Q = H / "rv4_quality"
OUT = H / "rv4prod_records" / "soak"
RAW = Path("/srv/rv4prod/raw")
SB = Path("/var/lib/rv4_sessionboot")
STOPS = H / "rv4prod_records" / "stops"
UNITS = {"dev": "recorder_v4", "second": "recorder_v4_aux"}
WORK_UNITS = ("rv4-seg-", "rv4-g10-", "rv4-union-", "rv4-mindex-", "run-r", "rv4prod-watch.service")
LOOKBACK_S = 86400
SOURCES: dict = {}
CONSUMED: list = []


def read(p: Path) -> Optional[bytes]:
    try:
        b = p.read_bytes()
    except FileNotFoundError:
        SOURCES[str(p)] = None
        return None
    SOURCES[str(p)] = hashlib.sha256(b).hexdigest()
    return b


def jload(p: Path):
    b = read(p)
    try:
        return None if b is None else json.loads(b)
    except ValueError:
        return None


def run(args: list) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=300).stdout


def journal(boot: str, *args, keep: str = "") -> list:
    """journalctl JSON records; exit 1 with no output and no error is journalctl's "no entries".  With `keep`, the
    records are also saved into the record under that name."""
    r = subprocess.run(["journalctl", "-b", boot, "--no-pager", "-o", "json", *args], capture_output=True, text=True,
                       timeout=600)
    if r.returncode not in (0, 1) or (r.returncode == 1 and (r.stdout.strip() or r.stderr.strip())):
        raise RuntimeError(f"journalctl exit {r.returncode}: {r.stderr.strip()[:200]}")
    if keep:
        CONSUMED.append((keep, r.stdout))
    return [json.loads(x) for x in r.stdout.splitlines() if x.strip()]


def t_of(r: dict) -> float:
    return int(r["__REALTIME_TIMESTAMP"]) / 1e6


def imds_type() -> Optional[str]:
    try:
        tok = urllib.request.urlopen(urllib.request.Request(
            "http://169.254.169.254/latest/api/token", method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}), timeout=3).read().decode()
        return urllib.request.urlopen(urllib.request.Request(
            "http://169.254.169.254/latest/meta-data/instance-type",
            headers={"X-aws-ec2-metadata-token": tok}), timeout=3).read().decode()
    except OSError:
        return None


def check(c: dict, name: str, ok: bool, **kw) -> None:
    c[name] = {"ok": bool(ok), **kw}


def host_checks(c: dict) -> None:
    sys.path.insert(0, str(Q))
    import segments_unit as G                      # read-only: the caps the pipeline computes on this host
    mem = G.host_mem_mib()
    caps = G.stage_caps(mem)
    check(c, "host", mem is not None and mem >= 3500 and caps == (600, 800), instance_type=imds_type(),
          mem_total_mib=mem, caps_mib=list(caps))


def boots_of() -> tuple:
    """(old, new) boot records: the current boot and the one listed immediately before it."""
    bs = json.loads(run(["journalctl", "--list-boots", "-o", "json", "--no-pager"]))
    cur = Path("/proc/sys/kernel/random/boot_id").read_text().strip().replace("-", "")
    i = next((k for k, b in enumerate(bs) if b.get("boot_id") == cur), None)
    if i is None or i == 0:
        return None, None
    return bs[i - 1], bs[i]


def session_boot_records(boot: str) -> list:
    out = []
    for f in sorted(SB.glob("session_boot_*.jsonl")):
        for ln in (read(f) or b"").splitlines():
            try:
                r = json.loads(ln)
            except ValueError:
                continue
            if str(r.get("boot_id", "")).replace("-", "") == boot:
                out.append(r)
    return sorted(out, key=lambda r: r.get("t", 0))


def sessions_in(rec: Optional[dict]) -> dict:
    out = {}
    for ns, unit in UNITS.items():
        u = ((rec or {}).get("units") or {}).get(unit) or {}
        ss = [s.split("/", 1)[1][len("session_"):] for s in u.get("sessions") or [] if s.startswith(f"{ns}/session_")]
        out[ns] = ss[0] if len(ss) == 1 else None
    return out


def identity(c: dict, args) -> dict:
    """#185 R3: the resize's boots, shutdown start and sessions, joined from the evidence."""
    ob, nb = boots_of()
    if ob is None:
        check(c, "identity", False, why="no boot before the current one")
        return {}
    old, new = ob["boot_id"], nb["boot_id"]
    o_end, n_first = ob["last_entry"] / 1e6, nb["first_entry"] / 1e6
    units = {ns: journal(old, "-u", f"{u}.service", "--since", f"@{int(o_end) - 1800}", keep=f"old_{u}.jsonl")
             for ns, u in UNITS.items()}
    stop_t = [t_of(r) for v in units.values() for r in v if str(r.get("MESSAGE", "")).startswith("Stopping")]
    B = min(stop_t) if stop_t else None
    sb_old, sb_new = session_boot_records(old), session_boot_records(new)
    olds, news = sessions_in(sb_old[-1] if sb_old else None), sessions_in(sb_new[0] if sb_new else None)
    why = []
    given = {"dev": (args.old_main, args.new_main), "second": (args.old_aux, args.new_aux)}
    starts = {}
    for ns, u in UNITS.items():
        nu = journal(new, "-u", f"{u}.service", "-g", "^Started", keep=f"new_{u}.jsonl")
        starts[ns] = min((t_of(r) for r in nu), default=None)
        mo = jload(RAW / ns / f"session_{olds[ns]}" / "session_manifest.json") or {} if olds[ns] else {}
        mn = jload(RAW / ns / f"session_{news[ns]}" / "session_manifest.json") or {} if news[ns] else {}
        g = jload(STOPS / ns / f"session_{olds[ns]}" / "gate.json") or {} if olds[ns] else {}
        sw, aw = mo.get("stopped_wall"), mn.get("anchor_wall")
        if not (olds[ns] and news[ns]):
            why.append(f"{ns}: session_boot does not name exactly one old and one new session")
            continue
        if B is None or not (isinstance(sw, (int, float)) and B <= sw <= o_end + 1):
            why.append(f"{ns}: the old session's stopped_wall is not inside [B, the old boot's end]")
        if not all(isinstance(g.get(k), (int, float)) and B is not None and B - 5 <= g[k] <= o_end + 1
                   for k in ("stop_command_t", "stopped_t")):
            why.append(f"{ns}: the old session's gate times are not this shutdown's")
        if not (isinstance(aw, (int, float)) and starts[ns] is not None and n_first <= aw <= starts[ns] + 120):
            why.append(f"{ns}: the new session's anchor_wall is not this boot's start")
        for k, (want, got) in (("old", (given[ns][0], olds[ns])), ("new", (given[ns][1], news[ns]))):
            if want and want != got:
                why.append(f"{ns}: the {k} session given ({want}) is not the one the evidence names ({got})")
    check(c, "identity", not why, why=why, old_boot=old, new_boot=new, shutdown_start=B, old_boot_end=o_end,
          new_boot_first=n_first, old_sessions=olds, new_sessions=news, unit_starts=starts)
    for ns, u in UNITS.items():
        msgs = [str(r.get("MESSAGE")) for r in units[ns] if B is not None and t_of(r) >= B - 1]
        stopped = all(any(m.startswith(k) or k in m for m in msgs)
                      for k in ("Stopping", "Deactivated successfully", "Stopped"))
        failed = [m[:160] for m in msgs if "Failed with result" in m or "Main process exited" in m]
        check(c, f"unit_{ns}", stopped and not failed and starts[ns] is not None, stop_records=stopped,
              failure_records=failed, started_on_new_boot=starts[ns])
    return {"old": old, "new": new, "B": B, "o_end": o_end, "olds": olds, "news": news}


def old_session_checks(c: dict, ns: str, s: Optional[str]) -> dict:
    m = (jload(RAW / ns / f"session_{s}" / "session_manifest.json") or {}) if s else {}
    fs = m.get("final_sink_status") or {}
    acc = fs.get("accounting") or {}
    g = (jload(STOPS / ns / f"session_{s}" / "gate.json") or {}) if s else {}
    ok = (bool(s) and m.get("clean") is True and fs.get("state") == "closed" and not fs.get("dropped")
          and not fs.get("unwritten") and not fs.get("rejected_after_close") and fs.get("pending") == 0
          and isinstance(fs.get("received"), dict) and bool(fs["received"]) and fs.get("received") == fs.get("written")
          and bool(acc) and all(v.get("in") == v.get("out") for v in acc.values()) and g.get("pass") is True)
    check(c, f"old_{ns}", ok, session=s, clean=m.get("clean"), state=fs.get("state"), pending=fs.get("pending"),
          received_equals_written=fs.get("received") == fs.get("written"), gate_pass=g.get("pass"),
          gate_waived=g.get("waived"))
    return m


def new_session_checks(c: dict, ns: str, s: Optional[str]) -> dict:
    m = (jload(RAW / ns / f"session_{s}" / "session_manifest.json") or {}) if s else {}
    a = m.get("anchor_wall")
    cov_ok, hours = None, []
    if isinstance(a, (int, float)):
        for k in range(4):
            Hn = time.strftime("%Y%m%d%H", time.gmtime(a - a % 3600 + 3600 * k))
            st = ((((jload(Q / "coverage" / f"coverage_{ns}_{Hn}.json") or {}).get("sessions") or {})
                   .get(f"session_{s}")) or {}).get("status")
            hours.append([Hn, st])
            if st == "ok":
                cov_ok = Hn
                break
    check(c, f"new_{ns}", cov_ok is not None, session=s, anchor_wall=a, first_ok_coverage_hour=cov_ok,
          coverage_hours=hours)
    return m


def interrupted(c: dict, idn: dict) -> None:
    """#185 R2: the work running when the shutdown began (B), over [B - LOOKBACK_S, the old boot's end]."""
    B, old = idn.get("B"), idn.get("old")
    if B is None:
        check(c, "interrupted_work", False, why="no shutdown start")
        return
    since = f"@{int(B - LOOKBACK_S)}"
    units = [r for r in journal(old, "--since", since, "_PID=1", keep="old_systemd.jsonl")
             if str(r.get("UNIT") or "").startswith(WORK_UNITS)]
    cron = journal(old, "--since", since, "-t", "CRON", keep="old_cron.jsonl")
    ev: dict = {}                               # per unit (or cron PID): its events in time order, per activation
    for r in units:
        m, u, t = str(r.get("MESSAGE") or ""), r["UNIT"], t_of(r)
        if m.startswith("Started") or m.startswith("Starting"):
            ev.setdefault(("unit", u), []).append((t, "start"))
        elif "Deactivated successfully" in m or "Failed with result" in m or m.startswith("Stopped") \
                or m.startswith("Finished"):
            ev.setdefault(("unit", u), []).append((t, "end"))
    for r in cron:
        m, pid, t = str(r.get("MESSAGE") or ""), r.get("_PID"), t_of(r)
        if "session opened" in m:
            ev.setdefault(("cron", str(pid)), []).append((t, "start"))
        elif "session closed" in m:
            ev.setdefault(("cron", str(pid)), []).append((t, "end"))

    def cut(es: list) -> bool:
        """Running at B: its last event before B is a start (that activation had not ended), or it has an end at
        or after B.  An earlier activation's end never covers a later one (#185r1)."""
        es = sorted(es)
        before = [k for t, k in es if t < B]
        return (bool(before) and before[-1] == "start") or any(k == "end" and t >= B for t, k in es)
    hit = sorted(n for (kind, n), es in ev.items() if kind == "unit" and cut(es))
    hit_cron = sorted(n for (kind, n), es in ev.items() if kind == "cron" and cut(es))
    check(c, "interrupted_work", not hit and not hit_cron, lookback_s=LOOKBACK_S, shutdown_start=B,
          units_seen=sum(1 for k in ev if k[0] == "unit"), cron_pids_seen=sum(1 for k in ev if k[0] == "cron"),
          running_at_shutdown=hit, cron_sessions_at_shutdown=hit_cron)


def view_of(ns: str, s: str, hour: str) -> Optional[dict]:
    r = jload(Q / "segments" / f"session_{s}" / f"segments_{s}_{hour}.json")
    return None if not isinstance(r, dict) else ((r.get("segments") or {}).get("view") or None)


def boundaries(olds: dict, news: dict) -> dict:
    out = {}
    for ns in UNITS:
        (so, mo), (sn, mn) = olds[ns], news[ns]
        b = {"availability": {"old_stopped_wall": mo.get("stopped_wall"), "new_anchor_wall": mn.get("anchor_wall"),
                              "old_last_write_wall": (mo.get("final_sink_status") or {}).get("last_write_wall")},
             "streams": "unknown: the chunks are deleted after the Drive md5 check, and the m-index keeps chunk "
                        "extrema, not endpoint times"}
        lo = hi = None
        if ns == "dev" and so and sn and isinstance(mo.get("stopped_wall"), (int, float)) \
                and isinstance(mn.get("anchor_wall"), (int, float)):
            vo = view_of(ns, so, time.strftime("%Y%m%d%H", time.gmtime(mo["stopped_wall"])))
            a = mn["anchor_wall"]
            vn = next((v for v in (view_of(ns, sn, time.strftime("%Y%m%d%H", time.gmtime(a - a % 3600 + 3600 * k)))
                                   for k in range(3)) if v), None)
            lo, hi = (vo or {}).get("t_hi"), (vn or {}).get("t_lo")
            b["recorded"] = {"old_view_t_hi": lo, "new_view_t_lo": hi,
                             "source": "segments results: the scan over the actual envelopes of all required streams"}
        if isinstance(lo, (int, float)) and isinstance(hi, (int, float)) and lo <= hi:
            b["conservative"] = {"from": lo, "to": hi, "basis": "recorded"}
            b["affected_windows"] = [w for w in range(int(lo - lo % 900), int(hi) + 1, 900) if w < hi and w + 900 > lo]
        else:
            b["conservative"] = {"from": "unknown", "to": "unknown", "basis": "a required boundary is unknown"}
            b["affected_windows"] = "unknown (open interval)"
        out[ns] = b
    return out


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser()
    for k in ("--old-main", "--old-aux", "--new-main", "--new-aux"):
        ap.add_argument(k)
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    c: dict = {}
    host_checks(c)
    idn = identity(c, a)
    olds = {ns: ((idn.get("olds") or {}).get(ns), old_session_checks(c, ns, (idn.get("olds") or {}).get(ns)))
            for ns in UNITS}
    news = {ns: ((idn.get("news") or {}).get(ns), new_session_checks(c, ns, (idn.get("news") or {}).get(ns)))
            for ns in UNITS}
    interrupted(c, idn)
    done = all(v["ok"] for v in c.values())
    now = time.time()
    me = Path(__file__).resolve()
    doc = {"tool": "rz_record.py", "tool_sha256": hashlib.sha256(me.read_bytes()).hexdigest(), "made_at": now,
           "status": "done" if done else "incomplete",
           "resize": {"old_boot": idn.get("old"), "new_boot": idn.get("new"), "shutdown_start": idn.get("B"),
                      "sessions": {"old": idn.get("olds"), "new": idn.get("news")},
                      "instance_type": c["host"].get("instance_type"),
                      "authorization": "operator, option A, one month only (2026-11-02)"},
           "checks": c, "boundaries": boundaries(olds, news),
           "deviations": ["resize_outage.sh did not run: step 1 (label, heavy and union locks; aux_mem_watch's lock "
                          "and HOLD) did not happen",
                          "step 2: no gated resize-mode stops; systemd stopped both units at the shutdown, and L "
                          "gated them as ordinary stops (G passing does not establish the skipped controls)"],
           "obligations": ["RZ step 6: the backlog after the resize, measured under the soak's F3(a) rules"]}
    d = Path(a.out) / f"resize_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(now))}"
    d.mkdir(parents=True, exist_ok=False)
    for name, text in CONSUMED:                 # the journal records the checks consumed (gzip), sha256 of the text
        (d / (name + ".gz")).write_bytes(gzip.compress(text.encode(), mtime=0))
        SOURCES[f"journal:{name}"] = hashlib.sha256(text.encode()).hexdigest()
    doc["sources"] = [{"path": k, "sha256": v} for k, v in sorted(SOURCES.items())]
    tmp = d / ".summary.json.tmp"
    tmp.write_text(json.dumps(doc, indent=1, sort_keys=True, default=str) + "\n")
    os.replace(tmp, d / "summary.json")
    print(f"rz_record: {doc['status']}; {d}/summary.json; failed checks: "
          f"{[k for k, v in c.items() if not v['ok']]}")
    return 0 if done else 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # noqa: BLE001
        print(f"rz_record: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
