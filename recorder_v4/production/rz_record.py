"""rz_record.py -- the after-the-fact record of the 2026-11-02 resize (DESIGN_SOAK.md RZ, QMS #184 / #184r1 R1, R4).

The operator approved option A for one month and did the console step (t3.small -> t3a.medium) before
resize_outage.sh existed: systemd stopped both recorders at the shutdown.  This tool records what the evidence on
the box shows, and lists the skipped steps as deviations; it repairs nothing and acts on nothing.  root, read-only
except OUT/resize_<UTC>/ (summary.json and the source list).

Checks (summary `done` only when every one passes; the boundaries may stay unknown, which is recorded):
  host        the instance type (IMDSv2), MemTotal >= 3500 MiB, segments_unit's caps 600/800 MiB;
  boots       the old boot is in journalctl --list-boots, the new one is the current boot;
  units       per recorder unit, the old boot's stop records ("Stopping", "Deactivated successfully", "Stopped") and no
              "Failed with result" / "Main process exited" record in its last 30 minutes; the new boot's "Started";
  old         per old session: its gate.json passes (L's G); the final manifest is clean, final_sink_status closed with
              dropped, unwritten and rejected_after_close empty, pending 0, received == written and accounting in == out
              per stream;
  new         per new session: session_boot's first record of it on the new boot; the first coverage hour listing it
              with status ok;
  interrupted every pipeline scope (rv4-seg-, rv4-g10-, rv4-union-, rv4-mindex-, run-r) started in the old boot's last
              2 hours, and whether it ended before the shutdown; one still running is interrupted work, which fails
              the record until its outcome is resolved by a reviewed step.
Boundaries (#184r1 R1), never presented as more exact than their source:
  - recorded: the dev views' bounds in the segments results (scan over the actual envelopes): the old session's last
    hour t_hi (the earliest last record over the required streams) and the new session's first hour t_lo (the latest
    first record), with each result's sha256;
  - reconstructed: per market stream (pm, pmb) the old session's last chunk and the new session's first chunk, matched
    between the day seal and the m-index (gz sha256 and ordinal endpoint), and the chunk's max_m / min_m mapped to
    wall time through the nearest (wall, mono) pair of that session's own clock records; the uncertainty is the
    pairs' spread plus 1e-4 of the elapsed monotonic time, plus any clock step between the pair and the boundary;
  - every other stream: unknown (its chunks are deleted after the Drive md5 check and it has no index);
  - per recorder, the conservative interval, open (unknown) where any required stream's boundary is unknown;
  - availability fields, separately: stopped_wall, anchor_wall, final_sink_status.last_write_wall.
Deviations: resize_outage.sh steps 1 (locks, HOLD) and 2 (gated resize-mode stops) did not happen; G passed for the
ordinary stops, which does not establish those controls.  Obligation kept: step 6, the backlog after the resize,
measured under the soak's F3(a) rules.
Usage: rz_record.py --old-boot ID --new-boot ID --old-main S --old-aux S --new-main S --new-aux S [--out DIR]
Exit 0 = done, 2 = recorded but not done, 1 = error.
"""
from __future__ import annotations

import argparse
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
SEALS = Path("/var/lib/rv4_seal")
SB = Path("/var/lib/rv4_sessionboot")
STOPS = H / "rv4prod_records" / "stops"
UNITS = {"dev": "recorder_v4.service", "second": "recorder_v4_aux.service"}
MARKET = {"dev": "pm", "second": "pmb"}
SCOPES = ("rv4-seg-", "rv4-g10-", "rv4-union-", "rv4-mindex-", "run-r")
RATE = 1e-4                                       # conservative clock-rate bound for the reconstruction
SOURCES: dict = {}


def read(p: Path) -> Optional[bytes]:
    try:
        b = p.read_bytes()
    except OSError:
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


def journal(boot: str, *args) -> list:
    """journalctl JSON records; exit 1 with no output and no error is journalctl's "no entries"."""
    r = subprocess.run(["journalctl", "-b", boot, "--no-pager", "-o", "json", *args], capture_output=True, text=True,
                       timeout=300)
    if r.returncode not in (0, 1) or (r.returncode == 1 and (r.stdout.strip() or r.stderr.strip())):
        raise RuntimeError(f"journalctl exit {r.returncode}: {r.stderr.strip()[:200]}")
    return [json.loads(x) for x in r.stdout.splitlines() if x.strip()]


def check(c: dict, name: str, ok: bool, **kw) -> None:
    c[name] = {"ok": bool(ok), **kw}


def host_checks(c: dict) -> None:
    sys.path.insert(0, str(Q))
    import segments_unit as G                      # read-only: the caps the pipeline computes on this host
    mem = G.host_mem_mib()
    caps = G.stage_caps(mem)
    check(c, "host", mem is not None and mem >= 3500 and caps == (600, 800), instance_type=imds_type(),
          mem_total_mib=mem, caps_mib=list(caps))


def unit_checks(c: dict, old: str, new: str) -> float:
    """The boots and the units' stop/start records; returns the old boot's last entry time (UTC s)."""
    boots = json.loads(run(["journalctl", "--list-boots", "-o", "json", "--no-pager"]))
    by = {b.get("boot_id"): b for b in boots}
    cur = Path("/proc/sys/kernel/random/boot_id").read_text().strip().replace("-", "")
    end = (by.get(old) or {}).get("last_entry", 0) / 1e6
    check(c, "boots", old in by and new == cur and old != new and end > 0, old_boot=old, new_boot=new, current=cur,
          old_boot_last_entry=end)
    for ns, unit in UNITS.items():
        o = journal(old, "-u", unit, "--since", f"@{int(end) - 1800}")
        msgs = [str(r.get("MESSAGE")) for r in o]
        stopped = all(any(k in m for m in msgs) for k in ("Stopping", "Deactivated successfully", "Stopped"))
        failed = [m[:160] for m in msgs if "Failed with result" in m or "Main process exited" in m]
        n = journal(new, "-u", unit, "-g", "^Started")
        started = any(str(r.get("MESSAGE")).startswith("Started") for r in n)
        check(c, f"unit_{ns}", stopped and not failed and started, stop_records=stopped, failure_records=failed,
              started_on_new_boot=started)
    return end


def old_session_checks(c: dict, ns: str, s: str) -> dict:
    m = jload(RAW / ns / f"session_{s}" / "session_manifest.json") or {}
    fs = m.get("final_sink_status") or {}
    acc = fs.get("accounting") or {}
    g = jload(STOPS / ns / f"session_{s}" / "gate.json") or {}
    ok = (m.get("clean") is True and fs.get("state") == "closed" and not fs.get("dropped")
          and not fs.get("unwritten") and not fs.get("rejected_after_close") and fs.get("pending") == 0
          and isinstance(fs.get("received"), dict) and fs.get("received") == fs.get("written")
          and bool(acc) and all(v.get("in") == v.get("out") for v in acc.values()) and g.get("pass") is True)
    check(c, f"old_{ns}", ok, session=s, clean=m.get("clean"), state=fs.get("state"), pending=fs.get("pending"),
          received_equals_written=fs.get("received") == fs.get("written"), gate_pass=g.get("pass"),
          gate_waived=g.get("waived"))
    return m


def new_session_checks(c: dict, ns: str, s: str, new_boot: str) -> dict:
    m = jload(RAW / ns / f"session_{s}" / "session_manifest.json") or {}
    first = None
    for f in sorted(SB.glob("session_boot_*.jsonl")):
        for ln in (read(f) or b"").splitlines():
            try:
                r = json.loads(ln)
            except ValueError:
                continue
            if str(r.get("boot_id", "")).replace("-", "") == new_boot and any(
                    f"{ns}/session_{s}" in (u.get("sessions") or []) for u in (r.get("units") or {}).values()):
                first = first or r.get("t")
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
    check(c, f"new_{ns}", first is not None and cov_ok is not None, session=s, first_observed_t=first,
          anchor_wall=a, first_ok_coverage_hour=cov_ok, coverage_hours=hours)
    return m


def chunk_of(ns: str, s: str, stream: str, last: bool) -> Optional[dict]:
    best = None
    for f in sorted((SEALS / ns).glob("2026*.json")):
        for ch in ((((jload(f) or {}).get("sessions") or {}).get(s)) or {}).get("chunks") or []:
            if ch.get("stream") != stream:
                continue
            k = (ch["hour"], int(ch["part"]))
            if best is None or (k > best[0] if last else k < best[0]):
                best = (k, ch)
    return None if best is None else best[1]


def nearest_pair(pairs: list, m: int) -> Optional[tuple]:
    good = [p for p in pairs or [] if isinstance(p, list) and len(p) >= 2]
    if not good:
        return None
    w, mono = min(good, key=lambda p: abs(p[1] - m))[:2]
    offs = [p[0] - p[1] / 1e9 for p in good]
    return w, mono, max(offs) - min(offs)


def reconstruct(ns: str, s: str, m: dict, last: bool, steps: list) -> dict:
    """A market stream's boundary from the seal, the m-index and the session's own clock pairs."""
    stream = MARKET[ns]
    ch = chunk_of(ns, s, stream, last)
    if ch is None:
        return {"stream": stream, "status": "unknown", "why": "no sealed chunk"}
    name = f"{stream}_{ch['hour']}_{int(ch['part']):03d}.json"
    e = jload(Q / "mindex" / ns / f"session_{s}" / name) or {}
    end = "last_ordinal" if last else "first_ordinal"
    if e.get("gz_sha256") != ch.get("gz_sha256") or e.get(end) != ch.get(end):
        return {"stream": stream, "status": "unknown", "why": "the index entry does not match the sealed chunk",
                "chunk": name}
    mono = e.get("max_m" if last else "min_m")
    pairs = ((m.get("clocks_at_stop") if last else m.get("clocks")) or {}).get("pairs_wall_mono_ns_perf_ns")
    near = nearest_pair(pairs, mono) if isinstance(mono, int) else None
    if near is None:
        return {"stream": stream, "status": "unknown", "why": "no clock pair of the session", "chunk": name}
    w, pm, spread = near
    crossed = [x for x in steps if min(pm, mono) < x.get("m_after", 0) <= max(pm, mono)]
    unc = spread + abs(mono - pm) / 1e9 * RATE + sum(abs(x.get("offset_change_s", 0)) for x in crossed)
    return {"stream": stream, "status": "reconstructed", "chunk": name, "ordinal": e.get(end), "mono_ns": mono,
            "clock_domain": "CLOCK_MONOTONIC of the session's boot", "wall": round(w + (mono - pm) / 1e9, 6),
            "uncertainty_s": round(unc, 6), "pair": [w, pm], "steps_crossed": crossed}


def view_of(ns: str, s: str, hour: str) -> Optional[dict]:
    r = jload(Q / "segments" / f"session_{s}" / f"segments_{s}_{hour}.json")
    return None if not isinstance(r, dict) else ((r.get("segments") or {}).get("view") or {}) | {
        "clock_steps": ((r.get("segments") or {}).get("clock") or {}).get("steps") or []}


def boundaries(c: dict, olds: dict, news: dict) -> dict:
    out = {}
    for ns in ("dev", "second"):
        (so, mo), (sn, mn) = olds[ns], news[ns]
        b = {"availability": {"old_stopped_wall": mo.get("stopped_wall"), "new_anchor_wall": mn.get("anchor_wall"),
                              "old_last_write_wall": (mo.get("final_sink_status") or {}).get("last_write_wall")}}
        steps = []
        if ns == "dev":
            hs = time.strftime("%Y%m%d%H", time.gmtime(mo.get("stopped_wall", 0)))
            ha = mn.get("anchor_wall", 0)
            vo = view_of(ns, so, hs)
            vn = None
            for k in range(3):                    # the first hour of the new session with a view
                vn = view_of(ns, sn, time.strftime("%Y%m%d%H", time.gmtime(ha - ha % 3600 + 3600 * k)))
                if vn:
                    break
            steps = (vn or {}).get("clock_steps") or []
            b["recorded"] = {"old_view_t_hi": (vo or {}).get("t_hi"), "new_view_t_lo": (vn or {}).get("t_lo"),
                             "source": "segments results: scan over the actual envelopes of all required streams"}
        b["old_last"] = reconstruct(ns, so, mo, True, [])
        b["new_first"] = reconstruct(ns, sn, mn, False, steps)
        b["other_streams"] = "unknown: chunks deleted after the Drive md5 check, no index"
        rec = b.get("recorded") or {}
        if isinstance(rec.get("old_view_t_hi"), (int, float)) and isinstance(rec.get("new_view_t_lo"), (int, float)):
            b["conservative"] = {"from": rec["old_view_t_hi"], "to": rec["new_view_t_lo"], "basis": "recorded"}
        else:
            b["conservative"] = {"from": "unknown", "to": "unknown",
                                 "basis": "a required stream's boundary is unknown (only the market stream is "
                                          "reconstructed)",
                                 "market_stream": [b["old_last"].get("wall"), b["new_first"].get("wall")]}
        lo, hi = b["conservative"]["from"], b["conservative"]["to"]
        if isinstance(lo, (int, float)) and isinstance(hi, (int, float)):
            w0 = int(lo - lo % 900)
            b["affected_windows"] = [w for w in range(w0, int(hi) + 1, 900) if w < hi and w + 900 > lo]
        else:
            b["affected_windows"] = "unknown (open interval)"
        out[ns] = b
    return out


def interrupted(c: dict, old: str, end: float) -> None:
    rs = journal(old, "--since", f"@{int(end) - 7200}", "_PID=1")      # systemd's own unit records only
    started, ended = {}, set()
    for r in rs:
        msg, unit = str(r.get("MESSAGE") or ""), str(r.get("UNIT") or "")
        if not unit.startswith(SCOPES):
            continue
        if msg.startswith("Started"):
            started[unit] = int(r["__REALTIME_TIMESTAMP"]) / 1e6
        elif "Deactivated successfully" in msg or "Failed with result" in msg or msg.startswith("Stopped"):
            ended.add(unit)
    running = sorted(u for u in started if u not in ended)
    check(c, "interrupted_work", not running, scopes_started=len(started), still_running_at_shutdown=running,
          old_boot_end=end)


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser()
    for k in ("--old-boot", "--new-boot", "--old-main", "--old-aux", "--new-main", "--new-aux"):
        ap.add_argument(k, required=True)
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    ob, nb = a.old_boot.replace("-", ""), a.new_boot.replace("-", "")
    c: dict = {}
    host_checks(c)
    end = unit_checks(c, ob, nb)
    olds = {"dev": (a.old_main, old_session_checks(c, "dev", a.old_main)),
            "second": (a.old_aux, old_session_checks(c, "second", a.old_aux))}
    news = {"dev": (a.new_main, new_session_checks(c, "dev", a.new_main, nb)),
            "second": (a.new_aux, new_session_checks(c, "second", a.new_aux, nb))}
    interrupted(c, ob, end)
    done = all(v["ok"] for v in c.values())
    now = time.time()
    doc = {"tool": "rz_record.py", "made_at": now, "status": "done" if done else "incomplete",
           "resize": {"old_boot": ob, "new_boot": nb, "sessions": {"old": {"dev": a.old_main, "second": a.old_aux},
                                                                   "new": {"dev": a.new_main, "second": a.new_aux}},
                      "authorization": "operator, option A, one month only (2026-11-02)"},
           "checks": c, "boundaries": boundaries(c, olds, news),
           "deviations": ["resize_outage.sh did not run: step 1 (label, heavy and union locks; aux_mem_watch's lock "
                          "and HOLD) did not happen",
                          "step 2: no gated resize-mode stops; systemd stopped both units at the shutdown, and L "
                          "gated them as ordinary stops (G passing does not establish the skipped controls)"],
           "obligations": ["RZ step 6: the backlog after the resize, measured under the soak's F3(a) rules"]}
    doc["sources"] = [{"path": k, "sha256": v} for k, v in sorted(SOURCES.items())]
    d = Path(a.out) / f"resize_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(now))}"
    d.mkdir(parents=True, exist_ok=False)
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
