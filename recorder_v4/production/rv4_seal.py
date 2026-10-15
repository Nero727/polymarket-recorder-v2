"""rv4_seal.py -- the day seal: an independent record of what one UTC day of one raw namespace must contain
(DESIGN_RESTORE.md revision 1, section 1; QMS #127r1).

Run by the nightly sync after its uploads and before its prune, from the local chunks (all still on the box: the
prune keeps 24 h after finalisation).  For every session with chunks in the day (by the manifests' `hour`):
  chunks        every chunk manifest of the day: stream, hour, part, gz, gz_bytes, gz_sha256, raw_sha256, raw_lines,
                first_ordinal, last_ordinal (reference pairs are not chunks; the restore test resolves them);
  streams       line totals per stream; first_ordinal / last_ordinal of the day; lines
and checks; any failed check makes the session (and the seal) `incomplete`, with its reasons, and nothing relies on
an incomplete seal:
  - every manifest is readable, complete and its gz is present (sizes as recorded);
  - no open .part and no .failed / .recovered artefact of the session belongs to an hour of the day;
  - each stream's parts within each hour are 1..k without gaps;
  - the day's ordinals are covered by the manifests: sum(raw_lines) == last - first + 1 (ordinals are global, so
    streams interleave); within a stream the chunks' ordinal ranges do not overlap;
  - adjacency: first == previous day's sealed last + 1 for the same session (from that seal), or == 1 when the
    session's first chunk is in this day; a closed session (final session manifest present) is anchored by that
    manifest instead (the restore test checks its whole accounting, per stream, against it);
  - end: when a closed session's last chunk is in the day, last equals its final `ordinal`; otherwise the day's last
    ordinal is checked by the next seal's adjacency (a lost tail ordinal is invisible inside its own day).
Output: SEAL_DIR/<namespace>/<day>.json written once (temporary file, fsync, hard link); status complete, incomplete
(with reasons) or empty (no session has a chunk in the day).

Usage: rv4_seal.py RAW_ROOT NAMESPACE SEAL_DIR (--day YYYYMMDD | --catch-up)
  --catch-up (the nightly sync, before its local cleanup): every UTC day after the newest existing seal through
  yesterday, oldest first (each day's adjacency reads the previous seal), at most CATCH_UP_DAYS; yesterday only when no
  seal exists yet.  Exit 0 when every one of those days has its seal file afterwards (complete, incomplete or empty),
  1 otherwise.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

CATCH_UP_DAYS = 7
CHUNK_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<kind>jsonl\.gz|manifest\.json|jsonl\.part)$")


def load(p: Path):
    try:
        return json.load(open(p))
    except (OSError, ValueError):
        return None


def seal_session(sd: Path, day: str, prev: dict | None) -> dict:
    sid = sd.name[len("session_"):]
    names = sorted(os.listdir(sd))
    reasons, chunks = [], []
    for n in names:
        if (".failed." in n or ".recovered." in n) and f"_{day}" in n:
            reasons.append(f"failure or recovery artefact {n}")
        m = CHUNK_RE.match(n)
        if not m or not m.group("hour").startswith(day):
            continue
        if m.group("kind") == "jsonl.part":
            reasons.append(f"open chunk {n}")
        elif m.group("kind") == "manifest.json":
            man = load(sd / n)
            if not isinstance(man, dict) or man.get("status") != "complete":
                reasons.append(f"manifest not complete or unreadable {n}")
                continue
            gz = sd / str(man.get("gz"))
            if not gz.is_file() or gz.stat().st_size != man.get("gz_bytes"):
                reasons.append(f"gz missing or size differs for {n}")
            chunks.append({k: man.get(k) for k in ("stream", "hour", "part", "gz", "gz_bytes", "gz_sha256", "raw_sha256",
                                                   "raw_lines", "first_ordinal", "last_ordinal")})
        elif m.group("kind") == "jsonl.gz" and (m.group(0)[:-len("jsonl.gz")] + "manifest.json") not in names:
            reasons.append(f"chunk without manifest {n}")
    out = {"session": sid, "chunks": sorted(chunks, key=lambda c: c["first_ordinal"] or 0)}
    if not chunks:
        return {**out, "status": "empty"}
    by = {}
    for c in chunks:
        by.setdefault((c["stream"], c["hour"]), []).append(c["part"])
    for (st, hr), parts in sorted(by.items()):
        if sorted(parts) != list(range(1, len(parts) + 1)):
            reasons.append(f"parts of {st} {hr} not 1..k: {sorted(parts)}")
    ranges = sorted((c["first_ordinal"], c["last_ordinal"]) for c in chunks)
    first, last = ranges[0][0], max(r[1] for r in ranges)
    lines = sum(c["raw_lines"] for c in chunks)
    for st in sorted({c["stream"] for c in chunks}):   # ordinals are global: streams interleave, a stream's chunks follow
        sr = sorted((c["first_ordinal"], c["last_ordinal"]) for c in chunks if c["stream"] == st)
        if any(a2 <= b1 for (a1, b1), (a2, b2) in zip(sr, sr[1:])):
            reasons.append(f"ordinal ranges of {st} chunks overlap")
    if lines != last - first + 1:
        reasons.append(f"lines {lines} do not cover the ordinal range {first}..{last}")
    streams = {}
    for c in chunks:
        streams[c["stream"]] = streams.get(c["stream"], 0) + c["raw_lines"]
    adjacency = None
    all_hours = sorted(CHUNK_RE.match(n).group("hour") for n in names if CHUNK_RE.match(n))
    final = load(sd / "session_manifest.json")
    ended = isinstance(final, dict) and isinstance(final.get("final_sink_status"), dict)
    if ended:                                                 # a closed session is anchored by its final manifest
        adjacency = {"ok": True, "closed_session_anchor": True}
    elif prev and sid in prev.get("sessions", {}) and prev["sessions"][sid].get("status") == "complete":
        p_last = prev["sessions"][sid]["last_ordinal"]
        adjacency = {"previous_day_last": p_last, "ok": first == p_last + 1}
    elif all_hours and all_hours[0].startswith(day):
        adjacency = {"session_starts_in_day": True, "ok": first == 1}
    else:
        adjacency = {"ok": None, "why": "no complete previous seal for this session"}
        reasons.append("adjacency to the previous day unverified (no complete previous seal)")
    if adjacency.get("ok") is False:
        reasons.append(f"first ordinal {first} does not adjoin the previous day ({adjacency})")
    if ended and all_hours and all_hours[-1].startswith(day):
        total = final["final_sink_status"].get("ordinal")
        if last != total:
            reasons.append(f"last ordinal {last} differs from the session's final ordinal {total}")
        end_check = {"session_ends_in_day": True, "final_ordinal": total}
    else:
        end_check = {"checked_by_next_seal": True}
    return {**out, "first_ordinal": first, "last_ordinal": last, "lines": lines, "streams": streams,
            "adjacency": adjacency, "end": end_check, "status": "incomplete" if reasons else "complete",
            "reasons": reasons}


def seal(raw: str, ns: str, day: str, seal_dir: str) -> dict:
    nsd, out = Path(raw) / ns, Path(seal_dir) / ns
    out.mkdir(parents=True, exist_ok=True)
    prev_day = (datetime.strptime(day, "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d")
    prev = load(out / f"{prev_day}.json")
    sessions = {}
    for n in sorted(os.listdir(nsd)) if nsd.is_dir() else []:
        if n.startswith("session_") and (nsd / n).is_dir():
            s = seal_session(nsd / n, day, prev)
            if s["status"] != "empty":
                sessions[s["session"]] = s
    res = {"tool": "rv4_seal.py", "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
           "namespace": ns, "day": day, "sealed_at": time.time(), "previous_seal": prev_day if prev else None,
           "sessions": sessions,
           "status": "empty" if not sessions else
           "complete" if all(s["status"] == "complete" for s in sessions.values()) else "incomplete"}
    p = out / f"{day}.json"
    if p.exists():
        return {**res, "status": "exists", "path": str(p)}
    tmp = out / f".{p.name}.tmp{os.getpid()}"
    tmp.write_text(json.dumps(res, indent=1))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()
    return {**res, "path": str(p)}


def catch_up_days(seal_ns_dir: Path, now: float) -> list:
    yesterday = datetime.fromtimestamp(now, timezone.utc).date() - timedelta(days=1)
    names = os.listdir(seal_ns_dir) if seal_ns_dir.is_dir() else []
    have = sorted(n[:-5] for n in names if re.fullmatch(r"\d{8}\.json", n))
    start = datetime.strptime(have[-1], "%Y%m%d").date() + timedelta(days=1) if have else yesterday
    start = max(start, yesterday - timedelta(days=CATCH_UP_DAYS - 1))
    return [(start + timedelta(days=i)).strftime("%Y%m%d") for i in range((yesterday - start).days + 1)]


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("raw")
    ap.add_argument("ns")
    ap.add_argument("seal_dir")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--day")
    g.add_argument("--catch-up", action="store_true")
    a = ap.parse_args()
    days = [a.day] if a.day else catch_up_days(Path(a.seal_dir) / a.ns, time.time())
    ok = True
    for d in days:
        try:
            r = seal(a.raw, a.ns, d, a.seal_dir)
        except Exception as e:  # noqa: BLE001 - reported; the sync skips its cleanup
            print(json.dumps({"day": d, "error": f"{type(e).__name__}: {str(e)[:300]}"}))
            ok = False
            continue
        print(json.dumps({"day": d, "status": r["status"], "path": r.get("path"),
                          "sessions": {k: (v["status"], v.get("reasons", [])[:3]) for k, v in r["sessions"].items()}}))
        ok = ok and Path(r["path"]).is_file()
    sys.exit(0 if ok else 1)
