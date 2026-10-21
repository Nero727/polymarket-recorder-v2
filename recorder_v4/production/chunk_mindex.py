"""chunk_mindex.py -- the m-index (DESIGN_RESEARCH_READY.md H1 plan r5, sections 2-4; QMS #165r5 APPROVE): per raw
chunk of the main pm stream (namespace dev) and the backup pmb stream (namespace second), the EXACT minimum and maximum
receive monotonic time m over ALL its envelopes, from a full structural read of the verified chunk.  The union
producer selects chunks by these ranges only (no wall time); a chunk of a candidate session without an entry is
`unknown` there.

Per chunk (a manifest with status complete):
  - the gz file must have the manifest's gz_bytes and gz_sha256; its decompressed bytes must have raw_sha256 and
    raw_lines (all verified while reading, before an entry is written);
  - every line is parsed as JSON; m must be an exact integer (not a bool); min, max and the line count are kept;
  - status "ok", or "invalid" with the reason (a line that does not parse, an m that is not an integer, a raw sha256 or
    line count that differs): the chunk's content is then demonstrably not usable, and the producer treats it so;
  - a gz whose size or sha256 differs from its manifest writes no entry but a failure record (.failures/), because the
    local file is not the manifest's chunk (a demonstrated mismatch for the producer).
Entry: OUT_DIR/<namespace>/<session>/<stream>_<hour>_<part:03d>.json, written once: temporary file, fsync, hard link,
directory fsync.  It binds the chunk's identity (session, stream, hour, part, first/last ordinal, raw_lines,
raw_sha256, gz_sha256), the source ("box" or "drive"), and this tool's sha256.  An existing entry for the same chunk
identity is kept; one for a different gz_sha256, or one that does not parse, is a conflict.

The runner ledger (plan r5 section 3 with the r2 R4 ledger): one record per chunk the box has listed,
OUT_DIR/.ledger/<namespace>/<session>/<stream>_<hour>_<part:03d>.json, replaced atomically (temporary file, fsync,
rename, directory fsync), never dropped.  States:
  pending   to index (its gz is on the box);
  written   the entry exists and verifies (the chunk's identity and gz_sha256); entry_status ok or invalid;
  mismatch  the box's gz is not the manifest's (a failure record exists);
  gone      the chunk left the box (raw sync deletion, stage 3 compaction) before it was indexed; the backfill from
            Drive (`file`) writes its entry, and the next `ledger` records `written`;
  failing   K_FAIL failed attempts; kept and reported, not retried automatically;
  conflict  the entry under the chunk's name is another chunk's or does not parse, or the box lists another gz_sha256.
A run (chunk_mindex_hourly.sh):
  ledger   new chunks become records; disagreements are recovered (an entry that verifies -> written; a written record
           whose entry is missing -> `lost publication`, pending again or gone); an attempt older than its maximum
           without an outcome is settled as interrupted;
  defer    (the heavy lock was not obtained) each pending record counts the deferral;
  select   at most N pending chunks, oldest hour first, a failed one only after its backoff; an attempt file and an
           attempt record in each chosen chunk, both before the launch;
  batch    (the capped scope) a begin and an end line per chunk in the attempt's progress file, each fsynced;
  settle   each chunk's outcome from the progress file and the scope result: written, mismatch, gone, conflict, or a
           failure (error, oom, timeout, interrupted, failed); a chunk the batch did not reach stays pending.
Usage:
  chunk_mindex.py ledger RAW_ROOT OUT_DIR
  chunk_mindex.py defer OUT_DIR REASON
  chunk_mindex.py select OUT_DIR --id ID --max N --max-s SECONDS       (prints the number selected)
  chunk_mindex.py batch RAW_ROOT OUT_DIR ID --deadline EPOCH
  chunk_mindex.py settle OUT_DIR ID --exit RC --scope-result RESULT
  chunk_mindex.py file NAMESPACE GZ MANIFEST OUT_DIR                  (the backfill; source "drive")
Exit: 0 done, 3 the batch stopped at its deadline, 1 an error (an uncaught one too).
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
import zlib
from pathlib import Path
from typing import Optional

STREAMS = {"dev": "pm", "second": "pmb"}
CHUNK = 1 << 20
K_FAIL = 3                              # failed attempts before a chunk is `failing` (R4)
BACKOFF_S = 2 * 3600                    # a failed chunk waits this long, so the others get their turn (R4)
KEEP = 20                               # attempt and event records kept per chunk (the counters keep the totals)
FAILED = {"error", "oom", "timeout", "interrupted", "failed"}


def utc(t: Optional[float] = None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() if t is None else t))


def sha256_file(p: Path) -> tuple[int, str]:
    h, n = hashlib.sha256(), 0
    with open(p, "rb") as fh:
        while True:
            b = fh.read(CHUNK)
            if not b:
                return n, h.hexdigest()
            n += len(b)
            h.update(b)


def tool_sha256() -> str:
    return sha256_file(Path(__file__))[1]


def ident(ns: str, man: dict, manifest_name: Optional[str] = None) -> dict:
    return {"namespace": ns, "session": man["session"], "stream": man["stream"], "hour": man["hour"],
            "part": int(man["part"]), "gz": man.get("gz"), "gz_bytes": man.get("gz_bytes"),
            "gz_sha256": man.get("gz_sha256"), "raw_sha256": man.get("raw_sha256"), "raw_lines": man.get("raw_lines"),
            "manifest": manifest_name}


def cid(c: dict) -> str:
    return f"{c['namespace']}/session_{c['session']}/{c['stream']}_{c['hour']}_{int(c['part']):03d}"


def entry_path(out: Path, ns: str, man: dict) -> Path:
    return out / (cid(ident(ns, man)) + ".json")


def fsync_dir(d: Path) -> None:
    if os.name != "nt":                     # the directory entry too (Linux; a directory cannot be opened on Windows)
        fd = os.open(d, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def replace_write(final: Path, doc: dict) -> None:
    """A ledger record, attempt file or failure record: temporary file, fsync, rename, directory fsync."""
    final.parent.mkdir(parents=True, exist_ok=True)
    tmp = final.with_name(f".{final.name}.tmp{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, final)
    fsync_dir(final.parent)


def entry_check(out: Path, c: dict) -> tuple[str, Optional[str]]:
    """('ok', entry status) | ('missing', None) | ('other', None): another chunk's entry | ('unreadable', None)."""
    try:
        e = json.loads((out / (cid(c) + ".json")).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return "missing", None
    except (OSError, ValueError):
        return "unreadable", None
    if not isinstance(e, dict):
        return "unreadable", None
    same = all(e.get(k) == c[k] for k in ("namespace", "session", "stream", "hour", "gz_sha256")) \
        and e.get("part") == c["part"]
    if not same:
        return "other", None
    return ("ok", e["status"]) if e.get("status") in ("ok", "invalid") else ("unreadable", None)


def scan(gz: Path, man: dict) -> dict:
    """The full structural read of a verified gz: {status, reason, lines, min_m, max_m}."""
    h, n, lo, hi, reason = hashlib.sha256(), 0, None, None, None
    with gzip.open(gz, "rb") as fh:
        for line in fh:
            h.update(line)
            n += 1
            if reason is not None:
                continue
            try:
                env = json.loads(line)
            except ValueError:
                reason = f"line {n}: not JSON"
                continue
            m = env.get("m") if isinstance(env, dict) else None
            if not isinstance(m, int) or isinstance(m, bool):
                reason = f"line {n}: m is not an integer"
                continue
            lo = m if lo is None or m < lo else lo
            hi = m if hi is None or m > hi else hi
    if reason is None and h.hexdigest() != man.get("raw_sha256"):
        reason = "raw_sha256 differs from the manifest"
    if reason is None and n != man.get("raw_lines"):
        reason = f"{n} lines, the manifest says {man.get('raw_lines')}"
    if reason is None and n == 0:
        reason = "no line"
    return {"status": "invalid" if reason else "ok", "reason": reason, "lines": n, "min_m": lo, "max_m": hi}


def durable_write(final: Path, doc: dict) -> str:
    """Write once: 'written', 'exists' (the same chunk identity), or raise on a conflicting entry."""
    final.parent.mkdir(parents=True, exist_ok=True)
    if final.exists():
        try:
            old = json.loads(final.read_text(encoding="utf-8"))
        except ValueError:
            raise RuntimeError(f"{final}: an entry that does not parse exists")
        if old.get("gz_sha256") != doc["gz_sha256"]:
            raise RuntimeError(f"{final}: an entry for another gz_sha256 exists")
        return "exists"
    tmp = final.with_name(f".{final.name}.tmp{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    try:
        os.link(tmp, final)
    except FileExistsError:
        tmp.unlink()
        return durable_write(final, doc)
    tmp.unlink()
    fsync_dir(final.parent)
    return "written"


def index_one(ns: str, gz: Path, man: dict, out: Path, source: str, tool: str) -> tuple[str, Optional[str]]:
    """('written' | 'exists' | 'mismatch', detail).  Verifies the gz against the manifest before reading it; an entry
    under the chunk's name that is another chunk's or does not parse raises RuntimeError (a conflict)."""
    e, _ = entry_check(out, ident(ns, man))
    if e == "ok":
        return "exists", None
    if e != "missing":
        raise RuntimeError(f"{entry_path(out, ns, man)}: an entry that is {e} exists")
    n, sha = sha256_file(gz)
    if n != man.get("gz_bytes") or sha != man.get("gz_sha256"):
        rec = {"namespace": ns, "session": man["session"], "stream": man["stream"], "hour": man["hour"],
               "part": man["part"], "gz": gz.name, "manifest_gz_bytes": man.get("gz_bytes"),
               "manifest_gz_sha256": man.get("gz_sha256"), "file_gz_bytes": n, "file_gz_sha256": sha,
               "source": source, "at_utc": utc()}
        replace_write(out / ".failures" / (cid(ident(ns, man)).replace("/", "_") + ".json"), rec)
        return "mismatch", f"gz {n} B {sha[:12]} vs manifest {man.get('gz_bytes')} B {str(man.get('gz_sha256'))[:12]}"
    r = scan(gz, man)
    doc = {"tool": "chunk_mindex.py", "tool_sha256": tool, "design": "DESIGN_RESEARCH_READY.md H1 r5 (QMS #165r5)",
           "namespace": ns, "session": man["session"], "stream": man["stream"], "hour": man["hour"],
           "part": int(man["part"]), "first_ordinal": man.get("first_ordinal"), "last_ordinal": man.get("last_ordinal"),
           "raw_lines": man.get("raw_lines"), "raw_sha256": man.get("raw_sha256"), "gz": man.get("gz"),
           "gz_bytes": man.get("gz_bytes"), "gz_sha256": man.get("gz_sha256"), "source": source,
           "indexed_utc": utc(), **r}
    return durable_write(entry_path(out, ns, man), doc), r["reason"]


def manifests(session_dir: Path, stream: str) -> list:
    """(file name, manifest) of every complete chunk of the stream in the session directory."""
    sid, out = session_dir.name[len("session_"):], []
    for p in sorted(session_dir.glob(f"{stream}_*.manifest.json")):
        if p.name.endswith(".ref.manifest.json"):
            continue
        try:
            m = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(m, dict) and m.get("status") == "complete" and m.get("stream") == stream and m.get("gz") \
                and m.get("session") == sid:
            out.append((p.name, m))
    return out


def box_chunks(raw: Path) -> dict:
    """{cid: identity} of every complete pm (dev) and pmb (second) chunk the box lists."""
    out = {}
    for ns, stream in STREAMS.items():
        for sd in sorted((raw / ns).glob("session_*")):
            for name, m in manifests(sd, stream):
                c = ident(ns, m, name)
                out[cid(c)] = c
    return out


def on_box(raw: Path, c: dict) -> bool:
    return (raw / c["namespace"] / f"session_{c['session']}" / c["gz"]).is_file()


def ledger_dir(out: Path) -> Path:
    return out / ".ledger"


def records(out: Path):
    for p in sorted(ledger_dir(out).glob("*/session_*/*.json")):
        yield p, json.loads(p.read_text(encoding="utf-8"))


def move(rec: dict, state: str, why: str) -> bool:
    rec["events"] = (rec["events"] + [{"t": utc(), "from": rec["state"], "to": state, "why": why}])[-KEEP:]
    rec["state"], rec["updated_utc"] = state, utc()
    return True


def reconcile(raw: Path, out: Path, rec: dict, box_c: Optional[dict]) -> bool:
    """Bring a record in line with the box and the published entry (R4 disagreement recovery); True if changed."""
    c, st = rec["chunk"], rec["state"]
    if box_c is not None and box_c["gz_sha256"] != c["gz_sha256"]:
        return st != "conflict" and move(rec, "conflict", "the box lists another gz_sha256 under this chunk's name")
    e, est = entry_check(out, c)
    if e == "ok":
        if st == "written" and rec.get("entry_status") == est:
            return False
        rec["entry_status"] = est
        return move(rec, "written", f"the published entry verifies (was {st})")
    if e != "missing":
        return st != "conflict" and move(rec, "conflict", f"the entry under this chunk's name is {e}")
    here = box_c is not None and on_box(raw, c)
    if st == "written":
        rec["entry_status"] = None
        return move(rec, "pending" if here else "gone", "lost publication: the entry is missing")
    if st == "pending" and not here:
        return move(rec, "gone", "the chunk is not on the box and has no entry")
    if st == "gone" and here:
        return move(rec, "pending", "the chunk is on the box again")
    return False


def new_record(c: dict) -> dict:
    return {"chunk": c, "state": "pending", "entry_status": None, "created_utc": utc(), "updated_utc": utc(),
            "attempts": [], "failures": 0, "retry_after": None, "deferrals": 0, "last_deferred_utc": None,
            "events": []}


def write_status(out: Path) -> dict:
    counts, oldest, attention, gone = {}, None, [], {}
    for _, rec in records(out):
        st, c = rec["state"], rec["chunk"]
        counts[st] = counts.get(st, 0) + 1
        if st == "pending" and (oldest is None or c["hour"] < oldest):
            oldest = c["hour"]
        if st in ("failing", "conflict", "mismatch"):
            attention.append({"chunk": cid(c), "state": st})
        if st == "gone":
            s = f"{c['namespace']}/session_{c['session']}"
            gone[s] = gone.get(s, 0) + 1
    ad = ledger_dir(out) / "attempts"
    open_ = sorted(p.stem for p in ad.glob("*.json") if not (ad / f"{p.stem}.settled").exists())
    doc = {"tool": "chunk_mindex.py", "at_utc": utc(), "counts": counts, "oldest_pending_hour": oldest,
           "needs_attention": attention, "gone_by_session": gone, "open_attempts": open_}
    replace_write(out / ".status" / "ledger.json", doc)
    return doc


def cmd_ledger(raw: Path, out: Path) -> int:
    ad = ledger_dir(out) / "attempts"
    for p in sorted(ad.glob("*.json")):                     # step 5 of R4: a stale attempt without an outcome
        a = json.loads(p.read_text(encoding="utf-8"))
        if not (ad / f"{p.stem}.settled").exists() and time.time() > a["started"] + a["max_s"]:
            settle(out, p.stem, None, "interrupted")
    box, seen, n_new = box_chunks(raw), set(), 0
    for p, rec in list(records(out)):
        k = cid(rec["chunk"])
        seen.add(k)
        if reconcile(raw, out, rec, box.get(k)):
            replace_write(p, rec)
    for k, c in box.items():
        if k not in seen:
            rec = new_record(c)
            reconcile(raw, out, rec, c)
            replace_write(ledger_dir(out) / (k + ".json"), rec)
            n_new += 1
    s = write_status(out)
    print(f"chunk_mindex: ledger {n_new} new; {s['counts']}; oldest pending {s['oldest_pending_hour']}")
    return 0


def cmd_defer(out: Path, reason: str) -> int:
    n = 0
    for p, rec in records(out):
        if rec["state"] == "pending":
            rec["deferrals"] += 1
            rec["last_deferred_utc"], rec["last_deferred_reason"] = utc(), reason
            replace_write(p, rec)
            n += 1
    write_status(out)
    print(f"chunk_mindex: {n} pending chunks deferred: {reason}")
    return 0


def cmd_select(out: Path, aid: str, max_n: int, max_s: int) -> int:
    now, todo = time.time(), []
    for p, rec in records(out):
        if rec["state"] == "pending" and (rec["retry_after"] or 0) <= now:
            c = rec["chunk"]
            todo.append((c["hour"], c["namespace"], c["part"], cid(c), p, rec))
    todo.sort(key=lambda x: x[:4])
    pick = todo[:max_n]
    if pick:
        af = ledger_dir(out) / "attempts" / f"{aid}.json"
        if af.exists():
            raise RuntimeError(f"attempt {aid} exists")
        replace_write(af, {"id": aid, "started": now, "started_utc": utc(now), "max_s": max_s,
                           "chunks": [x[3] for x in pick]})
        for *_, p, rec in pick:
            rec["attempts"] = (rec["attempts"] + [{"id": aid, "started_utc": utc(now), "max_s": max_s}])[-KEEP:]
            replace_write(p, rec)
    print(len(pick))
    return 0


def cmd_batch(raw: Path, out: Path, aid: str, deadline: float) -> int:
    ad = ledger_dir(out) / "attempts"
    a = json.loads((ad / f"{aid}.json").read_text(encoding="utf-8"))
    tool, done = tool_sha256(), 0
    with open(ad / f"{aid}.progress", "a", encoding="utf-8") as pf:
        def note(r: dict) -> None:
            pf.write(json.dumps(r, sort_keys=True) + "\n")
            pf.flush()
            os.fsync(pf.fileno())
        for k in a["chunks"]:
            if time.time() >= deadline:
                print(f"chunk_mindex: batch {aid}: {done} of {len(a['chunks'])} before the deadline")
                return 3
            c = json.loads((ledger_dir(out) / (k + ".json")).read_text(encoding="utf-8"))["chunk"]
            sd = raw / c["namespace"] / f"session_{c['session']}"
            note({"begin": k, "t": utc()})
            try:
                man = json.loads((sd / c["manifest"]).read_text(encoding="utf-8"))
                if man.get("gz_sha256") != c["gz_sha256"]:
                    what, detail = "conflict", "the manifest on the box names another gz_sha256"
                else:
                    what, detail = index_one(c["namespace"], sd / c["gz"], man, out, "box", tool)
            except FileNotFoundError:
                what, detail = "vanished", None
            except RuntimeError as e:
                what, detail = "conflict", str(e)
            except (OSError, ValueError, EOFError, zlib.error) as e:     # gzip.BadGzipFile is an OSError
                what, detail = "error", f"{type(e).__name__}: {e}"
            note({"end": k, "what": what, "detail": detail, "t": utc()})
            done += 1
    print(f"chunk_mindex: batch {aid}: {done} of {len(a['chunks'])}")
    return 0


def settle(out: Path, aid: str, rc: Optional[int], scope_result: str) -> int:
    ad = ledger_dir(out) / "attempts"
    if (ad / f"{aid}.settled").exists():
        return 0
    a = json.loads((ad / f"{aid}.json").read_text(encoding="utf-8"))
    ends, begun = {}, set()
    pf = ad / f"{aid}.progress"
    if pf.exists():
        for ln in pf.read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(ln)
            except ValueError:
                continue                                    # a torn last line: the process died while writing it
            if "begin" in r:
                begun.add(r["begin"])
            elif "end" in r:
                ends[r["end"]] = r
    killed = {"oom-kill": "oom", "timeout": "timeout", "interrupted": "interrupted"}.get(scope_result, "failed")
    counts = {}
    for k in a["chunks"]:
        p = ledger_dir(out) / (k + ".json")
        rec = json.loads(p.read_text(encoding="utf-8"))
        end = ends.get(k)
        outcome = end["what"] if end else killed if k in begun else "not_reached"
        detail = end.get("detail") if end else None
        att = next((x for x in rec["attempts"] if x.get("id") == aid), None)
        if att is None:
            att = {"id": aid}
            rec["attempts"] = (rec["attempts"] + [att])[-KEEP:]
        att.update({"outcome": outcome, "exit": rc, "scope_result": scope_result, "ended_utc": utc(),
                    "detail": detail})
        if rec["state"] == "pending":
            if outcome in ("written", "exists"):
                e, est = entry_check(out, rec["chunk"])
                if e == "ok":
                    rec["entry_status"] = est
                    move(rec, "written", f"attempt {aid}")
                else:
                    move(rec, "conflict" if e != "missing" else "pending",
                         f"attempt {aid} reported {outcome}, but the entry is {e}")
            elif outcome == "mismatch":
                move(rec, "mismatch", detail or "the gz is not the manifest's")
            elif outcome == "vanished":
                move(rec, "gone", f"the chunk left the box during attempt {aid}")
            elif outcome == "conflict":
                move(rec, "conflict", detail or "conflict")
            elif outcome in FAILED:
                rec["failures"] += 1
                if rec["failures"] >= K_FAIL:
                    move(rec, "failing", f"{rec['failures']} failed attempts, the last {outcome}")
                else:
                    rec["retry_after"] = time.time() + BACKOFF_S
        replace_write(p, rec)
        counts[outcome] = counts.get(outcome, 0) + 1
    replace_write(ad / f"{aid}.settled", {"id": aid, "settled_utc": utc(), "exit": rc, "scope_result": scope_result,
                                          "outcomes": counts})
    write_status(out)
    print(f"chunk_mindex: settled {aid} (exit {rc}, {scope_result}): {counts}")
    return 0


def main(argv: list) -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("ledger")
    a.add_argument("raw")
    a.add_argument("out")
    a = sub.add_parser("defer")
    a.add_argument("out")
    a.add_argument("reason")
    a = sub.add_parser("select")
    a.add_argument("out")
    a.add_argument("--id", required=True)
    a.add_argument("--max", type=int, required=True)
    a.add_argument("--max-s", type=int, required=True)
    a = sub.add_parser("batch")
    a.add_argument("raw")
    a.add_argument("out")
    a.add_argument("id")
    a.add_argument("--deadline", type=float, required=True)
    a = sub.add_parser("settle")
    a.add_argument("out")
    a.add_argument("id")
    a.add_argument("--exit", type=int, required=True)
    a.add_argument("--scope-result", required=True)
    a = sub.add_parser("file")
    a.add_argument("namespace", choices=sorted(STREAMS))
    a.add_argument("gz")
    a.add_argument("manifest")
    a.add_argument("out")
    a = ap.parse_args(argv)
    if a.cmd == "ledger":
        return cmd_ledger(Path(a.raw), Path(a.out))
    if a.cmd == "defer":
        return cmd_defer(Path(a.out), a.reason)
    if a.cmd == "select":
        return cmd_select(Path(a.out), a.id, a.max, a.max_s)
    if a.cmd == "batch":
        return cmd_batch(Path(a.raw), Path(a.out), a.id, a.deadline)
    if a.cmd == "settle":
        return settle(Path(a.out), a.id, a.exit, a.scope_result)
    man = json.loads(Path(a.manifest).read_text(encoding="utf-8"))
    if man.get("status") != "complete" or man.get("stream") != STREAMS[a.namespace]:
        print("chunk_mindex: the manifest is not a complete chunk of the namespace's stream")
        return 1
    try:
        what, detail = index_one(a.namespace, Path(a.gz), man, Path(a.out), "drive", tool_sha256())
    except RuntimeError as e:
        print(f"chunk_mindex: {Path(a.gz).name}: conflict: {e}")
        return 1
    print(f"chunk_mindex: {Path(a.gz).name}: {what}{': ' + detail if detail else ''}")
    return 1 if what == "mismatch" else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
