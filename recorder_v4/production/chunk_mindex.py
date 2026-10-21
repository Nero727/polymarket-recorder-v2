"""chunk_mindex.py -- the m-index (DESIGN_RESEARCH_READY.md H1 plan r5, sections 2-4; QMS #165r5 APPROVE): per raw
chunk of the main pm stream (namespace dev) and the backup pmb stream (namespace second), the EXACT minimum and maximum
receive monotonic time m over ALL its envelopes, from a full structural read of the verified chunk.  The union
producer selects chunks by these ranges only (no wall time); a chunk of a candidate session without an entry is
`unknown` there.

Per chunk (a manifest with status complete, or for a compacted pmb chunk the source block of its reference
manifest), one verified read (plan r5 section 2):
  - the full chunk: the gz file must have the manifest's gz_bytes and gz_sha256; its decompressed bytes must have
    raw_sha256 and raw_lines (all verified while reading, before an entry is written);
  - a compacted pmb chunk whose full gz has left the box: the verified rebuild from its reference pair with the
    production decoder (pmb_ref.rebuild from /usr/local/lib/rv4prod): the reference manifest must name the chunk
    (gz, gz_bytes, gz_sha256, raw_sha256, raw_lines); the body and every witness (a main pm chunk) must have the
    recorded bytes and sha256; the rebuilt lines must give the source's raw_sha256 and raw_lines;
  - every line is parsed as JSON; m must be an exact integer (not a bool); min, max and the line count are kept;
  - status "ok", or "invalid" with the reason (a line that does not parse, an m that is not an integer, a raw sha256 or
    line count that differs): the chunk's content is then demonstrably not usable, and the producer treats it so;
  - a gz whose size or sha256 differs from its manifest, or a reference pair whose body, witnesses or rebuild do not
    verify, writes no entry but a failure record (.failures/): the local files do not give the chunk (a demonstrated
    mismatch).  A witness or body that is not there makes the chunk `gone`.
Entry: OUT_DIR/<namespace>/<session>/<stream>_<hour>_<part:03d>.json, written once: temporary file, fsync, hard link,
directory fsync.  It binds the chunk's identity (session, stream, hour, part, the first/last ordinal when a chunk
manifest gave them, raw_lines, raw_sha256, gz_sha256), the source ("box" or "drive"), the read ("gz", or "rebuild"
with the reference manifest's and body's sha256, the witnesses and the decoder's sha256), and this tool's sha256.  An
existing entry for the same chunk identity is kept; one for a different gz_sha256, or one that does not parse, is a
conflict.

The runner ledger (plan r5 section 3 with the r2 R4 ledger): one record per chunk the box has listed,
OUT_DIR/.ledger/<namespace>/<session>/<stream>_<hour>_<part:03d>.json, replaced atomically (temporary file, fsync,
rename, directory fsync), never dropped.  States:
  pending   to index (its gz is on the box);
  written   the entry exists and verifies (the chunk's identity and gz_sha256); entry_status ok or invalid;
  mismatch  the box's gz is not the manifest's (a failure record exists);
  gone      the chunk (for a compacted one: its reference pair or a witness) left the box before it was indexed; the
            backfill from Drive (`file` for a full chunk, `ref` for a reference pair) writes its entry, and the next
            `ledger` records `written`.  `gone` is left only through an entry;
  failing   K_FAIL failed attempts; kept and reported, not retried automatically;
  conflict  the entry under the chunk's name is another chunk's or does not parse, or the box lists another gz_sha256.
Discovery records (QMS #166 R1): every other relevant manifest file (pm_* in dev, pmb_* in second) gets one, never
dropped: OUT_DIR/.ledger/discovery/<namespace>/<session dir>/<file>.json, state `excluded` (a manifest whose status
is not complete, a .recovered or .failed artefact) or `open` (unreadable, malformed, contradicting its name, directory
or chunk manifest), with what the file claims.  An open record is resolved only when its own file validates, or, for a
reference manifest, when its chunk was read from the validated full chunk manifest (QMS #166r1 R1); a matching name or
an entry alone never resolves one.  A file that has gone keeps its record, marked gone.  ledger.json lists the open
ones.
A run (chunk_mindex_hourly.sh):
  ledger   discovery; new chunks become records; disagreements are recovered (an entry that verifies -> written; a
           written record whose entry is missing -> `lost publication`, pending again or gone); an attempt older than
           its maximum without an outcome is settled as interrupted;
  run      in the runner's capped scope; with --lock the process takes the heavy lock on its own descriptor first and
           holds it until it is gone (QMS #166 R2; exit 75 when busy).  Then select (at most N pending chunks, oldest
           hour first, a failed one only after its backoff; the attempt file and an attempt record in each chosen
           chunk, before any read) and batch (a begin and an end line per chunk in the attempt's progress file, each
           fsynced);
  defer    (the heavy lock was busy, or too little time before the maintenance window) each pending record counts it;
  settle   each chunk's outcome from the progress file and the scope result: written, mismatch, gone, conflict, or a
           failure (error, oom, timeout, interrupted, failed); a chunk the batch did not reach stays pending.  A record
           already settled for the attempt is left as it is.
Usage:
  chunk_mindex.py ledger RAW_ROOT OUT_DIR
  chunk_mindex.py run RAW_ROOT OUT_DIR ID --max N --max-s SECONDS --deadline EPOCH [--lock HEAVY_LOCK]
  chunk_mindex.py defer OUT_DIR REASON
  chunk_mindex.py select OUT_DIR --id ID --max N --max-s SECONDS       (the two halves of run, for tests)
  chunk_mindex.py batch RAW_ROOT OUT_DIR ID --deadline EPOCH
  chunk_mindex.py settle OUT_DIR ID --exit RC --scope-result RESULT
  chunk_mindex.py file NAMESPACE GZ MANIFEST OUT_DIR                  (the backfill of a full chunk; source "drive")
  chunk_mindex.py ref REF_MANIFEST WITNESS_ROOT OUT_DIR              (the backfill of a compacted pmb chunk: the body
        beside REF_MANIFEST, the witnesses under WITNESS_ROOT/<namespace>/<session dir>/; source "drive")
Exit: 0 done, 3 the batch stopped at its deadline, 75 the heavy lock is busy (run), 1 an error (an uncaught one too).
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import re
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
REF_LIB = Path("/usr/local/lib/rv4prod")    # the installed production decoder pmb_ref.py (tests: this directory's)
_ref = None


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


def pmb_ref():
    """(module, sha256) of the production decoder, loaded from its file: REF_LIB on the box, else this directory."""
    global _ref
    if _ref is None:
        for d in (REF_LIB, Path(__file__).resolve().parent):
            f = d / "pmb_ref.py"
            if f.is_file():
                spec = importlib.util.spec_from_file_location("pmb_ref", f)
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                _ref = (mod, sha256_file(f)[1])
                break
        else:
            raise RuntimeError("pmb_ref.py not found")
    return _ref


def ident(ns: str, man: dict, manifest_name: Optional[str] = None) -> dict:
    return {"namespace": ns, "session": man["session"], "stream": man["stream"], "hour": man["hour"],
            "part": int(man["part"]), "gz": man.get("gz"), "gz_bytes": man.get("gz_bytes"),
            "gz_sha256": man.get("gz_sha256"), "raw_sha256": man.get("raw_sha256"), "raw_lines": man.get("raw_lines"),
            "first_ordinal": man.get("first_ordinal"), "last_ordinal": man.get("last_ordinal"), "manifest": manifest_name}


def ref_name(c: dict) -> str:
    return c["gz"][:-len(".jsonl.gz")] + ".ref.manifest.json"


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


class Scan:
    """The structural read of a stream of lines: sha256, count, the first failure, min and max m."""

    def __init__(self) -> None:
        self.h, self.n, self.lo, self.hi, self.reason = hashlib.sha256(), 0, None, None, None

    def feed(self, line: bytes) -> None:
        self.h.update(line)
        self.n += 1
        if self.reason is not None:
            return
        try:
            env = json.loads(line)
        except ValueError:
            self.reason = f"line {self.n}: not JSON"
            return
        m = env.get("m") if isinstance(env, dict) else None
        if not isinstance(m, int) or isinstance(m, bool):
            self.reason = f"line {self.n}: m is not an integer"
            return
        self.lo = m if self.lo is None or m < self.lo else self.lo
        self.hi = m if self.hi is None or m > self.hi else self.hi

    def result(self, raw_sha256: Optional[str], raw_lines: Optional[int]) -> dict:
        reason = self.reason
        if reason is None and self.h.hexdigest() != raw_sha256:
            reason = "raw_sha256 differs from the manifest"
        if reason is None and self.n != raw_lines:
            reason = f"{self.n} lines, the manifest says {raw_lines}"
        if reason is None and self.n == 0:
            reason = "no line"
        return {"status": "invalid" if reason else "ok", "reason": reason, "lines": self.n, "min_m": self.lo,
                "max_m": self.hi}


def scan(gz: Path, man: dict) -> dict:
    """The full structural read of a verified gz: {status, reason, lines, min_m, max_m}."""
    sc = Scan()
    with gzip.open(gz, "rb") as fh:
        for line in fh:
            sc.feed(line)
    return sc.result(man.get("raw_sha256"), man.get("raw_lines"))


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
    c = ident(ns, man)
    n, sha = sha256_file(gz)
    if n != man.get("gz_bytes") or sha != man.get("gz_sha256"):
        detail = f"gz {n} B {sha[:12]} vs manifest {man.get('gz_bytes')} B {str(man.get('gz_sha256'))[:12]}"
        return failure(out, c, source, detail, {"read": "gz", "gz": gz.name, "manifest_gz_bytes": man.get("gz_bytes"),
                                                "manifest_gz_sha256": man.get("gz_sha256"), "file_gz_bytes": n,
                                                "file_gz_sha256": sha})
    r = scan(gz, man)
    return durable_write(out / (cid(c) + ".json"), entry_doc(c, source, tool, {"read": "gz"}, r)), r["reason"]


def failure(out: Path, c: dict, source: str, detail: str, extra: dict) -> tuple[str, str]:
    """A failure record (.failures/<chunk>.json): the local files do not give the chunk.  ('mismatch', detail)."""
    rec = {"namespace": c["namespace"], "session": c["session"], "stream": c["stream"], "hour": c["hour"],
           "part": c["part"], "chunk_gz_sha256": c["gz_sha256"], "detail": detail, "source": source,
           "at_utc": utc(), **extra}
    replace_write(out / ".failures" / (cid(c).replace("/", "_") + ".json"), rec)
    return "mismatch", detail


def entry_doc(c: dict, source: str, tool: str, read: dict, r: dict) -> dict:
    return {"tool": "chunk_mindex.py", "tool_sha256": tool, "design": "DESIGN_RESEARCH_READY.md H1 r5 (QMS #165r5)",
            **{k: c[k] for k in ("namespace", "session", "stream", "hour", "part", "first_ordinal", "last_ordinal",
                                 "raw_lines", "raw_sha256", "gz", "gz_bytes", "gz_sha256")},
            "source": source, **read, "indexed_utc": utc(), **r}


def index_rebuild(c: dict, rm_path: Path, wroot: Path, out: Path, source: str, tool: str) -> tuple[str, Optional[str]]:
    """('written' | 'exists' | 'mismatch' | 'vanished', detail): a compacted pmb chunk through the verified rebuild of
    its reference pair (rm_path, the body beside it, the witnesses under wroot/<namespace>/<session dir>/<gz>).  An
    entry under the chunk's name that is another chunk's or does not parse raises RuntimeError (a conflict)."""
    e, _ = entry_check(out, c)
    if e == "ok":
        return "exists", None
    if e != "missing":
        raise RuntimeError(f"{out / (cid(c) + '.json')}: an entry that is {e} exists")
    rm = json.loads(rm_path.read_text(encoding="utf-8"))
    src = rm.get("source") or {}
    if any(src.get(k) != c[k] for k in ("gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines")):
        return failure(out, c, source, "the reference manifest names another chunk", {"read": "rebuild"})
    wpaths, wrec = [], []
    for w in rm["witnesses"]:
        p = wroot / w["namespace"] / w["session"] / w["gz"]
        if not p.is_file():
            return "vanished", f"witness {w['gz']} is not here"
        n, sha = sha256_file(p)
        if n != w["gz_bytes"] or sha != w["gz_sha256"]:
            return failure(out, c, source, f"witness {w['gz']} differs from the reference manifest", {"read": "rebuild"})
        wpaths.append(p)
        wrec.append({k: w[k] for k in ("namespace", "session", "gz", "gz_sha256")})
    body = rm_path.parent / rm["ref"]["name"]
    if not body.is_file():
        return "vanished", "the reference body is not here"
    n, sha = sha256_file(body)
    if n != rm["ref"]["bytes"] or sha != rm["ref"]["sha256"]:
        return failure(out, c, source, "the reference body differs from its manifest", {"read": "rebuild"})
    dec, dec_sha = pmb_ref()
    sc = Scan()
    try:
        rb = dec.rebuild(body, rm["dictionary"], wpaths, on_line=sc.feed)
    except ValueError as ex:
        return failure(out, c, source, f"the rebuild failed: {ex}", {"read": "rebuild"})
    if rb["raw_sha256"] != c["raw_sha256"] or rb["raw_lines"] != c["raw_lines"]:
        return failure(out, c, source, "the rebuild differs from the source", {"read": "rebuild", **rb})
    r = sc.result(c["raw_sha256"], c["raw_lines"])
    read = {"read": "rebuild", "ref_manifest_sha256": sha256_file(rm_path)[1], "ref_sha256": rm["ref"]["sha256"],
            "witnesses": wrec, "decoder_sha256": dec_sha}
    return durable_write(out / (cid(c) + ".json"), entry_doc(c, source, tool, read, r)), r["reason"]


NAME_RE = re.compile(r"^(?P<stream>pmb?)_(?P<sid>.+)_(?P<hour>\d{10})_(?P<part>\d{3})(?P<kind>(?:\.[a-z]+)?)"
                     r"\.manifest\.json$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
CLAIM = ("session", "stream", "hour", "part", "status", "gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines")


def bad_identity(gz, gz_bytes, gz_sha, raw_sha, raw_lines, want_gz: str) -> Optional[str]:
    if gz != want_gz:
        return f"gz {gz!r} is not {want_gz}"
    if not (isinstance(gz_sha, str) and HEX64.match(gz_sha) and isinstance(raw_sha, str) and HEX64.match(raw_sha)):
        return "gz_sha256 or raw_sha256 is not a sha256"
    if not all(isinstance(x, int) and not isinstance(x, bool) and x >= 0 for x in (gz_bytes, raw_lines)):
        return "gz_bytes or raw_lines is not a count"
    return None


def chunk_identity(m: dict, ns: str, stream: str, sid: str, n: re.Match, fname: str) -> tuple[Optional[dict], str]:
    """A complete chunk manifest -> (identity, ''), or (None, the reason it is not this file's chunk)."""
    if m.get("stream") != stream or m.get("session") != sid:
        return None, "its stream or session is not the file name's"
    if str(m.get("hour")) != n["hour"] or not isinstance(m.get("part"), int) or m["part"] != int(n["part"]):
        return None, "its hour or part is not the file name's"
    why = bad_identity(m.get("gz"), m.get("gz_bytes"), m.get("gz_sha256"), m.get("raw_sha256"), m.get("raw_lines"),
                       fname[:-len(".manifest.json")] + ".jsonl.gz")
    return (None, why) if why else (ident(ns, m, fname), "")


def ref_identity(m: dict, ns: str, session_dir: Path, n: re.Match, fname: str) -> tuple[Optional[dict], str]:
    """A reference manifest -> (the compacted chunk's identity from its source block, ''), or (None, the reason)."""
    s = m.get("source")
    if not isinstance(s, dict) or s.get("namespace") != ns or s.get("session") != session_dir.name:
        return None, "its source block does not name this namespace and session"
    if not (isinstance(m.get("ref"), dict) and isinstance(m.get("witnesses"), list)):
        return None, "no ref or witnesses block"
    why = bad_identity(s.get("gz"), s.get("gz_bytes"), s.get("gz_sha256"), s.get("raw_sha256"), s.get("raw_lines"),
                       fname[:-len(".ref.manifest.json")] + ".jsonl.gz")
    if why:
        return None, why
    return {"namespace": ns, "session": n["sid"], "stream": "pmb", "hour": n["hour"], "part": int(n["part"]),
            "gz": s["gz"], "gz_bytes": s["gz_bytes"], "gz_sha256": s["gz_sha256"], "raw_sha256": s["raw_sha256"],
            "raw_lines": s["raw_lines"], "first_ordinal": None, "last_ordinal": None, "manifest": None}, ""


def read_json(p: Path) -> tuple[Optional[dict], str]:
    try:
        m = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return None, f"unreadable: {type(e).__name__}"
    return (m, "") if isinstance(m, dict) else (None, "not a JSON object")


def discover(raw: Path) -> tuple[dict, list]:
    """(chunks, findings).  chunks: {cid: identity} of every complete pm (dev) and pmb (second) chunk the box lists,
    from the chunk manifests and, for a pmb chunk whose manifest stage 3 has removed, from its reference manifest.
    findings: every other relevant manifest file (pm_* in dev, pmb_* in second), with its disposition:
      excluded  deliberately not a chunk: a manifest whose status is not complete, or a .recovered / .failed artefact
                (the day seal counts it as incomplete evidence);
      problem   unreadable, malformed, or contradicting its name, its directory or its chunk manifest (QMS #166 R1).
    A finding keeps its kind (chunk, ref, artefact, unknown), the name's chunk only when the name parses and its
    session is the directory's, and what the file claims (its identity fields) when it parses (QMS #166r1 R1).
    A missing namespace directory raises: an absent inventory is never read as an empty one."""
    chunks, findings, refs = {}, [], []
    for ns, stream in STREAMS.items():
        nd = raw / ns
        if not nd.is_dir():
            raise RuntimeError(f"{nd} is not a directory")
        for sd in sorted(nd.glob("session_*")):
            sid = sd.name[len("session_"):]
            for p in sorted(sd.glob(f"{stream}_*.manifest.json")):
                n = NAME_RE.match(p.name)
                m = None

                def find(disp: str, why: str) -> None:
                    ok = n is not None and n["stream"] == stream and n["sid"] == sid
                    kind = "unknown" if n is None else {"": "chunk", ".ref": "ref"}.get(n["kind"], "artefact")
                    src = (m.get("source") if kind == "ref" else m) if isinstance(m, dict) else None
                    findings.append({
                        "namespace": ns, "session_dir": sd.name, "file": p.name, "kind": kind,
                        "name": {"stream": n["stream"], "hour": n["hour"], "part": int(n["part"])} if ok else None,
                        "claimed": {k: src.get(k) for k in CLAIM} if isinstance(src, dict) else None,
                        "disposition": disp, "reason": why})
                if n is None or n["stream"] != stream:
                    find("problem", "not a chunk manifest name")
                    continue
                if n["sid"] != sid:
                    find("problem", "the file name's session is not the directory's")
                    continue
                kind = n["kind"]
                if kind in (".recovered", ".failed"):
                    find("excluded", f"a {kind[1:]} artefact, not a chunk")
                    continue
                if kind not in ("", ".ref") or (kind == ".ref" and stream != "pmb"):
                    find("problem", f"an unknown manifest kind {kind!r}")
                    continue
                m, why = read_json(p)
                if m is None:
                    find("problem", why)
                    continue
                if kind == "" and m.get("status") != "complete":
                    find("excluded", f"status {m.get('status')!r}")
                    continue
                c, why = chunk_identity(m, ns, stream, sid, n, p.name) if kind == "" else \
                    ref_identity(m, ns, sd, n, p.name)
                if c is None:
                    find("problem", why)
                elif kind == "":
                    chunks[cid(c)] = c
                else:
                    refs.append((sd, p.name, c))
    for sd, fname, c in refs:
        k = cid(c)
        if k not in chunks:
            chunks[k] = c
        elif any(chunks[k][x] != c[x] for x in ("gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines")):
            findings.append({"namespace": c["namespace"], "session_dir": sd.name, "file": fname, "kind": "ref",
                             "name": {"stream": "pmb", "hour": c["hour"], "part": c["part"]},
                             "claimed": {k2: c.get(k2) for k2 in CLAIM}, "disposition": "problem",
                             "reason": "it names another chunk than the chunk manifest"})
    return chunks, findings


def ref_listed(session_dir: Path, ns: str) -> list:
    """The compacted pmb chunks of a session directory whose reference manifests validate (the `ref` backfill)."""
    out = []
    for p in sorted(session_dir.glob("pmb_*.ref.manifest.json")):
        n = NAME_RE.match(p.name)
        m, _ = read_json(p)
        if n and m is not None and n["sid"] == session_dir.name[len("session_"):] and n["kind"] == ".ref":
            c, _ = ref_identity(m, ns, session_dir, n, p.name)
            if c is not None:
                out.append(c)
    return out


def disc_path(out: Path, f: dict) -> Path:
    return ledger_dir(out) / "discovery" / f["namespace"] / f["session_dir"] / (f["file"] + ".json")


def ref_moot(out: Path, d: dict) -> bool:
    """A problem in a reference manifest is moot once its chunk was read from its validated full manifest (QMS #166r1
    R1): the chunk's ledger record was listed from a full chunk manifest, is written, and its entry verifies against
    that identity and was read from the full gz.  Nothing else resolves a problem but its own file validating."""
    if d.get("kind") != "ref" or not d.get("name"):
        return False
    c = {"namespace": d["namespace"], "session": d["session_dir"][len("session_"):], **d["name"]}
    rec, _ = read_json(ledger_dir(out) / (cid(c) + ".json"))
    if rec is None or rec.get("state") != "written" or not (rec.get("chunk") or {}).get("manifest"):
        return False
    e, _ = entry_check(out, rec["chunk"])
    if e != "ok":
        return False
    entry = read_json(out / (cid(rec["chunk"]) + ".json"))[0] or {}
    return entry.get("read") == "gz"


def update_discovery(raw: Path, out: Path, findings: list) -> None:
    """One durable record per finding, never dropped (QMS #166 R1).  A problem stays open until its own file validates
    (or, for a reference manifest, its chunk was read from the validated full manifest: ref_moot); a matching name or
    an entry alone never resolves one (QMS #166r1 R1).  A file that has gone keeps its record, marked gone."""
    seen = set()
    for f in findings:
        p = disc_path(out, f)
        seen.add(p)
        state = "excluded" if f["disposition"] == "excluded" else "resolved" if ref_moot(out, f) else "open"
        old = read_json(p)[0] if p.exists() else None
        if old is None:
            replace_write(p, {**f, "state": state, "first_seen_utc": utc(), "updated_utc": utc()})
        elif (old.get("state"), old.get("reason")) != (state, f["reason"]) or old.get("file_gone_utc"):
            old.update(f, state=state, updated_utc=utc(), file_gone_utc=None)
            replace_write(p, old)
    for p in sorted((ledger_dir(out) / "discovery").glob("*/session_*/*.json")):
        if p in seen:
            continue
        d = read_json(p)[0]
        if d is None:
            raise RuntimeError(f"{p}: a discovery record that does not parse")
        if d["state"] == "resolved":
            continue
        if (raw / d["namespace"] / d["session_dir"] / d["file"]).exists():     # still here, no longer a finding
            d.update(state="resolved", updated_utc=utc(), why_resolved="the manifest now validates")
        elif d["state"] == "open" and ref_moot(out, d):
            d.update(state="resolved", updated_utc=utc(),
                     why_resolved="its chunk was read from the validated full chunk manifest")
        elif not d.get("file_gone_utc"):
            d.update(file_gone_utc=utc(), updated_utc=utc())
        else:
            continue
        replace_write(p, d)


def on_box(raw: Path, c: dict) -> bool:
    """The full gz, or for a pmb chunk its reference manifest, is on the box."""
    sd = raw / c["namespace"] / f"session_{c['session']}"
    return (sd / c["gz"]).is_file() or (c["stream"] == "pmb" and (sd / ref_name(c)).is_file())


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
    disc = {}
    for p in sorted((ledger_dir(out) / "discovery").glob("*/session_*/*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        disc[d["state"]] = disc.get(d["state"], 0) + 1
        if d["state"] == "open":
            attention.append({"manifest": f"{d['namespace']}/{d['session_dir']}/{d['file']}", "state": "discovery",
                              "reason": d["reason"], "file_gone_utc": d.get("file_gone_utc")})
    ad = ledger_dir(out) / "attempts"
    open_ = sorted(p.stem for p in ad.glob("*.json") if not (ad / f"{p.stem}.settled").exists())
    doc = {"tool": "chunk_mindex.py", "at_utc": utc(), "counts": counts, "discovery": disc,
           "oldest_pending_hour": oldest, "needs_attention": attention, "gone_by_session": gone, "open_attempts": open_}
    replace_write(out / ".status" / "ledger.json", doc)
    return doc


def cmd_ledger(raw: Path, out: Path) -> int:
    ad = ledger_dir(out) / "attempts"
    for p in sorted(ad.glob("*.json")):                     # step 5 of R4: a stale attempt without an outcome
        a = json.loads(p.read_text(encoding="utf-8"))
        if not (ad / f"{p.stem}.settled").exists() and time.time() > a["started"] + a["max_s"]:
            settle(out, p.stem, None, "interrupted")
    box, findings = discover(raw)
    update_discovery(raw, out, findings)
    seen, n_new = set(), 0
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
    print(f"chunk_mindex: ledger {n_new} new; {s['counts']}; discovery {s['discovery']}; oldest pending "
          f"{s['oldest_pending_hour']}")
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
                if c.get("manifest") and (sd / c["gz"]).is_file() and (sd / c["manifest"]).is_file():
                    man = json.loads((sd / c["manifest"]).read_text(encoding="utf-8"))
                    if man.get("gz_sha256") != c["gz_sha256"]:
                        what, detail = "conflict", "the manifest on the box names another gz_sha256"
                    else:
                        what, detail = index_one(c["namespace"], sd / c["gz"], man, out, "box", tool)
                elif c["stream"] == "pmb" and (sd / ref_name(c)).is_file():
                    what, detail = index_rebuild(c, sd / ref_name(c), raw, out, "box", tool)
                else:
                    what, detail = "vanished", None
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


def hold_heavy_lock(path: str) -> Optional[int]:
    """The heavy lock on a descriptor of this process (flock, as the worker and the restore take it), held until the
    process is gone, whatever ends the shell that launched it (QMS #166 R2).  None when another job holds it."""
    import fcntl                                            # Linux only (the box)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def cmd_run(raw: Path, out: Path, aid: str, max_n: int, max_s: int, deadline: float,
            lock: Optional[str] = None) -> int:
    """select, then batch, in the runner's capped scope; with --lock this process holds the heavy lock for its whole
    life (exit 75 when it is busy, before anything is selected)."""
    if lock is not None and hold_heavy_lock(lock) is None:
        print("chunk_mindex: the heavy lock is busy")
        return 75
    cmd_select(out, aid, max_n, max_s)
    if not (ledger_dir(out) / "attempts" / f"{aid}.json").exists():
        return 0
    return cmd_batch(raw, out, aid, deadline)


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
        if att is not None and "outcome" in att:              # settled before a crash left no .settled marker
            counts[att["outcome"]] = counts.get(att["outcome"], 0) + 1
            continue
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
                move(rec, "gone", f"attempt {aid}: {detail or 'the chunk left the box'}")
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
    a = sub.add_parser("run")
    a.add_argument("raw")
    a.add_argument("out")
    a.add_argument("id")
    a.add_argument("--max", type=int, required=True)
    a.add_argument("--max-s", type=int, required=True)
    a.add_argument("--deadline", type=float, required=True)
    a.add_argument("--lock")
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
    a = sub.add_parser("ref")
    a.add_argument("ref_manifest")
    a.add_argument("witness_root")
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
    if a.cmd == "run":
        return cmd_run(Path(a.raw), Path(a.out), a.id, a.max, a.max_s, a.deadline, a.lock)
    if a.cmd == "settle":
        return settle(Path(a.out), a.id, a.exit, a.scope_result)
    if a.cmd == "ref":
        rp = Path(a.ref_manifest)
        cs = [c for c in ref_listed(rp.parent, "second") if ref_name(c) == rp.name]
        if not cs:
            print("chunk_mindex: not the reference manifest of a pmb chunk of namespace second in its session directory")
            return 1
        try:
            what, detail = index_rebuild(cs[0], rp, Path(a.witness_root), Path(a.out), "drive", tool_sha256())
        except RuntimeError as e:
            print(f"chunk_mindex: {rp.name}: conflict: {e}")
            return 1
        print(f"chunk_mindex: {rp.name}: {what}{': ' + detail if detail else ''}")
        return 0 if what in ("written", "exists") else 1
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
