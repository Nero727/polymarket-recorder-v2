"""restore_test.py -- the restore test of recorder v4's raw archive from Drive alone (DESIGN_RESTORE.md revision 1,
section 2; QMS #127r1).  Nothing of the raw tree on the box is read: every object comes from Drive.

Scopes
  session:<ns>/<session id>  one closed session, anchored by its final session_manifest.json (the newest Drive state
                             snapshot holding final_sink_status): state closed, no declared loss or failure, closed
                             accounting, exactly chunks_finalised chunks (less this session's recoveries of other
                             sessions), every stream's restored lines == written, every ordinal 1..ordinal exactly once.
  day:<YYYYMMDD>[/<ns>]      one sealed UTC day of every session of both namespaces (or of one), anchored by the day seals
                             (rv4_seal.py, Drive <ns>/seal/<day>.json): exactly the sealed chunks, each equal to its
                             sealed identity, no other chunk of the day on Drive in a sealed session, per-stream lines as
                             sealed, every ordinal of each session's day range exactly once, and each session's
                             boundaries:
                               start  ordinal 1, or the previous seal's last + 1; a closed session that began before
                                      the first seal is marked closed_session_anchor, and the day passes only when the
                                      results directory holds a supervised session-scope pass of that session covering
                                      ordinals 1..(at least) its last ordinal of the day; otherwise the result is
                                      pending_dependency (QMS #128 R3);
                               end    the session's final ordinal (it ended in the day), or the next seal's first - 1;
                                      without the next seal the run is aborted before any download.
  chunk:<ns>/<session dir>/<pmb gz>   one backup chunk from its reference pair, against its sealed identity (the
                             canary re-check after its local deletion).
Per chunk: size and md5 of every downloaded file against the Drive listing (rclone lsjson); gz bytes and sha256 against
the anchor and the chunk manifest; streamed decompression gives raw_sha256 and raw_lines; every line's envelope carries
the session id and the chunk's stream (a fast field read, cross-checked by a full JSON parse of the first line and every
SAMPLE_EVERY-th); ordinals strictly increase within the chunk and match first/last; each ordinal is set in the session's
bitmap (already set = duplicate = failure).  pmb: the reference pair when Drive holds it, else the full chunk
(fallback); neither = failure.  A reference pair: body bytes and sha256 as its manifest; the manifest's source gz and raw
sha256 equal to the source manifest and the anchor; every witness (any day, any session) at its recorded size, sha256
and md5, the md5 equal to Drive's; the rebuild streams its lines through the same per-line checks and must give the
source raw_sha256 / raw_lines.
Bounds (R5): the worker runs under pmb_stage3.supervise (capped scope, RuntimeMaxSec, confirmed-empty termination,
scratch removed only then; admitted at free >= RESERVE_B + HEADROOM_B + SCRATCH_MAX_B, killed below RESERVE_B +
HEADROOM_B, above SCRATCH_MAX_B in scratch, or after TOTAL_MAX_S).  Every download is admitted against SCRATCH_MAX_B with
its Drive sizes (plus 1 MiB) and carries the same hard --max-transfer; a file leaves the scratch as soon as no remaining
check needs it.
Result: pass (the whole expected scope verified), failed (a content check failed; the failures are listed), aborted
(not verified: transfer, budget, missing neighbour seal, tool error) or pending_dependency (verified, but a required
closed-session restore has not passed).  Only pass is a pass; only pass exits 0.

Usage:
  restore_test.py supervise SCOPE OUT_DIR [--remote R]   (ubuntu, outside the cap; last output line = the result file)
  restore_test.py worker SCOPE --scratch D --result F --invocation I [--remote R] [--results-dir OUT_DIR]
"""
from __future__ import annotations

import functools
import gzip
import hashlib
import json
import re
import subprocess
import sys
import time
import zlib
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Optional

sys.path.insert(0, "/usr/local/lib/rv4prod")
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pmb_ref  # noqa: E402
import pmb_stage3 as S  # noqa: E402
from rv4_seal import CHUNK_RE  # noqa: E402

SCRATCH_MAX_B = 400_000_000                     # chunks are at most ~28 MB, a reference pair's witnesses ~80 MB
BATCH_B = 200_000_000                           # one download batch (one rclone call per namespace)
SLACK_B = 2 ** 20
TOTAL_MAX_S = 5 * 3600
DOWNLOAD_MAX_S = 900
SAMPLE_EVERY = 100_000
STREAMS = {"dev": {"book", "ctrl", "meta", "outcome", "pm", "ref", "spot"}, "second": {"ctrl", "spot", "pmb"}}
NS_ORDER = {"dev": 0, "second": 1}
ID_FIELDS = ("stream", "hour", "part", "gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines", "first_ordinal",
             "last_ordinal")
RESULTS = ("pass", "failed", "aborted", "pending_dependency")


class Fail(Exception):
    """A content check failed."""


class Abort(Exception):
    """The scope could not be verified (transfer, budget, missing neighbour seal)."""


def parse_scope(scope: str) -> tuple:
    kind, _, arg = scope.partition(":")
    if kind == "session" and re.fullmatch(r"(dev|second)/[0-9]+_[0-9a-f]+", arg):
        return ("session",) + tuple(arg.split("/"))
    m = re.fullmatch(r"(\d{8})(?:/(dev|second))?", arg) if kind == "day" else None
    if m:
        return ("day", m.group(1), m.group(2))
    if kind == "chunk":
        m = re.fullmatch(r"(dev|second)/(session_[0-9]+_[0-9a-f]+)/(pmb_[^/]+\.jsonl\.gz)", arg)
        if m:
            return ("chunk",) + m.groups()
    raise ValueError(f"scope {scope!r}: expected session:<ns>/<id>, day:<YYYYMMDD>[/<ns>] or "
                     "chunk:<ns>/<session dir>/<pmb gz>")


def scope_tag(scope: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "_", scope)[:100]


def day_shift(day: str, d: int) -> str:
    return (datetime.strptime(day, "%Y%m%d") + timedelta(days=d)).strftime("%Y%m%d")


# ------------------------------------------------------------------------------------------------------- Drive
def rclone_lsjson(path: str) -> Optional[list]:
    """Entries of one Drive directory (not recursive): Name, Size, IsDir, Hashes.md5; None when it does not exist."""
    try:
        p = subprocess.run(["rclone", "lsjson", "--hash", "--hash-type", "MD5", path], capture_output=True,
                           timeout=300)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise Abort(f"rclone lsjson {path}: {type(e).__name__}")
    if p.returncode == 3:                                   # rclone: directory not found
        return None
    if p.returncode != 0:
        raise Abort(f"rclone lsjson {path}: exit {p.returncode}: {p.stderr[-300:]!r}")
    return json.loads(p.stdout)


class Drive:
    """Drive listings (cached per directory) and budgeted downloads into scratch/<ns>/<dir>/<name>."""

    def __init__(self, remote: str, scratch: Path, lsjson: Callable = rclone_lsjson, copy: Callable = S.rclone_copy):
        self.remote, self.scratch, self.lsjson, self.copy = remote, scratch, lsjson, copy
        self.lists: dict = {}
        self.bytes = self.files = self.calls = 0

    def listing(self, ns: str, d: str) -> Optional[dict]:
        if (ns, d) not in self.lists:
            ents = self.lsjson(f"{self.remote}/{ns}/{d}")
            self.lists[(ns, d)] = None if ents is None else {e["Name"]: e for e in ents}
        return self.lists[(ns, d)]

    def entry(self, ns: str, rel: str) -> Optional[dict]:
        d, n = rel.rsplit("/", 1)
        e = (self.listing(ns, d) or {}).get(n)
        return e if e and not e.get("IsDir") else None

    def path(self, ns: str, rel: str) -> Path:
        return self.scratch / ns / rel

    def size(self, ns: str, rel: str) -> int:
        e = self.entry(ns, rel)
        if e is None:
            raise Fail(f"{ns}/{rel} is not on Drive")
        return int(e["Size"])

    def fetch(self, ns: str, rels: list) -> None:
        need = [r for r in dict.fromkeys(rels) if not self.path(ns, r).exists()]
        if not need:
            return
        declared = sum(self.size(ns, r) for r in need) + SLACK_B
        if S.dir_bytes(self.scratch) + declared > SCRATCH_MAX_B:
            raise Abort(f"download of {len(need)} file(s), {declared} bytes, exceeds the scratch budget")
        try:
            self.copy(f"{self.remote}/{ns}", need, self.scratch / ns, declared, DOWNLOAD_MAX_S)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, OSError) as e:
            raise Abort(f"rclone copy: {type(e).__name__}: {str(e)[:200]}")
        self.calls += 1
        self.files += len(need)
        self.bytes += declared - SLACK_B

    def check(self, ns: str, rel: str) -> Path:
        """The downloaded file equals Drive's listing (size and md5)."""
        p, e = self.path(ns, rel), self.entry(ns, rel)
        if e is None or not p.is_file():
            raise Fail(f"{ns}/{rel} was not downloaded")
        if p.stat().st_size != int(e["Size"]) or S.md5_file(p) != (e.get("Hashes") or {}).get("md5"):
            raise Fail(f"{ns}/{rel}: the downloaded bytes differ from the Drive listing (size or md5)")
        return p

    def load_json(self, ns: str, rel: str):
        self.fetch(ns, [rel])
        try:
            return json.load(open(self.check(ns, rel)))
        except ValueError:
            raise Fail(f"{ns}/{rel} is not valid JSON")

    def drop(self, ns: str, rel: str) -> None:
        self.path(ns, rel).unlink(missing_ok=True)


# ------------------------------------------------------------------------------------------------- line checks
class Bitmap:
    def __init__(self, lo: int, hi: int):
        self.lo, self.hi = lo, hi
        self.bits = bytearray((hi - lo + 1 + 7) // 8) if hi >= lo else bytearray()
        self.dups = self.outside = 0

    def mark(self, o: int) -> bool:
        x = o - self.lo
        if x < 0 or o > self.hi:
            self.outside += 1
            return False
        b, m = self.bits[x >> 3], 1 << (x & 7)
        if b & m:
            self.dups += 1
            return False
        self.bits[x >> 3] = b | m
        return True

    def count(self) -> int:
        return int.from_bytes(self.bits, "little").bit_count()

    def missing(self, k: int = 5) -> list:
        out = []
        for i, b in enumerate(self.bits):
            if b != 0xFF:
                for j in range(8):
                    o = self.lo + i * 8 + j
                    if o <= self.hi and not b & (1 << j):
                        out.append(o)
                        if len(out) >= k:
                            return out
        return out


class Lines:
    """Per-line envelope and ordinal checks of one chunk; ordinals go into the session's bitmap."""

    def __init__(self, bm: Bitmap, sid: str, stream: str, first: int, last: int):
        self.bm, self.sid, self.stream, self.first, self.last = bm, sid, stream, first, last
        self.tag = f',"s":"{sid}","st":"{stream}",'.encode()
        self.prev, self.n, self.nerr, self.errors = 0, 0, 0, []

    def err(self, msg: str) -> None:
        self.nerr += 1
        if len(self.errors) < 5:
            self.errors.append(msg)

    def line(self, ln: bytes) -> None:
        self.n = n = self.n + 1
        k = ln.find(b',"s":"')                                # the first one is the envelope's (strings escape '"')
        i = ln.find(b',"o":')
        if k < 0 or i < k or not ln.startswith(b'{"v":') or not ln.startswith(self.tag, k):
            self.err(f"line {n}: envelope without this session and stream")
            return
        try:
            o = int(ln[i + 5:ln.find(b",", i + 5)])
        except ValueError:
            self.err(f"line {n}: no integer ordinal")
            return
        if n == 1 or n % SAMPLE_EVERY == 0:
            try:
                e = json.loads(ln)
            except ValueError:
                e = None
            if not isinstance(e, dict) or (e.get("s"), e.get("st"), e.get("o")) != (self.sid, self.stream, o):
                self.err(f"line {n}: the fast field read differs from the JSON parse")
        if n == 1:
            if o != self.first:
                self.err(f"first ordinal {o}, expected {self.first}")
        elif o <= self.prev:
            self.err(f"line {n}: ordinal {o} does not increase")
        self.prev = o
        if not self.bm.mark(o):
            self.err(f"line {n}: ordinal {o} is a duplicate or outside {self.bm.lo}..{self.bm.hi}")

    def finish(self) -> None:
        if self.n and self.prev != self.last:
            self.err(f"last ordinal {self.prev}, expected {self.last}")
        if self.nerr:
            raise Fail(f"{self.nerr} line error(s): {self.errors}")


def scan_gz(path: Path, on_line: Callable[[bytes], None]) -> tuple[str, int]:
    """(raw sha256, newline count) of a gz, every line handed to on_line (without its newline)."""
    h, n, carry = hashlib.sha256(), 0, b""
    with gzip.open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
            parts = (carry + b).split(b"\n")
            carry = parts.pop()
            for ln in parts:
                on_line(ln)
            n += len(parts)
    if carry:
        raise Fail(f"{len(carry)} bytes after the last newline")
    return h.hexdigest(), n


# ---------------------------------------------------------------------------------------------------- planning
class Run:
    def __init__(self, drive: Drive, scope: tuple, res: dict):
        self.drive, self.scope, self.res = drive, scope, res
        self.units: list = []
        self.bitmaps: dict = {}                               # (ns, sid) -> Bitmap
        self.expect_streams: dict = {}                        # (ns, sid) -> {stream: lines}
        self.got_streams: dict = {}
        self.witness_ok: set = set()

    def fail(self, msg: str) -> None:
        f = self.res["failures"]
        f.append(msg[:500])
        if len(f) >= 200:
            raise Fail("200 failures: stopped")

    def identities(self, ns: str, sdir: str, names: list) -> list:
        """The chunk manifests from Drive (one batch), each complete and consistent with its name."""
        rels = [f"{sdir}/{n}" for n in names]
        self.drive.fetch(ns, rels)
        out = []
        for rel in rels:
            try:
                m = json.load(open(self.drive.check(ns, rel)))
            except ValueError:
                self.fail(f"{ns}/{rel} is not valid JSON")
                continue
            except Fail as e:
                self.fail(str(e))
                continue
            g = CHUNK_RE.match(rel.split("/")[1])
            if (m.get("status") != "complete" or m.get("session") != sdir[len("session_"):] or m.get("stream") !=
                    g.group("stream") or m.get("hour") != g.group("hour") or m.get("part") != int(g.group("part"))
                    or m.get("gz") != rel.split("/")[1][:-len(".manifest.json")] + ".jsonl.gz"):
                self.fail(f"{ns}/{rel}: not a complete manifest consistent with its name")
                continue
            out.append(({k: m.get(k) for k in ID_FIELDS}, m))
            self.drive.drop(ns, rel)
        return out

    def add_units(self, ns: str, sdir: str, idents: list) -> None:
        """One unit per chunk: the full chunk, or for pmb the reference pair when Drive holds it."""
        sid = sdir[len("session_"):]
        refs = []
        for idn in idents:
            stem = idn["gz"][:-len(".jsonl.gz")]
            if idn["stream"] not in STREAMS[ns]:
                self.fail(f"{ns}/{sdir}/{idn['gz']}: stream {idn['stream']} is not expected in {ns}")
                continue
            u = {"ns": ns, "sdir": sdir, "sid": sid, "id": idn, "hour": idn["hour"]}
            if idn["stream"] == "pmb" and self.drive.entry(ns, f"{sdir}/{stem}.ref.gz") and \
                    self.drive.entry(ns, f"{sdir}/{stem}.ref.manifest.json"):
                u.update(kind="ref", files=[(ns, f"{sdir}/{stem}.ref.gz")])
                refs.append(u)
            elif self.drive.entry(ns, f"{sdir}/{idn['gz']}"):
                u.update(kind="plain", files=[(ns, f"{sdir}/{idn['gz']}")])
            elif idn["stream"] == "pmb":
                self.fail(f"{ns}/{sdir}/{idn['gz']}: neither its reference pair nor the full chunk is on Drive")
                continue
            else:
                self.fail(f"{ns}/{sdir}/{idn['gz']} is not on Drive")
                continue
            self.units.append(u)
        if refs:                                              # reference manifests: one batch
            mrels = [f"{sdir}/{u['id']['gz'][:-len('.jsonl.gz')]}.ref.manifest.json" for u in refs]
            self.drive.fetch(ns, mrels)
            for u, rel in zip(refs, mrels):
                try:
                    rm = json.load(open(self.drive.check(ns, rel)))
                    wits = [("dev", f"{w['session']}/{w['gz']}") for w in rm["witnesses"]]
                    for f in wits:
                        self.drive.size(*f)                   # every witness is on Drive (Fail otherwise)
                except (Fail, ValueError, KeyError, TypeError) as e:
                    self.fail(f"{ns}/{rel}: {type(e).__name__}: {e}")
                    self.units.remove(u)
                    continue
                u["rm"] = rm
                u["files"] += wits
                self.drive.drop(ns, rel)

    def chunk_names(self, ns: str, sdir: str, day: Optional[str]) -> tuple[list, list]:
        """(chunk manifest names, failure/recovery artefacts) of a session directory on Drive (hours of `day` only)."""
        lst = self.drive.listing(ns, sdir)
        if lst is None:
            raise Fail(f"{ns}/{sdir} is not on Drive")
        sid = sdir[len("session_"):]
        mans, arts, gzs = [], [], set()
        for n in sorted(lst):
            g = CHUNK_RE.match(n)
            if g and g.group("session") == sid and (day is None or g.group("hour").startswith(day)):
                if g.group("kind") == "manifest.json":
                    mans.append(n)
                elif g.group("kind") == "jsonl.gz":
                    gzs.add(n)
            elif (".failed." in n or ".recovered." in n) and (day is None or f"_{day}" in n):
                arts.append(n)
        for n in sorted(gzs - {m[:-len(".manifest.json")] + ".jsonl.gz" for m in mans}):
            self.fail(f"{ns}/{sdir}/{n}: a chunk on Drive without its manifest")
        return mans, arts

    # -------------------------------------------------------------------------------------------- scopes
    def plan_session(self, ns: str, sid: str) -> None:
        sdir = f"session_{sid}"
        days = sorted((n for n, e in (self.drive.listing(ns, "state") or {}).items() if e.get("IsDir")), reverse=True)
        anchor = None
        for d in days[:14]:
            if self.drive.entry(ns, f"state/{d}/{sdir}.session_manifest.json"):
                m = self.drive.load_json(ns, f"state/{d}/{sdir}.session_manifest.json")
                if isinstance(m, dict) and isinstance(m.get("final_sink_status"), dict):
                    anchor = (d, m)
                    break
        if anchor is None:
            raise Fail(f"no final session manifest of {ns}/{sid} in the Drive state snapshots")
        d, m = anchor
        fs = m["final_sink_status"]
        n, written, acc = fs.get("ordinal"), fs.get("written") or {}, fs.get("accounting") or {}
        rec = [r for r in (m.get("recovered") or []) if isinstance(r, dict) and "original_sha256" in r]
        want = (fs.get("chunks_finalised") or 0) - len(rec)
        self.res["anchor"] = {"state_snapshot": f"{ns}/state/{d}/{sdir}.session_manifest.json", "ordinal": n,
                              "chunks_finalised": fs.get("chunks_finalised"), "recoveries_of_other_sessions": len(rec),
                              "written": written, "clean": m.get("clean"), "cleanup_errors": m.get("cleanup_errors")}
        if fs.get("state") != "closed":
            raise Fail(f"final sink state {fs.get('state')!r}, not closed")
        for k in ("dropped", "unwritten", "rejected_after_close", "failures"):
            if any((fs.get(k) or {}).values()):
                raise Fail(f"declared {k} {fs.get(k)}: those records have no archived ordinal (R2)")
        if not isinstance(n, int) or n < 1 or sum(written.values()) != n or fs.get("durable_ordinal") != n:
            raise Fail(f"ordinal {n}, written {sum(written.values())}, durable {fs.get('durable_ordinal')} disagree")
        if set(acc) != set(written) or not all(a.get("closes") and a.get("out") == written[s] for s, a in acc.items()):
            raise Fail("the per-stream accounting does not close on written")
        mans, arts = self.chunk_names(ns, sdir, None)
        for a in arts:
            self.fail(f"{ns}/{sdir}/{a}: a failure or recovery artefact")
        if len(mans) != want:
            self.fail(f"{len(mans)} chunk manifests on Drive, the anchor says {want}")
        self.add_units(ns, sdir, [i for i, _ in self.identities(ns, sdir, mans)])
        self.bitmaps[(ns, sid)] = Bitmap(1, n)
        self.expect_streams[(ns, sid)] = dict(written)

    def plan_day(self, day: str, only_ns: Optional[str] = None) -> None:
        prev_day, next_day = day_shift(day, -1), day_shift(day, 1)
        seals = {}
        self.res["scope_coverage"] = (f"partial: namespace {only_ns} only (not a combined-day check)" if only_ns
                                      else "both namespaces")             # QMS #129 R6
        for ns in (only_ns,) if only_ns else ("dev", "second"):   # all anchors and boundaries before any download
            lst = self.drive.listing(ns, "seal") or {}
            if f"{day}.json" not in lst:
                raise Fail(f"no seal of {ns} {day} on Drive (unsealed)")
            seal = self.drive.load_json(ns, f"seal/{day}.json")
            if seal.get("status") not in ("complete", "empty") or seal.get("namespace") != ns or seal.get("day") != day:
                raise Fail(f"seal {ns}/{day} is {seal.get('status')!r}: "
                           f"{[r for s in seal.get('sessions', {}).values() for r in s.get('reasons', [])][:5]}")
            prev = self.drive.load_json(ns, f"seal/{prev_day}.json") if f"{prev_day}.json" in lst else None
            nxt = self.drive.load_json(ns, f"seal/{next_day}.json") if f"{next_day}.json" in lst else None
            seals[ns] = (seal, prev, nxt)
            for sid, s in seal["sessions"].items():
                self.res["boundaries"][f"{ns}/{sid}"] = self.boundaries(ns, sid, s, prev, nxt)
        for ns, (seal, _, _) in seals.items():
            for sid, s in seal["sessions"].items():
                sdir = f"session_{sid}"
                if s["lines"] != s["last_ordinal"] - s["first_ordinal"] + 1:
                    self.fail(f"seal {ns}/{day} {sid}: lines do not cover its range")
                sealed = {c["gz"][:-len(".jsonl.gz")] + ".manifest.json": c for c in s["chunks"]}
                mans, arts = self.chunk_names(ns, sdir, day)
                for a in arts:
                    self.fail(f"{ns}/{sdir}/{a}: a failure or recovery artefact of the day")
                for n in sorted(set(mans) - set(sealed)):
                    self.fail(f"{ns}/{sdir}/{n}: a chunk of the day on Drive that the seal does not list")
                for n in sorted(set(sealed) - set(mans)):
                    self.fail(f"{ns}/{sdir}/{n}: sealed, its manifest is not on Drive")
                idents = []
                for idn, _ in self.identities(ns, sdir, sorted(set(sealed) & set(mans))):
                    want = {k: sealed[idn["gz"][:-len(".jsonl.gz")] + ".manifest.json"].get(k) for k in ID_FIELDS}
                    if idn != want:
                        self.fail(f"{ns}/{sdir}/{idn['gz']}: the Drive manifest differs from the sealed identity")
                    else:
                        idents.append(idn)
                self.add_units(ns, sdir, idents)
                self.bitmaps[(ns, sid)] = Bitmap(s["first_ordinal"], s["last_ordinal"])
                self.expect_streams[(ns, sid)] = dict(s["streams"])

    def boundaries(self, ns: str, sid: str, s: dict, prev: Optional[dict], nxt: Optional[dict]) -> dict:
        first, last = s["first_ordinal"], s["last_ordinal"]
        ps = (prev or {}).get("sessions", {}).get(sid)
        if first == 1:
            start = "session start (ordinal 1)"
        elif ps is not None:
            if ps.get("status") != "complete" or ps.get("last_ordinal") != first - 1:
                raise Fail(f"{ns}/{sid}: first ordinal {first} does not adjoin the previous seal's {ps.get('last_ordinal')}")
            start = "previous seal"
        elif (s.get("adjacency") or {}).get("closed_session_anchor"):
            start = "closed_session_anchor"
            self.res["closed_session_dependencies"].append(f"{ns}/{sid}")
        else:
            raise Fail(f"{ns}/{sid}: the start boundary cannot be verified (no previous seal, not ordinal 1)")
        if (s.get("end") or {}).get("session_ends_in_day"):
            if s["end"].get("final_ordinal") != last:
                raise Fail(f"{ns}/{sid}: last ordinal {last} is not the session's final {s['end'].get('final_ordinal')}")
            end = "session end (final ordinal)"
        elif nxt is None:
            raise Abort(f"{ns}/{sid}: the next day's seal is not on Drive yet; the end boundary cannot be verified")
        else:
            ns_ = nxt.get("sessions", {}).get(sid)
            if ns_ is None or ns_.get("first_ordinal") != last + 1:
                raise Fail(f"{ns}/{sid}: the next seal does not continue at {last + 1}")
            end = "next seal"
        return {"first": first, "last": last, "start": start, "end": end}

    def plan_chunk(self, ns: str, sdir: str, gz: str) -> None:
        g = CHUNK_RE.match(gz)
        if not g or g.group("kind") != "jsonl.gz":
            raise Fail(f"{gz}: not a chunk name")
        day, sid = g.group("hour")[:8], sdir[len("session_"):]
        if f"{day}.json" not in (self.drive.listing(ns, "seal") or {}):
            raise Fail(f"no seal of {ns} {day} on Drive")
        seal = self.drive.load_json(ns, f"seal/{day}.json")
        if seal.get("status") != "complete":
            raise Fail(f"seal {ns}/{day} is {seal.get('status')!r}")
        idn = next((c for c in seal.get("sessions", {}).get(sid, {}).get("chunks", []) if c["gz"] == gz), None)
        if idn is None:
            raise Fail(f"{ns}/{sdir}/{gz} is not in its day's seal")
        man = gz[:-len(".jsonl.gz")] + ".manifest.json"
        got = self.identities(ns, sdir, [man])
        if not got or got[0][0] != {k: idn.get(k) for k in ID_FIELDS}:
            raise Fail(f"{ns}/{sdir}/{man} differs from the sealed identity")
        self.add_units(ns, sdir, [got[0][0]])
        if len(self.units) != 1 or self.units[0]["kind"] != "ref":
            raise Fail(f"{ns}/{sdir}/{gz}: its reference pair is not on Drive")
        self.bitmaps[(ns, sid)] = Bitmap(idn["first_ordinal"], idn["last_ordinal"])
        self.expect_streams[(ns, sid)] = {idn["stream"]: idn["raw_lines"]}

    # ------------------------------------------------------------------------------------------- execution
    def execute(self) -> None:
        self.units.sort(key=lambda u: (u["hour"], NS_ORDER[u["ns"]], u["id"]["first_ordinal"]))
        uses = Counter(f for u in self.units for f in u["files"])
        for i, u in enumerate(self.units):
            batch, size = {}, 0
            room = min(BATCH_B, SCRATCH_MAX_B - S.dir_bytes(self.drive.scratch) - 4 * SLACK_B)
            for j in range(i, min(len(self.units), i + 64)):
                add = [f for f in self.units[j]["files"] if not self.drive.path(*f).exists()
                       and f[1] not in batch.get(f[0], [])]
                sz = sum(self.drive.size(*f) for f in add)
                if j > i and size + sz > room:
                    break
                for f in add:
                    batch.setdefault(f[0], []).append(f[1])
                size += sz
            for ns, rels in batch.items():
                self.drive.fetch(ns, rels)
            where = f"{u['ns']}/{u['sdir']}/{u['id']['gz']}"
            try:
                n = self.verify_ref(u) if u["kind"] == "ref" else self.verify_plain(u)
                k = (u["ns"], u["sid"])
                self.got_streams.setdefault(k, Counter())[u["id"]["stream"]] += n
                self.res["chunks_verified"] += 1
                self.res["pmb"]["reference_pairs" if u["kind"] == "ref" else "full_chunks"] += u["id"]["stream"] == "pmb"
            except Fail as e:
                self.fail(f"{where}: {e}")
            except (OSError, EOFError, zlib.error, ValueError, KeyError) as e:
                self.fail(f"{where}: unreadable: {type(e).__name__}: {str(e)[:200]}")
            for f in u["files"]:
                uses[f] -= 1
                if uses[f] == 0:
                    self.drive.drop(*f)

    def verify_plain(self, u: dict) -> int:
        idn = u["id"]
        p = self.drive.check(*u["files"][0])
        if p.stat().st_size != idn["gz_bytes"] or S.sha256_file(p) != idn["gz_sha256"]:
            raise Fail("gz bytes or sha256 differ from the anchored identity")
        chk = Lines(self.bitmaps[(u["ns"], u["sid"])], u["sid"], idn["stream"], idn["first_ordinal"], idn["last_ordinal"])
        sha, n = scan_gz(p, chk.line)
        chk.finish()
        if sha != idn["raw_sha256"] or n != idn["raw_lines"]:
            raise Fail(f"raw sha256 / lines ({n}) differ from the anchored identity ({idn['raw_lines']})")
        return n

    def verify_ref(self, u: dict) -> int:
        idn, rm = u["id"], u["rm"]
        src = rm.get("source") or {}
        if src.get("gz_sha256") != idn["gz_sha256"] or src.get("raw_sha256") != idn["raw_sha256"]:
            raise Fail("the reference manifest's source differs from the source manifest / anchor")
        body = self.drive.check(*u["files"][0])
        if body.stat().st_size != rm["ref"]["bytes"] or S.sha256_file(body) != rm["ref"]["sha256"]:
            raise Fail("the reference body differs from its manifest")
        wpaths = []
        for w, f in zip(rm["witnesses"], u["files"][1:]):
            p = self.drive.check(*f)
            if f not in self.witness_ok:
                if p.stat().st_size != w["gz_bytes"] or S.sha256_file(p) != w["gz_sha256"]:
                    raise Fail(f"witness {f[1]} differs from its recorded identity")
                if (self.drive.entry(*f).get("Hashes") or {}).get("md5") != w["md5"]:
                    raise Fail(f"witness {f[1]}: the Drive md5 differs from the md5 recorded at compaction")
                self.witness_ok.add(f)
                self.res["witnesses_verified"] += 1
            wpaths.append(p)
        chk = Lines(self.bitmaps[(u["ns"], u["sid"])], u["sid"], idn["stream"], idn["first_ordinal"], idn["last_ordinal"])
        try:
            rb = pmb_ref.rebuild(body, rm["dictionary"], wpaths, on_line=chk.line)
        except ValueError as e:
            raise Fail(f"rebuild: {e}")
        chk.finish()
        if rb["raw_sha256"] != idn["raw_sha256"] or rb["raw_lines"] != idn["raw_lines"]:
            raise Fail(f"the rebuild ({rb['raw_lines']} lines) differs from the source ({idn['raw_lines']})")
        return rb["raw_lines"]

    def conclude(self) -> None:
        for (ns, sid), bm in self.bitmaps.items():
            size = bm.hi - bm.lo + 1
            c = bm.count()
            got = dict(self.got_streams.get((ns, sid), {}))
            self.res["sessions"][f"{ns}/{sid}"] = {"range": [bm.lo, bm.hi], "ordinals_seen": c,
                                                   "duplicates": bm.dups, "outside": bm.outside, "streams": got}
            if bm.dups or bm.outside:
                self.fail(f"{ns}/{sid}: {bm.dups} duplicate and {bm.outside} out-of-range ordinal(s)")
            if self.scope[0] != "chunk" and c != size:
                self.fail(f"{ns}/{sid}: {size - c} ordinal(s) of {bm.lo}..{bm.hi} missing, first {bm.missing()}")
            if got != self.expect_streams[(ns, sid)]:
                self.fail(f"{ns}/{sid}: lines per stream {got} differ from the anchor {self.expect_streams[(ns, sid)]}")


def dependency_pass(results_dir: Optional[Path], dep: str, last: int) -> Optional[str]:
    """QMS #128 R3: the name of a supervised session-scope pass of `dep` (<ns>/<sid>) whose verified ordinals are
    exactly 1..N with N >= last, or None."""
    if results_dir is None or not results_dir.is_dir():
        return None
    for p in sorted(results_dir.glob(f"restore_{scope_tag('session:' + dep)}_*.json")):
        try:
            r = json.loads(p.read_text())
        except (OSError, ValueError):
            continue
        s = (r.get("sessions") or {}).get(dep) or {}
        rng = s.get("range") or [0, 0]
        if (r.get("result") == "pass" and r.get("scope") == f"session:{dep}" and r.get("invocation")
                and isinstance(r.get("supervised_at"), (int, float)) and not r.get("failures")
                and rng[0] == 1 and s.get("ordinals_seen") == rng[1] >= last):
            return p.name
    return None


def worker(scope: str, scratch: Path, result_path: Path, invocation: str, remote: str,
           lsjson: Callable = rclone_lsjson, copy: Callable = S.rclone_copy,
           results_dir: Optional[Path] = None) -> dict:
    t0 = time.time()
    res = {"tool": "restore_test.py", "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
           "decoder": "pmb_ref.py", "decoder_sha256": hashlib.sha256(Path(pmb_ref.__file__).read_bytes()).hexdigest(),
           "invocation": invocation, "scope": scope, "remote": remote, "at": t0, "result": None, "why": None,
           "failures": [], "chunks_verified": 0, "witnesses_verified": 0, "pmb": {"reference_pairs": 0, "full_chunks": 0},
           "sessions": {}, "boundaries": {}, "closed_session_dependencies": []}
    drive = Drive(remote, scratch, lsjson, copy)
    try:
        sc = parse_scope(scope)
        run = Run(drive, sc, res)
        {"session": run.plan_session, "day": run.plan_day, "chunk": run.plan_chunk}[sc[0]](*sc[1:])
        res["chunks_planned"] = len(run.units)
        run.execute()
        run.conclude()
        res["result"] = "failed" if res["failures"] else "pass"
        if res["result"] == "pass" and res["closed_session_dependencies"]:     # QMS #128 R3
            ev = {d: dependency_pass(results_dir, d, res["boundaries"][d]["last"])
                  for d in res["closed_session_dependencies"]}
            res["dependency_evidence"] = ev
            if not all(ev.values()):
                res.update(result="pending_dependency",
                           why=f"no passing session restore yet for {[d for d, e in ev.items() if not e]}")
    except Fail as e:
        res["failures"].append(str(e)[:500])
        res["result"] = "failed"
    except Abort as e:
        res.update(result="aborted", why=str(e)[:500])
    except Exception as e:  # noqa: BLE001 - a tool error is never a pass
        res.update(result="aborted", why=f"tool error: {type(e).__name__}: {str(e)[:300]}")
    finally:
        res.update(download_bytes=drive.bytes, download_files=drive.files, download_calls=drive.calls,
                   duration_s=round(time.time() - t0, 1))
        tmp = result_path.with_name(result_path.name + ".tmp")
        tmp.write_text(json.dumps(res, indent=1))
        tmp.replace(result_path)
    return res


def supervise(scope: str, out_dir: str, remote: str, **kw) -> tuple[dict, Path]:
    parse_scope(scope)

    def argv(inv: str, scratch: Path, wres: Path) -> list:
        return ["worker", scope, "--scratch", str(scratch), "--result", str(wres), "--invocation", inv,
                "--remote", remote, "--results-dir", str(out_dir)]
    kw.setdefault("launcher", functools.partial(S.scope_launcher, script=str(Path(__file__).resolve()),
                                                runtime_s=TOTAL_MAX_S))
    return S.supervise(out_dir, argv, f"restore_{scope_tag(scope)}", "rv4-restore", total_max_s=TOTAL_MAX_S,
                       scratch_max_b=SCRATCH_MAX_B, results=RESULTS, **kw)


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["supervise", "worker"])
    ap.add_argument("scope")
    ap.add_argument("out", nargs="?")
    ap.add_argument("--scratch")
    ap.add_argument("--result")
    ap.add_argument("--invocation")
    ap.add_argument("--remote", default="drive:Recorder v4 raw")
    ap.add_argument("--results-dir")
    a = ap.parse_args()
    if a.cmd == "worker":
        r = worker(a.scope, Path(a.scratch), Path(a.result), a.invocation, a.remote,
                   results_dir=Path(a.results_dir) if a.results_dir else None)
        sys.exit(0 if r["result"] == "pass" else 2)
    r, path = supervise(a.scope, a.out, a.remote)
    print(json.dumps({k: r.get(k) for k in ("invocation", "result", "why", "chunks_verified")} |
                     {"failures": r.get("failures", [])[:5]}))
    print(path)                                               # last line: this run's result file
    sys.exit(0 if r["result"] == "pass" else 2)
