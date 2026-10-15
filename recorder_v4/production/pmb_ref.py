"""pmb_ref.py -- lossless reference compaction of the aux Polymarket backup stream (rev 7 stage 2; DESIGN_REV7.md
revision 3; QMS #120).

The aux process (namespace `second`) writes a second, independent Polymarket connection as stream `pmb`; almost every
backup message is byte-identical to a message of the main recorder's `pm` stream (namespace `dev`).  For each final
pmb chunk this tool writes a reference pair next to it:
  <stem>.ref.gz             the chunk's lines, coded: per line a shape id (dictionary of (key, type) tuples), a mask of
                            the dictionary-coded fields (strings/bools/None) that differ from the previous line plus
                            their ids, ints as deltas, floats as IEEE-754 bit deltas, all varints; the payload as
                            REF(witness index, line number) of a byte-identical main pm payload of the same market
                            within +-30 s of monotonic receive time (CLOCK_MONOTONIC is shared by the processes on the
                            box) or as LIT(its JSON string literal); a line that does not round-trip through compact
                            JSON is kept whole (RAW).
  <stem>.ref.manifest.json  format, encoder sha256, source identity {gz, gz_bytes, gz_sha256, raw_sha256, raw_lines},
                            witnesses [{namespace, session, gz, gz_bytes, gz_sha256, raw_sha256, md5}], ref {name,
                            bytes, sha256 of the compressed body}, the dictionaries, statistics and the rebuild result.
Before publication the chunk is rebuilt from the body and the local witness files (streamed: sha256 and line count
only, nothing expanded on disk) and must equal the source manifest's raw_sha256 and raw_lines; the source chunk and
every witness are verified against their own manifests first.  Publication: body, then manifest (the commit marker),
each written to a ".refwip" file (never matched by the raw sink's recovery globs), fsynced and renamed.  A pair is
complete when both files exist, the body's sha256 equals the manifest's and the rebuild is verified.
Stage 2 deletes nothing except its own uncommitted .refwip files.

Disk and time bounds (QMS #120 S2-R2b, #121, #121r1): the run starts only with >= ADMIT_FREE_B free; a chunk starts
only with >= RESERVE_B + its source gz size + MANIFEST_MAX_B + HEADROOM_B free.  A guard (free space >= RESERVE_B +
HEADROOM_B, and the chunk's time limit CHUNK_MAX_S or the run's --max-minutes deadline, whichever is first) runs
immediately BEFORE every explicit write of an encoded batch (a batch is flushed every 2,000 lines or once it passes
1 MiB, so it can exceed 1 MiB by one record; the final batch too), before the successful close of the compressor and
before the manifest write, at every phase boundary, and cooperatively every 2,000 lines read per input file (the
source and the body each have their own counter, every witness file its own).  The checks are cooperative, not a
hard bound on work or time: hashing, serialization and window eviction run between checks, and when a guard aborts,
the compressor still flushes its pending output while the exception unwinds (that output belongs to batches the guard
had admitted; the body is then removed).  HEADROOM_B covers about two minutes of all capture at the 2026-10-15 peak
(~4 MB/s raw).  Output is bounded: the body by the source gz size (a rejection condition checked after each write),
the manifest by MANIFEST_MAX_B (serialized and measured before it is written).  An abort removes only the
attempt's .refwip files.  The rebuild never writes.  Memory: the rebuild holds witness payloads for
the +-(30 + 5) s window only, capped at MAX_WINDOW_BYTES (the chunk is skipped above it; the source stays).

Usage:  pmb_ref.py compact RAW_ROOT [--aux-ns second] [--main-ns dev] [--max-chunks 20] [--max-minutes 45]
        pmb_ref.py verify REF_MANIFEST RAW_ROOT      (rebuild one pair from local witnesses; exit 0 when identical)
Prints one JSON line per chunk and a summary line.  Exit 0 = nothing failed; 2 = a chunk failed or was skipped.
"""
from __future__ import annotations

import gzip
import hashlib
import heapq
import json
import os
import shutil
import struct
import sys
import time
from collections import defaultdict, deque
from pathlib import Path
from typing import Callable, Iterator, Optional

FORMAT = 1                                       # (no pair has been published in any earlier format)
W_NS = 30 * 10 ** 9                             # identical payloads are referenced within +-30 s of receive time
MARGIN_NS = 5 * 10 ** 9                         # tolerance for receive-time jitter between lines of one chunk
MAX_WINDOW_BYTES = 160 * 2 ** 20
ADMIT_FREE_B = 8_000_000_000
RESERVE_B = 6_000_000_000
HEADROOM_B = 500_000_000                        # ~2 min of all capture at the 2026-10-15 peak (~4 MB/s raw)
CHUNK_MAX_S = 900.0                             # one chunk's time limit (a 270k-line chunk took ~110 s at 50 % CPU)
MANIFEST_MAX_B = 4 * 2 ** 20
WIP = ".refwip"
LOCK = "/run/lock/rv4_pmb_ref.lock"
SLACK_S = (W_NS + MARGIN_NS) / 1e9 + 5.0        # witness selection by wall time


class Abort(Exception):
    pass


def free_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


# --------------------------------------------------------------------------------------------------- varint coding
def zz(n: int) -> int:                          # zigzag for unbounded ints (float bit deltas exceed 64 bits)
    return 2 * n if n >= 0 else -2 * n - 1


def unzz(u: int) -> int:
    return (u >> 1) ^ -(u & 1)


def put(n: int, out: bytearray) -> None:
    u = 2 * n if n >= 0 else -2 * n - 1
    if u < 0x80:                                   # fast path: most deltas and dictionary ids fit one byte
        out.append(u)
        return
    while True:
        b = u & 0x7F
        u >>= 7
        if u:
            out.append(b | 0x80)
        else:
            out.append(b)
            return


def fbits(x: float) -> int:
    return struct.unpack("<q", struct.pack("<d", x))[0]


def bitsf(b: int) -> float:
    return struct.unpack("<d", struct.pack("<q", b))[0]


class Reader:
    """Varints and byte strings from a decompressed body stream."""

    def __init__(self, fh) -> None:
        self.fh = fh
        self.buf = b""
        self.i = 0

    def _fill(self, need: int) -> bool:
        if len(self.buf) - self.i >= need:
            return True
        chunk = self.fh.read(max(1 << 20, need))
        self.buf = self.buf[self.i:] + chunk
        self.i = 0
        return len(self.buf) >= need

    def at_end(self) -> bool:
        return not self._fill(1)

    def get(self) -> int:
        i = self.i
        if i < len(self.buf):                      # fast path: a one-byte varint already buffered
            b = self.buf[i]
            if b < 0x80:
                self.i = i + 1
                return (b >> 1) ^ -(b & 1)
        shift = u = 0
        while True:
            if not self._fill(1):
                raise ValueError("truncated body")
            b = self.buf[self.i]
            self.i += 1
            u |= (b & 0x7F) << shift
            shift += 7
            if not b & 0x80:
                return unzz(u)

    def take(self, n: int) -> bytes:
        if not self._fill(n):
            raise ValueError("truncated body")
        out = self.buf[self.i:self.i + n]
        self.i += n
        return out


# ---------------------------------------------------------------------------------------------------------- files
def file_hashes(path: Path) -> tuple[int, str, str]:
    """(bytes, sha256, md5) of a file, streamed."""
    s, m, n = hashlib.sha256(), hashlib.md5(), 0
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            s.update(b)
            m.update(b)
            n += len(b)
    return n, s.hexdigest(), m.hexdigest()


def durable(tmp: Path, final: Path) -> None:
    os.replace(tmp, final)
    try:
        fd = os.open(final.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def chunk_manifests(session_dir: Path, stream: str) -> list[dict]:
    out = []
    for n in sorted(os.listdir(session_dir)):
        if not (n.startswith(stream + "_") and n.endswith(".manifest.json")) or ".ref." in n:
            continue
        if ".failed." in n or ".recovered." in n:
            continue
        try:
            m = json.load(open(session_dir / n))
        except (OSError, ValueError):
            continue
        if m.get("stream") == stream and m.get("status") == "complete":
            m["_dir"] = str(session_dir)
            out.append(m)
    return out


def sessions(ns_dir: Path) -> list[Path]:
    if not ns_dir.is_dir():
        return []
    return [ns_dir / n for n in sorted(os.listdir(ns_dir)) if n.startswith("session_") and (ns_dir / n).is_dir()]


def first_wall_of_part(path: Path) -> Optional[float]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            ln = fh.readline()
        return json.loads(ln)["t"] if ln.endswith("\n") else None
    except (OSError, ValueError, KeyError):
        return None


def witness_plan(src: dict, main_ns: Path) -> tuple[list[dict], Optional[str]]:
    """The final main pm chunks overlapping the source's receive span (+- SLACK_S), or a reason to defer/skip."""
    lo, hi = src["first_recv_wall"] - SLACK_S, src["last_recv_wall"] + SLACK_S
    wit = []
    for sd in sessions(main_ns):
        for n in os.listdir(sd):
            if n.startswith("pm_") and n.endswith(".jsonl.part") and ".recovered." not in n:
                t = first_wall_of_part(sd / n)
                if t is None or t <= hi:
                    return [], "witness_not_final"            # main is still writing inside the needed span
        for m in chunk_manifests(sd, "pm"):
            if m["first_recv_wall"] <= hi and m["last_recv_wall"] >= lo:
                wit.append(m)
    wit.sort(key=lambda m: (m["first_recv_wall"], m["_dir"], m["gz"]))
    return wit, None


def verify_chunk(m: dict, want_md5: bool = False) -> tuple[bool, str]:
    p = Path(m["_dir"]) / m["gz"]
    if not p.is_file():
        return False, ""
    n, sha, md5 = file_hashes(p)
    return n == m["gz_bytes"] and sha == m["gz_sha256"], md5


def lines(path: Path) -> Iterator[str]:
    with gzip.open(path, "rt", encoding="utf-8", newline="\n") as fh:
        for ln in fh:
            yield ln


def msg_fields(ln: str, prefix: str) -> Optional[tuple[int, str, str]]:
    """(m, slug, payload JSON literal) of a compact envelope line of a text msg whose feed starts with prefix, by
    slicing (no full JSON parse).  The payload literal is the exact JSON string as written; equal literals are equal
    texts.  Returns None for any other line.  A wrong slice can only make a reference fail the rebuild (fail closed)."""
    if '"k":"msg","pt":"text"' not in ln:
        return None
    i = ln.find('"f":"')
    j = ln.find('"', i + 5)
    if i < 0 or j < 0 or not ln.startswith(prefix, i + 5):
        return None
    mi = ln.find(',"m":', j)
    mj = ln.find(",", mi + 5)
    pi = ln.find(',"p":', mj)
    if mi < 0 or mj < 0 or pi < 0:
        return None
    pe = ln.rfind(',"pf":')
    try:
        m = int(ln[mi + 5:mj])
    except ValueError:
        return None
    return m, ln[i + 5 + len(prefix):j], ln[pi + 5:pe if pe > pi else len(ln) - 2]


def witness_stream(paths: list[Path], tick: Callable[[], None] = lambda: None) -> Iterator[tuple[int, int, int, str, str]]:
    """(m, witness index, line number, slug, payload literal) of every text msg line of the witnesses, merged by m.
    tick() (the caller's guard) runs every 2,000 witness lines read, whatever their kind."""
    def one(wi: int, p: Path):
        for no, ln in enumerate(lines(p)):
            if no % 2000 == 1999:
                tick()
            x = msg_fields(ln, "PM:")
            if x is not None:
                yield (x[0], wi, no, x[1], x[2])
    return heapq.merge(*(one(i, p) for i, p in enumerate(paths)))


def digest(slug: str, lit: str) -> tuple[str, bytes]:
    return slug, hashlib.blake2b(lit.encode("utf-8"), digest_size=16).digest()


# ------------------------------------------------------------------------------------------------------- encoder
class Dict:
    def __init__(self) -> None:
        self.ids: dict = {}
        self.vals: list = []

    def id(self, v) -> int:
        k = (type(v).__name__, v)
        if k not in self.ids:
            self.ids[k] = len(self.vals)
            self.vals.append(v)
        return self.ids[k]


def code_of(k: str, v) -> Optional[str]:
    if k == "p" and isinstance(v, str):
        return "P"
    if v is None or isinstance(v, (bool, str)):
        return "s"
    if isinstance(v, int):
        return "i"
    if isinstance(v, float):
        return "f"
    return None


def lit(v: str) -> str:
    return json.dumps(v, ensure_ascii=False)


def encode(src_path: Path, witness_paths: list[Path], out_fh, on_progress: Callable[[int], None],
           check: Callable[[], None] = lambda: None) -> dict:
    """Writes the coded lines to out_fh (a binary gzip stream); returns dictionaries and statistics.  Payloads are
    stored and referenced as their exact JSON string literals."""
    shapes, strs = Dict(), Dict()
    prev: dict = defaultdict(int)
    last_s: dict = {}                                         # key -> dictionary id on the previous line
    last_line: dict = defaultdict(int)
    win: dict = defaultdict(deque)                            # (slug, digest) -> deque[(m, wi, no)]
    order: deque = deque()                                    # (m, key) for eviction
    wit = witness_stream(witness_paths, tick=check)
    pending = next(wit, None)
    stats = defaultdict(int)
    out = bytearray()
    n = 0
    for ln in lines(src_path):
        n += 1
        e = None
        try:
            e = json.loads(ln)
        except ValueError:
            pass
        codes = None
        if isinstance(e, dict) and json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n" == ln:
            codes = [code_of(k, v) for k, v in e.items()]
            if None in codes:
                codes = None
        if codes is None:                                     # kept whole
            put(0, out)
            b = ln.encode("utf-8")
            put(len(b), out)
            out += b
            stats["raw_lines"] += 1
        else:
            m = e.get("m") if isinstance(e.get("m"), int) and not isinstance(e.get("m"), bool) else None
            if m is not None:
                lo = m - W_NS - MARGIN_NS
                while pending is not None and pending[0] <= m + W_NS + MARGIN_NS:
                    pm_m, wi, no, slug, plit = pending
                    if pm_m >= lo:                            # older lines can never be referenced
                        key = digest(slug, plit)
                        win[key].append((pm_m, wi, no))
                        order.append((pm_m, key))
                    pending = next(wit, None)
                while order and order[0][0] < lo:
                    om, key = order.popleft()
                    q = win[key]
                    q.popleft()
                    if not q:
                        del win[key]
            put(shapes.id(tuple((k, c) for k, c in zip(e, codes))) + 1, out)
            mask, changed, bit = 0, [], 1                     # dictionary fields that differ from the previous line
            for (k, v), c in zip(e.items(), codes):
                if c == "s":
                    j = strs.id(v)
                    if last_s.get(k) != j:
                        mask |= bit
                        changed.append(j)
                        last_s[k] = j
                    bit <<= 1
            put(mask, out)
            for j in changed:
                put(j, out)
            for (k, v), c in zip(e.items(), codes):
                if c == "P":
                    ref = None
                    plit = None
                    if m is not None:
                        x = msg_fields(ln, "PMB:")
                        if x is not None and x[0] == m:
                            plit = x[2]
                            q = win.get(digest(x[1], plit))
                            if q:
                                best = min(q, key=lambda r: abs(r[0] - m))
                                if abs(best[0] - m) <= W_NS:
                                    ref = best
                    if ref is not None:
                        put(1, out)
                        put(ref[1], out)
                        put(ref[2] - last_line[ref[1]], out)
                        last_line[ref[1]] = ref[2]
                        stats["ref"] += 1
                    else:
                        put(0, out)
                        b = lit(v).encode("utf-8")
                        put(len(b), out)
                        out += b
                        stats["literal"] += 1
                elif c == "s":
                    pass                                      # coded in the mask above
                elif c == "i":
                    put(v - prev["i:" + k], out)
                    prev["i:" + k] = v
                else:
                    b = fbits(v)
                    put(b - prev["f:" + k], out)
                    prev["f:" + k] = b
        if len(out) >= 1 << 20 or n % 2000 == 0:            # at least every 2,000 lines or 1 MiB
            check()                                           # the guard runs BEFORE every write
            out_fh.write(out)
            out.clear()
            on_progress(n)
    check()
    out_fh.write(out)
    on_progress(n)
    return {"dictionary": {"shapes": [[list(kc) for kc in s] for s in shapes.vals], "strs": strs.vals},
            "stats": {"lines": n, **{k: stats[k] for k in ("ref", "literal", "raw_lines")}}}


# ------------------------------------------------------------------------------------------------------- decoder
def rebuild(body_path: Path, dictionary: dict, witness_paths: list[Path],
            tick: Callable[[], None] = lambda: None, on_line: Optional[Callable[[bytes], None]] = None) -> dict:
    """Streams the rebuild: {raw_sha256, raw_lines, window_peak_bytes}.  Each line is assembled from exact JSON pieces
    (key literals, dictionary literals, int and float text, payload literals); nothing is written.  Raises ValueError
    when a reference cannot be resolved or the window would exceed MAX_WINDOW_BYTES.  on_line (restore test, QMS
    #127r1) receives every rebuilt line's bytes, newline included, in order; without it nothing else changes."""
    shapes = [tuple((json.dumps(k) + ":", c, k) for k, c in s) for s in dictionary["shapes"]]
    strs = [json.dumps(v, ensure_ascii=False) for v in dictionary["strs"]]
    prev: dict = defaultdict(int)
    last_s: dict = {}
    last_line: dict = defaultdict(int)
    have: dict = {}                                           # (wi, no) -> payload literal
    order: deque = deque()                                    # (m, (wi, no), size)
    held = peak = 0
    wit = witness_stream(witness_paths, tick=tick)
    pending = next(wit, None)
    h = hashlib.sha256()
    n = 0
    cur_m = None
    with gzip.open(body_path, "rb") as fh:
        r = Reader(fh)
        while not r.at_end():
            if n % 2000 == 1999:
                tick()                                        # the caller's guard, every 2,000 lines of any kind
            sid = r.get()
            if sid == 0:
                b = r.take(r.get())
                h.update(b)
                if on_line is not None:
                    on_line(b)
                n += 1
                continue
            parts = []
            shape = shapes[sid - 1]
            mask = r.get()
            bit = 1
            for kl, c, k in shape:
                if c == "s":
                    if mask & bit:
                        last_s[k] = r.get()
                    bit <<= 1
            for kl, c, k in shape:
                if c == "P":
                    if r.get() == 1:
                        wi = r.get()
                        no = last_line[wi] + r.get()
                        last_line[wi] = no
                        while (wi, no) not in have:
                            if pending is None or (cur_m is not None and pending[0] > cur_m + W_NS + MARGIN_NS):
                                raise ValueError(f"unresolved reference ({wi}, {no})")
                            pm_m, pwi, pno, slug, plit = pending
                            pending = next(wit, None)
                            if cur_m is not None and pm_m < cur_m - W_NS - MARGIN_NS:
                                continue                      # older than any possible reference: not held
                            have[(pwi, pno)] = plit
                            sz = len(plit) + 120
                            order.append((pm_m, (pwi, pno), sz))
                            held += sz
                            peak = max(peak, held)
                            if held > MAX_WINDOW_BYTES:
                                raise ValueError("rebuild window above MAX_WINDOW_BYTES")
                        parts.append(kl + have[(wi, no)])
                    else:
                        parts.append(kl + r.take(r.get()).decode("utf-8"))
                elif c == "s":
                    parts.append(kl + strs[last_s[k]])
                elif c == "i":
                    prev[k] += r.get()
                    parts.append(kl + str(prev[k]))
                    if k == "m":
                        cur_m = prev[k]
                        while order and order[0][0] < cur_m - W_NS - MARGIN_NS:
                            _, key, sz = order.popleft()
                            have.pop(key, None)
                            held -= sz
                else:
                    prev["f:" + k] += r.get()
                    parts.append(kl + float.__repr__(bitsf(prev["f:" + k])))
            line = ("{" + ",".join(parts) + "}\n").encode("utf-8")
            h.update(line)
            if on_line is not None:
                on_line(line)
            n += 1
    return {"raw_sha256": h.hexdigest(), "raw_lines": n, "window_peak_bytes": peak}


# ------------------------------------------------------------------------------------------------------ one chunk
def ref_paths(src: dict) -> tuple[Path, Path]:
    d, stem = Path(src["_dir"]), src["gz"][:-len(".jsonl.gz")]
    return d / (stem + ".ref.gz"), d / (stem + ".ref.manifest.json")


def pair_complete(src: dict) -> bool:
    """Both files present, the manifest names this source, the rebuild was verified and the body's bytes and sha256
    equal the manifest's (a damaged body of the same size is redone)."""
    body, man = ref_paths(src)
    try:
        rm = json.load(open(man))
    except (OSError, ValueError):
        return False
    if not body.is_file() or rm.get("source", {}).get("gz_sha256") != src["gz_sha256"]:
        return False
    if not (rm.get("rebuild") or {}).get("verified"):
        return False
    n, sha, _ = file_hashes(body)
    return n == rm["ref"]["bytes"] and sha == rm["ref"]["sha256"]


def compact_one(src: dict, main_ns: Path, root: Path, run_deadline: float = float("inf")) -> dict:
    """One chunk.  Every phase boundary and the two long loops call guard(): it aborts the chunk when its time limit
    (CHUNK_MAX_S, or the run's deadline) has passed or free space is below RESERVE_B + HEADROOM_B.  Output is bounded:
    the body by the source gz size, the manifest by MANIFEST_MAX_B (serialized before it is written).  On abort only
    this attempt's .refwip files are removed; sources and witnesses are never touched."""
    out = {"source": src["gz"], "session": Path(src["_dir"]).name}
    t0 = time.monotonic()
    deadline = min(run_deadline, t0 + CHUNK_MAX_S)

    def guard(where: str) -> None:
        if time.monotonic() > deadline:
            raise Abort(f"time limit reached ({where})")
        if free_bytes(root) < RESERVE_B + HEADROOM_B:
            raise Abort(f"free space below the reserve ({where})")
    wit, why = witness_plan(src, main_ns)
    if why:
        return {**out, "result": "deferred", "why": why}
    if free_bytes(root) < RESERVE_B + src["gz_bytes"] + MANIFEST_MAX_B + HEADROOM_B:
        return {**out, "result": "skipped", "why": "disk below the per-chunk reserve"}
    body, man = ref_paths(src)
    wip = body.with_name(body.name + WIP)
    mwip = man.with_name(man.name + WIP)
    try:
        ok, _ = verify_chunk(src)
        if not ok:
            raise Abort("source gz does not match its manifest")
        wrec = []
        for w in wit:
            guard("witness verification")
            ok, md5 = verify_chunk(w)
            if not ok:
                raise Abort(f"witness {w['gz']} missing or not matching its manifest")
            wrec.append({"namespace": main_ns.name, "session": Path(w["_dir"]).name, "gz": w["gz"],
                         "gz_bytes": w["gz_bytes"], "gz_sha256": w["gz_sha256"], "raw_sha256": w["raw_sha256"],
                         "md5": md5})
        wpaths = [Path(w["_dir"]) / w["gz"] for w in wit]
        guard("before the body")
        with open(wip, "wb") as raw_fh:
            def written(n: int) -> None:                      # after each write: the body bound
                if raw_fh.tell() > src["gz_bytes"]:
                    raise Abort("reference body larger than its source")
            with gzip.GzipFile(fileobj=raw_fh, mode="wb", compresslevel=9, mtime=0) as gz:
                enc = encode(Path(src["_dir"]) / src["gz"], wpaths, gz, written, check=lambda: guard("encoding"))
                guard("closing the body")                     # before the compressor's final flush
            raw_fh.flush()
            os.fsync(raw_fh.fileno())
        if wip.stat().st_size > src["gz_bytes"]:
            raise Abort("reference body larger than its source")
        guard("after the body")
        rb = rebuild(wip, enc["dictionary"], wpaths, tick=lambda: guard("rebuild"))
        if rb["raw_sha256"] != src["raw_sha256"] or rb["raw_lines"] != src["raw_lines"]:
            raise Abort(f"rebuild differs ({rb['raw_lines']} lines)")
        bn, bsha, _ = file_hashes(wip)
        rm = {"tool": "pmb_ref.py", "format": FORMAT, "encoder_sha256": file_hashes(Path(__file__))[1],
              "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "window_s": W_NS // 10 ** 9,
              "source": {"namespace": Path(src["_dir"]).parent.name, "session": Path(src["_dir"]).name,
                         **{k: src[k] for k in ("gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines",
                                                "first_recv_wall", "last_recv_wall")}},
              "witnesses": wrec, "ref": {"name": body.name, "bytes": bn, "sha256": bsha},
              "dictionary": enc["dictionary"], "stats": enc["stats"],
              "rebuild": {"verified": True, **rb}}
        mbytes = json.dumps(rm, separators=(",", ":")).encode("utf-8")
        if len(mbytes) > MANIFEST_MAX_B:
            raise Abort(f"manifest larger than MANIFEST_MAX_B ({len(mbytes)} bytes)")
        guard("before publication")
        durable(wip, body)
        with open(mwip, "wb") as fh:
            fh.write(mbytes)
            fh.flush()
            os.fsync(fh.fileno())
        durable(mwip, man)
        return {**out, "result": "compacted", "ref_bytes": bn, "manifest_bytes": len(mbytes),
                "source_gz_bytes": src["gz_bytes"], "ratio": round(bn / src["gz_bytes"], 4), "witnesses": len(wrec),
                **enc["stats"], "window_peak_bytes": rb["window_peak_bytes"],
                "seconds": round(time.monotonic() - t0, 1)}
    except (Abort, ValueError, OSError) as e:
        for p in (wip, mwip):
            try:
                p.unlink()
            except FileNotFoundError:
                pass
        return {**out, "result": "failed", "why": f"{type(e).__name__}: {e}"}


def compact(root: str, aux_ns: str = "second", main_ns: str = "dev", max_chunks: int = 20,
            max_minutes: float = 45.0, emit: Callable[[dict], None] = print) -> dict:
    rootp = Path(root)
    summary = {"tool": "pmb_ref.py", "at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "done": 0,
               "deferred": 0, "failed": 0, "skipped": 0, "pending": 0}
    if free_bytes(rootp) < ADMIT_FREE_B:
        summary["skipped_run"] = "less than ADMIT_FREE_B free"
        return summary
    todo = []
    for sd in sessions(rootp / aux_ns):
        for n in os.listdir(sd):                              # leftovers of an interrupted run (uncommitted)
            if n.endswith(WIP):
                (sd / n).unlink()
        for m in chunk_manifests(sd, "pmb"):
            if not pair_complete(m):
                todo.append(m)
    todo.sort(key=lambda m: m["first_recv_wall"])
    t_end = time.monotonic() + max_minutes * 60
    for m in todo:
        if summary["done"] + summary["failed"] >= max_chunks or time.monotonic() > t_end:
            summary["pending"] += 1
            continue
        r = compact_one(m, rootp / main_ns, rootp, run_deadline=t_end)
        emit(json.dumps(r, separators=(",", ":")))
        summary[{"compacted": "done"}.get(r["result"], r["result"])] += 1
    return summary


def verify(ref_manifest: str, root: str) -> dict:
    rm = json.load(open(ref_manifest))
    d = Path(ref_manifest).parent
    wpaths = []
    for w in rm["witnesses"]:
        p = Path(root) / w["namespace"] / w["session"] / w["gz"]
        n, sha, _ = file_hashes(p)
        if n != w["gz_bytes"] or sha != w["gz_sha256"]:
            return {"ok": False, "why": f"witness {w['gz']} differs"}
        wpaths.append(p)
    body = d / rm["ref"]["name"]
    n, sha, _ = file_hashes(body)
    if n != rm["ref"]["bytes"] or sha != rm["ref"]["sha256"]:
        return {"ok": False, "why": "body differs from its manifest"}
    rb = rebuild(body, rm["dictionary"], wpaths)
    ok = rb["raw_sha256"] == rm["source"]["raw_sha256"] and rb["raw_lines"] == rm["source"]["raw_lines"]
    return {"ok": ok, **rb}


if __name__ == "__main__":
    a = sys.argv[1:]
    opt = {a[i]: a[i + 1] for i in range(len(a) - 1) if a[i].startswith("--")}
    if a[:1] == ["compact"]:
        import fcntl                                  # Linux only (the box); the module imports without it
        with open(LOCK, "a") as lk:
            try:
                fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                print(json.dumps({"tool": "pmb_ref.py", "skipped_run": "another run is active"}))
                sys.exit(0)
            s = compact(a[1], opt.get("--aux-ns", "second"), opt.get("--main-ns", "dev"),
                        int(opt.get("--max-chunks", 20)), float(opt.get("--max-minutes", 45)))
        print(json.dumps(s, separators=(",", ":")))
        sys.exit(0 if not (s["failed"] or s["skipped"] or s.get("skipped_run")) else 2)
    if a[:1] == ["verify"]:
        r = verify(a[1], a[2])
        print(json.dumps(r))
        sys.exit(0 if r["ok"] else 2)
    print(__doc__)
    sys.exit(1)
