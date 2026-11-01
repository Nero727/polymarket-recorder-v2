"""union_windows.py -- the evidence of the union trades tape `trades_tape_union` (DESIGN_RESEARCH_READY.md H1: plan
r0-r5 approved at #150r2 and #165r1-#165r5; implementation choices #171 APPROVE WITH CHANGES; #172: certified only from
closed, complete evidence).

For one validated segments result of the main session S and hour H, per window W (its mapped [m0, m1)) and leg L (UP,
DN; the asset from the result): the multiset of last_trade_price notifications of L's asset that S received on feed
PM:<slug> and that the backup sessions attributed to S's boot received on feed PMB:<slug>, under the canonical matching:
  - an occurrence is one event of one envelope; its identity is its canonical JSON (sorted keys, compact separators);
    its coordinates are (m, source 0 main / 1 backup, session, hour, part, line, event index);
  - per identity, a segment is a maximal run of its occurrences (both sources merged in coordinate order) whose gaps
    are at most DELTA; inside a segment the two-pointer greedy pairs the main and the backup head when
    |m_main - m_backup| <= DELTA, else the head with the smaller coordinates stays single;
  - each pair or single gets its first receipt m and belongs to W iff m0 <= that m < m1.
Evidence (#172): every session whose span reaches the context must be closed with a clean final sink (its span ends at
the earliest monotonic reading of clocks_at_stop), sealed `complete` with adjacency ok on every day from its first to
the day of its end check, the end check's final_ordinal equal to the final sink's ordinal, and fully indexed: every
seal-listed chunk of its stream (pm of dev, pmb of second) has a `written` m-index record whose entry is ok and is the
sealed chunk (#171 R4).  Chunks are selected by their verified [min_m, max_m].  Every read is verified against the
seal's identity: the full gz on the box, else (pmb) the reference pair on the box rebuilt, else the same from Drive.
Sessions (#173 r1: no wall time anywhere): main = S only; backup = every listed second session P, in this order:
  - attributed by session_boot to another boot: excluded;
  - its span on its OWN monotonic clock: from its anchor_mono_ns (taken in run() after the constructor took the
    namespace lock and before any feed starts, so before every pmb envelope's receipt m) to its stop (the earliest
    clocks_at_stop reading, taken after the sink closed), else, without a final status, to the first anchor_mono_ns
    after its own of a backup session attributed to S's boot (raw_capture's NamespaceLock gives the writers of one
    namespace in one boot disjoint lifetimes, so a writer of S's boot that started before that session had ended
    before it took the lock, which precedes its anchor), else unbounded;
  - a span wholly before or after the context is set aside, attributed or not: if P is of S's boot its readings are
    on S's clock and it holds nothing in the context; if it is not, it is no part of S's boot's union either way;
  - otherwise P reaches the context: attributed to S's boot it must be complete (above) and is included;
    unattributed it is `unknown`.  A session_boot conflict is `invalid`, as are included spans that overlap.
Dependencies (#179r1): a backup session that no context of the result NEEDED -- only ever `after` the contexts, or
attributed to another boot -- leaves every digested field: its manifest and attribution bindings, the bound listing and
the leg records (no excluded_sessions, no set_aside.after).  NEEDED: included, set aside `before` (stop or next anchor),
unattributed and reaching, manifest invalid or missing, or the next anchor that bounds a NEEDED session.  The bound
listing stays (possibly empty) and the seals read while listing bind nothing, so every revalidation lists afresh and
proves each extra session irrelevant from its CURRENT files; session_boot:conflicts and every used anchor stay bound.
The never-NEEDED sessions of the latest run are written, undigested, to session_<S>/.discovery/<H>.json (the latest
discovery evidence only).
Closure (#171 R1, R2): a relevant segment (one with an occurrence in [m0 - DELTA, m1 + DELTA]) needs, before its first
and after its last occurrence, DELTA of verified absence inside the read context for BOTH sources: inside S's span and
inside ONE included backup session's span (absence between sessions is unknown).  The context [m0 - DELTA - X,
m1 + DELTA + X] grows over X_STEPS; a segment whose read occurrences span more than 600 s is not_eligible (proven).
Coverage: main gaps = [m0, m1) minus S's PM:<slug> epochs, plus L's loss brackets [loss_onset_lower, end) from the
segments file; backup gaps = [m0, m1) minus the included sessions' PMB:<slug> epochs.  Epochs are assembled across the
coverage files of H-3..H+1: start = open_m, end = term_m (close or error), else last_env_m of the latest hour holding
it; a missing hour file, a session hour that is not `ok`, an epoch without its open record are unknown, m_missing is
invalid.  covered iff main gaps and backup gaps do not intersect.
States, C3 precedence: invalid > unknown > not_eligible > covered, each with its reasons.
Output: OUT/session_<S>/union_<S>_<H>_v<k>.json (temporary file, fsync, hard link) binding every input it consulted
(#171 R3): files by sha256, m-index records by their state, session_boot by the evidence line of each session used,
the session listing, and the box presence behind every read that failed.  A new version when the dependency digest
(the tool included) or the result digest (the states, reasons, counts and read outcomes; #173 R5) changes.  The
runner skips a result only after revalidating every bound input against the current files (#173 R4).
Usage: union_windows.py one HOUR_RESULT OUT --raw RAW --mindex MINDEX --cov COV --boot BOOT --seals SEALS
                        [--drive REMOTE] [--lock HEAVY_LOCK]
       union_windows.py run SEGMENTS_DIR OUT ... [--max N] [--deadline EPOCH]   (the runner: oldest due first)
Exit 0 done, 2 some results raised (recorded in their attempt records), 75 the heavy lock busy, 1 an error.
"""
from __future__ import annotations

import argparse
import calendar
import gzip
import hashlib
import json
import os
import re
import shutil
import sys
import time
from collections import OrderedDict
from pathlib import Path
from typing import Callable, Optional

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import chunk_mindex as CM  # noqa: E402  verified reads, identities, the decoder, the lock, rclone, scratch
import session_boot as SB  # noqa: E402  the reviewed attribution rule

DELTA_NS = 10 * 10 ** 9
MATCHING = "h1-canonical-greedy-v1"
X_STEPS_NS = tuple(s * 10 ** 9 for s in (60, 120, 240, 480, 640))   # at 640 s an open chain proves a span > 600 s
SEG_MAX_NS = 600 * 10 ** 9
LOOKBACK_H = 3
CACHE_FILES = 64                        # parsed files kept across the results of one run
PRECEDENCE = ("invalid", "unknown", "not_eligible")
STREAMS = CM.STREAMS
RESULT_RE = re.compile(r"^segments_(\d+_[0-9a-f]+)_(\d{10})\.json$")


def hour_add(hour: str, k: int) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(calendar.timegm(time.strptime(hour, "%Y%m%d%H")) + 3600 * k))


def next_day(day: str) -> str:
    return time.strftime("%Y%m%d", time.gmtime(calendar.timegm(time.strptime(day, "%Y%m%d")) + 86400))


def merge(iv: list) -> list:
    out: list = []
    for a, b in sorted(list(x) for x in iv if x[1] > x[0]):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return out


def subtract(base: tuple, iv: list) -> list:
    """[base) minus the union of the half-open intervals iv."""
    out, lo = [], base[0]
    for a, b in merge(iv):
        if b <= lo or a >= base[1]:
            continue
        if a > lo:
            out.append([lo, min(a, base[1])])
        lo = max(lo, b)
    if lo < base[1]:
        out.append([lo, base[1]])
    return out


def intersect(x: list, y: list) -> list:
    return merge([[max(a, c), min(b, d)] for a, b in x for c, d in y])


def unclean(final) -> Optional[str]:
    """The reason a final sink status is not clean, or None (#165r5; #172)."""
    if not isinstance(final, dict) or final.get("state") != "closed":
        return "state not closed"
    for k in ("dropped", "unwritten", "rejected_after_close", "failures"):
        if final.get(k):
            return f"{k} not empty"
    if final.get("pending") or final.get("qsize") or final.get("inflight"):
        return "records pending"
    acc = final.get("accounting")
    if not isinstance(acc, dict) or not acc:
        return "no accounting"
    for s, a in acc.items():
        if not (isinstance(a, dict) and a.get("closes") is True and a.get("in") == a.get("out")):
            return f"stream {s} does not close"
    if not CM.nonneg_int(final.get("ordinal")):
        return "no final ordinal"
    return None


class FileCache:
    """Files shared by the results of one run (the most recent CACHE_FILES), each keyed by its (size, mtime_ns) so a
    file that changes during the run is read again: its sha256, its JSON or the parse error.  Binding stays per result
    (Inputs)."""

    def __init__(self) -> None:
        self.files: OrderedDict = OrderedDict()
        self.attr: Optional[tuple] = None

    def entry(self, p: Path, parse: bool = True) -> Optional[tuple]:
        """(sha256, parsed or None, parse error or None), or None when absent."""
        try:
            st = p.stat()
        except FileNotFoundError:
            return None
        sig = (st.st_size, st.st_mtime_ns)
        hit = self.files.get(str(p))
        if hit is None or hit[0] != sig or (parse and hit[2] is None and hit[3] is None):
            b = p.read_bytes()
            doc, err = None, None
            if parse:
                try:
                    doc = json.loads(b)
                except ValueError as e:
                    err = e
            hit = (sig, hashlib.sha256(b).hexdigest(), doc, err)
            self.files[str(p)] = hit
            while len(self.files) > CACHE_FILES:
                self.files.popitem(last=False)
        self.files.move_to_end(str(p))
        return hit[1:]

    def sha(self, p: Path) -> Optional[str]:
        e = self.entry(p, parse=False)
        return None if e is None else e[0]

    def attribution(self, boot: Path) -> dict:
        files = sorted(boot.glob("session_boot_*.jsonl"))
        sig = tuple((str(f), f.stat().st_size, f.stat().st_mtime_ns) for f in files)
        if self.attr is None or self.attr[0] != sig:
            try:
                self.attr = (sig, SB.attribute([str(f) for f in files]))
            except SB.EvidenceError as e:                   # the consumer fails closed (#151 R2): `invalid`
                self.attr = (sig, {"sessions": {}, "conflicts": [{"evidence_error": str(e)}]})
        return self.attr[1]


class Inputs:
    """Every input the producer consults for one result, bound as it is consulted (#171 R3).  Keys: file:<path> and
    bytes:<path> (sha256), mindex_record:<chunk> (its state), session_boot:<session> (the evidence line) and
    session_boot:conflicts (their digest), listing:<namespace> (the session ids), unavailable:<chunk> (the box
    presence behind a failed read)."""

    def __init__(self, raw: Path, mindex: Path, cov: Path, boot: Path, seals: Path, today: Optional[str] = None,
                 cache: Optional[FileCache] = None):
        self.raw, self.mindex, self.cov, self.boot, self.seals = raw, mindex, cov, boot, seals
        self.today = today or time.strftime("%Y%m%d", time.gmtime())
        self.cache = cache or FileCache()
        self.bound: dict = {}
        self._sess: dict = {}
        self._listed: dict = {}
        self._attr: Optional[dict] = None

    def json(self, p: Path):
        """The parsed file, None when absent; a file that does not parse raises ValueError.  Bound by sha256."""
        e = self.cache.entry(p)
        self.bound[f"file:{p}"] = None if e is None else e[0]
        if e is None:
            return None
        if e[2] is not None:
            raise ValueError(str(e[2]))
        return e[1]

    def raw_bytes(self, p: Path) -> Optional[bytes]:
        try:
            b = p.read_bytes()
        except FileNotFoundError:
            self.bound[f"bytes:{p}"] = None
            return None
        self.bound[f"bytes:{p}"] = hashlib.sha256(b).hexdigest()
        return b

    def attributed(self, key: str) -> tuple[Optional[dict], bool]:
        """(the session_boot attribution of "<ns>/session_<sid>" or None, whether any conflict or malformed record
        exists); the evidence line used is bound."""
        if self._attr is None:
            self._attr = self.cache.attribution(self.boot)
            self.bound["session_boot:conflicts"] = conflicts_digest(self._attr)
        a = self._attr["sessions"].get(key)
        self.bound[f"session_boot:{key}"] = None if a is None else {"boot_id": a["boot_id"], **a["evidence"]}
        return a, bool(self._attr["conflicts"])

    def manifest(self, ns: str, sid: str) -> dict:
        """{state, reason, span: (anchor, stop or None) or None, final, manifest_clean}, the span on the session's
        own monotonic clock: state closed, open (no final status: running, or ended without one), unclean,
        no_manifest or invalid."""
        m = self.json(self.raw / ns / f"session_{sid}" / "session_manifest.json")
        if m is None:
            return {"state": "no_manifest", "reason": f"{ns}/session_{sid}: no session manifest", "span": None}
        anchor, final, clocks = m.get("anchor_mono_ns"), m.get("final_sink_status"), m.get("clocks_at_stop")
        if not CM.nonneg_int(anchor):
            return {"state": "invalid", "reason": f"{ns}/session_{sid}: anchor_mono_ns is not an integer", "span": None}
        if final is None and clocks is None:
            return {"state": "open", "reason": f"{ns}/session_{sid}: no final status (open, or ended without one)",
                    "span": (anchor, None)}
        try:
            stop = min(int(p[1]) for p in clocks["pairs_wall_mono_ns_perf_ns"])
        except (KeyError, TypeError, ValueError, IndexError):
            return {"state": "invalid", "reason": f"{ns}/session_{sid}: clocks_at_stop malformed", "span": None}
        r = {"span": (anchor, stop), "final": final, "manifest_clean": m.get("clean")}
        if stop < anchor:
            return {**r, "state": "invalid", "reason": f"{ns}/session_{sid}: stop before anchor", "span": None}
        why = unclean(final)
        if why:
            return {**r, "state": "unclean", "reason": f"{ns}/session_{sid}: final sink not clean ({why})"}
        return {**r, "state": "closed", "reason": None}

    def record_state(self, k: str) -> Optional[str]:
        """The m-index ledger record's state (bound by the state: records are rewritten as attempts accrue)."""
        try:
            rec = json.loads((self.mindex / ".ledger" / (k + ".json")).read_text(encoding="utf-8"))
            st = rec.get("state") if isinstance(rec, dict) else "unreadable"
        except FileNotFoundError:
            st = None
        except (OSError, ValueError):
            st = "unreadable"
        self.bound[f"mindex_record:{k}"] = st
        return st

    def session(self, ns: str, sid: str) -> dict:
        """The complete evidence of a session (#172), cached: the manifest result with state complete, or the reason
        it is not, and its sealed chunks of its stream with their verified min_m and max_m."""
        key = (ns, sid)
        if key in self._sess:
            return self._sess[key]
        r = self.manifest(ns, sid)
        if r["state"] == "closed":
            r = {**r, **self.sealed(ns, sid, r["final"]["ordinal"])}
        if r["state"] == "complete":
            r = {**r, **self.indexed(r["chunks"])}
        self._sess[key] = r
        return r

    def sealed(self, ns: str, sid: str, final_ordinal: int) -> dict:
        stream, chunks = STREAMS[ns], []
        day = time.strftime("%Y%m%d", time.gmtime(int(sid.split("_")[0])))
        while True:
            if day >= self.today:
                return {"state": "seal_pending", "reason": f"{ns}/session_{sid}: the seal of {day} is not due yet"}
            try:
                doc = self.json(self.seals / ns / f"{day}.json")
            except ValueError:
                return {"state": "invalid", "reason": f"{ns} seal {day} does not parse"}
            if doc is None:
                return {"state": "seal_pending", "reason": f"{ns} seal {day} absent"}
            ss = doc.get("sessions") if isinstance(doc, dict) else None
            ss = list(ss.values()) if isinstance(ss, dict) else ss
            e = next((s for s in ss or [] if isinstance(s, dict) and s.get("session") == sid), None)
            if e is None or e.get("status") != "complete" or (e.get("adjacency") or {}).get("ok") is not True:
                return {"state": "seal_incomplete", "reason": f"{ns} seal {day}: session {sid} is not complete"}
            for ch in e.get("chunks") or []:
                if isinstance(ch, dict) and ch.get("stream") == stream:
                    c, why = CM.seal_identity(ch, ns, stream, sid, day)
                    if c is None:
                        return {"state": "invalid", "reason": f"{ns} seal {day}: {why}"}
                    chunks.append(c)
            end = e.get("end") or {}
            if end.get("session_ends_in_day") is True:
                if end.get("final_ordinal") != final_ordinal:
                    return {"state": "invalid", "reason": f"{ns} seal {day}: end ordinal {end.get('final_ordinal')} "
                                                          f"is not the final sink's {final_ordinal}"}
                return {"state": "complete", "reason": None,
                        "chunks": sorted(chunks, key=lambda x: (x["hour"], x["part"]))}
            if end.get("checked_by_next_seal") is not True:
                return {"state": "invalid", "reason": f"{ns} seal {day}: session {sid} has no end check"}
            day = next_day(day)

    def indexed(self, chunks: list) -> dict:
        for c in chunks:
            k = CM.cid(c)
            st = self.record_state(k)
            if st in (None, "pending", "gone", "failing"):
                return {"state": "index_pending", "reason": f"{k}: not indexed yet (record {st})"}
            if st == "missing":
                return {"state": "chunk_lost", "reason": f"{k}: on neither the box nor Drive (record missing)"}
            try:
                ent = self.json(self.mindex / (k + ".json"))
            except ValueError:
                ent = None
            if st != "written" or not isinstance(ent, dict) or ent.get("status") != "ok" \
                    or any(ent.get(f) != c[f] for f in ("namespace", "session", "stream", "hour", "part")) \
                    or CM.identity_diff(ent, c) or not (CM.nonneg_int(ent.get("min_m"))
                                                        and CM.nonneg_int(ent.get("max_m"))):
                return {"state": "invalid", "reason": f"{k}: record {st}; the m-index entry is not an ok entry of the "
                                                      "sealed chunk"}
            c["min_m"], c["max_m"] = ent["min_m"], ent["max_m"]
        return {"state": "complete", "reason": None}

    def coverage(self, ns: str, hour: str):
        return self.json(self.cov / f"coverage_{ns}_{hour}.json")

    def sessions_listed(self, ns: str) -> list:
        """Every session id of a namespace on the box (the manifests stay when deletion removes chunks) or in a seal.
        Bound as listed; revalidation requires that none disappeared and that every added one is provably irrelevant
        to every context of the result by the selection's own rules (#173r1 R4a): first appearing in a listing is no
        proof of a later creation (a restored directory, a newly available seal)."""
        if ns not in self._listed:
            self._listed[ns] = self._list(ns)
            self.bound[f"listing:{ns}"] = self._listed[ns]
        return self._listed[ns]

    def _list(self, ns: str) -> list:
        out = {p.name[len("session_"):] for p in (self.raw / ns).glob("session_*")
               if p.is_dir() and CM.SID_RE.match(p.name[len("session_"):])}
        for f in sorted((self.seals / ns).glob("*.json")):
            e = self.cache.entry(f)                       # discovery only (#179r1): a seal read here binds nothing
            if e is None or e[2] is not None:
                continue                                  # a seal that does not parse is invalid where it is needed
            doc = e[1]
            ss = doc.get("sessions") if isinstance(doc, dict) else None
            for s in (list(ss.values()) if isinstance(ss, dict) else ss) or []:
                if isinstance(s, dict) and isinstance(s.get("session"), str) and CM.SID_RE.match(s["session"]):
                    out.add(s["session"])
        return sorted(out)


class Mismatch(Exception):
    """Demonstrated: the files do not give the sealed chunk (`invalid`).  paths: every file the failed read used (the
    gz; or the reference manifest, its body and its witnesses), so their repair can be noticed (#173r1 R4b)."""

    def __init__(self, msg: str, paths: list):
        super().__init__(msg)
        self.paths = paths


class Unavailable(Exception):
    """No source holds the chunk now (`unknown`)."""


class Reader:
    """Verified line access to a sealed chunk: the full gz on the box, else (pmb) the reference pair on the box
    rebuilt, else the same from Drive (the m-index's transport and bounded scratch)."""

    def __init__(self, raw: Path, transport=None, scratch=None):
        self.raw, self.tr, self.sc = raw, transport, scratch

    def read(self, c: dict, feed: Callable[[bytes], None]) -> str:
        sd = self.raw / c["namespace"] / f"session_{c['session']}"
        if (sd / c["gz"]).is_file():
            read_gz(sd / c["gz"], c, feed)
            return "box gz"
        if c["stream"] == "pmb" and (sd / CM.ref_name(c)).is_file():
            rebuild(sd / CM.ref_name(c), c, feed, lambda w: self.raw / w["namespace"] / w["session"] / w["gz"])
            return "box rebuild"
        if self.tr is None:
            raise Unavailable(f"{CM.cid(c)}: not on the box and no Drive transport")
        rel = f"{c['namespace']}/session_{c['session']}"
        if c["stream"] == "pm":
            read_gz(self.sc.get(self.tr, f"{rel}/{c['gz']}", c["gz_bytes"], keep=True), c, feed)
            return "drive gz"
        stem = c["gz"][:-len(".jsonl.gz")]
        try:
            rmp = self.sc.get(self.tr, f"{rel}/{stem}.ref.manifest.json", CM.MANIFEST_MAX_B)
            rm, why = CM.read_json(rmp)
            bad = CM.ref_schema(rm, c) if rm is not None else why
            if bad:
                raise Mismatch(f"{CM.cid(c)}: the Drive reference manifest: {bad}", [rmp])
            where = {}
            for w in rm["witnesses"]:
                local = self.raw / w["namespace"] / w["session"] / w["gz"]
                where[w["gz"]] = local if local.is_file() else \
                    self.sc.get(self.tr, f"{w['namespace']}/{w['session']}/{w['gz']}", w["gz_bytes"], keep=True)
            self.sc.get(self.tr, f"{rel}/{stem}.ref.gz", rm["ref"]["bytes"])
            rebuild(rmp, c, feed, lambda w: where[w["gz"]])
        finally:
            self.sc.clear_work()
        return "drive rebuild"


def read_gz(gz: Path, c: dict, feed: Callable[[bytes], None]) -> None:
    n, sha = CM.sha256_file(gz)
    if n != c["gz_bytes"] or sha != c["gz_sha256"]:
        raise Mismatch(f"{CM.cid(c)}: the gz is not the sealed chunk", [gz])
    h, k = hashlib.sha256(), 0
    with gzip.open(gz, "rb") as fh:
        for line in fh:
            h.update(line)
            k += 1
            feed(line)
    if h.hexdigest() != c["raw_sha256"] or k != c["raw_lines"]:
        raise Mismatch(f"{CM.cid(c)}: the content is not the sealed chunk", [gz])


def rebuild(rm_path: Path, c: dict, feed: Callable[[bytes], None], locate: Callable[[dict], Path]) -> None:
    try:
        rm = json.loads(rm_path.read_text(encoding="utf-8"))
    except ValueError:
        raise Mismatch(f"{CM.cid(c)}: the reference manifest does not parse", [rm_path])
    bad = CM.ref_schema(rm, c)
    if bad:
        raise Mismatch(f"{CM.cid(c)}: the reference manifest: {bad}", [rm_path])
    body = rm_path.parent / rm["ref"]["name"]
    paths = [locate(w) for w in rm["witnesses"]]
    used = [rm_path, body] + paths                        # everything a mismatch below depends on (#173r1 R4b)
    for w, q in zip(rm["witnesses"], paths):
        if not q.is_file():
            raise Unavailable(f"{CM.cid(c)}: witness {w['gz']} is not available")
        n, sha = CM.sha256_file(q)
        if n != w["gz_bytes"] or sha != w["gz_sha256"]:
            raise Mismatch(f"{CM.cid(c)}: witness {w['gz']} differs from the reference manifest", used)
    if not body.is_file():
        raise Unavailable(f"{CM.cid(c)}: the reference body is not available")
    n, sha = CM.sha256_file(body)
    if n != rm["ref"]["bytes"] or sha != rm["ref"]["sha256"]:
        raise Mismatch(f"{CM.cid(c)}: the reference body differs from its manifest", used)
    dec, _ = CM.pmb_ref()
    h, k = hashlib.sha256(), [0]

    def on_line(b: bytes) -> None:
        h.update(b)
        k[0] += 1
        feed(b)
    try:
        dec.rebuild(body, rm["dictionary"], paths, on_line=on_line)
    except ValueError as e:
        raise Mismatch(f"{CM.cid(c)}: the rebuild failed: {e}", used)
    if h.hexdigest() != c["raw_sha256"] or k[0] != c["raw_lines"]:
        raise Mismatch(f"{CM.cid(c)}: the rebuild is not the sealed chunk", used)


class Occurrences:
    """The structural parse of a chunk (r1 R2): every line an envelope with an integer m; for a msg of a wanted feed
    the payload parsed (except the text heartbeat reply "PONG") and every event examined; the last_trade_price events
    of wanted (feed, asset) pairs kept with their coordinates.  Anything else that does not parse is malformed
    (`invalid`)."""

    def __init__(self, src: int, c: dict, wanted: dict):
        self.src, self.c, self.wanted = src, c, wanted           # wanted: feed -> set of assets
        self.lines, self.occ, self.malformed = 0, {}, []

    def feed(self, line: bytes) -> None:
        self.lines += 1
        try:
            e = json.loads(line)
        except ValueError:
            self.bad("not JSON")
            return
        if not isinstance(e, dict) or type(e.get("m")) is not int or not isinstance(e.get("f"), str):
            self.bad("not an envelope with an integer m")
            return
        assets = self.wanted.get(e["f"])
        if assets is None or e.get("k") != "msg" or e.get("p") == "PONG":
            return                                          # "PONG": the venue's text heartbeat reply (make_v4.py)
        try:
            p = json.loads(e["p"])
        except (ValueError, KeyError, TypeError):
            self.bad(f"the payload of {e['f']} does not parse")
            return
        for i, ev in enumerate(p if isinstance(p, list) else [p]):
            if not isinstance(ev, dict):
                self.bad(f"event {i} of {e['f']} is not an object")
            elif ev.get("event_type") == "last_trade_price" and str(ev.get("asset_id")) in assets:
                coord = (e["m"], self.src, self.c["session"], self.c["hour"], self.c["part"], self.lines, i)
                ident = json.dumps(ev, sort_keys=True, separators=(",", ":"))
                self.occ.setdefault((e["f"], str(ev["asset_id"])), []).append((coord, ident))

    def bad(self, why: str) -> None:
        if len(self.malformed) < 3:
            self.malformed.append(f"line {self.lines}: {why}")
        else:
            self.malformed[-1:] = [f"... and later lines (last {self.lines}: {why})"]


def match(occ: list, m0: int, m1: int) -> dict:
    """The canonical matching over the occurrences read [(coord, identity)] of both sources: the relevant segments
    and the outputs [(first m, kind, main m - backup m or None, identity sha256, identity, main m or None, backup m
    or None)] assigned to [m0, m1).  outputs_sha256 and the counts use the first four fields only."""
    by: dict = {}
    for coord, ident in occ:
        by.setdefault(ident, []).append(coord)
    outputs, segs = [], []
    for ident, coords in by.items():
        coords.sort()
        groups, cur = [], [coords[0]]
        for x in coords[1:]:
            if x[0] - cur[-1][0] > DELTA_NS:
                groups.append(cur)
                cur = [x]
            else:
                cur.append(x)
        groups.append(cur)
        isha = hashlib.sha256(ident.encode()).hexdigest()
        for g in groups:
            if g[-1][0] < m0 - DELTA_NS or g[0][0] > m1 + DELTA_NS:
                continue
            segs.append({"identity_sha256": isha, "first": g[0][0], "last": g[-1][0], "span_ns": g[-1][0] - g[0][0],
                         "main": sum(1 for x in g if x[1] == 0), "backup": sum(1 for x in g if x[1] == 1)})
            a, b = [x for x in g if x[1] == 0], [x for x in g if x[1] == 1]
            i = j = 0
            while i < len(a) or j < len(b):
                if i < len(a) and j < len(b) and abs(a[i][0] - b[j][0]) <= DELTA_NS:
                    o = (min(a[i][0], b[j][0]), "pair", a[i][0] - b[j][0], a[i][0], b[j][0])
                    i, j = i + 1, j + 1
                elif j >= len(b) or (i < len(a) and a[i] < b[j]):
                    o, i = (a[i][0], "main_only", None, a[i][0], None), i + 1
                else:
                    o, j = (b[j][0], "backup_only", None, None, b[j][0]), j + 1
                if m0 <= o[0] < m1:
                    outputs.append((o[0], o[1], o[2], isha, ident, o[3], o[4]))
    outputs.sort(key=lambda o: (o[0], o[1], o[3]))
    return {"outputs": outputs, "segments": segs}


def finish(r: dict) -> dict:
    for st in PRECEDENCE:
        if r[st]:
            r["state"], r["reasons"] = st, r[st]
            break
    else:
        r["state"], r["reasons"] = "covered", []
    for st in PRECEDENCE:
        del r[st]
    return r


class Hour:
    def __init__(self, inp: Inputs, reader: Reader, result_path: Path):
        self.inp, self.reader, self.rp = inp, reader, result_path
        self.res = inp.json(result_path)
        if not isinstance(self.res, dict):
            raise ValueError(f"{result_path}: not a segments result")
        self.S, self.H = str(self.res.get("session")), str(self.res.get("hour"))
        self.wanted: dict = {}
        for w in self.res.get("windows") or []:
            for L in (w.get("legs") or []) if isinstance(w, dict) else []:
                for f in (f"PM:{w.get('slug')}", f"PMB:{w.get('slug')}"):
                    self.wanted.setdefault(f, set()).add(str(L.get("asset")))
        self._occ: dict = {}
        self._anchors: Optional[list] = None
        self.reads: dict = {}
        self.needed: set = set()                         # #179r1: backup sessions some context of the result needs
        self.seen: dict = {}                              # the others: session -> after / excluded (boot)
        self.tapes: dict = {}                             # (window_ts, leg) -> the matched outputs (leg_tape)

    def occurrences(self, c: dict) -> Occurrences:
        """The chunk's parse, read once per result.  A failed read is recorded in reads and bound (#173 R5): the box
        presence behind an unavailable chunk, the bytes behind a mismatch, so their repair is noticed."""
        k = CM.cid(c)
        if k not in self._occ:
            o = Occurrences(0 if c["namespace"] == "dev" else 1, c, self.wanted)
            try:
                via = self.reader.read(c, o.feed)
            except Mismatch as e:
                self.reads[k] = {"error": f"mismatch: {e}", "gz_sha256": c["gz_sha256"]}
                for q in box_paths(self.inp.raw, c) + e.paths:
                    if is_under(q, self.inp.raw):
                        self.inp.raw_bytes(q)                 # a box file: its repair revalidates as changed
                    else:                                     # a Drive copy: no local identity; retried on backoff
                        self.inp.bound[f"retry:{k}"] = f"mismatch in a Drive copy: {e}"[:300]
                raise
            except (Unavailable, CM.TransportError, CM.DiskDeferred) as e:
                self.reads[k] = {"error": f"{type(e).__name__}: {e}", "gz_sha256": c["gz_sha256"]}
                self.inp.bound[f"unavailable:{k}"] = presence(self.inp.raw, c)
                raise
            self.reads[k] = {"via": via, "gz_sha256": c["gz_sha256"]}
            self._occ[k] = o
        return self._occ[k]

    def attributed_anchors(self, boot: str) -> list:
        if self._anchors is None:
            self._anchors = attributed_anchors(self.inp, boot)
        return self._anchors

    def backups(self, lo: int, hi: int, boot: str, r: dict) -> tuple[list, list, dict]:
        """(included [(sid, evidence)], excluded by boot, set aside by span) for the context [lo, hi] (#173 r1, see the
        module text); problems go to r."""
        inc, exc, aside = [], [], {}
        for sid in self.inp.sessions_listed("second"):
            a, _ = self.inp.attributed(f"second/session_{sid}")
            if a is not None and a["boot_id"] != boot:
                exc.append({"session": sid, "boot_id": a["boot_id"]})
                self.seen.setdefault(sid, f"excluded (boot {a['boot_id']})")
                continue
            mf = self.inp.manifest("second", sid)
            if mf["span"] is None:
                self.needed.add(sid)
                r["invalid" if mf["state"] == "invalid" else "unknown"].append(mf["reason"])
                continue
            sa, sb, by = own_span(mf, self.attributed_anchors(boot))
            if by and by.startswith("anchor of ") and not sa > hi:
                self.needed.add(by[len("anchor of "):])  # the anchor that bounds this session is its evidence
            if sa > hi or (sb is not None and sb < lo):
                aside[sid] = "after" if sa > hi else f"before ({by})"
                if sa > hi:
                    self.seen.setdefault(sid, "after")
                else:
                    self.needed.add(sid)
                continue
            self.needed.add(sid)
            if a is None:
                r["unknown"].append(f"second/session_{sid} may reach the context and is not attributed to a boot")
                continue
            B = self.inp.session("second", sid)
            if B["state"] != "complete":
                r["invalid" if B["state"] == "invalid" else "unknown"].append(B["reason"])
                continue
            inc.append((sid, B))
        spans = sorted((B["span"][0], B["span"][1], sid) for sid, B in inc)
        for (_, b1, s1), (a2, _, s2) in zip(spans, spans[1:]):
            if a2 <= b1:
                r["invalid"].append(f"backup sessions {s1} and {s2} overlap")
        return inc, exc, aside

    def epochs(self, ns: str, sid: str, feed: str) -> tuple[list, list, list]:
        """(intervals, unknown reasons, invalid reasons) of a session's feed from the coverage files of H-3..H+1."""
        agg: dict = {}
        unknown, invalid = [], []
        hours = [hour_add(self.H, k) for k in range(-LOOKBACK_H, 2)]
        for h in hours:
            try:
                d = self.inp.coverage(ns, h)
            except ValueError:
                invalid.append(f"coverage_{ns}_{h} does not parse")
                continue
            if d is None:
                unknown.append(f"coverage_{ns}_{h} absent")
                continue
            s = (d.get("sessions") or {}).get(f"session_{sid}")
            if s is None:
                continue
            if s.get("status") != "ok":
                unknown.append(f"coverage_{ns}_{h}: session {sid} is {s.get('status')}")
                continue
            for e, ep in sorted(((s.get("feeds") or {}).get(feed) or {}).get("epochs", {}).items()):
                if ep.get("m_missing"):
                    invalid.append(f"coverage_{ns}_{h}: {feed} epoch {e} has an envelope without m")
                a = agg.setdefault(e, {"open": None, "term": None, "last": None})
                for k, f in (("open", "open_m"), ("term", "term_m")):
                    if a[k] is None and ep.get(f) is not None:
                        a[k] = ep[f]
                if ep.get("last_env_m") is not None:
                    a["last"] = ep["last_env_m"]
        iv = []
        for e, a in sorted(agg.items()):
            if a["open"] is None:
                unknown.append(f"{ns}/{sid} {feed} epoch {e}: no open record back to {hours[0]}")
                continue
            hi = a["term"] if a["term"] is not None else a["last"]
            if hi is not None:
                iv.append([a["open"], hi])
        return iv, unknown, invalid

    def loss_brackets(self, slug: str, asset: str) -> tuple[list, Optional[str]]:
        sf = self.res.get("segments_file") or {}
        p = self.rp.parent / str(sf.get("file"))
        b = self.inp.raw_bytes(p)
        if b is None:
            return [], f"segments file {p.name} absent"
        if hashlib.sha256(b).hexdigest() != sf.get("sha256"):
            return [], f"segments file {p.name} is not the result's"
        out = []
        for ln in gzip.decompress(b).decode("utf-8").splitlines():
            s = json.loads(ln)
            if s.get("feed") == f"PM:{slug}" and str(s.get("asset")) == asset and s.get("loss_onset_lower"):
                out.append([s["loss_onset_lower"]["m"], s["end"]["m"]])
        return out, None

    def leg(self, w: dict, L: dict, S: dict, boot: str) -> dict:
        slug, asset = w["slug"], str(L.get("asset"))
        m0, m1 = w["mapped"]["m0"], w["mapped"]["m1"]
        r = {"leg": L.get("leg"), "asset": asset, "invalid": [], "unknown": [], "not_eligible": []}
        feeds = {0: f"PM:{slug}", 1: f"PMB:{slug}"}
        mt, inc, decided = None, [], False
        for x in X_STEPS_NS:
            lo, hi = m0 - DELTA_NS - x, m1 + DELTA_NS + x
            r["invalid"], r["unknown"], r["not_eligible"] = [], [], []
            inc, _exc, aside = self.backups(lo, hi, boot, r)
            r.update({"x_ns": x, "context_ns": [lo, hi], "backup_sessions": [s for s, _ in inc],
                      "set_aside": {"before_stop": sum(1 for v in aside.values() if v == "before (stop)"),
                                    "before_next_anchor": {k: v for k, v in aside.items() if "anchor of" in v}}})
            if r["invalid"] or r["unknown"]:
                break
            occ = []
            try:
                for sess in [S] + [B for _, B in inc]:
                    for c in sess["chunks"]:
                        if c["max_m"] < lo or c["min_m"] > hi:
                            continue
                        o = self.occurrences(c)
                        if o.malformed:
                            r["invalid"].append(f"{CM.cid(c)}: {o.malformed[0]}")
                        occ += [y for y in o.occ.get((feeds[o.src], asset), []) if lo <= y[0][0] <= hi]
            except Mismatch as e:
                r["invalid"].append(str(e))
            except (Unavailable, CM.TransportError, CM.DiskDeferred) as e:
                r["unknown"].append(f"a chunk could not be read: {e}")
            if r["invalid"] or r["unknown"]:
                break
            mt = match(occ, m0, m1)
            long_n, open_n = 0, 0
            for s in mt["segments"]:
                if s["span_ns"] > SEG_MAX_NS:
                    long_n += 1
                    continue
                for e0, e1 in ((s["first"] - DELTA_NS, s["first"]), (s["last"], s["last"] + DELTA_NS)):
                    if e0 < lo or e1 > hi:
                        open_n += 1
                        break
                    if not (S["span"][0] <= e0 and e1 <= S["span"][1]):
                        r["unknown"].append(f"segment {s['identity_sha256'][:12]}: its closure leaves S's span")
                        break
                    if not any(B["span"][0] <= e0 and e1 <= B["span"][1] for _, B in inc):
                        r["unknown"].append(f"segment {s['identity_sha256'][:12]}: its closure needs backup absence "
                                            "outside one backup session (between sessions is unknown)")
                        break
            if long_n:
                r["not_eligible"].append(f"{long_n} segment(s) span more than 600 s")
            if long_n or r["unknown"] or not open_n:
                decided = True
                break
        if not decided and not (r["invalid"] or r["unknown"]):
            r["unknown"].append("a segment is not closed within the largest context")
        if r["invalid"] or r["unknown"] or mt is None:
            return finish(r)
        out = mt["outputs"]
        self.tapes[(w["window_ts"], L.get("leg"))] = out
        r["counts"] = {k: sum(1 for o in out if o[1] == k) for k in ("pair", "main_only", "backup_only")}
        r["counts"]["near_pairs"] = sum(1 for o in out if o[1] == "pair" and abs(o[2]) > DELTA_NS // 2)
        r["segments"] = len(mt["segments"])
        r["outputs_sha256"] = hashlib.sha256("".join(f"{o[0]} {o[1]} {o[3]}\n" for o in out).encode()).hexdigest()
        loss, why = self.loss_brackets(slug, asset)
        if why:
            r["unknown"].append(why)
        main_iv, u, i = self.epochs("dev", self.S, feeds[0])
        r["unknown"] += u
        r["invalid"] += i
        back_iv = []
        for sid, _ in inc:
            iv, u, i = self.epochs("second", sid, feeds[1])
            back_iv += iv
            r["unknown"] += u
            r["invalid"] += i
        mg = merge(subtract((m0, m1), main_iv) + intersect([[m0, m1]], loss))
        bg = subtract((m0, m1), back_iv)
        residue = intersect(mg, bg)
        r.update({"main_gaps": mg, "backup_gaps": bg, "residue": residue})
        if residue:
            r["not_eligible"].append(f"union coverage residue {sum(b - a for a, b in residue) / 1e9:.3f} s")
        return finish(r)

    def produce(self, only: Optional[tuple] = None) -> dict:
        """Every window and leg of the result, or with only=(window_ts, leg) just that one, through the same gates."""
        a, conflict = self.inp.attributed(f"dev/session_{self.S}")
        S = self.inp.session("dev", self.S)
        gate = None
        if conflict:
            gate = ("invalid", "session_boot evidence conflicts or is malformed")
        elif a is None:
            gate = ("unknown", f"S {self.S} is not attributed to a boot")
        elif S["state"] != "complete":
            gate = ("invalid" if S["state"] == "invalid" else "unknown", S["reason"])
        wins = []
        for w in self.res.get("windows") or []:
            if only is not None and not (isinstance(w, dict) and w.get("window_ts") == only[0]):
                continue
            ok = isinstance(w, dict)
            base = {"window_ts": w.get("window_ts"), "slug": w.get("slug"), "segments_status": w.get("status")} \
                if ok else {}
            mp = w.get("mapped") if ok else None
            legs = (w.get("legs") or []) if ok else []
            if only is not None:
                legs = [L for L in legs if isinstance(L, dict) and L.get("leg") == only[1]]
            if not ok or w.get("status") != "validated" or not CM.nonneg_int(w.get("window_ts")) \
                    or not isinstance(w.get("slug"), str) \
                    or not (isinstance(mp, dict) and CM.nonneg_int(mp.get("m0")) and CM.nonneg_int(mp.get("m1"))
                            and mp["m1"] > mp["m0"]):
                g = ("unknown", "the window is not validated and mapped")
            else:
                g = gate
                base.update({"m0": mp["m0"], "m1": mp["m1"]})
            if g is not None:
                wins.append({**base, "legs": [{"leg": L.get("leg"), "asset": str(L.get("asset")), "state": g[0],
                                               "reasons": [g[1]]} for L in legs]})
            else:
                wins.append({**base, "legs": [self.leg(w, L, S, a["boot_id"]) for L in legs]})
        ev = {"state": S["state"], "reason": S.get("reason"), "manifest_clean": S.get("manifest_clean"),
              "span": S.get("span"), "boot_id": None if a is None else a["boot_id"]}
        return {"main_session": ev, "windows": wins, "reads": dict(sorted(self.reads.items()))}


def prune(h: "Hour", inp: "Inputs") -> dict:
    """#179r1: every listed backup session that no context of the result NEEDED leaves the bound map (its manifest and
    attribution keys) and the bound listing, which stays (possibly empty).  Returns the undigested discovery record of
    the dropped sessions (their classification, manifest sha256 and attribution as read in this run)."""
    if "listing:second" not in inp.bound:
        return {"listing": None, "dropped": {}}
    listed = list(inp.bound["listing:second"])
    dropped = {}
    for sid in listed:
        if sid in h.needed:
            continue
        man = inp.raw / "second" / f"session_{sid}" / "session_manifest.json"
        dropped[sid] = {"class": h.seen.get(sid, "not consulted"), "manifest_sha256": inp.bound.pop(f"file:{man}", None),
                        "attribution": inp.bound.pop(f"session_boot:second/session_{sid}", None)}
    inp.bound["listing:second"] = [s for s in listed if s not in dropped]
    return {"listing": listed, "dropped": dropped}


def write_discovery(out: Path, S: str, H: str, disc: dict) -> None:
    """The latest discovery evidence of (S, H): replaced on every run, never digested (#179r1)."""
    CM.replace_write(out / f"session_{S}" / ".discovery" / f"{H}.json",
                     {"session": S, "hour": H, "at_utc": CM.utc(), "note": "latest discovery only; not digested, not "
                      "historical audit evidence", **disc})


def attributed_anchors(inp: "Inputs", boot: str) -> list:
    """Sorted (anchor_mono_ns, session) of the backup sessions attributed to S's boot (on S's clock)."""
    out = []
    for sid in inp.sessions_listed("second"):
        a, _ = inp.attributed(f"second/session_{sid}")
        mf = inp.manifest("second", sid)
        if a is not None and a["boot_id"] == boot and mf["span"] is not None:
            out.append((mf["span"][0], sid))
    return sorted(out)


def own_span(mf: dict, anchors: list) -> tuple:
    """(anchor, bound or None, what bounds it) on the session's own clock: its stop, else the first anchor of S's boot
    after its own (see the module text)."""
    sa, sb = mf["span"]
    if sb is not None:
        return sa, sb, "stop"
    nxt = [(x, s2) for x, s2 in anchors if x > sa]
    return (sa, nxt[0][0], f"anchor of {nxt[0][1]}") if nxt else (sa, None, None)


def is_under(q: Path, root: Path) -> bool:
    try:
        Path(q).resolve().relative_to(Path(root).resolve())
        return True
    except ValueError:
        return False


def conflicts_digest(attr: dict) -> str:
    return hashlib.sha256(json.dumps(attr["conflicts"], sort_keys=True).encode()).hexdigest()


def box_paths(raw: Path, c: dict) -> list:
    """The box files a chunk's read may use: its full gz and, for pmb, its reference manifest."""
    sd = raw / c["namespace"] / f"session_{c['session']}"
    return [sd / c["gz"]] + ([sd / CM.ref_name(c)] if c["stream"] == "pmb" else [])


def presence(raw: Path, c: dict) -> dict:
    return {q.name: q.is_file() for q in box_paths(raw, c)}


def dependency_digest(bound: dict, tool: str) -> str:
    return hashlib.sha256(json.dumps([tool, sorted(bound.items())], sort_keys=True, separators=(",", ":"))
                          .encode()).hexdigest()


def result_digest(doc: dict) -> str:
    """The certification itself (#173 R5): states, reasons, counts, gaps, sessions and read outcomes; not the time."""
    keep = {k: doc[k] for k in ("session", "hour", "main_session", "windows", "reads")}
    return hashlib.sha256(json.dumps(keep, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def newest(out: Path, S: str, H: str) -> Optional[Path]:
    vs = sorted((out / f"session_{S}").glob(f"union_{S}_{H}_v*.json"), key=lambda p: int(p.stem.rsplit("_v", 1)[1]))
    return vs[-1] if vs else None


def write_once(final: Path, doc: dict) -> None:
    """Temporary file, fsync, hard link: never replaces an existing file."""
    final.parent.mkdir(parents=True, exist_ok=True)
    tmp = final.with_name(f".{final.name}.tmp{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    try:
        os.link(tmp, final)
    finally:
        tmp.unlink()
    CM.fsync_dir(final.parent)


def publish(out: Path, S: str, H: str, doc: dict) -> tuple[str, Path]:
    """Versioned: union_<S>_<H>_v<k>.json, k = 1 + the newest, unless the newest has the same dependency digest AND
    the same result digest (#173 R5); a newest version that does not parse is superseded."""
    last = newest(out, S, H)
    if last is not None:
        try:
            old = json.loads(last.read_text(encoding="utf-8"))
        except ValueError:
            old = {}
        if isinstance(old, dict) and (old.get("dependency_digest"), old.get("result_digest")) == \
                (doc["dependency_digest"], doc["result_digest"]):
            return "unchanged", last
        doc["supersedes"] = {"file": last.name, "sha256": CM.sha256_file(last)[1]}
    k = 1 + (int(last.stem.rsplit("_v", 1)[1]) if last is not None else 0)
    p = out / f"session_{S}" / f"union_{S}_{H}_v{k}.json"
    write_once(p, doc)
    return "written", p


def produce(result: Path, out: Path, inp: Inputs, reader: Reader) -> tuple[str, Path, dict]:
    tool = CM.sha256_file(Path(__file__))[1]
    h = Hour(inp, reader, result)
    body = h.produce()
    disc = prune(h, inp)
    doc = {"tool": "union_windows.py", "tool_sha256": tool,
           "design": "DESIGN_RESEARCH_READY.md H1 r0-r5, #171, #172, #173 r1; DESIGN_READINESS.md F1 (#179r1)",
           "session": h.S, "hour": h.H,
           "segments_result": result.name, "delta_ns": DELTA_NS, "matching": MATCHING, "x_steps_ns": list(X_STEPS_NS),
           "segment_max_ns": SEG_MAX_NS, "made_utc": CM.utc(), **body,
           "note": "the observed-notification multiset under the canonical matching; not uniquely identified trades"}
    doc["bound"] = dict(sorted(inp.bound.items()))
    doc["dependency_digest"] = dependency_digest(inp.bound, tool)
    doc["result_digest"] = result_digest(doc)
    what, p = publish(out, h.S, h.H, doc)
    write_discovery(out, h.S, h.H, disc)
    return what, p, doc


COORDINATES = "(m, source 0 main / 1 backup, session, hour, part, line, event index)"


def leg_tape(result: Path, inp: Inputs, reader: Reader, window_ts: int, leg: str) -> dict:
    """One (W, L) recomputed through every gate of Hour.produce (the main session's completeness, boot conflicts, the
    validated mapping, the leg's coverage, verified reads and closure; #174 R2), for the reader: the leg record as
    union_<S>_<H> records it, the matched outputs (first m, kind, identity, both receipts) when the matching ran, and
    the exact binding to compare with the pinned record before any output."""
    h = Hour(inp, reader, result)
    body = h.produce(only=(window_ts, leg))
    prune(h, inp)                                         # the producer's shaping (#179r1)
    wins = body["windows"]
    if len(wins) != 1 or len(wins[0]["legs"]) != 1:
        raise ValueError(f"{result.name}: window {window_ts} leg {leg} is not in the segments result")
    w = wins[0]
    L = w["legs"][0]
    outs = h.tapes.get((window_ts, leg))
    return {"tool_sha256": CM.sha256_file(Path(__file__))[1], "matching": MATCHING, "delta_ns": DELTA_NS,
            "x_steps_ns": list(X_STEPS_NS), "segment_max_ns": SEG_MAX_NS, "coordinates": COORDINATES,
            "binding": {"session": h.S, "hour": h.H, "window_ts": w.get("window_ts"), "m0": w.get("m0"),
                        "m1": w.get("m1"), "slug": w.get("slug"), "feeds": [f"PM:{w.get('slug')}",
                                                                            f"PMB:{w.get('slug')}"],
                        "leg": L.get("leg"), "asset": L.get("asset"),
                        "segments_result_sha256": inp.bound.get(f"file:{result}")},
            "main_session": body["main_session"], "leg": L, "reads": body["reads"],
            "outputs": None if outs is None else [
                {"m": o[0], "kind": o[1], "identity_sha256": o[3], "event": json.loads(o[4]), "m_main": o[5],
                 "m_backup": o[6]} for o in outs]}


def unavailable_chunk(k: str) -> dict:
    """The identity fields presence() needs, from a chunk id "<ns>/session_<sid>/<stream>_<hour>_<part>"."""
    ns, sess, name = k.split("/")
    stream, hour, part = name.split("_")
    sid = sess[len("session_"):]
    return {"namespace": ns, "session": sid, "stream": stream, "gz": f"{stream}_{sid}_{hour}_{part}.jsonl.gz"}


def irrelevant(inp: Inputs, sid: str, boot: Optional[str], contexts: list) -> bool:
    """A session newly in the listing provably holds nothing of S's boot in any of the result's contexts, by the
    selection's own rules (#173r1 R4a): attributed to another boot, or its own-clock span misses every context."""
    a, _ = inp.attributed(f"second/session_{sid}")
    if a is not None and boot is not None and a["boot_id"] != boot:
        return True
    mf = inp.manifest("second", sid)
    if boot is None or not contexts or mf["span"] is None:
        return False
    sa, sb, _ = own_span(mf, attributed_anchors(inp, boot))
    return all(sa > hi or (sb is not None and sb < lo) for lo, hi in contexts)


def revalidate(bound: dict, inp: Inputs, doc: Optional[dict] = None) -> Optional[str]:
    """None when every bound input is still as bound (#173 R4), else the first key that differs.  A listing may have
    gained a session only if that session is provably irrelevant to every context of doc (#173r1 R4a); it must not
    have lost one.  retry: keys (a mismatch in a Drive copy) never count as changed: their result is retried on the
    backoff (settled() refuses them)."""
    doc = doc or {}
    contexts = [L["context_ns"] for w in doc.get("windows") or [] for L in w.get("legs") or [] if L.get("context_ns")]
    boot = (doc.get("main_session") or {}).get("boot_id")
    for k, v in bound.items():
        kind, _, rest = k.partition(":")
        if kind in ("file", "bytes"):
            cur = inp.cache.sha(Path(rest))
        elif kind == "mindex_record":
            cur = inp.record_state(rest)
        elif kind == "session_boot" and rest == "conflicts":
            inp.attributed("-")
            cur = conflicts_digest(inp._attr)
        elif kind == "session_boot":
            a, _ = inp.attributed(rest)
            cur = None if a is None else {"boot_id": a["boot_id"], **a["evidence"]}
        elif kind == "listing":
            cur = set(inp.sessions_listed(rest))
            if not set(v) <= cur or not all(irrelevant(inp, x, boot, contexts) for x in sorted(cur - set(v))):
                return k
            continue
        elif kind == "retry":
            continue
        elif kind == "unavailable":
            cur = presence(inp.raw, unavailable_chunk(rest))
        else:
            return k
        if cur != v:
            return k
    return None


def decided(doc: dict) -> bool:
    """At least one leg, and none `unknown` (an empty result is never decided)."""
    legs = [L for w in doc.get("windows") or [] for L in w.get("legs") or []]
    return bool(legs) and all(L.get("state") != "unknown" for L in legs)


def settled(p: Optional[Path], inp: Inputs) -> bool:
    """A version of this tool, decided, with no Drive-copy mismatch to retry, whose bound inputs all revalidate: the
    runner skips it (#173 R4, #173r1 R4a-b)."""
    if p is None:
        return False
    d = json.loads(p.read_text(encoding="utf-8"))
    b = d.get("bound") or {}
    return d.get("tool_sha256") == CM.sha256_file(Path(__file__))[1] and decided(d) and \
        not any(k.startswith("retry:") for k in b) and revalidate(b, inp, d) is None


def results(seg: Path) -> list:
    """Every segments result (oldest hour first) under the segments directory."""
    out = []
    for p in seg.glob("session_*/segments_*.json"):
        m = RESULT_RE.match(p.name)
        if m and p.parent.name == f"session_{m.group(1)}":
            out.append((m.group(2), m.group(1), p))
    return sorted(out)


RETRY_S = 6 * 3600                      # an unchanged result that read chunks: 6 h, doubling, at most RETRY_MAX_S
RETRY_MAX_S = 7 * 86400
ERROR_RETRY_S = 3600
START_MIN_S = 450                       # a result is started only with this much time left (measured: 241-346 s)


def attempt_file(out: Path, sid: str, hour: str) -> Path:
    return out / ".attempts" / f"{sid}_{hour}.json"


def next_due(out: Path, sid: str, hour: str) -> float:
    try:
        return float(json.loads(attempt_file(out, sid, hour).read_text(encoding="utf-8"))["next_due"])
    except (OSError, ValueError, KeyError, TypeError):
        return 0.0


def record_attempt(out: Path, sid: str, hour: str, outcome: str, read: bool, detail: Optional[str] = None) -> None:
    """The result's attempt record: a result that read chunks and did not change backs off (RETRY_S doubling, capped),
    one that read chunks and changed waits ERROR_RETRY_S (its inputs may still be arriving); one that failed backs
    off from ERROR_RETRY_S; one blocked before any read (an open session, a pending seal or index) is due again at the
    next run."""
    f = attempt_file(out, sid, hour)
    try:
        prev = json.loads(f.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        prev = {}
    now = time.time()
    if outcome != "started" and prev.get("outcome") == "started":   # this attempt's own marker
        base_streak, n = prev.get("base_streak", 0), prev.get("attempts", 1)
    else:
        base_streak, n = prev.get("streak", 0), prev.get("attempts", 0) + 1
    if outcome == "started":                              # a run killed inside the result leaves this, backing off
        streak, wait = base_streak + 1, min(ERROR_RETRY_S * 2 ** base_streak, RETRY_MAX_S)
    elif outcome == "error" or (outcome == "unchanged" and read):
        streak = base_streak + 1
        wait = min((ERROR_RETRY_S if outcome == "error" else RETRY_S) * 2 ** (streak - 1), RETRY_MAX_S)
    else:
        streak, wait = 0, (ERROR_RETRY_S if read else 0)
    CM.replace_write(f, {"session": sid, "hour": hour, "outcome": outcome, "read_chunks": read, "detail": detail,
                         "at_utc": CM.utc(now), "streak": streak, "base_streak": base_streak, "next_due": now + wait,
                         "attempts": n})


def cmd_run(seg: Path, out: Path, mk: Callable[[FileCache], tuple], max_n: int, deadline: float) -> int:
    """Oldest first: a settled result is skipped; one whose bound inputs changed is due at once; any other follows its
    attempt record.  At most max_n results that read chunks, none started within START_MIN_S of the deadline.  A
    result that raises is recorded and backs off; the others go on."""
    done, cache, errors = 0, FileCache(), 0
    for hour, sid, p in results(seg):
        if done >= max_n or time.time() >= deadline - START_MIN_S:
            break
        try:                                              # #173 R4: a bad prior output never stops the run
            last = newest(out, sid, hour)
            if settled(last, mk(cache)[0]):
                continue
            prior = json.loads(last.read_text(encoding="utf-8")) if last is not None else None
            changed = prior is not None and revalidate(prior.get("bound") or {}, mk(cache)[0], prior) is not None
        except Exception as e:  # noqa: BLE001
            changed = True
            print(f"union_windows: {p.name}: the prior output could not be checked ({type(e).__name__}: {e}); "
                  "recomputing", flush=True)
        if not changed and time.time() < next_due(out, sid, hour):
            continue                                      # inputs as bound: the backoff applies
        record_attempt(out, sid, hour, "started", False)
        try:
            what, q, doc = produce(p, out, *mk(cache))
        except Exception as e:  # noqa: BLE001  (recorded; the next results still run)
            errors += 1
            record_attempt(out, sid, hour, "error", False, f"{type(e).__name__}: {e}"[:500])
            print(f"union_windows: {p.name}: error {type(e).__name__}: {e}", flush=True)
            continue
        read = bool(doc["reads"])
        record_attempt(out, sid, hour, what, read)
        done += read
        states: dict = {}
        for w in doc["windows"]:
            for L in w["legs"]:
                states[L["state"]] = states.get(L["state"], 0) + 1
        print(f"union_windows: {p.name}: {what} {q.name} {states}", flush=True)
    return 0 if not errors else 2


def main(argv: list) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("one", "run"))
    ap.add_argument("src")
    ap.add_argument("out")
    for k in ("raw", "mindex", "cov", "boot", "seals"):
        ap.add_argument(f"--{k}", required=True)
    ap.add_argument("--drive")
    ap.add_argument("--lock")
    ap.add_argument("--max", type=int, default=4)
    ap.add_argument("--deadline", type=float, default=float("inf"))
    a = ap.parse_args(argv)
    fd = None
    if a.lock is not None:
        fd = CM.hold_heavy_lock(a.lock)
        if fd is None:
            print("union_windows: the heavy lock is busy")
            return 75
    out = Path(a.out)
    if fd is not None:                                    # under the lock no other run, nor a download of one, lives
        shutil.rmtree(out / ".scratch", ignore_errors=True)
    scratch = CM.Scratch(out, f"u{os.getpid()}") if a.drive else None
    transport = CM.Rclone(a.drive, fd) if a.drive else None

    def mk(cache: Optional[FileCache] = None) -> tuple:
        return (Inputs(Path(a.raw), Path(a.mindex), Path(a.cov), Path(a.boot), Path(a.seals), cache=cache),
                Reader(Path(a.raw), transport, scratch))
    try:
        if a.cmd == "one":
            what, p, _ = produce(Path(a.src), out, *mk())
            print(f"union_windows: {Path(a.src).name}: {what} {p.name}")
            return 0
        return cmd_run(Path(a.src), out, mk, a.max, a.deadline)
    finally:
        if scratch is not None:
            shutil.rmtree(scratch.root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
