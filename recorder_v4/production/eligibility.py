"""eligibility.py -- research labels (DESIGN_RESEARCH_READY.md C1-C5, E1-E3; QMS #139r2): part 1 `book_m` (QMS #142r2),
part 2 `trades_tape_main` (QMS #143r1), part 3 `binance_trades` (DESIGN_RESEARCH_READY.md H4; QMS #150r1/#150r2,
evidence by bin_windows.py, QMS #153r1/#154r1).

One label per UTC hour H (labels/eligibility_<H>_v<k>.json, stored gzip as <name>.gz since QMS #178; written once in
either form; a later version names the logical name and content sha256 of the one it supersedes).  It covers every
window starting in H, for every main (dev) session with chunks in H (found in the raw namespace directory and in the
day seals); a window no session captured is `not_captured`.  Publication is best effort
(E1): an hour is built only once its deadline (H end + DEADLINE_S) has passed, deadline-first and at most MAX_BUILDS per
run; missing inputs are recorded as `missing`.  A built hour is rebuilt as v(k+1) when an evidence file of its
generation changed (size or mtime) or a new relevant file appeared -- a best-effort trigger only: the reader
(rv4_research.py) checks freshness by sha256 itself (C5) and never depends on this producer for correctness.  A label
of an older format (its uses_supported differs from USES) is superseded the same way, whatever its evidence.  A label
of an older rule (rule_version differs from RULE) is superseded when its hour is RELABEL_FROM or later (#190: the hours
of the failed 2026-11-09 soak and after), or whenever it is rebuilt for another reason; older hours keep their rule.

Per (session S, window W), every input is recorded with its file, sha256 and state (C3: passed, failed, missing,
invalid).  `book_m` (the record's `inputs` and `legs`):
  segments_result  segments_<S>_<H>.json of the hourly validation: bound to S and H, the window present; passed only
                   if W is `validated` and `qualified` (G10 evidence bound to the view, floors met, no unresolved
                   provenance: segments.py B5); failed otherwise, with the reasons;
  segments_file    the result's segments file, sha256 equal to the result's record;
  coverage_dev     coverage_dev_<h>.json for every hour h touched by [W - 120 s, W + 900 s): S present with status ok;
  seal             the dev day seal of every touched day: S's session seal `complete`, and the seal on Drive with the
                   same md5 (one Drive listing per run; an unavailable listing is `missing`).
Per leg L (UP, DN; asset from the result), `admitted`: the segments of the segments file with feed PM:<slug>, the
leg's asset and an epoch not quarantined for L, intersecting W's mapped monotonic range [m0, m1).  A segment's end is
its loss-onset bound when it ended in a loss (segments.py: [onset bound, detection) is unknown, not admitted).  No
admitted segment fails the leg.  Positions are (o, i): the state after event i of envelope o (segments.py R2).
When the segments result or file did not pass, `admitted` is `not_evaluated` and the window is decided by that input
(QMS #143: it was `missing`, which made a failed window `unknown` instead of `not_eligible`).

`trades_tape_main` (part 2): the main stream's last_trade_price notifications of W's market received in [m0, m1) -- a
receive-time tape in D_m; venue timestamps are carried, never used.  Inputs:
  segments_gate    the segments result bound to S and H with W present, `validated`, mapped to [m0, m1), and no
                   unqualified reason outside the book-only ones (BOOK_ONLY: G10, the REST poll ledger, book-stream
                   attribution).  It gives the clock mapping and the bound chunk set; the book's qualification does not
                   matter here.  A clock step, an incomplete inventory, missing chunks, overlapping epochs or a failed
                   run fail it;
  coverage_dev     S status ok in H (the hour that holds W);
  seal             the day seal of H, as for book_m;
  chain_check_main pm_chain_<W>.json of the chain check: main outcome NO_CERTAIN_MISS passes with the statement
                   `checked_no_certain_misses_main`; MISSING (certain misses > 0) fails, except under rule r3 (#190,
                   operator 2026-11-15) when the certain misses are at most 1% of the window's core groups
                   (missing * 100 <= core): it passes with `checked_misses_within_1pct_main` and the counts and the
                   ratio in its detail; an INCONCLUSIVE check with certain misses still fails; any other
                   INCONCLUSIVE passes with `not_checked`.  Without a report: an unsampled window, or one the day's chain coverage label
                   (pm_chain_coverage_<D>_v2.json, else _<D>.json) calls unchecked, passes with `not_checked`; a sampled
                   window without a result before its day label exists is `missing`.  The report must name W and the
                   window's tokens; a day label that contradicts the report, or names a result that is absent, is
                   `invalid`.  Scope (QMS #143 Q3): the check covers the dev namespace (every session) and the sampled
                   core settlements of the window's tokens over its wider receive interval.  NO_CERTAIN_MISS is
                   neither a completeness certificate nor proof that S was notified of every trade within W;
  per leg, epochs  the leg's unknown_ns in the segments result is 0: an epoch of the market's feed was open over all
                   of [m0, m1) and no loss bracket lies in it (segments.py: unknown = no epoch open, or a loss onset
                   bracket).  This is recorded epoch coverage, not trade completeness.  Book validity (excluded,
                   quarantined) does not matter here.
`binance_trades` (part 3, H4): S's BTCUSDT trade events received in [m0, m1) -- a receive-time tape in D_m; trade time
T is carried, never used (this supersedes #143's trade-time containment for this receive-time use only).  Inputs:
  segments_gate    as for trades_tape_main (the validated clock mapping);
  coverage_dev     S status ok in H;
  seal             the day seal of H, as above;
  bin_windows      bin_windows_<S>_<H>.json of bin_windows.py, bound to S, H and the CURRENT segments result's sha256
                   (another sha256: stale evidence, `invalid`), every chunk of its binding verified, and its window
                   entry: `contiguous` passes (the ids received in [m0, m1) are contiguous, the predecessor first-1 was
                   received at m < m0 and the successor last+1 at m >= m1, no conflicting duplicate, at least one
                   trade); `not_eligible` fails with its reason; `unknown` is missing; `invalid` is invalid.  Without an
                   evidence file, a runner disposition (.absent.json / .failed.json) or nothing is `missing`; an evidence
                   file always takes precedence over a disposition.
No per-leg part: the tape is the symbol's, not a token's.  The record keeps the window's ids (first, last, count) for the
reader's own check.  Not built: trades_tape(backup) -- the union tape of H1 replaces it.
`trades_tape_union` (format 4; H1, #174 L1-L4 with R1-R3): the observed-notification multiset of the leg's asset that
S (PM:<slug>) and the backup sessions of S's boot (PMB:<slug>) received, under H1's canonical matching.  Inputs:
  segments_gate, coverage_dev (H), seal (H's day) as for trades_tape_main;
  union_record     the newest union/session_<S>/union_<S>_<H>_v<k>.json of union_windows.py: invalid when it does not
                   parse, is not that tool's, names another S or H, or binds another sha256 for this hour's segments
                   result than the one read here (stale evidence); missing when absent; per leg covered -> passed,
                   not_eligible -> failed, unknown -> missing, invalid -> invalid, with its reasons (the leg record is
                   copied for the reader, which recomputes and revalidates it: #174 R1-R2);
  seal_second      for each day W touches, the second-namespace day seal lists every backup session the union record
                   included for W as `complete`, and is on Drive with the same md5;
  chain_check_union  the chain report's outcome.union (dev and second namespaces), with trades_tape_main's validation:
                   checked_no_certain_misses_union, checked_certain_misses_union (failed) or not_checked.
boundary_clock (H2, descriptive, in no predicate; #174 R3): per boundary b in (W, W + 900) the chrony samples nearest
before and after b within 60 s (health/chrony_<D>.jsonl; each bound by file, byte offset and the sha256 of its line),
each figure |system time offset (field 5)| + root delay (11) / 2 + root dispersion (12) in seconds, the boundary's
the larger; `unknown` when a sample is missing or malformed (non-finite, a negative delay or dispersion), the leap
status (14) is not Normal, or |last offset (6) after - before| exceeds the figure; and the F2 run (ntp/ntp_<h>.json)
nearest b within 1 h with its status, bound and assumptions (a consistent run needs a finite non-negative bound).
Evidence generation G: every evidence path consulted, with sha256, size and mtime (None when absent), and the Drive
seal md5 values used.

Usage: eligibility.py LABEL_DIR --seg SEG_DIR --cov COV_DIR --raw RAW_DEV_DIR --seals SEAL_DEV_DIR --chain PM_CHAIN_DIR
                      [--drive-seals REMOTE]          Exit 0 = ok; 1 = error.
"""
from __future__ import annotations

import calendar
import gzip
import hashlib
import io
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional
import zlib

RULE = "r3"                               # r3 (#190, operator 2026-11-15): trades_tape_main tolerates <= 1% certain misses
LABEL_FORMAT = 4
USES = ["book_m", "trades_tape_main", "binance_trades", "trades_tape_union"]
SINCE = "2026101600"                      # the first labelled hour (hourly validation started 20261016)
RELABEL_FROM = "2026110900"               # #190: an older rule's label of this hour or later is rebuilt under RULE
MAIN_MISS_MAX_PCT = 1                     # #190: main certain misses <= 1% of the window's core groups still pass
WITHIN = "checked_misses_within_1pct_main"
DEADLINE_S = 22 * 3600                    # after the end of H (20 h validation window + sweep)
MAX_BUILDS = 12
WINDOW_S, PRE_S = 900, 120
FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")
LABEL_RE = re.compile(r"^eligibility_(?P<hour>\d{10})_v(?P<k>[1-9]\d*)\.json(?P<gz>\.gz)?$")   # #178: both forms
BOOK_ONLY = re.compile(r"^(no G10 evidence|G10 |ledger \.\.|\d+ book-stream records cannot be attributed to a window$)")
CHAIN = {"NO_CERTAIN_MISS": ("passed", "checked_no_certain_misses_main"),         # main outcome -> (state, statement)
         "MISSING": ("failed", "checked_certain_misses_main"), "INCONCLUSIVE": ("passed", "not_checked")}
CHAIN_SCOPE = ("dev namespace (every session), sampled core settlements of the window's tokens over the check's "
               "receive interval; not a completeness certificate, not proof that this session was notified of every "
               "trade in W")
DRIVE_SEALS = "drive:Recorder v4 raw/dev/seal"
DRIVE_SEALS_SECOND = "drive:Recorder v4 raw/second/seal"
CHAIN_UNION = {"NO_CERTAIN_MISS": ("passed", "checked_no_certain_misses_union"),
               "MISSING": ("failed", "checked_certain_misses_union"), "INCONCLUSIVE": ("passed", "not_checked")}
CHAIN_SCOPE_UNION = ("dev and second namespaces (every session), sampled core settlements of the window's tokens over the "
                     "check's receive interval; not a completeness certificate, not proof that S and the included "
                     "backup sessions were notified of every trade in W")
UNION_STATES = {"covered": "passed", "not_eligible": "failed", "unknown": "missing", "invalid": "invalid"}
H2_WORDING = ("conditional estimates of the wall-clock error near the boundary (chrony's own model; F2's conditional "
              "consistency).  Not a certified tolerance, and not a validation of the UTC-to-m mapping.")
H2_WINDOW_S, H2_F2_S = 60, 3600
UNION_RE = re.compile(r"^union_(?P<sid>\d+_[0-9a-f]+)_(?P<hour>\d{10})_v(?P<k>[1-9]\d*)\.json$")


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


class LabelError(Exception):
    """A label version whose stored form is unreadable or whose forms differ (QMS #178 R1): fail closed."""


class Label:
    """One logical label version (QMS #178 D1, R1): eligibility_<H>_v<k>.json, stored as that file, as <name>.gz (gzip),
    or in both forms while a conversion runs.  Its identity is the sha256 of its JSON content (the decompressed bytes);
    for a plain .json that is the file's own sha256, so pins and supersession chains made before compression keep
    matching.  Only labels are hashed decompressed: every other evidence keeps its byte hash."""

    def __init__(self, k: int, paths: list):
        self.k = k
        self.paths = sorted(paths, key=lambda p: p.name.endswith(".gz"))          # the plain form first
        first = self.paths[0].name
        self.name = first[:-3] if first.endswith(".gz") else first               # the logical name

    @staticmethod
    def _open(p: Path):
        return gzip.open(p, "rb") if p.name.endswith(".gz") else open(p, "rb")

    def digest(self) -> str:
        """The content sha256 of every stored form, streamed; LabelError when one is unreadable or they differ."""
        hs = set()
        for p in self.paths:
            h = hashlib.sha256()
            try:
                with self._open(p) as fh:
                    for b in iter(lambda: fh.read(1 << 20), b""):
                        h.update(b)
            except (OSError, EOFError, zlib.error) as e:
                raise LabelError(f"{p.name}: unreadable ({type(e).__name__})") from None
            hs.add(h.hexdigest())
        if len(hs) != 1:
            raise LabelError(f"{self.name}: its stored forms differ")
        return hs.pop()

    def read(self) -> tuple:
        """(content bytes, their sha256): the bytes that are parsed are the bytes that are hashed (R1); every other
        stored form must have the same digest.  LabelError otherwise."""
        try:
            with self._open(self.paths[0]) as fh:
                data = fh.read()
        except (OSError, EOFError, zlib.error) as e:
            raise LabelError(f"{self.paths[0].name}: unreadable ({type(e).__name__})") from None
        h = hashlib.sha256(data).hexdigest()
        if len(self.paths) > 1 and Label(self.k, self.paths[1:]).digest() != h:
            raise LabelError(f"{self.name}: its stored forms differ")
        return data, h


def label_versions(label_dir: Path, hour: str) -> list:
    """[(k, Label)] oldest first: ONE logical version per k, whatever its stored forms (#178 R1)."""
    found: dict = {}
    for p in Path(label_dir).glob(f"eligibility_{hour}_v*.json*"):
        m = LABEL_RE.match(p.name)
        if m:
            found.setdefault(int(m.group("k")), []).append(p)
    return [(k, Label(k, ps)) for k, ps in sorted(found.items())]


def hstart(hour: str) -> int:
    return calendar.timegm(time.strptime(hour, "%Y%m%d%H"))


def hname(ts: float) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(ts))


class Store:
    """The evidence directories, with a record of every file consulted (the evidence generation G).  Files are named
    by root and relative path ("seg:session_x/segments_x_H.json"), so a reader elsewhere maps the roots to its copies."""

    def __init__(self, seg: Path, cov: Path, raw: Path, seals: Path, drive_md5, chain: Path,
                 bw: Optional[Path] = None, union: Optional[Path] = None, health: Optional[Path] = None,
                 ntp: Optional[Path] = None, seals2: Optional[Path] = None, drive2_md5=None) -> None:
        """drive_md5 / drive2_md5: the Drive seal listings of dev / second {name: md5}, None (unavailable), or a
        callable that lists it on first use (one Drive call each per run, and only when a label is built).  bw, union,
        health, ntp: the evidence directories beside seg; seals2: the second-namespace seals beside seals."""
        self.seg, self.cov, self.raw, self.seals, self.chain = seg, cov, raw, seals, chain
        self.bw = bw if bw is not None else seg.parent / "bin_windows"
        self.union = union if union is not None else seg.parent / "union"
        self.health = health if health is not None else seg.parent / "health"
        self.ntp = ntp if ntp is not None else seg.parent / "ntp"
        self.seals2 = seals2 if seals2 is not None else seals.parent / "second"
        self._drive, self._drive_loaded = drive_md5, not callable(drive_md5)
        self._drive2, self._drive2_loaded = drive2_md5, not callable(drive2_md5)
        self.roots = {"seg": seg, "cov": cov, "raw": raw, "seals": seals, "chain": chain, "bw": self.bw,
                      "union": self.union, "health": self.health, "ntp": self.ntp, "seals2": self.seals2}
        self.g: dict = {}
        self.snaps: dict = {}
        self.sess: dict = {}

    def begin(self) -> None:
        """A new build: no snapshot, no session listing and no generation entry is carried over from another build."""
        self.g, self.snaps, self.sess = {}, {}, {}

    def snap(self, p: Path) -> Optional[bytes]:
        """The bytes of p, read ONCE per build (QMS #142 R3): its sha256 in G, every decision and every parse use these
        same bytes; a later read in the same build returns them again, so G is never overwritten by newer content."""
        key = self.rel(p)
        if key in self.snaps:
            return self.snaps[key]
        try:
            with open(p, "rb") as fh:
                data = fh.read()
                stt = os.fstat(fh.fileno())
        except OSError:
            self.snaps[key], self.g[key] = None, None
            return None
        self.snaps[key] = data
        self.g[key] = {"sha256": hashlib.sha256(data).hexdigest(), "size": stt.st_size, "mtime_ns": stt.st_mtime_ns}
        return data

    @property
    def drive_md5(self) -> Optional[dict]:
        if not self._drive_loaded:
            self._drive, self._drive_loaded = self._drive(), True
        return self._drive

    @property
    def drive2_md5(self) -> Optional[dict]:
        if not self._drive2_loaded:
            self._drive2, self._drive2_loaded = self._drive2(), True
        return self._drive2

    def rel(self, p: Path) -> str:
        for name, root in self.roots.items():
            try:
                return f"{name}:{Path(p).relative_to(root).as_posix()}"
            except ValueError:
                continue
        raise ValueError(f"{p} is under no evidence root")

    def path(self, key: str) -> Path:
        name, _, rel = key.partition(":")
        return self.roots[name] / rel

    def see(self, p: Path) -> Optional[str]:
        """sha256 of p's snapshot (None when absent)."""
        return None if self.snap(p) is None else self.g[self.rel(p)]["sha256"]

    def load(self, p: Path) -> tuple:
        """(state, doc or None, sha256 or None), parsed from the snapshot: missing, invalid or passed (JSON)."""
        data = self.snap(p)
        if data is None:
            return "missing", None, None
        h = self.g[self.rel(p)]["sha256"]
        try:
            return "passed", json.loads(data.decode("utf-8")), h
        except (ValueError, UnicodeDecodeError):
            return "invalid", None, h


def sessions_of_hour(st: Store, hour: str) -> list:
    """Every dev session with chunks in the hour: from the raw directory and from the day seal (listed once per
    build)."""
    if hour in st.sess:
        return st.sess[hour]
    found = set()
    for sd in st.raw.glob("session_*"):
        if sd.is_dir() and any((m := FILE_RE.match(n)) and m.group("hour") == hour for n in os.listdir(sd)):
            found.add(sd.name[len("session_"):])
    state, seal, _ = st.load(st.seals / f"{hour[:8]}.json")
    if state == "passed" and isinstance(seal, dict):
        for sid, x in (seal.get("sessions") or {}).items():
            if any(isinstance(c, dict) and c.get("hour") == hour for c in (x.get("chunks") or [])):
                found.add(sid)
    st.sess[hour] = sorted(found)
    return st.sess[hour]


def touched_hours(w: int) -> list:
    return sorted({hname(w - PRE_S), hname(w + WINDOW_S - 1)})


def sampled(w: int) -> bool:
    """The chain check's sample (pm_chain_check.py): the window of its hour with the smallest sha256(str(window_ts))."""
    h0 = w - w % 3600
    return w == min((h0 + k * WINDOW_S for k in range(4)), key=lambda x: hashlib.sha256(str(x).encode()).hexdigest())


def admitted_segments(data: bytes, slug: str, asset: str, quarantined: list, m0: int, m1: int) -> tuple:
    """(state, segments): the admitted segments of a leg inside W's mapped range, in position order, parsed from the
    segments file's snapshot (the bytes whose sha256 the label records)."""
    out = []
    try:
        with gzip.open(io.BytesIO(data), "rt", encoding="utf-8") as fh:
            for line in fh:
                s = json.loads(line)
                if s.get("feed") != f"PM:{slug}" or str(s.get("asset")) != asset or s.get("epoch") in quarantined:
                    continue
                onset = s.get("loss_onset_lower")
                end = {"o": onset["o"], "i": None, "m": onset["m"], "kind": "loss_onset"} if onset else \
                    {**{k: s["end"][k] for k in ("o", "i", "m")}, "kind": "segment_end"}
                if end["m"] <= m0 or s["start"]["m"] >= m1 or end["m"] <= s["start"]["m"]:
                    continue
                out.append({"feed": s["feed"], "epoch": s["epoch"], "asset": asset,
                            "start": {k: s["start"][k] for k in ("o", "i", "m")}, "start_reason": s.get("start_reason"),
                            "end": end, "end_reason": s.get("end_reason")})
    except (OSError, ValueError, KeyError, TypeError, EOFError):
        return "invalid", []
    out.sort(key=lambda x: (x["start"]["o"], x["start"]["i"]))
    return ("passed" if out else "failed"), out


def trade_gate(win: dict) -> Optional[dict]:
    """None when W's clock mapping and chunk set serve a trade tape; else why not."""
    if win.get("status") != "validated":
        return {"status": win.get("status"), "reason": win.get("reason")}
    mp = win.get("mapped")
    if not isinstance(mp, dict) or not all(isinstance(mp.get(k), int) and not isinstance(mp.get(k), bool)
                                           for k in ("m0", "m1")) or mp["m1"] <= mp["m0"]:
        return {"reason": "not mapped to the monotonic clock", "mapped": mp}
    rs = win.get("unqualified_reasons", [] if win.get("qualified") is True else None)
    if not isinstance(rs, list):
        return {"reason": "the unqualified reasons are not reported"}
    blocking = [r for r in rs if not (isinstance(r, str) and BOOK_ONLY.match(r))]
    return {"blocking_reasons": blocking} if blocking else None


def epochs_state(gate: str, lg: dict) -> dict:
    if gate != "passed":
        return {"state": "not_evaluated", "detail": f"segments_gate is {gate}"}
    u, el = lg.get("unknown_ns"), lg.get("mapped_elapsed_ns")
    if not isinstance(u, int) or isinstance(u, bool) or u < 0 or not isinstance(el, int) or isinstance(el, bool):
        return {"state": "invalid", "detail": "unknown_ns or mapped_elapsed_ns not reported"}
    if u:
        return {"state": "failed", "unknown_ns": u, "mapped_elapsed_ns": el, "detail": lg.get("unknown_s_by_reason")}
    return {"state": "passed", "unknown_ns": 0, "mapped_elapsed_ns": el, "detail": None}


def count(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool) and x >= 0


def chain_record(st: Store, w: int, assets: dict, source: str = "main") -> dict:
    """chain_check_main (or, source "union", chain_check_union) of W: the report when there is one, else the sampling
    rule and the day's chain coverage label."""
    table, scope = (CHAIN, CHAIN_SCOPE) if source == "main" else (CHAIN_UNION, CHAIN_SCOPE_UNION)
    p = st.chain / f"pm_chain_{w}.json"
    state, rep, h = st.load(p)
    day = hname(w)[:8]
    labs = [(q, *st.load(q)) for q in (st.chain / f"pm_chain_coverage_{day}_v2.json",
                                       st.chain / f"pm_chain_coverage_{day}.json")]
    lp, ls, ldoc, lh = next((x for x in labs if x[1] != "missing"), labs[-1])
    rec = {"kind": f"chain_check_{source}", "file": st.rel(p), "sha256": h, "day_label": st.rel(lp),
           "day_label_sha256": lh, "sampled": sampled(w), "state": state, "statement": None, "detail": None,
           "scope": scope}
    entry = None
    if ls == "invalid":
        rec.update(state="invalid", detail="the day's chain coverage label is unreadable")
        return rec
    if ls == "passed":
        entry = next((x for x in (ldoc or {}).get("windows") or [] if isinstance(x, dict) and x.get("window_ts") == w),
                     None) if isinstance(ldoc, dict) else None
        if entry is None:
            rec.update(state="invalid", detail="the day's chain coverage label does not list the window")
            return rec
    if state == "invalid":
        rec["detail"] = "the report is unreadable"
        return rec
    if state == "passed":
        main = ((rep or {}).get("outcome") or {}).get(source) if isinstance(rep, dict) else None
        toks = (rep or {}).get("tokens") if isinstance(rep, dict) else None
        if not isinstance(main, dict) or rep.get("tool") != "pm_chain_check.py" or rep.get("window_ts") != w:
            rec.update(state="invalid", detail="the report is not bound to this window")
        elif main.get("outcome") == "INCONCLUSIVE" and toks is None \
                and not any(k in main for k in ("core_groups", "missing_certain_groups")):
            # format 4: the check could not run (no tokens, no counts): not_checked (#175 R4); format 3 made it invalid
            if entry is not None and (entry.get("checked") is not True or ((entry.get("sources") or {}).get(source)
                                                                            or {}).get("outcome") != "INCONCLUSIVE"):
                rec.update(state="invalid", detail="the day's chain coverage label contradicts the report")
            else:
                rec.update(state="passed", statement="not_checked",
                           detail={"outcome": "INCONCLUSIVE", "reasons": main.get("reasons")})
        elif assets and (not isinstance(toks, dict)
                         or {str(toks.get(k)) for k in ("UP", "DN")} != set(assets.values())):
            rec.update(state="invalid", detail="the report's tokens are not the window's")
        elif main.get("outcome") not in table or not count(main.get("missing_certain_groups")) \
                or not count(main.get("core_groups")) \
                or (main["outcome"] != "INCONCLUSIVE"
                    and (main["outcome"] == "MISSING") != (main["missing_certain_groups"] > 0)):
            rec.update(state="invalid", detail={"outcome": main.get("outcome"),
                                                "missing_certain_groups": main.get("missing_certain_groups")})
        elif entry is not None and (entry.get("checked") is not True or
                                    ((entry.get("sources") or {}).get(source) or {}).get("outcome") != main["outcome"]):
            rec.update(state="invalid", detail="the day's chain coverage label contradicts the report")
        elif main["outcome"] == "INCONCLUSIVE" and main["missing_certain_groups"] > 0:
            # #175 R4: the check ran and verified certain misses, yet stays inconclusive on other buckets: never admitted
            # (also under r3: the undecided buckets could hide more than 1%)
            rec.update(state="failed", statement=f"checked_certain_misses_{source}",
                       detail={k: main.get(k) for k in ("outcome", "core_groups", "missing_certain_groups", "reasons")})
        elif source == "main" and main["outcome"] == "MISSING" and main["core_groups"] > 0 \
                and main["missing_certain_groups"] * 100 <= MAIN_MISS_MAX_PCT * main["core_groups"]:
            # r3 (#190): a conclusive check whose certain misses are at most 1% of the core groups passes, with the
            # counts and the ratio recorded so that a strict study can still exclude the window
            rec.update(state="passed", statement=WITHIN,
                       detail={**{k: main.get(k) for k in ("outcome", "core_groups", "missing_certain_groups",
                                                          "reasons")},
                               "miss_ratio": main["missing_certain_groups"] / main["core_groups"],
                               "max_pct": MAIN_MISS_MAX_PCT})
        else:
            s, statement = table[main["outcome"]]
            rec.update(state=s, statement=statement,
                       detail={k: main.get(k) for k in ("outcome", "core_groups", "missing_certain_groups", "reasons")})
        return rec
    if entry is not None:                                              # no report; the day label is final
        if entry.get("checked") is True:
            rec.update(state="invalid", detail="the day's chain coverage label names a result that is absent")
        else:
            rec.update(state="passed", statement="not_checked", detail=entry.get("reason"))
    elif not rec["sampled"]:
        rec.update(state="passed", statement="not_checked", detail="not sampled (one window per hour)")
    else:
        rec.update(state="missing", detail="sampled, no result yet and the day's chain coverage label is not final")
    return rec


BW_STATES = {"contiguous": "passed", "not_eligible": "failed", "unknown": "missing", "invalid": "invalid"}


def bin_record(st: Store, sid: str, hour: str, w: int, seg_sha: Optional[str]) -> tuple:
    """(bin_windows input record, the window's ids for the reader or None) -- part 3, H4."""
    p = st.bw / f"bin_windows_{sid}_{hour}.json"
    state, doc, h = st.load(p)
    rec = {"kind": "bin_windows", "file": st.rel(p), "sha256": h, "state": state, "detail": None}
    if state == "missing":
        disp = [d for d in ("absent", "failed") if st.see(st.bw / f"bin_windows_{sid}_{hour}.{d}.json") is not None]
        rec["detail"] = f"no evidence file; runner disposition: {disp[0]}" if disp else "no evidence file yet"
        return rec, None
    if state != "passed":
        rec["detail"] = "the evidence file is unreadable"
        return rec, None
    b = (doc or {}).get("binding") if isinstance(doc, dict) else None
    if not isinstance(b, dict) or doc.get("tool") != "bin_windows.py" or b.get("session") != sid or b.get("hour") != hour:
        rec.update(state="invalid", detail="not bound to this session and hour")
        return rec, None
    if seg_sha is None or (b.get("segments_result") or {}).get("sha256") != seg_sha:
        rec.update(state="invalid", detail="bound to another segments result (stale evidence)")
        return rec, None
    chunks = b.get("chunks")
    if not isinstance(chunks, list) or not chunks or not all(isinstance(c, dict) and c.get("verified") is True
                                                             for c in chunks):
        rec.update(state="invalid", detail="its binding lists a chunk that was not verified")
        return rec, None
    entry = next((x for x in doc.get("windows") or [] if isinstance(x, dict) and x.get("window_ts") == w), None)
    if entry is None or entry.get("status") not in BW_STATES:
        rec.update(state="invalid", detail="the window is not in the evidence file")
        return rec, None
    rec.update(state=BW_STATES[entry["status"]], detail=None if entry["status"] == "contiguous" else
               {"status": entry["status"], "reason": entry.get("reason")})
    ids = {k: entry.get(k) for k in ("m0", "m1", "first", "last", "count", "unique", "predecessor", "successor")}
    ids["chunks"] = [{"file": c.get("file"), "gz_sha256": c.get("gz_sha256")} for c in chunks]
    return rec, ids


def union_newest(st: Store, sid: str, hour: str) -> Optional[Path]:
    best = None
    for q in (st.union / f"session_{sid}").glob(f"union_{sid}_{hour}_v*.json"):
        m = UNION_RE.match(q.name)
        if m and m.group("sid") == sid and m.group("hour") == hour and (best is None or int(m.group("k")) > best[0]):
            best = (int(m.group("k")), q)
    return None if best is None else best[1]


def union_record(st: Store, sid: str, hour: str, w: int, rp: Path, res_sha: Optional[str]) -> tuple:
    """(the union_record input, {leg: the union leg record} or {}) of (S, W): #174 L1."""
    q = union_newest(st, sid, hour)
    if q is None:
        p0 = st.union / f"session_{sid}" / f"union_{sid}_{hour}_v1.json"
        st.see(p0)                                                     # its absence is in the generation
        return {"kind": "union_record", "file": st.rel(p0), "sha256": None, "state": "missing",
                "detail": "no union record yet"}, {}
    state, doc, h = st.load(q)
    rec = {"kind": "union_record", "file": st.rel(q), "sha256": h, "state": state, "detail": None}
    if state != "passed":
        rec["detail"] = "the union record is unreadable"
        return rec, {}
    if not isinstance(doc, dict) or doc.get("tool") != "union_windows.py" or doc.get("session") != sid \
            or doc.get("hour") != hour:
        rec.update(state="invalid", detail="not a union record of this session and hour")
        return rec, {}
    seg = [v for k, v in (doc.get("bound") or {}).items() if k.startswith("file:") and Path(k[5:]).name == rp.name]
    if res_sha is None or seg != [res_sha]:
        rec.update(state="invalid", detail="bound to another segments result (stale evidence)")
        return rec, {}
    win = next((x for x in doc.get("windows") or [] if isinstance(x, dict) and x.get("window_ts") == w), None)
    if win is None:
        rec.update(state="invalid", detail="the window is not in the union record")
        return rec, {}
    legs = {}
    for L in win.get("legs") or []:
        if isinstance(L, dict) and L.get("state") in UNION_STATES:
            legs[L.get("leg")] = {k: L.get(k) for k in ("state", "reasons", "asset", "counts", "outputs_sha256",
                                                        "backup_sessions", "context_ns", "x_ns", "segments")}
    if len(legs) != len(win.get("legs") or []):
        rec.update(state="invalid", detail="a leg of the union record has no known state")
        return rec, {}
    rec["tool_sha256"] = doc.get("tool_sha256")
    rec["dependency_digest"], rec["result_digest"] = doc.get("dependency_digest"), doc.get("result_digest")
    return rec, legs


def seal_second(st: Store, w: int, included: list) -> list:
    """seal_second inputs: for each day W touches, every included backup session `complete`, the seal on Drive."""
    out = []
    for day in sorted({hh[:8] for hh in touched_hours(w)}):
        p = st.seals2 / f"{day}.json"
        state, seal, h = st.load(p)
        rec = {"kind": "seal_second", "day": day, "file": st.rel(p), "sha256": h, "state": state, "detail": None,
               "sessions": sorted(included)}
        if state == "passed":
            ss = (seal or {}).get("sessions") if isinstance(seal, dict) else None
            md5 = hashlib.md5(st.snap(p)).hexdigest()
            bad = [x for x in included if not isinstance((ss or {}).get(x), dict)
                   or (ss or {}).get(x, {}).get("status") != "complete"]
            if not isinstance(ss, dict):
                rec.update(state="invalid", detail="the seal lists no sessions")
            elif bad:
                rec.update(state="failed", detail={"not complete in the seal": bad})
            elif st.drive2_md5 is None:
                rec.update(state="missing", detail="the Drive seal listing is unavailable")
            elif st.drive2_md5.get(f"{day}.json") is None:
                rec.update(state="missing", detail="the seal is not on Drive")
            elif st.drive2_md5[f"{day}.json"] != md5:
                rec.update(state="invalid", detail="the Drive seal's md5 differs")
            rec["md5"] = md5
            st.g[f"drive2:{day}.json"] = (st.drive2_md5 or {}).get(f"{day}.json")
        out.append(rec)
    return out


def finite(x, lo: Optional[float] = None) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and (lo is None or x >= lo)


def chrony_sample(line: bytes) -> tuple:
    """(sample, None) or (None, why): t, the figure and the fields used (#174 R3)."""
    try:
        d = json.loads(line)
        f = d["chrony_tracking_csv"].split(",")
        t, f5, f6, f11, f12, f14 = float(d["t"]), float(f[4]), float(f[5]), float(f[10]), float(f[11]), f[13].strip()
    except (ValueError, KeyError, TypeError, IndexError, AttributeError):
        return None, "malformed sample"
    if not all(finite(x) for x in (t, f5, f6)) or not finite(f11, 0.0) or not finite(f12, 0.0):
        return None, "non-finite value or a negative root delay or dispersion"
    fig = abs(f5) + f11 / 2 + f12
    if not finite(fig, 0.0):
        return None, "non-finite figure"
    return {"t": t, "system_time_offset_s": f5, "last_offset_s": f6, "root_delay_s": f11, "root_dispersion_s": f12,
            "leap_status": f14, "figure_s": fig}, None


def boundary(st: Store, b: int) -> dict:
    """H2 for one boundary b (UTC seconds): descriptive only.  The nearest line on each side within H2_WINDOW_S is
    chosen by its time first and only then validated, so a malformed nearest sample is `unknown`, never replaced by a
    farther one; a line whose time cannot be read makes the boundary `unknown` (it could be the nearest; #175 R3)."""
    days = {time.strftime("%Y%m%d", time.gmtime(x)) for x in (b - H2_WINDOW_S, b, b + H2_WINDOW_S)}
    before, after, unlocatable = None, None, []
    for day in sorted(days):
        p = st.health / f"chrony_{day}.jsonl"
        data = st.snap(p)
        if data is None:
            continue
        off = 0
        for line in data.splitlines(keepends=True):
            here, off = off, off + len(line)
            if not line.endswith(b"\n"):
                break                                                  # a last line still being written
            ref = {"file": st.rel(p), "offset": here, "sha256": hashlib.sha256(line).hexdigest()}
            try:
                t = float(json.loads(line)["t"])
            except (ValueError, KeyError, TypeError):
                t = None
            if t is None or not math.isfinite(t):
                unlocatable.append(ref)
                continue
            if abs(t - b) > H2_WINDOW_S:
                continue
            if t < b and (before is None or t > before[0]):
                before = (t, line, ref)
            elif t >= b and (after is None or t < after[0]):
                after = (t, line, ref)
    rec = {"boundary": b, "before": None, "after": None, "unlocatable": unlocatable, "figure_s": None,
           "fields": "chronyc -c tracking: 5 system time offset, 6 last offset, 11 root delay, 12 root dispersion, "
                     "14 leap status; seconds"}
    why = []
    for side, cand in (("before", before), ("after", after)):
        if cand is None:
            why.append(f"no chrony sample within {H2_WINDOW_S} s {side} the boundary")
            continue
        smp, bad = chrony_sample(cand[1])
        if smp is None:
            why.append(f"the nearest sample {side} the boundary is malformed: {bad}")
            rec[side] = {**cand[2], "malformed": bad}
        else:
            rec[side] = {**smp, **cand[2]}
    if unlocatable:
        why.append(f"{len(unlocatable)} line(s) near the boundary's days have no readable time")
    if not why:
        bs, af = rec["before"], rec["after"]
        fig = max(bs["figure_s"], af["figure_s"])
        if bs["leap_status"] != "Normal" or af["leap_status"] != "Normal":
            why.append("leap status not Normal")
        if abs(af["last_offset_s"] - bs["last_offset_s"]) > fig:
            why.append("the last offset changed by more than the figure between the samples")
        if not why:
            rec["figure_s"] = fig
    rec.update(state="unknown" if why else "estimated", reasons=why, f2=f2_near(st, b))
    return rec


def f2_near(st: Store, b: int) -> dict:
    """The F2 run (ntp/ntp_<h>.json) nearest b within H2_F2_S, by its run.t_start; status and bound checked."""
    best = None
    for k in (-1, 0, 1):
        p = st.ntp / f"ntp_{hname(b + 3600 * k)}.json"
        state, doc, h = st.load(p)
        if state != "passed" or not isinstance(doc, dict):
            continue
        t = (doc.get("run") or {}).get("t_start") if isinstance(doc.get("run"), dict) else None
        if not finite(t) or abs(t - b) > H2_F2_S:
            continue
        if best is None or abs(t - b) < abs(best[0] - b):
            best = (t, p, doc, h)
    if best is None:
        return {"state": "absent", "detail": f"no F2 run within {H2_F2_S} s"}
    t, p, doc, h = best
    res = doc.get("result") if isinstance(doc.get("result"), dict) else {}
    status, bound = res.get("status"), res.get("bound_s")
    out = {"file": st.rel(p), "sha256": h, "t_start": t, "status": status, "bound_s": bound,
           "assumptions": doc.get("assumptions"), "wording": doc.get("wording")}
    if status == "consistent" and not finite(bound, 0.0):
        out.update(state="malformed", detail="consistent without a finite non-negative bound")
    elif status not in ("consistent", "inconsistent", "inconclusive", "failed"):
        out.update(state="malformed", detail="unknown status")
    else:
        out["state"] = status
    return out


def boundary_clock(st: Store, w: int) -> dict:
    return {"wording": H2_WORDING, "boundaries": [boundary(st, w), boundary(st, w + WINDOW_S)]}


def window_record(st: Store, sid: str, hour: str, w: int) -> dict:
    inputs, legs = [], {}
    rp = st.seg / f"session_{sid}" / f"segments_{sid}_{hour}.json"
    state, res, h = st.load(rp)
    res_sha = h if state == "passed" else None                         # the result's own sha256 (h is reused below)
    rec = {"kind": "segments_result", "file": st.rel(rp), "sha256": h, "state": state, "detail": None}
    gate = {"kind": "segments_gate", "file": st.rel(rp), "sha256": h, "state": state, "detail": None}
    win = None
    if state == "passed":
        if not isinstance(res, dict) or res.get("session") != sid or res.get("hour") != hour:
            rec.update(state="invalid", detail="not bound to this session and hour")
            gate.update(state="invalid", detail=rec["detail"])
        else:
            win = next((x for x in res.get("windows") or [] if x.get("window_ts") == w), None)
            if win is None:
                rec.update(state="invalid", detail="the window is not in the result")
                gate.update(state="invalid", detail=rec["detail"])
            else:
                if win.get("status") != "validated" or win.get("qualified") is not True:
                    rec.update(state="failed", detail={"status": win.get("status"), "reason": win.get("reason"),
                                                       "unqualified_reasons": win.get("unqualified_reasons")})
                why = trade_gate(win)
                if why:
                    gate.update(state="failed", detail=why)
    inputs.append(rec)
    seg_path = None
    if rec["state"] == "passed":
        sf = res.get("segments_file") or {}
        seg_path = st.seg / f"session_{sid}" / str(sf.get("file"))
        hs = st.see(seg_path) if sf.get("file") else None
        srec = {"kind": "segments_file", "file": st.rel(seg_path), "sha256": hs,
                "state": "missing" if hs is None else "passed" if hs == sf.get("sha256") else "invalid",
                "detail": None if hs is None or hs == sf.get("sha256") else "sha256 differs from the result's record"}
        inputs.append(srec)
        if srec["state"] != "passed":
            seg_path = None
    cov = {}
    for hh in touched_hours(w):
        cp = st.cov / f"coverage_dev_{hh}.json"
        state, doc, h = st.load(cp)
        crec = {"kind": "coverage_dev", "hour": hh, "file": st.rel(cp), "sha256": h, "state": state, "detail": None}
        if state == "passed":
            ses = ((doc or {}).get("sessions") or {}).get(f"session_{sid}")
            if not isinstance(ses, dict) and sid not in sessions_of_hour(st, hh):
                crec.update(state="failed", detail="the session has no capture in that hour (the window's span is "
                                                   "not covered by it)")
            elif not isinstance(ses, dict):
                crec.update(state="invalid", detail="the session has chunks in that hour but is not in the coverage "
                                                    "file")
            elif ses.get("status") != "ok":
                crec.update(state="failed", detail={"status": ses.get("status"), "problems": ses.get("problems")})
        inputs.append(crec)
        cov[hh] = crec
    seals = {}
    for day in sorted({hh[:8] for hh in touched_hours(w)}):
        p = st.seals / f"{day}.json"
        state, seal, h = st.load(p)
        srec = {"kind": "seal", "day": day, "file": st.rel(p), "sha256": h, "state": state, "detail": None}
        if state == "passed":
            ses = ((seal or {}).get("sessions") or {}).get(sid)
            md5 = hashlib.md5(st.snap(p)).hexdigest()                    # the same bytes as the recorded sha256
            if not isinstance(ses, dict):
                srec.update(state="invalid", detail="the session is not in the seal")
            elif ses.get("status") != "complete":
                srec.update(state="failed", detail={"session_seal": ses.get("status"), "reasons": ses.get("reasons")})
            elif st.drive_md5 is None:
                srec.update(state="missing", detail="the Drive seal listing is unavailable")
            elif st.drive_md5.get(f"{day}.json") is None:
                srec.update(state="missing", detail="the seal is not on Drive")
            elif st.drive_md5[f"{day}.json"] != md5:
                srec.update(state="invalid", detail="the Drive seal's md5 differs")
            srec["md5"] = md5
            st.g[f"drive:{day}.json"] = (st.drive_md5 or {}).get(f"{day}.json")
        inputs.append(srec)
        seals[day] = srec
    tlegs, assets = {}, {}
    for lg in (win or {}).get("legs") or []:
        name, asset = lg.get("leg"), str(lg.get("asset"))
        assets[name] = asset
        tlegs[name] = {"asset": asset, "epochs": epochs_state(gate["state"], lg)}
        if seg_path is None:
            blocker = next(x for x in reversed(inputs) if x["kind"] in ("segments_result", "segments_file"))
            legs[name] = {"asset": asset, "admitted": {"state": "not_evaluated", "segments": [],
                                                       "detail": f"{blocker['kind']} is {blocker['state']}"}}
            continue
        mp = win.get("mapped") or {}
        a_state, segs = admitted_segments(st.snap(seg_path), win.get("slug"), asset, lg.get("quarantined_epochs") or [],
                                          int(mp.get("m0", 0)), int(mp.get("m1", 0)))
        legs[name] = {"asset": asset, "admitted_ns_by_segments_py": lg.get("admitted_ns"),
                      "admitted": {"state": a_state, "segments": segs}}
    chain = chain_record(st, w, assets)
    brec, bids = bin_record(st, sid, hour, w, res_sha)
    urec, ulegs = union_record(st, sid, hour, w, rp, res_sha)
    included = sorted({x for L in ulegs.values() for x in (L.get("backup_sessions") or [])})
    chain_u = chain_record(st, w, assets, source="union")
    return {"window_ts": w, "session": sid, "slug": (win or {}).get("slug"), "cid": (win or {}).get("cid"),
            "mapped": (win or {}).get("mapped"), "view_chunks": (res or {}).get("inputs") if win is not None else None,
            "inputs": inputs, "legs": legs,
            "trades_tape_main": {"inputs": [dict(gate), dict(cov[hour]), dict(seals[hour[:8]]), chain],
                                 "statement": chain["statement"], "legs": tlegs},
            "binance_trades": {"inputs": [dict(gate), dict(cov[hour]), dict(seals[hour[:8]]), brec], "ids": bids},
            "trades_tape_union": {"inputs": [dict(gate), dict(cov[hour]), dict(seals[hour[:8]]), urec,
                                             *seal_second(st, w, included), chain_u],
                                  "statement": chain_u["statement"], "legs": ulegs,
                                  "boundary_clock": boundary_clock(st, w)}}


def build(st: Store, hour: str, prev: Optional[tuple], now: float) -> dict:
    st.begin()
    sids = sessions_of_hour(st, hour)
    h0 = hstart(hour)
    wins, nc = [], []
    for k in range(4):
        w = h0 + k * WINDOW_S
        recs = [window_record(st, sid, hour, w) for sid in sids]
        wins += recs
        if not recs:
            nc.append(w)
    return {"tool": "eligibility.py", "tool_sha256": sha256(Path(__file__)), "rule_version": RULE,
            "label_format": LABEL_FORMAT, "design": "DESIGN_RESEARCH_READY.md C1-C5, E1-E3 (QMS #139r2); H1-H3, #174",
            "uses_supported": USES, "hour": hour, "version": (prev[0] + 1) if prev else 1,
            "supersedes": {"file": prev[1], "sha256": prev[2]} if prev else None,     # (k, logical name, content sha)
            "made_at": now, "deadline": h0 + 3600 + DEADLINE_S, "sessions": sids,
            "roots": {k: str(v) for k, v in st.roots.items()},
            "windows": wins, "not_captured_windows": nc, "evidence_generation": st.g}


def versions(label_dir: Path, hour: str) -> list:
    return label_versions(label_dir, hour)


def digest(gen: dict) -> dict:
    """The content identity of a generation: path -> sha256 (or None), Drive md5 values as recorded."""
    return {k: (v.get("sha256") if isinstance(v, dict) else v) for k, v in gen.items()}


def changed(st: "Store", stats: dict) -> bool:
    """Best-effort trigger: a recorded file changed size or mtime, appeared or vanished."""
    for key, rec in stats.items():
        if key.startswith(("drive:", "drive2:")):                    # Drive listings: no root (#175 R2)
            continue
        try:
            stt = os.stat(st.path(key))
        except (OSError, KeyError):
            if rec is not None:
                return True
            continue
        if rec is None or stt.st_size != rec.get("size") or stt.st_mtime_ns != rec.get("mtime_ns"):
            return True
    return False


def write_once(p: Path, doc: dict) -> None:
    """The label's text is streamed (json.dump: the same encoder, arguments and bytes as json.dumps) -- with indent,
    json.dumps joins a list of every small chunk, several times the label's size in memory (QMS #161)."""
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    with open(tmp, "w") as fh:
        json.dump(doc, fh, indent=1, default=str)
        fh.flush()
        os.fsync(fh.fileno())
    os.link(tmp, p)
    tmp.unlink()


def write_label(label_dir: Path, hour: str, k: int, doc: dict) -> Path:
    """Publish version k of H once as eligibility_<H>_v<k>.json.gz (gzip, mtime 0, no name in the header; QMS #178 D1).
    Refused when that version exists in EITHER form (write-once across both names, R1).  The JSON text is streamed as
    write_once streams it (the same encoder and arguments, newline \\n): its content is the bytes write_once wrote."""
    name = f"eligibility_{hour}_v{k}.json"
    label_dir.mkdir(parents=True, exist_ok=True)
    p = label_dir / f"{name}.gz"
    if (label_dir / name).exists() or p.exists():
        raise FileExistsError(f"{name} exists (either form)")
    tmp = label_dir / f".{p.name}.tmp{os.getpid()}"
    with open(tmp, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=6) as gz:
            with io.TextIOWrapper(gz, encoding="utf-8", newline="\n") as fh:
                json.dump(doc, fh, indent=1, default=str)
        raw.flush()
        os.fsync(raw.fileno())
    os.link(tmp, p)
    tmp.unlink()
    return p


def drive_listing(remote: str, run=subprocess.run) -> Optional[dict]:
    try:
        out = run(["rclone", "md5sum", remote], capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    md5 = {}
    for ln in out.stdout.splitlines():
        parts = ln.split(None, 1)
        if len(parts) == 2:
            md5[parts[1].strip()] = parts[0]
    return md5


def run(label_dir: Path, st: Store, now: Optional[float] = None, max_builds: int = MAX_BUILDS) -> list:
    """(hour, what) for every hour acted on, oldest (most overdue) first.  A built hour is rebuilt when the stats of
    its generation moved, a new relevant file appeared, or its newest version is of an older format (uses_supported);
    a new version is written only when the content identity (digest) or the format differs.  The stat cache
    (labels/.stats/<H>.json, not a label) avoids re-hashing unchanged evidence."""
    now = time.time() if now is None else now
    out, n = [], 0
    h, last = hstart(SINCE), int((now - DEADLINE_S) // 3600) * 3600 - 3600   # the newest hour past its deadline
    cache = label_dir / ".stats"
    index: dict = {}                                                  # hour -> segments result paths (one listing)
    for sd in st.seg.glob("session_*"):
        for p in sd.glob("segments_*.json"):
            m = re.search(r"_(\d{10})(?:_v\d+)?\.json$", p.name)
            if m and not p.name.endswith(".g10.json"):
                index.setdefault(m.group(1), set()).add(st.rel(p))
    newest: dict = {}                       # the authoritative (newest) union version per session and hour only: a
    for p in st.union.glob("session_*/union_*.json"):              # retained older one is no new evidence (#175r1)
        m = UNION_RE.match(p.name)
        if m and p.parent.name == f"session_{m.group('sid')}":
            key, k = (m.group("sid"), m.group("hour")), int(m.group("k"))
            if key not in newest or k > newest[key][0]:
                newest[key] = (k, p)
    for (_, hour_), (_, p) in newest.items():
        index.setdefault(hour_, set()).add(st.rel(p))
    while h <= last:
        hour = hname(h)
        h += 3600
        vs = versions(label_dir, hour)
        prev, prev_digest, prev_uses, prev_rule = None, None, None, None
        if vs:
            k_prev, lab = vs[-1]
            try:
                data, prev_sha = lab.read()           # #178 R1: the parsed bytes are the hashed bytes
            except LabelError as e:                   # unreadable or conflicting forms: never superseded blindly
                out.append((hour, f"refused: {e}"))
                continue
            prev = (k_prev, lab.name, prev_sha)
            try:
                text = data.decode("utf-8")
                data = None
                pdoc = json.loads(text)
                text = None
                prev_digest, prev_uses = digest(pdoc["evidence_generation"]), pdoc.get("uses_supported")
                prev_rule = pdoc.get("rule_version")
            except (ValueError, KeyError, TypeError, AttributeError):
                prev_digest = None                                    # an invalid newest version: supersede it
            pdoc = data = text = None      # only its digest, uses and rule are kept: never alive during the build (#161)
            try:
                stats = json.loads((cache / f"{hour}.json").read_text())
            except (OSError, ValueError):
                stats = None
            relabel = prev_rule != RULE and hour >= RELABEL_FROM          # #190: the soak hours under the r3 rule
            if prev_digest is not None and prev_uses == USES and stats is not None and not changed(st, stats) \
                    and not (index.get(hour, set()) - set(stats)) and not relabel:
                continue
        if n >= max_builds:
            out.append((hour, "deferred to the next run"))
            continue
        doc = build(st, hour, prev, now)
        n += 1
        if prev_digest is not None and prev_uses == USES and prev_rule == RULE \
                and digest(doc["evidence_generation"]) == prev_digest:
            out.append((hour, "unchanged"))
        else:
            write_label(label_dir, hour, doc["version"], doc)
            out.append((hour, f"v{doc['version']}"))
        cache.mkdir(parents=True, exist_ok=True)
        tmp = cache / f".{hour}.json.tmp{os.getpid()}"
        tmp.write_text(json.dumps(doc["evidence_generation"]))
        os.replace(tmp, cache / f"{hour}.json")
        doc = None                         # the next hour's build never holds this one (#161)
    return out


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("label_dir")
    ap.add_argument("--seg", required=True)
    ap.add_argument("--cov", required=True)
    ap.add_argument("--raw", required=True)
    ap.add_argument("--seals", required=True)
    ap.add_argument("--chain", required=True)
    ap.add_argument("--drive-seals", default=DRIVE_SEALS)
    ap.add_argument("--drive-seals-second", default=DRIVE_SEALS_SECOND)
    a = ap.parse_args()
    try:
        store = Store(Path(a.seg), Path(a.cov), Path(a.raw), Path(a.seals), lambda: drive_listing(a.drive_seals),
                      Path(a.chain), drive2_md5=lambda: drive_listing(a.drive_seals_second))
        for hour, what in run(Path(a.label_dir), store):
            print(f"eligibility {hour}: {what}", flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"eligibility: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    sys.exit(0)
