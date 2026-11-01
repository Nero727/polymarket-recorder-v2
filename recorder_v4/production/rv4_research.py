"""rv4_research.py -- the enforced research reader (DESIGN_RESEARCH_READY.md C1-C5, E3-E4; QMS #139r2): part 1 `book_m`
(QMS #142r2), part 2 `trades_tape_main` (QMS #143r1), part 3 `binance_trades` (H4; QMS #150r2).  The only supported read path for research datasets built from
recorder v4.

Roots: the label's evidence keys are "<root>:<relative path>"; the caller maps the roots seg, cov, raw and seals (and
chain for trades_tape_main) to its copies (on the box: the producer's own directories).

select(label_dir, roots, start_ts, end_ts, use="book_m", as_of=None) -> list of items, one per expected
(window, session, leg), plus one per window with no item (not_captured, unknown or invalid):
  - uses: book_m, trades_tape_main, binance_trades (one item per window and session, leg None).  Refused:
    trades_tape_backup (the union tape of H1 replaces it) and every other use;
  - every 15-minute window starting in [start_ts, end_ts) is enumerated from the calendar, independently of the
    producer (E4).  A window whose hour has no label is `unknown`; a window no session captured is `not_captured`;
  - the newest label version of the hour is authoritative.  If it is unreadable or fails validation (tool, rule,
    hour, version, the supersession chain), the hour's windows are `invalid` -- never a fallback to an older version
    (E3).  A label without a record for the use (an older format) gives `unknown` items;
  - the C4 predicate is recomputed from the label's recorded input states, never from a stored boolean.  Precedence
    (C3): invalid > missing (`unknown`) > stale > failed (`not_eligible`) > passed (`eligible`).  The reader derives
    the inputs each use needs for W (kinds, hours and days) itself; one the label lacks is `invalid`.  A leg's
    derived part (admitted segments; epochs) counts only when the inputs it is derived from passed; otherwise those
    inputs decide (QMS #143: a failed result no longer makes the leg `unknown`);
  - trades_tape_main items carry the chain-check statement: `checked_no_certain_misses_main` or `not_checked` (an
    unchecked window gets no individual completeness statement; only F1's descriptive figures apply).  The statement
    covers the dev namespace and the sampled core settlements over the check's receive interval: it is neither a
    completeness certificate nor proof that the session was notified of every trade within W (QMS #143 Q3);
  - freshness (C5), current mode: every evidence key of the label's generation that is relevant to the use (book_m:
    seg, cov, seals; trades_tape_main: also chain) is re-hashed.  A changed, vanished or
    newly present file, or a segments result of the hour that the generation lacks, makes the hour's items `stale`.
    The Drive seal md5 is not re-checked (seals on Drive are uploaded with --immutable);
  - historical mode (as_of is a dict {hour: label sha256}, possibly empty): every requested hour must be pinned; an
    unpinned hour -- or a pin that is not a 64-hex sha256 string (None, empty, malformed) -- gives `unknown` items
    (never the newest label); a pinned label is read without the freshness check;
    every item is marked mode `historical`, never `current` (QMS #142 R1).  as_of=None is current mode;
  - freshness applies to every item of an hour, including `not_captured` windows: a changed seal or a new result can
    reveal capture, so a stale hour never asserts `not_captured` (R2).
events(item, roots, override=None), book_m: C2 blocks:
  - for every admitted segment of the leg intersecting W, in position order:
    {"kind": "reset"};
    the anchoring snapshot (the event at the segment's start position) as `init`;
    the events from it up to W's start (`init`);
    the events inside W (`data`), up to the segment's end or W's end;
  - every event is yielded once, and book state never carries across a block;
  - positions: an event (o, i) belongs to [start, end) by (o, i) order, with i = -1 before an envelope's first event
    and i = None after its last; a loss-ended segment ends after the envelope of its loss-onset bound;
  - W membership is by the envelope's monotonic m in [m0, m1).  Only events touching the leg's asset are yielded (a
    book for it, or a price_change with a change for it).
events(), trades_tape_main: every last_trade_price event of the leg's asset in an envelope of the market's feed with
  m in [m0, m1), as `data`, in envelope order.
events(), binance_trades: every BTCUSDT trade event of S's spot chunks bound in the label (each verified against its
  gz_sha256 before it is read; every line parsed) with m in [m0, m1), as `data`, in m order.  While reading, the reader
  checks the label's ids itself: the ids are first..last without a gap, their count is the label's, the predecessor
  first-1 was received at m < m0 and the successor last+1 at m >= m1, and no trade id of any bound chunk (the
  witnesses included) was received with differing content (the raw payload, bin_windows.py's rule; identical
  duplicates stay and count, #158 R1); any mismatch raises IntegrityError before any record is yielded.  Claim:
  no trade id between the received predecessor and successor is missing from S's capture, and the tape is exactly the
  ids S received in [m0, m1).  Not claimed: trade-time completeness or a delay bound.
For every use: every pm chunk read is a chunk of the view, verified against the label's bound gz_sha256 before it is
read; a mismatch, a missing chunk, a view without pm chunks, or (book_m) an anchoring snapshot that is not a book of the
asset raises IntegrityError.  A non-eligible item raises NotEligible unless override=Override(reason) is given.
export(dest_dir, items, roots, override=None) writes events.jsonl.gz and manifest.json (E4).  An export with an
override is `status: nonconforming`, and its file names end in .nonconforming.
trades_tape_union (label format 4; H1, #174 L5 with R1-R2): roots also union (the producer's output), health, ntp,
seals2, and for the recomputation union_raw (the raw base: dev and second), union_mindex and union_seals (the seal
base).  select(): the inputs segments_gate, coverage_dev, seal, union_record, seal_second (every day W touches) and
chain_check_union, and per leg the union record's state (covered -> eligible); freshness also re-hashes the union,
health, ntp and seals2 keys, refuses a newer union version of the hour, and revalidates each union record's whole
dependency generation through union_windows.revalidate (coverage, seals, m-index states, boot evidence, added
sessions).  events(): IntegrityError unless the union record is the label's (sha256), the newest of its hour, made
by the union_windows.py the reader imports (tool_sha256), and its dependencies revalidate; then the leg is recomputed
through union_windows.leg_tape (every producer gate, the verified reads, the canonical matching) and its binding (S,
H, W, m0, m1, slug, asset, the segments result's sha256, matching, DELTA, the context steps, the coordinate order) and
its leg (state, reasons, counts, outputs_sha256, backup_sessions) must equal the pinned record and the label; the
dependencies are revalidated once more before the first output.  Each output: m (its first receipt), provenance
(pair, main_only, backup_only), m_main, m_backup, identity_sha256 and the event.  The recomputation reads the chunks
on the box only (an older hour needs its chunks restored).  A historical read is held to the same checks: it
reproduces the pinned evidence or refuses.
"""
from __future__ import annotations

import base64
import calendar
import gzip
import hashlib
import io
import json
import math
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional
import zlib

RULE = "r2"
USES = ("book_m", "trades_tape_main", "binance_trades", "trades_tape_union")
REFUSED = {"trades_tape_backup": "not supported: the union tape of H1 (trades_tape_union) replaces it"}
LEGLESS = ("binance_trades",)
WINDOW_S, PRE_S = 900, 120
LABEL_RE = re.compile(r"^eligibility_(?P<hour>\d{10})_v(?P<k>[1-9]\d*)\.json(?P<gz>\.gz)?$")   # #178: both forms
SHA_RE = re.compile(r"[0-9a-f]{64}")
STATE_OF_INPUT = {"invalid": "invalid", "missing": "unknown", "failed": "not_eligible", "passed": "eligible"}
PRECEDENCE = ("invalid", "unknown", "stale", "not_eligible", "eligible")
STATEMENTS = {"passed": ("checked_no_certain_misses_main", "not_checked"), "failed": ("checked_certain_misses_main",)}
STATEMENTS_UNION = {"passed": ("checked_no_certain_misses_union", "not_checked"),
                    "failed": ("checked_certain_misses_union",)}
UNION_ROOTS = ("union", "health", "ntp", "seals2")
IRRELEVANT_ROOTS = {"book_m": ("chain", "bw") + UNION_ROOTS, "trades_tape_main": ("bw",) + UNION_ROOTS,
                    "binance_trades": ("chain",) + UNION_ROOTS, "trades_tape_union": ("bw",)}
UNION_LEG = {"covered": "eligible", "not_eligible": "not_eligible", "unknown": "unknown", "invalid": "invalid"}
COORDINATES = "(m, source 0 main / 1 backup, session, hour, part, line, event index)"
CLAIM_SCOPE = ("only messages Polymarket sent and our connections received can be recorded; venue-side "
               "non-publication is outside every claim (H3)")
CLAIMS = {                                                            # H3, per use
    "book_m": "every book and price_change message of L's asset that the main connection received inside each "
              "admitted segment, once, in received order, each block from an anchoring snapshot; book state never "
              "crosses a gap; the hour was cross-checked against REST snapshots (G10 floors met); detected losses end "
              "segments.  Not claimed: losses undetected between G10 samples; the book outside admitted segments",
    "trades_tape_main": "the multiset of last_trade_price notifications of L's asset that the main connection "
                        "received in [m0, m1), with an epoch open throughout and no detected loss; notifications, "
                        "not uniquely identified trades",
    "trades_tape_union": "H1's observed-notification multiset under the canonical matching: the main connection and "
                         "the backup sessions of S's boot, covered where the main and the backup gaps never meet; an "
                         "open backup epoch is availability, not proof of loss-free delivery; notifications, not "
                         "uniquely identified trades",
    "binance_trades": "no trade id between the received predecessor and successor is missing from S's capture; the "
                      "tape is exactly the ids S received in [m0, m1); not trade-time completeness, no delay bound"}
CHAIN_SEMANTICS = ("checked_no_certain_misses_main / _union mean only that the chain check of the window found no "
                   "certain miss among the sampled core settlements of the window's tokens over its receive interval "
                   "[W - 120 s, W + 2700 s], for the namespace(s) named; never proof that the sessions received every "
                   "notification within W.  not_checked: no window-level statement")
DENOMINATORS = ("the E1 daily summary (labels/summary_<D>.json), a one-time current-mode observation; eligibility is "
                "never complete-window coverage across sessions and legs")


class NotEligible(Exception):
    pass


class IntegrityError(Exception):
    pass


@dataclass(frozen=True)
class Override:
    reason: str


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def resolve(roots: dict, key: str) -> Path:
    name, _, rel = key.partition(":")
    if name not in roots or not rel:
        raise IntegrityError(f"evidence key {key!r} names no known root")
    return Path(roots[name]) / rel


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


def windows_between(start_ts: float, end_ts: float) -> list:
    w = int(math.ceil(start_ts / WINDOW_S)) * WINDOW_S
    out = []
    while w < end_ts:
        out.append(w)
        w += WINDOW_S
    return out


def hour_of(w: int) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(w))


def versions(label_dir: Path, hour: str) -> list:
    return label_versions(label_dir, hour)


def valid_label(doc, hour: str, k: int, prev: Optional["Label"]) -> Optional[str]:
    """None, or why the label is invalid."""
    if not isinstance(doc, dict):
        return "not an object"
    if doc.get("tool") != "eligibility.py" or doc.get("rule_version") != RULE:
        return "tool or rule version"
    if doc.get("hour") != hour or doc.get("version") != k:
        return "hour or version does not match the file name"
    if not isinstance(doc.get("windows"), list) or not isinstance(doc.get("evidence_generation"), dict):
        return "windows or evidence generation missing"
    sup = doc.get("supersedes")
    if k == 1:
        if sup is not None:
            return "v1 supersedes something"
    elif prev is None or not isinstance(sup, dict) or sup.get("file") != prev.name:     # #178 R1: the logical name
        return "the supersession chain does not match the previous version"
    else:
        h = sup.get("sha256")
        if not (isinstance(h, str) and SHA_RE.fullmatch(h)):          # #178r1-1: a real sha256, never a stand-in
            return "the supersession chain has no valid sha256"
        try:
            d = prev.digest()                                          # the content identity
        except LabelError as e:                                        # an unreadable predecessor: always invalid
            return f"the previous version is unreadable or its forms differ ({e})"
        if d != h:
            return "the supersession chain does not match the previous version"
    return None


def label_for(label_dir: Path, hour: str, as_of: Optional[str] = None) -> tuple:
    """(state, doc, label, sha256): state ok, absent or invalid (with the reason in doc).  `label` is a Label: its
    .name is the logical eligibility_<H>_v<k>.json whatever the stored form, its sha256 the content identity (#178).
    An unreadable or conflicting stored form of a version this lookup needs is `invalid`, never an older one (R1)."""
    vs = versions(label_dir, hour)
    try:
        if as_of is not None:
            for i, (k, lab) in enumerate(vs):
                if lab.digest() == as_of:
                    vs = vs[:i + 1]
                    break
            else:
                return "absent", {"reason": "no label with that sha256"}, None, None
        if not vs:
            return "absent", None, None, None
        k, lab = vs[-1]
        data, h = lab.read()
    except LabelError as e:
        return "invalid", {"reason": str(e)}, None, None
    try:
        text = data.decode("utf-8")
        data = None
        doc = json.loads(text)
        text = None
    except ValueError as e:
        return "invalid", {"reason": f"unreadable ({type(e).__name__})"}, lab, None
    why = valid_label(doc, hour, k, vs[-2][1] if len(vs) > 1 else None)
    if why:
        return "invalid", {"reason": why}, lab, h
    return "ok", doc, lab, h


def stale_keys(doc: dict, roots: dict, hour: str, use: str = "book_m") -> list:
    """C5 current mode: evidence keys relevant to the use that changed, vanished or appeared, and segments results
    the generation lacks."""
    out = []
    gen = doc["evidence_generation"]
    for key, rec in gen.items():
        if key.startswith(("drive:", "drive2:")) or key.partition(":")[0] in IRRELEVANT_ROOTS[use]:
            continue
        p = resolve(roots, key)
        cur = sha256(p) if p.exists() else None
        if (rec.get("sha256") if isinstance(rec, dict) else None) != cur:
            out.append(key)
    seg = Path(roots["seg"])
    for p in seg.glob(f"session_*/segments_*_{hour}*.json"):
        if p.name.endswith(".g10.json"):
            continue
        key = f"seg:{p.relative_to(seg).as_posix()}"
        if key not in gen:
            out.append(key)
    if use == "trades_tape_union":
        out += union_stale(doc, roots, hour)
    return out


def union_roots(roots: dict) -> dict:
    """The union use's roots; one not given is taken from the producer's layout (eligibility.py's defaults): union,
    health, ntp and mindex beside seg, seals2 and the seal base beside seals, the raw base above raw."""
    r = dict(roots)
    seg, seals, raw = Path(r["seg"]), Path(r["seals"]), Path(r["raw"])
    for k, v in (("union", seg.parent / "union"), ("health", seg.parent / "health"), ("ntp", seg.parent / "ntp"),
                 ("seals2", seals.parent / "second"), ("union_raw", raw.parent),
                 ("union_mindex", seg.parent / "mindex"), ("union_seals", seals.parent)):
        r.setdefault(k, str(v))
    return r


def uw():
    """The union producer module beside this reader (the reviewed union_windows.py)."""
    import sys as _sys
    here = str(Path(__file__).resolve().parent)
    if here not in _sys.path:
        _sys.path.insert(0, here)
    import union_windows
    return union_windows


def union_inputs(roots: dict):
    U = uw()
    return U.Inputs(Path(roots["union_raw"]), Path(roots["union_mindex"]), Path(roots["cov"]), Path(roots["health"]),
                    Path(roots["union_seals"]))


def union_stale(doc: dict, roots: dict, hour: str) -> list:
    """#174 R1, #175 R1: per session of the hour, the newest union version must be the one the label pinned (older,
    superseded versions do not matter; a newer one, readable or not, makes the hour stale), and the pinned record's
    dependency generation must revalidate."""
    out, pinned = [], {}
    for w in doc["windows"]:
        sec = w.get("trades_tape_union")
        if isinstance(sec, dict):
            x = next((i for i in sec.get("inputs") or [] if i.get("kind") == "union_record"), None)
            if x is not None:
                pinned[w.get("session")] = x
    for sess, x in sorted(pinned.items(), key=lambda kv: str(kv[0])):
        newest = uw().newest(Path(roots["union"]), sess, hour)
        if not x.get("sha256"):                                       # the label saw no union record
            if newest is not None:
                out.append(f"union:{newest.relative_to(Path(roots['union'])).as_posix()}")
            continue
        p = resolve(roots, x["file"])
        if newest is None or newest.name != p.name:
            out.append(f"{x['file']}#newest version {newest.name if newest else 'none'}")
            continue
        why = union_dependency_problem(p, roots)
        if why:
            out.append(f"{x['file']}#{why}")
    return out


def union_dependency_problem(p: Path, roots: dict) -> Optional[str]:
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "unreadable"
    why = uw().revalidate(d.get("bound") or {}, union_inputs(roots), d)
    return None if why is None else f"dependency {why}"


def worst(states: list) -> str:
    return min(states, key=PRECEDENCE.index) if states else "eligible"


def required(use: str, w: int) -> set:
    """The (kind, hour or day) inputs the use needs for window W, derived by the reader, not taken from the label."""
    hour = hour_of(w)
    if use == "book_m":
        hs = {hour_of(w - PRE_S), hour_of(w + WINDOW_S - 1)}
        return {("segments_result", None)} | {("coverage_dev", h) for h in hs} | {("seal", h[:8]) for h in hs}
    if use == "binance_trades":
        return {("segments_gate", None), ("coverage_dev", hour), ("seal", hour[:8]), ("bin_windows", None)}
    if use == "trades_tape_union":
        days = {hour_of(w - PRE_S)[:8], hour_of(w + WINDOW_S - 1)[:8]}
        return {("segments_gate", None), ("coverage_dev", hour), ("seal", hour[:8]), ("union_record", None),
                ("chain_check_union", None)} | {("seal_second", d) for d in days}
    return {("segments_gate", None), ("coverage_dev", hour), ("seal", hour[:8]), ("chain_check_main", None)}


def key_of(x: dict) -> tuple:
    k = x.get("kind")
    return k, (x.get("hour") if k == "coverage_dev" else x.get("day") if k in ("seal", "seal_second") else None)


def evaluate(win: dict, leg: Optional[str], use: str = "book_m") -> tuple:
    """(state, reasons) of the use for (W, L), recomputed from the recorded input states (C3, C4)."""
    if use == "book_m":
        sec = win
    else:
        sec = win.get(use)
        if not isinstance(sec, dict):
            return "unknown", [{"input": use, "state": "absent from the label (an older label format; a newer "
                                                        "version follows)"}]
    inputs = [x for x in sec.get("inputs") or [] if isinstance(x, dict)]
    states, reasons = [], []
    for x in inputs:
        s = STATE_OF_INPUT.get(x.get("state"), "invalid")
        states.append(s)
        if s != "eligible":
            reasons.append({"input": x.get("kind"), "file": x.get("file"), "state": x.get("state"),
                            "detail": x.get("detail")})
    for kind, at in sorted(required(use, win.get("window_ts")) - {key_of(x) for x in inputs}, key=str):
        states.append("invalid")
        reasons.append({"input": kind, "at": at, "state": "absent from the label"})
    up = {x.get("kind"): x.get("state") for x in inputs}
    if use == "book_m":
        if up.get("segments_result") == "passed" and "segments_file" not in up:
            states.append("invalid")
            reasons.append({"input": "segments_file", "state": "absent from the label"})
        derived_from_passed = up.get("segments_result") == "passed" and up.get("segments_file") == "passed"
        part = "admitted"
    elif use in LEGLESS:                                              # no derived per-leg part: the inputs decide
        return worst(states), reasons
    elif use == "trades_tape_union":
        chain = next((x for x in inputs if x.get("kind") == "chain_check_union"), None)
        if chain is not None and chain.get("state") in STATEMENTS_UNION \
                and (chain.get("statement") not in STATEMENTS_UNION[chain["state"]]
                     or chain["statement"] != sec.get("statement")):
            states.append("invalid")
            reasons.append({"input": "chain_check_union", "state": "its statement does not match its state"})
        if up.get("segments_gate") == "passed" and up.get("union_record") == "passed":
            lg = (sec.get("legs") or {}).get(leg)
            s = "invalid" if lg is None else UNION_LEG.get(lg.get("state"), "invalid")
            states.append(s)
            if s != "eligible":
                reasons.append({"input": "union", "state": (lg or {}).get("state", f"leg {leg} absent"),
                                "detail": (lg or {}).get("reasons")})
        return worst(states), reasons
    else:
        chain = next((x for x in inputs if x.get("kind") == "chain_check_main"), None)
        if chain is not None and chain.get("state") in STATEMENTS \
                and (chain.get("statement") not in STATEMENTS[chain["state"]]
                     or chain["statement"] != sec.get("statement")):
            states.append("invalid")
            reasons.append({"input": "chain_check_main", "state": "its statement does not match its state"})
        derived_from_passed = up.get("segments_gate") == "passed"
        part = "epochs"
    if derived_from_passed:                                           # otherwise the inputs above decide (QMS #143)
        lg = (sec.get("legs") or {}).get(leg)
        a = ((lg or {}).get(part) or {}).get("state")
        s = "invalid" if lg is None or a == "not_evaluated" else STATE_OF_INPUT.get(a, "invalid")
        states.append(s)
        if s != "eligible":
            reasons.append({"input": part, "state": a if lg is not None else f"leg {leg} absent from a passed result"})
    return worst(states), reasons


def select(label_dir, roots: dict, start_ts: float, end_ts: float, use: str = "book_m",
           as_of: Optional[dict] = None) -> list:
    if use in REFUSED:
        raise ValueError(f"use {use!r} is {REFUSED[use]}")
    if use not in USES:
        raise ValueError(f"use {use!r} is not supported in rule {RULE} (supported: {', '.join(USES)})")
    if use == "trades_tape_union":
        roots = union_roots(roots)
    historical = as_of is not None                                    # one mode decision (R1)
    if historical and not isinstance(as_of, dict):
        raise ValueError("as_of must be a dict {hour: label sha256}")
    items, cache = [], {}
    for w in windows_between(start_ts, end_ts):
        hour = hour_of(w)
        if hour not in cache:
            pin = as_of.get(hour) if historical else None
            if historical and not (isinstance(pin, str) and SHA_RE.fullmatch(pin)):   # #142r1: a valid pin, or nothing
                cache[hour] = ("unpinned", {"reason": "historical read without a valid sha256 pin for this hour",
                                            "pin": repr(pin)[:80]}, None, None, [])
            else:
                st, doc, p, h = label_for(Path(label_dir), hour, pin)
                stale = stale_keys(doc, roots, hour, use) if st == "ok" and not historical else []
                cache[hour] = (st, doc, p, h, stale)
        st, doc, p, h, stale = cache[hour]
        base = {"window_ts": w, "hour": hour, "use": use, "label_file": p.name if p else None, "label_sha256": h,
                "label_version": (doc or {}).get("version") if st == "ok" else None,
                "mode": "historical" if historical else "current"}
        if st != "ok":
            items.append({**base, "session": None, "leg": None,
                          "state": "invalid" if st == "invalid" else "unknown", "reasons": [{"label": st, "detail": doc}]})
            continue
        fresh_reason = [{"freshness": "evidence changed since the label", "keys": stale[:20]}] if stale else []
        wins = [x for x in doc["windows"] if x.get("window_ts") == w]
        if w in (doc.get("not_captured_windows") or []) and not wins:
            items.append({**base, "session": None, "leg": None, "state": "stale" if stale else "not_captured",
                          "reasons": fresh_reason})                    # R2: freshness before "no capture"
            continue
        if not wins:
            items.append({**base, "session": None, "leg": None, "state": "invalid",
                          "reasons": [{"label": "the window is neither covered nor not_captured"}]})
            continue
        for win in wins:
            for leg in ((None,) if use in LEGLESS else ("UP", "DN")):
                state, reasons = evaluate(win, leg, use)
                if stale and PRECEDENCE.index("stale") < PRECEDENCE.index(state):
                    state = "stale"
                    reasons = reasons + fresh_reason
                it = {**base, "session": win.get("session"), "leg": leg, "state": state, "reasons": reasons,
                      "_win": win, "_doc": doc}
                if use in ("trades_tape_main", "trades_tape_union"):
                    it["statement"] = win[use].get("statement") if isinstance(win.get(use), dict) else None
                items.append(it)
    return items


def touches(ev: dict, asset: str) -> bool:
    if str(ev.get("event_type") or ev.get("type")) == "book":
        return str(ev.get("asset_id")) == asset
    if str(ev.get("event_type") or ev.get("type")) == "price_change":
        return any(str(c.get("asset_id")) == asset for c in ev.get("price_changes") or [] if isinstance(c, dict)) \
            or str(ev.get("asset_id")) == asset
    return False


def pos(o: int, i) -> tuple:
    return (o, math.inf if i is None else i)


def feed_events(chunks: list, raw_session: Path, feed: str, prefix: str = "pm_") -> Iterator[tuple]:
    """(envelope, index, event) of the feed's msg envelopes in ordinal order, from the verified chunks of the stream."""
    mine = sorted((c for c in chunks if str(c.get("file", "")).startswith(prefix)), key=lambda c: c["file"])
    if not mine:
        raise IntegrityError(f"the view has no {prefix}* chunk")
    needle = f'"f":"{feed}"'
    for c in mine:
        p = raw_session / c["file"]
        try:
            data = p.read_bytes()                                     # read once: verified and parsed bytes agree
        except OSError:
            raise IntegrityError(f"chunk {c['file']} is missing")
        if hashlib.sha256(data).hexdigest() != c.get("gz_sha256"):
            raise IntegrityError(f"chunk {c['file']} does not match the label's bound gz_sha256")
        with gzip.open(io.BytesIO(data), "rt", encoding="utf-8") as fh:
            for line in fh:
                if needle not in line:
                    continue
                env = json.loads(line)
                if env.get("f") != feed or env.get("k") != "msg":
                    continue
                payload = base64.b64decode(env["p"]).decode("utf-8") if env.get("pt") == "b64" else env["p"]
                try:
                    doc = json.loads(payload)
                except (ValueError, TypeError):
                    continue
                for idx, ev in enumerate(doc if isinstance(doc, list) else [doc]):
                    if isinstance(ev, dict):
                        yield env, idx, ev


def mapped(win: dict) -> tuple:
    try:
        m0, m1 = int(win["mapped"]["m0"]), int(win["mapped"]["m1"])
    except (KeyError, TypeError, ValueError):
        raise IntegrityError("the window has no clock mapping")
    return m0, m1


def events(item: dict, roots: dict, override: Optional[Override] = None) -> Iterator[dict]:
    if item.get("state") != "eligible" and override is None:
        raise NotEligible(f"{item.get('window_ts')} {item.get('session')} {item.get('leg')}: {item.get('state')}")
    win = item.get("_win")
    if not win:
        raise NotEligible("the item has no window record")
    use = item.get("use", "book_m")
    raw_session = Path(roots["raw"]) / f"session_{win['session']}"
    if use == "book_m":
        yield from book_events(item, win, raw_session)
        return
    m0, m1 = mapped(win)
    if use == "binance_trades":
        yield from binance_events(win, raw_session, m0, m1)
        return
    if use == "trades_tape_union":
        yield from union_events(item, win, union_roots(roots), m0, m1)
        return
    asset = win[use]["legs"][item["leg"]]["asset"]
    for env, idx, ev in feed_events(win.get("view_chunks") or [], raw_session, f"PM:{win['slug']}", "pm_"):
        if m0 <= env["m"] < m1 and str(ev.get("event_type")) == "last_trade_price" and str(ev.get("asset_id")) == asset:
            yield {"kind": "data", "o": env["o"], "i": idx, "t": env["t"], "m": env["m"], "event": ev}


def union_record_of(win: dict, roots: dict) -> tuple:
    """(path, doc) of the label's union record, checked: the label's sha256, the newest version of its hour."""
    sec = win["trades_tape_union"]
    urec = next((x for x in sec.get("inputs") or [] if x.get("kind") == "union_record"), None)
    if not urec or not urec.get("sha256"):
        raise IntegrityError("the label has no union record")
    p = resolve(roots, urec["file"])
    if not p.is_file() or sha256(p) != urec["sha256"]:
        raise IntegrityError("the union record is not the label's")
    newest = uw().newest(Path(roots["union"]), win["session"], p.name.split("_")[-2])   # union_<S>_<H>_v<k>
    if newest is None or newest.name != p.name:
        raise IntegrityError("a newer union version of the hour exists (the label is stale)")
    return p, json.loads(p.read_text(encoding="utf-8"))


def union_events(item: dict, win: dict, roots: dict, m0: int, m1: int) -> Iterator[dict]:
    """trades_tape_union: recomputed and compared before anything is yielded (#174 R1-R2)."""
    U = uw()
    sec, leg = win["trades_tape_union"], item["leg"]
    p, doc = union_record_of(win, roots)
    if doc.get("tool_sha256") != sha256(Path(U.__file__)):
        raise IntegrityError("the union record was made by another union_windows.py than the one this reader imports")
    why = union_dependency_problem(p, roots)
    if why:
        raise IntegrityError(f"the union record's evidence changed: {why}")
    gate = next((x for x in sec.get("inputs") or [] if x.get("kind") == "segments_gate"), {})
    rp = resolve(roots, gate.get("file") or "seg:")
    t = U.leg_tape(rp, union_inputs(roots), U.Reader(Path(roots["union_raw"])), item["window_ts"], leg)
    rec_win = next((x for x in doc.get("windows") or [] if x.get("window_ts") == item["window_ts"]), {})
    rec_leg = next((x for x in rec_win.get("legs") or [] if x.get("leg") == leg), {})
    lab_leg = (sec.get("legs") or {}).get(leg) or {}
    b = t["binding"]
    want = {"session": item["session"], "hour": item["hour"], "window_ts": item["window_ts"], "m0": m0, "m1": m1,
            "slug": win.get("slug"), "leg": leg, "asset": lab_leg.get("asset"),
            "segments_result_sha256": gate.get("sha256")}
    bad = [k for k, v in want.items() if b.get(k) != v]
    bad += [k for k in ("matching", "delta_ns", "x_steps_ns", "segment_max_ns") if t[k] != doc.get(k)]
    if t["coordinates"] != COORDINATES:
        bad.append("coordinates")
    for k in ("state", "reasons", "counts", "outputs_sha256", "backup_sessions"):
        if not (t["leg"].get(k) == rec_leg.get(k) == lab_leg.get(k)):
            bad.append(f"leg.{k}")
    if bad:
        raise IntegrityError(f"the recomputed union leg differs from the pinned record: {', '.join(bad)}")
    if t["leg"].get("state") != "covered" or t["outputs"] is None:
        raise IntegrityError("the recomputed union leg is not covered")
    why = union_dependency_problem(p, roots)                          # rechecked before the first output
    newest = U.newest(Path(roots["union"]), win["session"], item["hour"])
    if why or sha256(p) != (next(x for x in sec["inputs"] if x.get("kind") == "union_record"))["sha256"] \
            or newest is None or newest.name != p.name:
        raise IntegrityError(f"the union record, its authority or its evidence changed during the read: {why}")
    for o in t["outputs"]:
        yield {"kind": "data", "m": o["m"], "provenance": o["kind"], "m_main": o["m_main"], "m_backup": o["m_backup"],
               "identity_sha256": o["identity_sha256"], "event": o["event"]}


def binance_events(win: dict, raw_session: Path, m0: int, m1: int) -> Iterator[dict]:
    """The BTCUSDT trades S received in [m0, m1), from the label's bound spot chunks, checked against the label's ids."""
    ids = (win.get("binance_trades") or {}).get("ids")
    if not isinstance(ids, dict) or not ids.get("chunks") or (ids.get("m0"), ids.get("m1")) != (m0, m1):
        raise IntegrityError("the label has no binance_trades ids for this window's mapping")
    out, span, content = [], {}, {}
    for c in sorted(ids["chunks"], key=lambda c: str(c.get("file"))):
        p = raw_session / str(c.get("file"))
        try:
            data = p.read_bytes()
        except OSError:
            raise IntegrityError(f"chunk {c.get('file')} is missing")
        if hashlib.sha256(data).hexdigest() != c.get("gz_sha256"):
            raise IntegrityError(f"chunk {c.get('file')} does not match the label's bound gz_sha256")
        with gzip.open(io.BytesIO(data), "rt", encoding="utf-8") as fh:
            for line in fh:
                try:
                    env = json.loads(line)
                except ValueError:
                    raise IntegrityError(f"an unparseable line in {c.get('file')}")
                if not isinstance(env, dict) or env.get("f") != "BIN_TRADE" or env.get("k") != "msg":
                    continue
                if type(env.get("m")) is not int:
                    raise IntegrityError(f"a BIN_TRADE envelope without an exact m in {c.get('file')}")
                ev = json.loads(env["p"])
                if not (isinstance(ev, dict) and ev.get("e") == "trade" and ev.get("s") == "BTCUSDT"
                        and type(ev.get("t")) is int and type(ev.get("T")) is int):
                    if m0 <= env["m"] < m1:
                        raise IntegrityError(f"a malformed BIN_TRADE message in W at m {env['m']}")
                    continue
                if content.setdefault(ev["t"], env["p"]) != env["p"]:     # #158 R1: the producer's rule, the raw
                    raise IntegrityError(f"trade id {ev['t']} was received with conflicting content")  # payload
                lo, hi = span.get(ev["t"], (env["m"], env["m"]))
                span[ev["t"]] = (min(lo, env["m"]), max(hi, env["m"]))
                if m0 <= env["m"] < m1:
                    out.append((env["m"], env["o"], env["t"], ev))
    got = sorted({x[3]["t"] for x in out})                           # (m, o, wall t, event): the event's trade id
    pred, succ = span.get((ids.get("first") or 0) - 1), span.get((ids.get("last") or 0) + 1)
    if not got or (got[0], got[-1], len(out)) != (ids.get("first"), ids.get("last"), ids.get("count")) \
            or len(got) != got[-1] - got[0] + 1 or pred is None or pred[0] >= m0 or succ is None or succ[1] < m1:
        raise IntegrityError("the chunks do not reproduce the label's contiguous ids and edge witnesses")
    for m, o, t, ev in sorted(out, key=lambda x: (x[0], x[1])):
        yield {"kind": "data", "o": o, "t": t, "m": m, "event": ev}


def book_events(item: dict, win: dict, raw_session: Path) -> Iterator[dict]:
    """One pass over the verified pm chunks of the view, walking the admitted segments in position order."""
    leg = win["legs"][item["leg"]]
    asset = leg["asset"]
    segs = sorted((leg.get("admitted") or {}).get("segments") or [],
                  key=lambda x: pos(x["start"]["o"], x["start"]["i"]))
    if not segs:
        return
    m0, m1 = mapped(win)
    j, started = 0, False
    start, end = pos(segs[0]["start"]["o"], segs[0]["start"]["i"]), pos(segs[0]["end"]["o"], segs[0]["end"]["i"])
    for env, idx, ev in feed_events(win.get("view_chunks") or [], raw_session, segs[0]["feed"]):
        p = (env["o"], idx)
        while j < len(segs) and p >= end:                             # the current segment is over
            if not started:
                raise IntegrityError(f"no anchoring snapshot at {start}")
            j, started = j + 1, False
            if j < len(segs):
                start, end = pos(segs[j]["start"]["o"], segs[j]["start"]["i"]), pos(segs[j]["end"]["o"],
                                                                                    segs[j]["end"]["i"])
        if j >= len(segs) or env["m"] >= m1:
            break
        if p < start or env.get("e") != segs[j]["epoch"]:
            continue
        if not started:
            if p != start or str(ev.get("event_type") or ev.get("type")) != "book" \
                    or str(ev.get("asset_id")) != asset:
                raise IntegrityError(f"the event at {p} is not the anchoring book snapshot at {start}")
            started = True
            yield {"kind": "reset", "segment": segs[j]}
            yield {"kind": "init", "o": env["o"], "i": idx, "t": env["t"], "m": env["m"], "event": ev, "anchor": True}
            continue
        if touches(ev, asset):
            yield {"kind": "init" if env["m"] < m0 else "data", "o": env["o"], "i": idx, "t": env["t"],
                   "m": env["m"], "event": ev}
    if j < len(segs) and not started or j + 1 < len(segs):
        raise IntegrityError(f"{len(segs) - j - (1 if started else 0)} admitted segment(s) not found in the chunks")


def details(it: dict) -> dict:
    win, use = it["_win"], it["use"]
    if use == "book_m":
        return {"admitted_segments": (win["legs"][it["leg"]].get("admitted") or {}).get("segments")}
    if use == "binance_trades":
        return {"ids": {k: v for k, v in (win[use].get("ids") or {}).items() if k != "chunks"},
                "claim": "no trade id between the received predecessor and successor is missing from S's capture; "
                         "the tape is exactly the ids S received in [m0, m1); not trade-time completeness, no delay "
                         "bound", "mapped": win.get("mapped")}
    if use == "trades_tape_union":
        sec = win[use]
        chain = next((x for x in sec["inputs"] if x.get("kind") == "chain_check_union"), {})
        urec = next((x for x in sec["inputs"] if x.get("kind") == "union_record"), {})
        return {"statement": it.get("statement"), "statement_scope": chain.get("scope"),
                "union_leg": (sec.get("legs") or {}).get(it["leg"]), "boundary_clock": sec.get("boundary_clock"),
                "union_record": {k: urec.get(k) for k in ("file", "sha256", "tool_sha256", "dependency_digest",
                                                          "result_digest")},
                "claim": "the observed-notification multiset under H1's canonical matching (main + the backup "
                         "sessions of S's boot); not uniquely identified trades", "mapped": win.get("mapped")}
    chain = next((x for x in win[use]["inputs"] if x.get("kind") == "chain_check_main"), {})
    return {"statement": it.get("statement"), "statement_scope": chain.get("scope"),
            "epochs": win[use]["legs"][it["leg"]].get("epochs"), "mapped": win.get("mapped")}


def export(dest_dir, items: list, roots: dict, override: Optional[Override] = None) -> dict:
    dest = Path(dest_dir)
    dest.mkdir(parents=True, exist_ok=True)
    suffix = ".nonconforming" if override else ""
    ev_path, man_path = dest / f"events.jsonl.gz{suffix}", dest / f"manifest.json{suffix}"
    read, excluded = [], []
    with gzip.open(ev_path, "wt", encoding="utf-8") as out:
        for it in items:
            if not it.get("_win") or (it["state"] != "eligible" and override is None):
                excluded.append({k: it.get(k) for k in ("window_ts", "session", "leg", "state", "reasons")})
                continue
            n = 0
            for rec in events(it, roots, override):
                out.write(json.dumps({"window_ts": it["window_ts"], "session": it["session"], "leg": it["leg"],
                                      **rec}, default=str) + "\n")
                n += 1
            read.append({k: it.get(k) for k in ("window_ts", "session", "leg", "state", "label_file", "label_sha256",
                                                "label_version", "mode")}
                        | {"records": n, **details(it), "view_chunks": it["_win"].get("view_chunks")
                           if it["use"] not in LEGLESS else (it["_win"][it["use"]].get("ids") or {}).get("chunks")})
    manifest = {"tool": "rv4_research.py", "tool_sha256": sha256(Path(__file__)), "rule_version": RULE,
                "use": items[0]["use"] if items else None, "time_domain": "D_m (session CLOCK_MONOTONIC ns)",
                "status": "nonconforming" if override else "conforming",
                "claim_scope": CLAIM_SCOPE, "claim": CLAIMS.get(items[0]["use"]) if items else None,
                "chain_statement_semantics": CHAIN_SEMANTICS if items and items[0]["use"] in (
                    "trades_tape_main", "trades_tape_union") else None,
                "denominators": DENOMINATORS,
                "override": override.reason if override else None,
                "read_mode": sorted({it.get("mode") for it in items}),
                "pinned_generations": {it["hour"]: it["label_sha256"] for it in items if it.get("label_sha256")},
                "windows": [{k: it.get(k) for k in ("window_ts", "session", "leg", "state", "statement", "label_file",
                                                    "label_version")} for it in items],
                "read": read, "excluded": excluded, "events_file": ev_path.name, "made_at": time.time()}
    man_path.write_text(json.dumps(manifest, indent=1, default=str))
    return manifest
