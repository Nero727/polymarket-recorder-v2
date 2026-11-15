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
  - trades_tape_main items carry the chain-check statement: `checked_no_certain_misses_main`,
    `checked_misses_within_1pct_main` (label rule r3, #190: certain misses > 0 and <= 1% of the window's core groups,
    the counts in the label's chain input and in the export's disclosure; checked by within_ok) or `not_checked` (an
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
export(dest_dir, items, roots, override=None, universe=None, use=None) writes events.jsonl.gz and manifest.json
(E4); its use is `use` or that of every item, and a trade-tape export needs its universe (#179r1 F4, #179r2 R3).  An
export with an override is `status: nonconforming`, and its file names end in .nonconforming.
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

RULE = "r3"                    # #190: the label rule this reader is written for
RULES_READ = ("r2", "r3")      # r2 differs only in chain_check_main: any certain miss fails (stricter)
USES = ("book_m", "trades_tape_main", "binance_trades", "trades_tape_union")
CERTIFIED_USES = ("book_m", "trades_tape_main", "binance_trades")   # #190 (QMS #189 Q2): not union
REFUSED = {"trades_tape_backup": "not supported: the union tape of H1 (trades_tape_union) replaces it"}
LEGLESS = ("binance_trades",)
WINDOW_S, PRE_S = 900, 120
LABEL_RE = re.compile(r"^eligibility_(?P<hour>\d{10})_v(?P<k>[1-9]\d*)\.json(?P<gz>\.gz)?$")   # #178: both forms
SHA_RE = re.compile(r"[0-9a-f]{64}")
STATE_OF_INPUT = {"invalid": "invalid", "missing": "unknown", "failed": "not_eligible", "passed": "eligible"}
PRECEDENCE = ("invalid", "unknown", "stale", "not_eligible", "eligible")
WITHIN = "checked_misses_within_1pct_main"          # #190 (label rule r3): certain misses <= 1% of the core groups
WITHIN_MAX_PCT = 1
STATEMENTS = {"passed": ("checked_no_certain_misses_main", WITHIN, "not_checked"),
              "failed": ("checked_certain_misses_main",)}


def within_ok(chain: dict) -> bool:
    """A WITHIN statement is consistent only with a MISSING outcome whose recorded certain misses are > 0 and at most
    WITHIN_MAX_PCT % of the core groups (integers); any other statement is not concerned."""
    if chain.get("statement") != WITHIN:
        return True
    d = chain.get("detail") if isinstance(chain.get("detail"), dict) else {}
    m, c = d.get("missing_certain_groups"), d.get("core_groups")
    ints = all(isinstance(x, int) and not isinstance(x, bool) for x in (m, c))
    return d.get("outcome") == "MISSING" and ints and 0 < m and m * 100 <= WITHIN_MAX_PCT * c
STATEMENTS_UNION = {"passed": ("checked_no_certain_misses_union", "not_checked"),
                    "failed": ("checked_certain_misses_union",)}
UNION_ROOTS = ("union", "health", "ntp", "seals2")
IRRELEVANT_ROOTS = {"book_m": ("chain", "bw") + UNION_ROOTS, "trades_tape_main": ("bw",) + UNION_ROOTS,
                    "binance_trades": ("chain",) + UNION_ROOTS, "trades_tape_union": ("bw",)}
UNION_LEG = {"covered": "eligible", "not_eligible": "not_eligible", "unknown": "unknown", "invalid": "invalid"}
COORDINATES = "(m, source 0 main / 1 backup, session, hour, part, line, event index)"
CLAIM_SCOPE = ("only messages Polymarket sent and our connections received can be recorded; venue-side "
               "non-publication is outside every claim (H3)")
CLAIM_SCOPES = {"book_m": CLAIM_SCOPE, "trades_tape_main": CLAIM_SCOPE, "trades_tape_union": CLAIM_SCOPE,   # B3 (#179)
                "binance_trades": "only messages Binance sent and our connection received can be recorded; "
                                  "venue-side non-publication is outside every claim (H3)"}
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
                   "notification within W.  checked_misses_within_1pct_main (label rule r3): the check found certain "
                   "misses, at most 1% of the window's core groups (the counts are disclosed per item); the window "
                   "stays eligible and its tape is known to be incomplete.  not_checked: no window-level statement")
DENOMINATORS = ("the E1 daily summary (labels/summary_<D>.json), a one-time current-mode observation; eligibility is "
                "never complete-window coverage across sessions and legs")


# F3b (DESIGN_READINESS.md, #179r1): every non-eligible item gets a category, the highest class of its reasons.
CLASS_ORDER = ("integrity", "freshness", "request", "label_absent", "predicate_failed", "unclassified",
               "evidence_incomplete", "not_assessed")
CLASSIFICATION_VERSION = 1
UNVALIDATED_NOT_ASSESSED = ("not validated within 20 h", "run failed", "not reported by segments",
                            "not inside the view", "memory not admitted before the chunks age out")
UNVALIDATED_EVIDENCE = ("context hour missing", "inventory incomplete")
SUB_PREDICATE = ("G10 coverage below the floors", "clock step or reversal", "overlapping epochs")
SUB_NOT_ASSESSED = ("no G10 evidence", "G10 deferred: memory", "G10 run failed", "evidence produced, not used")
SUB_EVIDENCE = ("missing chunks", "inventory incomplete", "incomplete inventory")
PREDICATE_INPUTS = ("coverage_dev", "coverage_second", "seal", "chain_check_main", "chain_check_union", "bin_windows")
PENDING_INPUTS = ("segments_result", "segments_gate", "segments_file", "coverage_dev", "coverage_second", "seal",
                  "seal_second", "chain_check_main", "chain_check_union", "union_record", "bin_windows")
INTEGRITY_STATES = ("invalid", "absent from the label", "its statement does not match its state", "not_evaluated")


def _starts(s, prefixes) -> bool:
    return isinstance(s, str) and any(s.startswith(x) for x in prefixes)


def _sub_class(x) -> str:
    if _starts(x, SUB_PREDICATE):
        return "predicate_failed"
    if _starts(x, SUB_NOT_ASSESSED):
        return "not_assessed"
    if _starts(x, SUB_EVIDENCE):
        return "evidence_incomplete"
    return "unclassified"


def classify_reason(r) -> str:
    """The class of one reason (#179r1 R4): structured input kind, state and detail, or select's label, freshness or
    capture record.  Anything this table does not know is `unclassified`, never a guess."""
    if not isinstance(r, dict):
        return "unclassified"
    if "freshness" in r:
        return "freshness"
    if "label" in r:
        return {"absent": "label_absent", "invalid": "integrity", "unpinned": "request",
                "the window is neither covered nor not_captured": "integrity"}.get(r.get("label"), "unclassified")
    kind, state, detail = r.get("input"), r.get("state"), r.get("detail")
    if state in INTEGRITY_STATES or (isinstance(state, str) and "absent from a passed result" in state):
        return "integrity"
    if _starts(state, ("absent from the label (an older label format",)):
        return "label_absent"
    if kind in ("admitted", "epochs"):
        return "predicate_failed" if state == "failed" else "unclassified"
    if kind == "union":
        return {"not_eligible": "predicate_failed", "unknown": "evidence_incomplete"}.get(state, "unclassified")
    if state == "missing":
        return "not_assessed" if kind in PENDING_INPUTS else "unclassified"
    if state != "failed":
        return "unclassified"
    if kind in ("segments_result", "segments_gate"):
        d = detail if isinstance(detail, dict) else {}
        if d.get("status") == "unvalidated":
            why = d.get("reason")
            if _starts(why, UNVALIDATED_EVIDENCE):
                return "evidence_incomplete"
            return "not_assessed" if _starts(why, UNVALIDATED_NOT_ASSESSED) else "unclassified"
        if d.get("reason") == "not mapped to the monotonic clock":
            return "integrity"
        subs = d.get("blocking_reasons") if kind == "segments_gate" else d.get("unqualified_reasons")
        if isinstance(subs, list) and subs:
            return min((_sub_class(x) for x in subs), key=CLASS_ORDER.index)
        return "unclassified"
    return "predicate_failed" if kind in PREDICATE_INPUTS else "unclassified"


def reason_classes(r) -> list:
    """Every class one reason carries (DESIGN_READINESS.md F3b "mixed reasons", #179r2 note): a failed segments result
    or gate classed by its sub-reasons keeps the class of each, in CLASS_ORDER, so a tool part beside a floor failure
    stays visible; any other reason has its one class.  The smallest is always classify_reason(r)."""
    if isinstance(r, dict) and "freshness" not in r and "label" not in r and r.get("state") == "failed" \
            and r.get("input") in ("segments_result", "segments_gate"):
        d = r.get("detail") if isinstance(r.get("detail"), dict) else {}
        subs = d.get("blocking_reasons") if r["input"] == "segments_gate" else d.get("unqualified_reasons")
        if d.get("status") != "unvalidated" and d.get("reason") != "not mapped to the monotonic clock" \
                and isinstance(subs, list) and subs:
            return sorted({_sub_class(x) for x in subs}, key=CLASS_ORDER.index)
    return [classify_reason(r)]


def categorize(state: str, reasons) -> tuple:
    """(category or None, the classes of the reasons: each reason's reason_classes, in order).  An eligible item has
    none; a non-eligible item with no reason is `unclassified` (an empty list never means not_assessed); a window no
    session captured is `no_capture`."""
    if state == "eligible":
        return None, []
    classes = [c for r in (reasons or []) for c in reason_classes(r)]
    if state == "not_captured":
        return ("freshness" if "freshness" in classes else "no_capture"), classes
    if not classes:
        return "unclassified", classes
    return min(classes, key=CLASS_ORDER.index), classes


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
    if doc.get("tool") != "eligibility.py" or doc.get("rule_version") not in RULES_READ:
        return "tool or rule version"
    if doc.get("rule_version") != "r3" and any(isinstance(w, dict) and isinstance(w.get("trades_tape_main"), dict)
                                                and w["trades_tape_main"].get("statement") == WITHIN
                                                for w in doc.get("windows") or []):
        return "a within-1% chain statement in a label of a rule before r3"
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
                     or chain["statement"] != sec.get("statement") or not within_ok(chain)):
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
            _categorize(items[-1])
            continue
        fresh_reason = [{"freshness": "evidence changed since the label", "keys": stale[:20]}] if stale else []
        wins = [x for x in doc["windows"] if x.get("window_ts") == w]
        if w in (doc.get("not_captured_windows") or []) and not wins:
            items.append({**base, "session": None, "leg": None, "state": "stale" if stale else "not_captured",
                          "reasons": fresh_reason})                    # R2: freshness before "no capture"
            _categorize(items[-1])
            continue
        if not wins:
            items.append({**base, "session": None, "leg": None, "state": "invalid",
                          "reasons": [{"label": "the window is neither covered nor not_captured"}]})
            _categorize(items[-1])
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
                items.append(_categorize(it))
    return items


def _categorize(it: dict) -> dict:
    it["category"], it["reason_classes"] = categorize(it["state"], it.get("reasons"))
    return it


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


CHAIN_USES = ("trades_tape_main", "trades_tape_union")
CHAIN_SOURCES = ("main", "backup", "union")
CHAIN_OUTCOMES = ("MISSING", "NO_CERTAIN_MISS", "INCONCLUSIVE")
CHAIN_SAMPLING = ("one window per hour, fixed by pm_chain_check.py (SAMPLE_PER_HOUR = 1): of the hour's four windows "
                  "the one with the lowest sha256(str(window_ts)); deterministic and independent of the data")
CHAIN_SCOPE_TEXT = ("main: the dev namespace (every session); backup: the second namespace; union: dev and second "
                    "(every session).  A statement about the namespaces' capture, not about the selected session's or "
                    "leg's tape")
CHAIN_STATEMENT = ("certain-miss counts are lower bounds within the conclusive sampled windows only; no rate is stated "
                   "for unsampled windows, the day or the market.  Selection: a sampled window with a certain miss "
                   "(MISSING, or INCONCLUSIVE with verified certain misses) is excluded from the trade tapes, except "
                   "that labels of rule r3 (#190) keep a MISSING main window whose certain misses are at most 1% of "
                   "its core groups eligible as checked_misses_within_1pct_main (its counts in the item's chain "
                   "detail; a strict study can exclude it); unsampled windows stay eligible as not_checked; a "
                   "checked-only study must select that stratum explicitly and still cannot claim complete trades")


def chain_sampled(w: int) -> bool:
    """The chain check's sample (CHAIN_SAMPLING; eligibility.sampled): the window of its hour with the smallest
    sha256(str(window_ts))."""
    h0 = w - w % 3600
    return w == min((h0 + 900 * k for k in range(4)), key=lambda x: hashlib.sha256(str(x).encode()).hexdigest())


def _int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def _same(a, b) -> bool:
    return type(a) is type(b) and a == b


def _snapshot(p: Path) -> tuple:
    """(bytes, sha256) of ONE read of p, or (None, None) when it cannot be read: an evidence file is hashed and parsed
    from the same bytes (#179r2 R2)."""
    try:
        b = p.read_bytes()
    except OSError:
        return None, None
    return b, hashlib.sha256(b).hexdigest()


def chain_source_problem(o) -> Optional[str]:
    """Why one source of a checked row breaks the schema pm_chain_check.py writes (#179r2 R1), else None.  The outcome
    is one of CHAIN_OUTCOMES.  MISSING and NO_CERTAIN_MISS carry both counts, MISSING with certain misses and
    NO_CERTAIN_MISS without; INCONCLUSIVE carries both or neither (its early outcomes, such as no_tokens or
    inputs_expired, have none).  Counts are integers with 0 <= certain misses <= core groups.  A missing count is
    never read as zero."""
    if not isinstance(o, dict) or o.get("outcome") not in CHAIN_OUTCOMES:
        return "no valid outcome"
    n = sum(k in o for k in ("core_groups", "missing_certain_groups"))
    if n == 1 or (n == 0 and o["outcome"] != "INCONCLUSIVE"):
        return f"{o['outcome']} without both counts"
    if n == 2:
        c, m = o["core_groups"], o["missing_certain_groups"]
        if not (_int(c) and _int(m) and 0 <= m <= c):
            return "counts that are not integers with 0 <= certain misses <= core groups"
        if o["outcome"] == "MISSING" and m == 0 or o["outcome"] == "NO_CERTAIN_MISS" and m > 0:
            return f"{o['outcome']} with {m} certain-miss groups"
    return None


def chain_row_problem(r: dict) -> Optional[str]:
    """Why a day label's row (a dict with an integer window_ts) breaks the schema pm_chain_coverage.py writes (#179r2
    R1), else None: boolean `sampled`, equal to the sampling rule, and boolean `checked`; a checked row has exactly
    the sources main, backup and union, each valid; an unchecked row has its reason, a non-empty string."""
    if not isinstance(r.get("sampled"), bool) or not isinstance(r.get("checked"), bool):
        return "sampled or checked is not a boolean"
    if r["sampled"] != chain_sampled(r["window_ts"]):
        return "its sampled flag contradicts the sampling rule"
    if not r["checked"]:
        return None if isinstance(r.get("reason"), str) and r["reason"] else "unchecked without a reason"
    src = r.get("sources")
    if not isinstance(src, dict) or set(src) != set(CHAIN_SOURCES):
        return "checked without exactly the sources main, backup and union"
    for s in CHAIN_SOURCES:
        why = chain_source_problem(src[s])
        if why:
            return f"{s}: {why}"
    return None


def chain_day(chain: Path, day: str) -> dict:
    """The preferred chain coverage label of a day, validated (#179r1 R5, #179r2 R1-R2): {file, sha256, version, base,
    rows, problems, pending}; rows maps window_ts -> row.  A missing label is `pending`.  An invalid label gives
    problems and NO rows: nothing from it is counted, and there is no fallback.  A v2 binds its base (`base`: file and
    sha256) for the final recheck.  The label is hashed and parsed from one read."""
    base, v2 = chain / f"pm_chain_coverage_{day}.json", chain / f"pm_chain_coverage_{day}_v2.json"
    out = {"day": day, "file": None, "sha256": None, "version": None, "base": None, "rows": {}, "problems": [],
           "pending": False}
    use = v2 if v2.exists() else base
    if not use.exists():
        out["pending"] = True
        return out
    data, h = _snapshot(use)
    out.update(file=use.name, sha256=h, version=2 if use == v2 else 1)
    try:
        doc = json.loads(data)
    except (TypeError, ValueError) as e:
        out["problems"].append(f"{use.name}: unreadable ({type(e).__name__})")
        return out
    if not isinstance(doc, dict) or doc.get("tool") != "pm_chain_coverage.py" or doc.get("day") != day:
        out["problems"].append(f"{use.name}: not the chain coverage label of {day}")
        return out
    if use == v2:
        bh = _snapshot(base)[1]
        out["base"] = {"file": base.name, "sha256": bh}
        sup = doc.get("supersedes")
        if bh is None or not isinstance(sup, dict) or sup.get("file") != base.name or sup.get("sha256") != bh:
            out["problems"].append(f"{use.name}: does not name the existing base label and its sha256")
    t0 = calendar.timegm(time.strptime(day, "%Y%m%d"))
    rows = doc.get("windows")
    if not isinstance(rows, list) or len(rows) != 96 or not all(isinstance(r, dict) and _int(r.get("window_ts"))
                                                                for r in rows) \
            or sorted(r["window_ts"] for r in rows) != [t0 + 900 * k for k in range(96)]:
        out["problems"].append(f"{use.name}: its rows are not the 96 windows of {day}")
        return out
    bad = [f"{use.name}: window {r['window_ts']}: {why}" for r in rows for why in [chain_row_problem(r)] if why]
    if bad:
        out["problems"] += bad
        return out
    if not out["problems"]:
        out["rows"] = {r["window_ts"]: r for r in rows}
    return out


def chain_disclosure(roots: dict, universe: dict, items: list) -> dict:
    """F4 (#179r1 R5, #179r2 R1-R3): the chain-check disclosure of a trade-tape export over its PRE-SELECTION universe
    of windows, whatever items remain (none included), from the validated day labels and the reports they summarize;
    problems make the export nonconforming.  `files` binds every evidence file read (day labels, a v2's base, reports,
    an item's absent report as None) to the sha256 of the bytes parsed, for chain_recheck."""
    chain = Path(roots["chain"])
    wins = windows_between(universe["start_ts"], universe["end_ts"])
    days = sorted({time.strftime("%Y%m%d", time.gmtime(w)) for w in wins})
    dl = {d: chain_day(chain, d) for d in days}
    problems = [x for d in days for x in dl[d]["problems"]]
    pending = [d for d in days if dl[d]["pending"]]
    files = {f"chain:{dl[d]['file']}": dl[d]["sha256"] for d in days if dl[d]["file"]}
    files.update({f"chain:{dl[d]['base']['file']}": dl[d]["base"]["sha256"] for d in days if dl[d]["base"]})
    totals = {s: {"expected": len(wins), "sampled": 0, "checked": 0, "conclusive": 0, "missing": 0,
                  "no_certain_miss": 0, "inconclusive": 0, "inconclusive_with_verified_misses": 0,
                  "inconclusive_verified_missing_groups": 0, "unchecked": {}, "core_groups": 0,
                  "missing_certain_groups": 0, "ratio": None} for s in CHAIN_SOURCES}
    for w in wins:
        d = dl[time.strftime("%Y%m%d", time.gmtime(w))]
        row = d["rows"].get(w)
        for s in CHAIN_SOURCES:
            T = totals[s]
            if row is None:                                    # no valid label: nothing from it is counted
                why = "day label pending" if d["pending"] else "day label invalid"
                T["unchecked"][why] = T["unchecked"].get(why, 0) + 1
                continue
            T["sampled"] += row["sampled"]
            if not row["checked"]:
                T["unchecked"][row["reason"]] = T["unchecked"].get(row["reason"], 0) + 1
                continue
            T["checked"] += 1
            r = row["sources"][s]
            if r["outcome"] == "INCONCLUSIVE":
                T["inconclusive"] += 1
                if r.get("missing_certain_groups", 0) > 0:     # an early INCONCLUSIVE has no counts: none verified
                    T["inconclusive_with_verified_misses"] += 1
                    T["inconclusive_verified_missing_groups"] += r["missing_certain_groups"]
            else:
                T["conclusive"] += 1
                T["missing" if r["outcome"] == "MISSING" else "no_certain_miss"] += 1
                T["core_groups"] += r["core_groups"]
                T["missing_certain_groups"] += r["missing_certain_groups"]
        if row is not None and row["checked"]:                 # the row must agree with its report
            rp = chain / f"pm_chain_{w}.json"
            data, h = _snapshot(rp)
            files[f"chain:{rp.name}"] = h
            try:
                rep_ = json.loads(data)
                oc = rep_["outcome"]
                bad = not _same(rep_.get("tool"), "pm_chain_check.py") or not _same(rep_.get("window_ts"), w) or any(
                    not _same((oc.get(s) or {}).get(k), row["sources"][s].get(k))
                    for s in CHAIN_SOURCES for k in ("outcome", "core_groups", "missing_certain_groups"))
            except (TypeError, ValueError, AttributeError, KeyError):
                bad = True
            if bad:
                problems.append(f"window {w}: the day label's row and the report pm_chain_{w}.json disagree")
    for T in totals.values():
        T["ratio"] = (T["missing_certain_groups"] / T["core_groups"]) if T["core_groups"] else None
    per_item = []
    for it in items:
        w = it.get("window_ts")
        if w not in wins:
            problems.append(f"item window {w} is outside the universe")
            continue
        d = dl[time.strftime("%Y%m%d", time.gmtime(w))]
        row = d["rows"].get(w)
        inp = None
        if it.get("_win") and isinstance(it["_win"].get(it["use"]), dict):
            inp = next((x for x in it["_win"][it["use"]].get("inputs") or []
                        if x.get("kind") in ("chain_check_main", "chain_check_union")), None)
        if inp is not None:                                    # the selection's own chain evidence
            if inp.get("day_label") and d["file"] and (inp.get("day_label") != f"chain:{d['file']}"
                                                       or inp.get("day_label_sha256") != d["sha256"]):
                problems.append(f"window {w}: the selection used another chain day label than the one disclosed")
            k = f"chain:pm_chain_{w}.json"
            if k not in files:                                 # bound too, absent as None
                files[k] = _snapshot(chain / f"pm_chain_{w}.json")[1]
            if inp.get("sha256") != files[k]:
                problems.append(f"window {w}: the selection's chain report is not the one disclosed")
            if inp.get("sha256") and row is not None and not row["checked"]:
                problems.append(f"window {w}: the day label calls a window unchecked whose report the selection used")
        per_item.append({"window_ts": w, "session": it.get("session"), "leg": it.get("leg"),
                         "sampled": row["sampled"] if row else None, "checked": row["checked"] if row else None,
                         "outcomes": {s: row["sources"][s]["outcome"] for s in CHAIN_SOURCES}
                         if row and row["checked"] else None,
                         "statement": it.get("statement"),
                         "chain_detail": inp.get("detail") if inp is not None else None})   # #190: per-item counts
    if pending:
        problems.append(f"chain coverage pending for {', '.join(pending)}")
    return {"sampling": CHAIN_SAMPLING, "receive_interval": "[W - 120 s, W + 2700 s]; core blocks [wts+10, wts+890)",
            "scope": CHAIN_SCOPE_TEXT, "statement": CHAIN_STATEMENT, "universe": {**universe, "windows": len(wins)},
            "day_labels": [{k: dl[d][k] for k in ("day", "file", "sha256", "version", "base", "pending")}
                           for d in days],
            "totals": totals, "items": per_item, "problems": problems, "files": files}


def chain_recheck(roots: dict, disc: dict) -> list:
    """Just before the manifest: every bound file (day labels, a v2's base, reports; an absent one bound as None)
    unchanged, and no newer preferred day label (#179r1 R5, #179r2 R2)."""
    chain, out = Path(roots["chain"]), []
    for k, h in disc["files"].items():
        if _snapshot(chain / k.split(":", 1)[1])[1] != h:
            out.append(f"{k} changed during the export")
    for d in disc["day_labels"]:
        if d["version"] == 1 and (chain / f"pm_chain_coverage_{d['day']}_v2.json").exists():
            out.append(f"a newer chain coverage label of {d['day']} appeared during the export")
        if d["pending"] and ((chain / f"pm_chain_coverage_{d['day']}.json").exists()
                             or (chain / f"pm_chain_coverage_{d['day']}_v2.json").exists()):
            out.append(f"the chain coverage label of {d['day']} appeared during the export")
    return out


def export(dest_dir, items: list, roots: dict, override: Optional[Override] = None,
           universe: Optional[dict] = None, use: Optional[str] = None) -> dict:
    """The items' events and manifest.  The export's use is `use`, else that of every item; a mixed list, a use not in
    USES, or an empty list without `use` is refused before anything is written (#179r2 R3).  A trade-tape export
    (#179r1 F4) needs `universe` {start_ts, end_ts} (finite, start < end) even when no item remains: its
    pre-selection windows, the chain disclosure over them and the selection's agreement with it; missing, invalid or
    changed chain evidence makes the export nonconforming."""
    uses = {it.get("use") for it in items}
    if use is None and len(uses) != 1:
        raise ValueError("an export needs one use: pass `use`, or items of a single use")
    use = use if use is not None else next(iter(uses))
    if use not in USES or uses - {use}:
        raise ValueError(f"refused: the export's use {use!r} and the items' uses {sorted(map(str, uses))}")
    if use in CHAIN_USES and not (isinstance(universe, dict) and all(
            isinstance(universe.get(k), (int, float)) and not isinstance(universe.get(k), bool)
            and math.isfinite(universe[k]) for k in ("start_ts", "end_ts"))
            and universe["start_ts"] < universe["end_ts"]):
        raise ValueError("a trade-tape export needs its universe {start_ts, end_ts}")
    dest = Path(dest_dir)
    dest.mkdir(parents=True, exist_ok=True)
    disc = chain_disclosure(roots, universe, items) if use in CHAIN_USES else None
    nonconf = list(disc["problems"]) if disc else []
    suffix = ".nonconforming" if override or nonconf else ""
    ev_path, man_path = dest / f"events.jsonl.gz{suffix}", dest / f"manifest.json{suffix}"
    read, excluded = [], []
    with gzip.open(ev_path, "wt", encoding="utf-8") as out:
        for it in items:
            if not it.get("_win") or (it["state"] != "eligible" and override is None):
                excluded.append({k: it.get(k) for k in ("window_ts", "session", "leg", "state", "reasons", "category",
                                                        "reason_classes")})
                continue
            n = 0
            for rec in events(it, roots, override):
                out.write(json.dumps({"window_ts": it["window_ts"], "session": it["session"], "leg": it["leg"],
                                      **rec}, default=str) + "\n")
                n += 1
            read.append({k: it.get(k) for k in ("window_ts", "session", "leg", "state", "reasons", "label_file",
                                                "label_sha256", "label_version", "mode", "category",
                                                "reason_classes")}
                        | {"records": n, **details(it), "view_chunks": it["_win"].get("view_chunks")
                           if it["use"] not in LEGLESS else (it["_win"][it["use"]].get("ids") or {}).get("chunks")})
    if disc is not None:
        late = chain_recheck(roots, disc)
        if late and not suffix:                                   # changed under us: never a conforming export
            nonconf += late
            suffix = ".nonconforming"
            ev2, man_path = dest / f"events.jsonl.gz{suffix}", dest / f"manifest.json{suffix}"
            ev_path.rename(ev2)
            ev_path = ev2
        elif late:
            nonconf += late
    manifest = {"tool": "rv4_research.py", "tool_sha256": sha256(Path(__file__)), "rule_version": RULE,
                "label_rules_read": list(RULES_READ), "in_certified_scope": use in CERTIFIED_USES,
                "use": use, "time_domain": "D_m (session CLOCK_MONOTONIC ns)",
                "status": "nonconforming" if override or nonconf else "conforming",
                "nonconforming_reasons": nonconf or None, "universe": universe,
                "classification_version": CLASSIFICATION_VERSION,
                "chain_check": {k: v for k, v in disc.items() if k != "files"} if disc else None,
                "claim_scope": CLAIM_SCOPES.get(use, CLAIM_SCOPE), "claim": CLAIMS.get(use),
                "chain_statement_semantics": CHAIN_SEMANTICS if use in CHAIN_USES else None,
                "denominators": DENOMINATORS,
                "override": override.reason if override else None,
                "read_mode": sorted({it.get("mode") for it in items}),
                "pinned_generations": {it["hour"]: it["label_sha256"] for it in items if it.get("label_sha256")},
                "windows": [{k: it.get(k) for k in ("window_ts", "session", "leg", "state", "statement", "label_file",
                                                    "label_version")} for it in items],
                "read": read, "excluded": excluded, "events_file": ev_path.name, "made_at": time.time()}
    man_path.write_text(json.dumps(manifest, indent=1, default=str))
    return manifest
