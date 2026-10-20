"""raw_replay.py -- read the v4 raw tree and rebuild the Polymarket L2 book per connection epoch (SPEC_V4.md).

Repaired after QMS #100 B3:
  * prices are keyed by exact numeric value (Decimal), original strings kept, so "0.5" and "0.50" are one level;
  * payloads are decoded by their stored type (base64 binary JSON is replayed like text);
  * unsupported sides and malformed or non-finite prices/sizes are flagged and never applied.

Revision 3 (QMS #101 R3, R6):
  * LOSS INTERVALS.  A recorded loss of PM records (queue overflow or write failure; the sink coalesces them into
    one interval per kind with first/last ordinal and receipt time) invalidates every PM book from the interval's
    start, and a book becomes valid again only at a snapshot STRICTLY AFTER the interval's last possible lost
    record (ordinal bound when recorded; receipt time for earlier formats).  A snapshot inside the interval
    cannot cure a later loss.  A gap in the session's global ordinals that no loss record declares is treated
    the same way.  The session pre-scan and the in-stream control-record path apply the same rule; the in-stream
    path also retracts top-of-book changes recorded since the loss start.
  * DECLARED CONSERVATIVE VALIDITY RULE for the venue comparison.  After each whole message, a touched book is
    checked (a) against the venue's own best_bid/best_ask fields of that message's price_change entries and
    (b) for being crossed.  Any disagreement EXCLUDES the book: it is invalid from that message until the next
    trustworthy snapshot for the token; the top-of-book changes of the offending message are not recorded, and
    the excluded interval (start, end, duration, reason, example values) is reported.  Converging later is not
    treated as an explanation.
  * legacy_projection(): the rows the legacy log must contain, computed from the raw messages with the recorded
    throttle / depth and the recorded keepalive schedule, so the ACTUAL legacy file can be compared (G4).

  iter_envelopes(dir, stream)      raw1 envelopes of finalised chunks (optionally open *.part), by ordinal
  replay_session(dir)              BookReplay over the pm stream with every loss interval applied
  legacy_rows(module, msgs, mkt)   legacy PM rows a recorder module produces (v3 == v4 handler proof)
  legacy_projection(...)           expected legacy PM rows of one feed, including injected keepalives

Revision 6 (QMS #103 B1): an optional `observer(env, event_index, event, touched_tokens)` is called after every
complete `book` or `price_change` event dictionary (after all its entries and the declared validity checks), so the
REST comparison (book_verify.py, G10) sees exactly the arrival-order states of each connection epoch without a
copy being stored per event.  `stream` selects the raw stream (pm or pmb).

Revision 6 PROPOSED DECLARED RULE (found by G10 on live data, 2026-10-09; for Astra's ruling): the FIRST `book`
snapshot of an asset in a connection epoch (the subscription snapshot) is PROVISIONAL.  Evidence: the backup
connection, force-reconnected, received a subscription snapshot with venue timestamp ...851887 while a change of the
same level at ...851895 (received by the primary 20 ms before that snapshot arrived) was never delivered on the new
subscription; the rebuilt book stayed wrong at the top of book until the next in-stream `book` event, and the REST
verifier observed the venue state.  So deltas published between the subscription snapshot and the start of the
subscription's delta stream can be lost silently.  Under the rule the book is excluded (reason
`subscription_snapshot_provisional`) from its subscription snapshot until the next `book` event for that asset in the
same epoch (an in-stream snapshot, ordered with the deltas).  `provisional_subscription_snapshot=False` gives the
revision-5 behaviour.

usage: python raw_replay.py <raw session dir>
"""
from __future__ import annotations

import gzip
import heapq
import json
import sys
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import raw_capture  # noqa: E402

LOSS_EVENTS = ("overflow_invalid_interval", "write_failure_invalid_interval")
CONTROL_TEXT = ("PING", "PONG", "{}")


def iter_envelopes(session_dir: str | Path, stream: str, include_open: bool = False) -> Iterator[dict]:
    d = Path(session_dir)
    out = []
    for f in sorted(d.glob(f"{stream}_*.jsonl.gz")):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            out.extend(json.loads(line) for line in fh)
    if include_open:
        for f in sorted(d.glob(f"{stream}_*.jsonl.part")):
            with open(f, encoding="utf-8") as fh:
                for line in fh:
                    if line.endswith("\n"):
                        out.append(json.loads(line))
    out.sort(key=lambda e: e["o"])
    yield from out


def _num(x: Any) -> Optional[Decimal]:
    try:
        d = Decimal(str(x))
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def is_pm_loss(rec: dict, stream: str = "pm") -> bool:
    """A ctrl status record that says records of `stream` (pm, or the pilot's pmb) were lost (new and earlier
    formats)."""
    if rec.get("event") not in LOSS_EVENTS:
        return False
    if rec.get("stream") == stream:
        return True
    return bool((rec.get("dropped_by_stream") or {}).get(stream))


def loss_interval(rec: dict, t_default: Optional[float] = None) -> dict:
    """Normalise a loss record (or a (first_t, last_t) tuple) to {first_o, last_o, first_t, last_t, why}."""
    if isinstance(rec, (tuple, list)):
        return {"first_o": None, "last_o": None, "first_t": rec[0], "last_t": rec[1], "why": "time_interval"}
    return {"first_o": rec.get("first_o"), "last_o": rec.get("last_o"),
            "first_t": rec.get("first_t", rec.get("first_drop_t", t_default)),
            "last_t": rec.get("last_t", rec.get("last_drop_t", t_default)), "why": rec.get("event", "loss")}


class BookReplay:
    def __init__(self, loss_intervals: Optional[list] = None, stream: str = "pm",
                 provisional_subscription_snapshot: bool = True) -> None:
        self.stream = stream                       # revision 6: pm, or the pilot's pmb
        self.provisional = provisional_subscription_snapshot
        self._snapshot_seen: set = set()           # (feed, epoch, token) that already had their subscription snapshot
        self.books: dict[tuple, dict] = {}         # (feed, epoch, token) -> {"valid", "bids", "asks"}
        self.stats: Counter = Counter()
        self.top_changes: list[tuple] = []         # (t, feed, epoch, token, best_bid, best_ask, ordinal)
        self.losses = [loss_interval(x) for x in (loss_intervals or [])]
        self._started: set[int] = set()
        self._barrier_o = 0                        # a snapshot restores validity only if o > this ...
        self._barrier_t = float("-inf")            # ... and t > this (time-only loss records)
        self.invalidations: list[dict] = []
        self.exclusions: list[dict] = []           # declared-rule exclusions (closed and open)
        self._open_excl: dict[tuple, dict] = {}
        self._last_t = None
        self._epoch_last: dict[tuple, float] = {}  # (feed, epoch) -> receipt time of its last message
        self._epoch_end: dict[tuple, float] = {}   # (feed, epoch) -> recorded close / reconnect time
        self._epoch_open: dict[tuple, float] = {}  # (feed, epoch) -> recorded open time
        self._last_seen_t: Optional[float] = None
        self.observer = None                       # revision 6: called after every complete book event dictionary
        self.skip_observer = None                  # revision 6: (env, idx, ev, tokens) whose changes were NOT applied
        self._skipped: set = set()                 #   because their book was invalid (loss / exclusion / provisional)

    def _book(self, feed: str, epoch: int, tok: str) -> dict:
        k = (feed, epoch, tok)
        if k not in self.books:
            self.books[k] = {"valid": False, "bids": {}, "asks": {}}
        return self.books[k]

    @staticmethod
    def best(b: dict) -> tuple:
        bb = max(b["bids"]) if b["bids"] else None
        ba = min(b["asks"]) if b["asks"] else None
        return bb, ba

    # ------------------------------------------------------------------ loss handling (R3)
    def invalidate_all(self, t: float, why: str) -> None:
        n = 0
        for b in self.books.values():
            if b["valid"]:
                b["valid"] = False
                n += 1
        self.invalidations.append({"t": t, "why": why, "books_invalidated": n})
        self.stats["books_invalidated_by_loss"] += n

    def _invalidate_epoch(self, env: dict, why: str) -> None:
        """Revision 6b (QMS #104 ruling 3): a PM message that cannot be decoded or parsed (e.g. invalid UTF-8 TEXT,
        stored as received bytes) may have carried book changes, so every book of that connection epoch is invalid
        until its next snapshot.  Only invalid UTF-8 TEXT also makes the recorder reconnect that connection; other
        unparseable messages invalidate the derived books here but do not force a reconnect."""
        n = 0
        for (f, e, _tok), b in self.books.items():
            if f == env["f"] and e == env["e"] and b["valid"]:
                b["valid"] = False
                n += 1
        self.invalidations.append({"t": env["t"], "why": f"{why} at ordinal {env['o']}", "feed": env["f"],
                                   "epoch": env["e"], "books_invalidated": n})
        self.stats["books_invalidated_by_bad_message"] += n

    def _raise_barrier(self, iv: dict) -> None:
        if iv.get("last_o") is not None:
            self._barrier_o = max(self._barrier_o, int(iv["last_o"]))
        elif iv.get("last_t") is not None:
            self._barrier_t = max(self._barrier_t, float(iv["last_t"]))
        else:                                       # no bound at all: nothing after it can be trusted
            self._barrier_o = float("inf")

    def _check_loss(self, o: int, t: float) -> None:
        for i, iv in enumerate(self.losses):
            if i in self._started:
                continue
            hit = (o >= iv["first_o"]) if iv.get("first_o") is not None else (
                iv.get("first_t") is None or t >= iv["first_t"])
            if hit:
                self._started.add(i)
                self.invalidate_all(t, f"{iv['why']} from ordinal {iv.get('first_o')} / t {iv.get('first_t')}")
                self._raise_barrier(iv)

    def _trusted(self, o: int, t: float) -> bool:
        return o > self._barrier_o and t > self._barrier_t

    def _retract_since(self, iv: dict) -> None:
        """In-stream path: top changes recorded after the loss start were not trustworthy."""
        if iv.get("first_o") is not None:
            keep = [x for x in self.top_changes if x[6] < iv["first_o"]]
        elif iv.get("first_t") is not None:
            keep = [x for x in self.top_changes if x[0] < iv["first_t"]]
        else:
            keep = []
        self.stats["top_changes_retracted_by_loss"] += len(self.top_changes) - len(keep)
        self.top_changes = keep

    # ------------------------------------------------------------------ envelopes
    def apply_envelope(self, env: dict) -> None:
        if env["k"] == "status":                     # in-stream loss record (ctrl envelopes passed directly)
            try:
                rec = json.loads(env["p"]) if isinstance(env["p"], str) else env["p"]
            except (ValueError, TypeError):
                return
            if isinstance(rec, dict) and is_pm_loss(rec, self.stream):
                iv = loss_interval(rec, env["t"])
                known = [i for i, x in enumerate(self.losses) if x == iv]
                if known and known[0] in self._started:
                    return                           # already applied from the session pre-scan
                self.losses.append(iv)
                self._started.add(len(self.losses) - 1)
                self._retract_since(iv)
                self.invalidate_all(env["t"], f"loss record {rec.get('event')}")
                self._raise_barrier(iv)
            return
        if env["k"] != "msg":
            self.stats["non_msg_" + env["k"]] += 1
            key = (env["f"], env["e"])
            if env["k"] in ("close", "reconnect"):    # recorded end of a connection epoch (QMS #102r1 P2)
                self._epoch_end.setdefault(key, env["t"])
            elif env["k"] == "open":
                self._epoch_open.setdefault(key, env["t"])
            self._last_seen_t = env["t"] if self._last_seen_t is None else max(self._last_seen_t, env["t"])
            return
        self._last_t = env["t"]
        self._epoch_last[(env["f"], env["e"])] = env["t"]
        self._last_seen_t = env["t"] if self._last_seen_t is None else max(self._last_seen_t, env["t"])
        self._check_loss(env["o"], env["t"])
        payload = raw_capture.decode_payload(env)
        if isinstance(payload, bytes):
            try:
                payload = payload.decode("utf-8")
            except UnicodeDecodeError:
                self.stats["undecodable_binary_msg"] += 1
                self._invalidate_epoch(env, "undecodable_message")
                return
        if payload in CONTROL_TEXT or payload == "":
            self.stats["control_text"] += 1
            return
        try:
            data = json.loads(payload)
        except ValueError:
            self.stats["unparseable_msg"] += 1
            self._invalidate_epoch(env, "unparseable_message")
            return
        for idx, ev in enumerate(data if isinstance(data, list) else [data]):
            if not isinstance(ev, dict):
                self.stats["non_dict_event"] += 1
                continue
            et = str(ev.get("event_type") or ev.get("type") or "?")
            self.stats["event_" + et] += 1
            touched = None
            self._skipped = set()
            if et == "book":
                touched = self._apply_book(env, ev)
            elif et == "price_change":
                touched = self._apply_changes(env, ev)
            if touched and self.observer is not None:
                self.observer(env, idx, ev, touched)
            if self._skipped and self.skip_observer is not None:
                self.skip_observer(env, idx, ev, set(self._skipped))

    def _apply_book(self, env: dict, ev: dict) -> set:
        """Returns the touched token (revision 6 observer); the book may have become invalid."""
        tok = str(ev.get("asset_id"))
        b = self._book(env["f"], env["e"], tok)
        before = self.best(b) if b["valid"] else (None, None)
        bids, asks = self._levels(ev.get("bids")), self._levels(ev.get("asks"))
        if bids is None or asks is None:
            b["valid"] = False
            return {tok}
        b["bids"], b["asks"] = bids, asks
        if not self._trusted(env["o"], env["t"]):
            b["valid"] = False                       # R3: a snapshot inside a loss interval cures nothing
            self.stats["snapshot_inside_loss_interval"] += 1
            return {tok}
        bb, ba = self.best(b)
        if bb is not None and ba is not None and bb >= ba:
            b["valid"] = False
            self.stats["crossed_snapshot"] += 1
            return {tok}
        key = (env["f"], env["e"], tok)
        first = key not in self._snapshot_seen
        self._snapshot_seen.add(key)
        if first and self.provisional:             # revision 6 proposed rule: the subscription snapshot is provisional
            self.stats["subscription_snapshot_provisional"] += 1
            if key not in self._open_excl:
                self._exclude(env, tok, "subscription_snapshot_provisional", (bb, ba), None)
            return {tok}
        b["valid"] = True
        if key in self._open_excl:
            x = self._open_excl.pop(key)
            x.update({"to_o": env["o"], "to_t": env["t"], "seconds": round(env["t"] - x["from_t"], 6)})
        if self.best(b) != before:
            self.top_changes.append((env["t"], env["f"], env["e"], tok, *self._fmt(self.best(b)), env["o"]))
        return {tok}

    def _levels(self, raw: Any) -> Optional[dict]:
        out = {}
        for x in raw or []:
            p, s = (_num(x.get("price")), _num(x.get("size"))) if isinstance(x, dict) else (None, None)
            if p is None or s is None or s < 0:
                self.stats["malformed_level_in_snapshot"] += 1
                return None
            if s > 0:
                out[p] = (str(x.get("price")), str(x.get("size")))
        return out

    @staticmethod
    def _fmt(best: tuple) -> tuple:
        return tuple(None if x is None else str(x) for x in best)

    def _exclude(self, env: dict, tok: str, why: str, rebuilt: tuple, venue: Optional[tuple]) -> None:
        key = (env["f"], env["e"], tok)
        self.books[key]["valid"] = False
        self.stats["excluded_" + why] += 1
        x = {"feed": env["f"], "epoch": env["e"], "token": tok, "why": why, "from_o": env["o"], "from_t": env["t"],
             "to_o": None, "to_t": None, "seconds": None, "rebuilt": [str(v) for v in rebuilt],
             "venue": list(venue) if venue else None}
        self.exclusions.append(x)
        self._open_excl[key] = x

    def _apply_changes(self, env: dict, ev: dict) -> set:
        """Returns the tokens whose book this event changed (revision 6 observer)."""
        last_venue: dict[str, dict] = {}
        pending: dict[str, list] = {}
        start: dict[str, tuple] = {}
        for ch in ev.get("price_changes") or []:
            tok = str(ch.get("asset_id"))
            b = self._book(env["f"], env["e"], tok)
            if not b["valid"]:
                self.stats["change_while_invalid_kept_raw_only"] += 1
                self._skipped.add(tok)
                continue
            side = str(ch.get("side")).upper()
            p, s = _num(ch.get("price")), _num(ch.get("size"))
            if side not in ("BUY", "SELL"):
                self.stats["unsupported_side"] += 1
                continue
            if p is None or s is None or s < 0:
                self.stats["malformed_change"] += 1
                continue
            start.setdefault(tok, self.best(b))
            levels = b["bids"] if side == "BUY" else b["asks"]
            if s == 0:
                levels.pop(p, None)
                self.stats["level_deleted"] += 1
            else:
                levels[p] = (str(ch.get("price")), str(ch.get("size")))
                self.stats["level_set"] += 1
            self.stats["changes_applied"] += 1
            pending.setdefault(tok, []).append(self.best(b))
            if ch.get("best_bid") is not None or ch.get("best_ask") is not None:
                last_venue[tok] = ch
        for tok, tops in pending.items():                     # comparable boundary: after the whole message
            b = self.books[(env["f"], env["e"], tok)]
            bb, ba = self.best(b)
            if bb is not None and ba is not None and bb >= ba:
                self._exclude(env, tok, "crossed_rebuilt_book", (bb, ba), None)
                continue
            ch = last_venue.get(tok)
            if ch is not None:
                vb, va = _num(ch.get("best_bid")), _num(ch.get("best_ask"))
                ok_b = ch.get("best_bid") is None or (bb is None and vb == 0) or (bb is not None and bb == vb)
                ok_a = ch.get("best_ask") is None or (ba is None and va in (0, 1)) or (ba is not None and ba == va)
                if not (ok_b and ok_a):
                    self._exclude(env, tok, "venue_best_disagrees", (bb, ba),
                                  (ch.get("best_bid"), ch.get("best_ask")))
                    continue
                self.stats["venue_best_agrees_after_message"] += 1
            prev = start[tok]
            for top in tops:                                  # commit the message's top-of-book changes
                if top != prev:
                    self.top_changes.append((env["t"], env["f"], env["e"], tok, *self._fmt(top), env["o"]))
                    prev = top
        return set(start)

    def summary(self) -> dict:
        """Exclusion endpoints (QMS #102r1 P2).  An exclusion ends at a trustworthy snapshot, or at the RECORDED end of
        its connection epoch (the raw `close` or `reconnect` record; else the next epoch's recorded `open`) -- those
        are observed endpoints and their durations are reported as observed book-time.  An exclusion with neither is
        right-censored: only a lower bound (to the last record seen in this replay) is reported, separately."""
        closed = [x for x in self.exclusions if x["to_o"] is not None]
        still = [x for x in self.exclusions if x["to_o"] is None]
        ended, censored = [], []
        for x in still:
            key = (x["feed"], x["epoch"])
            end = self._epoch_end.get(key)
            how = "recorded_close"
            if end is None:
                later = [self._epoch_open[k] for k in self._epoch_open if k[0] == x["feed"] and k[1] > x["epoch"]]
                end, how = (min(later), "next_epoch_open") if later else (None, None)
            if end is not None and end >= x["from_t"]:
                ended.append({**x, "endpoint": how, "end_t": end, "seconds": round(end - x["from_t"], 6)})
            else:
                lb = (self._last_seen_t or x["from_t"]) - x["from_t"]
                censored.append({**x, "endpoint": "censored", "seconds_lower_bound": round(max(0.0, lb), 6)})
        observed = [x["seconds"] for x in closed] + [x["seconds"] for x in ended]
        return {"stats": dict(self.stats), "books": len(self.books),
                "valid_books": sum(1 for b in self.books.values() if b["valid"]),
                "top_of_book_changes": len(self.top_changes),
                "loss_intervals": len(self.losses), "invalidations": self.invalidations[:50],
                "invalidation_events": len(self.invalidations),
                "exclusion_rule": "book invalid from a whole-message venue-best disagreement or a crossed rebuilt "
                                  "book until the next trustworthy snapshot or the recorded end of its connection "
                                  "epoch; its top changes are not recorded"
                                  + ("; revision 6 (proposed): each epoch's subscription snapshot is provisional "
                                     "until the next in-stream book event for that asset" if self.provisional else ""),
                "exclusions": len(self.exclusions),
                "exclusions_by_reason": dict(Counter(x["why"] for x in self.exclusions)),
                "exclusions_closed_by_snapshot": len(closed),
                "exclusions_ended_at_recorded_epoch_end": len(ended),
                "exclusions_censored": len(censored),
                "excluded_seconds_observed": round(sum(observed), 6),
                "excluded_seconds_observed_max": max(observed, default=None),
                "excluded_seconds_censored_lower_bound": round(sum(x["seconds_lower_bound"] for x in censored), 6),
                "exclusion_examples": self.exclusions[:5],
                "epoch_end_examples": ended[:3], "censored_examples": censored[:3]}


def _status_records(session_dir: str | Path, streams: Optional[dict] = None) -> Iterator[tuple[dict, dict]]:
    for e in (streams["ctrl"] if streams is not None else iter_envelopes(session_dir, "ctrl")):
        if e["k"] != "status":
            continue
        try:
            rec = json.loads(e["p"])
        except ValueError:
            continue
        if isinstance(rec, dict):
            yield e, rec


class _Disorder(Exception):
    """A source yielded a smaller ordinal than its previous one: the merge is not valid (QMS #159 R1)."""


def _checked(it) -> Iterator[int]:
    """The ordinals of one source, which must not decrease; the source is closed when this generator ends."""
    last = None
    try:
        for e in it:
            o = e["o"]
            if last is not None and o < last:
                raise _Disorder
            last = o
            yield o
    finally:
        close = getattr(it, "close", None)
        if close is not None:
            close()


def _gap_walk(ordinals) -> tuple[list, int]:
    """(gaps, missing) of an ascending ordinal sequence with repeats removed by the caller: every run of absent ordinals
    from 1 up to the greatest observed one (the leading gap included, no trailing gap)."""
    gaps, prev, missing = [], 0, 0
    for o in ordinals:
        if o > prev + 1:
            gaps.append((prev + 1, o - 1))
            missing += o - 1 - prev
        prev = o
    return gaps, missing


def _gaps_legacy(sources: list) -> tuple[list, int]:
    """The original enumeration: every ordinal of every source in one set, then sorted."""
    seen: set[int] = set()
    for src in sources:
        seen.update(e["o"] for e in src)
    return _gap_walk(sorted(seen))


def _gaps_lean(sources: list) -> tuple[list, int]:
    """The same result in O(sources + gaps) memory (QMS #159): the sources' ordinals merged lazily (each source
    ascending), adjacent repeats skipped as the set did.  Raises _Disorder if a source is not ascending."""
    gens = [_checked(iter(src)) for src in sources]
    try:
        last = [None]

        def dedup():
            for o in heapq.merge(*gens):
                if o != last[0]:
                    last[0] = o
                    yield o
        return _gap_walk(dedup())
    finally:
        for g in gens:
            g.close()


def ordinal_gaps(session_dir: str | Path, streams: Optional[dict] = None) -> tuple[list, int]:
    """(gaps, missing) of the session's global ordinals over every stream of raw_capture.STREAMS.  The lean merge is
    used only when every source can be read again from its start (streams None: iter_envelopes is called anew; else no
    source is a one-shot iterator); a source that is not ascending then restarts EVERY source from its beginning on
    the original enumeration, discarding everything provisional.  One-shot sources take the original enumeration from
    the start.  A source's own errors (e.g. g10_bound's ChunkStream STOP on a non-increasing ordinal) propagate."""
    def sources() -> list:
        return [streams[s] if streams is not None else iter_envelopes(session_dir, s) for s in raw_capture.STREAMS]
    repeatable = streams is None or all(iter(streams[s]) is not streams[s] for s in raw_capture.STREAMS)
    if not repeatable:
        return _gaps_legacy(sources())
    try:
        return _gaps_lean(sources())
    except _Disorder:
        return _gaps_legacy(sources())


def loss_intervals(session_dir: str | Path, stream: str = "pm", streams: Optional[dict] = None) -> list[dict]:
    """Declared loss intervals of `stream` (ctrl records) plus every undeclared gap in the session's global ordinals
    (every stream in raw_capture.STREAMS is enumerated, so a declared loss of another stream is not mistaken for an
    undeclared gap)."""
    recs = [(e, rec) for e, rec in _status_records(session_dir, streams) if rec.get("event") in LOSS_EVENTS]
    declared = [loss_interval(rec, e["t"]) for e, rec in recs if is_pm_loss(rec, stream)]
    gaps, missing = ordinal_gaps(session_dir, streams)   # QMS #159: lean, identical to the set enumeration
    # Gaps inside a declared loss interval of ANY stream are explained only when the declared counts account for
    # every missing ordinal; otherwise only PM intervals explain gaps (conservative).
    all_bounded = [(rec["first_o"], rec["last_o"]) for _, rec in recs if rec.get("first_o") is not None]
    pm_bounded = [(x["first_o"], x["last_o"]) for x in declared if x.get("first_o") is not None]
    counts_close = missing == sum(int(rec.get("count") or 0) for _, rec in recs)
    covered = all_bounded if counts_close else pm_bounded
    out = list(declared)
    for a, b in gaps:
        if any(lo <= a and b <= hi for lo, hi in covered):
            continue
        out.append({"first_o": a, "last_o": b, "first_t": None, "last_t": None, "why": "undeclared_ordinal_gap"})
    return out


def replay_session(session_dir: str | Path, stream: str = "pm", provisional: bool = True,
                   streams: Optional[dict] = None) -> BookReplay:
    r = BookReplay(loss_intervals(session_dir, stream, streams), stream=stream,
                   provisional_subscription_snapshot=provisional)
    for e in (streams[stream] if streams is not None else iter_envelopes(session_dir, stream)):
        r.apply_envelope(e)
    return r


def legacy_rows(module: Any, msgs: list[tuple[Any, float, int]], mkt: dict, throttle_ms: float = 100.0,
                depth_n: int = 999) -> list[dict]:
    """Rows a recorder module's MarketBookFeed writes to the legacy log for (message, recv_wall, recv_mono_ns)."""
    rows: list[dict] = []
    feed = module.MarketBookFeed(mkt=mkt, log=rows.append, depth_n=depth_n, throttle_ms=throttle_ms)
    for message, t, m in msgs:
        if not message or message in CONTROL_TEXT:
            continue
        feed._handle(message, t, m)
    return rows


def _canon(row: dict) -> str:
    """The legacy log's own serialisation (EventLog.log), so projected and recorded rows compare exactly."""
    return json.dumps(json.loads(json.dumps(row, separators=(",", ":"), default=str)), sort_keys=True)


def legacy_projection(module: Any, feed_name: str, mkt: dict, msgs: list[tuple[Any, float, int]],
                      keepalives: list[dict], throttle_ms: float, depth_n: int, actual: Optional[list[dict]] = None,
                      race_back_s: float = 1.0, race_candidates: int = 3, stats: Optional[Counter] = None) -> list[dict]:
    """Expected legacy rows of one PM feed: its raw messages in receipt order through the module's own handler (and
    the inherited parse-error row), with the RECORDED keepalive rows injected (a keepalive sets the leg's throttle
    clock and logs the book as it is then).  Lifecycle rows are not projected.

    Keepalives run on the main thread, so one can execute while the feed thread is inside a message: after that
    message's book update and before a leg's throttle check (the legacy v3 race), or just before the message.
    With `actual` given, each group of keepalives recorded at one wall time is placed at the first admissible
    position that reproduces the recorded rows of the affected span: first its wall-time position, then before or
    inside one of the last `race_candidates` messages received within `race_back_s` before it.  Every placement
    is a possible execution of the handler; if none reproduces the recorded rows, the wall-time position is kept
    and the comparison fails.  `stats` counts placements away from the wall-time position.

    Revision 4 (QMS #102 C2): a placement must also agree with the recorded monotonic clocks.  The feed thread
    stamps a message (`m`) before handling it and reads the next message only after finishing it, and a keepalive
    row's `m` is taken when it executes.  So "before / inside message j" needs m_j <= every keepalive m <= m_(j+1),
    and the wall-time position before message i needs m_(i-1) <= every keepalive m.  Ties are allowed (coarse
    clocks).  An ordering the clocks contradict is never used to explain the recorded rows.

    Revision 5 (QMS #102r1 P1): the clock check applies on EVERY path, including the no-search default.  A group
    that no admissible placement reproduces -- or whose only (default) position the clocks contradict -- is counted
    in stats["keepalive_unplaceable"]; it is injected at wall time only so the projection can continue, and G4
    FAILS whenever either projection has an unplaceable group, whatever the row multisets say."""
    import copy
    import bisect
    from collections import deque
    rows: list[dict] = []
    feed = module.MarketBookFeed(mkt=mkt, log=rows.append, depth_n=depth_n, throttle_ms=throttle_ms)
    leg_tok = {"UP": str(mkt["up_token"]), "DN": str(mkt["dn_token"])}
    stats = stats if stats is not None else Counter()
    groups: list[list[dict]] = []
    for r in sorted(keepalives, key=lambda r: (r["t"], r["leg"])):
        if groups and groups[-1][0]["t"] == r["t"]:
            groups[-1].append(r)
        else:
            groups.append([r])
    real_throttled = feed._throttled
    hooks: dict[str, dict] = {}

    def inject(r: dict) -> None:
        tok = leg_tok[r["leg"]]
        feed._last_emit[tok] = r["t"]
        feed._log_book(tok, r["t"], r["m"], None, keepalive=True)

    def throttled(tok: str, wall: float) -> bool:
        r = hooks.pop(tok, None)
        if r is not None:
            inject(r)                                   # the keepalive ran just before this leg's check
        return real_throttled(tok, wall)
    feed._throttled = throttled

    def run(j: int) -> None:
        message, t, m = msgs[j]
        if not message or message in CONTROL_TEXT:
            return
        try:
            feed._handle(message, t, m)
        except Exception as e:  # noqa: BLE001  (the inherited _on_message parse_error row)
            rows.append({"t": t, "ev": "parse_error", "feed": feed_name, "err": repr(e)[:160]})

    def state() -> tuple:
        return copy.deepcopy(feed.book), dict(feed._last_emit), set(feed._seen), len(rows)

    def restore(st: tuple) -> None:
        feed.book, feed._last_emit, feed._seen = copy.deepcopy(st[0]), dict(st[1]), set(st[2])
        del rows[st[3]:]

    want = None
    if actual is not None:
        acts = sorted((r["t"], _canon(r)) for r in actual)
        want_t = [x[0] for x in acts]

        def want(lo: float, hi: float) -> Counter:
            return Counter(x[1] for x in acts[bisect.bisect_left(want_t, lo):bisect.bisect_right(want_t, hi)])

    checkpoints: deque = deque(maxlen=race_candidates)        # (message index, state before it)
    i, g = 0, 0
    n = len(msgs)
    while i < n or g < len(groups):
        if g < len(groups) and (i >= n or groups[g][0]["t"] < msgs[i][1]):
            grp, kt = groups[g], groups[g][0]["t"]
            g += 1
            cands = [(j, st) for j, st in checkpoints if msgs[j][1] >= kt - race_back_s] if want is not None else []
            k_lo, k_hi = min(r["m"] for r in grp), max(r["m"] for r in grp)
            if not cands:                             # no search: the wall-time position must still fit the clocks
                if i > 0 and msgs[i - 1][2] > k_lo:
                    stats["keepalive_unplaceable"] += len(grp)
                for r in grp:
                    inject(r)
                continue
            j0, st0 = cands[0]
            end_state = state()
            span_lo = msgs[j0][1]
            target = want(span_lo, kt)

            def admissible(mode: str, jj) -> bool:
                if mode == "wall":
                    return i == 0 or msgs[i - 1][2] <= k_lo
                return msgs[jj][2] <= k_lo and (jj + 1 >= n or msgs[jj + 1][2] >= k_hi)
            options = [o for o in [("wall", None)] + [(mode, j) for j, _ in reversed(cands)
                                                      for mode in ("inside", "before")] if admissible(*o)]
            stats["keepalive_placements_rejected_by_clock"] += 1 + 2 * len(cands) - len(options)
            chosen = None
            for mode, jj in options:
                restore(st0)
                for j in range(j0, i):
                    if mode == "before" and j == jj:
                        for r in grp:
                            inject(r)
                    if mode == "inside" and j == jj:
                        hooks.update({leg_tok[r["leg"]]: r for r in grp})
                    run(j)
                    for r in list(hooks.values()):        # the message never reached that leg's check
                        hooks.pop(leg_tok[r["leg"]])
                        inject(r)
                if mode == "wall":
                    for r in grp:
                        inject(r)
                produced = Counter(_canon(r) for r in rows[st0[3]:] if span_lo <= r["t"] <= kt)
                if produced == target:
                    chosen = mode
                    break
            if chosen is None:                        # never a successful fallback: counted as unplaceable
                restore(end_state)
                for r in grp:
                    inject(r)
                stats["keepalive_unplaceable"] += len(grp)
                if not stats["keepalive_placements_rejected_by_clock"]:
                    stats.pop("keepalive_placements_rejected_by_clock")
            elif chosen != "wall":
                stats["keepalive_race_placed_" + chosen] += len(grp)
            checkpoints.clear()
            continue
        if want is not None and g < len(groups) and msgs[i][1] >= groups[g][0]["t"] - race_back_s:
            checkpoints.append((i, state()))
        run(i)
        i += 1
    feed._throttled = real_throttled
    return rows


def spot_projection(module: Any, feed_name: str, msgs: list[tuple[Any, float, int]], throttle_ms: float) -> list[dict]:
    """Expected legacy rows of the BIN or CB spot feed from its raw messages."""
    rows: list[dict] = []
    cls = {"BIN": module.BinanceFeed, "CB": module.CoinbaseFeed}[feed_name]
    feed = cls(log=rows.append, throttle_ms=throttle_ms)
    for message, t, m in msgs:
        if not message or message in CONTROL_TEXT:
            continue
        try:
            feed._handle(message, t, m)
        except Exception as e:  # noqa: BLE001
            rows.append({"t": t, "ev": "parse_error", "feed": feed_name, "err": repr(e)[:160]})
    return rows


def compare_rows(expected: list[dict], actual: list[dict], limit: int = 5) -> dict:
    """Multiset comparison in the legacy serialisation; examples of rows missing from either side."""
    ce, ca = Counter(_canon(r) for r in expected), Counter(_canon(r) for r in actual)
    missing, extra = ce - ca, ca - ce
    return {"expected": sum(ce.values()), "actual": sum(ca.values()), "equal": not missing and not extra,
            "missing_from_actual": sum(missing.values()), "unexpected_in_actual": sum(extra.values()),
            "missing_examples": [json.loads(k) for k in list(missing)[:limit]],
            "unexpected_examples": [json.loads(k) for k in list(extra)[:limit]]}


if __name__ == "__main__":
    print(json.dumps(replay_session(sys.argv[1]).summary(), indent=1, default=str))
