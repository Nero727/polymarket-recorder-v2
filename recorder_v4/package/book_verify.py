"""book_verify.py -- recorder v4 revision 6, gate G10 "REST/WS sampled state agreement" (QMS #103 B1-B5, C1;
#103r1 R2).  Offline only; REST observations never restore or replace WS book state.

What is compared (frozen convention)
  * REST side: per logical poll, the FIRST attempt (by attempt number) whose response is complete, status 200,
    a JSON object naming exactly the requested asset and condition, with `bids` and `asks` lists of valid levels
    (finite Decimal price and size, size >= 0, no repeated numerical price within a side) and an integer `timestamp`.
    Selection never looks at agreement.  Zero-size levels are absent; empty lists are valid; missing lists are not.
  * WS side, per connection (primary `pm`, pilot backup `pmb`) and epoch, replayed independently in raw arrival
    (ordinal) order from that epoch's snapshot with every loss interval and the declared exclusion rule applied
    (raw_replay.BookReplay).  A candidate is the state of the requested asset after one complete `book` or
    `price_change` event dictionary (raw ordinal + event index); no sorting by venue time, no partial batches, no
    permutations, never the legacy BookState.
  * Alignment: a primary candidate has EXACTLY the REST venue timestamp, lies in the one epoch that covered the
    connection for the whole request/response (epoch recorded at request start == at response end, connected at
    both), and its holding interval (until the next event touching the asset, an invalidation or the epoch end)
    intersects [request_start - 5 s, response_end + 5 s] on the monotonic clock.  5 s is a declared convention, not
    a proved lag bound.  Same-timestamp states outside that window are reported as late, never used.
  * Equality: numerical Decimal price -> size maps per side, all levels, no rounding or tolerance.

Classes per selected poll and connection, in precedence order (exactly one):
  invalid_response (with sub-reason; wrong_identity FAILS) > uncomparable_* (epoch / timing) >
  loss_or_exclusion (the book was invalid inside the alignment window) > no_candidate > compatible > mismatch.
Diagnostic matches inside invalid intervals are reported, never promoted.

Gate: FAIL on a wrong identity, a ledger that does not close, an unaccounted lifecycle trigger, lost book evidence
or any comparable mismatch; INCOMPLETE (NA) when fewer than `min_windows` fully captured nominal windows exist or a
full window's asset misses the coverage floors (>= 95 % of scheduled periodic slots with an identity-valid
response, >= 90 % with a comparable valid primary comparison; failures, invalid intervals and no-candidate cases
stay in the denominators); PASS otherwise.  Thresholds are prospective operational floors, not a bound on missing
market events.

Revision 6b (QMS #104 P2a-c):
  * The expected periodic schedule is DERIVED for every series from its registration clock, period and recorded
    scheduling end (series_end, written at unregister and at shutdown), and reconciled one-to-one with the logical
    records (created / coalesced / refused); missing, extra or duplicated slots, duplicate poll ids, a series
    without an end, a subscribed asset without a series, and terminal attempt counts that disagree with the http
    records (also with zero records) are ledger failures.  Coverage denominators come from the derived schedule.
  * Every attempt is validated; a wrong identity in ANY attempt is fatal, whichever attempt is selected.
  * Skipped invalid evidence keeps its receipt time and only counts inside the same alignment window; holding states
    end at a recorded epoch end or, censored, at the epoch's last observed record (never beyond the capture).

usage: python book_verify.py <raw session dir> [--evidence FILE]
"""
from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import raw_replay as rr  # noqa: E402
import book_poller  # noqa: E402

ALIGN_NS = 5_000_000_000
LATER_TS_DIAG_MS = 50          # diagnostic only: equal states up to 50 ms AFTER the REST timestamp (never a class)
MIN_WINDOWS = 2
VALID_FLOOR = 0.95
COMPARABLE_FLOOR = 0.90
SAMPLE_AGREEMENTS = 50
INVALID_PREFIX = "invalid_"
UNCOMPARABLE_PREFIX = "uncomparable_"


def _dec(x: Any) -> Optional[Decimal]:
    if not isinstance(x, (str, int)) or isinstance(x, bool):
        return None
    try:
        d = Decimal(str(x))
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _side(levels: Any) -> tuple[Optional[dict], str]:
    if not isinstance(levels, list):
        return None, "missing_or_not_a_list"
    out: dict = {}
    for lv in levels:
        if not isinstance(lv, dict):
            return None, "level_not_an_object"
        p, s = _dec(lv.get("price")), _dec(lv.get("size"))
        if p is None or s is None:
            return None, "non_finite_or_missing_price_size"
        if s < 0:
            return None, "negative_size"
        if p in out:
            return None, "repeated_numerical_price"      # schema ambiguity: never overwritten or summed
        out[p] = s
    return {p: s for p, s in out.items() if s != 0}, ""


def parse_rest_book(obs: dict, cid: str, asset: str) -> tuple[str, str, Optional[dict]]:
    """(class, detail, book).  class: valid | invalid_transport | invalid_incomplete | invalid_http |
    invalid_malformed | invalid_schema_ambiguity | invalid_wrong_identity."""
    if obs.get("status") is None:
        return "invalid_transport", str(obs.get("error_type")), None
    if not obs.get("complete"):
        return "invalid_incomplete", str(obs.get("error_type")), None
    if obs.get("status") != 200:
        return "invalid_http", str(obs.get("status")), None
    try:
        d = json.loads(book_poller.body_bytes(obs))
    except ValueError:
        return "invalid_malformed", "body is not JSON", None
    if not isinstance(d, dict):
        return "invalid_malformed", "body is not an object", None
    if "asset_id" not in d or "market" not in d:
        return "invalid_malformed", "identity fields missing", None
    if str(d.get("asset_id")) != str(asset) or str(d.get("market")).lower() != str(cid).lower():
        return "invalid_wrong_identity", f"asset {d.get('asset_id')} market {d.get('market')}", None
    bids, why_b = _side(d.get("bids"))
    asks, why_a = _side(d.get("asks"))
    if bids is None or asks is None:
        why = why_b or why_a
        return ("invalid_schema_ambiguity" if why == "repeated_numerical_price" else "invalid_malformed"), why, None
    ts = d.get("timestamp")
    try:
        ts_i = int(str(ts))
    except (TypeError, ValueError):
        return "invalid_malformed", "timestamp", None
    return "valid", "", {"bids": bids, "asks": asks, "ts": ts_i, "hash": d.get("hash"),
                         "levels": [len(bids), len(asks)]}


def digest(bids: dict, asks: dict) -> str:
    def canon(m: dict) -> list:
        return [[str(p.normalize()), str(s.normalize())] for p, s in sorted(m.items())]
    return hashlib.sha256(json.dumps([canon(bids), canon(asks)]).encode()).hexdigest()[:16]


def diff_books(rest: dict, bids: dict, asks: dict, limit: int = 50) -> dict:
    """Every price/size difference per side with its depth (rank in the REST side's order, else the WS side's)."""
    out = {"count": 0, "examples": []}
    for side, ws, rev in (("bids", bids, True), ("asks", asks, False)):
        rs = rest[side]
        r_rank = {p: i for i, p in enumerate(sorted(rs, reverse=rev))}
        w_rank = {p: i for i, p in enumerate(sorted(ws, reverse=rev))}
        for p in sorted(set(rs) | set(ws), reverse=rev):
            a, b = rs.get(p), ws.get(p)
            if a != b:
                out["count"] += 1
                if len(out["examples"]) < limit:
                    out["examples"].append({"side": side, "price": str(p), "rest_size": None if a is None else str(a),
                                            "ws_size": None if b is None else str(b),
                                            "depth": r_rank.get(p, w_rank.get(p))})
    return out


class _ConnReplay:
    """One raw stream (pm or pmb) replayed in arrival order, collecting only what G10 needs."""

    def __init__(self, sd: Path, stream: str, wanted: dict, streams: Optional[dict] = None) -> None:
        self.stream, self.wanted = stream, wanted          # wanted: asset -> {ts: [rest entries]}
        self.wanted_ts = {a: sorted(m) for a, m in wanted.items()}
        self.later_equal: dict = defaultdict(list)          # poll_id -> [(ms after REST ts, o, idx, valid, start_m)]
        self.r = rr.BookReplay(rr.loss_intervals(sd, stream, streams), stream=stream)
        self.r.observer = self._observe
        self.r.skip_observer = self._skipped
        self.skipped: dict = defaultdict(lambda: defaultdict(list))   # key -> venue ts -> [receipt m] (not applied)
        self.epoch_last_m: dict = {}                       # (feed, epoch) -> m of its last observed record
        self.first_snap_m: dict = {}                       # (feed, epoch, asset) -> m of first VALID state
        self.first_book_m: dict = {}                       # (feed, epoch, asset) -> m of the epoch's first snapshot
        self.valid: dict = {}                              # key -> last known validity
        self.invalid: dict = defaultdict(list)             # key -> [[start_m, end_m|None]] after the first snapshot
        self.open_state: dict = {}                         # key -> index into self.cands of the state now holding
        self.cands: list = []                              # same-timestamp candidate states
        self.keys_by_feed: dict = defaultdict(set)
        self.epoch_end_m: dict = {}
        self.epoch_open_m: dict = {}
        self.states = Counter()
        self._env = None
        for e in (streams[stream] if streams is not None else rr.iter_envelopes(sd, stream)):
            self._step(e)
        for key in list(self.open_state):              # still holding at the end of the replay: end at the epoch's
            fe = key[:2]                                # recorded end, else (censored) at its last observed record
            i = self.open_state.get(key)
            if fe in self.epoch_end_m:
                self._close_state(key, self.epoch_end_m[fe])
            else:
                self._close_state(key, self.epoch_last_m.get(fe, self.cands[i]["start_m"]))
                self.cands[i]["censored_end"] = True
        for key, ivs in self.invalid.items():
            if ivs and ivs[-1][1] is None:
                ivs[-1][1] = self.epoch_end_m.get(key[:2], self.epoch_last_m.get(key[:2], ivs[-1][0]))

    def _close_state(self, key: tuple, m: int) -> None:
        i = self.open_state.pop(key, None)
        if i is not None:
            self.cands[i]["end_m"] = m

    def _observe(self, env: dict, idx: int, ev: dict, touched: set) -> None:
        ts = _dec(ev.get("timestamp"))
        ts_i = int(ts) if ts is not None and ts == ts.to_integral_value() else None
        for tok in touched:
            key = (env["f"], env["e"], tok)
            self.keys_by_feed[env["f"]].add(key)
            self.first_book_m.setdefault(key, env["m"])   # the first state of a key always comes from a book event
            self.states[self.stream] += 1
            self._close_state(key, env["m"])
            b = self.r.books[key]
            if ts_i is not None and self.wanted_ts.get(tok):             # diagnostic: REST ts lagging the state
                import bisect
                lst = self.wanted_ts[tok]
                lo = bisect.bisect_left(lst, ts_i - LATER_TS_DIAG_MS)
                hi = bisect.bisect_left(lst, ts_i)
                if hi > lo:
                    bids_d = {p: Decimal(v[1]) for p, v in b["bids"].items()}
                    asks_d = {p: Decimal(v[1]) for p, v in b["asks"].items()}
                    for rts in lst[lo:hi]:
                        for ent in self.wanted[tok][rts]:
                            if ent["book"]["bids"] == bids_d and ent["book"]["asks"] == asks_d:
                                self.later_equal[ent["poll_id"]].append((ts_i - rts, env["o"], idx, bool(b["valid"]),
                                                                         env["m"], env["f"], env["e"]))
            entries = self.wanted.get(tok, {}).get(ts_i) if ts_i is not None else None
            if not entries:
                continue
            bids = {p: Decimal(v[1]) for p, v in b["bids"].items()}
            asks = {p: Decimal(v[1]) for p, v in b["asks"].items()}
            c = {"feed": env["f"], "epoch": env["e"], "asset": tok, "o": env["o"], "event_index": idx,
                 "ts": ts_i, "start_m": env["m"], "end_m": None, "censored_end": False, "valid": bool(b["valid"]),
                 "digest": digest(bids, asks), "equal": {}, "diff": {}}
            for ent in entries:
                rb = ent["book"]
                same = rb["bids"] == bids and rb["asks"] == asks
                c["equal"][ent["poll_id"]] = same
                if not same:
                    c["diff"][ent["poll_id"]] = diff_books(rb, bids, asks)
            self.cands.append(c)
            self.open_state[key] = len(self.cands) - 1

    def _skipped(self, env: dict, idx: int, ev: dict, tokens: set) -> None:
        ts = _dec(ev.get("timestamp"))
        if ts is not None and ts == ts.to_integral_value():
            for tok in tokens:
                self.skipped[(env["f"], env["e"], tok)][int(ts)].append(env["m"])

    def _validity(self, keys, m: int) -> None:
        for key in keys:
            b = self.r.books.get(key)
            if b is None:
                continue
            v = bool(b["valid"])
            if v and key not in self.first_snap_m:
                self.first_snap_m[key] = m
            if key not in self.first_book_m:
                continue
            prev = self.valid.get(key)
            if prev is None and not v:                      # e.g. a provisional subscription snapshot
                self.invalid[key].append([m, None])
            elif prev is not None and prev != v:
                if not v:
                    self.invalid[key].append([m, None])
                elif self.invalid[key] and self.invalid[key][-1][1] is None:
                    self.invalid[key][-1][1] = m
            self.valid[key] = v

    def _step(self, e: dict) -> None:
        self._env = e
        k = e["k"]
        fe = (e["f"], e["e"])
        self.epoch_last_m[fe] = e["m"]
        if k in ("close", "reconnect"):
            if fe not in self.epoch_end_m:
                self.epoch_end_m[fe] = e["m"]
                for key in [x for x in self.open_state if x[:2] == fe]:
                    self._close_state(key, e["m"])
        elif k == "open":
            self.epoch_open_m.setdefault(fe, e["m"])
            for key in [x for x in self.open_state if x[0] == e["f"] and x[1] < e["e"]]:
                self._close_state(key, e["m"])
        n_inv = len(self.r.invalidations)
        self.r.apply_envelope(e)
        if len(self.r.invalidations) != n_inv:              # a loss invalidated every book of this stream
            keys = [x for s in self.keys_by_feed.values() for x in s]
            for key in keys:
                if key in self.open_state and not self.r.books[key]["valid"]:
                    self._close_state(key, e["m"])
        else:
            keys = self.keys_by_feed.get(e["f"], ())
        self._validity(list(keys), e["m"])


def _load_book_stream(sd: Path, streams: Optional[dict] = None) -> dict:
    polls, coalesced, refused, http = {}, [], [], defaultdict(list)
    series, summary, dropped, other = {}, None, [], Counter()
    for e in (streams["book"] if streams is not None else rr.iter_envelopes(sd, "book")):
        p = json.loads(e["p"]) if e["pt"] == "json" else None
        if not isinstance(p, dict):
            other["undecodable"] += 1
            continue
        if e["k"] == "http":
            http[p.get("poll_id")].append({**p, "_o": e["o"], "_t": e["t"]})
        elif e["k"] == "poll":
            ev = p.get("event")
            if ev == "created":
                if p["poll_id"] in polls and polls[p["poll_id"]]["created"] is not None:
                    other["duplicate_created"] += 1
                    continue
                polls.setdefault(p["poll_id"], {"created": None, "terminal": None})
                polls[p["poll_id"]].update({"created": p, "_t": e["t"]})
            elif ev == "terminal":
                q = polls.setdefault(p["poll_id"], {"created": None, "terminal": None})
                if q["terminal"] is not None:
                    other["duplicate_terminal"] += 1
                    continue
                q["terminal"] = p
            elif ev == "coalesced":
                coalesced.append(p)
            elif ev == "refused":
                refused.append(p)
            elif ev == "series_start":
                if (p["cid"], p["asset"]) in series:
                    other["duplicate_series_start"] += 1
                    continue
                series[(p["cid"], p["asset"])] = {**p, "_t": e["t"], "end_t": None, "end_m": None}
            elif ev == "series_end":
                s = series.get((p["cid"], p["asset"]))
                if s is None:
                    other["series_end_without_start"] += 1
                elif s["end_m"] is not None:
                    other["duplicate_series_end"] += 1
                else:
                    s["end_t"], s["end_m"] = e["t"], p.get("end_m")
            elif ev in ("trigger_dropped_shutdown", "trigger_dropped_unregistered"):
                dropped.append(p)
            else:
                other[ev] += 1
        elif e["k"] == "poll_summary":
            summary = p
    return {"polls": polls, "coalesced": coalesced, "refused": refused, "http": http, "series": series,
            "summary": summary, "dropped": dropped, "other": dict(other)}


def _wall(series: dict, cid: str, asset: str, m: int) -> Optional[float]:
    s = series.get((cid, asset))
    if s is None or m is None:
        return None
    return s["_t"] + (m - s["t0_m"]) / 1e9


def verify(session_dir: str | Path, stop_wall: Optional[float] = None, min_windows: int = MIN_WINDOWS,
           streams: Optional[dict] = None) -> dict:
    """`streams`: the session's envelopes already loaded by the caller (analyse_capture), so nothing is read twice."""
    sd = Path(session_dir)
    B = _load_book_stream(sd, streams)
    polls, http, series = B["polls"], B["http"], B["series"]
    problems: list = []

    # ---- ledger closure (B4)
    term_by_state = Counter(p["terminal"]["state"] for p in polls.values() if p["terminal"])
    no_terminal = sorted(pid for pid, p in polls.items() if p["terminal"] is None)
    no_created = sorted(pid for pid, p in polls.items() if p["created"] is None)
    summ = B["summary"]
    led = (summ or {}).get("ledger") or {}
    n_http = sum(len(v) for v in http.values())
    ledger = {"jobs_created": len(polls), "coalesced": len(B["coalesced"]), "refused": len(B["refused"]),
              "terminal_by_state": dict(term_by_state), "pending": len(no_terminal), "http_records": n_http,
              "summary_present": summ is not None, "summary": summ}
    if summ is None:
        problems.append("no poll_summary record (the poller did not shut down cleanly)")
    else:
        if led.get("created") != len(polls) + len(B["coalesced"]) + len(B["refused"]):
            problems.append("summary created != created + coalesced + refused records")
        for st in book_poller.TERMINAL_STATES:
            if led.get(st, 0) != term_by_state.get(st, 0):
                problems.append(f"summary {st} {led.get(st)} != records {term_by_state.get(st, 0)}")
        if not (led.get("attempts_started") == led.get("attempts_recorded") == n_http):
            problems.append(f"attempts started/recorded/in files {led.get('attempts_started')}/"
                            f"{led.get('attempts_recorded')}/{n_http}")
        if led.get("record_rejected"):
            problems.append(f"{led['record_rejected']} book records rejected by the sink (lost evidence)")
        if summ.get("pending") or not summ.get("closes"):
            problems.append("summary reports pending polls or an open ledger")
    for kind in ("duplicate_created", "duplicate_terminal", "duplicate_series_start", "duplicate_series_end",
                 "series_end_without_start"):
        if B["other"].get(kind):
            problems.append(f"{B['other'][kind]} records: {kind}")
    zero = [pid for pid, p in polls.items() if p["terminal"] and p["terminal"].get("attempts")
            and pid not in http]
    if zero:
        problems.append(f"{len(zero)} polls report attempts but have no http record")
    if no_terminal:
        problems.append(f"{len(no_terminal)} polls without a terminal record")
    if no_created:
        problems.append(f"{len(no_created)} terminal records without a created record")
    for pid, recs in http.items():
        p = polls.get(pid)
        nums = sorted(r.get("attempt") for r in recs)
        if p is None or p["terminal"] is None or nums != list(range(1, len(nums) + 1)) \
                or p["terminal"].get("attempts") != len(nums):
            problems.append(f"poll {pid}: attempts {nums} do not match its ledger")
    known = set(polls)
    for c in B["coalesced"]:
        if c.get("into") not in known:
            problems.append(f"coalesced poll {c.get('poll_id')} names unknown poll {c.get('into')}")

    # ---- derived periodic schedule, reconciled one-to-one (QMS #104 P2a)
    expected: dict = {}                        # (cid, asset) -> sorted slot list
    owners: dict = defaultdict(list)           # (cid, asset, slot) -> [owner poll id or None (refused)]
    for p in polls.values():
        c = p["created"] or {}
        if c.get("slot") is not None:
            owners[(c["cid"], c["asset"], c["slot"])].append(c["poll_id"])
    for c in B["coalesced"]:
        if c.get("slot") is not None:
            owners[(c["cid"], c["asset"], c["slot"])].append(c.get("into"))
    for c in B["refused"]:
        if c.get("slot") is not None:
            owners[(c["cid"], c["asset"], c["slot"])].append(None)
    sched = {"missing": [], "extra": [], "duplicate": []}
    for (cid, asset), s in series.items():
        if s.get("end_m") is None:
            problems.append(f"series {cid[:10]}/{asset[:8]} has no recorded scheduling end")
            continue
        per = int(float(s["period_s"]) * 1e9)
        n = (s["end_m"] - s["t0_m"]) // per + 1 if s["end_m"] >= s["t0_m"] else 0
        expected[(cid, asset)] = list(range(int(n)))
        for k in expected[(cid, asset)]:
            got = owners.get((cid, asset, k), [])
            if not got:
                sched["missing"].append((cid[:10], asset[:8], k))
            elif len(got) > 1:
                sched["duplicate"].append((cid[:10], asset[:8], k))
    for (cid, asset, k) in owners:
        if (cid, asset) not in expected or k not in expected[(cid, asset)]:
            if (cid, asset) in expected:
                sched["extra"].append((cid[:10], asset[:8], k))
    if sched["missing"]:
        problems.append(f"{len(sched['missing'])} expected periodic slots have no logical record")
    if sched["duplicate"]:
        problems.append(f"{len(sched['duplicate'])} periodic slots have more than one owner")
    if sched["extra"]:
        problems.append(f"{len(sched['extra'])} periodic slots lie outside the derived schedule")
    subscribed = set()
    for stream in ("pm", "pmb"):
        for e in (streams[stream] if streams is not None else rr.iter_envelopes(sd, stream)):
            if e["k"] == "sent":
                try:
                    subscribed.update(str(a) for a in (json.loads(e["p"]).get("assets_ids") or []))
                except (ValueError, AttributeError):
                    pass
    no_series = sorted(a for a in subscribed if a not in {k[1] for k in series})
    if no_series:
        problems.append(f"{len(no_series)} subscribed assets have no REST poll series")

    # ---- lifecycle triggers accounted (B4)
    reasons = defaultdict(set)                 # (cid, asset) -> {(reason, feed, epoch)}
    for p in polls.values():
        c = p["created"]
        if c:
            reasons[(c["cid"], c["asset"])].add((c["reason"], c.get("feed"), c.get("epoch")))
    for c in B["coalesced"]:
        reasons[(c["cid"], c["asset"])].add((c["reason"], c.get("feed"), c.get("epoch")))
    for d in B["dropped"]:
        reasons[(d["cid"], d["asset"])].add((d["reason"], d.get("feed"), d.get("epoch")))
    lifecycle = {"missing": []}
    slug_cid = {s["slug"]: s["cid"] for s in series.values()}
    feed_opens = defaultdict(set)
    for stream in ("pm", "pmb"):
        for e in (streams[stream] if streams is not None else rr.iter_envelopes(sd, stream)):
            if e["k"] == "open" and e["e"] > 1:
                slug = e["f"].split(":", 1)[1]
                if slug in slug_cid:
                    feed_opens[slug_cid[slug]].add((e["f"], e["e"]))
    for (cid, asset), s in series.items():
        rs = reasons[(cid, asset)]
        if not any(r[0] == "registration" for r in rs):
            lifecycle["missing"].append(f"{cid[:10]}/{asset[:8]} registration")
        stop = stop_wall if stop_wall is not None else float("inf")
        if s["end_ts"] <= stop and s["_t"] < s["end_ts"] and not any(r[0] == "window_end" for r in rs):
            lifecycle["missing"].append(f"{cid[:10]}/{asset[:8]} window_end")
        for f, ep in sorted(feed_opens.get(cid, ())):
            if not any(r[0] == "reconnect" and r[1] == f and r[2] == ep for r in rs):
                lifecycle["missing"].append(f"{cid[:10]}/{asset[:8]} reconnect {f} epoch {ep}")
    if lifecycle["missing"]:
        problems.append(f"{len(lifecycle['missing'])} lifecycle triggers unaccounted")

    # ---- REST selection (A3, B3): first identity-valid attempt, independent of agreement
    sel: dict = {}
    poll_class: dict = {}
    identity_failures: list = []               # (poll id, attempt): fatal whichever attempt is selected (P2b)
    for pid, p in polls.items():
        c = p["created"]
        if c is None:
            continue
        cls_seen = []
        for r in sorted(http.get(pid, []), key=lambda r: r["attempt"]):
            cls, detail, book = parse_rest_book(r, c["cid"], c["asset"])
            cls_seen.append(cls)
            if cls == "invalid_wrong_identity":
                identity_failures.append({"poll_id": pid, "attempt": r["attempt"], "record_o": r["_o"],
                                          "detail": detail})
            if cls == "valid" and pid not in sel:
                sel[pid] = {"poll_id": pid, "cid": c["cid"], "asset": c["asset"], "book": book,
                            "m_req": r.get("m_req"), "m_resp": r.get("m_resp"), "epochs_req": r.get("epochs_req") or {},
                            "epochs_resp": r.get("epochs_resp") or {}, "attempt": r["attempt"], "record_o": r["_o"],
                            "slot": p["terminal"].get("slot") if p["terminal"] else c.get("slot")}
        if pid not in sel:
            if "invalid_wrong_identity" in cls_seen:
                poll_class[pid] = "invalid_wrong_identity"
            elif cls_seen:
                poll_class[pid] = cls_seen[-1]
            else:
                poll_class[pid] = "invalid_no_attempt_" + str((p["terminal"] or {}).get("state"))
    wanted: dict = defaultdict(lambda: defaultdict(list))
    for s in sel.values():
        wanted[s["asset"]][s["book"]["ts"]].append(s)

    # ---- WS replay per connection stream (B1)
    conns = {st: _ConnReplay(sd, st, wanted, streams) for st in ("pm", "pmb")}
    cands_by = defaultdict(list)                 # (feed, epoch, asset) -> candidates
    for st, cr in conns.items():
        for c in cr.cands:
            cands_by[(c["feed"], c["epoch"], c["asset"])].append(c)

    def later(s: dict, feed: str, epoch: int, cr: _ConnReplay, lo: int, hi: int) -> list:
        """Diagnostic only (never changes a class): valid same-epoch states whose venue ts is 1..50 ms AFTER the
        REST ts, received inside the alignment window, that equal the REST book at full depth."""
        return [{"ms_after_rest_ts": d, "o": o, "event_index": i}
                for d, o, i, v, m, f, e in cr.later_equal.get(s["poll_id"], [])
                if v and f == feed and e == epoch and lo <= m <= hi][:5]

    def classify(s: dict, feed: str, cr: _ConnReplay) -> dict:
        er, es = s["epochs_req"].get(feed), s["epochs_resp"].get(feed)
        if er is None or es is None:
            return {"class": "uncomparable_no_connection"}
        if er.get("e") != es.get("e") or not er.get("connected") or not es.get("connected"):
            return {"class": "uncomparable_epoch", "epochs": [er, es]}
        key = (feed, er["e"], s["asset"])
        lo, hi = s["m_req"] - ALIGN_NS, s["m_resp"] + ALIGN_NS
        fs = cr.first_book_m.get(key)
        if fs is None or fs > hi:
            return {"class": "uncomparable_no_epoch_snapshot"}
        same_ts = [c for c in cands_by.get(key, []) if s["poll_id"] in c["equal"]]
        inside = [c for c in same_ts if c["start_m"] <= hi and c["end_m"] is not None and c["end_m"] >= lo]
        late = len(same_ts) - len(inside)
        valid = [c for c in inside if c["valid"]]
        ids = [{"o": c["o"], "event_index": c["event_index"], "valid": c["valid"], "digest": c["digest"],
                "equal": c["equal"][s["poll_id"]]} for c in inside]
        base = {"feed": feed, "epoch": er["e"], "candidates": ids, "late_candidates": late,
                "distinct_candidate_states": len({c["digest"] for c in inside})}
        invalid_overlap = any(a <= hi and b is not None and b >= lo for a, b in cr.invalid.get(key, []))
        base["invalid_interval_in_window"] = invalid_overlap
        base["diagnostic_matches_inside_invalid"] = sum(1 for c in inside if not c["valid"] and c["equal"][s["poll_id"]])
        # Precedence applied to the same-timestamp evidence (SPEC rev6): loss_or_exclusion when a same-timestamp
        # candidate is invalid, when an event with exactly the REST timestamp was NOT applied because the book was
        # invalid, or when there is no valid candidate while the book was invalid inside the window (a recorded loss
        # leaves no events to inspect).  A mismatch of valid exact-timestamp candidates is never excused by an
        # unrelated invalid interval elsewhere in the +-5 s window.
        skipped_same_ts = any(lo <= m <= hi for m in cr.skipped.get(key, {}).get(s["book"]["ts"], ()))
        base["same_ts_event_skipped_while_invalid"] = skipped_same_ts
        base["censored_candidates"] = sum(1 for c in inside if c.get("censored_end"))
        base["ambiguous_valid_and_invalid"] = bool(inside) and 0 < len(valid) < len(inside)
        if (inside and len(valid) < len(inside)) or skipped_same_ts:
            return {"class": "loss_or_exclusion", **base}
        if not valid:
            return {"class": "loss_or_exclusion" if invalid_overlap else "no_candidate", **base}
        matching = [c for c in valid if c["equal"][s["poll_id"]]]
        if matching:
            return {"class": "compatible", "matching_states": len(matching),
                    "distinct_matching_states": len({c["digest"] for c in matching}), **base}
        return {"class": "mismatch", "differences": [c["diff"].get(s["poll_id"]) for c in valid],
                "diagnostic_equal_at_later_ts": later(s, feed, er["e"], cr, lo, hi), **base}

    feeds_of = defaultdict(lambda: {"pm": [], "pmb": []})
    for s in series.values():
        feeds_of[s["cid"]]["pm"].append("PM:" + s["slug"])
        feeds_of[s["cid"]]["pmb"].append("PMB:" + s["slug"])
    results: dict = {}
    counts = {"pm": Counter(), "pmb": Counter()}
    mismatches, agreements = [], []
    for pid, p in sorted(polls.items()):
        if p["created"] is None:
            continue
        res = {}
        for st in ("pm", "pmb"):
            feed = feeds_of[p["created"]["cid"]][st][0] if feeds_of[p["created"]["cid"]][st] else None
            if pid not in sel:
                r = {"class": poll_class[pid]}
            else:
                r = classify(sel[pid], feed, conns[st])
            res[st] = r
            counts[st][r["class"]] += 1
            if r["class"] == "mismatch":
                mismatches.append({"poll_id": pid, "stream": st, "record_o": sel[pid]["record_o"],
                                   "cid": sel[pid]["cid"], "asset": sel[pid]["asset"], "rest_ts": sel[pid]["book"]["ts"],
                                   **r})
            elif r["class"] == "compatible" and st == "pm" and len(agreements) < SAMPLE_AGREEMENTS:
                agreements.append({"poll_id": pid, "record_o": sel[pid]["record_o"], "rest_ts": sel[pid]["book"]["ts"],
                                   "levels": sel[pid]["book"]["levels"], **r})
        results[pid] = res
    backup_present = bool(streams["pmb"]) if streams is not None else any(True for _ in rr.iter_envelopes(sd, "pmb"))
    if not backup_present:
        counts.pop("pmb")

    # ---- coverage per fully captured nominal window (B4)
    windows = {}
    for (cid, asset), s in series.items():
        end_t = s["end_t"] if s["end_t"] is not None else stop_wall
        full = s["_t"] <= s["window_ts"] and end_t is not None and end_t >= s["end_ts"]
        w = windows.setdefault(cid, {"slug": s["slug"], "window_ts": s["window_ts"], "end_ts": s["end_ts"],
                                     "full": full, "assets": {}})
        w["full"] = w["full"] and full
        n = valid_n = comp_n = 0
        cls = Counter()
        boundary_404 = 0
        per_ns = int(float(s["period_s"]) * 1e9)
        for k in expected.get((cid, asset), []):                     # denominators from the derived schedule
            due_w = _wall(series, cid, asset, s["t0_m"] + k * per_ns)
            if due_w is None or not (s["window_ts"] <= due_w < s["end_ts"]):
                continue
            n += 1
            got = owners.get((cid, asset, k), [])
            owner = got[0] if len(got) == 1 else None
            if not got:
                cls["missing"] += 1
                continue
            if owner is None:
                cls["refused" if len(got) == 1 else "duplicate"] += 1
                continue
            if owner in sel:
                valid_n += 1
            r = (results.get(owner) or {}).get("pm", {"class": "missing"})
            cls[r["class"]] += 1
            if r["class"] in ("compatible", "mismatch"):
                comp_n += 1
            if r["class"] == "invalid_http" and abs(due_w - s["end_ts"]) <= 60:
                boundary_404 += 1
        w["assets"][asset] = {"slots": n, "identity_valid": valid_n, "comparable_primary": comp_n,
                              "valid_fraction": round(valid_n / n, 4) if n else None,
                              "comparable_fraction": round(comp_n / n, 4) if n else None,
                              "classes": dict(cls), "boundary_http_errors": boundary_404}
    full = {cid: w for cid, w in windows.items() if w["full"]}
    short = []
    for cid, w in full.items():
        for asset, a in w["assets"].items():
            if not a["slots"] or a["valid_fraction"] < VALID_FLOOR or a["comparable_fraction"] < COMPARABLE_FLOOR:
                short.append(f"{w['slug']}/{asset[:8]}: valid {a['valid_fraction']} comparable {a['comparable_fraction']}")
    explained_later = sum(1 for m in mismatches if m.get("diagnostic_equal_at_later_ts"))
    wrong_identity = len({f["poll_id"] for f in identity_failures})
    n_mismatch = len(mismatches)
    if wrong_identity:
        problems.append(f"{wrong_identity} polls answered with a wrong identity")
    if n_mismatch:
        problems.append(f"{n_mismatch} comparable unexplained mismatches")
    if problems:
        result = False
    elif len(full) < min_windows or short:
        result = None
    else:
        result = True
    return {"result": result, "problems": problems, "ledger": ledger, "lifecycle": lifecycle,
            "schedule": {"series": len(series), "expected_slots": sum(len(v) for v in expected.values()),
                         "missing": sched["missing"][:20], "missing_count": len(sched["missing"]),
                         "duplicate": sched["duplicate"][:20], "extra": sched["extra"][:20],
                         "subscribed_assets_without_series": no_series},
            "identity_failures": identity_failures,
            "classes": {k: dict(v) for k, v in counts.items()},
            "windows": windows, "full_windows": len(full), "min_full_windows": min_windows,
            "coverage_shortfalls": short, "floors": {"identity_valid": VALID_FLOOR, "comparable_primary": COMPARABLE_FLOOR},
            "replay_states": {st: dict(cr.states) for st, cr in conns.items()},
            "candidates_seen": {st: len(cr.cands) for st, cr in conns.items()},
            "mismatches": mismatches, "agreement_sample": agreements,
            "mismatches_equal_to_a_state_up_to_50ms_after_the_rest_ts": explained_later,
            "convention": {"alignment_s": ALIGN_NS / 1e9, "clock": "monotonic_ns (envelope m == REST m_req/m_resp)",
                           "selection": "first identity-valid attempt per poll, independent of agreement",
                           "rest_restores_validity": False},
            "per_poll": {str(k): v for k, v in results.items()}}


def main(argv: list[str]) -> int:
    sd = Path(argv[0])
    stop = None
    try:
        stop = json.loads((sd / "session_manifest.json").read_text(encoding="utf-8")).get("stopped_wall")
    except (OSError, ValueError):
        pass
    res = verify(sd, stop_wall=stop)
    if "--evidence" in argv:
        Path(argv[argv.index("--evidence") + 1]).write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    res.pop("per_poll")
    print(json.dumps(res, indent=1, default=str))
    return {True: 0, False: 1}.get(res["result"], 2)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
