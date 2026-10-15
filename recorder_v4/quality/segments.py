"""segments.py -- recorder v4 research-quality pipeline, part 1 (QMS #112 R1-R3; revised for QMS #113 B1-B7, C1-C2).

Validated book segments and per-asset-window exposure from a view of one raw v4 session.  The pinned replay rules
(raw_replay.BookReplay) are used unchanged; this tool only observes them.

Segment (R2)
  A half-open interval [start, end) keyed by (session, feed, epoch, asset) during which the asset's rebuilt book is
  valid under the replay rule (anchored on a trusted snapshot; the venue's best bid/ask agrees after every message
  where supplied; not crossed; not a provisional subscription snapshot).  "Valid" is best-field agreement where the
  venue supplies best fields; it does not prove full-depth correctness.
  Positions: (o, i) = the state after event i of envelope o; i = -1 is before the envelope's first event, i = None
  after its last.  Both ends carry receive wall time t and monotonic ns m.  A segment ends
    - when the book becomes invalid: the replay's exclusion reason, 'snapshot_untrusted' (a snapshot inside a loss
      interval), 'snapshot_invalid' (crossed or malformed snapshot), 'loss: <why> ...' (a declared loss or an
      undeclared ordinal gap; every book) or 'invalidated: <bad message> ...' (its epoch's books);
    - at a snapshot rebase (a valid book receives a new snapshot): 'rebase', and the next segment starts there.
      rebase_levels_differing counts the price levels whose size the new snapshot changed against the rebuilt book
      (0: the snapshot agreed at full depth; this does not prove the intervening states);
    - at the recorded end of its epoch (close / reconnect record): 'epoch_end'; or at the next recorded open of the
      same feed when the old epoch has no end record: 'superseded_by_epoch_<n>' (B3);
    - at the end of the view: 'end_of_view' (censored).
  A loss ends a segment at the PM envelope that detects it.  Its onset is bounded below by the segment's connection's
  last captured message before the loss (B2): a connection's callbacks stamp t/m and take the ordinal one message at
  a time, so a lost message of that connection was received after it.  [onset bound, detection) is unknown, not
  admitted (loss_onset_lower).
  Derived stretches (`stretch`): adjacent segments of one asset-epoch joined only across rebases whose snapshot
  agreed at full depth; every primitive boundary is kept.

Exposure (R2, R3; B1, B5, B6)
  Every expected window has two legs (UP, DN).  A leg's nominal cohort is the fixed 900 s; when the window is inside
  the view its [w, w+900) is mapped to monotonic ns (mapped_elapsed_ns) and split, without overlap, into
    valid        inside a segment of an asset-epoch that is not quarantined,
    quarantined  inside a segment of a quarantined asset-epoch (R3: the whole asset-epoch; kept apart from validity),
    excluded     an epoch of the market's feed is open but the asset's book is not valid (by reason),
    unknown      no epoch open, or a loss onset bracket (by reason).
  The four parts sum to mapped_elapsed_ns exactly.  A leg that cannot be mapped (missing market or identities,
  window not inside the view) is unknown for its whole nominal 900 s.
  Research admission is separate (B5): admitted = valid only for a QUALIFIED window, i.e. market identities valid,
  inside the view, no clock step, complete inventory for its hours, its own poll ledger closed (R1, C1: legal
  terminal states with consistent attempts and identities, every slot and coalesced record resolving to a closed
  poll), covered by G10 evidence bound to this view's input files (full window, floors met) and named by no evidence
  of unresolved provenance (C2), no epoch overlap, and a run without failure.  Only bound evidence quarantines.
  Unqualified windows report their valid time as valid_unqualified with the reasons.

View (R1, B4)
  All chunk files of one session directory (the caller places whole hour chunks around the day as context).
  Pass 1 binds and checks the inventory: every manifest matches the session (session, build, envelope, file name);
  every chunk matches its manifest (gz and raw sha256, line count, first and last ordinal, strictly increasing
  ordinals, every line carrying this session's envelope prefix); no global ordinal appears twice; every required
  stream has every hour of the view with contiguous parts; orphan and unresolved (.failed / .recovered / .part)
  artifacts are listed and disqualify the hours they belong to.  Global ordinal gaps count as losses only inside the
  ordinal range every stream covers (the clipped loss rule in view_losses).
  Pass 2 replays the pm chunks in ordinal order.

Run status (B7): an invariant violation, an impossible interval, overlapping pieces or an exposure that does not
close makes the run FAILED (exit code 2); no window of a failed run is qualified.

Usage:  python segments.py PACKAGE_DIR VIEW_SESSION_DIR REGISTRY_JSON OUT_PREFIX [--g10-evidence FILE ...] [--day D]
Writes OUT_PREFIX.json (inputs, inventory, losses, epochs, clock, exposure, status) and
OUT_PREFIX.segments.jsonl.gz (one segment per line; deterministic bytes).
"""
from __future__ import annotations

import argparse
import bisect
import datetime as dt
import glob
import gzip
import hashlib
import json
import os
import re
import sys
import zlib
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
from typing import Iterable, Iterator, Optional

RULE_VERSION = "segments/3 (QMS #113 revision 2)"
WINDOW_S = 900
NOMINAL_NS = WINDOW_S * 10 ** 9
PREFETCH_S = 180          # a window's connection opens about 2 minutes before its start
LINGER_S = 30             # and closes 8-17 s after its end
OFFSET_SAMPLE_NS = 1_000_000_000
INVARIANT_EVERY = 20_000
CLOCK_STEP_S = 0.002      # flag |change of (t - m)| above 2 ms plus 500 ppm of the elapsed time between samples
CLOCK_SLEW = 0.0005
LEGS = ("UP", "DN")
CHUNK_RE = re.compile(r"^(?P<st>[a-z]+)_(?P<s>.+)_(?P<h>\d{10})_(?P<p>\d{3})\.jsonl\.gz$")


# ---------------------------------------------------------------- interval arithmetic (half-open, integer ns)
def union(iv: Iterable[tuple[int, int]]) -> list[tuple[int, int]]:
    out: list[list[int]] = []
    for a, b in sorted(x for x in iv if x[1] > x[0]):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [(a, b) for a, b in out]


def clip(iv: list[tuple[int, int]], lo: int, hi: int) -> list[tuple[int, int]]:
    return [(max(a, lo), min(b, hi)) for a, b in iv if min(b, hi) > max(a, lo)]


def minus(iv: list[tuple[int, int]], cut: list[tuple[int, int]]) -> list[tuple[int, int]]:
    out = []
    for a, b in iv:
        pieces = [(a, b)]
        for c, d in cut:
            nxt = []
            for x, y in pieces:
                if d <= x or c >= y:
                    nxt.append((x, y))
                    continue
                if c > x:
                    nxt.append((x, c))
                if d < y:
                    nxt.append((d, y))
            pieces = nxt
        out.extend(pieces)
    return out


def total_ns(iv: list[tuple[int, int]]) -> int:
    return sum(b - a for a, b in iv)


def secs(ns: int) -> float:
    return round(ns / 1e9, 6)


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for blk in iter(lambda: f.read(1 << 20), b""):
            h.update(blk)
    return h.hexdigest()


def hour_start(h: str) -> int:
    return int(dt.datetime.strptime(h, "%Y%m%d%H").replace(tzinfo=dt.timezone.utc).timestamp())


# ---------------------------------------------------------------- pass 1: inventory and chunk checks (R1, B4)
def read_manifests(sd: Path, sm: dict) -> tuple[list[dict], dict]:
    """Bound manifests of ordinary chunks, plus the inventory of everything else in the directory."""
    session, build = sm.get("raw_session"), sm.get("build")
    names = sorted(os.listdir(sd))
    unresolved = [n for n in names if ".failed." in n or ".recovered." in n or n.endswith(".part")]
    mans, gz_named = [], set()
    for n in names:
        if not n.endswith(".manifest.json") or n == "session_manifest.json" or n in unresolved:
            continue
        mp = sd / n
        m = json.load(open(mp, encoding="utf-8"))
        cm = CHUNK_RE.match(str(m.get("gz")))
        bad = []
        if not cm or n != m["gz"].replace(".jsonl.gz", ".manifest.json"):
            bad.append("file name")
        else:
            if cm["st"] != m.get("stream") or cm["s"] != session or cm["h"] != str(m.get("hour")) \
                    or int(cm["p"]) != int(m.get("part", -1)):
                bad.append("name fields")
        if m.get("session") != session:
            bad.append("session")
        if m.get("build") != build:
            bad.append("build")
        if m.get("envelope") != "raw1":
            bad.append("envelope")
        if bad:
            raise SystemExit(f"STOP: {n} is not bound to session {session} / build {build}: {bad}")
        if not (sd / m["gz"]).is_file():
            raise SystemExit(f"STOP: {n} names {m['gz']}, which is missing")
        m["_path"] = str(sd / m["gz"])
        m["_manifest"] = n
        m["_manifest_sha256"] = sha(mp)
        mans.append(m)
        gz_named.add(m["gz"])
    orphans = [n for n in names if n.endswith(".jsonl.gz") and n not in gz_named and n not in unresolved]
    return mans, {"unresolved": unresolved, "orphans": orphans}


def _ordinal(line: bytes) -> int:
    j = line.index(b',"o":') + 5
    k = line.index(b",", j)
    return int(line[j:k])


def scan_chunk(m: dict, prefix: bytes, keep: str) -> tuple[list[list[int]], list[dict]]:
    """Hash the gz and the raw text, count lines, check ordinals and the envelope prefix; returns ordinal runs and the
    kept envelopes (ctrl: status records; book: all)."""
    h_gz, h_raw = hashlib.sha256(), hashlib.sha256()
    dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
    runs: list[list[int]] = []
    kept: list[dict] = []
    rest, n, last, first = b"", 0, -1, None

    def lines_of(data: bytes) -> None:
        nonlocal rest, n, last, first
        h_raw.update(data)
        parts = (rest + data).split(b"\n")
        rest = parts.pop()
        for ln in parts:
            if not ln.startswith(prefix):
                raise SystemExit(f"STOP: {m['gz']}: a line is not an envelope of this session/build/stream")
            o = _ordinal(ln)
            if o <= last:
                raise SystemExit(f"STOP: {m['gz']}: ordinal {o} after {last}")
            if first is None:
                first = o
            if runs and o == runs[-1][1] + 1:
                runs[-1][1] = o
            else:
                runs.append([o, o])
            last = o
            n += 1
            if keep:
                e = json.loads(ln)
                if keep == "book" or e["k"] == "status":
                    kept.append(e)

    try:
        with open(m["_path"], "rb") as f:
            for blk in iter(lambda: f.read(1 << 20), b""):
                h_gz.update(blk)
                while blk:                          # gzip members one after another
                    lines_of(dec.decompress(blk))
                    blk = b""
                    if dec.eof:
                        blk = dec.unused_data
                        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        lines_of(dec.flush())
    except (zlib.error, ValueError) as e:
        raise SystemExit(f"STOP: {m['gz']} cannot be read: {type(e).__name__}: {e}")
    if rest:
        raise SystemExit(f"STOP: {m['gz']}: unterminated last line")
    bad = []
    if h_gz.hexdigest() != m["gz_sha256"]:
        bad.append("gz_sha256")
    if h_raw.hexdigest() != m["raw_sha256"]:
        bad.append("raw_sha256")
    if n != m["raw_lines"]:
        bad.append(f"lines {n} != {m['raw_lines']}")
    if (first, last) != (m["first_ordinal"], m["last_ordinal"]):
        bad.append(f"ordinals {first}..{last} != {m['first_ordinal']}..{m['last_ordinal']}")
    if m.get("status") != "complete":
        bad.append(f"status {m.get('status')}")
    if bad:
        raise SystemExit(f"STOP: {m['gz']} does not match its manifest: {bad}")
    return runs, kept


def required_streams(rc, sm: dict) -> list[str]:
    return [s for s in rc.STREAMS if s != "pmb" or sm.get("pm_backup_pilot")]


def scan_view(sd: Path, sm: dict, required: list[str]) -> dict:
    mans, inv = read_manifests(sd, sm)
    by: dict[str, list[dict]] = defaultdict(list)
    for m in mans:
        by[m["stream"]].append(m)
    runs: list[list[int]] = []
    ctrl, book, files = [], [], []
    for s, ms in sorted(by.items()):
        ms.sort(key=lambda x: x["first_ordinal"])
        for a, b in zip(ms, ms[1:]):
            if b["first_ordinal"] <= a["last_ordinal"]:
                raise SystemExit(f"STOP: {s}: chunk ordinal ranges overlap ({a['gz']}, {b['gz']})")
        prefix = ('{"v":"raw1","b":"%s","s":"%s","st":"%s",' % (sm["build"], sm["raw_session"], s)).encode()
        for m in ms:
            r, k = scan_chunk(m, prefix, "ctrl" if s == "ctrl" else ("book" if s == "book" else ""))
            runs.extend(r)
            (ctrl if s == "ctrl" else book).extend(k)
            files.append({"gz": m["gz"], "gz_sha256": m["gz_sha256"], "raw_sha256": m["raw_sha256"],
                          "manifest": m["_manifest"], "manifest_sha256": m["_manifest_sha256"], "stream": s,
                          "first_ordinal": m["first_ordinal"], "last_ordinal": m["last_ordinal"],
                          "lines": m["raw_lines"]})
    runs.sort()
    prev_hi = -1
    for a, b in runs:                               # no ordinal may appear in two streams (B4)
        if a <= prev_hi:
            raise SystemExit(f"STOP: global ordinal {a} appears more than once")
        prev_hi = b
    hours = sorted({m["hour"] for m in mans})
    all_hours = []
    if hours:
        h = hour_start(hours[0])
        while h <= hour_start(hours[-1]):
            all_hours.append(dt.datetime.fromtimestamp(h, dt.timezone.utc).strftime("%Y%m%d%H"))
            h += 3600
    missing_streams = [s for s in required if s not in by]
    missing_hours: dict = {}
    for s in required:
        have = defaultdict(list)
        for m in by.get(s, []):
            have[m["hour"]].append(int(m["part"]))
        gaps = [h for h in all_hours if h not in have]
        gaps += [h for h, ps in have.items() if sorted(ps) != list(range(1, len(ps) + 1))]
        if gaps:
            missing_hours[s] = sorted(set(gaps))
    bad_hours = set()
    for n in inv["unresolved"] + inv["orphans"]:
        mh = re.search(r"_(\d{10})_\d{3}", n)
        bad_hours.add(mh.group(1) if mh else "*")
    for hs in missing_hours.values():
        bad_hours.update(hs)
    present = [v for s, v in by.items()]
    rng = {"o_lo": max(min(x["first_ordinal"] for x in v) for v in present),
           "o_hi": min(max(x["last_ordinal"] for x in v) for v in present),
           "t_lo": max(min(x["first_recv_wall"] for x in v) for v in present),
           "t_hi": min(max(x["last_recv_wall"] for x in v) for v in present),
           "streams": sorted(by), "hours": all_hours}
    inventory = {**inv, "required_streams": required, "missing_streams": missing_streams,
                 "missing_hours": missing_hours, "bad_hours": sorted(bad_hours),
                 "complete": not (missing_streams or missing_hours or inv["unresolved"] or inv["orphans"])}
    return {"files": files, "range": rng, "runs": runs, "ctrl": ctrl, "book": book, "by_stream": by,
            "inventory": inventory}


def view_losses(rr, scan: dict, stream: str = "pm") -> list[dict]:
    """raw_replay.loss_intervals, clipped to the covered ordinal range [o_lo, o_hi] (R1; QMS #113 (b)):
      - every declared pm loss record in the view is applied, as in the pinned rule;
      - undeclared gaps are the global ordinal gaps inside [o_lo, o_hi];
      - counts reconcile only when every declared loss record lies wholly inside the range and carries ordinal bounds,
        and the declared counts equal the missing count inside the range; then a declared interval of any stream
        explains the gaps it contains, otherwise only pm intervals do (the conservative branch of the pinned rule).
    On a view that starts at ordinal 1, with no record crossing the range and no time-only record, this is the pinned
    function's result."""
    lo, hi = scan["range"]["o_lo"], scan["range"]["o_hi"]
    recs = []
    for e in scan["ctrl"]:
        try:
            rec = json.loads(e["p"])
        except (ValueError, TypeError):
            continue
        if isinstance(rec, dict) and rec.get("event") in rr.LOSS_EVENTS:
            recs.append((e, rec))
    declared = [rr.loss_interval(rec, e["t"]) for e, rec in recs if rr.is_pm_loss(rec, stream)]
    gaps, prev, missing = [], lo - 1, 0
    for a, b in scan["runs"]:
        if b < lo or a > hi:
            continue
        a, b = max(a, lo), min(b, hi)
        if a > prev + 1:
            gaps.append((prev + 1, a - 1))
            missing += a - 1 - prev
        prev = max(prev, b)
    if prev < hi:
        gaps.append((prev + 1, hi))
        missing += hi - prev
    inside = all(rec.get("first_o") is not None and rec.get("last_o") is not None
                 and lo <= rec["first_o"] and rec["last_o"] <= hi for _, rec in recs)
    counts_close = inside and missing == sum(int(rec.get("count") or 0) for _, rec in recs)
    all_bounded = [(rec["first_o"], rec["last_o"]) for _, rec in recs if rec.get("first_o") is not None]
    pm_bounded = [(x["first_o"], x["last_o"]) for x in declared if x.get("first_o") is not None]
    covered = all_bounded if counts_close else pm_bounded
    out = list(declared)
    for a, b in gaps:
        if any(lo_ <= a and b <= hi_ for lo_, hi_ in covered):
            continue
        out.append({"first_o": a, "last_o": b, "first_t": None, "last_t": None, "why": "undeclared_ordinal_gap"})
    return out


# ---------------------------------------------------------------- pass 2: segmenter
def stream_envelopes(ms: list[dict]) -> Iterator[dict]:
    """One stream's chunks in ordinal order, line by line (pass 1 proved the order and the content)."""
    for m in sorted(ms, key=lambda x: x["first_ordinal"]):
        with gzip.open(m["_path"], "rt", encoding="utf-8") as fh:
            for line in fh:
                yield json.loads(line)


def _levels_differing(old: dict, new: dict) -> int:
    """Price levels whose size differs (present on one side only counts) between two {Decimal: (p_text, s_text)}."""
    n = 0
    for p in set(old) | set(new):
        a, b = old.get(p), new.get(p)
        if a is None or b is None or Decimal(a[1]) != Decimal(b[1]):
            n += 1
    return n


class Segmenter:
    """Drives raw_replay.BookReplay over pm envelopes in ordinal order and cuts validity into segments."""

    def __init__(self, rr, losses: list, session: str) -> None:
        self.r = rr.BookReplay(losses, stream="pm")
        self.r.observer = self._observe
        orig = self.r._apply_book

        def apply_book(env: dict, ev: dict) -> set:     # observes the pre-snapshot state; the rule is unchanged
            b = self.r.books.get((env["f"], env["e"], str(ev.get("asset_id"))))
            self._pre = (dict(b["bids"]), dict(b["asks"])) if b is not None and b["valid"] else None
            return orig(env, ev)

        self.r._apply_book = apply_book
        self._pre = None
        self._losses = list(losses)
        self._started_seen: set = set()
        self.session = session
        self.open: dict[tuple, dict] = {}          # (feed, epoch, asset) -> open segment
        self.segments: list[dict] = []
        self.epochs: dict[tuple, dict] = {}        # (feed, epoch) -> start/end in t and m
        self.ended: set = set()
        self.conn_last_msg: dict[tuple, tuple] = {}  # (feed, epoch) -> (o, t, m) of its last msg envelope
        self.after_end: Counter = Counter()        # feed -> msg envelopes of an epoch after its end
        self.superseded: list[dict] = []
        self._inv_seen = 0
        self._excl_seen = 0
        self._last: Optional[dict] = None
        self._n = 0
        self.offsets: list[tuple[int, float]] = []  # (m, t) samples for wall -> monotonic mapping
        self.counts = {"envelopes": 0, "events_after_epoch_end": 0, "invariant_checks": 0,
                       "invariant_violations": 0, "invariant_examples": []}

    @staticmethod
    def _at(env: dict, idx: Optional[int]) -> dict:
        return {"o": env["o"], "i": idx, "t": env["t"], "m": env["m"]}

    def _start(self, key: tuple, env: dict, idx: int, how: str) -> None:
        self.open[key] = {"session": self.session, "feed": key[0], "epoch": key[1], "asset": key[2],
                          "start": self._at(env, idx), "start_reason": how, "change_events": 0}

    def _close(self, key: tuple, env: dict, idx: Optional[int], why: str, **extra) -> None:
        seg = self.open.pop(key)
        seg["end"] = self._at(env, idx)
        seg["end_reason"] = why
        seg.update(extra)
        self.segments.append(seg)

    def _sweep_invalidations(self, env: dict) -> None:
        """Loss and bad-message invalidations happen at the start of an envelope, before any of its events.  The
        replay starts loss intervals in index order, one invalidation each; the reason names the loss as given."""
        new = self.r.invalidations[self._inv_seen:]
        self._inv_seen = len(self.r.invalidations)
        started = iter(sorted(self.r._started - self._started_seen))
        self._started_seen = set(self.r._started)
        for inv in new:
            if "feed" in inv:                       # a bad message invalidates only its own epoch
                for key in [k for k in self.open if (k[0], k[1]) == (inv["feed"], inv["epoch"])]:
                    self._close(key, env, -1, "invalidated: " + str(inv["why"]))
                continue
            i = next(started, None)
            x = self._losses[i] if i is not None and i < len(self._losses) else None
            why = (f"loss: {x.get('why')} from ordinal {x.get('first_o')} / t {x.get('first_t')}" if x
                   else "loss: " + str(inv["why"]))
            for key in list(self.open):
                seg = self.open[key]
                o, t, m = self.conn_last_msg.get((key[0], key[1]), (seg["start"]["o"], seg["start"]["t"],
                                                                    seg["start"]["m"]))
                if x is not None and x.get("first_o") is None and x.get("first_t") is not None:
                    m = min(m, int(round(env["m"] - (env["t"] - float(x["first_t"])) * 1e9)))   # time-only loss
                m = max(m, seg["start"]["m"])
                self._close(key, env, -1, why, loss_onset_lower={
                    "o": o, "t": t, "m": m, "rule": "last captured msg of this connection before the loss"})

    def _new_exclusion(self, env: dict, tok: str) -> Optional[str]:
        for x in self.r.exclusions[self._excl_seen:]:
            if (x["feed"], x["epoch"], x["token"], x["from_o"]) == (env["f"], env["e"], tok, env["o"]):
                return x["why"]
        return None

    def _observe(self, env: dict, idx: int, ev: dict, touched: set) -> None:
        self._sweep_invalidations(env)
        et = str(ev.get("event_type") or ev.get("type") or "")
        ended = (env["f"], env["e"]) in self.ended
        for tok in sorted(touched):
            key = (env["f"], env["e"], tok)
            b = self.r.books.get(key)
            valid = bool(b and b["valid"])
            if ended:
                self.counts["events_after_epoch_end"] += 1
                continue
            if key in self.open:
                if not valid:
                    why = self._new_exclusion(env, tok)
                    if why is None:
                        why = ("snapshot_untrusted" if not self.r._trusted(env["o"], env["t"]) else "snapshot_invalid"
                               ) if et == "book" else "invalid"
                    self._close(key, env, idx, why)
                elif et == "book":
                    diff = (_levels_differing(self._pre[0], b["bids"]) + _levels_differing(self._pre[1], b["asks"])
                            if self._pre is not None else None)
                    self._close(key, env, idx, "rebase", rebase_levels_differing=diff)
                    self._start(key, env, idx, "rebase")
                else:
                    self.open[key]["change_events"] += 1
            elif valid:
                self._start(key, env, idx, "snapshot")
        self._excl_seen = len(self.r.exclusions)

    def _check_invariant(self) -> None:
        """Every open segment is a valid book of a live epoch, and every valid book of a live epoch has one."""
        self.counts["invariant_checks"] += 1
        live_valid = {k for k, b in self.r.books.items() if b["valid"] and (k[0], k[1]) not in self.ended}
        diff = live_valid ^ set(self.open)
        if diff:
            self.counts["invariant_violations"] += 1
            if len(self.counts["invariant_examples"]) < 5:
                self.counts["invariant_examples"].append({"o": self._last["o"] if self._last else None,
                                                          "keys": sorted(map(list, diff))[:4]})

    def _end_epoch(self, key: tuple, env: dict, how: str, why: str) -> None:
        for sk in [x for x in self.open if (x[0], x[1]) == key]:
            self._close(sk, env, -1, why)
        ep = self.epochs.get(key)
        if ep is not None and ep["end_m"] is None:
            ep["end_t"], ep["end_m"], ep["end_how"] = env["t"], env["m"], how
        self.ended.add(key)

    def feed(self, env: dict) -> None:
        key = (env["f"], env["e"])
        k = env["k"]
        self.counts["envelopes"] += 1
        if k == "msg" and key in self.ended:
            self.after_end[env["f"]] += 1
        if k in ("open", "msg") and key not in self.ended and key not in self.epochs:
            for other in [x for x in self.epochs if x[0] == env["f"] and x not in self.ended]:
                self._end_epoch(other, env, "inferred_at_next_open", f"superseded_by_epoch_{env['e']}")   # B3
                self.superseded.append({"feed": env["f"], "epoch": other[1], "by_epoch": env["e"], "o": env["o"],
                                        "t": env["t"]})
            self.epochs[key] = {"start_t": env["t"], "start_m": env["m"], "start_how": k, "first_o": env["o"],
                                "end_t": None, "end_m": None, "end_how": None}
        if key in self.epochs:
            ep = self.epochs[key]
            ep["last_o"], ep["last_t"], ep["last_m"] = env["o"], env["t"], env["m"]
        if k in ("close", "reconnect"):
            self._end_epoch(key, env, k, "epoch_end")
        if k == "msg" and (not self.offsets or env["m"] - self.offsets[-1][0] >= OFFSET_SAMPLE_NS):
            self.offsets.append((env["m"], env["t"]))
        self.r.apply_envelope(env)
        self._sweep_invalidations(env)              # an invalidation in an envelope without book events
        self._excl_seen = len(self.r.exclusions)
        if k == "msg":
            self.conn_last_msg[key] = (env["o"], env["t"], env["m"])
        self._last = env
        self._n += 1
        if self._n % INVARIANT_EVERY == 0:
            self._check_invariant()
            # The replay's top-of-book history is unused here (read only by its in-stream loss retraction, which this
            # tool never triggers: it feeds no status envelopes) and grows with every change; trim it to bound memory.
            self.counts["top_changes_trimmed"] = self.counts.get("top_changes_trimmed", 0) + len(self.r.top_changes)
            self.r.top_changes.clear()

    def finish(self) -> None:
        if self._last is None:
            return
        self._check_invariant()
        for key in list(self.open):
            self._close(key, self._last, None, "end_of_view")
        for ep in self.epochs.values():             # no close record yet: open until the view ends (censored)
            if ep["end_m"] is None:
                ep["end_t"], ep["end_m"], ep["end_how"] = self._last["t"], self._last["m"], "end_of_view"
        by = defaultdict(list)                      # derived stretches (QMS #113 (c))
        for s in self.segments:
            by[(s["feed"], s["epoch"], s["asset"])].append(s)
        for key, v in by.items():
            v.sort(key=lambda s: (s["start"]["m"], s["start"]["o"], -1 if s["start"]["i"] is None else s["start"]["i"]))
            n, prev = 0, None
            for s in v:
                joined = (prev is not None and prev["end_reason"] == "rebase" and prev.get("rebase_levels_differing") == 0
                          and s["start_reason"] == "rebase" and prev["end"]["o"] == s["start"]["o"]
                          and prev["end"]["i"] == s["start"]["i"])
                if prev is not None and not joined:
                    n += 1
                s["stretch"] = f"{key[0]}|{key[1]}|{key[2]}|{n}"
                prev = s


# ---------------------------------------------------------------- clock mapping (B6)
class Clock:
    """Wall -> monotonic mapping from (m, t) samples of pm messages, with discontinuity detection.  The sampled offset
    spread is a diagnostic, not a bound on unsampled clock movement or on clock accuracy."""

    def __init__(self, offsets: list[tuple[int, float]]) -> None:
        self.s = sorted(offsets)
        self.steps = []
        for (m0, t0), (m1, t1) in zip(self.s, self.s[1:]):
            dm = (m1 - m0) / 1e9
            dd = (t1 - m1 / 1e9) - (t0 - m0 / 1e9)
            if t1 < t0 or abs(dd) > CLOCK_STEP_S + CLOCK_SLEW * dm:
                self.steps.append({"t_before": t0, "t_after": t1, "m_before": m0, "m_after": m1,
                                   "offset_change_s": round(dd, 6), "reversal": t1 < t0})
        self.by_t = sorted((t, m) for m, t in self.s)
        self.ts = [t for t, _ in self.by_t]

    def to_mono(self, b: float) -> Optional[int]:
        if not self.by_t or b < self.ts[0] - 60 or b > self.ts[-1] + 60:
            return None
        i = bisect.bisect_left(self.ts, b)
        j = min((j for j in (i - 1, i) if 0 <= j < len(self.by_t)), key=lambda j: abs(self.by_t[j][0] - b))
        t, m = self.by_t[j]
        return int(round(m + (b - t) * 1e9))

    def step_in(self, lo: float, hi: float) -> bool:
        return any(min(x["t_before"], x["t_after"]) <= hi and max(x["t_before"], x["t_after"]) >= lo
                   for x in self.steps)

    def summary(self) -> dict:
        d = [t - m / 1e9 for m, t in self.s]
        return {"samples": len(self.s), "steps": self.steps[:20], "step_count": len(self.steps),
                "sampled_offset_spread_us": round((max(d) - min(d)) * 1e6, 3) if d else None,
                "rule": f"step if |change of (t - m)| > {CLOCK_STEP_S} s + {CLOCK_SLEW} x elapsed, or t reverses"}


# ---------------------------------------------------------------- registry (B1)
def expected_windows(registry: dict, rng: dict, day: Optional[int] = None) -> list[dict]:
    """Every 900-s window of the UTC day (unix start `day`), else every window whose nominal start lies in the view's
    time range.  Each window has two legs; a missing, conflicting or malformed market leaves them without identity."""
    by_w: dict[int, list] = defaultdict(list)
    owners: dict[str, set] = defaultdict(set)
    for cid, m in (registry.get("markets") or {}).items():
        if m.get("window_ts") is None or m.get("span_min", 15) != 15:
            continue
        by_w[int(m["window_ts"])].append((cid, m))
        for a in m.get("assets") or []:
            owners[str(a.get("token_id") if isinstance(a, dict) else a)].add(cid)
    span = (range(day, day + 86400, WINDOW_S) if day is not None
            else range(-(-int(rng["t_lo"]) // WINDOW_S) * WINDOW_S, int(rng["t_hi"]), WINDOW_S))
    out = []
    for w in span:
        ms = by_w.get(w, [])
        row = {"window_ts": w, "slug": None, "cid": None, "market_status": "ok",
               "legs": [{"leg": g, "asset": None} for g in LEGS]}
        if not ms:
            row["market_status"] = "missing_market"
        elif len(ms) > 1:
            row["market_status"] = "registry_conflict: %d markets" % len(ms)
        else:
            cid, m = ms[0]
            assets = m.get("assets") or []
            legs = {a.get("leg"): str(a.get("token_id")) for a in assets if isinstance(a, dict)}
            toks = [str(a.get("token_id")) if isinstance(a, dict) else str(a) for a in assets]
            problems = []
            if len(assets) != 2 or set(legs) != set(LEGS) or len(set(toks)) != 2 or "None" in toks:
                problems.append("invalid_asset_pair")
            if m.get("slug") != f"btc-updown-15m-{w}" or m.get("condition_id", cid) != cid:
                problems.append("identity_mismatch")
            if any(owners[t] != {cid} for t in toks):
                problems.append("token_in_two_markets")
            row.update({"slug": m.get("slug"), "cid": cid})
            if problems:
                row["market_status"] = "; ".join(problems)
            else:
                row["legs"] = [{"leg": g, "asset": legs[g]} for g in LEGS]
        out.append(row)
    return out


# ---------------------------------------------------------------- per-window poll ledger closure (R1, B4, C1)
ATTEMPTED_STATES = ("completed", "completed_unavailable", "failed")   # reached only after a recorded attempt
INFO_EVENTS = ("retry_after_unparsed", "scheduler_error")      # informational; finish_error is kept separately
IDENTITY_EVENTS = ("created", "terminal", "coalesced", "refused", "series_start", "series_end",
                   "trigger_dropped_shutdown", "trigger_dropped_unregistered")
POLL_ID_EVENTS = ("created", "terminal", "coalesced", "refused")


def load_ledger(book_envs: list[dict], terminal_states: tuple) -> dict:
    """The book stream as a poll ledger with every error attributed to its (cid, asset) (C1).
      - An identity-bearing record (http, or a poll event in IDENTITY_EVENTS) must name its market and asset;
        otherwise it is a global error, never silently dropped.  So is an unknown record without them.
      - A poll id named under more than one (cid, asset) by its created / terminal / http / coalesced / refused
        records is an error for EVERY identity involved, as is a coalesced record pointing into another identity's
        poll; a duplicate record of one identity is an error for it.
    A global error disqualifies every window."""
    L = {"series": {}, "created": {}, "terminal": {}, "http": defaultdict(list), "coalesced": [], "refused": [],
         "dropped": [], "finish_error": set(), "errors": defaultdict(list), "global_errors": [], "notes": Counter(),
         "terminal_states": terminal_states}
    pid_keys: dict = defaultdict(set)
    for e in book_envs:
        try:
            p = json.loads(e["p"]) if e["pt"] == "json" else None
        except (ValueError, TypeError):
            p = None
        if not isinstance(p, dict):
            L["global_errors"].append(f"undecodable book record at ordinal {e['o']}")
            continue
        key, pid, ev, kind = (p.get("cid"), p.get("asset")), p.get("poll_id"), p.get("event"), e["k"]
        valid_key = all(isinstance(x, str) and x for x in key)

        def err(text: str) -> None:
            (L["errors"][key].append(text) if valid_key
             else L["global_errors"].append(f"{text} (ordinal {e['o']})"))

        if kind == "poll_summary":
            continue
        if kind == "poll" and ev == "finish_error":
            L["finish_error"].add(pid)
            L["notes"][ev] += 1
            continue
        if kind == "poll" and ev in INFO_EVENTS:
            L["notes"][ev] += 1
            continue
        if kind == "http" or (kind == "poll" and ev in IDENTITY_EVENTS):
            if not valid_key:
                L["global_errors"].append(f"{kind}/{ev} record without its market and asset (ordinal {e['o']})")
                continue
            if kind == "http" or ev in POLL_ID_EVENTS:
                if pid is None:
                    err(f"{kind}/{ev} record without a poll id")
                    continue
                pid_keys[pid].add(key)
        if kind == "http":
            L["http"][pid].append({**p, "_t": e["t"]})
        elif kind != "poll":
            err(f"unknown book record kind {kind}")
        elif ev == "created":
            if pid in L["created"]:
                err(f"poll {pid} created twice")
            else:
                L["created"][pid] = p
        elif ev == "terminal":
            if pid in L["terminal"]:
                err(f"poll {pid} has two terminal records")
            else:
                L["terminal"][pid] = p
        elif ev == "coalesced":
            L["coalesced"].append(p)
        elif ev == "refused":
            L["refused"].append(p)
        elif ev == "series_start":
            if key in L["series"]:
                err("second series_start")
            else:
                L["series"][key] = {**p, "_t": e["t"], "end_t": None, "end_m": None}
        elif ev == "series_end":
            s = L["series"].get(key)
            if s is None:
                err("series_end without series_start")
            elif s["end_m"] is not None:
                err("second series_end")
            else:
                s["end_t"], s["end_m"] = e["t"], p.get("end_m")
        elif ev in ("trigger_dropped_shutdown", "trigger_dropped_unregistered"):
            L["dropped"].append(p)
        else:
            err(f"unknown poll event {ev}")
    for pid, keys in pid_keys.items():               # one poll id, several identities: every one is implicated
        if len(keys) > 1:
            for k in keys:
                L["errors"][k].append(f"poll id {pid} is named by {len(keys)} market/asset identities")
    for c in L["coalesced"]:
        t = L["created"].get(c.get("into"))
        if t is not None and (t.get("cid"), t.get("asset")) != (c.get("cid"), c.get("asset")):
            L["errors"][(t.get("cid"), t.get("asset"))].append(
                f"coalesced poll {c.get('poll_id')} of another identity points into poll {c.get('into')}")
    L["by_key"] = defaultdict(list)
    for pid, p in L["created"].items():
        L["by_key"][(p.get("cid"), p.get("asset"))].append(pid)
    return L


def window_ledger(L: dict, cid: str, asset: str, w0: int, end_ts: float, reconnects: list) -> tuple[list, dict]:
    """This window-asset's own poll ledger (problems, accounting):
      - its book-stream errors; a series from before the start to a recorded scheduling end after the end;
      - registration, window-end and per-reconnect triggers (created, coalesced or explicitly dropped);
      - every created poll has one terminal of the same market and asset in a legal state, http attempts 1..n of the
        same identity with n = its attempts, an attempt behind every attempted state, none behind 'expired', a
        complete 200 behind 'completed' and a non-429 4xx behind 'completed_unavailable' (a 'failed' poll with a
        finish_error record may lack its last http record);
      - no terminal or http record of this market and asset without its created record;
      - every periodic slot owned exactly once, by a created-and-terminal poll of this market and asset or by an
        explicit refusal; every coalesced record points into such a poll.
    Refused slots and dropped triggers are explicit outcomes: counted, not errors."""
    key, out = (cid, asset), list(L["errors"].get((cid, asset), []))
    s = L["series"].get(key)
    if s is None:
        return out + ["no poll series"], {}
    if s["_t"] > w0:
        out.append("poll series starts after the window start")
    if s.get("end_m") is None or s.get("end_t") is None or s["end_t"] < end_ts:
        out.append("no recorded scheduling end after the window end")
    mine = set(L["by_key"].get(key, []))

    def closed(pid) -> bool:
        t = L["terminal"].get(pid)
        return pid in mine and t is not None and (t.get("cid"), t.get("asset")) == key

    reasons = {(L["created"][pid]["reason"], L["created"][pid].get("feed"), L["created"][pid].get("epoch"))
               for pid in mine}
    for c in L["coalesced"]:
        if (c.get("cid"), c.get("asset")) == key:
            reasons.add((c.get("reason"), c.get("feed"), c.get("epoch")))
            if not closed(c.get("into")):
                out.append(f"coalesced poll {c.get('poll_id')} points into {c.get('into')}, not a closed poll of "
                           f"this market and asset")
    dropped = [d for d in L["dropped"] if (d.get("cid"), d.get("asset")) == key]
    reasons |= {(d.get("reason"), d.get("feed"), d.get("epoch")) for d in dropped}
    for need in ("registration", "window_end"):
        if not any(r[0] == need for r in reasons):
            out.append(f"no {need} trigger")
    for f, ep in reconnects:
        if not any(r[0] == "reconnect" and r[1] == f and r[2] == ep for r in reasons):
            out.append(f"no reconnect trigger for {f} epoch {ep}")
    states = Counter()
    for pid in sorted(mine):
        t = L["terminal"].get(pid)
        hs = sorted(L["http"].get(pid, []), key=lambda r: r.get("attempt") or 0)
        if t is None:
            out.append(f"poll {pid} has no terminal record")
            continue
        st, n = t.get("state"), t.get("attempts")
        states[st] += 1
        if (t.get("cid"), t.get("asset")) != key or any((h.get("cid"), h.get("asset")) != key for h in hs):
            out.append(f"poll {pid}: terminal or http record names another market or asset")
        nums = [h.get("attempt") for h in hs]
        if st not in L["terminal_states"]:
            out.append(f"poll {pid}: illegal terminal state {st}")
        elif not isinstance(n, int) or nums != list(range(1, len(nums) + 1)):
            out.append(f"poll {pid}: http attempts {nums} / terminal attempts {n} are not a sequence")
        elif not (len(nums) == n or (st == "failed" and pid in L["finish_error"] and len(nums) == n - 1)):
            out.append(f"poll {pid}: {len(nums)} http records for {n} attempts")
        elif st in ATTEMPTED_STATES and n < 1:
            out.append(f"poll {pid}: {st} with no attempt")
        elif st == "expired" and n != 0:
            out.append(f"poll {pid}: expired after {n} attempts")
        elif st == "completed" and not (hs and hs[-1].get("status") == 200 and hs[-1].get("complete")):
            out.append(f"poll {pid}: completed without a complete 200 response")
        elif st == "completed_unavailable" and not (hs and isinstance(hs[-1].get("status"), int)
                                                   and 400 <= hs[-1]["status"] < 500 and hs[-1]["status"] != 429):
            out.append(f"poll {pid}: completed_unavailable without a 4xx response")
    orphan_t = [pid for pid, t in L["terminal"].items() if (t.get("cid"), t.get("asset")) == key and pid not in mine]
    orphan_h = sorted({pid for pid, hs in L["http"].items() if pid not in mine
                       and any((h.get("cid"), h.get("asset")) == key for h in hs)}, key=str)
    if orphan_t or orphan_h:
        out.append(f"{len(orphan_t)} terminal and {len(orphan_h)} polls' http records without a created record")
    refused = 0
    if s.get("end_m") is not None:
        owners = defaultdict(list)
        for pid in mine:
            if L["created"][pid].get("slot") is not None:
                owners[L["created"][pid]["slot"]].append(pid)
        for c in L["coalesced"]:
            if (c.get("cid"), c.get("asset")) == key and c.get("slot") is not None:
                owners[c["slot"]].append(c.get("into"))
        for c in L["refused"]:
            if (c.get("cid"), c.get("asset")) == key and c.get("slot") is not None:
                owners[c["slot"]].append(None)
        per = int(float(s["period_s"]) * 1e9)
        n = int((s["end_m"] - s["t0_m"]) // per + 1) if s["end_m"] >= s["t0_m"] else 0
        miss = [k for k in range(n) if not owners.get(k)]
        dup = [k for k in range(n) if len(owners.get(k, [])) > 1]
        extra = [k for k in owners if not 0 <= k < n]
        ghost = [k for k in range(n) if len(owners.get(k, [])) == 1 and owners[k][0] is not None
                 and not closed(owners[k][0])]
        refused = sum(1 for k in range(n) if owners.get(k) == [None])
        if miss or dup or extra or ghost:
            out.append(f"periodic slots: {len(miss)} missing, {len(dup)} duplicate, {len(extra)} extra, "
                       f"{len(ghost)} owned by no closed poll of this market and asset")
    return out, {"terminal_states": dict(states), "refused_slots": refused, "dropped_triggers": len(dropped)}


# ---------------------------------------------------------------- G10 evidence (R3, B5)
def g10_binding(sd: Path, sm: dict, package: Path) -> dict:
    """The identity of a view for G10 evidence: the session, every chunk (gz and manifest hashes) and the rules."""
    files = []
    for n in sorted(os.listdir(sd)):
        if n.endswith(".manifest.json") and n != "session_manifest.json" and ".failed." not in n \
                and ".recovered." not in n:
            m = json.load(open(sd / n, encoding="utf-8"))
            files.append({"gz": m["gz"], "gz_sha256": sha(sd / m["gz"]), "manifest_sha256": sha(sd / n)})
    return {"session": sm.get("raw_session"), "build": sm.get("build"), "files": files,
            "book_verify_sha256": sha(package / "book_verify.py"), "sha256sums": sha(package / "SHA256SUMS")}


def load_g10(paths: list[str], scan: dict, sm: dict, package: Path) -> list[dict]:
    have = {f["gz"]: (f["gz_sha256"], f["manifest_sha256"]) for f in scan["files"]}
    out = []
    for p in paths:
        doc = json.load(open(p, encoding="utf-8"))
        b, ev = doc.get("binding"), doc.get("evidence")
        why = []
        if not isinstance(b, dict) or not isinstance(ev, dict):
            why.append("no binding block")
        else:
            bs = b.get("session")
            if not isinstance(bs, str) or not bs:
                why.append("binding names no session")          # unresolved, not foreign
            elif bs != sm.get("raw_session"):
                why.append("other session")                     # the only proof of foreign evidence (C2)
            if b.get("build") != sm.get("build"):
                why.append("other build")
            if b.get("book_verify_sha256") != sha(package / "book_verify.py") \
                    or b.get("sha256sums") != sha(package / "SHA256SUMS"):
                why.append("other rule version")
            if not b.get("files") or any(have.get(f["gz"]) != (f["gz_sha256"], f["manifest_sha256"])
                                         for f in b["files"]):
                why.append("its input files are not this view's files")
        out.append({"path": str(p), "sha256": sha(Path(p)), "bound": not why, "why": why,
                    "evidence": ev if isinstance(ev, dict) else doc})
    return out


def g10_quarantine(g10: list[dict]) -> set:
    """(feed, epoch, asset) of every comparable unexplained REST mismatch in evidence BOUND to this view (R3, C2).
    Evidence of another session is ignored; feed and epoch numbers can repeat across sessions."""
    q = set()
    for g in g10:
        if not g["bound"]:
            continue
        ev = g["evidence"]
        for m in ev.get("mismatches", []):
            pp = (ev.get("per_poll") or {}).get(str(m["poll_id"]), {}).get(m["stream"], {})
            if pp.get("feed") is None or pp.get("epoch") is None:
                raise SystemExit(f"STOP: mismatch poll {m['poll_id']} has no feed/epoch in {g['path']}")
            q.add((pp["feed"], int(pp["epoch"]), str(m["asset"])))
    return q


def g10_unresolved(g10: list[dict]) -> dict:
    """cid -> paths of evidence whose provenance is unresolved: not bound to this view and not shown to belong to
    another session by a present session id that differs (a missing session id or the same session with another
    build, files or rules stays unresolved).  Its mismatches are not applied; the windows it names are unqualified."""
    out = defaultdict(list)
    for g in g10:
        if g["bound"] or "other session" in g["why"]:
            continue
        ev = g["evidence"]
        cids = set((ev.get("windows") or {}).keys()) | {m.get("cid") for m in ev.get("mismatches") or []}
        for c in cids:
            out[c].append(g["path"])
    return out


def g10_window(g10: list[dict], cid: str, assets: list[str], L: dict) -> list[str]:
    """Empty when some BOUND evidence covers the window fully with both assets above the G10 floors and no identity
    failure of its polls, and no evidence of unresolved provenance names the window."""
    if not g10:
        return ["no G10 evidence"]
    unresolved = g10_unresolved(g10).get(cid)
    if unresolved:
        return ["G10 evidence of unresolved provenance names this window: " + ", ".join(unresolved)]
    bound = [g for g in g10 if g["bound"]]
    if not bound:
        return ["no G10 evidence bound to this view: " + "; ".join(sorted({w for g in g10 for w in g["why"]}))]
    last = []
    for g in bound:
        ev = g["evidence"]
        w = (ev.get("windows") or {}).get(cid)
        floors = ev.get("floors") or {}
        probs = []
        if w is None or not w.get("full"):
            probs.append("G10 does not cover the window fully")
        else:
            for a in assets:
                x = (w.get("assets") or {}).get(a)
                if not x or not x.get("slots") or (x.get("valid_fraction") or 0) < floors.get("identity_valid", 1) \
                        or (x.get("comparable_fraction") or 0) < floors.get("comparable_primary", 1):
                    probs.append(f"G10 coverage below the floors for ..{a[-6:]}")
        bad_ids = {f.get("poll_id") for f in ev.get("identity_failures") or []}
        polls = {pid for a in assets for pid in L["by_key"].get((cid, a), [])}
        if bad_ids & polls or (bad_ids and None in bad_ids):
            probs.append("G10 identity failure")
        if not probs:
            return []
        last = probs
    return last


# ---------------------------------------------------------------- exposure (R2, R3; B1, B2, B5, B6)
def asset_epoch_pieces(epochs: list[tuple], segs: list[dict], asset: str) -> list[tuple]:
    """(start_m, end_m, kind, tag): 'valid' pieces (tag = epoch) are the segments up to their loss-onset bound;
    'uncertain' pieces are loss onset brackets; 'invalid' pieces are labelled by the end reason of the segment before
    them, or 'before_first_valid'."""
    out = []
    for (f, e), ep in epochs:
        mine = sorted((s for s in segs if s["epoch"] == e and s["asset"] == asset),
                      key=lambda s: (s["start"]["m"], s["start"]["o"]))
        cur, why = ep["start_m"], "before_first_valid"
        for s in mine:
            if s["start"]["m"] > cur:
                out.append((cur, s["start"]["m"], "invalid", why))
            eff = s["loss_onset_lower"]["m"] if "loss_onset_lower" in s else s["end"]["m"]
            out.append((s["start"]["m"], eff, "valid", e))
            if eff < s["end"]["m"]:
                out.append((eff, s["end"]["m"], "uncertain", "loss_onset_uncertain"))
            cur, why = max(cur, s["end"]["m"]), s["end_reason"]
        if ep["end_m"] > cur:
            out.append((cur, ep["end_m"], "invalid", why))
    return out


def leg_unknown(why: str) -> dict:
    return {"nominal_ns": NOMINAL_NS, "mapped_elapsed_ns": None, "valid_ns": 0, "quarantined_ns": 0,
            "excluded_ns": 0, "unknown_ns": NOMINAL_NS, "excluded_s_by_reason": {}, "unknown_s_by_reason": {why: 900.0},
            "segments": 0, "rebases": 0, "rebases_depth_changed": 0, "quarantined_epochs": []}


def exposure(seg: Segmenter, clock: Clock, windows: list[dict], quarantine: set, scan: dict, L: dict,
             g10: list[dict], failures: list) -> list[dict]:
    rng, inv = scan["range"], scan["inventory"]
    seg_by = defaultdict(list)
    for s in seg.segments:
        seg_by[(s["feed"], s["asset"])].append(s)
    ep_by = defaultdict(list)
    for (f, e), ep in seg.epochs.items():
        ep_by[f].append(((f, e), ep))
    for v in ep_by.values():
        v.sort(key=lambda x: x[1]["start_m"])
    out = []
    for w in windows:
        w0, slug, cid = w["window_ts"], w["slug"], w["cid"]
        feed = "PM:" + slug if slug else None
        eps = ep_by.get(feed, [])
        lo_w, hi_w = w0 - PREFETCH_S, w0 + WINDOW_S + LINGER_S
        inside = (feed is not None and lo_w >= rng["t_lo"] and hi_w <= rng["t_hi"]
                  and all(rng["o_lo"] <= ep["first_o"] and ep["last_o"] <= rng["o_hi"] for _, ep in eps))
        m0, m1 = clock.to_mono(w0), clock.to_mono(w0 + WINDOW_S)
        reasons = []
        if w["market_status"] != "ok":
            reasons.append("market: " + w["market_status"])
        if not inside:
            reasons.append("not inside the view")
        if inside and (m0 is None or m1 is None):
            reasons.append("no clock mapping")
        if clock.step_in(lo_w, hi_w):
            reasons.append("clock step or reversal")
        if not inv["complete"] and (inv["missing_streams"] or "*" in inv["bad_hours"]):
            reasons.append("inventory incomplete")
        hours_hit = [h for h in inv["bad_hours"] if h != "*" and hour_start(h) < hi_w and hour_start(h) + 3600 > lo_w]
        if hours_hit:
            reasons.append("missing or unresolved chunks in hours " + ",".join(hours_hit))
        if seg.after_end.get(feed):
            reasons.append(f"{seg.after_end[feed]} messages after an epoch's end (overlapping epochs)")
        if L["global_errors"]:
            reasons.append(f"{len(L['global_errors'])} book-stream records cannot be attributed to a window")
        row = {"window_ts": w0, "slug": slug, "cid": cid, "market_status": w["market_status"], "inside_view": inside,
               "mapped": None, "poll_ledger": {}, "legs": []}
        mappable = w["market_status"] == "ok" and inside and m0 is not None and m1 is not None
        if mappable:
            row["mapped"] = {"m0": m0, "m1": m1, "mapped_elapsed_ns": m1 - m0}
            reconnects = [(f, e) for (f, e), ep in eps if e > 1 and ep["start_how"] == "open"]
            for lg in w["legs"]:
                probs, acct = window_ledger(L, cid, lg["asset"], w0, w0 + WINDOW_S, reconnects)
                reasons += [f"ledger ..{lg['asset'][-6:]}: {x}" for x in probs]
                row["poll_ledger"][lg["leg"]] = acct
            reasons += g10_window(g10, cid, [lg["asset"] for lg in w["legs"]], L)
        for lg in w["legs"]:
            a = lg["asset"]
            if not mappable:
                x = leg_unknown("no market identity" if a is None else
                                ("not inside the view" if not inside else "no clock mapping"))
                row["legs"].append({**lg, **x})
                continue
            segs = seg_by.get((feed, a), [])
            pieces = asset_epoch_pieces(eps, segs, a)
            if total_ns(union((p[0], p[1]) for p in pieces)) != sum(max(0, p[1] - p[0]) for p in pieces) \
                    or any(p[1] < p[0] for p in pieces):
                failures.append(f"{slug} ..{a[-6:]}: overlapping or reversed pieces")
            V = clip(union((p[0], p[1]) for p in pieces if p[2] == "valid" and (feed, p[3], a) not in quarantine), m0, m1)
            Q = minus(clip(union((p[0], p[1]) for p in pieces if p[2] == "valid" and (feed, p[3], a) in quarantine),
                           m0, m1), V)
            U = minus(minus(clip(union((p[0], p[1]) for p in pieces if p[2] == "uncertain"), m0, m1), V), Q)
            by_x: dict[str, int] = {}
            E: list[tuple[int, int]] = []
            for p in pieces:
                if p[2] != "invalid":
                    continue
                piece = minus(minus(minus(minus(clip([(p[0], p[1])], m0, m1), V), Q), U), E)
                if piece:
                    by_x[p[3]] = by_x.get(p[3], 0) + total_ns(piece)
                    E = union(E + piece)
            elapsed = m1 - m0
            unk = elapsed - total_ns(V) - total_ns(Q) - total_ns(U) - total_ns(E)
            if unk < 0:
                failures.append(f"{slug} ..{a[-6:]}: exposure does not close")
            by_u = {k: secs(v) for k, v in (("loss_onset_uncertain", total_ns(U)), ("no_connection", unk)) if v}
            rb = [s for s in segs if m0 <= s["end"]["m"] < m1 and s["end_reason"] == "rebase"]
            row["legs"].append({**lg, "nominal_ns": NOMINAL_NS, "mapped_elapsed_ns": elapsed,
                                "valid_ns": total_ns(V), "quarantined_ns": total_ns(Q), "excluded_ns": total_ns(E),
                                "unknown_ns": total_ns(U) + unk,
                                "excluded_s_by_reason": {k: secs(v) for k, v in sorted(by_x.items())},
                                "unknown_s_by_reason": by_u,
                                "segments": sum(1 for s in segs if s["end"]["m"] > m0 and s["start"]["m"] < m1),
                                "rebases": len(rb),
                                "rebases_depth_changed": sum(1 for s in rb if s.get("rebase_levels_differing")),
                                "quarantined_epochs": sorted({e for (f, e, aa) in quarantine if f == feed and aa == a})})
        row["unqualified_reasons"] = reasons
        out.append(row)
    return out


def qualify(expo: list[dict], failures: list) -> None:
    for w in expo:
        if failures:
            w["unqualified_reasons"] = w["unqualified_reasons"] + ["run failed"]
        w["qualified"] = not w["unqualified_reasons"]
        for lg in w["legs"]:
            lg["admitted_ns"] = lg["valid_ns"] if w["qualified"] else 0
            lg["valid_unqualified_ns"] = 0 if w["qualified"] else lg["valid_ns"]


def totals(expo: list[dict]) -> dict:
    t = Counter()
    reasons = Counter()
    for w in expo:
        t["windows"] += 1
        t["qualified_windows"] += w["qualified"]
        for r in w["unqualified_reasons"]:
            reasons[r.split(":")[0] if r.startswith(("ledger", "market")) else r] += 1
        for lg in w["legs"]:
            t["legs"] += 1
            t["mapped_legs"] += lg["mapped_elapsed_ns"] is not None
            for k in ("nominal_ns", "admitted_ns", "valid_unqualified_ns", "quarantined_ns", "excluded_ns",
                      "unknown_ns", "rebases", "rebases_depth_changed"):
                t[k] += lg[k]
            t["mapped_elapsed_ns"] += lg["mapped_elapsed_ns"] or 0
    out = {k: (secs(v) if k.endswith("_ns") else v) for k, v in t.items()}
    out = {k.replace("_ns", "_s"): v for k, v in out.items()}
    out["unknown_s_note"] = "includes the nominal 900 s of every leg that could not be mapped"
    out["unqualified_reasons"] = dict(reasons.most_common())
    return out


def run(package: str, view: str, registry_path: str, out_prefix: str, g10_paths: Optional[list] = None,
        day: Optional[int] = None) -> dict:
    sys.path.insert(0, package)
    import book_poller as bp
    import raw_capture as rc
    import raw_replay as rr
    pkg, sd = Path(package), Path(view)
    sm = json.load(open(sd / "session_manifest.json", encoding="utf-8"))
    scan = scan_view(sd, sm, required_streams(rc, sm))
    losses = view_losses(rr, scan)
    seg = Segmenter(rr, losses, sm.get("raw_session"))
    for env in stream_envelopes(scan["by_stream"].get("pm", [])):
        seg.feed(env)
    seg.finish()
    clock = Clock(seg.offsets)
    failures = []
    if seg.counts["invariant_violations"]:
        failures.append(f"{seg.counts['invariant_violations']} invariant violations")
    pos = lambda p: (p["o"], 10 ** 9 if p["i"] is None else p["i"])      # noqa: E731
    for s in seg.segments:
        lo_m = s.get("loss_onset_lower", {}).get("m", s["start"]["m"])
        if not s["start"]["m"] <= lo_m <= s["end"]["m"] or pos(s["end"]) < pos(s["start"]):
            failures.append(f"impossible segment {s['feed']}/{s['epoch']}/..{s['asset'][-6:]} at o {s['start']['o']}")
            break
    g10 = load_g10(g10_paths or [], scan, sm, pkg)
    quarantine = g10_quarantine(g10)
    L = load_ledger(scan["book"], bp.TERMINAL_STATES)
    windows = expected_windows(json.load(open(registry_path, encoding="utf-8")), scan["range"], day)
    expo = exposure(seg, clock, windows, quarantine, scan, L, g10, failures)
    qualify(expo, failures)
    inputs = {"package": {n: sha(pkg / n) for n in ("raw_replay.py", "raw_capture.py", "book_poller.py", "book_verify.py",
                                                           "SHA256SUMS")},
              "tool_sha256": sha(Path(__file__)), "rule_version": RULE_VERSION,
              "session_manifest_sha256": sha(sd / "session_manifest.json"),
              "registry_sha256": sha(Path(registry_path)),
              "g10": [{k: g[k] for k in ("path", "sha256", "bound", "why")} for g in g10], "files": scan["files"]}
    rs = seg.r.summary()
    res = {"tool": "segments.py", "contracts": "QMS #112 R1-R3, QMS #113 B1-B7", "status": "FAILED" if failures else "OK",
           "failures": failures, "inputs": inputs, "inventory": scan["inventory"],
           "view": {"session": sm.get("raw_session"), **scan["range"]}, "clock": clock.summary(), "day": day,
           "losses_applied": losses, "quarantine": sorted(map(list, quarantine)),
           "counts": {**seg.counts, "messages_after_epoch_end": dict(seg.after_end)}, "superseded_epochs": seg.superseded,
           "segments_total": len(seg.segments), "totals": totals(expo), "windows": expo,
           "epochs": [{"feed": f, "epoch": e, **v} for (f, e), v in sorted(seg.epochs.items())],
           "replay_summary": {k: rs[k] for k in ("stats", "exclusions", "exclusions_by_reason",
                                                  "invalidation_events", "loss_intervals")}}
    seg_path = Path(out_prefix + ".segments.jsonl.gz")
    with open(seg_path, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as fh:
        for s in seg.segments:                      # deterministic bytes: no name or time in the gzip header
            fh.write((json.dumps(s, separators=(",", ":")) + "\n").encode("utf-8"))
    res["outputs"] = {"segments_file": seg_path.name, "segments_sha256": sha(seg_path)}
    Path(out_prefix + ".json").write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    return res


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("package")
    ap.add_argument("view")
    ap.add_argument("registry")
    ap.add_argument("out_prefix")
    ap.add_argument("--g10-evidence", action="append", default=[], help="bound G10 evidence (g10_bound.py); repeatable")
    ap.add_argument("--day", help="UTC day YYYYMMDD: report its 96 windows (default: the windows in the view)")
    a = ap.parse_args(argv)
    day = None
    if a.day:
        day = int(dt.datetime.strptime(a.day, "%Y%m%d").replace(tzinfo=dt.timezone.utc).timestamp())
    res = run(a.package, a.view, a.registry, a.out_prefix, a.g10_evidence, day)
    print(f"status {res['status']} {res['failures'] or ''}; windows {len(res['windows'])}, qualified "
          f"{res['totals']['qualified_windows']}; segments {res['segments_total']}; losses applied "
          f"{len(res['losses_applied'])}; quarantined asset-epochs {len(res['quarantine'])}; clock steps "
          f"{res['clock']['step_count']}; inventory complete {res['inventory']['complete']}")
    for w in res["windows"]:
        for lg in w["legs"]:
            print(f"  {w['window_ts']} {lg['leg']} {'Q' if w['qualified'] else '-'}: admitted {secs(lg['admitted_ns']):8.3f}"
                  f"  valid-unqualified {secs(lg['valid_unqualified_ns']):8.3f}  quarantined {secs(lg['quarantined_ns']):7.3f}"
                  f"  excluded {secs(lg['excluded_ns']):7.3f}  unknown {secs(lg['unknown_ns']):7.3f}"
                  f"  rebases {lg['rebases']} (depth changed {lg['rebases_depth_changed']})")
        if w["unqualified_reasons"] and w["inside_view"]:
            print(f"    unqualified: {w['unqualified_reasons'][:4]}")
    print("totals:", json.dumps(res["totals"]))
    return 0 if res["status"] == "OK" else 2


if __name__ == "__main__":
    sys.exit(main())
