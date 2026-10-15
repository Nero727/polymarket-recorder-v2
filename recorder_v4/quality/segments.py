"""segments.py -- recorder v4 research-quality pipeline, part 1 (QMS #112: contracts R1, R2, R3).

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
      interval), 'snapshot_invalid' (crossed or malformed snapshot), 'loss: <why> from ordinal ...' (a declared loss
      or an undeclared ordinal gap; every book) or 'invalidated: <bad message> ...' (its epoch's books);
    - at a snapshot rebase (a valid book receives a new snapshot): 'rebase', and the next segment starts there.
      rebase_levels_differing counts the price levels whose size the new snapshot changed against the rebuilt book
      (0: the snapshot confirmed the full rebuilt depth);
    - at the recorded end of its epoch (close / reconnect record): 'epoch_end';
    - at the end of the view: 'end_of_view' (censored).

Exposure (R2, R3)
  Every expected asset-window's nominal [w, w+900) is mapped to monotonic time and split, without overlap, into
    admitted     inside a segment of an asset-epoch that is not quarantined,
    quarantined  inside a segment of a quarantined asset-epoch (R3: the whole asset-epoch; kept apart from validity),
    excluded     an epoch of the market's feed is open but the asset's book is not valid (seconds by reason),
    unknown      no epoch open (missing capture), or the window is not fully inside the view, or no market.
  The four parts sum to the window's nominal length in monotonic time.

View (R1)
  All finalised chunk files of one session directory (the caller places whole hour chunks around the day as context).
  Pass 1 checks every chunk against its manifest (gz and raw sha256, line count, first and last ordinal, ordinals
  increasing) and records each stream's ordinal runs.  Global ordinal gaps count as losses only inside the range
  every stream covers; the ordinals the view leaves out at its edges are not losses.  The loss rule is the pinned
  raw_replay.loss_intervals rule restricted to that range (test: identical on a view where both apply).
  Pass 2 replays the pm chunks in ordinal order.

Usage:  python segments.py PACKAGE_DIR VIEW_SESSION_DIR REGISTRY_JSON OUT_PREFIX [--g10-evidence FILE]
Writes OUT_PREFIX.json (inputs, losses, epochs, exposure) and OUT_PREFIX.segments.jsonl.gz (one segment per line).
"""
from __future__ import annotations

import argparse
import bisect
import glob
import gzip
import hashlib
import json
import os
import sys
import zlib
from decimal import Decimal
from pathlib import Path
from typing import Iterable, Iterator, Optional

WINDOW_S = 900
PREFETCH_S = 180          # a window's connection opens about 2 minutes before its start
LINGER_S = 30             # and closes 8-17 s after its end
OFFSET_SAMPLE_NS = 1_000_000_000
INVARIANT_EVERY = 20_000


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


# ---------------------------------------------------------------- pass 1: view check, ordinal runs, ctrl records (R1)
def read_manifests(sd: Path) -> list[dict]:
    out = []
    for mp in sorted(glob.glob(str(sd / "*.manifest.json"))):
        name = os.path.basename(mp)
        if name == "session_manifest.json" or ".failed." in name or ".recovered." in name:
            continue
        m = json.load(open(mp, encoding="utf-8"))
        m["_path"] = str(sd / m["gz"])
        m["_manifest"] = name
        m["_manifest_sha256"] = hashlib.sha256(Path(mp).read_bytes()).hexdigest()
        out.append(m)
    return out


def _ordinal(line: bytes) -> int:
    j = line.index(b',"o":') + 5
    k = line.index(b",", j)
    return int(line[j:k])


def scan_chunk(m: dict, keep_ctrl: bool) -> tuple[list[list[int]], list[dict]]:
    """Hash the gz and the raw text, count lines, check ordinals; returns ordinal runs and (ctrl) status envelopes."""
    h_gz, h_raw = hashlib.sha256(), hashlib.sha256()
    dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
    runs: list[list[int]] = []
    ctrl: list[dict] = []
    rest, n, last, first = b"", 0, -1, None

    def lines_of(data: bytes) -> None:
        nonlocal rest, n, last, first
        h_raw.update(data)
        buf = rest + data
        parts = buf.split(b"\n")
        rest = parts.pop()
        for ln in parts:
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
            if keep_ctrl:
                e = json.loads(ln)
                if e["k"] == "status":
                    ctrl.append(e)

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
    return runs, ctrl


def scan_view(mans: list[dict]) -> dict:
    by: dict[str, list[dict]] = {}
    for m in mans:
        by.setdefault(m["stream"], []).append(m)
    runs: list[list[int]] = []
    ctrl: list[dict] = []
    files = []
    for s, ms in sorted(by.items()):
        ms.sort(key=lambda x: x["first_ordinal"])
        for a, b in zip(ms, ms[1:]):
            if b["first_ordinal"] <= a["last_ordinal"]:
                raise SystemExit(f"STOP: {s}: chunk ordinal ranges overlap ({a['gz']}, {b['gz']})")
        for m in ms:
            r, c = scan_chunk(m, keep_ctrl=(s == "ctrl"))
            runs.extend(r)
            ctrl.extend(c)
            files.append({"gz": m["gz"], "gz_sha256": m["gz_sha256"], "raw_sha256": m["raw_sha256"],
                          "manifest": m["_manifest"], "manifest_sha256": m["_manifest_sha256"], "stream": s,
                          "first_ordinal": m["first_ordinal"], "last_ordinal": m["last_ordinal"],
                          "lines": m["raw_lines"]})
    rng = {"o_lo": max(min(x["first_ordinal"] for x in v) for v in by.values()),
           "o_hi": min(max(x["last_ordinal"] for x in v) for v in by.values()),
           "t_lo": max(min(x["first_recv_wall"] for x in v) for v in by.values()),
           "t_hi": min(max(x["last_recv_wall"] for x in v) for v in by.values()),
           "streams": sorted(by)}
    runs.sort()
    return {"files": files, "range": rng, "runs": runs, "ctrl": ctrl, "by_stream": by}


def view_losses(rr, scan: dict, stream: str = "pm") -> list[dict]:
    """raw_replay.loss_intervals restricted to the covered ordinal range [o_lo, o_hi] (R1): the same declared loss
    records and the same explanation rule for undeclared global gaps, with gaps and their count taken inside the
    range only."""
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
    all_bounded = [(rec["first_o"], rec["last_o"]) for _, rec in recs if rec.get("first_o") is not None]
    pm_bounded = [(x["first_o"], x["last_o"]) for x in declared if x.get("first_o") is not None]
    counts_close = missing == sum(int(rec.get("count") or 0) for _, rec in recs)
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
                keys = [k for k in self.open if (k[0], k[1]) == (inv["feed"], inv["epoch"])]
                why = "invalidated: " + str(inv["why"])
            else:
                keys = list(self.open)
                i = next(started, None)
                x = self._losses[i] if i is not None and i < len(self._losses) else None
                why = (f"loss: {x.get('why')} from ordinal {x.get('first_o')} / t {x.get('first_t')}" if x
                       else "loss: " + str(inv["why"]))
            for key in keys:
                self._close(key, env, -1, why)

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

    def feed(self, env: dict) -> None:
        key = (env["f"], env["e"])
        k = env["k"]
        self.counts["envelopes"] += 1
        if k in ("open", "msg") and key not in self.ended:
            ep = self.epochs.setdefault(key, {"start_t": env["t"], "start_m": env["m"], "start_how": k,
                                              "first_o": env["o"], "end_t": None, "end_m": None, "end_how": None})
            ep["last_t"], ep["last_m"] = env["t"], env["m"]
        if key in self.epochs:
            self.epochs[key]["last_o"] = env["o"]
        if k in ("close", "reconnect"):
            for sk in [x for x in self.open if (x[0], x[1]) == key]:
                self._close(sk, env, -1, "epoch_end")
            ep = self.epochs.get(key)
            if ep is not None and ep["end_m"] is None:
                ep["end_t"], ep["end_m"], ep["end_how"] = env["t"], env["m"], k
            self.ended.add(key)
        if k == "msg" and (not self.offsets or env["m"] - self.offsets[-1][0] >= OFFSET_SAMPLE_NS):
            self.offsets.append((env["m"], env["t"]))
        self.r.apply_envelope(env)
        self._sweep_invalidations(env)              # an invalidation in an envelope without book events
        self._excl_seen = len(self.r.exclusions)
        self._last = env
        self._n += 1
        if self._n % INVARIANT_EVERY == 0:
            self._check_invariant()

    def finish(self) -> None:
        if self._last is None:
            return
        self._check_invariant()
        for key in list(self.open):
            self._close(key, self._last, None, "end_of_view")
        for ep in self.epochs.values():             # no close record yet: open until the view ends (censored)
            if ep["end_m"] is None:
                ep["end_t"], ep["end_m"], ep["end_how"] = self._last["t"], self._last["m"], "end_of_view"


# ---------------------------------------------------------------- exposure (R2, R3)
def wall_to_mono(offsets: list[tuple[int, float]], b: float) -> Optional[int]:
    """Monotonic ns of wall time b from the nearest (m, t) sample (the local wall-to-monotonic offset)."""
    if not offsets:
        return None
    ts = [t for _, t in offsets]
    i = bisect.bisect_left(ts, b)
    j = min((j for j in (i - 1, i) if 0 <= j < len(offsets)), key=lambda j: abs(offsets[j][1] - b))
    m, t = offsets[j]
    return int(round(m + (b - t) * 1e9))


def offset_spread_us(offsets: list[tuple[int, float]]) -> float:
    d = [t - m / 1e9 for m, t in offsets]
    return round((max(d) - min(d)) * 1e6, 3) if d else 0.0


def asset_epoch_pieces(seg: Segmenter, feed: str, asset: str) -> list[tuple]:
    """(start_m, end_m, kind, tag) covering every epoch of the feed for this asset.  'valid' pieces are the segments
    (tag = epoch); 'invalid' pieces are labelled by the end reason of the segment before them, or
    'before_first_valid' (no trusted snapshot yet in the epoch)."""
    out = []
    for (f, e), ep in sorted(seg.epochs.items(), key=lambda x: x[1]["start_m"]):
        if f != feed:
            continue
        segs = sorted((s for s in seg.segments if s["feed"] == f and s["epoch"] == e and s["asset"] == asset),
                      key=lambda s: (s["start"]["m"], s["start"]["o"]))
        cur, why = ep["start_m"], "before_first_valid"
        for s in segs:
            if s["start"]["m"] > cur:
                out.append((cur, s["start"]["m"], "invalid", why))
            out.append((s["start"]["m"], s["end"]["m"], "valid", e))
            cur, why = max(cur, s["end"]["m"]), s["end_reason"]
        if ep["end_m"] > cur:
            out.append((cur, ep["end_m"], "invalid", why))
    return out


def exposure(seg: Segmenter, windows: list[dict], quarantine: set, rng: dict) -> list[dict]:
    out = []
    for w in windows:
        w0, slug = w["window_ts"], w.get("slug")
        eps = [ep for (f, _), ep in seg.epochs.items() if slug is not None and f == "PM:" + slug]
        inside = (slug is not None and w0 - PREFETCH_S >= rng["t_lo"] and w0 + WINDOW_S + LINGER_S <= rng["t_hi"]
                  and all(rng["o_lo"] <= ep["first_o"] and ep["last_o"] <= rng["o_hi"] for ep in eps))
        m0, m1 = wall_to_mono(seg.offsets, w0), wall_to_mono(seg.offsets, w0 + WINDOW_S)
        row = {"window_ts": w0, "slug": slug, "cid": w.get("cid"), "inside_view": inside,
               "missing_market": w.get("missing_market", False), "assets": {}}
        for a in w["assets"]:
            if not inside or m0 is None or m1 is None:
                row["assets"][a] = {"nominal_ns": WINDOW_S * 10 ** 9, "admitted_ns": 0, "quarantined_ns": 0,
                                    "excluded_ns": 0, "unknown_ns": WINDOW_S * 10 ** 9, "excluded_s_by_reason": {},
                                    "segments": 0, "rebases": 0, "rebases_depth_changed": 0,
                                    "quarantined_epochs": []}
                continue
            feed = "PM:" + slug
            pieces = asset_epoch_pieces(seg, feed, a)
            adm = union((x[0], x[1]) for x in pieces if x[2] == "valid" and (feed, x[3], a) not in quarantine)
            qua = union((x[0], x[1]) for x in pieces if x[2] == "valid" and (feed, x[3], a) in quarantine)
            A = clip(adm, m0, m1)
            Q = minus(clip(qua, m0, m1), A)
            by_reason: dict[str, int] = {}
            E: list[tuple[int, int]] = []
            for x in pieces:
                if x[2] != "invalid":
                    continue
                piece = minus(minus(minus(clip([(x[0], x[1])], m0, m1), A), Q), E)
                if piece:
                    by_reason[x[3]] = by_reason.get(x[3], 0) + total_ns(piece)
                    E = union(E + piece)
            inwin = [s for s in seg.segments if s["feed"] == feed and s["asset"] == a
                     and m0 <= s["end"]["m"] < m1 and s["end_reason"] == "rebase"]
            row["assets"][a] = {"nominal_ns": m1 - m0, "admitted_ns": total_ns(A), "quarantined_ns": total_ns(Q),
                                "excluded_ns": total_ns(E),
                                "unknown_ns": (m1 - m0) - total_ns(A) - total_ns(Q) - total_ns(E),
                                "excluded_s_by_reason": {k: secs(v) for k, v in sorted(by_reason.items())},
                                "segments": sum(1 for x in pieces if x[2] == "valid" and x[1] > m0 and x[0] < m1),
                                "rebases": len(inwin),
                                "rebases_depth_changed": sum(1 for s in inwin if s.get("rebase_levels_differing")),
                                "quarantined_epochs": sorted({e for (f, e, aa) in quarantine if f == feed and aa == a})}
        out.append(row)
    return out


def expected_windows(registry: dict, rng: dict, day: Optional[int] = None) -> list[dict]:
    """Every 900-s window of the UTC day (unix start `day`), else every window whose nominal start lies in the view's
    time range; with the registry's market where there is one (a window without one is all unknown)."""
    by_w = {}
    for cid, m in (registry.get("markets") or {}).items():
        if m.get("window_ts") is None or m.get("span_min", 15) != 15:
            continue
        assets = [str(a["token_id"]) if isinstance(a, dict) else str(a) for a in m.get("assets") or []]
        by_w[int(m["window_ts"])] = {"window_ts": int(m["window_ts"]), "slug": m.get("slug"), "cid": cid,
                                     "assets": assets}
    if day is not None:
        span = range(day, day + 86400, WINDOW_S)
    else:
        span = range(-(-int(rng["t_lo"]) // WINDOW_S) * WINDOW_S, int(rng["t_hi"]), WINDOW_S)
    return [by_w.get(w) or {"window_ts": w, "slug": None, "cid": None, "assets": [], "missing_market": True}
            for w in span]


def g10_quarantine(evidence: Optional[dict]) -> set:
    """(feed, epoch, asset) of every comparable unexplained REST mismatch in book_verify's evidence (R3)."""
    q = set()
    for m in (evidence or {}).get("mismatches", []):
        pp = (evidence.get("per_poll") or {}).get(str(m["poll_id"]), {}).get(m["stream"], {})
        if pp.get("feed") is None or pp.get("epoch") is None:
            raise SystemExit(f"STOP: mismatch poll {m['poll_id']} has no feed/epoch in the evidence")
        q.add((pp["feed"], int(pp["epoch"]), str(m["asset"])))
    return q


def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def totals(expo: list[dict]) -> dict:
    t = {"windows": len(expo), "windows_missing_market": sum(1 for w in expo if w["missing_market"]),
         "windows_not_inside_view": sum(1 for w in expo if not w["inside_view"] and not w["missing_market"]),
         "asset_windows": 0, "nominal_s": 0.0, "admitted_s": 0.0, "quarantined_s": 0.0, "excluded_s": 0.0,
         "unknown_s": 0.0, "rebases": 0, "rebases_depth_changed": 0}
    ns = {"nominal_ns": 0, "admitted_ns": 0, "quarantined_ns": 0, "excluded_ns": 0, "unknown_ns": 0}
    for w in expo:
        for x in w["assets"].values():
            t["asset_windows"] += 1
            t["rebases"] += x["rebases"]
            t["rebases_depth_changed"] += x["rebases_depth_changed"]
            for k in ns:
                ns[k] += x[k]
    for k, v in ns.items():
        t[k.replace("_ns", "_s")] = secs(v)
    t["admitted_fraction"] = round(ns["admitted_ns"] / ns["nominal_ns"], 6) if ns["nominal_ns"] else None
    return t


def run(package: str, view: str, registry_path: str, out_prefix: str, g10_path: Optional[str] = None,
        day: Optional[int] = None) -> dict:
    sys.path.insert(0, package)
    import raw_replay as rr
    sd = Path(view)
    scan = scan_view(read_manifests(sd))
    rng = scan["range"]
    losses = view_losses(rr, scan)
    sm = json.load(open(sd / "session_manifest.json", encoding="utf-8"))
    seg = Segmenter(rr, losses, sm.get("raw_session"))
    for env in stream_envelopes(scan["by_stream"].get("pm", [])):
        seg.feed(env)
    seg.finish()
    evidence = json.load(open(g10_path, encoding="utf-8")) if g10_path else None
    quarantine = g10_quarantine(evidence)
    windows = expected_windows(json.load(open(registry_path, encoding="utf-8")), rng, day)
    expo = exposure(seg, windows, quarantine, rng)
    pkg = Path(package)
    inputs = {"package": {n: sha(pkg / n) for n in ("raw_replay.py", "raw_capture.py", "SHA256SUMS")},
              "tool_sha256": sha(Path(__file__)), "session_manifest_sha256": sha(sd / "session_manifest.json"),
              "registry_sha256": sha(Path(registry_path)),
              "g10_evidence_sha256": sha(Path(g10_path)) if g10_path else None, "files": scan["files"]}
    rs = seg.r.summary()
    res = {"tool": "segments.py", "contracts": "QMS #112 R1-R3", "inputs": inputs,
           "view": {"session": sm.get("raw_session"), **rng,
                    "wall_to_mono_offset_spread_us": offset_spread_us(seg.offsets)},
           "day": day, "losses_applied": losses, "quarantine": sorted(map(list, quarantine)), "counts": seg.counts,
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
    ap.add_argument("--g10-evidence")
    ap.add_argument("--day", help="UTC day YYYYMMDD: report its 96 windows (default: the windows in the view)")
    a = ap.parse_args(argv)
    day = None
    if a.day:
        import datetime as dt
        day = int(dt.datetime.strptime(a.day, "%Y%m%d").replace(tzinfo=dt.timezone.utc).timestamp())
    res = run(a.package, a.view, a.registry, a.out_prefix, a.g10_evidence, day)
    full = [w for w in res["windows"] if w["inside_view"]]
    print(f"windows inside the view: {len(full)} of {len(res['windows'])}; segments {res['segments_total']}; "
          f"losses applied {len(res['losses_applied'])}; quarantined asset-epochs {len(res['quarantine'])}; "
          f"invariant violations {res['counts']['invariant_violations']} of {res['counts']['invariant_checks']} checks")
    for w in full:
        for asset, x in w["assets"].items():
            print(f"  {w['slug']} ..{asset[-6:]}: admitted {secs(x['admitted_ns']):8.3f}  quarantined "
                  f"{secs(x['quarantined_ns']):7.3f}  excluded {secs(x['excluded_ns']):7.3f}  unknown "
                  f"{secs(x['unknown_ns']):6.3f}  (nominal {secs(x['nominal_ns']):.6f})  segments {x['segments']}  "
                  f"rebases {x['rebases']} (depth changed {x['rebases_depth_changed']})")
    print("totals:", json.dumps(res["totals"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
