#!/usr/bin/env python3
"""trades_sidecar.py v6 — 24/7 all-participant trades capture for the m15 BTC series.

v2 (2026-07-13) added, after SOL_M15_EARLY_FLOW found 77% live completeness vs the >=95% gate:
end-of-window paginated backfill, market-tagged gaps, heartbeats, completeness markers.

v3 folded in the five mandatory corrections from Sol's v2 audit (dispatch 21); v4 (same day)
folded in the three corrections from his v3 re-verify (dispatch 22); v5 (same day) makes R3
race-safe per his round-3 findings (dispatch 23): a terminal-commit state (`BackfillJob.terminal`,
lock-guarded) makes the terminal decision single-winner — the drain honors a committed completion
and the worker honors a committed abandonment; every trade-row write happens under the same lock so
no row can follow a terminal marker; the suppressed-return contract is explicit
(window_incomplete/aborted/persisted=false); and drain_backfills enforces a HARD global deadline
(no per-job minimum join); v6 closes the round-4 finding (dispatch 24): the main loop routes DEAD
jobs through classify_dead_jobs() before pruning, so an uncommitted worker death always yields its
worker_died_uncommitted marker pair (committed dead jobs vanish silently, as their marker exists).
The v4 corrections (dispatch 22):
  R1 TEMPORAL CLOSURE — window_complete requires the window to have actually ENDED; backfill of a
     still-open window (shutdown or --backfill-test) emits window_incomplete with
     terminal_reason="shutdown_before_window_close". Natural pagination exhaustion on an open
     window means "all trades so far", never completeness.
  R2 call-time fetch resolution (fetch_fn=None resolved inside), so tests genuinely inject.
  R3 identifiable BackfillJob tracking: shutdown-deadline abandonment emits a market-tagged gap +
     window_incomplete per job, lock-serialized against the worker so no contradictory
     window_complete can follow; sidecar_exit lists abandoned markets.

The v3 corrections (dispatch 21):
  S1 closed-window pagination runs to NATURAL termination (empty/short page) — no ordering
     assumption, no early stop; ceiling exhaustion is an INCOMPLETE result, never silence.
  S2 ONE canonical trade key (`_trade_key`) shared by the live ledger and the backfill dedup —
     null-ID trades can no longer double-count.
  S3 `window_complete` is emitted ONLY on proven natural termination; fetch failure or ceiling
     exhaustion emits a market-tagged gap + `window_incomplete` with null completeness,
     lower-bound counts, terminal reason, final offset/pages/rows and API timestamp range.
  S4 heartbeats carry REAL poll metrics (polls_total, last_poll_ts, last_poll_ok) via a
     poll_once override, and backfill runs on its OWN thread so the supervisor keeps
     heartbeating and rotating slots during slow pagination.
  S5 shutdown verifies the poll thread actually terminated before snapshotting the ledger;
     a stop-timeout emits gap + `window_incomplete`, never a clean completeness marker.

The frozen Stage-1B class (venue_trades_recorder.py, hash-locked in STAGE0_LOCKS.sha256) remains
UNMODIFIED; all v2/v3 behavior lives in the subclass. Contamination rules inherited: sidecar-only,
gap-honest, never raises into any caller. Tests: test_trades_sidecar.py (same folder).

Plan-of-record: v10/NEXT_STEPS_2026-07-13.md step A1. Run/stop as before:
  python3 trades_sidecar.py --out-dir /path/trades_raw          (SIGINT/SIGTERM to stop)
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Callable, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from recorder import discover_active_market            # noqa: E402  (same-folder deployment unit)
from venue_trades_recorder import VenueTradesRecorder, DATA_API  # noqa: E402

_BACKFILL_PAGE = 500
_BACKFILL_PAGE_CEILING = 60          # 30k rows/window >> any observed window (~1.4k)
_UA = {"User-Agent": "polybot-1b-recorder"}
_STOP_JOIN_S = 10.0


def _utc_date(ts: float) -> str:
    return time.strftime("%Y%m%d", time.gmtime(ts))


def _out_path(out_dir: str, ts: float) -> str:
    return os.path.join(out_dir, f"venue_trades_{_utc_date(ts)}.jsonl")


def _append(out_dir: str, row: dict) -> None:
    row = dict(row)
    row.setdefault("ts_recorded", time.time())
    try:
        with open(_out_path(out_dir, row["ts_recorded"]), "a", encoding="utf-8") as f:
            f.write(json.dumps(row, sort_keys=True, default=str) + "\n")
    except Exception:  # noqa: BLE001  measurement-only
        pass


def _fetch_json(url: str, timeout_s: float = 6.0) -> Any:
    req = urllib.request.Request(url, headers=_UA)
    with urllib.request.urlopen(req, timeout=timeout_s) as r:  # noqa: S310  fixed public host
        return json.loads(r.read().decode("utf-8"))


def _norm_ts(v: Any) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f / 1000.0 if f > 1e12 else f


def _trade_ts(t: dict) -> Optional[float]:
    for k in ("timestamp", "match_time", "ts", "time"):
        if t.get(k) is not None:
            f = _norm_ts(t.get(k))
            if f is not None:
                return f
    return None


def _trade_key(tid: Any, tts: Any, price: Any, size: Any, asset: Any):
    """S2: the ONE canonical dedup key for both the live ledger and backfill."""
    if tid:
        return ("id", str(tid))
    ts_n = _norm_ts(tts)
    try:
        p_n = round(float(price), 6)
    except (TypeError, ValueError):
        p_n = str(price)
    try:
        s_n = round(float(size), 6)
    except (TypeError, ValueError):
        s_n = str(size)
    return ("t", round(ts_n, 3) if ts_n is not None else None, p_n, s_n, str(asset))


class TaggedTradesRecorder(VenueTradesRecorder):
    """v3 wrapper: market tags, canonical-key live ledger, real poll metrics (S2/S4)."""

    def __init__(self, *a, window_bounds: "tuple[float, float] | None" = None, **kw) -> None:
        super().__init__(*a, **kw)
        self.live_keys: set = set()
        self.window_bounds = window_bounds
        self.live_in_window = 0
        self.polls_total = 0
        self.last_poll_ts: Optional[float] = None
        self.last_poll_ok: Optional[bool] = None

    def poll_once(self) -> int:  # noqa: D102  S4: success metrics; a gap-writing poll is not ok
        gaps_before = self.n_gaps
        wrote = super().poll_once()
        self.polls_total += 1
        self.last_poll_ts = self._now()
        self.last_poll_ok = self.n_gaps == gaps_before
        return wrote

    def _write(self, row: dict) -> None:  # noqa: D102  tags + ledger, then the frozen writer
        row.setdefault("market", self.condition_id)
        if row.get("event") == "trade":
            row.setdefault("src", "live")
            self.live_keys.add(_trade_key(row.get("id"), row.get("trade_ts"),
                                          row.get("price"), row.get("size"), row.get("asset_id")))
            tts = row.get("trade_ts")
            if self.window_bounds and isinstance(tts, (int, float)) and \
                    self.window_bounds[0] <= tts < self.window_bounds[1]:
                self.live_in_window += 1
        super()._write(row)

    def stopped_cleanly(self, join_timeout_s: float = _STOP_JOIN_S) -> bool:
        """S5: stop AND verify the poll thread really terminated before ledger snapshot."""
        self.stop(join_timeout_s=join_timeout_s)
        t = self._thread
        return t is None or not t.is_alive()


def backfill_window(cid: str, window_ts: float, end_ts: float, out_dir: str,
                    live_keys: set, slug: Optional[str] = None,
                    live_in_window: Optional[int] = None,
                    fetch_fn: Optional[Callable[[str], Any]] = None,
                    page_sleep_s: float = 0.35,
                    now_fn: Callable[[], float] = time.time,
                    job: "Optional[BackfillJob]" = None) -> dict:
    """Paginated re-pull to NATURAL termination (S1/S3); complete only for CLOSED windows (R1).

    V3-race-safety (dispatch 23): every file write AND the terminal decision happen under the
    job lock against `job.terminal`; once ANY terminal state commits, the other party can
    neither write trade rows nor a contradictory marker.
    """
    fetch = fetch_fn or _fetch_json          # R2: call-time resolution, monkeypatch-injectable
    lock = job.lock if job is not None else threading.Lock()
    window_closed = now_fn() >= end_ts
    added = pages = rows_total = 0
    error: Optional[str] = None
    terminal: Optional[str] = None
    api_ts_min: Optional[float] = None
    api_ts_max: Optional[float] = None
    seen: set = set(live_keys)
    final_offset = 0

    def _foreign_terminal() -> bool:
        return job is not None and (job.terminal is not None or job.abort.is_set())

    def _aborted_result() -> dict:
        return {"event": "window_incomplete", "market": cid, "slug": slug,
                "window_ts": window_ts, "end_ts": end_ts,
                "live_trades": live_in_window, "live_keys_total": len(live_keys),
                "backfill_added": added, "total_trades_lower_bound": None,
                "live_completeness": None, "terminal_reason": "aborted",
                "backfill_pages": pages, "backfill_error": error, "persisted": False}

    for page in range(_BACKFILL_PAGE_CEILING):
        with lock:
            if _foreign_terminal():
                return _aborted_result()
        final_offset = page * _BACKFILL_PAGE
        q = {"market": cid, "limit": _BACKFILL_PAGE, "offset": final_offset}
        try:
            rows = fetch(f"{DATA_API}?{urllib.parse.urlencode(q)}")
        except Exception as e:  # noqa: BLE001
            error = repr(e)[:200]
            terminal = "fetch_error"
            break
        if not isinstance(rows, list):
            error = "unexpected_body"
            terminal = "fetch_error"
            break
        pages = page + 1
        rows_total += len(rows)
        page_new = []
        for t in rows:
            if not isinstance(t, dict):
                continue
            tts = _trade_ts(t)
            if tts is not None:
                api_ts_min = tts if api_ts_min is None else min(api_ts_min, tts)
                api_ts_max = tts if api_ts_max is None else max(api_ts_max, tts)
            if tts is None or not (window_ts <= tts < end_ts):
                continue
            tid = t.get("id") or t.get("transactionHash") or t.get("tx_hash")
            asset = t.get("asset") or t.get("asset_id") or t.get("token_id")
            key = _trade_key(tid, tts, t.get("price"), t.get("size"), asset)
            if key in seen:
                continue
            seen.add(key)
            page_new.append({"event": "trade", "src": "backfill", "market": cid,
                             "trade_ts": tts, "id": str(tid) if tid is not None else None,
                             "asset_id": asset, "price": t.get("price"), "size": t.get("size"),
                             "side": t.get("side"), "maker": t.get("maker"),
                             "taker": t.get("taker"), "proxyWallet": t.get("proxyWallet")})
        with lock:                          # R3b: no trade row may land after a terminal marker
            if _foreign_terminal():
                return _aborted_result()
            for row in page_new:
                _append(out_dir, row)
                added += 1
        if len(rows) < _BACKFILL_PAGE:
            terminal = "natural"            # S1: empty or short page = proven exhaustion
            break
        if page_sleep_s:
            time.sleep(page_sleep_s)
    else:
        terminal = "page_ceiling"           # S3: ceiling exhaustion is never silent success
    if terminal == "natural" and not window_closed:
        terminal = "shutdown_before_window_close"   # R1: an open window is never complete
    live_n = live_in_window if live_in_window is not None else len(live_keys)
    total = live_n + added
    complete = terminal == "natural"
    report = {"event": "window_complete" if complete else "window_incomplete",
              "market": cid, "slug": slug, "window_ts": window_ts, "end_ts": end_ts,
              "live_trades": live_n, "live_keys_total": len(live_keys),
              "backfill_added": added, "total_trades_lower_bound": total,
              "live_completeness": (live_n / total) if (complete and total) else None,
              "terminal_reason": terminal, "backfill_pages": pages,
              "final_offset": final_offset, "api_rows_seen": rows_total,
              "api_ts_range": [api_ts_min, api_ts_max], "backfill_error": error,
              "persisted": True}
    with lock:                              # R3a: terminal decision is atomic and single-winner
        if _foreign_terminal():
            return _aborted_result()
        if not complete:
            _append(out_dir, {"event": "gap", "market": cid, "reason": f"backfill_{terminal}",
                              "detail": error, "final_offset": final_offset, "pages": pages})
        _append(out_dir, report)
        if job is not None:
            job.terminal = terminal
    return report


class BackfillJob:
    """R3: a backfill worker with identity, so shutdown can name what it abandons."""

    def __init__(self, market: str, slug: Optional[str], window_ts: float, end_ts: float) -> None:
        self.market = market
        self.slug = slug
        self.window_ts = window_ts
        self.end_ts = end_ts
        self.abort = threading.Event()
        self.lock = threading.Lock()
        self.thread: Optional[threading.Thread] = None
        self.terminal: Optional[str] = None   # committed terminal state, guarded by self.lock

    def alive(self) -> bool:
        return self.thread is not None and self.thread.is_alive()


def _commit_abandonment(j: "BackfillJob", out_dir: str, reason: str) -> None:
    """Caller must hold j.lock with j.terminal still None. Writes the marker pair, commits."""
    j.abort.set()
    j.terminal = reason
    _append(out_dir, {"event": "gap", "market": j.market, "slug": j.slug,
                      "reason": f"backfill_{reason}"})
    _append(out_dir, {"event": "window_incomplete", "market": j.market, "slug": j.slug,
                      "window_ts": j.window_ts, "end_ts": j.end_ts,
                      "live_trades": None, "live_keys_total": None,
                      "backfill_added": None, "total_trades_lower_bound": None,
                      "live_completeness": None,
                      "terminal_reason": reason, "backfill_error": None,
                      "persisted": True})


def classify_dead_jobs(jobs: "list[BackfillJob]", out_dir: str) -> "list[BackfillJob]":
    """Round-4 fix: route DEAD jobs through the terminal classifier before pruning (gap honesty).

    Committed dead jobs vanish silently (their marker already exists); uncommitted dead jobs get
    the worker_died_uncommitted marker pair. Only live jobs are retained."""
    live = []
    for j in jobs:
        if j.alive():
            live.append(j)
            continue
        with j.lock:
            if j.terminal is None:
                _commit_abandonment(j, out_dir, "worker_died_uncommitted")
    return live


def drain_backfills(jobs: "list[BackfillJob]", out_dir: str, deadline_s: float = 120.0) -> "list[BackfillJob]":
    """R3: join jobs within a HARD global deadline; abandon only uncommitted jobs, market-tagged."""
    deadline = time.time() + deadline_s
    for j in jobs:
        remaining = deadline - time.time()
        if remaining <= 0:
            break                            # hard deadline: no minimum join per job
        if j.thread is not None:
            j.thread.join(timeout=remaining)
    abandoned = []
    for j in jobs:
        with j.lock:
            if j.terminal is not None:
                continue                     # worker (or a prior drain) already committed — honor it
            reason = "shutdown_deadline" if j.alive() else "worker_died_uncommitted"
            _commit_abandonment(j, out_dir, reason)
            abandoned.append(j)
    return abandoned


class _Slot:
    def __init__(self, mkt: dict, out_dir: str, cadence_s: float) -> None:
        self.mkt = mkt
        self.cid = mkt.get("condition_id") or mkt.get("cid")
        self.window_ts = float(mkt.get("window_ts") or 0.0)
        self.end_ts = float(mkt.get("end_ts") or (self.window_ts + 60.0 * float(mkt.get("span_min", 15))))
        self.last_beat = 0.0
        self.rec = TaggedTradesRecorder(self.cid, _out_path(out_dir, time.time()),
                                        window_bounds=(self.window_ts, self.end_ts),
                                        cadence_s=cadence_s).start()
        _append(out_dir, {"event": "window_start", "slug": mkt.get("slug"), "market": self.cid,
                          "window_ts": self.window_ts, "end_ts": self.end_ts})

    def heartbeat(self, out_dir: str, every_s: float) -> None:
        now = time.time()
        if now - self.last_beat >= every_s:
            self.last_beat = now
            _append(out_dir, {"event": "poll_heartbeat", "market": self.cid,
                              "slug": self.mkt.get("slug"), "watermark": self.rec._watermark,
                              "n_trades": self.rec.n_trades, "n_gaps": self.rec.n_gaps,
                              "polls_total": self.rec.polls_total,
                              "last_poll_ts": self.rec.last_poll_ts,
                              "last_poll_ok": self.rec.last_poll_ok})

    def finalize(self, out_dir: str, reason: str = "window_end") -> "Optional[BackfillJob]":
        """Stop the recorder (verified, S5) and launch the backfill on its own thread (S4)."""
        clean = self.rec.stopped_cleanly()
        _append(out_dir, {"event": reason, "slug": self.mkt.get("slug"), "market": self.cid,
                          "n_trades": self.rec.n_trades, "n_gaps": self.rec.n_gaps,
                          "poll_thread_stopped": clean})
        if not clean:
            _append(out_dir, {"event": "gap", "market": self.cid, "reason": "stop_timeout",
                              "detail": "poll thread alive after join; ledger snapshot unsafe"})
            _append(out_dir, {"event": "window_incomplete", "market": self.cid,
                              "slug": self.mkt.get("slug"), "window_ts": self.window_ts,
                              "end_ts": self.end_ts, "live_trades": self.rec.live_in_window,
                              "live_keys_total": len(self.rec.live_keys),
                              "backfill_added": 0, "total_trades_lower_bound": self.rec.live_in_window,
                              "live_completeness": None, "terminal_reason": "stop_timeout",
                              "backfill_error": None})
            return None
        keys = set(self.rec.live_keys)
        liw = self.rec.live_in_window
        job = BackfillJob(self.cid, self.mkt.get("slug"), self.window_ts, self.end_ts)

        def _bf() -> None:
            try:
                backfill_window(self.cid, self.window_ts, self.end_ts, out_dir, keys,
                                slug=self.mkt.get("slug"), live_in_window=liw, job=job)
            except Exception as e:  # noqa: BLE001
                with job.lock:
                    if job.terminal is None:
                        job.terminal = "daemon_error"
                        _append(out_dir, {"event": "gap", "market": self.cid,
                                          "reason": "backfill_daemon_error",
                                          "detail": repr(e)[:200]})
                        _append(out_dir, {"event": "window_incomplete", "market": self.cid,
                                          "slug": self.mkt.get("slug"),
                                          "window_ts": self.window_ts, "end_ts": self.end_ts,
                                          "live_trades": liw, "live_keys_total": len(keys),
                                          "backfill_added": None,
                                          "total_trades_lower_bound": None,
                                          "live_completeness": None,
                                          "terminal_reason": "daemon_error",
                                          "backfill_error": repr(e)[:200], "persisted": True})

        job.thread = threading.Thread(target=_bf, name=f"backfill-{self.cid[:10]}", daemon=True)
        job.thread.start()
        return job


def main() -> int:
    ap = argparse.ArgumentParser(description="24/7 m15 all-participant trades sidecar (v6)")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--series", default="btc")
    ap.add_argument("--span-min", type=int, default=15)
    ap.add_argument("--cadence-s", type=float, default=2.0)
    ap.add_argument("--overlap-s", type=float, default=120.0)
    ap.add_argument("--grace-s", type=float, default=60.0)
    ap.add_argument("--heartbeat-s", type=float, default=30.0)
    ap.add_argument("--duration-s", type=float, default=0.0, help="smoke cutoff; 0 = forever")
    ap.add_argument("--backfill-test", default=None, metavar="CID:WINDOW_TS:END_TS",
                    help="run one backfill pass for a market and exit (smoke/repair aid)")
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    if args.backfill_test:
        cid, w, e = args.backfill_test.split(":")
        rep = backfill_window(cid, float(w), float(e), args.out_dir, set())
        print(json.dumps(rep, indent=2, default=str))
        return 0

    stop = {"flag": False}

    def _sig(_s, _f):  # noqa: ANN001
        stop["flag"] = True

    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    _append(args.out_dir, {"event": "sidecar_start", "version": 6, "series": args.series,
                           "span_min": args.span_min, "cadence_s": args.cadence_s,
                           "pid": os.getpid()})
    t0 = time.time()
    cur: Optional[_Slot] = None
    nxt: Optional[_Slot] = None
    backfills: "list[BackfillJob]" = []
    while not stop["flag"]:
        if args.duration_s and time.time() - t0 > args.duration_s:
            break
        now = time.time()
        try:
            backfills = classify_dead_jobs(backfills, args.out_dir)
            if cur is None:
                mkt = discover_active_market(args.series, None, args.span_min)
                if mkt and (mkt.get("condition_id") or mkt.get("cid")):
                    cur = _Slot(mkt, args.out_dir, args.cadence_s)
                else:
                    _append(args.out_dir, {"event": "gap", "market": None,
                                           "reason": "discovery_none",
                                           "detail": getattr(discover_active_market, "last_error", None)})
                    time.sleep(5.0)
                    continue
            if nxt is None and now >= cur.end_ts - args.overlap_s:
                mkt = discover_active_market(args.series, cur.cid, args.span_min)
                nc = (mkt or {}).get("condition_id") or (mkt or {}).get("cid")
                if mkt and nc and nc != cur.cid:
                    nxt = _Slot(mkt, args.out_dir, args.cadence_s)
            if now >= cur.end_ts + args.grace_s:
                job = cur.finalize(args.out_dir)
                if job is not None:
                    backfills.append(job)
                cur, nxt = nxt, None
                continue
            cur.heartbeat(args.out_dir, args.heartbeat_s)
            if nxt is not None:
                nxt.heartbeat(args.out_dir, args.heartbeat_s)
        except Exception as e:  # noqa: BLE001
            _append(args.out_dir, {"event": "gap", "market": getattr(cur, "cid", None),
                                   "reason": "daemon_error", "detail": repr(e)[:200]})
            time.sleep(5.0)
        time.sleep(1.0)

    for slot, tag in ((cur, "sidecar_stop_current"), (nxt, "sidecar_stop_next")):
        if slot is not None:
            job = slot.finalize(args.out_dir, reason=tag)
            if job is not None:
                backfills.append(job)
    unfinished = drain_backfills(backfills, args.out_dir, deadline_s=120.0)
    _append(args.out_dir, {"event": "sidecar_exit",
                           "unfinished_backfills": len(unfinished),
                           "unfinished_markets": [{"market": j.market, "slug": j.slug}
                                                  for j in unfinished]})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
