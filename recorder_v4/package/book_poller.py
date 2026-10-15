"""book_poller.py -- recorder v4 revision 6: the REST /book verifier (QMS #103 A1-A4, as amended by #103r1 R2).

The market WebSocket is THE collector.  This module only samples the public REST order book of every captured
asset so the WS-rebuilt book can be checked against an independent observation (offline gate G10,
book_verify.py).  REST states never feed the analysis book, never end a WS loss/exclusion and never throttle or
stop the WS collector (R2, C1).

Scheduling (A1, A2)
  * One poll series per (condition_id, asset_id) while the market is captured (registration .. reap, so prefetch
    and linger are included), independent of WS health.  Periodic slot k is due at t0 + k * period on the
    monotonic clock, so a slow request never shifts later deadlines.  Slot 0 coincides with registration.
  * Lifecycle triggers: `registration`; `reconnect` (per connection and epoch: when that epoch's first book
    snapshot has arrived, or 2 s after the open, whichever is first); `window_end` (at the nominal end, also when
    the feed is reaped later; registered at registration, so a reap never cancels it).
  * Every trigger is one LOGICAL poll with its own poll_id.  A trigger that arrives while a not-yet-started poll
    of the same asset is queued is COALESCED into it (both reasons kept, recorded explicitly); a periodic slot is
    never merged into a poll that already holds another slot, so one response serves at most one slot.
  * Bounds: <= `workers` HTTP threads, one attempt in flight per asset, <= `queue_max` pending polls (more are
    REFUSED and recorded), a global token bucket of `rate` requests/s with `burst` capacity (retries included),
    a finite network timeout, at most len(retry_delays) retries (2 s, 5 s), Retry-After honoured by deferring the
    asset, and no attempt STARTS later than `cutoff_s` after the poll's original due time (then EXPIRED).
  * HTTP 4xx other than 429 is kept as unavailable / invalid-request evidence (never an empty book) and not
    retried, even when its body is incomplete (QMS #104r2 N1; the incompleteness is still counted); transport
    failures, timeouts, other incomplete bodies, 429, 5xx and a 200 whose body is not a book for the requested
    identity are retried within the budget.
  * No network or disk work runs in a WS callback: the callbacks only append to in-memory trigger lists.

Evidence (A3)
  Stream `book`, feed "BOOK":
    kind "http"  one record per attempt, written BEFORE any interpretation: method, URL, condition and asset,
                 poll_id, attempt, triggers, request/response wall + monotonic_ns + perf_counter_ns, status, kept
                 non-secret headers, transport error, `complete`, body length and sha256 and the body itself
                 (`body` when the bytes are valid UTF-8 -- lossless; else `body_b64`), and the epoch / connection
                 state of every attached WS connection at request start and at response end.
    kind "poll"  the logical-poll ledger: created / coalesced / terminal (completed, completed_unavailable,
                 failed, expired, skipped_unregistered, skipped_shutdown) / refused, and series start / end.
    kind "poll_summary"  the closed ledger at shutdown (also returned by stop()).
  No credentials, cookies or authenticated client are used.

Revision 6b (QMS #104 P4): Content-Length is checked against the received (possibly encoded) octets in every case;
Retry-After is parsed in both RFC 9110 forms (delta-seconds and HTTP-date), malformed or non-finite values are
ignored and recorded, never fatal; a worker survives any unexpected error and releases its asset.

Standard library only (the v3 deployment constraint)."""
from __future__ import annotations

import base64
import email.utils
import hashlib
import itertools
import json
import math
import queue
import threading
import time
import urllib.error
import urllib.request
from datetime import timezone
from typing import Any, Callable, Optional

BOOK_URL = "https://clob.polymarket.com/book?token_id={asset}"
KEEP_HEADERS = ("date", "content-type", "content-length", "content-encoding", "retry-after", "cf-ray",
                "cf-cache-status", "age", "etag", "server", "x-ratelimit-limit", "x-ratelimit-remaining",
                "x-ratelimit-reset")
TERMINAL_STATES = ("completed", "completed_unavailable", "failed", "expired", "skipped_unregistered",
                   "skipped_shutdown")


def _clock() -> tuple[float, int, int]:
    return time.time(), time.monotonic_ns(), time.perf_counter_ns()


def http_get_raw(url: str, timeout: float = 10.0) -> dict:
    """One GET; never raises.  Keeps the exact received bytes (also of an HTTP error or a body cut short)."""
    t_req, m_req, pf_req = _clock()
    obs: dict[str, Any] = {"method": "GET", "url": url, "t_req": t_req, "m_req": m_req, "pf_req": pf_req,
                           "status": None, "headers": {}, "complete": False}
    chunks: list[bytes] = []
    resp = None
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "recorder-v4", "Accept": "application/json"})
        try:
            resp = urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as e:      # an HTTP error still has a status, headers and a body
            resp = e
        obs["status"] = getattr(resp, "status", None) or getattr(resp, "code", None)
        hdrs = getattr(resp, "headers", None)
        if hdrs is not None:
            obs["headers"] = {k.lower(): v for k, v in hdrs.items() if k.lower() in KEEP_HEADERS}
        while True:
            b = resp.read(1 << 16)
            if not b:
                break
            chunks.append(b)
        obs["complete"] = True
    except Exception as e:  # noqa: BLE001  (timeouts, resets, IncompleteRead: what arrived is kept)
        partial = getattr(e, "partial", None)
        if isinstance(partial, (bytes, bytearray)) and partial:
            chunks.append(bytes(partial))
        obs["error_type"] = type(e).__name__
        obs["error"] = str(e)[:300]
        obs["timeout"] = "timed out" in str(e).lower() or type(e).__name__ in ("timeout", "TimeoutError")
    finally:
        try:
            if resp is not None:
                resp.close()
        except Exception:  # noqa: BLE001
            pass
    body = b"".join(chunks)
    cl = (obs.get("headers") or {}).get("content-length")
    if obs["complete"] and cl is not None and cl.strip().isdigit() and int(cl) != len(body):
        obs["complete"] = False                                   # http.client returns a short body silently;
        # urllib does not decode Content-Encoding, so the received octets are the encoded ones Content-Length counts
        obs["error_type"] = "ContentLengthMismatch"
        obs["error"] = f"content-length {cl}, received {len(body)} bytes"
    obs["body_len"] = len(body)
    obs["body_sha256"] = hashlib.sha256(body).hexdigest()
    try:
        obs["body"] = body.decode("utf-8")                       # strict: exact bytes == body.encode("utf-8")
    except UnicodeDecodeError:
        obs["body_b64"] = base64.b64encode(body).decode("ascii")
    obs["t_resp"], obs["m_resp"], obs["pf_resp"] = _clock()
    return obs


def body_bytes(obs: dict) -> bytes:
    """The exact received body of an `http` record."""
    if "body_b64" in obs:
        return base64.b64decode(obs["body_b64"])
    return (obs.get("body") or "").encode("utf-8")


def looks_like_book(obs: dict, cid: str, asset: str) -> bool:
    """The recorder's retry decision only (the offline gate re-validates everything): a complete 200 whose JSON
    object names the requested asset and market and carries bids and asks lists."""
    if obs.get("status") != 200 or not obs.get("complete"):
        return False
    try:
        d = json.loads(body_bytes(obs))
    except ValueError:
        return False
    return (isinstance(d, dict) and str(d.get("asset_id")) == str(asset)
            and str(d.get("market", "")).lower() == str(cid).lower()
            and isinstance(d.get("bids"), list) and isinstance(d.get("asks"), list))


def parse_retry_after(v: Any, now: Optional[float] = None) -> Optional[float]:
    """Seconds to wait from a Retry-After value: delta-seconds or an HTTP-date (RFC 9110 10.2.3).  None for an
    absent, malformed, negative or non-finite value (the caller records it; it is never fatal)."""
    if v is None:
        return None
    text = str(v).strip()
    try:
        x = float(text)
        return x if math.isfinite(x) and x >= 0 else None
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return max(0.0, dt.timestamp() - (time.time() if now is None else now))


def _retry_after_s(obs: dict) -> Optional[float]:
    return parse_retry_after((obs.get("headers") or {}).get("retry-after"))


class _TokenBucket:
    def __init__(self, rate: float, burst: float) -> None:
        self.rate, self.burst = rate, burst
        self.tokens, self.last = burst, time.monotonic()

    def take(self, now: float) -> bool:
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True
        return False


class BookPoller:
    def __init__(self, put_tracked: Callable[..., tuple], *, period_s: float = 15.0, workers: int = 2,
                 queue_max: int = 64, rate: float = 1.0, burst: float = 4.0, timeout_s: float = 10.0,
                 retry_delays: tuple = (2.0, 5.0), cutoff_s: float = 40.0, snapshot_wait_s: float = 2.0,
                 getter: Callable[[str, float], dict] = http_get_raw, url: str = BOOK_URL,
                 tick_s: float = 0.05) -> None:
        self.put = put_tracked
        self.period_s, self.n_workers, self.queue_max = period_s, workers, queue_max
        self.timeout_s, self.retry_delays, self.cutoff_s = timeout_s, tuple(retry_delays), cutoff_s
        self.snapshot_wait_s, self.get, self.url, self.tick_s = snapshot_wait_s, getter, url, tick_s
        self.bucket = _TokenBucket(rate, burst)
        self._lock = threading.Lock()
        self._ids = itertools.count(1)
        self._series: dict[tuple, dict] = {}          # (cid, asset) -> series state
        self._markets: dict[str, dict] = {}           # cid -> {"mkt", "feeds": [...], "end_m", "end_fired"}
        self._triggers: list[dict] = []               # lifecycle triggers not yet due
        self._jobs: dict[int, dict] = {}              # open logical polls (queued or in flight)
        self._inflight_assets: set = set()
        self._deferred_until: dict[str, int] = {}     # asset -> monotonic_ns (Retry-After)
        self._retired_cids: set = set()               # QMS #108 A: finished markets released from memory (ids only)
        self._work: queue.Queue = queue.Queue()
        self._idle = workers
        self.ledger = {"created": 0, "coalesced": 0, "refused": 0, **{s: 0 for s in TERMINAL_STATES},
                       "attempts_started": 0, "attempts_recorded": 0, "attempts_timed_out": 0,
                       "attempts_transport_error": 0, "attempts_incomplete": 0, "record_rejected": 0}
        self._stop = threading.Event()
        self._sched = threading.Thread(target=self._loop, name="book-sched", daemon=True)
        self._threads = [threading.Thread(target=self._worker, name=f"book-http-{i}", daemon=True)
                         for i in range(workers)]
        self.stopped_clean: Optional[bool] = None

    # ------------------------------------------------------------------ evidence
    def _record(self, kind: str, payload: dict, t: Optional[float] = None, m: Optional[int] = None) -> None:
        o, ok = self.put("book", "BOOK", 0, kind, payload, t=t, m=m)
        if not ok:
            self.ledger["record_rejected"] += 1     # the sink also records the loss interval

    def _epochs(self, cid: str) -> dict:
        """Epoch and connection state of every WS connection attached to the market (A3)."""
        out = {}
        for f in (self._markets.get(cid) or {}).get("feeds", []):
            try:
                out[f.name] = {"e": f.epoch, "connected": f.connected}
            except Exception:  # noqa: BLE001
                out[getattr(f, "name", "?")] = {"e": None, "connected": None}
        return out

    # ------------------------------------------------------------------ registration (main / WS threads)
    def start(self) -> None:
        self._sched.start()
        for th in self._threads:
            th.start()

    def register(self, mkt: dict) -> None:
        """At capture start: a poll series for both assets, the registration trigger and the window-end trigger."""
        cid = mkt["condition_id"]
        now_w, now_m = time.time(), time.monotonic_ns()
        with self._lock:
            if cid in self._markets or cid in self._retired_cids:      # a released market stays registered-once
                return
            end_m = now_m + int((float(mkt["end_ts"]) - now_w) * 1e9)
            self._markets[cid] = {"mkt": mkt, "feeds": [], "end_m": end_m}
            for asset in (str(mkt["up_token"]), str(mkt["dn_token"])):
                self._series[(cid, asset)] = {"cid": cid, "asset": asset, "t0": now_m, "k": 0, "active": True}
                self._record("poll", {"event": "series_start", "cid": cid, "asset": asset, "slug": mkt["slug"],
                                      "window_ts": mkt["window_ts"], "end_ts": mkt["end_ts"],
                                      "period_s": self.period_s, "t0_m": now_m}, t=now_w, m=now_m)
                self._make_periodic(cid, asset, now_m)
                self._create(cid, asset, "registration", now_m)
                if end_m > now_m:
                    self._triggers.append({"reason": "window_end", "cid": cid, "asset": asset, "due_m": end_m})

    def attach(self, cid: str, feed: Any) -> None:
        """A WS connection of this market (primary or backup) whose epochs are recorded with every attempt."""
        with self._lock:
            m = self._markets.get(cid)
            if m is not None and feed not in m["feeds"]:
                m["feeds"].append(feed)

    def reconnected(self, cid: str, feed: Any, epoch: int) -> None:
        """Called from a WS thread when a connection opens a new epoch: only appends triggers (no I/O)."""
        open_m = time.monotonic_ns()
        with self._lock:
            m = self._markets.get(cid)
            if m is None:
                return
            for asset in (str(m["mkt"]["up_token"]), str(m["mkt"]["dn_token"])):
                self._triggers.append({"reason": "reconnect", "cid": cid, "asset": asset, "feed": feed,
                                       "feed_name": feed.name, "epoch": epoch,
                                       "due_m": open_m + int(self.snapshot_wait_s * 1e9)})

    def unregister(self, cid: str) -> None:
        """At reap: no further periodic slots; already created polls (including window_end) continue."""
        now_w, now_m = time.time(), time.monotonic_ns()
        with self._lock:
            m = self._markets.get(cid)
            if m is None:
                return
            m["unregistered"] = True
            for key, s in self._series.items():
                if key[0] == cid and s["active"]:
                    self._make_periodic(key[0], key[1], now_m)     # rev6b (QMS #104 P2a): every slot due by the
                    s["active"] = False                            # scheduling end exists, then the end is recorded
                    self._record("poll", {"event": "series_end", "cid": cid, "asset": key[1], "slots": s["k"],
                                          "end_m": now_m, "reason": "unregistered"}, t=now_w, m=now_m)
            keep = []
            for trig in self._triggers:
                if trig["cid"] == cid and trig["reason"] == "reconnect":
                    self._record("poll", {"event": "trigger_dropped_unregistered", "cid": cid, "asset": trig["asset"],
                                          "reason": "reconnect", "feed": trig["feed_name"], "epoch": trig["epoch"]})
                    continue
                keep.append(trig)
            self._triggers = keep

    # ------------------------------------------------------------------ logical polls (caller holds _lock)
    def _make_periodic(self, cid: str, asset: str, now_m: int) -> None:
        s = self._series[(cid, asset)]
        while s["active"] and s["t0"] + int(s["k"] * self.period_s * 1e9) <= now_m:
            due = s["t0"] + int(s["k"] * self.period_s * 1e9)
            self._create(cid, asset, "periodic", due, slot=s["k"])
            s["k"] += 1

    def _create(self, cid: str, asset: str, reason: str, due_m: int, slot: Optional[int] = None,
                extra: Optional[dict] = None) -> None:
        pid = next(self._ids)
        self.ledger["created"] += 1
        base = {"poll_id": pid, "cid": cid, "asset": asset, "reason": reason, "slot": slot, "due_m": due_m,
                **(extra or {})}
        for j in self._jobs.values():                 # coalesce into a queued, not yet started poll of this asset
            if (j["asset"] == asset and j["cid"] == cid and j["attempt"] == 0 and j["state"] == "queued"
                    and not (slot is not None and j["slot"] is not None)):
                j["reasons"].append(reason)
                if slot is not None:
                    j["slot"] = slot
                self.ledger["coalesced"] += 1
                self._record("poll", {"event": "coalesced", **base, "into": j["poll_id"]})
                return
        open_polls = sum(1 for j in self._jobs.values() if j["state"] in ("queued", "inflight"))
        if open_polls >= self.queue_max:
            self.ledger["refused"] += 1
            self._record("poll", {"event": "refused", **base, "open_polls": open_polls})
            return
        self._jobs[pid] = {"poll_id": pid, "cid": cid, "asset": asset, "reasons": [reason], "slot": slot,
                           "due_m": due_m, "attempt": 0, "next_m": due_m, "state": "queued", **(extra or {})}
        self._record("poll", {"event": "created", **base})

    def _terminal(self, job: dict, state: str, **kw: Any) -> None:
        job["state"] = state
        self.ledger[state] += 1
        self._jobs.pop(job["poll_id"], None)
        self._record("poll", {"event": "terminal", "state": state, "poll_id": job["poll_id"], "cid": job["cid"],
                              "asset": job["asset"], "reasons": list(job["reasons"]), "slot": job["slot"],
                              "attempts": job["attempt"], "due_m": job["due_m"], **kw})

    # ------------------------------------------------------------------ scheduler thread
    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._tick(time.monotonic_ns())
            except Exception as e:  # noqa: BLE001  (never die silently; the WS collector is unaffected)
                self._record("poll", {"event": "scheduler_error", "error": type(e).__name__ + ": " + str(e)[:200]})
            self._stop.wait(self.tick_s)

    def _snapshot_seen(self, trig: dict) -> bool:
        seen = getattr(trig["feed"], "_first_book_m", None) or {}
        return trig["epoch"] in seen

    def _tick(self, now_m: int) -> None:
        with self._lock:
            for (cid, asset), s in self._series.items():
                if s["active"]:
                    self._make_periodic(cid, asset, now_m)
            keep = []
            for trig in self._triggers:
                ready = trig["due_m"] <= now_m or (trig["reason"] == "reconnect" and self._snapshot_seen(trig))
                if not ready:
                    keep.append(trig)
                    continue
                extra = {"feed": trig["feed_name"], "epoch": trig["epoch"],
                         "snapshot_seen": self._snapshot_seen(trig)} if trig["reason"] == "reconnect" else None
                self._create(trig["cid"], trig["asset"], trig["reason"], min(trig["due_m"], now_m), extra=extra)
            self._triggers = keep
            for job in sorted(self._jobs.values(), key=lambda j: (j["next_m"], j["poll_id"])):
                if job["state"] != "queued" or job["next_m"] > now_m:
                    continue
                if now_m - job["due_m"] > int(self.cutoff_s * 1e9):
                    self._terminal(job, "expired" if job["attempt"] == 0 else "failed",
                                   why="no attempt could start within the cutoff after the due time")
                    continue
                if job["asset"] in self._inflight_assets or self._idle <= 0:
                    continue
                if self._deferred_until.get(job["asset"], 0) > now_m:
                    continue
                if not self.bucket.take(now_m / 1e9):
                    break
                job["attempt"] += 1
                job["state"] = "inflight"
                self._inflight_assets.add(job["asset"])
                self._idle -= 1
                self.ledger["attempts_started"] += 1
                self._work.put((job, self._epochs(job["cid"])))
            self._retire_finished()

    def _retire_finished(self) -> None:
        """QMS #108 A (caller holds _lock): release the in-memory state of a market that can no longer produce or
        finish a poll -- unregistered (series ended), no open logical poll (queued or in flight), no pending trigger
        (window_end included) and none of its attached WS connections has a running thread (so no late reconnect
        can refer to it).  Without this, every reaped market kept its series, its record and the references to its
        WS connection objects (with their book state) for the life of the process.  Only memory is released: the
        recorded evidence, the ledger and the poll accounting are unchanged; any doubt keeps the market."""
        for cid, m in list(self._markets.items()):
            if not m.get("unregistered"):
                continue
            if any(j["cid"] == cid for j in self._jobs.values()) or any(t["cid"] == cid for t in self._triggers):
                continue
            try:
                if any(f.alive_threads() for f in m["feeds"]):
                    continue
            except Exception:  # noqa: BLE001  (a connection that cannot report its threads is kept)
                continue
            for asset in (str(m["mkt"]["up_token"]), str(m["mkt"]["dn_token"])):
                self._series.pop((cid, asset), None)
                self._deferred_until.pop(asset, None)
            del self._markets[cid]
            self._retired_cids.add(cid)

    # ------------------------------------------------------------------ HTTP workers
    def _worker(self) -> None:
        while True:
            item = self._work.get()
            if item is None:
                return
            job, epochs_req = item
            try:
                obs = self.get(self.url.format(asset=job["asset"]), self.timeout_s)
            except Exception as e:  # noqa: BLE001  (a getter bug must not leak a job)
                obs = {"method": "GET", "url": self.url.format(asset=job["asset"]), "status": None,
                       "complete": False, "error_type": type(e).__name__, "error": str(e)[:300], "body_len": 0,
                       "body_sha256": hashlib.sha256(b"").hexdigest(), "body": ""}
                obs["t_resp"], obs["m_resp"], obs["pf_resp"] = _clock()
            with self._lock:
                try:
                    self._finish(job, obs, epochs_req)
                except Exception as e:  # noqa: BLE001  (rev6b P4: never kill a worker; close the poll as failed)
                    self._record("poll", {"event": "finish_error", "poll_id": job["poll_id"],
                                          "error": type(e).__name__ + ": " + str(e)[:200]})
                    if not job.get("_released"):
                        self._inflight_assets.discard(job["asset"])
                        self._idle += 1
                    if job["poll_id"] in self._jobs:
                        self._terminal(job, "failed", why="internal error while finishing the attempt")

    def _finish(self, job: dict, obs: dict, epochs_req: dict) -> None:
        """Record the attempt first, then decide (caller holds _lock)."""
        rec = {**obs, "poll_id": job["poll_id"], "attempt": job["attempt"], "cid": job["cid"], "asset": job["asset"],
               "reasons": list(job["reasons"]), "slot": job["slot"], "due_m": job["due_m"],
               "epochs_req": epochs_req, "epochs_resp": self._epochs(job["cid"])}
        self._record("http", rec, t=obs.get("t_resp"), m=obs.get("m_resp"))
        self.ledger["attempts_recorded"] += 1
        self._inflight_assets.discard(job["asset"])
        self._idle += 1
        job["_released"] = True
        if obs.get("timeout"):
            self.ledger["attempts_timed_out"] += 1
        if obs.get("status") is None:
            self.ledger["attempts_transport_error"] += 1
        elif not obs.get("complete"):
            self.ledger["attempts_incomplete"] += 1
        status = obs.get("status")
        if looks_like_book(obs, job["cid"], job["asset"]):
            self._terminal(job, "completed", status=status)
            return
        if status is not None and 400 <= status < 500 and status != 429:    # QMS #104r2 E2: no retry, even when
            self._terminal(job, "completed_unavailable", status=status)  # the body was incomplete (counted above)
            return
        now_m = time.monotonic_ns()
        ra = _retry_after_s(obs)
        if ra is None and (obs.get("headers") or {}).get("retry-after") is not None:
            self._record("poll", {"event": "retry_after_unparsed", "poll_id": job["poll_id"],
                                  "value": str(obs["headers"]["retry-after"])[:80]})
        if ra is not None:
            self._deferred_until[job["asset"]] = max(self._deferred_until.get(job["asset"], 0),
                                                     now_m + int(ra * 1e9))
        n = job["attempt"]
        if n - 1 >= len(self.retry_delays):
            self._terminal(job, "failed", status=status, why="retry budget spent")
            return
        nxt = now_m + int(max(self.retry_delays[n - 1], ra or 0.0) * 1e9)
        if nxt - job["due_m"] > int(self.cutoff_s * 1e9):
            self._terminal(job, "failed", status=status, why="next retry would start after the cutoff")
            return
        job["state"], job["next_m"], job["_released"] = "queued", nxt, False

    # ------------------------------------------------------------------ status and shutdown
    def status(self) -> dict:
        with self._lock:
            return {"ledger": dict(self.ledger), "open_polls": len(self._jobs), "triggers_waiting": len(self._triggers),
                    "series_active": sum(1 for s in self._series.values() if s["active"]),
                    "inflight": len(self._inflight_assets), "idle_workers": self._idle,
                    "markets_held": len(self._markets), "markets_released": len(self._retired_cids)}   # QMS #108 A

    def closes(self, led: Optional[dict] = None, pending: int = 0) -> bool:
        """Logical polls: created == coalesced + terminal + pending (refused polls are never created as jobs, so
        created counts them too); attempts: started == recorded."""
        led = led or self.ledger
        terminal = sum(led[s] for s in TERMINAL_STATES)
        return (led["created"] == led["coalesced"] + led["refused"] + terminal + pending
                and led["attempts_started"] == led["attempts_recorded"])

    def stop(self, timeout: float = 30.0) -> bool:
        """Stop scheduling, let in-flight attempts finish (bounded), close every open poll as skipped_shutdown and
        publish the closed ledger.  False when a worker or the scheduler did not end (not a clean shutdown)."""
        deadline = time.monotonic() + timeout                     # rev 7: one deadline for the whole stop
        self._stop.set()
        self._sched.join(timeout=max(0.0, deadline - time.monotonic()))
        while time.monotonic() < deadline:
            with self._lock:
                if not self._inflight_assets:
                    break
            time.sleep(0.05)
        for _ in self._threads:
            self._work.put(None)
        for th in self._threads:
            th.join(timeout=max(0.0, deadline - time.monotonic()))
        alive = [th.name for th in [self._sched] + self._threads if th.is_alive()]
        with self._lock:
            stop_w, stop_m = time.time(), time.monotonic_ns()     # rev6b (QMS #104 P2a): the scheduling-stop clock
            for (cid, asset), s in self._series.items():
                if s["active"]:
                    self._make_periodic(cid, asset, stop_m)
                    s["active"] = False
                    self._record("poll", {"event": "series_end", "cid": cid, "asset": asset, "slots": s["k"],
                                          "end_m": stop_m, "reason": "shutdown"}, t=stop_w, m=stop_m)
            for job in list(self._jobs.values()):
                if job["state"] == "queued":
                    self._terminal(job, "skipped_shutdown")
            for trig in self._triggers:
                self._record("poll", {"event": "trigger_dropped_shutdown", "cid": trig["cid"], "asset": trig["asset"],
                                      "reason": trig["reason"]})
            pending = len(self._jobs)
            ok = not alive and pending == 0 and self.closes(pending=pending)
            summary = {"ledger": dict(self.ledger), "pending": pending, "closes": self.closes(pending=pending),
                       "threads_alive": alive, "triggers_dropped_at_shutdown": len(self._triggers),
                       "scheduling_stop_m": stop_m}
            self._triggers = []
            self._record("poll_summary", summary)
        self.stopped_clean = ok
        self.summary = summary
        return ok

