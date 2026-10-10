"""recorder_v2/recorder.py — event-driven sub-second market recorder (T1_RECORDER_V2).

Captures, continuously and event-driven (timestamps at PACKET RECEIVE, monotonic
clock + wall anchor), three streams into ONE rotating JSONL event log:

  * PM_BOOK : Polymarket CLOB order book (public /ws/market) for the active m15 BTC
              up/down market — both legs (UP/DN), BBO + top-N depth. Market discovery
              rolls each 15-min window; the NEXT window's feed is opened BEFORE the
              current one ends, so the window boundary is never gapped.
  * BIN     : BTC spot via Binance websocket (btcusdt@bookTicker) — sub-100ms cadence.
  * CB      : BTC spot via Coinbase websocket (ticker channel) — backup source.

Known traps handled (each cost real debugging before — see project memory):
  * Venue WS subscriptions drop SILENTLY -> heartbeat + per-feed staleness detection
    (no book event for --staleness-s on an ACTIVE market = assume dead) + automatic
    close/resubscribe reconnect, every reconnect logged with the gap it covered.
  * Window rollover -> overlapping feeds (prefetch the next window ahead of the boundary).
  * Clock -> every event carries recv_wall (epoch) + recv_mono_ns (monotonic); the
    session header records the wall<->monotonic anchor + best-effort NTP status.
  * OneDrive -> default output is a NON-OneDrive path (local disk); configurable.

Self-contained: the only third-party dependency is `websocket-client`
(`pip install websocket-client`). Discovery + book maintenance are vendored (small,
stable extracts of v10/live_test/stage0d_book_capture.py) so this folder ships alone.

Companion tools in this folder:
  * resample_to_legacy.py  -> event log to the 57-col market_data_BTC_*.csv legacy grid.
  * verify_capture.py      -> acceptance evidence (inter-event p50, gaps, boundary coverage).
"""
from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import pathlib
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from typing import Any, Callable, Optional

SCHEMA_VERSION = 3   # 3 (2026-09-15): adds PM_TRADE / PM_TRADE_REJECT rows; feed_start gains tokens_up_dn;
                     # window_reap and heartbeat snapshots gain 'trades'. PM_BOOK/BIN/CB row formats unchanged.
PM_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
GAMMA_EVENTS = "https://gamma-api.polymarket.com/events"
DEFAULT_SERIES = "Bitcoin Up or Down"
DEFAULT_OUT_DIR = r"C:\polybot_recorder\raw"   # NON-OneDrive local disk (see RUNBOOK)


# ---------------------------------------------------------------------------
# small utils
# ---------------------------------------------------------------------------
def _to_float(x: Any) -> Optional[float]:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _utc_daystr(wall: float) -> str:
    return time.strftime("%Y%m%d", time.gmtime(wall))


def _pct(xs: list[float], q: float) -> float:
    if not xs:
        return float("nan")
    s = sorted(xs)
    i = max(0, min(len(s) - 1, round(q * (len(s) - 1))))
    return s[i]


# ---------------------------------------------------------------------------
# event log: append-only JSONL, thread-safe (many WS threads write), rotate on
# UTC-day change, optional gzip-on-rotate (done off the write path).
# ---------------------------------------------------------------------------
class EventLog:
    def __init__(self, out_dir: str | os.PathLike[str], session_id: str, *,
                 gzip_rotate: bool = False) -> None:
        self.dir = pathlib.Path(out_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.session_id = session_id
        self.gzip_rotate = gzip_rotate
        self._lock = threading.Lock()
        self._fh = None
        self._day = None
        self._path: Optional[pathlib.Path] = None
        self._open_for_day(_utc_daystr(time.time()))

    def _open_for_day(self, day: str) -> None:
        self._path = self.dir / f"recorder_{self.session_id}_{day}.jsonl"
        self._fh = self._path.open("a", encoding="utf-8")
        self._day = day

    def _rotate(self, new_day: str) -> None:
        old = self._path
        try:
            if self._fh is not None:
                self._fh.close()
        finally:
            self._open_for_day(new_day)
        if old is not None and self.gzip_rotate:
            threading.Thread(target=self._gzip_file, args=(old,), daemon=True).start()

    @staticmethod
    def _gzip_file(path: pathlib.Path) -> None:
        try:
            gz = path.with_suffix(path.suffix + ".gz")
            with path.open("rb") as fin, gzip.open(gz, "wb", compresslevel=6) as fout:
                shutil.copyfileobj(fin, fout, length=1024 * 1024)
            path.unlink()
        except Exception:  # noqa: BLE001  (rotation compression is best-effort)
            pass

    def log(self, payload: dict[str, Any]) -> None:
        line = json.dumps(payload, separators=(",", ":"), default=str) + "\n"
        day = _utc_daystr(payload.get("t") or time.time())
        with self._lock:
            if day != self._day:
                self._rotate(day)
            self._fh.write(line)
            self._fh.flush()

    def current_path(self) -> Optional[pathlib.Path]:
        return self._path

    def close(self) -> None:
        with self._lock:
            if self._fh is not None:
                try:
                    self._fh.flush()
                finally:
                    self._fh.close()
                    self._fh = None


# ---------------------------------------------------------------------------
# order book maintenance (vendored from stage0d_book_capture.BookState)
# ---------------------------------------------------------------------------
class BookState:
    """Maintains bids/asks per token from snapshot + price_change events."""

    def __init__(self) -> None:
        self.bids: dict[str, list[tuple[float, float]]] = {}
        self.asks: dict[str, list[tuple[float, float]]] = {}

    def apply_snapshot(self, tok: str, bids: Any, asks: Any) -> None:
        self.bids[tok] = self._levels(bids, reverse=True)
        self.asks[tok] = self._levels(asks, reverse=False)

    def apply_change(self, tok: str, side: str, price: float, size: float) -> None:
        book = self.bids if side == "BUY" else self.asks
        levels = [(p, s) for p, s in book.get(tok, []) if abs(p - price) > 1e-12]
        if size > 0:
            levels.append((price, size))
        levels.sort(key=lambda x: x[0], reverse=(side == "BUY"))
        book[tok] = levels

    def bbo_depth(self, tok: str, n: int) -> dict[str, Any]:
        bids = self.bids.get(tok, [])
        asks = self.asks.get(tok, [])
        bb = bids[0][0] if bids else None
        ba = asks[0][0] if asks else None
        both = bb is not None and ba is not None
        mid = (bb + ba) / 2.0 if both else None
        spread = (ba - bb) if both else None
        return {"best_bid": bb, "best_ask": ba,
                "mid": (round(mid, 5) if mid is not None else None),
                "spread": (round(spread, 5) if spread is not None else None),
                "crossed": bool(both and ba < bb),
                "bids": [[round(p, 5), s] for p, s in bids[:n]],
                "asks": [[round(p, 5), s] for p, s in asks[:n]]}

    @staticmethod
    def _levels(raw: Any, *, reverse: bool) -> list[tuple[float, float]]:
        out: list[tuple[float, float]] = []
        for it in (raw or []):
            if isinstance(it, dict):
                p, s = _to_float(it.get("price")), _to_float(it.get("size"))
            elif isinstance(it, (list, tuple)) and len(it) >= 2:
                p, s = _to_float(it[0]), _to_float(it[1])
            else:
                p = s = None
            if p is not None and s is not None and s > 0:
                out.append((p, s))
        out.sort(key=lambda x: x[0], reverse=reverse)
        return out


# ---------------------------------------------------------------------------
# market discovery (vendored + enriched from stage0d.discover_active_market:
# returns slug + window_ts + span_min so downstream needs no second Gamma hit)
# ---------------------------------------------------------------------------
def _question_span_minutes(q: str) -> Optional[int]:
    m = re.search(r"(\d{1,2}):(\d{2})\s*(AM|PM)\s*-\s*(\d{1,2}):(\d{2})\s*(AM|PM)", q, re.I)
    if not m:
        return None
    h1, m1, ap1, h2, m2, ap2 = m.groups()

    def mins(h: str, mm: str, ap: str) -> int:
        hh = int(h) % 12
        if ap.upper() == "PM":
            hh += 12
        return hh * 60 + int(mm)

    return (mins(h2, m2, ap2) - mins(h1, m1, ap1)) % (24 * 60)


def discover_active_market(series: str, exclude_condition: Optional[str],
                           span_min: int) -> Optional[dict[str, Any]]:
    """Soonest-ending OPEN `btc-updown-<span>m-<ts>` market (excluding
    `exclude_condition`). Deterministic per-window slug scan (the bulk endpoint
    surfaces zombie markets — see stage0d note). Returns dict with condition_id,
    up_token, dn_token, slug, window_ts, span_min, end_ts, question — or None."""
    import datetime as dt

    span = int(span_min)
    base = max(60, span * 60)
    slug_prefix = f"btc-updown-{span}m-"
    now = time.time()
    best: Optional[dict[str, Any]] = None
    available: list[tuple[str, Optional[int]]] = []
    discover_active_market.last_error = None            # type: ignore[attr-defined]
    for off in range(0, 6):
        ts = (int(now // base) + off) * base
        slug = f"{slug_prefix}{int(ts)}"
        url = f"{GAMMA_EVENTS}?slug={slug}"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (recorder-v2)"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                data = json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:  # noqa: BLE001
            discover_active_market.last_error = repr(e)[:200]   # type: ignore[attr-defined]
            continue
        if not data:
            continue
        ev = data[0] if isinstance(data, list) else data
        markets = ev.get("markets") if isinstance(ev, dict) else None
        if not markets:
            continue
        m = markets[0]
        q = str(m.get("question") or "")
        available.append((q, _question_span_minutes(q)))
        if m.get("closed") or not m.get("acceptingOrders", True):
            continue
        cid = m.get("conditionId") or m.get("condition_id")
        if not cid or cid == exclude_condition:
            continue
        toks = m.get("clobTokenIds") or m.get("clob_token_ids")
        if isinstance(toks, str):
            try:
                toks = json.loads(toks)
            except Exception:  # noqa: BLE001
                toks = None
        if not (isinstance(toks, list) and len(toks) >= 2):
            continue
        end_raw = m.get("endDate") or m.get("end_date_iso") or m.get("endDateIso")
        end_ts = None
        if end_raw:
            try:
                end_ts = dt.datetime.fromisoformat(str(end_raw).replace("Z", "+00:00")).timestamp()
            except Exception:  # noqa: BLE001
                end_ts = None
        # Prefer the deterministic slug boundary for window_ts/end_ts (robust even
        # if Gamma's endDate is malformed); fall back to Gamma's endDate.
        window_ts = int(ts)
        slug_end = window_ts + span * 60
        if end_ts is None:
            end_ts = float(slug_end)
        if end_ts <= now:
            continue
        cand = {"condition_id": str(cid), "up_token": str(toks[0]), "dn_token": str(toks[1]),
                "slug": slug, "window_ts": window_ts, "span_min": span,
                "end_ts": float(end_ts), "question": q}
        if best is None or cand["end_ts"] < best["end_ts"]:
            best = cand
    discover_active_market.available = available[:12]           # type: ignore[attr-defined]
    return best


# ---------------------------------------------------------------------------
# WS feed base — one reconnecting connection with staleness-forced reconnect
# ---------------------------------------------------------------------------
class WsFeed:
    def __init__(self, *, name: str, url: str, log: Callable[[dict], None],
                 ping_interval: int = 10, ping_timeout: int = 8) -> None:
        from websocket import WebSocketApp  # optional dependency (websocket-client)
        self._App = WebSocketApp
        self.name = name
        self.url = url
        self.log = log
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._ws: Any = None
        self._thread: Optional[threading.Thread] = None
        self._running = False
        self._connected = threading.Event()
        self._last_event_mono: Optional[float] = None
        self._started_mono: Optional[float] = None
        self._reconnects = 0
        self._events = 0
        self._last_force_mono = 0.0
        self._lock = threading.Lock()

    # --- subclass hooks ---
    def _subscribe_payload(self) -> Optional[dict]:
        return None

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        raise NotImplementedError

    # --- shared state ---
    def _touch(self) -> None:
        with self._lock:
            self._last_event_mono = time.monotonic()
            self._events += 1

    def last_age_s(self) -> Optional[float]:
        with self._lock:
            le = self._last_event_mono
        return None if le is None else max(0.0, time.monotonic() - le)

    def since_start_s(self) -> Optional[float]:
        with self._lock:
            st = self._started_mono
        return None if st is None else max(0.0, time.monotonic() - st)

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    @property
    def reconnects(self) -> int:
        return self._reconnects

    @property
    def events(self) -> int:
        return self._events

    # --- websocket callbacks (run on the WS thread) ---
    def _on_open(self, ws: Any) -> None:
        self._connected.set()
        payload = self._subscribe_payload()
        if payload is not None:
            try:
                ws.send(json.dumps(payload))
            except Exception as e:  # noqa: BLE001
                self.log({"t": time.time(), "ev": "subscribe_error", "feed": self.name, "err": repr(e)[:160]})
        self.log({"t": time.time(), "ev": "ws_open", "feed": self.name, "subscribed": payload is not None})

    def _on_message(self, _ws: Any, message: str) -> None:
        recv_mono_ns = time.monotonic_ns()
        recv_wall = time.time()
        if not message or message in ("PING", "PONG", "{}"):
            return
        try:
            self._handle(message, recv_wall, recv_mono_ns)
        except Exception as e:  # noqa: BLE001  (never let a parse bug kill the feed)
            self.log({"t": recv_wall, "ev": "parse_error", "feed": self.name, "err": repr(e)[:160]})

    def _on_error(self, _ws: Any, err: Any) -> None:
        self.log({"t": time.time(), "ev": "ws_error", "feed": self.name, "err": repr(err)[:160]})

    def _on_close(self, _ws: Any, code: Any, msg: Any) -> None:
        self._connected.clear()
        self.log({"t": time.time(), "ev": "ws_close", "feed": self.name,
                  "code": code, "msg": str(msg)[:120]})

    def _run(self) -> None:
        first = True
        while self._running:
            if not first:
                self._reconnects += 1
                self.log({"t": time.time(), "ev": "ws_reconnect", "feed": self.name, "n": self._reconnects})
            first = False
            self._connected.clear()
            try:
                self._ws = self._App(self.url, on_open=self._on_open, on_message=self._on_message,
                                     on_error=self._on_error, on_close=self._on_close)
                self._ws.run_forever(ping_interval=self._ping_interval, ping_timeout=self._ping_timeout)
            except Exception as e:  # noqa: BLE001
                self.log({"t": time.time(), "ev": "ws_loop_error", "feed": self.name, "err": repr(e)[:160]})
            if self._running:
                time.sleep(1.5)

    def start(self, timeout: float = 10.0) -> bool:
        self._running = True
        with self._lock:
            self._started_mono = time.monotonic()
        self._thread = threading.Thread(target=self._run, name=self.name, daemon=True)
        self._thread.start()
        return self._connected.wait(timeout=timeout)

    def force_reconnect(self, reason: str, *, cooldown_s: float = 0.0) -> bool:
        """Close the socket so the run loop reconnects (fresh connection ->
        re-subscribe). Returns False if still within cooldown."""
        now = time.monotonic()
        if cooldown_s > 0 and (now - self._last_force_mono) < cooldown_s:
            return False
        self._last_force_mono = now
        self.log({"t": time.time(), "ev": "force_reconnect", "feed": self.name,
                  "reason": reason, "stale_s": self.last_age_s()})
        w = self._ws
        if w is not None:
            try:
                w.close()
            except Exception:  # noqa: BLE001
                pass
        return True

    def stop(self) -> None:
        self._running = False
        w = self._ws
        if w is not None:
            try:
                w.close()
            except Exception:  # noqa: BLE001
                pass
        if self._thread is not None:
            self._thread.join(timeout=2)


# ---------------------------------------------------------------------------
# spot feeds
# ---------------------------------------------------------------------------
class _SpotFeed(WsFeed):
    def __init__(self, *, name: str, url: str, log: Callable[[dict], None], throttle_ms: float) -> None:
        super().__init__(name=name, url=url, log=log)
        self._throttle_s = max(0.0, throttle_ms / 1000.0)
        self._last_emit = 0.0
        self._last_px: Optional[float] = None

    @property
    def last_px(self) -> Optional[float]:
        return self._last_px

    def _emit_ok(self, recv_wall: float) -> bool:
        if self._throttle_s <= 0:
            return True
        if (recv_wall - self._last_emit) >= self._throttle_s:
            self._last_emit = recv_wall
            return True
        return False


class BinanceFeed(_SpotFeed):
    """btcusdt@bookTicker: {"u":.., "b":bid, "B":bidQty, "a":ask, "A":askQty}. No
    exchange timestamp in bookTicker — the receive timestamp is authoritative."""

    def __init__(self, *, log: Callable[[dict], None], throttle_ms: float = 0.0) -> None:
        super().__init__(name="BIN", url=BINANCE_WS_URL, log=log, throttle_ms=throttle_ms)

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        d = json.loads(message)
        b, a = _to_float(d.get("b")), _to_float(d.get("a"))
        if b is None or a is None:
            return
        mid = (a + b) / 2.0
        self._last_px = mid
        self._touch()                    # connection-health touch on EVERY event (pre-throttle)
        if not self._emit_ok(recv_wall):
            return
        self.log({"t": recv_wall, "m": recv_mono_ns, "src": "BIN", "px": round(mid, 2),
                  "bid": b, "ask": a, "bid_sz": _to_float(d.get("B")), "ask_sz": _to_float(d.get("A"))})


class CoinbaseFeed(_SpotFeed):
    """Coinbase Exchange `ticker` channel: has price + best_bid/best_ask + exch time."""

    def __init__(self, *, log: Callable[[dict], None], throttle_ms: float = 0.0) -> None:
        super().__init__(name="CB", url=COINBASE_WS_URL, log=log, throttle_ms=throttle_ms)

    def _subscribe_payload(self) -> Optional[dict]:
        return {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        d = json.loads(message)
        if d.get("type") != "ticker":
            return
        px = _to_float(d.get("price"))
        if px is None:
            return
        self._last_px = px
        self._touch()
        if not self._emit_ok(recv_wall):
            return
        self.log({"t": recv_wall, "m": recv_mono_ns, "src": "CB", "px": px,
                  "bid": _to_float(d.get("best_bid")), "ask": _to_float(d.get("best_ask")),
                  "bid_sz": _to_float(d.get("best_bid_size")), "ask_sz": _to_float(d.get("best_ask_size")),
                  "exch": d.get("time")})


# ---------------------------------------------------------------------------
# Polymarket per-market book feed
# ---------------------------------------------------------------------------
_TXHASH_RE = re.compile(r"^0x[0-9a-f]{64}$")


class MarketBookFeed(WsFeed):
    def __init__(self, *, mkt: dict[str, Any], log: Callable[[dict], None], depth_n: int,
                 throttle_ms: float = 0.0) -> None:
        super().__init__(name=f"PM:{mkt['slug']}", url=PM_WS_URL, log=log)
        self.mkt = mkt
        self.depth_n = depth_n
        self.tokens = {str(mkt["up_token"]), str(mkt["dn_token"])}
        self._leg = {str(mkt["up_token"]): "UP", str(mkt["dn_token"]): "DN"}
        self.book = BookState()
        self._book_lock = threading.Lock()         # book is written on the WS thread, read on WS + keepalive threads
        self._throttle_s = max(0.0, throttle_ms / 1000.0)
        self._last_emit: dict[str, float] = {}
        self._seen: set[str] = set()               # tokens for which we have received a book
        # PM_TRADE accounting, reported in window_reap and heartbeat snapshots (schema v3)
        self.trade_stats: dict[str, int] = {"logged": 0, "rej_token": 0, "rej_field": 0,
                                            "no_txhash": 0, "inv_field": 0}

    def _throttled(self, tok: str, wall: float) -> bool:
        """True => skip logging (still within --pm-throttle-ms since the last logged
        line for this leg). BookState stays current regardless; deep-ladder churn that
        never moves the top is what this drops. 0 = log every change."""
        if self._throttle_s <= 0:
            self._last_emit[tok] = wall
            return False
        if (wall - self._last_emit.get(tok, 0.0)) >= self._throttle_s:
            self._last_emit[tok] = wall
            return False
        return True

    def _subscribe_payload(self) -> Optional[dict]:
        return {"assets_ids": sorted(self.tokens), "type": "market"}

    def _on_open(self, ws: Any) -> None:
        super()._on_open(ws)
        self.log({"t": time.time(), "ev": "pm_subscribe", "feed": self.name,
                  "cid": self.mkt["condition_id"], "slug": self.mkt["slug"],
                  "tokens": sorted(self.tokens)})

    def _log_book(self, tok: str, wall: float, mono_ns: int, exch_ts: Optional[float],
                  *, keepalive: bool) -> None:
        with self._book_lock:
            bd = self.book.bbo_depth(tok, self.depth_n)
        line = {"t": wall, "m": mono_ns, "src": "PM_BOOK",
                "cid": self.mkt["condition_id"], "slug": self.mkt["slug"],
                "wts": self.mkt["window_ts"], "span": self.mkt["span_min"],
                "leg": self._leg[tok], "exch": exch_ts,
                "bid": bd["best_bid"], "ask": bd["best_ask"],
                "bid_sz": (bd["bids"][0][1] if bd["bids"] else None),
                "ask_sz": (bd["asks"][0][1] if bd["asks"] else None),
                "mid": bd["mid"], "spread": bd["spread"], "xs": bd["crossed"],
                "bids": bd["bids"], "asks": bd["asks"]}
        if keepalive:
            line["k"] = 1              # synthetic snapshot (unchanged book) — excluded from #1 delta analysis
        self.log(line)

    def _on_trade(self, ev: dict[str, Any], wall: float, mono_ns: int, exch_ts: Optional[float],
                  tok: str) -> None:
        """Public trade event (`last_trade_price`, /ws/market): `side` is the TAKER's side;
        `transaction_hash` is the settlement transaction (present on 88/88 events in the 2026-09-15
        probe, documented as optional — recorded as null when absent). Logged as a PM_TRADE row that
        carries the RAW payload, so nothing the venue sent is lost to parsing; malformed secondary
        fields (timestamp, fee) are nulled and listed in `inv`; invalid primary fields (price, size,
        side) or an out-of-set token produce a PM_TRADE_REJECT row that also carries the payload.
        Health: a trade proves the socket alive, so it counts in `_touch()`; it never advances the
        book throttle clock (`_last_emit`), never touches BookState and never emits a PM_BOOK line.
        It DOES count for staleness supervision (a trade without a book change now defers a forced
        reconnect) — an intended behaviour change."""
        if tok not in self.tokens:
            self.trade_stats["rej_token"] += 1
            self.log({"t": wall, "m": mono_ns, "src": "PM_TRADE_REJECT", "why": "token",
                      "cid": self.mkt["condition_id"], "wts": self.mkt["window_ts"], "tok": tok, "raw": ev})
            return
        px, sz = _to_float(ev.get("price")), _to_float(ev.get("size"))
        side = str(ev.get("side") or "").upper()
        if (px is None or sz is None or not math.isfinite(px) or not math.isfinite(sz)
                or not (0.0 < px < 1.0) or sz <= 0.0 or side not in ("BUY", "SELL")):
            self.trade_stats["rej_field"] += 1
            self.log({"t": wall, "m": mono_ns, "src": "PM_TRADE_REJECT", "why": "field",
                      "cid": self.mkt["condition_id"], "wts": self.mkt["window_ts"],
                      "leg": self._leg[tok], "tok": tok, "raw": ev})
            return
        # secondary fields: normalized when valid, else None + listed in `inv` (raw kept in `raw`)
        inv: list[str] = []
        fee = _to_float(ev.get("fee_rate_bps"))
        if fee is None or not math.isfinite(fee) or fee < 0.0:
            fee = None
            inv.append("fee_bps")
        if exch_ts is None or not math.isfinite(exch_ts) or exch_ts <= 0.0:
            exch_ts = None
            inv.append("exch")
        txh: Optional[str] = str(ev.get("transaction_hash") or "").lower()
        if not _TXHASH_RE.match(txh or ""):
            txh = None
            self.trade_stats["no_txhash"] += 1
        if inv:
            self.trade_stats["inv_field"] += 1
        self._touch()
        self.trade_stats["logged"] += 1
        row: dict[str, Any] = {"t": wall, "m": mono_ns, "src": "PM_TRADE",
                               "cid": self.mkt["condition_id"], "slug": self.mkt["slug"],
                               "wts": self.mkt["window_ts"], "span": self.mkt["span_min"],
                               "leg": self._leg[tok], "tok": tok, "exch": exch_ts,
                               "side": side, "px": px, "sz": sz, "fee_bps": fee, "tx": txh, "raw": ev}
        if inv:
            row["inv"] = inv
        self.log(row)

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        data = json.loads(message)
        for ev in (data if isinstance(data, list) else [data]):
            if not isinstance(ev, dict):
                continue
            etype = str(ev.get("event_type") or ev.get("type") or "").lower()
            exch_ts = _to_float(ev.get("timestamp"))
            top = str(ev.get("asset_id") or ev.get("assetId") or "")
            if etype == "last_trade_price":
                self._on_trade(ev, recv_wall, recv_mono_ns, exch_ts, top)
                continue                       # trades never reach the book lock, throttle, or PM_BOOK
            touched: set[str] = set()
            with self._book_lock:
                if "bids" in ev or "asks" in ev or etype == "book":
                    if top in self.tokens:
                        self.book.apply_snapshot(top, ev.get("bids"), ev.get("asks"))
                        touched.add(top)
                elif etype == "price_change":
                    for ch in (ev.get("price_changes") or ev.get("changes") or []):
                        ct = str(ch.get("asset_id") or ch.get("assetId") or top or "")
                        if ct not in self.tokens:
                            continue
                        side = str(ch.get("side") or "").upper()
                        p, s = _to_float(ch.get("price")), _to_float(ch.get("size"))
                        if p is not None and s is not None and side in ("BUY", "SELL"):
                            self.book.apply_change(ct, side, p, s)
                            touched.add(ct)
                else:
                    continue
            for tok in touched:
                self._touch()                      # connection-health touch on every change (pre-throttle)
                self._seen.add(tok)
                if self._throttled(tok, recv_wall):
                    continue
                self._log_book(tok, recv_wall, recv_mono_ns, exch_ts, keepalive=False)

    def emit_keepalives(self, keepalive_s: float, now: float) -> int:
        """Re-log the current (unchanged) book for any leg idle > keepalive_s, so the
        event stream — and any forward-filled resample grid — never goes stale by more
        than keepalive_s even when the market is quiet (e.g. a window pinned near
        expiry) or briefly reconnecting. Called from the recorder's main loop. Marked
        k=1 so genuine-delta analysis ignores them. Returns lines emitted."""
        if keepalive_s <= 0:
            return 0
        n = 0
        for tok in list(self._seen):
            if (now - self._last_emit.get(tok, 0.0)) >= keepalive_s:
                self._last_emit[tok] = now
                self._log_book(tok, now, time.monotonic_ns(), None, keepalive=True)
                n += 1
        return n


# ---------------------------------------------------------------------------
# rolling window manager — keeps <=2 overlapping feeds per span so the 15-min
# boundary is never gapped, and supervises each active feed for silent drops.
# ---------------------------------------------------------------------------
class RollingManager:
    def __init__(self, *, log: Callable[[dict], None], depth_n: int, span_min: int,
                 series: str, staleness_s: float, prefetch_lead_s: float, linger_s: float,
                 spot_fn: Callable[[], Optional[float]], pm_throttle_ms: float = 0.0,
                 discover_fn: Callable[..., Optional[dict]] = discover_active_market) -> None:
        self.log = log
        self.depth_n = depth_n
        self.pm_throttle_ms = pm_throttle_ms
        self.span_min = span_min
        self.series = series
        self.staleness_s = staleness_s
        self.prefetch_lead_s = prefetch_lead_s
        self.linger_s = linger_s
        self.spot_fn = spot_fn
        self.discover_fn = discover_fn
        self.feeds: dict[str, MarketBookFeed] = {}
        self._window_opened: set[int] = set()
        self._misses = 0

    def _ensure(self, mkt: dict[str, Any]) -> None:
        cid = mkt["condition_id"]
        if cid in self.feeds:
            return
        feed = MarketBookFeed(mkt=mkt, log=self.log, depth_n=self.depth_n,
                              throttle_ms=self.pm_throttle_ms)
        ok = feed.start(timeout=10.0)
        self.feeds[cid] = feed
        self.log({"t": time.time(), "ev": "feed_start", "feed": feed.name, "cid": cid,
                  "slug": mkt["slug"], "window_ts": mkt["window_ts"], "span": mkt["span_min"],
                  "end_ts": mkt["end_ts"], "connected": ok, "question": mkt.get("question"),
                  "tokens_up_dn": [str(mkt["up_token"]), str(mkt["dn_token"])]})

    def tick(self) -> None:
        now = time.time()
        # 1) current window (soonest-ending open)
        cur = None
        try:
            cur = self.discover_fn(self.series, None, self.span_min)
        except Exception as e:  # noqa: BLE001
            self.log({"t": now, "ev": "discovery_error", "err": repr(e)[:160]})
        if cur is not None:
            self._misses = 0
            self._ensure(cur)
            # 2) prefetch NEXT window before this one ends -> overlap, no boundary gap
            if (cur["end_ts"] - now) < self.prefetch_lead_s:
                try:
                    nxt = self.discover_fn(self.series, cur["condition_id"], self.span_min)
                except Exception:  # noqa: BLE001
                    nxt = None
                if nxt is not None and nxt["condition_id"] not in self.feeds:
                    self.log({"t": now, "ev": "window_prefetch", "cur": cur["slug"], "next": nxt["slug"],
                              "secs_to_boundary": round(cur["end_ts"] - now, 1)})
                    self._ensure(nxt)
        else:
            self._misses += 1
            self.log({"t": now, "ev": "discovery_miss", "n": self._misses,
                      "last_error": getattr(self.discover_fn, "last_error", None)})
        # 3) log window_open (with the spot price at open) the first time each window is active
        for feed in self.feeds.values():
            wts = feed.mkt["window_ts"]
            if wts not in self._window_opened and now >= wts:
                self._window_opened.add(wts)
                self.log({"t": now, "ev": "window_open", "slug": feed.mkt["slug"], "wts": wts,
                          "span": feed.mkt["span_min"], "cid": feed.mkt["condition_id"],
                          "start_price": self.spot_fn()})
        # 4) reap feeds whose window ended (after a linger so late ticks are captured)
        for cid, feed in list(self.feeds.items()):
            if now > feed.mkt["end_ts"] + self.linger_s:
                feed.stop()
                del self.feeds[cid]
                self.log({"t": now, "ev": "window_reap", "feed": feed.name, "cid": cid,
                          "events": feed.events, "reconnects": feed.reconnects,
                          "trades": dict(feed.trade_stats)})
        # 5) staleness supervision — only ACTIVE windows (an un-opened prefetch may
        #    legitimately be silent). Silent-drop trap: force a reconnect. A fresh
        #    feed gets a grace period measured from FEED START (not window open) so
        #    a feed launched into an already-open window isn't reconnected on sight.
        for feed in self.feeds.values():
            start, end = feed.mkt["window_ts"], feed.mkt["end_ts"]
            if not (start <= now <= end):
                continue
            age = feed.last_age_s()
            since_start = feed.since_start_s() or 0.0
            if age is not None:
                stale = age > self.staleness_s
            else:
                stale = since_start > self.staleness_s          # never got a first event in grace window
            if not feed.connected and since_start > 5.0:
                stale = True                                    # disconnected beyond the brief connect window
            if stale:
                feed.force_reconnect("staleness", cooldown_s=self.staleness_s)

    def emit_keepalives(self, keepalive_s: float, now: float) -> int:
        total = 0
        for feed in list(self.feeds.values()):
            total += feed.emit_keepalives(keepalive_s, now)
        return total

    def snapshot(self) -> list[dict[str, Any]]:
        out = []
        for feed in self.feeds.values():
            out.append({"slug": feed.mkt["slug"], "connected": feed.connected,
                        "age_s": feed.last_age_s(), "events": feed.events,
                        "reconnects": feed.reconnects, "trades": dict(feed.trade_stats)})
        return out

    def stop_all(self) -> None:
        for feed in list(self.feeds.values()):
            feed.stop()
        self.feeds.clear()


# ---------------------------------------------------------------------------
# recorder orchestration
# ---------------------------------------------------------------------------
def _ntp_status() -> dict[str, Any]:
    """Best-effort OS time-sync status (recorded in the header for provenance).
    Windows -> w32tm; Linux/AWS -> timedatectl / chronyc."""
    info: dict[str, Any] = {"platform": sys.platform}
    if sys.platform.startswith("win"):
        try:
            out = subprocess.run(["w32tm", "/query", "/status"], capture_output=True,
                                 text=True, timeout=6)
            info["w32tm_rc"] = out.returncode
            info["w32tm"] = (out.stdout or out.stderr)[:600]
        except Exception as e:  # noqa: BLE001
            info["w32tm_error"] = repr(e)[:160]
    else:
        for cmd in (["timedatectl", "show"], ["chronyc", "tracking"]):
            try:
                out = subprocess.run(cmd, capture_output=True, text=True, timeout=6)
                if out.returncode == 0 and out.stdout:
                    info["timesync_cmd"] = " ".join(cmd)
                    info["timesync"] = out.stdout[:600]
                    break
            except Exception:  # noqa: BLE001
                continue
    return info


class Recorder:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.session_id = str(int(time.time()))
        self.evlog = EventLog(args.out_dir, self.session_id, gzip_rotate=args.gzip_rotate)
        self.log = self.evlog.log
        self.bin = BinanceFeed(log=self.log, throttle_ms=args.spot_throttle_ms)
        self.cb = CoinbaseFeed(log=self.log, throttle_ms=args.spot_throttle_ms)
        self.mgr = RollingManager(
            log=self.log, depth_n=args.depth_n, span_min=args.span_min, series=args.series,
            staleness_s=args.staleness_s, prefetch_lead_s=args.prefetch_lead_s,
            linger_s=args.linger_s, spot_fn=self.latest_spot, pm_throttle_ms=args.pm_throttle_ms)
        self.mgr5: Optional[RollingManager] = None
        if args.also_m5:
            self.mgr5 = RollingManager(
                log=self.log, depth_n=args.depth_n, span_min=5, series=args.series,
                staleness_s=args.staleness_s, prefetch_lead_s=min(args.prefetch_lead_s, 60.0),
                linger_s=args.linger_s, spot_fn=self.latest_spot, pm_throttle_ms=args.pm_throttle_ms)
        self._stop = threading.Event()

    def latest_spot(self) -> Optional[float]:
        pxs = [p for p in (self.bin.last_px, self.cb.last_px) if p is not None]
        return sum(pxs) / len(pxs) if pxs else None

    def request_stop(self, *_a) -> None:
        self._stop.set()

    def run(self) -> int:
        a = self.args
        anchor_wall = time.time()
        anchor_mono_ns = time.monotonic_ns()
        self.log({"t": anchor_wall, "ev": "session_start", "schema_version": SCHEMA_VERSION,
                  "session_id": self.session_id, "host": socket.gethostname(),
                  "anchor_wall": anchor_wall, "anchor_mono_ns": anchor_mono_ns,
                  "ntp": _ntp_status(), "out_dir": str(pathlib.Path(a.out_dir).resolve()),
                  "args": {k: v for k, v in vars(a).items()}})

        self.bin.start(timeout=10.0)
        self.cb.start(timeout=10.0)

        for sig in (signal.SIGINT, getattr(signal, "SIGBREAK", None), getattr(signal, "SIGTERM", None)):
            if sig is None:
                continue
            try:
                signal.signal(sig, self.request_stop)
            except (OSError, ValueError):
                pass

        deadline = (anchor_wall + a.duration_s) if a.duration_s > 0 else None
        drop_done = False
        last_hb = 0.0
        next_discovery = 0.0
        try:
            while not self._stop.is_set():
                now = time.time()
                if deadline is not None and now >= deadline:
                    self.log({"t": now, "ev": "duration_reached", "duration_s": a.duration_s})
                    break
                # discovery/roll cadence (Gamma polite polling); staleness supervision
                if now >= next_discovery:
                    self.mgr.tick()
                    if self.mgr5 is not None:
                        self.mgr5.tick()
                    next_discovery = now + a.discovery_poll_s
                # book keepalive: guarantee <= keepalive_s coverage cadence even when
                # a market is quiet / pinned near expiry (main loop is 0.25s)
                if a.book_keepalive_s > 0:
                    self.mgr.emit_keepalives(a.book_keepalive_s, now)
                    if self.mgr5 is not None:
                        self.mgr5.emit_keepalives(a.book_keepalive_s, now)
                # forced-disconnect self-test (acceptance #2 evidence)
                if a.drop_test_s > 0 and not drop_done and (now - anchor_wall) >= a.drop_test_s:
                    drop_done = True
                    self.log({"t": now, "ev": "drop_test_fire", "at_s": round(now - anchor_wall, 1)})
                    self.bin.force_reconnect("drop_test")
                    self.cb.force_reconnect("drop_test")
                    for feed in self.mgr.feeds.values():
                        feed.force_reconnect("drop_test")
                # heartbeat
                if (now - last_hb) >= a.heartbeat_s:
                    last_hb = now
                    self.log({"t": now, "ev": "heartbeat",
                              "bin": {"connected": self.bin.connected, "age_s": self.bin.last_age_s(),
                                      "events": self.bin.events, "reconnects": self.bin.reconnects},
                              "cb": {"connected": self.cb.connected, "age_s": self.cb.last_age_s(),
                                     "events": self.cb.events, "reconnects": self.cb.reconnects},
                              "spot": self.latest_spot(),
                              "m15_feeds": self.mgr.snapshot(),
                              "m5_feeds": (self.mgr5.snapshot() if self.mgr5 else []),
                              "file": str(self.evlog.current_path())})
                self._stop.wait(0.25)
        finally:
            self.log({"t": time.time(), "ev": "session_stop", "session_id": self.session_id})
            self.mgr.stop_all()
            if self.mgr5 is not None:
                self.mgr5.stop_all()
            self.bin.stop()
            self.cb.stop()
            self.evlog.close()
        return 0


def build_argparser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description="Recorder v2 — event-driven sub-second PM book + BTC spot capture.")
    ap.add_argument("--out-dir", default=os.environ.get("REC_OUT_DIR", DEFAULT_OUT_DIR),
                    help="raw event-log directory (default a NON-OneDrive local path).")
    ap.add_argument("--series", default=os.environ.get("REC_SERIES", DEFAULT_SERIES),
                    help="market series question substring (unused by slug discovery; kept for logs).")
    ap.add_argument("--span-min", type=int, default=15, help="primary window cadence in minutes (15).")
    ap.add_argument("--also-m5", action="store_true", help="ALSO capture the 5-min market (nice-to-have).")
    ap.add_argument("--depth-n", type=int, default=int(os.environ.get("REC_DEPTH_N", "15")),
                    help="top-N book depth levels to log per side.")
    ap.add_argument("--spot-throttle-ms", type=float, default=float(os.environ.get("REC_SPOT_THROTTLE_MS", "0")),
                    help="min ms between LOGGED spot events per source (0=log every event; "
                         "staleness/health still tracks every event). Use ~50 for multi-day runs.")
    ap.add_argument("--pm-throttle-ms", type=float, default=float(os.environ.get("REC_PM_THROTTLE_MS", "0")),
                    help="min ms between LOGGED book lines per leg (0=log every change; deep-ladder "
                         "churn dominates disk — use ~120 for multi-day runs; state stays current).")
    ap.add_argument("--book-keepalive-s", type=float, default=float(os.environ.get("REC_BOOK_KEEPALIVE_S", "1.0")),
                    help="re-log current book for any leg idle > this many s (guarantees coverage cadence "
                         "when a market is quiet/pinned; lines marked k=1; 0=off).")
    ap.add_argument("--staleness-s", type=float, default=float(os.environ.get("REC_STALENESS_S", "30")),
                    help="no book event for this many s on an ACTIVE market -> force reconnect.")
    ap.add_argument("--prefetch-lead-s", type=float, default=120.0,
                    help="open the NEXT window's feed this many s before the current ends.")
    ap.add_argument("--linger-s", type=float, default=10.0,
                    help="keep a feed this many s past its window end before reaping.")
    ap.add_argument("--discovery-poll-s", type=float, default=8.0,
                    help="seconds between discovery/roll + staleness supervision ticks.")
    ap.add_argument("--heartbeat-s", type=float, default=30.0, help="seconds between heartbeat log lines.")
    ap.add_argument("--gzip-rotate", action="store_true", help="gzip each day's file on UTC-day rotation.")
    ap.add_argument("--duration-s", type=float, default=0.0, help="stop after this many s (0=run forever).")
    ap.add_argument("--drop-test-s", type=float, default=0.0,
                    help="force one reconnect on every feed at this offset (acceptance #2 evidence; 0=off).")
    return ap


def main(argv: Optional[list[str]] = None) -> int:
    args = build_argparser().parse_args(list(argv) if argv is not None else None)
    print(json.dumps({"recorder_v2": "start", "out_dir": str(pathlib.Path(args.out_dir).resolve()),
                      "span_min": args.span_min, "also_m5": args.also_m5,
                      "spot_throttle_ms": args.spot_throttle_ms, "duration_s": args.duration_s},
                     indent=2), flush=True)
    rec = Recorder(args)
    rc = rec.run()
    print(json.dumps({"recorder_v2": "stopped", "session_id": rec.session_id,
                      "last_file": str(rec.evlog.current_path())}, indent=2), flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
