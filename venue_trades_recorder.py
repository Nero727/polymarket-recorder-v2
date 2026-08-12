"""venue_trades_recorder.py — STAGE-1B Phase 4 (manifest §4; STAGE1B_DESIGN_2026-07-11.md §3.3/§3.5).

Sidecar recorder of ALL participants' trades for one market from the PUBLIC Polymarket Data API
(`https://data-api.polymarket.com/trades?market=<condition_id>`) — the all-participant tape the
external-consumption join needs (the authenticated CLOB /data/trades is own-trades only and must NOT
be used here; Sol 1B design finding 3). The §4 join itself runs OFFLINE at scoring time.

Contamination controls (Sol amendment 5, binding):
- SIDECAR-ONLY: own daemon thread, own stdlib-urllib HTTP path (no shared session/rate-limit lock with
  any trading endpoint), never blocks or signals the trading loop.
- Failures are measurement-only: on any error the recorder writes a `gap` marker row and keeps trying;
  it never raises into the caller. Un-covered intervals count AGAINST the hard >=95% coverage gate
  downstream — gaps are recorded honestly, never waived.
- Budget: one page per cycle (default 2.0s cadence), page size 500, watermark pagination by trade
  timestamp — far inside the public 200 req/10s limit for a single market.

Output: JSONL, one row per trade {ts_recorded, market, asset_id, price, size, side, trade_ts, tx/id
fields as supplied} plus {event: "gap"} markers with the reason and the watermark at the failure.
"""
from __future__ import annotations

import json
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Callable, Optional

DATA_API = "https://data-api.polymarket.com/trades"
_PAGE_LIMIT = 500


def _default_fetch(url: str, timeout_s: float = 4.0) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": "polybot-1b-recorder"})
    with urllib.request.urlopen(req, timeout=timeout_s) as r:  # noqa: S310  fixed public host
        return json.loads(r.read().decode("utf-8"))


class VenueTradesRecorder:
    """Poll-loop sidecar. `fetch_fn(url) -> list[dict]` is injectable for tests."""

    def __init__(self, condition_id: str, out_path: str, *, cadence_s: float = 2.0,
                 fetch_fn: Optional[Callable[[str], Any]] = None,
                 now_fn: Callable[[], float] = time.time) -> None:
        self.condition_id = condition_id
        self.out_path = out_path
        self.cadence_s = float(cadence_s)
        self._fetch = fetch_fn or _default_fetch
        self._now = now_fn
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._watermark: float = 0.0                 # newest trade timestamp seen (epoch)
        self._seen_ids: set = set()                  # dedup within the watermark window
        self.n_trades = 0
        self.n_gaps = 0

    # ---- lifecycle ----
    def start(self) -> "VenueTradesRecorder":
        self._thread = threading.Thread(target=self._run, name="venue-trades-recorder", daemon=True)
        self._thread.start()
        return self

    def stop(self, join_timeout_s: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=join_timeout_s)

    # ---- internals ----
    @staticmethod
    def _trade_ts(t: dict) -> "float | None":
        for k in ("timestamp", "match_time", "ts", "time"):
            v = t.get(k)
            if v is None:
                continue
            try:
                f = float(v)
                return f / 1000.0 if f > 1e12 else f   # ms epochs normalized to seconds
            except (TypeError, ValueError):
                continue
        return None

    def _write(self, row: dict) -> None:
        try:
            with open(self.out_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(row, sort_keys=True, default=str) + "\n")
        except Exception:  # noqa: BLE001  measurement-only; never raise
            pass

    def poll_once(self) -> int:
        """One page fetch + append. Returns rows written; writes a gap marker on failure."""
        q = {"market": self.condition_id, "limit": _PAGE_LIMIT}
        url = f"{DATA_API}?{urllib.parse.urlencode(q)}"
        try:
            data = self._fetch(url)
        except Exception as e:  # noqa: BLE001
            self.n_gaps += 1
            self._write({"event": "gap", "ts_recorded": self._now(), "reason": repr(e)[:200],
                         "watermark": self._watermark})
            return 0
        rows = data if isinstance(data, list) else (data.get("trades") if isinstance(data, dict) else None)
        if not isinstance(rows, list):
            self.n_gaps += 1
            self._write({"event": "gap", "ts_recorded": self._now(), "reason": "unexpected_body",
                         "watermark": self._watermark})
            return 0
        wrote = 0
        page_full = len(rows) >= _PAGE_LIMIT
        newest = self._watermark
        for t in rows:
            if not isinstance(t, dict):
                continue
            tts = self._trade_ts(t)
            tid = t.get("id") or t.get("transactionHash") or t.get("tx_hash")
            if tts is not None and tts < self._watermark - 1e-9:
                continue                              # already covered by a prior page
            key = tid or (tts, t.get("price"), t.get("size"), t.get("asset"))
            if key in self._seen_ids:
                continue
            self._seen_ids.add(key)
            self._write({"event": "trade", "ts_recorded": self._now(), "trade_ts": tts,
                         "market": self.condition_id,
                         "asset_id": t.get("asset") or t.get("asset_id") or t.get("token_id"),
                         "price": t.get("price"), "size": t.get("size"),
                         "side": t.get("side"), "id": tid,
                         "maker": t.get("maker"), "taker": t.get("taker"),
                         "proxyWallet": t.get("proxyWallet")})
            wrote += 1
            if tts is not None and tts > newest:
                newest = tts
        if page_full:
            # a full page means older trades may have rolled past this snapshot -> declare the
            # potential hole honestly (offline coverage accounting decides; never waived).
            self.n_gaps += 1
            self._write({"event": "gap", "ts_recorded": self._now(), "reason": "page_full_possible_hole",
                         "watermark": self._watermark, "page": _PAGE_LIMIT})
        if newest > self._watermark:
            self._watermark = newest
            self._seen_ids = {k for k in self._seen_ids if not isinstance(k, tuple) or
                              (k[0] is not None and k[0] >= self._watermark - 60.0)}
        self.n_trades += wrote
        return wrote

    def _run(self) -> None:
        self._write({"event": "recorder_start", "ts_recorded": self._now(),
                     "market": self.condition_id, "cadence_s": self.cadence_s})
        while not self._stop.is_set():
            self.poll_once()
            self._stop.wait(self.cadence_s)
        self._write({"event": "recorder_stop", "ts_recorded": self._now(),
                     "n_trades": self.n_trades, "n_gaps": self.n_gaps})
