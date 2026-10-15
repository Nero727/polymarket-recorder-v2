"""make_v4.py -- generate recorder_v4_proposed.py from the deployed v3 source by exact, single-match replacements,
so the v3 -> v4 diff is reviewable and every legacy code path is visibly untouched.  Re-running regenerates the
same file.  The v3 source is the package's pinned reference copy (reference_v3/), so the package is
self-contained (QMS #100 procedure item 1).

Revision 2 (QMS #100 repairs): raw-only feeds keep their lifecycle rows out of the legacy log (A); outcome
interest is registered at capture (B5); every error/close path is sanitised against credentials (B6); the
PolyBolt adapter has an explicit state machine with bounded auth retry, timeouts and supervision (B7);
separate payload / book / trade clocks (F); the drop test reconnects every enabled feed (procedure item 2);
shutdown quiesces producers before closing the sink and never reports a failed raw session as clean (B1).

Revision 3 (QMS #101): WsFeed.stop() returns whether its thread ended, reaped PM feeds are kept until their
threads are verified stopped, and shutdown verifies EVERY producer thread (PM, BIN, CB, BIN_TRADE, POLYBOLT,
metadata, ledger) before closing the sink (R1); the PolyBolt adapter scrubs every textual form of every credential
from every derived field, lifecycle row and binary/text payload before truncation (R4) and supervises every
handshake state, per-channel freshness and the served source on every data frame, with a bounded failure budget
and a slow re-probe (R5).

Revision 4 (QMS #102 interim findings): the PolyBolt adapter follows the documented protocol (subscribed
acknowledgements required for `live`, error codes and close codes handled, provider pinned to chainlink on
price.crypto, EXACT source match on every frame incl. snapshot batches) and detects partially escaped credential
echoes by decoding the JSON.

Revision 6 (QMS #103 + addendum #103r1; the WS market channel stays THE collector):
  R3  PM market connections send Polymarket's documented application heartbeat -- a TEXT frame "PING" every 10 s,
      the first within 5 s of the open, timers reset per epoch -- and record the sends (kind `ping`, opcode text)
      separately from protocol pongs (kind `ctrl_pong`); the server's text "PONG" is a received message as before.
  R4  PM market connections replace the fixed 1.5 s reconnect sleep with an interruptible adaptive policy: after
      >= 30 s of delivered data the next attempt waits 0-100 ms; otherwise 0.5, 1, 2, 4, 8, 16, then 30 s (+0-20 %
      jitter), reset only by another healthy 30 s; a server Retry-After is respected.  Every wait is recorded
      (kind `reconnect_plan`).  Every other feed keeps the v3 1.5 s.
  R5  every received message also carries `pf` = perf_counter_ns, taken first in the callback; the session manifest
      records each clock's implementation / resolution and paired samples.  R7: the open record carries the
      socket's TCP_NODELAY and the negotiated WebSocket extensions (none expected).
  A1-A4  the REST /book verifier (book_poller.py, stream `book`) is registered with every captured market.
  T1  the durable market registry (ref_meta_outcome.MarketRegistry) records every captured market and every
      nominal window discovery never produced.  M1: /clob-markets metadata.
  R1  PILOT ONLY, off by default (--pm-backup): a second raw-only PM connection per market (stream `pmb`).
  --drop-plan forces reconnects of chosen feed groups at chosen offsets (pilot / acceptance evidence).
  R6 (measured): websocket-client validates every TEXT frame with a pure-Python UTF-8 checker BEFORE the callback
      (0.17 ms per 600-byte message, 1.7 ms per 6 KB snapshot on the workstation), which queues bursts.  PM market
      connections now let the library hand each complete message over undecoded WITH its opcode (on_data; revision
      6b, QMS #104 P3) and decode TEXT with CPython's strict UTF-8 codec (same RFC 3629 validity, in C) right after
      the receive stamps; BINARY stays bytes; an invalid TEXT message is stored as the received bytes, recorded as a
      protocol error and the connection is reconnected.  --pm-utf8-check library restores the v3 path."""
import hashlib
import pathlib

HERE = pathlib.Path(__file__).resolve().parent
V3 = HERE / "reference_v3" / "recorder_v3_proposed.py"
V3_SHA = "7ecf436beab48094ae7fc2087daca9e641101a7598afb324b118be4bf64418e6"
OUT = HERE / "recorder_v4_proposed.py"

src = V3.read_text(encoding="utf-8")
assert hashlib.sha256(V3.read_bytes()).hexdigest() == V3_SHA, "v3 reference copy is not the deployed version"

EDITS = []


def rep(old, new):
    EDITS.append((old, new))


# ---- header and identity
rep('''"""recorder_v2/recorder.py — event-driven sub-second market recorder (T1_RECORDER_V2).
''', '''"""recorder_v4_proposed.py — recorder v3 plus raw capture (SPEC_V4.md; design QMS #99; repairs QMS #100-#102).

v4 ADDITIONS (the legacy event log keeps schema_version 3 and its book/trade row formats):
  * Every received WebSocket application payload (PM market channel, Binance bookTicker, Coinbase ticker) is
    written raw, before parsing / filtering / throttling, to a separate chunked tree (raw_capture.RawSink),
    with connection epochs, our sent subscriptions (secrets redacted) and open/close/error/reconnect records.
  * The PM subscription adds custom_feature_enabled (best_bid_ask, new_market, market_resolved).
  * Raw-only feeds: Binance btcusdt@trade; PolyBolt reference prices (operator CLOB API credentials in the
    environment; explicit state machine; disabled with a ctrl record otherwise).  Their lifecycle rows go to the
    raw ctrl stream, not the legacy log.
  * Market metadata (Gamma, CLOB) and a durable pending-outcome ledger (registered at capture).
  * Every diagnostic that can carry a credential is sanitised; a failed raw session never exits as clean.

recorder_v2/recorder.py — event-driven sub-second market recorder (T1_RECORDER_V2).
''')
rep('''import gzip
import json
''', '''import gzip
import hashlib
import json
''')
rep('''import re
import shutil
''', '''import random
import re
import secrets
import shutil
''')
rep('''from typing import Any, Callable, Optional
''', '''from typing import Any, Callable, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import raw_capture  # noqa: E402  (v4 raw writer)
import ref_meta_outcome  # noqa: E402  (v4 metadata / outcome side streams)
import book_poller  # noqa: E402  (v4 revision 6 REST /book verifier)

V4_SOURCES = ("recorder_v4_proposed.py", "raw_capture.py", "ref_meta_outcome.py", "book_poller.py")
PM_HEALTHY_S = 30.0                                                 # revision 6 (R4) reconnect policy
PM_BACKOFF_S = (0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 30.0)
STOP_FEED_S = 10.0          # rev 7: a raw-only feed may take this long to stop (BIN_TRADE took > 2 s on 2026-10-15)
SHUTDOWN_TOTAL_S = 170.0    # rev 7: the whole shutdown, sink included, ends within this (unit TimeoutStopSec = 180)
SINK_RESERVE_S = 60.0       # rev 7: the part of SHUTDOWN_TOTAL_S kept for draining and closing the raw sink


def _build_id() -> str:
    """sha256 over the v4 source files (the producer pin written into every raw record)."""
    h = hashlib.sha256()
    here = pathlib.Path(__file__).resolve().parent
    for name in V4_SOURCES:
        h.update((here / name).read_bytes())
    return h.hexdigest()
''')
rep('''BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
''', '''BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
BINANCE_TRADE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@trade"
POLYBOLT_WS_URL = "wss://ws-live-v2.polymarket.com/ws"
''')

# ---- WsFeed: raw hooks, sanitiser, payload clock (the legacy statements are unchanged unless sanitised)
rep('''    def __init__(self, *, name: str, url: str, log: Callable[[dict], None],
                 ping_interval: int = 10, ping_timeout: int = 8) -> None:
        from websocket import WebSocketApp  # optional dependency (websocket-client)
        self._App = WebSocketApp''', '''    def __init__(self, *, name: str, url: str, log: Callable[[dict], None],
                 ping_interval: int = 10, ping_timeout: int = 8, raw: Any = None, raw_stream: str = "",
                 text_ping_s: float = 0.0, adaptive_reconnect: bool = False, codec_utf8: bool = False) -> None:
        from websocket import WebSocketApp  # optional dependency (websocket-client)
        from websocket import ABNF                                          # v4 rev6: explicit TEXT opcode
        self._App = WebSocketApp
        self._codec_utf8, self.utf8_invalid = codec_utf8, 0                # v4 rev6 (R6 measured): see _on_message
        self._raw, self._raw_stream, self._epoch = raw, raw_stream, 0     # v4 raw capture
        self._secrets: tuple = ()                                           # v4: values never to be written
        self._last_payload_mono: Optional[float] = None                     # v4: any received payload
        self._OPCODE_TEXT = ABNF.OPCODE_TEXT                                # ---- v4 revision 6 (R3, R4)
        self._text_ping_s, self._adaptive = text_ping_s, adaptive_reconnect
        self._hb_thread: Optional[threading.Thread] = None
        self._wake = threading.Event()                                      # set only by stop(): ends waits
        self._epoch_open_m: Optional[float] = None
        self._epoch_data_m: Optional[float] = None                          # first data payload of the epoch
        self._first_book_m: dict = {}                                       # epoch -> first book snapshot
        self._backoff_i = 0
        self._server_delay_s: Optional[float] = None
        self._last_close: Any = None
        self.text_pings = self.text_pongs = self.text_ping_errors = self.protocol_pongs = 0''')
rep('''    # --- subclass hooks ---
    def _subscribe_payload(self) -> Optional[dict]:
        return None
''', '''    # --- subclass hooks ---
    def _subscribe_payload(self) -> Optional[dict]:
        return None

    def _redact(self, payload: Any) -> Any:
        """v4: what the raw log may show of a payload we send (override to remove secrets)."""
        return payload

    def _redact_received(self, message: Any) -> Any:
        """v4: a received payload as it may be written raw (identity unless a credential is echoed)."""
        return message

    def _safe(self, text: str) -> str:
        """v4: remove credential values from diagnostic text before it is written anywhere."""
        for s in self._secrets:
            if s:
                text = text.replace(s, "<redacted>")
        return text

    def _raw_put(self, kind: str, payload: Any, t: Optional[float] = None, m: Optional[int] = None,
                 pf: Optional[int] = None) -> None:
        if self._raw is not None:
            self._raw.put(self._raw_stream, self.name, self._epoch, kind, payload, t=t, m=m, pf=pf)

    @property
    def epoch(self) -> int:
        return self._epoch

    def payload_age_s(self) -> Optional[float]:
        le = self._last_payload_mono
        return None if le is None else max(0.0, time.monotonic() - le)

    def alive_threads(self) -> list:
        """v4 rev6: names of this feed's threads still running (receive loop and text heartbeat)."""
        return [th.name for th in (self._thread, self._hb_thread) if th is not None and th.is_alive()]

    def _socket_facts(self, ws: Any) -> dict:
        """v4 rev6 (R7): the connection's actual settings -- websocket-client version, TCP_NODELAY and the negotiated
        WebSocket extensions (permessage-deflate is never requested; none is expected)."""
        out: dict = {}
        try:
            import websocket as _wsmod
            out["ws_client"] = getattr(_wsmod, "__version__", None)
            core = getattr(ws, "sock", None)
            sk = getattr(core, "sock", None)
            if sk is not None:
                out["tcp_nodelay"] = sk.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
            hdrs = getattr(core, "headers", None) or {}
            out["ws_extensions"] = hdrs.get("sec-websocket-extensions")
        except Exception as e:  # noqa: BLE001
            out["socket_facts_error"] = type(e).__name__
        return out

    def _reassembly_opcode(self, ws: Any) -> None:
        """v4 rev6b (QMS #104 P3): websocket-client hands on_data the LAST fragment's opcode (CONT) for a message
        that arrived in fragments, although its reassembly knows the message's own opcode.  For this connection
        only, the reassembly step is wrapped so the delivered frame carries the message's real opcode.  If the
        library internals differ, _on_data_codec records fragmented messages as opcode-unknown instead."""
        self._reassembly_patched = False
        try:
            cf = ws.sock.cont_frame
            orig = cf.extract

            def extract(frame: Any, _orig: Callable = orig) -> tuple:
                op, fr = _orig(frame)
                fr.opcode = op
                return op, fr
            cf.extract = extract
            self._reassembly_patched = True
        except Exception as e:  # noqa: BLE001
            self._raw_put("error", {"where": "reassembly_opcode_patch", "err_type": type(e).__name__})

    def _on_pong(self, _ws: Any, data: Any) -> None:
        """v4 rev6: a PROTOCOL pong (opcode 0xA) -- recorded apart from the application's text PONG."""
        self.protocol_pongs += 1
        self._raw_put("ctrl_pong", {"n": self.protocol_pongs, "len": len(data or b"")})

    def _heartbeat_loop(self) -> None:
        """v4 rev6 (QMS #103r1 R3): Polymarket's documented market-channel heartbeat -- a TEXT frame "PING" every
        `text_ping_s` on each open connection, the first at most 5 s after the open; timers restart in every epoch.
        Each send is recorded (kind `ping`).  The server's text "PONG" arrives as an ordinary message and is
        recorded raw like every message.  run_forever's protocol pings stay as transport-liveness supervision."""
        sent_epoch, next_m = None, 0.0
        while self._running:
            self._wake.wait(0.1)
            if not self._running:
                break
            ws, ep, opened = self._ws, self._epoch, self._epoch_open_m
            if ws is None or opened is None or not self._connected.is_set():
                continue
            now = time.monotonic()
            if sent_epoch != ep:
                sent_epoch, next_m = ep, opened + min(5.0, self._text_ping_s / 2.0)
            if now < next_m:
                continue
            next_m = max(next_m + self._text_ping_s, now + self._text_ping_s / 2.0)
            try:
                ws.send("PING", self._OPCODE_TEXT)
                self.text_pings += 1
                self._raw_put("ping", {"text": "PING", "opcode": "text", "n": self.text_pings})
            except Exception as e:  # noqa: BLE001  (the receive loop's own error/close path handles the socket)
                self.text_ping_errors += 1
                self._raw_put("error", {"where": "text_ping", "err": self._safe(repr(e))[:300]})

    def _reconnect_wait(self) -> None:
        """v3: a fixed 1.5 s sleep (kept for every feed without the adaptive policy).  v4 rev6 (QMS #103r1 R4), PM
        market connections: an interruptible, bounded, adaptive wait.  A connection that delivered data for at
        least PM_HEALTHY_S retries after 0-100 ms and resets the backoff; otherwise the waits are PM_BACKOFF_S
        (+0-20 % jitter), so repeated failures never spin.  A longer server-directed delay (Retry-After on a refused
        handshake) is respected in full (revision 6b; the wait stays interruptible by stop()).  Only genuine PM
        event data (a message naming an event_type) makes a connection count as healthy.  The wait is recorded
        before it starts."""
        if not self._adaptive:
            time.sleep(1.5)
            return
        now = time.monotonic()
        healthy_s = None if self._epoch_data_m is None else now - self._epoch_data_m
        self._epoch_data_m = self._epoch_open_m = None                      # a failed attempt never looks healthy
        if healthy_s is not None and healthy_s >= PM_HEALTHY_S:
            self._backoff_i = 0
            delay, step = random.uniform(0.0, 0.1), "fast"
        else:
            base = PM_BACKOFF_S[min(self._backoff_i, len(PM_BACKOFF_S) - 1)]
            self._backoff_i += 1
            delay, step = base * random.uniform(1.0, 1.2), f"backoff_{base:g}s"
        server, self._server_delay_s = self._server_delay_s, None
        if server is not None and server > delay:                           # rev6b (QMS #104 P4): honoured in
            delay, step = server, step + "+server_retry_after"              # full; stop() still interrupts it
        self._raw_put("reconnect_plan", {"delay_s": round(delay, 4), "step": step, "epoch": self._epoch,
                                         "healthy_s": None if healthy_s is None else round(healthy_s, 3),
                                         "server_delay_s": server, "last_close": self._last_close})
        self._last_close = None
        self._wake.wait(delay)
''')
rep('''    def _on_open(self, ws: Any) -> None:
        self._connected.set()
        payload = self._subscribe_payload()
        if payload is not None:
            try:
                ws.send(json.dumps(payload))
            except Exception as e:  # noqa: BLE001
                self.log({"t": time.time(), "ev": "subscribe_error", "feed": self.name, "err": repr(e)[:160]})
        self.log({"t": time.time(), "ev": "ws_open", "feed": self.name, "subscribed": payload is not None})
''', '''    def _on_open(self, ws: Any) -> None:
        self._epoch += 1                                                    # v4: new connection epoch
        self._epoch_open_m, self._epoch_data_m = time.monotonic(), None    # v4 rev6: per-epoch timers
        if self._codec_utf8:
            self._reassembly_opcode(ws)                                     # v4 rev6b (QMS #104 P3)
        self._raw_put("open", {"url": self.url, "epoch": self._epoch, **self._socket_facts(ws)})
        self._connected.set()
        payload = self._subscribe_payload()
        if payload is not None:
            try:
                ws.send(json.dumps(payload))
                self._raw_put("sent", self._redact(payload))
            except Exception as e:  # noqa: BLE001
                self.log({"t": time.time(), "ev": "subscribe_error", "feed": self.name,
                          "err": self._safe(repr(e))[:160]})
                self._raw_put("error", {"where": "subscribe", "err": self._safe(repr(e))[:300]})
        self.log({"t": time.time(), "ev": "ws_open", "feed": self.name, "subscribed": payload is not None})
''')
rep('''    def _on_message(self, _ws: Any, message: str) -> None:
        recv_mono_ns = time.monotonic_ns()
        recv_wall = time.time()
        if not message''', '''    def _on_message(self, _ws: Any, message: str) -> None:
        recv_perf_ns = time.perf_counter_ns()                               # v4 rev6 (R5): high-resolution stamp
        recv_mono_ns = time.monotonic_ns()
        recv_wall = time.time()
        self._received(message, recv_wall, recv_mono_ns, recv_perf_ns)

    def _on_data_codec(self, _ws: Any, data: Any, opcode: int, fin: bool) -> None:
        """v4 rev6b (QMS #104 P3), PM connections with --pm-utf8-check codec: the library hands over each COMPLETE
        message once, undecoded, with its opcode (fragments are reassembled before this call).  Receive stamps come
        first; TEXT is decoded with CPython's strict UTF-8 codec (RFC 3629, in C); BINARY stays bytes (stored base64,
        so the frame type is preserved); invalid TEXT is stored as the received bytes, recorded as a protocol error
        and the connection is reconnected (the library path would close it).  Every message reaches the raw sink and
        the legacy handler exactly once, through the same _received path as library mode."""
        recv_perf_ns = time.perf_counter_ns()
        recv_mono_ns = time.monotonic_ns()
        recv_wall = time.time()
        if opcode == 0 and isinstance(data, (bytes, bytearray)):            # reassembled, real opcode not given
            self._raw_put("error", {"where": "fragmented_message_opcode_unknown", "bytes": len(data),
                                    "policy": "decoded as TEXT when strictly valid UTF-8, else kept as bytes"})
            try:
                data = bytes(data).decode("utf-8")
            except UnicodeDecodeError:
                pass
        elif opcode == self._OPCODE_TEXT and isinstance(data, (bytes, bytearray)):
            try:
                data = bytes(data).decode("utf-8")
            except UnicodeDecodeError:
                self.utf8_invalid += 1
                self._last_payload_mono = time.monotonic()
                self._raw_put("msg", bytes(data), t=recv_wall, m=recv_mono_ns, pf=recv_perf_ns)
                self._raw_put("error", {"where": "invalid_utf8_text", "opcode": "text", "bytes": len(data),
                                        "policy": "stored as received bytes; connection reconnected"})
                self.force_reconnect("invalid_utf8_text")
                return
        self._received(data, recv_wall, recv_mono_ns, recv_perf_ns)

    @staticmethod
    def _is_pm_event(message: str) -> bool:
        """v4 rev6b N1 (QMS #104r2): a parsed PM data event (a dict carrying event_type), not a substring match."""
        try:
            d = json.loads(message)
        except ValueError:
            return False
        return any(isinstance(x, dict) and x.get("event_type") for x in (d if isinstance(d, list) else [d]))

    def _received(self, message: Any, recv_wall: float, recv_mono_ns: int, recv_perf_ns: int) -> None:
        """v4 rev6b: one complete received message, already stamped (both receive modes)."""
        self._last_payload_mono = time.monotonic()                          # v4: genuine payload clock
        self._raw_put("msg", self._redact_received(message), t=recv_wall, m=recv_mono_ns,
                      pf=recv_perf_ns)                                      # v4: before any filter
        if self._text_ping_s:                                               # v4 rev6: heartbeat / health clocks
            if message == "PONG":
                self.text_pongs += 1
            elif self._epoch_data_m is None and isinstance(message, str) and '"event_type"' in message \
                    and self._is_pm_event(message):
                self._epoch_data_m = self._last_payload_mono                # rev6b P4/N1: a parsed PM event only
        if not message''')
rep('''            self.log({"t": recv_wall, "ev": "parse_error", "feed": self.name, "err": repr(e)[:160]})
''', '''            self.log({"t": recv_wall, "ev": "parse_error", "feed": self.name, "err": self._safe(repr(e))[:160]})
''')
rep('''    def _on_error(self, _ws: Any, err: Any) -> None:
        self.log({"t": time.time(), "ev": "ws_error", "feed": self.name, "err": repr(err)[:160]})
''', '''    def _on_error(self, _ws: Any, err: Any) -> None:
        self._raw_put("error", {"err": self._safe(repr(err))[:300]})
        if self._adaptive:                                                  # v4 rev6 (R4): reason + server delay
            hdrs = getattr(err, "resp_headers", None)
            ra = hdrs.get("retry-after") if isinstance(hdrs, dict) else None
            secs = book_poller.parse_retry_after(ra)                        # rev6b (QMS #104 P4): both RFC forms
            if secs is not None:
                self._server_delay_s = secs
            elif ra is not None:
                self._raw_put("error", {"where": "retry_after_unparsed", "value": str(ra)[:80]})
            self._last_close = {"error": type(err).__name__, "status": getattr(err, "status_code", None)}
        self.log({"t": time.time(), "ev": "ws_error", "feed": self.name, "err": self._safe(repr(err))[:160]})
''')
rep('''    def _on_close(self, _ws: Any, code: Any, msg: Any) -> None:
        self._connected.clear()
        self.log({"t": time.time(), "ev": "ws_close", "feed": self.name,
                  "code": code, "msg": str(msg)[:120]})
''', '''    def _on_close(self, _ws: Any, code: Any, msg: Any) -> None:
        self._raw_put("close", {"code": code, "msg": self._safe(str(msg))[:300]})
        if self._adaptive:
            self._last_close = {**(self._last_close or {}), "code": code, "msg": self._safe(str(msg))[:120]}
        self._connected.clear()
        self.log({"t": time.time(), "ev": "ws_close", "feed": self.name,
                  "code": code, "msg": self._safe(str(msg))[:120]})
''')
rep('''                self._reconnects += 1
                self.log({"t": time.time(), "ev": "ws_reconnect", "feed": self.name, "n": self._reconnects})
''', '''                self._reconnects += 1
                self._raw_put("reconnect", {"n": self._reconnects})
                self.log({"t": time.time(), "ev": "ws_reconnect", "feed": self.name, "n": self._reconnects})
''')
rep('''                self.log({"t": time.time(), "ev": "ws_loop_error", "feed": self.name, "err": repr(e)[:160]})
''', '''                self._raw_put("error", {"where": "run_loop", "err": self._safe(repr(e))[:300]})
                self.log({"t": time.time(), "ev": "ws_loop_error", "feed": self.name, "err": self._safe(repr(e))[:160]})
''')
rep('''                self._ws = self._App(self.url, on_open=self._on_open, on_message=self._on_message,
                                     on_error=self._on_error, on_close=self._on_close)
                self._ws.run_forever(ping_interval=self._ping_interval, ping_timeout=self._ping_timeout)
''', '''                self._ws = self._App(self.url, on_open=self._on_open,
                                     on_message=(None if self._codec_utf8 else self._on_message),
                                     on_data=(self._on_data_codec if self._codec_utf8 else None),
                                     on_error=self._on_error, on_close=self._on_close,
                                     on_pong=(self._on_pong if self._text_ping_s else None))   # v4 rev6 / 6b P3
                self._ws.run_forever(ping_interval=self._ping_interval, ping_timeout=self._ping_timeout,
                                     skip_utf8_validation=self._codec_utf8)          # v4 rev6: see _on_message
''')
rep('''            if self._running:
                time.sleep(1.5)
''', '''            if self._running:
                self._reconnect_wait()                                      # v4 rev6: PM adaptive (R4)
''')
rep('''    def start(self, timeout: float = 10.0) -> bool:
        self._running = True
        with self._lock:
            self._started_mono = time.monotonic()
        self._thread = threading.Thread(target=self._run, name=self.name, daemon=True)
        self._thread.start()
        return self._connected.wait(timeout=timeout)
''', '''    def start(self, timeout: float = 10.0) -> bool:
        self._running = True
        self._wake.clear()                                                  # v4 rev6
        with self._lock:
            self._started_mono = time.monotonic()
        self._thread = threading.Thread(target=self._run, name=self.name, daemon=True)
        self._thread.start()
        if self._text_ping_s and (self._hb_thread is None or not self._hb_thread.is_alive()):
            self._hb_thread = threading.Thread(target=self._heartbeat_loop, name=self.name + ":hb", daemon=True)
            self._hb_thread.start()                                         # v4 rev6 (R3): text heartbeat
        return self._connected.wait(timeout=timeout)
''')
rep('''    def stop(self) -> None:
        self._running = False
        w = self._ws
        if w is not None:
            try:
                w.close()
            except Exception:  # noqa: BLE001
                pass
        if self._thread is not None:
            self._thread.join(timeout=2)
''', '''    def stop(self, timeout: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout                               # rev 7: one deadline for the whole stop
        self._running = False
        self._wake.set()                                                    # v4 rev6: end heartbeat / reconnect waits
        w = self._ws
        if w is not None:
            try:                                                            # rev 7: the close handshake too
                w.close(timeout=max(0.0, min(3.0, deadline - time.monotonic())))
            except Exception:  # noqa: BLE001
                pass
        for th in (self._thread, self._hb_thread):
            if th is not None:
                th.join(timeout=max(0.0, deadline - time.monotonic()))
        return not self.alive_threads()                                     # v4: did every feed thread end?
''')

# ---- spot feeds: pass the raw sink through
rep('''class _SpotFeed(WsFeed):
    def __init__(self, *, name: str, url: str, log: Callable[[dict], None], throttle_ms: float) -> None:
        super().__init__(name=name, url=url, log=log)''', '''class _SpotFeed(WsFeed):
    def __init__(self, *, name: str, url: str, log: Callable[[dict], None], throttle_ms: float,
                 raw: Any = None) -> None:
        super().__init__(name=name, url=url, log=log, raw=raw, raw_stream="spot")''')
rep('''    def __init__(self, *, log: Callable[[dict], None], throttle_ms: float = 0.0) -> None:
        super().__init__(name="BIN", url=BINANCE_WS_URL, log=log, throttle_ms=throttle_ms)''',
    '''    def __init__(self, *, log: Callable[[dict], None], throttle_ms: float = 0.0, raw: Any = None) -> None:
        super().__init__(name="BIN", url=BINANCE_WS_URL, log=log, throttle_ms=throttle_ms, raw=raw)''')
rep('''    def __init__(self, *, log: Callable[[dict], None], throttle_ms: float = 0.0) -> None:
        super().__init__(name="CB", url=COINBASE_WS_URL, log=log, throttle_ms=throttle_ms)''',
    '''    def __init__(self, *, log: Callable[[dict], None], throttle_ms: float = 0.0, raw: Any = None) -> None:
        super().__init__(name="CB", url=COINBASE_WS_URL, log=log, throttle_ms=throttle_ms, raw=raw)''')

# ---- raw-only feeds (inserted before the Polymarket book feed section)
rep('''# ---------------------------------------------------------------------------
# Polymarket per-market book feed
# ---------------------------------------------------------------------------
''', '''class BinanceTradeFeed(WsFeed):
    """v4 raw-only: btcusdt@trade (venue trade time `T`, trade id `t`).  `log` is the raw ctrl lifecycle logger,
    so nothing reaches the legacy log.  Supervised: no payload for `stale_s` while running -> reconnect."""

    def __init__(self, *, log: Callable[[dict], None], raw: Any, stale_s: float = 60.0) -> None:
        super().__init__(name="BIN_TRADE", url=BINANCE_TRADE_WS_URL, log=log, raw=raw, raw_stream="spot")
        self.stale_s = stale_s

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        self._touch()

    def supervise(self, now_mono: float) -> None:
        age = self.payload_age_s()
        since = self.since_start_s() or 0.0
        if (age is not None and age > self.stale_s) or (age is None and since > self.stale_s):
            self.force_reconnect("raw_feed_stale", cooldown_s=self.stale_s)


REF_CHANNELS = ("price.crypto", "price.crypto.twap")


def _secret_forms(values: tuple) -> tuple:
    """v4: every textual form in which a credential value may be echoed -- plain, JSON-escaped (with and without
    an escaped slash) and fully unicode-escaped -- longest first, so a replacement never leaves a fragment.
    Partially escaped echoes are caught separately by decoding the JSON (PolyBoltRefFeed._echoes_secret)."""
    bs = chr(92)
    forms = set()
    for v in values:
        if not v:
            continue
        j = json.dumps(v)[1:-1]
        forms.update({v, j, j.replace("/", bs + "/"), v.replace("/", bs + "/"),
                      "".join(bs + "u%04x" % ord(c) for c in v)})
    return tuple(sorted(forms, key=len, reverse=True))


class PolyBoltRefFeed(WsFeed):
    """v4 raw-only PolyBolt reference prices: `price.crypto` btcusd (provider pinned to chainlink) and
    `price.crypto.twap` (60 s, Chainlink-only).  Protocol per docs.polymarket.com/api-reference/live-data/overview
    and https://ws-live-v2.polymarket.com/asyncapi.json (fetched 2026-10-08): auth -> {"op":"authed"}; each
    subscription -> {"op":"subscribed","channel"} plus one snapshot frame; errors are {"op":"error","code"} and
    leave the connection open; close codes 4001 auth, 4002 slow consumer, 4003 draining, 4008 policy.

    Credentials come only from POLY_API_KEY / POLY_API_SECRET / POLY_API_PASSPHRASE and are never written: the
    sent auth record is redacted; every derived control field, lifecycle row and diagnostic is scrubbed of every
    textual form of every credential BEFORE truncation; a received payload (text or binary) that echoes one --
    also partially escaped, detected by decoding the JSON -- is stored redacted and reported (QMS #101 R4, #102).

    States: connecting -> auth_sent -> authenticated -> subscribe_sent -> live, plus auth_backoff and unavailable.
    `live` needs, in the current connection epoch, a `subscribed` acknowledgement AND a frame on BOTH channels.
    Every state before `live` times out.  Failures (timeouts, send failures, rate/limit errors, a stale channel)
    reconnect; `max_failures` consecutive failures without reaching `live` -> unavailable (stopped, reported) with
    a slow re-probe.  Refused credentials (auth_invalid / auth_expired / close 4001) and rejected requests
    (bad_op / bad_channel / bad_filter / close 4008) go straight to unavailable with the longer retry.  Every frame's
    `source` (live points and snapshot batches) must EQUAL the expected provider; mismatches and missing sources are
    reported, and an earlier good frame never qualifies a later one."""

    def __init__(self, *, log: Callable[[dict], None], raw: Any, creds: dict, handshake_timeout_s: float = 20.0,
                 stale_s: float = 60.0, max_failures: int = 6, unavailable_retry_s: float = 300.0,
                 refused_retry_s: float = 1800.0, expected_source: str = "chainlink",
                 provider: str = "chainlink") -> None:
        super().__init__(name="POLYBOLT", url=POLYBOLT_WS_URL, log=log, raw=raw, raw_stream="ref")
        self._creds = creds
        self._secrets = tuple(v for v in creds.values() if v)
        self._forms = _secret_forms(self._secrets)
        inner_log = self.log
        self.log = lambda row: inner_log(self._scrub(row))            # lifecycle rows are scrubbed too
        self.handshake_timeout_s, self.stale_s = handshake_timeout_s, stale_s
        self.max_failures, self.unavailable_retry_s, self.refused_retry_s = max_failures, unavailable_retry_s, refused_retry_s
        self.expected_source, self.provider = expected_source.lower(), provider
        self.state = "configured"
        self._state_mono = time.monotonic()
        self.failures = 0
        self.auth_attempts = 0
        self._retry_at_mono: Optional[float] = None
        self._chan_last: dict = {c: None for c in REF_CHANNELS}
        self._acked: dict = {c: False for c in REF_CHANNELS}
        self._seq: dict = {}
        self._source_noted: set = set()
        self.source_mismatches = 0

    # ---- scrubbing (R4)
    def _safe(self, text: str) -> str:
        for f in self._forms:
            text = text.replace(f, "<redacted>")
        return text

    def _scrub(self, obj: Any, limit: int = 300) -> Any:
        """Remove every credential form from every string in obj, THEN truncate long strings."""
        if isinstance(obj, (bytes, bytearray)):
            obj = bytes(obj).decode("utf-8", "replace")
        if isinstance(obj, str):
            return self._safe(obj)[:limit]
        if isinstance(obj, dict):
            return {(self._scrub(k, limit) if isinstance(k, str) else k): self._scrub(v, limit) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [self._scrub(v, limit) for v in obj]
        return obj

    def _holds_secret(self, obj: Any) -> bool:
        """A decoded JSON value holds a credential in any string (key or value), however it was escaped."""
        if isinstance(obj, str):
            return any(v in obj for v in self._secrets)
        if isinstance(obj, dict):
            return any(self._holds_secret(k) or self._holds_secret(v) for k, v in obj.items())
        if isinstance(obj, list):
            return any(self._holds_secret(v) for v in obj)
        return False

    def _echoes_secret(self, text: str) -> bool:
        if any(f in text for f in self._forms):
            return True
        try:
            decoded = json.loads(text)
        except ValueError:
            return False
        return self._holds_secret(decoded)

    def _redact_received(self, message: Any) -> Any:
        binary = isinstance(message, (bytes, bytearray))
        if not binary and not isinstance(message, str):
            return message
        text = bytes(message).decode("utf-8", "surrogateescape") if binary else message
        if not self._secrets or not self._echoes_secret(text):
            return message
        red = self._safe(text)
        if self._echoes_secret(red):              # escaped beyond the known forms: re-serialise, scrubbed
            try:
                red = json.dumps(self._scrub(json.loads(red), limit=1 << 30), separators=(",", ":"))
            except ValueError:
                red = "<redacted: a payload that echoed a credential could not be preserved>"
        self._status("ref_payload_redacted", binary=binary,
                     note="a received payload echoed a credential value; it is stored redacted")
        return red.encode("utf-8", "surrogateescape") if binary else red

    def _status(self, event: str, **kw: Any) -> None:
        if self._raw is not None:
            self._raw.put("ctrl", self.name, self._epoch, "status",
                          self._scrub({"event": event, "state": self.state, **kw}))

    def _raw_put(self, kind: str, payload: Any, t: Optional[float] = None, m: Optional[int] = None,
                 pf: Optional[int] = None) -> None:
        super()._raw_put(kind, payload if kind == "msg" else self._scrub(payload), t=t, m=m, pf=pf)

    def _redact(self, payload: Any) -> Any:
        if isinstance(payload, dict) and "auth" in payload:
            return {**payload, "auth": "<redacted>"}
        return payload

    # ---- state machine (R5)
    def _set(self, state: str) -> None:
        self.state = state
        self._state_mono = time.monotonic()

    def _subscribe_request(self) -> dict:
        crypto = {"symbol": "btcusd"}
        if self.provider:
            crypto["provider"] = self.provider                     # documented values: chainlink, pyth
        return {"op": "subscribe", "rid": "s1", "subscriptions": [
            {"channel": "price.crypto", "filter": crypto},
            {"channel": "price.crypto.twap", "filter": {"symbol": "btcusd", "window_seconds": 60}}]}

    def start(self, timeout: float = 10.0) -> bool:
        self._set("connecting")
        return super().start(timeout=timeout)

    def _give_up(self, reason: str, retry_s: float, **kw: Any) -> None:
        """Become unavailable: stop the run loop (never join from the WS thread) and re-probe after retry_s."""
        self._set("unavailable")
        self._retry_at_mono = time.monotonic() + retry_s
        self._status("reference_feed_unavailable", reason=reason, failures=self.failures, retry_in_s=retry_s, **kw)
        self._running = False
        w = self._ws
        if w is not None:
            try:
                w.close()
            except Exception:  # noqa: BLE001
                pass

    def _fail(self, reason: str, **kw: Any) -> None:
        """One failure without reaching `live`: reconnect, or become unavailable when the budget is spent."""
        self.failures += 1
        self._status(reason, failures=self.failures, **kw)
        if self.failures >= self.max_failures:
            self._give_up(reason, self.unavailable_retry_s)
            return
        self._set("connecting")
        self.force_reconnect(reason)

    def _send_auth(self, ws: Any = None) -> None:
        ws = ws if ws is not None else self._ws
        if ws is None:
            return
        auth = {"op": "auth", "rid": "a1", "auth": dict(self._creds)}
        self.auth_attempts += 1
        try:
            ws.send(json.dumps(auth))
            self._raw_put("sent", self._redact(auth))
            self._set("auth_sent")
        except Exception as e:  # noqa: BLE001  (type only: the exception text may carry the payload)
            self._raw_put("error", {"where": "auth_send", "err_type": type(e).__name__})
            self._fail("ref_auth_send_failed")

    def _on_open(self, ws: Any) -> None:
        super()._on_open(ws)
        self._seq = {}
        self._chan_last = {c: None for c in REF_CHANNELS}           # per-epoch channel freshness
        self._acked = {c: False for c in REF_CHANNELS}              # per-epoch subscription acknowledgements
        self._source_noted = set()
        self._send_auth(ws)

    def _on_close(self, _ws: Any, code: Any, msg: Any) -> None:
        super()._on_close(_ws, code, msg)
        if self.state == "unavailable":
            return
        if code == 4001:
            self._give_up("ref_closed_auth_failed", self.refused_retry_s, close_code=code)
        elif code == 4008:
            self._give_up("ref_closed_policy_violation", self.refused_retry_s, close_code=code)
        else:
            self._set("connecting")

    def _maybe_live(self) -> None:
        if (self.state == "subscribe_sent" and all(self._acked.values())
                and all(v is not None for v in self._chan_last.values())):
            self._set("live")
            self.failures = 0
            self._status("ref_live", epoch=self._epoch)

    def _on_error_ack(self, d: dict) -> None:
        code = d.get("code")
        if code == "auth_unavailable" and self.state == "auth_sent":       # documented: wait, then retry auth
            self._status("ref_auth_not_accepted", code=code, attempts=self.auth_attempts)
            if self.failures + 1 >= self.max_failures:
                self._fail("ref_auth_retries_exhausted", code=code)
                return
            self.failures += 1
            self._set("auth_backoff")
            self._retry_at_mono = time.monotonic() + min(60.0, 2.0 ** self.failures)
        elif code in ("auth_invalid", "auth_expired"):                     # documented: fix credentials first
            self._give_up("ref_credentials_refused", self.refused_retry_s, code=code)
        elif code in ("bad_op", "bad_channel", "bad_filter"):              # our request is wrong: do not loop
            self._give_up("ref_request_rejected", self.refused_retry_s, code=code, channel=d.get("channel"))
        elif code == "auth_required":                                      # subscribed before auth: re-auth
            self._status("ref_auth_required", channel=d.get("channel"))
            self._send_auth()
        else:                                     # sub_limit, rate_limited, auth_attempts (then close 4008), unknown
            self._fail("ref_server_error", code=code, channel=d.get("channel"))

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        self._touch()
        if isinstance(message, (bytes, bytearray)):
            message = bytes(message).decode("utf-8", "replace")
        try:
            d = json.loads(message)
        except ValueError:
            return
        if not isinstance(d, dict):
            return
        op = d.get("op")
        if op == "authed":
            self._set("authenticated")
            sub = self._subscribe_request()
            try:
                self._ws.send(json.dumps(sub))
                self._raw_put("sent", sub)
                self._set("subscribe_sent")
            except Exception as e:  # noqa: BLE001
                self._raw_put("error", {"where": "subscribe_send", "err_type": type(e).__name__})
                self._fail("ref_subscribe_send_failed")
            return
        if op == "subscribed":
            ch, prov = d.get("channel"), d.get("provider")
            if ch in self._acked:
                self._acked[ch] = True
                if prov is not None and str(prov).lower() != self.expected_source:
                    self._status("ref_provider_not_expected", channel=ch, provider=prov, expected=self.expected_source)
                else:
                    self._status("ref_subscribed", channel=ch, provider=prov)
                self._maybe_live()
            else:
                self._status("ref_unexpected_ack", op=op, channel=ch)
            return
        if op == "error":
            self._on_error_ack(d)
            return
        if op is not None:
            if op not in ("pong", "unsubscribed"):
                self._status("ref_control_message", op=op, body=d)
            return
        ch = d.get("channel")
        if ch is None:
            return
        if ch not in self._chan_last:
            self._status("ref_unexpected_channel", channel=ch)
            return
        self._chan_last[ch] = time.monotonic()
        seq = d.get("seq")
        prev = self._seq.get(ch)
        if isinstance(seq, int):
            if prev is not None and seq != prev + 1:
                self._status("ref_seq_gap", channel=ch, previous=prev, seq=seq)
            self._seq[ch] = seq
        if d.get("dropped"):
            self._status("ref_dropped", channel=ch, dropped=d.get("dropped"))
        p = d.get("payload")
        if isinstance(p, dict):                       # live point and snapshot batch both carry `source`
            src = p.get("source")
            ok = isinstance(src, str) and src.lower() == self.expected_source
            key = (ch, src if isinstance(src, str) else repr(src))
            if not ok:
                self.source_mismatches += 1
                if key not in self._source_noted or self.source_mismatches % 1000 == 0:
                    self._status("ref_source_mismatch", channel=ch, source=src, expected=self.expected_source,
                                 count=self.source_mismatches, snapshot=bool(d.get("snapshot")))
            elif key not in self._source_noted:
                self._status("ref_source_seen", channel=ch, source=src, expected=self.expected_source, matches=True)
            self._source_noted.add(key)
        self._maybe_live()

    def supervise(self, now_mono: float) -> None:
        st = self.state
        if st == "unavailable":
            th = self._thread
            if (self._retry_at_mono is not None and now_mono >= self._retry_at_mono
                    and (th is None or not th.is_alive())):
                self.failures = 0
                self._status("reference_feed_retry")
                self.start(timeout=0.0)
            return
        if st == "auth_backoff":
            if self._retry_at_mono is not None and now_mono >= self._retry_at_mono:
                self._send_auth()
            return
        age = now_mono - self._state_mono
        if st in ("configured", "connecting", "auth_sent", "authenticated") and age > self.handshake_timeout_s:
            self._fail("ref_handshake_timeout", stuck_in=st, seconds=round(age, 1))
            return
        if st in ("subscribe_sent", "live"):
            for ch, last in self._chan_last.items():
                if (last is None or not self._acked[ch]) and age > self.handshake_timeout_s:
                    self._fail("ref_subscription_not_confirmed", channel=ch, acked=self._acked[ch],
                               frame_seen=last is not None, seconds=round(age, 1))
                    return
                if last is not None and now_mono - last > self.stale_s:
                    self._fail("ref_channel_stale", channel=ch, seconds=round(now_mono - last, 1))
                    return


class PmBackupFeed(WsFeed):
    """v4 revision 6 PILOT (QMS #103r1 R1), enabled only by --pm-backup: a second, separately identified, RAW-ONLY
    market connection for the same assets and event types (stream `pmb`, feed `PMB:<slug>`), with its own epochs,
    text heartbeat, adaptive reconnect, staleness supervision and first-snapshot clock.  It writes no legacy row and
    no PM_TRADE, keeps no BookState and never touches the primary feed or the primary's staleness clock; its
    lifecycle rows go to the raw ctrl stream.  Nothing is merged: the two streams stay separate and pair_compare.py
    measures what the second connection adds.  It shares the process, RawSink queue and disk with the primary, so a
    common failure of those takes out both (declared, not independent redundancy)."""

    def __init__(self, *, mkt: dict, log: Callable[[dict], None], raw: Any, custom_features: bool = False,
                 on_reconnect: Optional[Callable[..., None]] = None, text_ping_s: float = 10.0,
                 adaptive_reconnect: bool = True, codec_utf8: bool = False) -> None:
        super().__init__(name=f"PMB:{mkt['slug']}", url=PM_WS_URL, log=log, raw=raw, raw_stream="pmb",
                         text_ping_s=text_ping_s, adaptive_reconnect=adaptive_reconnect, codec_utf8=codec_utf8)
        self.mkt = mkt
        self.tokens = {str(mkt["up_token"]), str(mkt["dn_token"])}
        self._custom_features, self._on_reconnect_cb = custom_features, on_reconnect

    def _subscribe_payload(self) -> Optional[dict]:
        p = {"assets_ids": sorted(self.tokens), "type": "market"}
        if self._custom_features:
            p["custom_feature_enabled"] = True
        return p

    def _on_open(self, ws: Any) -> None:
        super()._on_open(ws)
        if self._epoch > 1 and self._on_reconnect_cb is not None:
            self._on_reconnect_cb(self.mkt["condition_id"], self, self._epoch)

    def _handle(self, message: str, recv_wall: float, recv_mono_ns: int) -> None:
        self._touch()                                                       # its own staleness clock only
        if self._epoch in self._first_book_m or "book" not in message:
            return
        data = json.loads(message)
        for ev in (data if isinstance(data, list) else [data]):
            if isinstance(ev, dict) and str(ev.get("event_type") or "").lower() == "book":
                self._first_book_m.setdefault(self._epoch, time.monotonic())
                return


# ---------------------------------------------------------------------------
# Polymarket per-market book feed
# ---------------------------------------------------------------------------
''')

# ---- PM book feed: raw sink, custom features, reconnect callback, book/trade clocks
rep('''    def __init__(self, *, mkt: dict[str, Any], log: Callable[[dict], None], depth_n: int,
                 throttle_ms: float = 0.0) -> None:
        super().__init__(name=f"PM:{mkt['slug']}", url=PM_WS_URL, log=log)''', '''    def __init__(self, *, mkt: dict[str, Any], log: Callable[[dict], None], depth_n: int,
                 throttle_ms: float = 0.0, raw: Any = None, custom_features: bool = False,
                 on_reconnect: Optional[Callable[..., None]] = None, text_ping_s: float = 0.0,
                 adaptive_reconnect: bool = False, codec_utf8: bool = False) -> None:
        super().__init__(name=f"PM:{mkt['slug']}", url=PM_WS_URL, log=log, raw=raw, raw_stream="pm",
                         text_ping_s=text_ping_s, adaptive_reconnect=adaptive_reconnect,
                         codec_utf8=codec_utf8)                                # v4 rev6 (R3, R4, R6)
        self._custom_features, self._on_reconnect_cb = custom_features, on_reconnect
        self._last_book_mono: Optional[float] = None                       # v4 clocks (diagnostic only)
        self._last_trade_mono: Optional[float] = None''')
rep('''    def _subscribe_payload(self) -> Optional[dict]:
        return {"assets_ids": sorted(self.tokens), "type": "market"}

    def _on_open(self, ws: Any) -> None:
        super()._on_open(ws)
''', '''    def _subscribe_payload(self) -> Optional[dict]:
        p = {"assets_ids": sorted(self.tokens), "type": "market"}
        if self._custom_features:
            p["custom_feature_enabled"] = True                             # v4
        return p

    def _on_open(self, ws: Any) -> None:
        super()._on_open(ws)
        if self._epoch > 1 and self._on_reconnect_cb is not None:          # v4: metadata + REST poll on reconnect
            self._on_reconnect_cb(self.mkt["condition_id"], self, self._epoch)
''')
rep('''                        self.book.apply_snapshot(top, ev.get("bids"), ev.get("asks"))
''', '''                        self.book.apply_snapshot(top, ev.get("bids"), ev.get("asks"))
                        self._first_book_m.setdefault(self._epoch, time.monotonic())   # v4 rev6: REST trigger
''')
rep('''        self._touch()
        self.trade_stats["logged"] += 1
''', '''        self._last_trade_mono = time.monotonic()                          # v4 trade clock (diagnostic)
        self._touch()
        self.trade_stats["logged"] += 1
''')
rep('''            for tok in touched:
                self._touch()                      # connection-health touch on every change (pre-throttle)
''', '''            for tok in touched:
                self._last_book_mono = time.monotonic()                  # v4 book clock (diagnostic)
                self._touch()                      # connection-health touch on every change (pre-throttle)
''')

# ---- rolling manager: raw sink, metadata collector, outcome ledger (registered at capture)
rep('''                 spot_fn: Callable[[], Optional[float]], pm_throttle_ms: float = 0.0,
                 discover_fn: Callable[..., Optional[dict]] = discover_active_market) -> None:
        self.log = log''', '''                 spot_fn: Callable[[], Optional[float]], pm_throttle_ms: float = 0.0,
                 discover_fn: Callable[..., Optional[dict]] = discover_active_market,
                 raw: Any = None, custom_features: bool = False, meta: Any = None, ledger: Any = None,
                 poller: Any = None, registry: Any = None, backup: bool = False,
                 raw_log: Optional[Callable[[dict], None]] = None, pm_text_ping_s: float = 0.0,
                 pm_adaptive: bool = False, pm_codec_utf8: bool = False) -> None:
        self.raw, self.custom_features, self.meta, self.ledger = raw, custom_features, meta, ledger   # v4
        self.retired: list = []                                           # v4: reaped feeds until verified stopped
        self.poller, self.registry, self.backup, self.raw_log = poller, registry, backup, raw_log   # v4 rev6
        self.pm_text_ping_s, self.pm_adaptive, self.pm_codec_utf8 = pm_text_ping_s, pm_adaptive, pm_codec_utf8
        self.backups: dict = {}                                           # cid -> PmBackupFeed (pilot only)
        self.log = log''')
rep('''    def _ensure(self, mkt: dict[str, Any]) -> None:
''', '''    def _pm_reconnected(self, cid: str, feed: Any, epoch: int) -> None:
        """v4 rev6: a PM connection opened a new epoch (called on its WS thread; appends work, no I/O)."""
        if self.meta is not None and isinstance(feed, MarketBookFeed):
            self.meta.reconnected(cid)
        if self.poller is not None:
            self.poller.reconnected(cid, feed, epoch)

    def _side(self, what: str, fn: Callable[..., Any], *args: Any) -> None:
        """v4 rev6b (QMS #104 P1): a side-ledger failure (registry, outcome ledger, absent-window census) is
        recorded in the raw ctrl stream and never raised into the capture loop."""
        try:
            fn(*args)
        except Exception as e:  # noqa: BLE001
            if self.raw is not None:
                self.raw.put("ctrl", "recorder", 0, "status", {"event": "side_ledger_error", "what": what,
                                                               "error": type(e).__name__ + ": " + str(e)[:200]})

    def supervise_backups(self) -> None:
        """v4 rev6 pilot: the backup connections' own staleness supervision (same rule as the primary's)."""
        now = time.time()
        for b in list(self.backups.values()):
            if not (b.mkt["window_ts"] <= now <= b.mkt["end_ts"]):
                continue
            age, since = b.last_age_s(), b.since_start_s() or 0.0
            stale = (age > self.staleness_s) if age is not None else since > self.staleness_s
            if not b.connected and since > 5.0:
                stale = True
            if stale:
                b.force_reconnect("staleness", cooldown_s=self.staleness_s)

    def _ensure(self, mkt: dict[str, Any]) -> None:
''')
rep('''        feed = MarketBookFeed(mkt=mkt, log=self.log, depth_n=self.depth_n,
                              throttle_ms=self.pm_throttle_ms)
        ok = feed.start(timeout=10.0)''', '''        feed = MarketBookFeed(mkt=mkt, log=self.log, depth_n=self.depth_n,
                              throttle_ms=self.pm_throttle_ms, raw=self.raw, custom_features=self.custom_features,
                              on_reconnect=(self._pm_reconnected if self.raw is not None else None),
                              text_ping_s=self.pm_text_ping_s, adaptive_reconnect=self.pm_adaptive,
                              codec_utf8=self.pm_codec_utf8)
        if self.registry is not None:                                     # v4 rev6 (T1): the population first
            self._side("registry.register", self.registry.register, mkt, feed.name)
        if self.ledger is not None:                                       # v4: durable outcome interest at capture
            self._side("ledger.register", self.ledger.register, mkt)
        if self.meta is not None:
            self.meta.market_started(mkt)                                 # v4: raw metadata at feed start
        backup = None
        if self.backup and self.raw is not None:                          # v4 rev6 pilot (R1)
            backup = PmBackupFeed(mkt=mkt, log=self.raw_log, raw=self.raw, custom_features=self.custom_features,
                                  on_reconnect=self._pm_reconnected, text_ping_s=self.pm_text_ping_s,
                                  adaptive_reconnect=self.pm_adaptive, codec_utf8=self.pm_codec_utf8)
            self.backups[cid] = backup
        if self.poller is not None:                                       # v4 rev6 (A1): REST verifier series
            self.poller.register(mkt)
            self.poller.attach(cid, feed)
            if backup is not None:
                self.poller.attach(cid, backup)
        if backup is not None:
            backup.start(timeout=0.0)
        ok = feed.start(timeout=10.0)''')
rep('''                self.log({"t": now, "ev": "window_reap", "feed": feed.name, "cid": cid,
                          "events": feed.events, "reconnects": feed.reconnects,
                          "trades": dict(feed.trade_stats)})
''', '''                self.log({"t": now, "ev": "window_reap", "feed": feed.name, "cid": cid,
                          "events": feed.events, "reconnects": feed.reconnects,
                          "trades": dict(feed.trade_stats)})
                if self.meta is not None:
                    self.meta.market_ended(cid)                           # v4
                self.retired.append(feed)                                 # v4: R1 producer verification
                b = self.backups.pop(cid, None)                           # v4 rev6
                if b is not None:
                    b.stop()
                    self.retired.append(b)
                if self.poller is not None:
                    self.poller.unregister(cid)                           # window_end poll already registered
                if self.registry is not None:
                    self._side("registry.capture_ended", self.registry.capture_ended, cid, "window_reap",
                               {"events": feed.events, "reconnects": feed.reconnects})
''')

# ---- recorder orchestration
rep('''            self.mgr.stop_all()
            if self.mgr5 is not None:
                self.mgr5.stop_all()
''', '''            pm_feeds = list(self.mgr.feeds.values()) + list(getattr(self.mgr, "retired", [])) \\
                + list(getattr(self.mgr, "backups", {}).values())                               # v4: R1 (+ rev6 pilot)
            try:                                                          # v4 rev6b (QMS #104 P1): a failing stop
                self.mgr.stop_all()                                       # must never skip the raw-sink cleanup
                if self.mgr5 is not None:
                    self.mgr5.stop_all()
            except Exception as e:  # noqa: BLE001
                stop_errors["mgr"] = type(e).__name__ + ": " + str(e)[:200]
''')
rep('''        self.evlog = EventLog(args.out_dir, self.session_id, gzip_rotate=args.gzip_rotate)
        self.log = self.evlog.log
        self.bin = BinanceFeed(log=self.log, throttle_ms=args.spot_throttle_ms)
        self.cb = CoinbaseFeed(log=self.log, throttle_ms=args.spot_throttle_ms)
        self.mgr = RollingManager(
            log=self.log, depth_n=args.depth_n, span_min=args.span_min, series=args.series,
            staleness_s=args.staleness_s, prefetch_lead_s=args.prefetch_lead_s,
            linger_s=args.linger_s, spot_fn=self.latest_spot, pm_throttle_ms=args.pm_throttle_ms)''',
    '''        self.evlog = EventLog(args.out_dir, self.session_id, gzip_rotate=args.gzip_rotate)
        self.log = self.evlog.log
        # ---- v4 raw capture (disabled when --raw-dir is empty: then this is the v3 recorder)
        self.build = _build_id()
        self.raw = self.meta = self.ledger = self.trades = self.ref = None
        self.registry = self.poller = None                                 # v4 rev6
        self.raw_clean: Optional[bool] = None
        if args.raw_dir:
            self.raw_session = f"{self.session_id}_{secrets.token_hex(4)}"    # collision-resistant, bound to legacy id
            self.raw = raw_capture.RawSink(args.raw_dir, self.raw_session, self.build,
                                           namespace=args.raw_namespace, queue_max=args.raw_queue_max)
            self.registry = ref_meta_outcome.MarketRegistry(
                pathlib.Path(args.raw_dir) / args.raw_namespace / "market_registry.json", self.raw_session)
            self.meta = ref_meta_outcome.MetadataCollector(self.raw.put, refresh_s=args.meta_refresh_s,
                                                           on_observation=self.registry.note_metadata,
                                                           clob_market_info=args.meta_clob_market_info)
            if args.book_poll_s > 0:
                self.poller = book_poller.BookPoller(self.raw.put_tracked, period_s=args.book_poll_s)
            self.ledger = ref_meta_outcome.OutcomeLedger(
                self.raw, pathlib.Path(args.raw_dir) / args.raw_namespace / "outcome_ledger.json",
                poll_s=args.outcome_poll_s)
            if args.binance_trades:
                self.trades = BinanceTradeFeed(log=self._raw_lifecycle_log, raw=self.raw)
            creds = {k: os.environ.get(e) for k, e in (("apiKey", "POLY_API_KEY"), ("secret", "POLY_API_SECRET"),
                                                        ("passphrase", "POLY_API_PASSPHRASE"))}
            if all(creds.values()):
                self.ref = PolyBoltRefFeed(log=self._raw_lifecycle_log, raw=self.raw, creds=creds,
                                           expected_source=args.ref_expected_source, provider=args.ref_provider,
                                           stale_s=args.ref_stale_s)
        self.bin = BinanceFeed(log=self.log, throttle_ms=args.spot_throttle_ms, raw=self.raw)
        self.cb = CoinbaseFeed(log=self.log, throttle_ms=args.spot_throttle_ms, raw=self.raw)
        self.mgr = RollingManager(
            log=self.log, depth_n=args.depth_n, span_min=args.span_min, series=args.series,
            staleness_s=args.staleness_s, prefetch_lead_s=args.prefetch_lead_s,
            linger_s=args.linger_s, spot_fn=self.latest_spot, pm_throttle_ms=args.pm_throttle_ms,
            raw=self.raw, custom_features=args.pm_custom_features, meta=self.meta, ledger=self.ledger,
            poller=self.poller, registry=self.registry, backup=bool(args.pm_backup and self.raw is not None),
            raw_log=self._raw_lifecycle_log,
            pm_text_ping_s=(args.pm_text_ping_s if self.raw is not None else 0.0),
            pm_adaptive=(args.pm_reconnect == "adaptive" and self.raw is not None),
            pm_codec_utf8=(args.pm_utf8_check == "codec" and self.raw is not None))
        self._drop_plan = _parse_drop_plan(args.drop_plan)                 # v4 rev6
        self._absent_checked: set = set()''')
rep('''    def latest_spot(self) -> Optional[float]:''', '''    def _raw_lifecycle_log(self, row: dict) -> None:
        """v4: lifecycle rows of raw-only feeds go to the raw ctrl stream, never to the legacy log."""
        if self.raw is not None:
            self.raw.put("ctrl", "lifecycle", 0, "status", row)

    def latest_spot(self) -> Optional[float]:''')
rep('''        self.bin.start(timeout=10.0)
        self.cb.start(timeout=10.0)
''', '''        self.bin.start(timeout=10.0)
        self.cb.start(timeout=10.0)
        if self.raw is not None:                                          # v4
            self._raw_session_manifest(anchor_wall, anchor_mono_ns)
            if self.registry.recovery_failure is not None:                # v4 rev6: kept aside, reported
                self.raw.put("ctrl", "registry", 0, "status", self.registry.recovery_failure)
            self.meta.start()
            self.ledger.start()
            if self.poller is not None:
                self.poller.start()
            if self.trades is not None:
                self.trades.start(timeout=10.0)
            if self.ref is not None:
                self.ref.start(timeout=10.0)
            else:
                self.raw.put("ctrl", "recorder", 0, "status",
                             {"event": "reference_feed_disabled", "reason": "POLY_API_* credentials not in environment"})
        last_raw_status = 0.0
        last_clock = 0.0
''')
rep('''                    self.bin.force_reconnect("drop_test")
                    self.cb.force_reconnect("drop_test")
''', '''                    self.bin.force_reconnect("drop_test")
                    self.cb.force_reconnect("drop_test")
                    for extra in [self.trades, self.ref] + list(self.mgr.backups.values()):   # v4: every enabled feed
                        if extra is not None:
                            extra.force_reconnect("drop_test")
''')
rep('''                self._stop.wait(0.25)
        finally:
            self.log({"t": time.time(), "ev": "session_stop", "session_id": self.session_id})''',
    '''                if self.raw is not None:                                  # v4: supervision, liveness, clock
                    mono = time.monotonic()
                    for f in (self.trades, self.ref):
                        if f is not None:
                            f.supervise(mono)
                    self.mgr.supervise_backups()                          # v4 rev6 pilot
                    self.mgr._side("drop_plan", self._run_drop_plan, now, anchor_wall)          # v4 rev6
                    self.mgr._side("absent_window", self._note_absent_window, now, anchor_wall)  # v4 rev6 (X2)
                    if (now - last_raw_status) >= a.raw_status_s:
                        last_raw_status = now
                        lingering = [f.name for f in self.mgr.retired if f.alive_threads()]
                        self.mgr.retired = [f for f in self.mgr.retired if f.alive_threads()]
                        if lingering:
                            self.raw.put("ctrl", "recorder", 0, "status",
                                         {"event": "reaped_feed_thread_alive", "feeds": lingering})
                        feeds = [self.bin, self.cb] + [f for f in (self.trades, self.ref) if f is not None] \\
                            + list(self.mgr.feeds.values()) + list(self.mgr.backups.values())
                        self.raw.put("ctrl", "recorder", 0, "status", {
                            "event": "heartbeat", "sink": self.raw.status(),
                            "feeds": [{"feed": f.name, "connected": f.connected, "epoch": f.epoch,
                                       "payload_age_s": f.payload_age_s(), "legacy_event_age_s": f.last_age_s(),
                                       "book_age_s": (None if getattr(f, "_last_book_mono", None) is None
                                                      else round(mono - f._last_book_mono, 3)),
                                       "trade_age_s": (None if getattr(f, "_last_trade_mono", None) is None
                                                       else round(mono - f._last_trade_mono, 3)),
                                       "state": getattr(f, "state", None),
                                       "text_ping": ([f.text_pings, f.text_pongs, f.text_ping_errors, f.protocol_pongs]
                                                     if f._text_ping_s else None),
                                       "events": f.events, "reconnects": f.reconnects} for f in feeds],
                            "book_poller": self.poller.status() if self.poller is not None else None,
                            "outcome_markets": len(self.ledger.markets)})
                    if (now - last_clock) >= a.clock_status_s:
                        last_clock = now
                        self.raw.put("ctrl", "recorder", 0, "status", {"event": "clock", "wall": time.time(),
                                                                       "mono_ns": time.monotonic_ns(),
                                                                       "ntp": _ntp_status(),
                                                                       "clocks": _clock_info(),
                                                                       "chrony": _chrony_tracking()})
                self._stop.wait(0.25)
        finally:
            t0 = time.monotonic()                                         # rev 7: start of the shutdown deadline
            stop_errors: dict = {}                                        # v4 rev6b (QMS #104 P1)
            try:
                self.log({"t": time.time(), "ev": "session_stop", "session_id": self.session_id})
            except Exception as e:  # noqa: BLE001
                stop_errors["legacy_session_stop_row"] = type(e).__name__ + ": " + str(e)[:200]''')
rep('''            self.bin.stop()
            self.cb.stop()
            self.evlog.close()
        return 0
''', '''            try:                                                          # v4 rev6b (QMS #104 P1)
                self.bin.stop()
                self.cb.stop()
            except Exception as e:  # noqa: BLE001
                stop_errors["spot"] = type(e).__name__ + ": " + str(e)[:200]
            if self.raw is not None:                                      # v4: quiesce producers, then the sink
                self._raw_shutdown(pm_feeds, stop_errors, anchor_wall, t0)
            self.evlog.close()
        return 0 if (self.raw is None or self.raw_clean) else 3

    def _raw_shutdown(self, pm_feeds: list, stop_errors: dict, anchor_wall: float, t0: float) -> None:
        """v4 rev6b (QMS #104 P1): every cleanup step is guarded and recorded; whatever fails, the remaining
        producers are still stopped and verified, the raw sink is ALWAYS drained and closed, the final session
        manifest is attempted with clean=false and the process exits 3.  A failed side ledger (registry, outcome
        ledger, REST poller) never bypasses the sink."""
        stopped: dict = {k: False for k in stop_errors}
        errors: dict = dict(stop_errors)
        alive: list = []
        producers_end = t0 + SHUTDOWN_TOTAL_S - SINK_RESERVE_S            # rev 7: producers stop by here, then the sink

        def remaining(cap: float) -> float:
            return max(0.0, min(cap, producers_end - time.monotonic()))

        def step(name: str, fn: Callable[[], Any]) -> None:
            try:
                r = fn()
                stopped[name] = True if r is None else bool(r)
            except Exception as e:  # noqa: BLE001
                stopped[name] = False
                errors[name] = type(e).__name__ + ": " + str(e)[:200]
        try:
            for f in [self.trades, self.ref] + list(self.mgr.backups.values()):
                if f is not None:                                         # rev 7: up to STOP_FEED_S per feed
                    step("stop " + f.name, lambda f=f: f.stop(timeout=remaining(STOP_FEED_S)))
            step("meta", lambda: self.meta.stop(timeout=remaining(30.0)))
            step("ledger", lambda: self.ledger.stop(timeout=remaining(30.0)))
            if self.poller is not None:                                   # v4 rev6: closed REST poll ledger
                step("book_poller", lambda: self.poller.stop(timeout=remaining(30.0)))
            step("registry_census", lambda: self._registry_census(anchor_wall))
            step("registry", self.registry.close_session)
            producers = [self.bin, self.cb] + [f for f in (self.trades, self.ref) if f is not None] + pm_feeds

            def verify_producers() -> bool:                                # R1: every producer thread ended
                for f in producers:
                    for th in (f._thread, getattr(f, "_hb_thread", None)):
                        if th is not None and th.is_alive():
                            th.join(timeout=remaining(10.0))          # rev 7: within the shutdown budget
                alive.extend(sorted({n for f in producers for n in f.alive_threads()}))
                return not alive
            step("producers", verify_producers)
        finally:
            try:
                if not all(stopped.values()):
                    self.raw.put("ctrl", "recorder", 0, "status",
                                 {"event": "producer_stop_timeout", "stopped": stopped, "alive": alive,
                                  "errors": errors})
                self.raw.put("ctrl", "recorder", 0, "status", {"event": "session_stop", "session": self.raw_session})
            except Exception as e:  # noqa: BLE001
                errors["ctrl_records"] = type(e).__name__ + ": " + str(e)[:200]
            try:
                final = self.raw.close(timeout=max(1.0, t0 + SHUTDOWN_TOTAL_S - 5.0 - time.monotonic()))
                self.raw_clean = self.raw.clean(final) and all(stopped.values()) and not errors
            except Exception as e:  # noqa: BLE001
                final = {"state": "close_raised", "error": type(e).__name__ + ": " + str(e)[:200]}
                self.raw_clean = False
            try:
                self._raw_session_manifest(None, None, final_status=final, cleanup_errors=errors)
            except Exception as e:  # noqa: BLE001
                self.raw_clean = False
                errors["final_manifest"] = type(e).__name__ + ": " + str(e)[:200]
            if not self.raw_clean:
                print(json.dumps({"recorder_v4": "RAW SESSION NOT CLEAN", "status": final,
                                  "producers_stopped": stopped, "errors": errors}, default=str),
                      file=sys.stderr, flush=True)

    def _registry_census(self, anchor_wall: float) -> None:
        """v4 rev6b (QMS #104 T1): at session stop, every nominal window that started during the session (at
        least 90 s before the stop) and has no registered market is recorded as absent, so a stalled main loop
        cannot silently omit whole windows."""
        span = self.args.span_min * 60
        first = int(-(-anchor_wall // span) * span)
        for wts in range(first, int(time.time() - 90.0) + 1, span):
            if not any(m.get("window_ts") == wts for m in self.registry.state["markets"].values()):
                self.registry.absent_window(wts, self.args.span_min, {"reason": "no market captured (session-stop census)"})

    def _raw_session_manifest(self, anchor_wall: Optional[float], anchor_mono_ns: Optional[int],
                              final_status: Optional[dict] = None, cleanup_errors: Optional[dict] = None) -> None:
        """v4: the raw tree's session manifest -- producer pin, source hashes, configuration (no secrets)."""
        here = pathlib.Path(__file__).resolve().parent
        path = self.raw.dir / "session_manifest.json"
        try:
            man = json.loads(path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            man = {"raw_session": self.raw_session, "legacy_session": self.session_id, "build": self.build,
                   "envelope": raw_capture.ENVELOPE_VERSION, "legacy_schema_version": SCHEMA_VERSION,
                   "host": socket.gethostname(), "python": sys.version.split()[0],
                   "sources_sha256": {n: hashlib.sha256((here / n).read_bytes()).hexdigest() for n in V4_SOURCES},
                   "args": {k: v for k, v in vars(self.args).items()}, "anchor_wall": anchor_wall,
                   "anchor_mono_ns": anchor_mono_ns, "ntp": _ntp_status(),
                   "reference_feed": "enabled" if self.ref is not None else "disabled (no credentials)",
                   "recovered": self.raw.recovered,
                   "ledger_recovery_failure": self.ledger.recovery_failure,
                   "clocks": _clock_info(), "chrony": _chrony_tracking(),           # v4 rev6 (R5)
                   "registry": str(self.registry.path.name), "registry_recovery_failure": self.registry.recovery_failure,
                   "book_poller": None if self.poller is None else {
                       "period_s": self.poller.period_s, "workers": self.poller.n_workers,
                       "queue_max": self.poller.queue_max, "rate": self.poller.bucket.rate,
                       "burst": self.poller.bucket.burst, "timeout_s": self.poller.timeout_s,
                       "retry_delays": list(self.poller.retry_delays), "cutoff_s": self.poller.cutoff_s,
                       "snapshot_wait_s": self.poller.snapshot_wait_s},
                   "pm_backup_pilot": bool(self.mgr.backup),
                   "pm_utf8_check": self.args.pm_utf8_check if self.mgr.pm_codec_utf8 else "library",
                   "pm_heartbeat": {"text_ping_s": self.mgr.pm_text_ping_s, "reconnect": self.args.pm_reconnect,
                                    "healthy_s": PM_HEALTHY_S, "backoff_s": list(PM_BACKOFF_S)}}
        if final_status is not None:
            man["final_sink_status"] = final_status
            man["clean"] = bool(self.raw_clean)
            man["cleanup_errors"] = cleanup_errors or {}                 # v4 rev6b (QMS #104 P1)
            man["stopped_wall"] = time.time()
            man["clocks_at_stop"] = _clock_info()
            if self.poller is not None:
                man["book_poller_summary"] = getattr(self.poller, "summary", None)
        raw_capture.atomic_replace_json(path, man)

    def _run_drop_plan(self, now: float, anchor_wall: float) -> None:
        """v4 rev6: --drop-plan forced reconnects (pilot / acceptance evidence), each recorded in the ctrl stream."""
        groups = {"pm": lambda: list(self.mgr.feeds.values()), "pmb": lambda: list(self.mgr.backups.values()),
                  "spot": lambda: [f for f in (self.bin, self.cb, self.trades) if f is not None],
                  "ref": lambda: [f for f in (self.ref,) if f is not None]}
        for item in self._drop_plan:
            if item["fired"] or now - anchor_wall < item["at_s"]:
                continue
            item["fired"] = True
            names = ["pm", "pmb", "spot", "ref"] if item["target"] == "all" else [item["target"]]
            feeds = [f for g in names for f in groups[g]()]
            self.raw.put("ctrl", "recorder", 0, "status", {"event": "drop_plan_fire", "target": item["target"],
                                                           "at_s": round(now - anchor_wall, 1),
                                                           "feeds": [f.name for f in feeds],
                                                           "epochs_before": {f.name: f.epoch for f in feeds}})
            t0 = time.monotonic()                 # recorded BEFORE forcing: a socket close can wait ~3 s for the
            for f in feeds:                       # server's close frame, and a fast reconnect may finish meanwhile
                f.force_reconnect("drop_plan")
            self.raw.put("ctrl", "recorder", 0, "status", {"event": "drop_plan_done", "target": item["target"],
                                                           "seconds": round(time.monotonic() - t0, 3)})

    def _note_absent_window(self, now: float, anchor_wall: float) -> None:
        """v4 rev6 (X2): a nominal window that started during this session and has no captured market 90 s after
        its start is recorded as absent (registry + ctrl), so missing windows stay visible."""
        span = self.args.span_min * 60
        wts = int(now // span * span)
        if wts in self._absent_checked or wts < anchor_wall or now - wts < 90.0:
            return
        self._absent_checked.add(wts)
        if any(m.get("window_ts") == wts for m in self.registry.state["markets"].values()):
            return
        detail = {"reason": "no market captured 90 s after the nominal start",
                  "last_discovery_error": getattr(self.mgr.discover_fn, "last_error", None)}
        self.registry.absent_window(wts, self.args.span_min, detail)
        self.raw.put("ctrl", "recorder", 0, "status", {"event": "absent_window", "window_ts": wts, **detail})


def _parse_drop_plan(text: str) -> list:
    """'300:pm,900:pmb' -> [{"at_s": 300.0, "target": "pm", "fired": False}, ...] (targets: all, pm, pmb, spot, ref)."""
    out = []
    for part in (text or "").split(","):
        if not part.strip():
            continue
        at, _, target = part.partition(":")
        target = target.strip() or "all"
        if target not in ("all", "pm", "pmb", "spot", "ref"):
            raise SystemExit(f"--drop-plan: unknown target {target!r}")
        out.append({"at_s": float(at), "target": target, "fired": False})
    return out
''')

# ---- revision 6 (R5): clock identity / resolution / paired samples and chrony offset, for raw records only (the
#      legacy session_start row keeps the v3 _ntp_status() content)
rep('''def _ntp_status() -> dict[str, Any]:
''', '''def _clock_info() -> dict[str, Any]:
    """v4 rev6 (QMS #103r1 R5): each clock's implementation, reported resolution, monotonic / adjustable flags, plus
    paired (wall, monotonic_ns, perf_counter_ns) samples.  Raw `m` is monotonic_ns and `pf` is perf_counter_ns:
    different clocks unless the implementations say otherwise -- never compare them as interchangeable.  These are
    application stamps of complete messages, not NIC arrival, exchange matching time or nanosecond accuracy."""
    out: dict[str, Any] = {}
    for name in ("time", "monotonic", "perf_counter"):
        try:
            ci = time.get_clock_info(name)
            out[name] = {"implementation": ci.implementation, "resolution": ci.resolution,
                         "monotonic": ci.monotonic, "adjustable": ci.adjustable}
        except Exception as e:  # noqa: BLE001
            out[name] = {"error": type(e).__name__}
    out["pairs_wall_mono_ns_perf_ns"] = [(time.time(), time.monotonic_ns(), time.perf_counter_ns()) for _ in range(5)]
    return out


def _chrony_tracking() -> Optional[str]:
    """v4 rev6 (R5): `chronyc tracking` (offset, root delay / dispersion) when chrony runs; None otherwise."""
    if sys.platform.startswith("win"):
        return None
    try:
        out = subprocess.run(["chronyc", "tracking"], capture_output=True, text=True, errors="replace", timeout=6)
        return out.stdout[:1500] if out.returncode == 0 and out.stdout else None
    except Exception:  # noqa: BLE001
        return None


def _ntp_status() -> dict[str, Any]:
''')

# ---- clock-status helper: tolerate non-UTF/locale bytes in time-service output (seen on a German-locale
#      Windows host; Linux timedatectl/chronyc output is unaffected), instead of reader-thread tracebacks
rep('''            out = subprocess.run(["w32tm", "/query", "/status"], capture_output=True,
                                 text=True, timeout=6)''', '''            out = subprocess.run(["w32tm", "/query", "/status"], capture_output=True,
                                 text=True, errors="replace", timeout=6)''')
rep('''                out = subprocess.run(cmd, capture_output=True, text=True, timeout=6)''',
    '''                out = subprocess.run(cmd, capture_output=True, text=True, errors="replace", timeout=6)''')

# ---- arguments and entry point
rep('''    ap.add_argument("--drop-test-s", type=float, default=0.0,
                    help="force one reconnect on every feed at this offset (acceptance #2 evidence; 0=off).")
    return ap
''', '''    ap.add_argument("--drop-test-s", type=float, default=0.0,
                    help="force one reconnect on every feed at this offset (acceptance #2 evidence; 0=off).")
    # ---- v4
    ap.add_argument("--raw-dir", default=os.environ.get("REC_RAW_DIR", ""),
                    help="v4 raw tree root (separate from --out-dir); empty = raw capture off (v3 behaviour).")
    ap.add_argument("--raw-namespace", default=os.environ.get("REC_RAW_NAMESPACE", "dev"),
                    help="raw namespace: dev (development capture) or forward (task-16 enrolment only).")
    ap.add_argument("--raw-queue-max", type=int, default=200_000, help="bounded raw queue (records).")
    ap.add_argument("--pm-custom-features", action=argparse.BooleanOptionalAction, default=True,
                    help="subscribe PM with custom_feature_enabled (best_bid_ask, new_market, market_resolved).")
    ap.add_argument("--binance-trades", action=argparse.BooleanOptionalAction, default=True,
                    help="raw-only Binance btcusdt@trade feed.")
    ap.add_argument("--meta-refresh-s", type=float, default=60.0, help="metadata refresh cadence per active market.")
    ap.add_argument("--outcome-poll-s", type=float, default=60.0, help="outcome ledger fast-poll cadence.")
    ap.add_argument("--raw-status-s", type=float, default=30.0, help="raw ctrl heartbeat cadence.")
    ap.add_argument("--clock-status-s", type=float, default=600.0, help="clock-sync status cadence.")
    ap.add_argument("--ref-expected-source", default="chainlink",
                    help="PolyBolt: every frame's payload.source must EQUAL this (case-insensitive).")
    ap.add_argument("--ref-provider", default="chainlink", choices=["chainlink", "pyth", ""],
                    help="PolyBolt: provider pin on price.crypto (documented values chainlink, pyth; empty = omit; "
                         "price.crypto.twap is Chainlink-only).")
    ap.add_argument("--ref-stale-s", type=float, default=60.0,
                    help="PolyBolt: a channel without a frame for this long reconnects (per channel).")
    # ---- v4 revision 6
    ap.add_argument("--book-poll-s", type=float, default=15.0,
                    help="REST /book verifier cadence per captured asset (0 = off); evidence only, never book state.")
    ap.add_argument("--pm-text-ping-s", type=float, default=10.0,
                    help="PM application heartbeat: TEXT 'PING' cadence on each market connection (0 = off).")
    ap.add_argument("--pm-utf8-check", choices=["codec", "library"], default="codec",
                    help="PM text frames: validated by CPython's strict UTF-8 codec right after the receive stamps "
                         "(codec) or by websocket-client's pure-Python validator before the callback (library, v3).")
    ap.add_argument("--pm-reconnect", choices=["adaptive", "fixed"], default="adaptive",
                    help="PM reconnect wait: adaptive (QMS #103r1 R4) or the v3 fixed 1.5 s.")
    ap.add_argument("--pm-backup", action=argparse.BooleanOptionalAction, default=False,
                    help="PILOT ONLY: a second raw-only PM connection per market (stream pmb); off by default.")
    ap.add_argument("--drop-plan", default="",
                    help="forced reconnects 'offset_s:target,...' with target all|pm|pmb|spot|ref (evidence).")
    ap.add_argument("--meta-clob-market-info", action=argparse.BooleanOptionalAction, default=True,
                    help="also fetch /clob-markets/{condition_id} (itode, fees, tick, minimum size) as metadata.")
    return ap
''')
rep('''    rec = Recorder(args)
    rc = rec.run()''', '''    try:
        rec = Recorder(args)
    except (RuntimeError, FileExistsError) as e:                         # v4: namespace owned / session exists
        print(json.dumps({"recorder_v4": "refused to start", "reason": repr(e)[:300]}), file=sys.stderr, flush=True)
        return 2
    rc = rec.run()''')

for old, new in EDITS:
    n = src.count(old)
    assert n == 1, (n, old[:90])
    src = src.replace(old, new)
OUT.write_text(src, encoding="utf-8", newline="\n")
print("wrote", OUT.name, len(EDITS), "edits", hashlib.sha256(OUT.read_bytes()).hexdigest())
