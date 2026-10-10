"""latency_harness.py -- recorder v4 revision 6 receive-path latency acceptance (QMS #103r1 R6, R3, R7).

A paced LOCAL WebSocket server (a separate process, standard library only) sends Polymarket-shaped market messages,
each carrying a message id (`hid`) and its send time (`hs`, perf_counter_ns), into the REAL recorder classes: the
WebSocket receive path (websocket-client), MarketBookFeed with its legacy handler and EventLog, the RawSink with
fsync, chunk rotation and gzip finalisation, the main-thread keepalive cadence, and optionally the pilot's second
raw-only connection and a concurrent spot producer.  It measures application delay under load -- NOT venue-to-host
latency -- with bounded log-scale histograms (no per-event output):
  send_to_callback_ms     server send stamp -> the recorder callback's pf stamp (same perf_counter clock: one host)
  callback_ms             whole _on_message duration (raw enqueue + legacy parse + book update + legacy write)
  callback_to_enqueue_ms  callback entry -> raw record admitted
  admission_lock_wait_ms  wait to acquire the RawSink admission lock, from a WebSocket thread
  lock_hold_ms            how long the sink lock is held, by thread (the durability path holds it in _mark_synced)
  writer_queue_age_ms     enqueue -> written by the writer thread (time.monotonic: coarse on Windows)
  legacy_log_ms           EventLog.log duration (json + locked write + flush)
plus received / missing / duplicated ids per connection, the server's view of the client's frames (the text
heartbeat must arrive as opcode TEXT, R3), chunk rotations and the sink's final accounting.
`--slow-legacy-ms X` makes every 20th legacy write sleep X ms: a controlled fixture that must show up in the next
messages' send_to_callback (the legacy write runs on the WebSocket thread) -- the evidence for whether moving it off
that thread is needed.

usage: python latency_harness.py <out dir> [--rate 1316] [--seconds 120] [--connections 1|2] [--burst-every-s 5]
       [--burst-n 400] [--book-every 50] [--levels 100] [--pm-throttle-ms 100] [--depth-n 15] [--spot-rate 600]
       [--chunk-mb 32] [--fsync-s 5] [--slow-legacy-ms 0] [--utf8-check codec|library] [--port 0]
"""
from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import importlib.util
import json
import math
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CID = "0x" + "c3" * 32
UP, DN = "1" * 77, "2" * 77


# =========================================================================== bounded histogram
class Hist:
    """Log-scale histogram (5 % bucket width from 100 ns); exact count, sum, min and max."""
    R = math.log(1.05)

    def __init__(self) -> None:
        self.b: Counter = Counter()
        self.n, self.sum, self.min, self.max = 0, 0, None, None
        self.lock = threading.Lock()

    def add(self, ns: int) -> None:
        ns = max(int(ns), 0)
        k = int(math.log(max(ns, 100) / 100) / self.R)
        with self.lock:
            self.b[k] += 1
            self.n += 1
            self.sum += ns
            self.min = ns if self.min is None else min(self.min, ns)
            self.max = ns if self.max is None else max(self.max, ns)

    def q(self, p: float):
        if not self.n:
            return None
        target, acc = p * self.n, 0
        for k in sorted(self.b):
            acc += self.b[k]
            if acc >= target:
                return 100 * math.exp((k + 1) * self.R)
        return self.max

    def summary(self) -> dict:
        ms = lambda v: None if v is None else round(v / 1e6, 4)  # noqa: E731
        return {"n": self.n, "p50_ms": ms(self.q(0.5)), "p95_ms": ms(self.q(0.95)), "p99_ms": ms(self.q(0.99)),
                "p999_ms": ms(self.q(0.999)), "max_ms": ms(self.max), "mean_ms": ms(self.sum / self.n if self.n else None)}


# =========================================================================== minimal WebSocket server (stdlib)
def _frame(payload: bytes, opcode: int = 1) -> bytes:
    n = len(payload)
    hdr = bytes([0x80 | opcode])
    if n < 126:
        hdr += bytes([n])
    elif n < 65536:
        hdr += bytes([126]) + n.to_bytes(2, "big")
    else:
        hdr += bytes([127]) + n.to_bytes(8, "big")
    return hdr + payload


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        b = sock.recv(n - len(buf))
        if not b:
            raise ConnectionError("closed")
        buf += b
    return buf


def _read_frame(sock: socket.socket) -> tuple[int, bytes]:
    b0, b1 = _recv_exact(sock, 2)
    opcode, n = b0 & 0x0F, b1 & 0x7F
    if n == 126:
        n = int.from_bytes(_recv_exact(sock, 2), "big")
    elif n == 127:
        n = int.from_bytes(_recv_exact(sock, 8), "big")
    mask = _recv_exact(sock, 4) if b1 & 0x80 else b"\0\0\0\0"
    data = bytearray(_recv_exact(sock, n))
    for i in range(n):
        data[i] ^= mask[i % 4]
    return opcode, bytes(data)


class _Conn:
    def __init__(self, sock: socket.socket) -> None:
        self.sock, self.lock = sock, threading.Lock()
        self.opcodes: Counter = Counter()
        self.text_pings = self.protocol_pings = 0
        self.subscribed = threading.Event()
        self.alive = True

    def send(self, data: bytes, opcode: int = 1) -> None:
        with self.lock:
            self.sock.sendall(_frame(data, opcode))

    def reader(self) -> None:
        try:
            while self.alive:
                op, data = _read_frame(self.sock)
                self.opcodes[op] += 1
                if op == 1:
                    if data == b"PING":
                        self.text_pings += 1
                        self.send(b"PONG")
                    else:
                        self.subscribed.set()
                elif op == 9:
                    self.protocol_pings += 1
                    self.send(data, 0xA)
                elif op == 8:
                    break
        except (ConnectionError, OSError):
            pass
        self.alive = False


def _message(i: int, rng_state: list, book: bool, levels: int) -> bytes:
    """A Polymarket-shaped event with the harness id and send stamp (filled at send time)."""
    x = rng_state[0] = (rng_state[0] * 1103515245 + 12345) & 0x7FFFFFFF
    ts = str(1_800_000_000_000 + i)
    if book:
        evs = []
        for tok in (UP, DN):
            bids = [{"price": "0.%03d" % (500 - k), "size": str(10 + (x + k) % 900)} for k in range(levels)]
            asks = [{"price": "0.%03d" % (501 + k), "size": str(10 + (x + 3 * k) % 900)} for k in range(levels)]
            evs.append({"event_type": "book", "asset_id": tok, "market": CID, "timestamp": ts,
                        "hash": "%040x" % x, "bids": bids, "asks": asks, "hid": i})
        return json.dumps(evs).encode()
    p = 400 + x % 200
    side = "BUY" if x & 1 else "SELL"
    ev = {"market": CID, "event_type": "price_change", "timestamp": ts, "hid": i, "price_changes": [
        {"asset_id": UP, "price": "0.%03d" % p, "size": str(x % 5000), "side": side, "hash": "%040x" % (x * 7),
         "best_bid": "0.%03d" % min(p, 500), "best_ask": "0.%03d" % max(p + 1, 501)},
        {"asset_id": DN, "price": "0.%03d" % (1000 - p), "size": str(x % 5000), "side": "SELL" if side == "BUY" else "BUY",
         "hash": "%040x" % (x * 13), "best_bid": "0.%03d" % min(999 - p, 499), "best_ask": "0.%03d" % max(1000 - p, 500)}]}
    return json.dumps(ev).encode()


def server_main(a: argparse.Namespace) -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", a.port))
    srv.listen(8)
    print(json.dumps({"port": srv.getsockname()[1]}), flush=True)
    conns: list[_Conn] = []

    def acceptor() -> None:
        while True:
            try:
                s, _ = srv.accept()
            except OSError:
                return
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            req = b""
            while b"\r\n\r\n" not in req:
                req += s.recv(4096)
            key = next(line.split(b":", 1)[1].strip() for line in req.split(b"\r\n")
                       if line.lower().startswith(b"sec-websocket-key"))
            acc = base64.b64encode(hashlib.sha1(key + GUID.encode()).digest())
            s.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                      b"Sec-WebSocket-Accept: " + acc + b"\r\n\r\n")
            c = _Conn(s)
            conns.append(c)
            threading.Thread(target=c.reader, daemon=True).start()
    threading.Thread(target=acceptor, daemon=True).start()
    deadline = time.monotonic() + 60
    while (len(conns) < a.connections or not all(c.subscribed.is_set() for c in conns)) and time.monotonic() < deadline:
        time.sleep(0.01)
    total = int(a.rate * a.seconds)
    rng = [12345]
    t0 = time.perf_counter()
    i, sent_bursts = 0, 0
    next_burst = a.burst_every_s if a.burst_every_s > 0 else float("inf")
    while i < total:
        now = time.perf_counter() - t0
        due = min(total, int(now * a.rate) + 1)
        if now >= next_burst:
            due = min(total, due + a.burst_n)
            next_burst += a.burst_every_s
            sent_bursts += 1
        while i < due:
            body = _message(i, rng, a.book_every > 0 and i % a.book_every == 0, a.levels)
            stamp = str(time.perf_counter_ns()).encode()
            body = body[:-1] + b',"hs":' + stamp + body[-1:] if body.endswith(b"}") \
                else body[:-2] + b',"hs":' + stamp + body[-2:]
            for c in conns:
                if c.alive:
                    try:
                        c.send(body)
                    except OSError:
                        c.alive = False
            i += 1
        time.sleep(0.0005)
    time.sleep(2.0)
    print(json.dumps({"sent": i, "bursts": sent_bursts, "seconds": round(time.perf_counter() - t0, 3),
                      "connections": [{"opcodes": dict(c.opcodes), "text_pings": c.text_pings,
                                       "protocol_pings": c.protocol_pings} for c in conns]}), flush=True)
    for c in conns:
        try:
            c.send(b"", 8)
        except OSError:
            pass


# =========================================================================== client side: the real recorder classes
def _load_v4():
    spec = importlib.util.spec_from_file_location("v4h", HERE / "recorder_v4_proposed.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TimedLock:
    """Wraps the RawSink admission lock: wait time per WebSocket thread, hold time per thread name."""

    def __init__(self, inner, H: dict) -> None:
        self.inner, self.H, self.tl = inner, H, threading.local()

    def __enter__(self):
        a = time.perf_counter_ns()
        self.inner.acquire()
        b = time.perf_counter_ns()
        name = threading.current_thread().name
        if name.startswith("PM"):
            self.H["admission_lock_wait"].add(b - a)
        self.tl.t = b
        return self

    def __exit__(self, *exc):
        held = time.perf_counter_ns() - self.tl.t
        name = threading.current_thread().name
        key = "lock_hold_ws" if name.startswith("PM") else ("lock_hold_writer" if name == "raw-writer" else "lock_hold_other")
        self.H[key].add(held)
        self.inner.release()
        return False


def client_main(a: argparse.Namespace) -> dict:
    import raw_capture
    V4 = _load_v4()
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    srv = subprocess.Popen([sys.executable, "-u", str(Path(__file__).resolve()), str(out), "--server",
                            "--rate", str(a.rate), "--seconds", str(a.seconds), "--connections", str(a.connections),
                            "--burst-every-s", str(a.burst_every_s), "--burst-n", str(a.burst_n),
                            "--book-every", str(a.book_every), "--levels", str(a.levels), "--port", str(a.port)],
                           stdout=subprocess.PIPE, text=True)
    port = json.loads(srv.stdout.readline())["port"]
    url = f"ws://127.0.0.1:{port}"
    H = {k: Hist() for k in ("callback", "callback_to_enqueue", "enqueue_call", "admission_lock_wait", "lock_hold_ws",
                             "lock_hold_writer", "lock_hold_other", "writer_queue_age", "legacy_log")}
    session = f"harness_{int(time.time())}"
    sink = raw_capture.RawSink(out / "raw", session, "harness", chunk_max_bytes=a.chunk_mb * 2 ** 20,
                               fsync_s=a.fsync_s)
    sink._lock = TimedLock(sink._lock, H)
    evlog = V4.EventLog(out / "legacy", session)
    orig_log = evlog.log
    calls = [0]

    def timed_log(row: dict) -> None:
        t = time.perf_counter_ns()
        calls[0] += 1
        if a.slow_legacy_ms > 0 and calls[0] % 20 == 0:
            time.sleep(a.slow_legacy_ms / 1000.0)
        orig_log(row)
        H["legacy_log"].add(time.perf_counter_ns() - t)
    evlog.log = timed_log
    tl = threading.local()
    orig_put = sink.put_tracked

    def put_tracked(stream, feed, epoch, kind, payload, **kw):
        t = time.perf_counter_ns()
        r = orig_put(stream, feed, epoch, kind, payload, **kw)
        if kind == "msg" and stream in ("pm", "pmb"):
            e = time.perf_counter_ns()
            H["enqueue_call"].add(e - t)
            if getattr(tl, "t0", None) is not None:
                H["callback_to_enqueue"].add(e - tl.t0)
        return r
    sink.put_tracked = put_tracked
    orig_write = sink._write_record

    def write_record(rec):
        H["writer_queue_age"].add(int((time.monotonic() - rec[8]) * 1e9))
        return orig_write(rec)
    sink._write_record = write_record
    mkt = {"condition_id": CID, "slug": "harness", "window_ts": int(time.time()), "span_min": 15,
           "end_ts": time.time() + 3600, "up_token": UP, "dn_token": DN}
    codec = a.utf8_check == "codec"
    feeds = [V4.MarketBookFeed(mkt=mkt, log=evlog.log, depth_n=a.depth_n, throttle_ms=a.pm_throttle_ms, raw=sink,
                               custom_features=True, text_ping_s=a.text_ping_s, adaptive_reconnect=True,
                               codec_utf8=codec)]
    if a.connections == 2:
        feeds.append(V4.PmBackupFeed(mkt=mkt, log=lambda r: sink.put("ctrl", "lifecycle", 0, "status", r), raw=sink,
                                     custom_features=True, text_ping_s=a.text_ping_s, codec_utf8=codec))
    for f in feeds:
        f.url = url
        attr = "_on_data_codec" if codec else "_on_message"      # rev6b: the callback the active mode uses
        orig = getattr(f, attr)

        def wrapped(*args, _orig=orig):
            t0 = time.perf_counter_ns()
            tl.t0 = t0
            _orig(*args)
            H["callback"].add(time.perf_counter_ns() - t0)
            tl.t0 = None
        setattr(f, attr, wrapped)
    stop = threading.Event()

    def keepalives() -> None:                       # the recorder main loop's 0.25 s cadence
        while not stop.is_set():
            for f in feeds[:1]:
                f.emit_keepalives(1.0, time.time())
            stop.wait(0.25)

    def spot() -> None:                             # concurrent spot load: raw put + legacy row, paced
        i, t0 = 0, time.perf_counter()
        body = json.dumps({"u": 1, "s": "BTCUSDT", "b": "60000.00", "B": "1.0", "a": "60000.01", "A": "1.0"})
        while not stop.is_set():
            due = int((time.perf_counter() - t0) * a.spot_rate)
            while i < due:
                sink.put("spot", "BIN", 1, "msg", body)
                evlog.log({"t": time.time(), "m": time.monotonic_ns(), "src": "BIN", "px": 60000.0, "bid": 60000.0,
                           "ask": 60000.01, "bid_sz": 1.0, "ask_sz": 1.0})
                i += 1
            time.sleep(0.001)
    threads = [threading.Thread(target=keepalives, daemon=True)]
    if a.spot_rate > 0:
        threads.append(threading.Thread(target=spot, daemon=True))
    for f in feeds:
        f.start(timeout=10.0)
    for th in threads:
        th.start()
    srv_out = srv.stdout.readline()
    server = json.loads(srv_out) if srv_out.strip() else {"error": "server produced no summary"}
    srv.wait(timeout=60)
    time.sleep(1.0)
    stop.set()
    stopped = [f.stop(timeout=10.0) for f in feeds]       # as the recorder: up to 10 s per producer thread
    final = sink.close()
    evlog.close()
    # ---- offline: send -> callback, missing / duplicated ids, from the raw tree
    s2c = {f.name: Hist() for f in feeds}
    got = {f.name: Counter() for f in feeds}
    sd = sink.dir
    for g in sorted(sd.glob("*.jsonl.gz")):
        if not (g.name.startswith("pm_") or g.name.startswith("pmb_")):
            continue
        with gzip.open(g, "rt", encoding="utf-8") as fh:
            for line in fh:
                e = json.loads(line)
                if e["k"] != "msg" or "pf" not in e or not e["p"].startswith(("{", "[")):
                    continue
                d = json.loads(e["p"])
                x = d[-1] if isinstance(d, list) else d
                if "hid" in x and "hs" in x:
                    got[e["f"]][x["hid"]] += 1
                    s2c[e["f"]].add(e["pf"] - x["hs"])
    sent = server.get("sent", 0)
    ids = {f: {"received": len(c), "missing": sent - len(c), "duplicated": sum(1 for v in c.values() if v > 1)}
           for f, c in got.items()}
    chunks = Counter(m.name.split("_")[0] for m in sd.glob("*.manifest.json"))
    pins = {n: hashlib.sha256((HERE / n).read_bytes()).hexdigest()               # rev6b: the measured build
            for n in ("recorder_v4_proposed.py", "raw_capture.py", "latency_harness.py")}
    import websocket as _wsm
    res = {"config": vars(a), "pins": pins, "websocket_client": getattr(_wsm, "__version__", None),
           "server": server, "ids": ids,
           "send_to_callback_ms": {f: h.summary() for f, h in s2c.items()},
           "metrics": {k: h.summary() for k, h in H.items()},
           "text_heartbeat": [{"feed": f.name, "text_pings": f.text_pings, "text_pongs": f.text_pongs,
                               "protocol_pongs": f.protocol_pongs} for f in feeds],
           "chunks_finalised_by_stream": dict(chunks), "periodic_fsyncs": final.get("periodic_fsyncs"),
           "sink_clean": sink.clean(final),
           "sink_max_queue_age_s": final.get("max_queue_age_s"), "feeds_stopped": stopped,
           "platform": {"python": sys.version.split()[0], "platform": sys.platform,
                        "perf_counter": str(time.get_clock_info("perf_counter")),
                        "monotonic": str(time.get_clock_info("monotonic"))},
           "meaning": "local application delay under load (same host, same perf_counter clock); not venue-to-host "
                      "latency; histogram quantiles are bucket upper bounds (5 % resolution)"}
    (out / "latency_result.json").write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    return res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir")
    ap.add_argument("--server", action="store_true")
    ap.add_argument("--rate", type=float, default=1316.0)
    ap.add_argument("--seconds", type=float, default=120.0)
    ap.add_argument("--connections", type=int, default=1, choices=[1, 2])
    ap.add_argument("--burst-every-s", type=float, default=5.0)
    ap.add_argument("--burst-n", type=int, default=400)
    ap.add_argument("--book-every", type=int, default=50)
    ap.add_argument("--levels", type=int, default=100)
    ap.add_argument("--pm-throttle-ms", type=float, default=100.0)
    ap.add_argument("--depth-n", type=int, default=15)
    ap.add_argument("--spot-rate", type=float, default=600.0)
    ap.add_argument("--chunk-mb", type=int, default=32)
    ap.add_argument("--fsync-s", type=float, default=5.0)
    ap.add_argument("--text-ping-s", type=float, default=10.0)
    ap.add_argument("--slow-legacy-ms", type=float, default=0.0)
    ap.add_argument("--utf8-check", choices=["codec", "library"], default="codec")
    ap.add_argument("--port", type=int, default=0)
    a = ap.parse_args(argv)
    if a.server:
        server_main(a)
        return 0
    res = client_main(a)
    print(json.dumps({k: res[k] for k in ("ids", "send_to_callback_ms", "text_heartbeat", "sink_clean",
                                          "chunks_finalised_by_stream")}, indent=1))
    print(json.dumps({k: v for k, v in res["metrics"].items()}, indent=1))
    ok = res["sink_clean"] and all(v["missing"] == 0 and v["duplicated"] == 0 for v in res["ids"].values())
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
