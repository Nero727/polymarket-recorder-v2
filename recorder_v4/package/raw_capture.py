"""raw_capture.py -- bounded, chunked, hash-pinned writer for the recorder v4 raw streams (SPEC_V4.md).

Repaired after QMS #100 (B1, B2): explicit sink states; every open / encode / write / flush / fsync / compress
step is guarded and counted; a record taken off the queue but not written is counted as `unwritten` and marked
INVALID in the ctrl stream; submissions after close are rejected and counted; close() reports whether the
workers really finished; durability watermarks advance only after successful fsyncs; an exclusive lock owns the
namespace, so recovery touches only abandoned spools; an existing session directory or an already-published
file name is never reused or replaced.

Revision 3 (QMS #101):
  R1  admission is one step under the sink lock: the running-state check, the ordinal, the nonblocking enqueue
      and the pending registration happen together, so close() can never strand an accepted record; clean()
      also requires an empty queue, no in-flight or pending record, no compression backlog and per-stream
      accounting that closes (received + internal == written + dropped + unwritten + rejected).
  R7  recovery never modifies an abandoned spool: the complete-line prefix is copied (and fsynced) into a
      separate derived artifact (`*.recovered.*`), published with the original's and the tail's hashes; the
      original stays as it was.  New session directories and new spools have their directory entries fsynced
      (POSIX) before any record in them counts as durable.
  Loss records carry first/last ORDINAL bounds as well as receipt times (QMS #101 R3).
Revision 4: an enqueue failure other than a full queue is counted (unwritten + failures["enqueue"]), marked as a
write-failure loss interval and returned as (ordinal, False); it is never raised into the producer.
Revision 6 (QMS #103 A4, #103r1 R1/R5): two new streams -- `book` (REST /book verifier evidence) and `pmb` (the
optional raw-only second PM connection of the paired pilot) -- share every guarantee above; an envelope may carry
`pf`, the receiving callback's perf_counter_ns stamp (a different clock origin from `m`; see the session manifest).
Revision 6 (QMS #103r1 R6, measured): the durability bookkeeping no longer holds the admission lock for one long
stretch.  At a 60 s fsync the writer used to discard every synced ordinal and scan the whole pending set for its
minimum under one lock hold (up to 14 ms at 2x load in the latency harness); it now discards in batches of 4,096
with the lock released between batches, and finds the oldest pending ordinal from an admission-ordered deque
(ordinals are issued in increasing order).  The lock and the conservative watermark are kept: durable_ordinal moves
only after every batch of a chunk is discarded.

Producers call put() / put_tracked(), which only stamp an ordinal and enqueue (no disk I/O in callbacks).
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import queue
import sys
import threading
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any, Optional

ENVELOPE_VERSION = "raw1"
STREAMS = ("pm", "spot", "ref", "meta", "outcome", "ctrl", "book", "pmb")


def _hour_key(t: float) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(t))


def _fsync_dir(d: Path) -> None:
    """Make a rename durable on POSIX; a no-op where directories cannot be opened (Windows)."""
    if sys.platform.startswith("win"):
        return
    fd = os.open(str(d), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _mkdir_durable(d: Path, *, exist_ok: bool) -> None:
    """mkdir, then fsync the parent so the new directory entry survives a crash (POSIX)."""
    d.mkdir(parents=True, exist_ok=exist_ok)
    _fsync_dir(d.parent)


def _publish(tmp: Path, final: Path) -> None:
    """Publish tmp as final without ever replacing an existing file (hard link + unlink)."""
    if final.exists():
        raise FileExistsError(f"refusing to replace published file {final.name}")
    os.link(tmp, final)                 # fails if final appeared meanwhile
    os.unlink(tmp)
    _fsync_dir(final.parent)


def _write_json_new(path: Path, obj: Any) -> None:
    """Write a JSON file under a temporary name, fsync it, and publish it without replacing anything."""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    _publish(tmp, path)


def atomic_replace_json(path: Path, obj: Any) -> None:
    """Durable in-place update for files that are meant to change (session manifest, ledger state)."""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def encode_payload(payload: Any) -> tuple[str, str, int]:
    """Exact payload -> (payload type, stored text, byte length).  Text is kept as delivered; bytes go base64;
    our own control dicts are serialised once, compactly."""
    if isinstance(payload, (bytes, bytearray)):
        return "b64", base64.b64encode(bytes(payload)).decode("ascii"), len(payload)
    if isinstance(payload, str):
        return "text", payload, len(payload.encode("utf-8"))
    s = json.dumps(payload, separators=(",", ":"), sort_keys=True, default=str)
    return "json", s, len(s.encode("utf-8"))


def decode_payload(env: dict) -> Any:
    """Inverse of encode_payload for replay: the exact text/bytes that were received."""
    if env["pt"] == "b64":
        return base64.b64decode(env["p"])
    return env["p"]


class NamespaceLock:
    """Exclusive, process-lifetime lock on a raw namespace (fcntl on POSIX, msvcrt on Windows)."""

    def __init__(self, root: Path) -> None:
        _mkdir_durable(root, exist_ok=True)
        self.path = root / ".writer.lock"
        self.fh = open(self.path, "a+b")
        try:
            if sys.platform.startswith("win"):
                import msvcrt
                self.fh.seek(0)
                msvcrt.locking(self.fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            self.fh.close()
            raise RuntimeError(f"raw namespace {root} is owned by another live writer") from e

    def release(self) -> None:
        try:
            if sys.platform.startswith("win"):
                import msvcrt
                self.fh.seek(0)
                msvcrt.locking(self.fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN)
        finally:
            self.fh.close()


class _Chunk:
    def __init__(self, path: Path, stream: str, key: str, part: int) -> None:
        self.path, self.stream, self.key, self.part = path, stream, key, part
        self.fh = None
        self.lines = 0
        self.bytes = 0
        self.first_o = self.last_o = None
        self.first_t = self.last_t = None
        self.kinds: Counter = Counter()
        self.failed: Optional[str] = None
        self.unsynced: list[int] = []


class RawSink:
    def __init__(self, root: str | os.PathLike, session: str, build: str, *, namespace: str = "dev",
                 queue_max: int = 200_000, chunk_max_bytes: int = 256 * 2 ** 20, flush_s: float = 1.0,
                 fsync_s: float = 60.0) -> None:
        self.root = Path(root) / namespace
        self.lock = NamespaceLock(self.root)                       # B2: one live writer per namespace
        self.dir = self.root / f"session_{session}"
        try:
            _mkdir_durable(self.dir, exist_ok=False)                # B2: never reuse a session identity (R7: durable)
        except BaseException:
            self.lock.release()
            raise
        self.session, self.build, self.namespace = session, build, namespace
        self.chunk_max_bytes, self.flush_s, self.fsync_s = chunk_max_bytes, flush_s, fsync_s
        self.q: queue.Queue = queue.Queue(maxsize=queue_max)
        self.queue_max = queue_max
        self._lock = threading.Lock()
        self._ord = 0
        self.state = "running"                                      # running -> closing -> closed | failed_shutdown
        self.received: Counter = Counter()
        self.enqueued: Counter = Counter()
        self.written: Counter = Counter()
        self.dropped: Counter = Counter()
        self.unwritten: Counter = Counter()                         # dequeued but not written (I/O failure)
        self.rejected_after_close: Counter = Counter()
        self.internal: Counter = Counter()                          # records the sink itself writes (loss reports)
        self.failures: Counter = Counter()
        self.max_qsize = 0
        self.max_queue_age_s = 0.0
        self.inflight = 0
        self._loss: list[dict] = []                                 # pending INVALID-interval records
        self._loss_reported = 0
        self._pending: set[int] = set()                             # enqueued, not yet durable
        self._pending_order: deque = deque()                        # the same ordinals in issue order (rev 6)
        self._lost: set[int] = set()                                # dropped / unwritten / rejected ordinals
        self.durable_ordinal = 0
        self._chunks: dict[str, _Chunk] = {}
        self._parts: Counter = Counter()
        self._closed: queue.Queue = queue.Queue()
        self.chunks_finalised = 0
        self.periodic_fsyncs = 0                                    # rev6b: successful periodic sync rounds
        self.last_fsync_wall: Optional[float] = None                # only after every fsync succeeded
        self.last_write_wall: Optional[float] = None
        self._stop = threading.Event()
        self.pause = threading.Event()        # stalls the writer (overflow and drain tests); cleared on close
        self.recovered = self._recover_abandoned()
        self._writer = threading.Thread(target=self._write_loop, name="raw-writer", daemon=True)
        self._compressor = threading.Thread(target=self._compress_loop, name="raw-compressor", daemon=True)
        self._writer.start()
        self._compressor.start()

    # ------------------------------------------------------------------ producer side (callbacks)
    def put_tracked(self, stream: str, feed: str, epoch: int, kind: str, payload: Any, *,
                    t: Optional[float] = None, m: Optional[int] = None,
                    pf: Optional[int] = None) -> tuple[int, bool]:
        """Stamp and enqueue one record; never waits for queue space (it may wait for the admission lock).
        Returns (ordinal, accepted)."""
        if m is None:
            m = time.monotonic_ns()
        if t is None:
            t = time.time()
        with self._lock:                  # R1: check, ordinal, enqueue and pending registration are one step
            self._ord += 1
            o = self._ord
            self.received[stream] += 1
            if self.state != "running":
                self.rejected_after_close[stream] += 1
                self._lost.add(o)
                return o, False
            try:
                self.q.put_nowait((stream, feed, epoch, o, t, m, kind, payload, time.monotonic(), pf))
            except queue.Full:
                self.dropped[stream] += 1
                self._lost.add(o)
                self._note_loss("overflow_invalid_interval", stream, t, o)
                return o, False
            except Exception:  # noqa: BLE001  (never raise into a producer callback; count, mark, fail closed)
                self.unwritten[stream] += 1
                self.failures["enqueue"] += 1
                self._lost.add(o)
                self._note_loss("write_failure_invalid_interval", stream, t, o)
                return o, False
            self.enqueued[stream] += 1
            self._pending.add(o)
            self._pending_order.append(o)
            qs = self.q.qsize()
            if qs > self.max_qsize:
                self.max_qsize = qs
        return o, True

    def put(self, stream: str, feed: str, epoch: int, kind: str, payload: Any, *,
            t: Optional[float] = None, m: Optional[int] = None, pf: Optional[int] = None) -> int:
        return self.put_tracked(stream, feed, epoch, kind, payload, t=t, m=m, pf=pf)[0]

    def is_durable(self, o: int) -> bool:
        """True when record o was written and fsynced (False if it was dropped, unwritten or rejected)."""
        with self._lock:
            return o not in self._lost and o not in self._pending and o <= self.durable_ordinal

    def is_lost(self, o: int) -> bool:
        """True when record o was dropped, left unwritten or rejected after close."""
        with self._lock:
            return o in self._lost

    def _fail(self, kind: str) -> None:
        with self._lock:
            self.failures[kind] += 1

    def _note_loss(self, event: str, stream: str, t: float, o: int) -> None:
        """Merge into the open loss interval of this kind and stream (caller holds _lock).  The interval is
        bounded by ordinals (first_o..last_o; records between them may have been written) and receipt times."""
        for rec in self._loss:
            if rec["event"] == event and rec["stream"] == stream:
                rec["count"] += 1
                rec["first_t"], rec["last_t"] = min(rec["first_t"], t), max(rec["last_t"], t)
                rec["first_o"], rec["last_o"] = min(rec["first_o"], o), max(rec["last_o"], o)
                return
        self._loss.append({"event": event, "stream": stream, "count": 1, "first_t": t, "last_t": t,
                           "first_o": o, "last_o": o})

    # ------------------------------------------------------------------ writer thread
    def _open_chunk(self, stream: str, t: float) -> _Chunk:
        key = _hour_key(t)
        self._parts[(stream, key)] += 1
        part = self._parts[(stream, key)]
        path = self.dir / f"{stream}_{self.session}_{key}_{part:03d}.jsonl.part"
        ch = _Chunk(path, stream, key, part)
        ch.fh = open(path, "x", encoding="utf-8", newline="\n")   # B2: never append to an existing spool
        try:
            _fsync_dir(self.dir)                                    # R7: the new entry is durable before its records
        except BaseException:
            ch.fh.close()
            raise
        return ch

    def _close_chunk(self, ch: _Chunk, status: str = "complete") -> None:
        if ch.fh is not None:
            try:
                ch.fh.flush()
                os.fsync(ch.fh.fileno())
                self._mark_synced(ch)
            except Exception as e:  # noqa: BLE001
                ch.failed = ch.failed or f"close-fsync: {e!r}"[:200]
                self._fail("fsync")
            try:
                ch.fh.close()
            except Exception as e:  # noqa: BLE001
                ch.failed = ch.failed or f"close: {e!r}"[:200]
                self._fail("close")
        self._closed.put((ch, "failed" if ch.failed else status))

    SYNC_BATCH = 4096

    def _mark_synced(self, ch: _Chunk) -> None:
        """Called by the writer after a successful fsync of ch.  Bounded lock holds (revision 6): the ordinals are
        discarded in batches with the lock released between them; durable_ordinal only advances at the end, so a
        concurrent is_durable() can only be too conservative, never wrong."""
        done, ch.unsynced = ch.unsynced, []
        for i in range(0, len(done), self.SYNC_BATCH):
            with self._lock:
                for o in done[i:i + self.SYNC_BATCH]:
                    self._pending.discard(o)
        while True:                               # advance the watermark, also in bounded steps
            with self._lock:
                dq, n = self._pending_order, 0
                while dq and n < self.SYNC_BATCH and dq[0] not in self._pending:
                    dq.popleft()
                    n += 1
                if n < self.SYNC_BATCH:
                    self.durable_ordinal = (dq[0] - 1) if dq else self._ord
                    return

    def _advance_durable(self) -> None:
        """durable_ordinal = every ordinal at or below it is durable or explicitly lost (caller holds _lock).
        The oldest still-pending ordinal is the first entry of the issue-ordered deque that is still pending."""
        dq = self._pending_order
        while dq and dq[0] not in self._pending:
            dq.popleft()
        self.durable_ordinal = (dq[0] - 1) if dq else self._ord

    def _envelope(self, rec: tuple) -> tuple[str, str]:
        stream, feed, epoch, o, t, m, kind, payload = rec[:8]
        pt, p, n = encode_payload(payload)
        env = {"v": ENVELOPE_VERSION, "b": self.build, "s": self.session, "st": stream, "f": feed, "e": epoch,
               "o": o, "t": t, "m": m, "k": kind, "pt": pt, "n": n, "p": p}
        if len(rec) > 9 and rec[9] is not None:
            env["pf"] = rec[9]                                      # revision 6: callback perf_counter_ns stamp
        return stream, json.dumps(env, separators=(",", ":"), ensure_ascii=False) + "\n"

    def _lose(self, rec: tuple, why: str) -> None:
        stream, o, t = rec[0], rec[3], rec[4]
        with self._lock:
            self.unwritten[stream] += 1
            self._pending.discard(o)
            self._lost.add(o)
            self._note_loss("write_failure_invalid_interval", stream, t, o)
            self._advance_durable()
        self._fail(why)

    def _write_record(self, rec: tuple) -> None:
        stream, o, t, kind = rec[0], rec[3], rec[4], rec[6]
        try:
            _, line = self._envelope(rec)
        except Exception:  # noqa: BLE001
            self._lose(rec, "encode")
            return
        nbytes = len(line.encode("utf-8"))
        ch = self._chunks.get(stream)
        if ch is not None and (ch.key != _hour_key(t) or ch.bytes + nbytes > self.chunk_max_bytes or ch.failed):
            self._close_chunk(ch)
            del self._chunks[stream]
            ch = None
        if ch is None:
            try:
                ch = self._open_chunk(stream, t)
            except Exception:  # noqa: BLE001  (e.g. ENOSPC): the record is lost, counted and marked
                self._lose(rec, "open")
                return
            self._chunks[stream] = ch
        try:
            ch.fh.write(line)
        except Exception as e:  # noqa: BLE001
            ch.failed = f"write: {e!r}"[:200]
            self._lose(rec, "write")
            return
        ch.lines += 1
        ch.bytes += nbytes
        ch.kinds[kind] += 1
        ch.unsynced.append(o)
        if ch.first_o is None:
            ch.first_o, ch.first_t = o, t
        ch.last_o, ch.last_t = o, t
        with self._lock:
            self.written[stream] += 1
        self.last_write_wall = time.time()

    def _report_losses(self) -> None:
        with self._lock:
            new = [dict(r) for r in self._loss]
            self._loss = []
        for r in new:
            with self._lock:
                self._ord += 1
                o = self._ord
                self._pending.add(o)
                self._pending_order.append(o)
                self.internal["ctrl"] += 1
            self._write_record(("ctrl", "sink", 0, o, time.time(), time.monotonic_ns(), "status",
                                {**r, "queue_max": self.queue_max}))

    def _sync_all(self) -> None:
        ok = True
        for ch in self._chunks.values():
            try:
                ch.fh.flush()
                os.fsync(ch.fh.fileno())
                self._mark_synced(ch)
            except Exception as e:  # noqa: BLE001
                ok = False
                ch.failed = ch.failed or f"fsync: {e!r}"[:200]
                self._fail("fsync")
        if ok:
            self.last_fsync_wall = time.time()
            self.periodic_fsyncs += 1

    def _write_loop(self) -> None:
        last_flush = last_fsync = time.monotonic()
        while True:
            try:
                while self.pause.is_set() and not self._stop.is_set():
                    time.sleep(0.01)
                try:
                    rec = self.q.get(timeout=0.25)
                except queue.Empty:
                    rec = None
                if rec is not None:
                    self.inflight = 1
                    age = time.monotonic() - rec[8]
                    if age > self.max_queue_age_s:
                        self.max_queue_age_s = age
                    self._write_record(rec)
                    self.inflight = 0
                now = time.monotonic()
                if now - last_flush >= self.flush_s:
                    self._report_losses()
                    for ch in self._chunks.values():
                        try:
                            ch.fh.flush()
                        except Exception as e:  # noqa: BLE001
                            ch.failed = ch.failed or f"flush: {e!r}"[:200]
                            self._fail("flush")
                    last_flush = now
                    hk = _hour_key(time.time())
                    for s, ch in list(self._chunks.items()):
                        if ch.key != hk or ch.failed:
                            self._close_chunk(ch)
                            del self._chunks[s]
                if now - last_fsync >= self.fsync_s:
                    self._sync_all()
                    last_fsync = now
                if self._stop.is_set() and rec is None and self.q.empty():
                    break
            except Exception:  # noqa: BLE001  (never let the writer die silently)
                self._fail("writer_loop")
                self.inflight = 0
                time.sleep(0.05)
        try:
            self._report_losses()
            for ch in list(self._chunks.values()):
                self._close_chunk(ch)
            self._chunks.clear()
        except Exception:  # noqa: BLE001
            self._fail("writer_shutdown")
        self._closed.put(None)

    # ------------------------------------------------------------------ compressor thread
    def _finalise(self, part: Path, status: str, meta: dict, remove_part: Optional[bool] = None) -> None:
        """gz the part, verify the round trip, publish gz then manifest (never replacing anything).
        A complete chunk's part (or a derived recovery copy) is removed after publication; a failed one is kept."""
        if remove_part is None:
            remove_part = status == "complete"
        gz_tmp = part.with_name(part.name.replace(".jsonl.part", ".jsonl.gz.tmp"))
        gz = part.with_name(part.name.replace(".jsonl.part", ".jsonl.gz"))
        man = part.with_name(part.name.replace(".jsonl.part", ".manifest.json"))
        try:
            h_part, size_part = hashlib.sha256(), 0
            with open(part, "rb") as fin, open(gz_tmp, "xb") as raw_out:
                with gzip.GzipFile(fileobj=raw_out, mode="wb", compresslevel=6, mtime=0) as fout:
                    for b in iter(lambda: fin.read(1 << 20), b""):
                        h_part.update(b)
                        size_part += len(b)
                        fout.write(b)
                raw_out.flush()
                os.fsync(raw_out.fileno())
            h_raw, lines, size_raw = hashlib.sha256(), 0, 0
            with gzip.open(gz_tmp, "rb") as f:                     # revision 6: 1 MB blocks, not a Python loop per
                for b in iter(lambda: f.read(1 << 20), b""):      # line (it held the GIL against the WS threads);
                    h_raw.update(b)                               # lines = newline count, as G1 counts them
                    lines += b.count(b"\n")
                    size_raw += len(b)
            if h_part.hexdigest() != h_raw.hexdigest():
                raise RuntimeError("gzip round trip differs from the part file")
            _publish(gz_tmp, gz)
            h_gz_obj = hashlib.sha256()                            # QMS #108 A: 1 MB blocks, never the whole
            with open(gz, "rb") as fg:                             # compressed chunk in memory (same digest)
                for b in iter(lambda: fg.read(1 << 20), b""):
                    h_gz_obj.update(b)
            h_gz = h_gz_obj.hexdigest()
            meta.update({"status": status, "gz": gz.name, "gz_bytes": gz.stat().st_size, "gz_sha256": h_gz,
                         "raw_sha256": h_raw.hexdigest(), "raw_bytes": size_raw, "raw_lines": lines,
                         "part_kept": not remove_part})
            _write_json_new(man, meta)
            if remove_part:
                part.unlink()
                _fsync_dir(part.parent)
            self.chunks_finalised += 1
        except Exception as e:  # noqa: BLE001  (the part file is always kept on failure)
            self._fail("compress")
            meta.update({"status": "failed", "error": repr(e)[:300], "part_kept": True})
            try:
                failed_man = man.with_name(man.name.replace(".manifest.json", ".failed.manifest.json"))
                _write_json_new(failed_man if man.exists() else man, meta)
            except Exception:  # noqa: BLE001
                self._fail("manifest")

    def _compress_loop(self) -> None:
        while True:
            try:
                item = self._closed.get()
                if item is None:
                    break
                ch, status = item
                meta = {"envelope": ENVELOPE_VERSION, "build": self.build, "session": self.session,
                        "namespace": self.namespace, "stream": ch.stream, "hour": ch.key, "part": ch.part,
                        "lines_written": ch.lines, "first_ordinal": ch.first_o, "last_ordinal": ch.last_o,
                        "first_recv_wall": ch.first_t, "last_recv_wall": ch.last_t, "kinds": dict(ch.kinds),
                        "write_error": ch.failed,
                        "finalised_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
                self._finalise(ch.path, status, meta)
            except Exception:  # noqa: BLE001
                self._fail("compressor_loop")

    def _recover_abandoned(self) -> list[dict]:
        """Under the namespace lock every *.part of another session is abandoned (its writer is dead).
        R7: the abandoned spool is never modified.  Its complete-line prefix is copied (and fsynced) into a separate
        `<stem>.recovered.jsonl.part`, which is finalised as `<stem>.recovered.jsonl.gz` + manifest recording the
        original's size and hash and the incomplete tail's size and hash; the original spool stays where it is.
        A spool that already has a manifest (a preserved failure) or a recovered manifest is left alone; a derived
        copy left by an interrupted recovery is set aside and the recovery is redone from the original."""
        out = []
        stamp = int(time.time())
        for tmp in sorted(self.root.glob("session_*/*.tmp")):        # a crash mid-publish: keep, set aside
            if tmp.parent != self.dir:
                orphan = tmp.with_name(tmp.name + f".orphan-{stamp}")
                _publish(tmp, orphan)
                out.append({"orphan_tmp_set_aside": f"{tmp.parent.name}/{orphan.name}"})
        for derived in sorted(self.root.glob("session_*/*.recovered.jsonl.part")):
            if derived.parent != self.dir:
                aside = derived.with_name(derived.name + f".orphan-{stamp}")
                _publish(derived, aside)
                out.append({"interrupted_recovery_set_aside": f"{derived.parent.name}/{aside.name}"})
        for part in sorted(self.root.glob("session_*/*.jsonl.part")):
            if part.parent == self.dir or part.name.endswith(".recovered.jsonl.part"):
                continue
            stem = part.name[:-len(".jsonl.part")]
            if any(part.with_name(stem + sfx).exists() for sfx in (".manifest.json", ".failed.manifest.json",
                                                                    ".recovered.manifest.json")):
                continue
            h, size, cut = hashlib.sha256(), 0, 0
            with open(part, "rb") as f:
                for b in iter(lambda: f.read(1 << 20), b""):
                    h.update(b)
                    i = b.rfind(b"\n")
                    if i >= 0:
                        cut = size + i + 1
                    size += len(b)
            rec = {"part": f"{part.parent.name}/{part.name}", "original_sha256": h.hexdigest(),
                   "original_bytes": size, "original_kept": True, "prefix_bytes": cut,
                   "truncated_tail_bytes": size - cut}
            derived = part.with_name(stem + ".recovered.jsonl.part")
            th = hashlib.sha256()
            with open(part, "rb") as fin, open(derived, "xb") as fout:
                left = cut
                while left:
                    b = fin.read(min(1 << 20, left))
                    if not b:
                        break
                    fout.write(b)
                    left -= len(b)
                th.update(fin.read())
                fout.flush()
                os.fsync(fout.fileno())
            _fsync_dir(derived.parent)
            if size > cut:
                rec["tail_sha256"] = th.hexdigest()
            meta = {"envelope": ENVELOPE_VERSION, "build": None,
                    "session": part.parent.name[len("session_"):], "namespace": self.namespace,
                    "stream": part.name.split("_")[0], "recovered_by_session": self.session, "recovery": rec,
                    "note": "complete-line prefix of an abandoned spool of an unclean stop; the original spool is "
                            "kept unchanged next to this artifact",
                    "finalised_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            self._finalise(derived, "incomplete_tail", meta, remove_part=True)
            out.append(rec)
        return out

    # ------------------------------------------------------------------ status and shutdown
    def status(self) -> dict:
        with self._lock:
            return {"state": self.state, "received": dict(self.received), "enqueued": dict(self.enqueued),
                    "written": dict(self.written), "dropped": dict(self.dropped), "unwritten": dict(self.unwritten),
                    "rejected_after_close": dict(self.rejected_after_close), "internal": dict(self.internal),
                    "failures": dict(self.failures), "qsize": self.q.qsize(), "inflight": self.inflight,
                    "pending": len(self._pending), "max_qsize": self.max_qsize,
                    "queue_max": self.queue_max, "max_queue_age_s": round(self.max_queue_age_s, 3),
                    "chunks_finalised": self.chunks_finalised, "periodic_fsyncs": self.periodic_fsyncs,
                    "compress_backlog": self._closed.qsize(),
                    "last_write_wall": self.last_write_wall, "last_fsync_wall": self.last_fsync_wall,
                    "durable_ordinal": self.durable_ordinal, "ordinal": self._ord,
                    "writer_alive": self._writer.is_alive(), "compressor_alive": self._compressor.is_alive(),
                    "accounting": self._accounting()}

    def _accounting(self) -> dict:
        """Per stream: received + internal == written + dropped + unwritten + rejected (caller holds _lock)."""
        out = {}
        for s in sorted(set(self.received) | set(self.internal) | set(self.written)):
            lhs = self.received[s] + self.internal[s]
            rhs = self.written[s] + self.dropped[s] + self.unwritten[s] + self.rejected_after_close[s]
            out[s] = {"in": lhs, "out": rhs, "closes": lhs == rhs}
        return out

    def clean(self, st: Optional[dict] = None) -> bool:
        """R1: closed workers, nothing queued / in flight / pending / awaiting compression, no loss or failure,
        and closed per-stream accounting."""
        st = st or self.status()
        return (st["state"] == "closed" and not st["failures"] and not st["unwritten"] and not st["dropped"]
                and not st["rejected_after_close"] and not st["writer_alive"] and not st["compressor_alive"]
                and st["qsize"] == 0 and st["inflight"] == 0 and st["pending"] == 0 and st["compress_backlog"] == 0
                and all(a["closes"] for a in st["accounting"].values()))

    def close(self, timeout: float = 120.0) -> dict:
        with self._lock:
            if self.state == "running":
                self.state = "closing"
        deadline = time.monotonic() + timeout                     # rev 7: one deadline for writer and compressor
        self._stop.set()
        self.pause.clear()
        self._writer.join(timeout=max(0.0, deadline - time.monotonic()))
        self._compressor.join(timeout=max(0.0, deadline - time.monotonic()))
        with self._lock:
            done = not self._writer.is_alive() and not self._compressor.is_alive()
            if self.state == "closing":
                self.state = "closed" if done else "failed_shutdown"
        if done:
            self.lock.release()
        return self.status()
