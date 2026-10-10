"""load_test.py -- bounded replay load test for the v4 RawSink (QMS #99 acceptance gate "Load and storage").

Pushes PM-like payloads through RawSink.put() at a fixed rate for a fixed time, from several producer threads,
and reports what the gate needs: received / written / dropped, maximum queue depth, writer lag at the end,
chunks finalised, bytes, and peak resident memory where the platform exposes it.

Default target: twice the supplied burst, 1,316 messages/s of about 611 bytes (0.804 MB/s), for 300 s.
Optionally replays real raw payloads from a probe file (one JSON object per line with key "raw").

usage: python load_test.py OUT_DIR [--rate 1316] [--spot-rate 600] [--seconds 300] [--threads 2]
                            [--replay probe.jsonl.gz] [--allow-unmeasured-rss]

Revision 5 (QMS #102r1 D1, approved prospectively): the former total-drain gate is replaced by two independent
gates -- queue catch-up (from the last producer's own completion time to an empty queue with nothing in flight;
10 s at 1x, 20 s at 2x) and clean finalisation (final fsync + compression + manifests; 60 s) -- and the total
stop time is reported.  --finalise-stress fills the PM AND spot open chunks to 95 % of 256 MB before closing, the
worst case for finalisation.  The earlier 10.3 s result remains a FAIL under the earlier total-drain rule.

Revision 6 (QMS #103 X1, #103r1 R1): the load covers every configured stream -- PM, spot and the REST verifier's
`book` records (dict payloads with a ~3.4 KB body, the measured mean) -- and, with --pm-backup, the pilot's `pmb`
stream at the same PM rate (the dual-connection budgets: 2 x 1,316 PM msg/s at 1x).  --finalise-stress fills the
open chunk of EVERY configured stream (pm, spot, book, and pmb when enabled) before closing.

Revision 3 (QMS #101): synthetic payloads are padded to the declared real average sizes (625 B PM, 122 B spot,
measured on the 22-minute smoke capture); the result requires the achieved PM and spot message rates AND payload
byte rates to reach 95 % of the declared targets, and a MEASURED peak RSS within the frozen limit.  Unknown RSS is
reported as UNQUALIFIED (exit 2), never PASS.  This tests the sink, not the live feeds or the whole recorder.
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import random
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import raw_capture  # noqa: E402


def peak_rss_mb() -> float | None:
    try:
        import resource                                   # Linux / macOS
        r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return r / 1024.0 if sys.platform != "darwin" else r / 2 ** 20
    except ImportError:
        try:
            import ctypes
            from ctypes import wintypes

            class PMC(ctypes.Structure):
                _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                            ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                            ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
            k32, psapi = ctypes.WinDLL("kernel32"), ctypes.WinDLL("psapi")
            k32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(PMC), wintypes.DWORD]
            psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
            c = PMC()
            c.cb = ctypes.sizeof(PMC)
            ok = psapi.GetProcessMemoryInfo(k32.GetCurrentProcess(), ctypes.byref(c), c.cb)
            return c.PeakWorkingSetSize / 2 ** 20 if ok and c.PeakWorkingSetSize else None   # unknown, never 0
        except Exception:  # noqa: BLE001
            return None


def _pad(msgs: list[str], target: int) -> list[str]:
    """Pad JSON objects with a "pad" field so each reaches `target` bytes (none is shortened)."""
    out = []
    for m in msgs:
        short = target - len(m.encode()) - len(',"pad":""')
        out.append(m[:-1] + ',"pad":"' + "x" * short + '"}' if short > 0 else m)
    return out


def payloads(replay: str | None, n: int = 5000) -> list[str]:
    if replay:
        out = []
        with gzip.open(replay, "rt", encoding="utf-8") as f:
            for line in f:
                out.append(json.loads(line)["raw"])
        return out
    rnd = random.Random(1)
    out = []
    for i in range(n):
        body = {"event_type": "price_change", "market": "0x" + "ab" * 32, "timestamp": str(1791470000000 + i),
                "price_changes": [{"asset_id": str(rnd.getrandbits(250)), "price": "0.%02d" % rnd.randint(1, 99),
                                   "size": "%.2f" % rnd.uniform(1, 500), "side": rnd.choice(["BUY", "SELL"]),
                                   "hash": "%040x" % rnd.getrandbits(160), "best_bid": "0.49", "best_ask": "0.51"}
                                  for _ in range(2)]}
        out.append(json.dumps(body, separators=(",", ":")))
    return out


def spot_payloads(n: int = 2000) -> list[str]:
    """Binance bookTicker-shaped payloads (about 120 bytes)."""
    rnd = random.Random(2)
    return [json.dumps({"u": 60000000000 + i, "s": "BTCUSDT", "b": "%.2f" % (81000 + rnd.random() * 50),
                        "B": "%.5f" % rnd.uniform(0.001, 5), "a": "%.2f" % (81001 + rnd.random() * 50),
                        "A": "%.5f" % rnd.uniform(0.001, 5)}, separators=(",", ":")) for i in range(n)]


def book_payloads(n: int = 50, body_bytes: int = 3400) -> list[dict]:
    """REST /book attempt records shaped like book_poller's `http` records (exact body text kept)."""
    rnd = random.Random(3)
    out = []
    for i in range(n):
        lv = []
        while len(json.dumps(lv)) < body_bytes - 300:
            lv.append({"price": "0.%02d" % rnd.randint(1, 99), "size": "%.2f" % rnd.uniform(1, 5000)})
        body = json.dumps({"market": "0x" + "ab" * 32, "asset_id": str(rnd.getrandbits(250)), "timestamp": str(i),
                           "hash": "%040x" % rnd.getrandbits(160), "bids": lv[: len(lv) // 2], "asks": lv[len(lv) // 2:]})
        out.append({"method": "GET", "url": "https://clob.polymarket.com/book?token_id=x", "status": 200,
                    "complete": True, "headers": {"content-type": "application/json"}, "body": body,
                    "body_len": len(body), "body_sha256": "0" * 64, "poll_id": i, "attempt": 1,
                    "t_req": time.time(), "m_req": 0, "t_resp": time.time(), "m_resp": 0,
                    "epochs_req": {"PM:x": {"e": 1, "connected": True}}, "epochs_resp": {"PM:x": {"e": 1, "connected": True}}})
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir")
    ap.add_argument("--rate", type=float, default=1316.0, help="PM messages per second")
    ap.add_argument("--spot-rate", type=float, default=600.0, help="spot messages per second (all-feed load)")
    ap.add_argument("--seconds", type=float, default=300.0)
    ap.add_argument("--threads", type=int, default=2)
    ap.add_argument("--replay", default=None)
    ap.add_argument("--queue-max", type=int, default=200_000)
    ap.add_argument("--max-queue-age-s", type=float, default=2.0, help="frozen gate: oldest queued record age")
    ap.add_argument("--max-queue-drain-s", type=float, default=10.0,
                    help="gate (QMS #102r1): producer completion -> writer caught up (queue empty, nothing in flight)")
    ap.add_argument("--max-finalise-s", type=float, default=60.0,
                    help="gate (QMS #102r1): writer caught up -> clean close (final fsync + compression + manifests)")
    ap.add_argument("--max-rss-mb", type=float, default=512.0, help="frozen gate: peak resident memory (measured)")
    ap.add_argument("--pm-bytes-per-msg", type=int, default=625, help="declared mean PM payload size (smoke 3)")
    ap.add_argument("--spot-bytes-per-msg", type=int, default=122, help="declared mean spot payload size (smoke 3)")
    ap.add_argument("--min-achieved", type=float, default=0.95, help="achieved / declared rate floor")
    ap.add_argument("--finalise-stress", action="store_true",
                    help="fill the PM AND spot open chunks to --stress-fill of 256 MB as fast as the writer allows, "
                         "then close: exercises the worst-case close (two near-full chunks, compression backlog); "
                         "the rate gates do not apply in this mode")
    ap.add_argument("--stress-fill", type=float, default=0.95)
    ap.add_argument("--book-rate", type=float, default=0.27, help="REST verifier records per second (4 assets / 15 s)")
    ap.add_argument("--pm-backup", action="store_true", help="also load the pilot's pmb stream at the PM rate")
    ap.add_argument("--allow-unmeasured-rss", action="store_true",
                    help="development host only: report UNQUALIFIED instead of failing when RSS is unknown")
    a = ap.parse_args()
    msgs = payloads(a.replay) if a.replay else _pad(payloads(None), a.pm_bytes_per_msg)
    spots = _pad(spot_payloads(), a.spot_bytes_per_msg)
    books = book_payloads()
    avg = sum(len(m.encode()) for m in msgs) / len(msgs)
    spot_avg = sum(len(m.encode()) for m in spots) / len(spots)
    sink = raw_capture.RawSink(a.out_dir, f"load{int(time.time())}_{random.getrandbits(32):08x}", "loadtest",
                               queue_max=a.queue_max)
    chunk_max = sink.chunk_max_bytes
    if a.finalise_stress:
        plan = [("pm", msgs, 0.0), ("spot", spots, 0.0), ("book", books, 0.0)] + ([("pmb", msgs, 0.0)] if a.pm_backup else [])
    else:
        plan = [("pm", msgs, a.rate / a.threads) for _ in range(a.threads)] + ([("spot", spots, a.spot_rate)] if a.spot_rate > 0 else []) \
            + ([("book", books, a.book_rate)] if a.book_rate > 0 else []) \
            + ([("pmb", msgs, a.rate / a.threads) for _ in range(a.threads)] if a.pm_backup else [])
    stop_at = time.monotonic() + a.seconds
    sent = [0] * len(plan)
    done_at = [None] * len(plan)

    def open_bytes(stream: str) -> int:
        ch = sink._chunks.get(stream)
        return ch.bytes if ch is not None else 0

    def producer(k: int) -> None:
        stream, data, rate = plan[k]
        i, t0 = k, time.monotonic()
        if a.finalise_stress:                      # pace to the writer; stop when this stream's chunk is near full
            target = a.stress_fill * chunk_max
            while open_bytes(stream) < target and time.monotonic() - t0 < 1800:
                if sink.q.qsize() > 1000:          # keep the overshoot past the target far below one rotation
                    time.sleep(0.002)
                    continue
                for _ in range(200):
                    sink.put(stream, f"{stream.upper()}:stress", 1, "msg", data[i % len(data)])
                    sent[k] += 1
                    i += 1
        else:
            while time.monotonic() < stop_at:
                due = int((time.monotonic() - t0) * rate) + (1 if stream == "book" else 0)
                while sent[k] < due:
                    sink.put(stream, f"{stream.upper()}:load{k}", 1, "msg", data[i % len(data)])
                    sent[k] += 1
                    i += 1
                time.sleep(0.002)
        done_at[k] = time.monotonic()               # this producer's own completion time (no polling grace)
    ths = [threading.Thread(target=producer, args=(k,)) for k in range(len(plan))]
    t_start = time.monotonic()
    for t in ths:
        t.start()
    samples = []
    while any(t.is_alive() for t in ths):
        samples.append(sink.status()["qsize"])
        time.sleep(0.1)
    t_end = max(done_at)                            # production completed here
    produce_s = t_end - t_start
    lag_at_end = sink.status()["qsize"]
    while True:                                     # component 1: the writer catches up with the queue
        s0 = sink.status()
        if (s0["qsize"] == 0 and s0["inflight"] == 0) or time.monotonic() - t_end > 600:
            break
        time.sleep(0.01)
    t_caught_up = time.monotonic()
    queue_drain_s = t_caught_up - t_end
    streams_used = sorted({p_[0] for p_ in plan})
    open_at_close = {s_: open_bytes(s_) for s_ in streams_used}
    st = sink.close()                               # component 2: final fsync + compression of the open chunks
    finalise_s = time.monotonic() - t_caught_up
    total_s = queue_drain_s + finalise_s
    gz = sum(p.stat().st_size for p in sink.dir.glob("*.jsonl.gz"))
    raw = sum(json.loads(p.read_text()).get("raw_bytes", 0) for p in sink.dir.glob("*.manifest.json"))
    rss = peak_rss_mb()
    sent_by = {s_: sum(n for (st_name, _, _), n in zip(plan, sent) if st_name == s_) for s_ in streams_used}
    pm_sent = sent_by.get("pm", 0)
    spot_sent = sent_by.get("spot", 0)
    achieved = {"pm_msgs_per_s": pm_sent / produce_s, "spot_msgs_per_s": spot_sent / produce_s,
                "pm_bytes_per_s": pm_sent * avg / produce_s, "spot_bytes_per_s": spot_sent * spot_avg / produce_s}
    floor = a.min_achieved
    gates = {
        "no_loss": not st["dropped"] and not st["unwritten"] and not st["failures"],
        "all_written": all(st["written"].get(s_, 0) == n for s_, n in sent_by.items()),
        "clean_close": sink.clean(st),
        "queue_age": st["max_queue_age_s"] <= a.max_queue_age_s,
        "queue_drain": queue_drain_s <= a.max_queue_drain_s,
        "finalise": finalise_s <= a.max_finalise_s,
        "rss": None if rss is None else rss <= a.max_rss_mb,
    }
    if a.finalise_stress:
        gates.pop("queue_age")                      # the stress producer deliberately keeps the queue busy
        gates["chunks_near_full_at_close"] = all(v >= a.stress_fill * chunk_max * 0.98 for v in open_at_close.values())
    else:
        gates.update({
            "pm_rate": achieved["pm_msgs_per_s"] >= floor * a.rate,
            "pmb_rate": not a.pm_backup or sent_by.get("pmb", 0) / produce_s >= floor * a.rate,
            "spot_rate": a.spot_rate <= 0 or achieved["spot_msgs_per_s"] >= floor * a.spot_rate,
            "pm_bytes": achieved["pm_bytes_per_s"] >= floor * a.rate * a.pm_bytes_per_msg,
            "spot_bytes": a.spot_rate <= 0 or achieved["spot_bytes_per_s"] >= floor * a.spot_rate * a.spot_bytes_per_msg})
    res = {"mode": "finalise_stress" if a.finalise_stress else "rate",
           "target_pm_rate": a.rate, "target_spot_rate": a.spot_rate,
           "achieved_rate_all": round(sum(sent) / produce_s, 1), "seconds": round(produce_s, 1),
           "avg_pm_payload_bytes": round(avg, 1), "avg_spot_payload_bytes": round(spot_avg, 1),
           "sent": sent_by, "written": st["written"], "dropped": st["dropped"], "streams": streams_used,
           "unwritten": st["unwritten"], "failures": st["failures"], "max_qsize": st["max_qsize"],
           "max_queue_age_s": st["max_queue_age_s"], "queue_at_end_of_production": lag_at_end,
           "stop": {"queue_drain_s": round(queue_drain_s, 3), "finalise_s": round(finalise_s, 3),
                    "total_stop_s": round(total_s, 3), "open_chunk_raw_bytes_at_close": open_at_close,
                    "finalise_MB_per_s": round(sum(open_at_close.values()) / finalise_s / 1e6, 1) if finalise_s > 0 else None,
                    "timing": "from the last producer's own completion time; no polling grace"},
           "qsize_p50_p100": [sorted(samples)[len(samples) // 2], max(samples)] if samples else None,
           "chunks_finalised": st["chunks_finalised"], "raw_bytes_written": raw, "gz_bytes": gz,
           "compression_ratio": round(raw / gz, 2) if gz else None, "peak_rss_mb": rss,
           "limits": {"max_queue_age_s": a.max_queue_age_s, "max_queue_drain_s": a.max_queue_drain_s,
                      "max_finalise_s": a.max_finalise_s, "max_rss_mb": a.max_rss_mb, "min_achieved_fraction": floor,
                      "pm_bytes_per_msg": a.pm_bytes_per_msg, "spot_bytes_per_msg": a.spot_bytes_per_msg,
                      "chunk_max_bytes": chunk_max, "stress_fill": a.stress_fill if a.finalise_stress else None},
           "achieved": {k: round(v, 1) for k, v in achieved.items()},
           "gates": gates}
    if any(v is False for v in gates.values()):
        res["result"] = "FAIL"
    elif gates["rss"] is None:
        res["result"] = "UNQUALIFIED" if a.allow_unmeasured_rss else "FAIL"
        res["note"] = "peak RSS could not be measured on this host; not a memory qualification"
    else:
        res["result"] = "PASS"
    print(json.dumps(res, indent=1))
    sys.exit({"PASS": 0, "UNQUALIFIED": 2}.get(res["result"], 1))


if __name__ == "__main__":
    main()
