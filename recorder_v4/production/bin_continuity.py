"""bin_continuity.py -- Binance trade continuity check and backfill per UTC hour (rev 7 stage 1; QMS #117r1 S1-R4,
QMS #118 R5).

Binance trade ids (`t`) of one symbol are consecutive and increase with trade time `T`.  For hour H the expected ids are
[F(H), F(H+1) - 1], where F(h) is the first trade id with T >= the start of h, read from Binance's public REST endpoint
/api/v3/aggTrades (startTime=h, limit=1; field f of the first aggregate).  So an hour with no capture, a missing start
or a missing end of the hour all show as missing ids; nothing depends on the previous run.
Captured ids: every BIN_TRADE message with T in hour H, read from the chunks of H, the last chunk of H-1 and the first
chunk of H+1 (a trade can be received in the neighbouring hour), in the raw namespaces `second` (the aux process) and
`dev` (the main recorder, while it captures trades).  Per namespace the report gives messages, duplicates, MISSING id
ranges, the longest receive gap and the observed delay t - E (ms: p50 / p99 / max).  Ids missing from both namespaces
are requested again from /api/v3/aggTrades (from the last captured trade time before the gap, then paginated by
aggregate id until the gap's last id is covered).  Aggregates (fields f..l) prove which ids existed and give their
aggregated price, quantity and time; they are NOT the original trade messages and never enter the raw capture tree.

Hour status: OK (every expected id captured by at least one namespace), AGG_ONLY (the rest is covered by REST
aggregates; the original messages of those ids are lost), GAPS (ids remain unaccounted for; kept open in state.json
and retried on every later run until covered, with the retry evidence in its own file).  An hour is evaluated only
when its chunks and the neighbouring chunks are final (no .part) and both REST bounds were read; otherwise the run
stops there and retries next time, in order.  Every REST response (URL, request time, HTTP status, body, sha256) is
kept in OUT_DIR/rest_<H>_<attempt>.jsonl.gz (rest_retry_<attempt>.jsonl.gz for retries).  Reports and evidence are
published once (temporary file, fsync, hard link) and never rewritten; state.json is replaced atomically.

Usage:  python3 bin_continuity.py RAW_ROOT OUT_DIR --until YYYYMMDDHH [--symbol BTCUSDT]
        processes every hour from the cursor (state.json "next"; at most MAX_HOURS per run) up to --until.
Exit 0 = every processed hour OK and nothing open; 2 = AGG_ONLY, GAPS, open ranges or an hour not yet evaluable;
1 = error.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from array import array
from pathlib import Path
from typing import Callable, Optional

NAMESPACES = ("second", "dev")
REST = "https://api.binance.com/api/v3/aggTrades"
MAX_HOURS = 48
NEXT_HOUR_READ_S = 120                                          # how far into the first chunk of H+1 to read
MAX_PAGES = 200
LIST_CAP = 500                                                  # ranges listed per namespace (the count is exact)
GROUP_IDS = 5000                                                # gaps closer than this share one paginated request run


def hour_ms(hour: str) -> int:
    return int(datetime.strptime(hour, "%Y%m%d%H").replace(tzinfo=timezone.utc).timestamp() * 1000)


def hour_add(hour: str, k: int) -> str:
    return (datetime.strptime(hour, "%Y%m%d%H") + timedelta(hours=k)).strftime("%Y%m%d%H")


def chunks(root: Path, ns: str, hour: str) -> dict:
    """{session dir: (sorted final chunk paths, open .part paths)} of one namespace and hour."""
    out: dict = {}
    base = root / ns
    if not base.is_dir():
        return out
    pat = re.compile(rf"^spot_.+_{hour}_(\d{{3}})\.jsonl\.(gz|part)$")
    for name in sorted(os.listdir(base)):
        sd = base / name
        if not (name.startswith("session_") and sd.is_dir()):
            continue
        gz, part = [], []
        for n in sorted(os.listdir(sd)):
            m = pat.match(n)
            if m:
                (gz if m.group(2) == "gz" else part).append(sd / n)
        if gz or part:
            out[sd] = (gz, part)
    return out


def needed_files(root: Path, ns: str, hour: str) -> tuple[list, list]:
    """(files to read with their stop wall or None, open .part files that make the hour not yet evaluable)."""
    files, parts = [], []
    for gz, part in chunks(root, ns, hour_add(hour, -1)).values():
        files += [(f, None) for f in gz[-1:]]                     # the last final chunk of H-1
    for gz, part in chunks(root, ns, hour).values():
        files += [(f, None) for f in gz]
        parts += part
    stop_wall = (hour_ms(hour_add(hour, 1)) / 1000.0) + NEXT_HOUR_READ_S
    for gz, part in chunks(root, ns, hour_add(hour, 1)).values():
        if gz and (not part or gz[0].name < part[0].name):
            files.append((gz[0], stop_wall))                      # the first chunk of H+1, its first minutes
        elif part:
            parts.append(part[0])
    return files, parts


def scan(files: list, lo_ms: int, hi_ms: int, lo: int, hi: int, tmap: array) -> tuple[bytearray, dict]:
    """Every BIN_TRADE msg with lo_ms <= T < hi_ms: one flag byte per expected id (1 = captured), the trade time of
    each captured id into tmap (shared by the namespaces), and the namespace's statistics.  About 10 bytes per
    expected id plus 16 per message, so a busy hour stays far below the 250 MB scope."""
    flags = bytearray(hi - lo + 1)
    msgs = dup = outside = 0
    delays, recv = array("d"), array("d")
    for f, stop_wall in files:
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for line in fh:
                if '"f":"BIN_TRADE"' not in line or '"k":"msg"' not in line:
                    continue
                e = json.loads(line)
                if stop_wall is not None and e["t"] > stop_wall:
                    break
                try:
                    p = json.loads(e["p"])
                except (ValueError, TypeError):
                    continue
                if not (isinstance(p, dict) and all(isinstance(p.get(k), int) for k in ("t", "T", "E"))
                        and lo_ms <= p["T"] < hi_ms):
                    continue
                msgs += 1
                delays.append(e["t"] * 1000.0 - p["E"])
                recv.append(e["t"])
                if not lo <= p["t"] <= hi:
                    outside += 1                                     # cannot happen when the bounds are right
                    continue
                k = p["t"] - lo
                if flags[k]:
                    dup += 1
                else:
                    flags[k] = 1
                    tmap[k] = p["T"]
    miss = zero_runs(flags, lo)
    n_miss = flags.count(0)
    rs = sorted(recv)
    return flags, {"messages": msgs, "duplicates": dup, "outside_expected_ids": outside, "missing_ids": n_miss,
                   "complete": n_miss == 0 and outside == 0, "missing": miss[:LIST_CAP],
                   "missing_ranges": len(miss),
                   "longest_receive_gap_s": round(max((b - a for a, b in zip(rs, rs[1:])), default=0.0), 3),
                   "delay_ms": {"p50": pct(delays, 0.5), "p99": pct(delays, 0.99), "max": pct(delays, 1.0)}}


def zero_runs(flags: bytearray, lo: int) -> list[list[int]]:
    """The id ranges whose flag is 0."""
    out, pos, n = [], 0, len(flags)
    while True:
        a = flags.find(0, pos)
        if a < 0:
            return out
        b = flags.find(1, a)
        b = n if b < 0 else b
        out.append([lo + a, lo + b - 1])
        pos = b


def pct(vals, q: float) -> Optional[float]:
    if not vals:
        return None
    s = sorted(vals)
    return round(s[min(len(s) - 1, max(0, -(-int(q * len(s) * 1000) // 1000) - 1))], 1)


def http_get(url: str) -> tuple[int, str]:
    req = urllib.request.Request(url, headers={"User-Agent": "rv4-continuity/2"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.status, r.read().decode("utf-8")


def fetch(url: str, get: Callable, sink: list) -> list:
    """One REST request; the raw response is kept in sink.  Returns the parsed list ([] on any failure)."""
    wall = time.time()
    try:
        status, body = get(url)
    except Exception as e:  # noqa: BLE001
        status, body = None, f"{type(e).__name__}: {e}"
    sink.append({"url": url, "request_wall": wall, "status": status, "body": body,
                 "body_sha256": hashlib.sha256(body.encode("utf-8")).hexdigest()})
    if status != 200:
        return []
    try:
        rows = json.loads(body)
    except ValueError:
        return []
    return [r for r in rows if isinstance(r, dict) and all(isinstance(r.get(k), int) for k in ("a", "f", "l", "T"))] \
        if isinstance(rows, list) else []


def first_id_at(ms: int, symbol: str, get: Callable, sink: list) -> Optional[int]:
    rows = fetch(f"{REST}?symbol={symbol}&startTime={ms}&endTime={ms + 3_599_999}&limit=1", get, sink)
    return rows[0]["f"] if rows else None


def backfill(ranges: list, start_ms: int, symbol: str, get: Callable, sink: list, pause_s: float = 0.2) -> list:
    """Aggregates from start_ms (at or before the first gap's first trade), then by aggregate id until the last gap's
    last id is passed; per gap the number of its ids the aggregates (f..l, disjoint) cover."""
    cov, pages, j = [0] * len(ranges), 0, 0
    url = f"{REST}?symbol={symbol}&startTime={start_ms}&endTime={start_ms + 3_599_999}&limit=1000"
    while pages < MAX_PAGES:
        rows = fetch(url, get, sink)
        pages += 1
        for r in rows:
            while j < len(ranges) and ranges[j][1] < r["f"]:
                j += 1
            k = j
            while k < len(ranges) and ranges[k][0] <= r["l"]:
                a, b = ranges[k]
                cov[k] += max(0, min(r["l"], b) - max(r["f"], a) + 1)
                k += 1
        if not rows or rows[-1]["l"] >= ranges[-1][1]:
            break
        url = f"{REST}?symbol={symbol}&fromId={rows[-1]['a'] + 1}&limit=1000"
        time.sleep(pause_s)
    return [{"range": [a, b], "missing_ids": b - a + 1, "covered_by_aggregates": c, "complete": c == b - a + 1,
             "start_ms": start_ms, "pages_in_group": pages} for (a, b), c in zip(ranges, cov)]


def durable_write(path: Path, data: bytes, overwrite: bool) -> None:
    """Temporary file, fsync, then rename over the target (overwrite, for state.json) or hard-link to it (never
    overwrite: FileExistsError when the target exists, for every report and evidence file)."""
    tmp = path.with_name(f"{path.name}.tmp{os.getpid()}")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    try:
        if overwrite:
            os.replace(tmp, path)
        else:
            os.link(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()
    try:                                                              # the directory entry too (Linux)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def write_gz(path: Path, rows: list) -> dict:
    data = gzip.compress("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode("utf-8"))
    durable_write(path, data, overwrite=False)
    return {"name": path.name, "sha256": hashlib.sha256(data).hexdigest()}


def evaluate_hour(root: Path, out: Path, hour: str, symbol: str, get: Callable, pause_s: float, stamp: str) -> dict:
    """The report of one hour, or {"status": "NOT_READY", "why": ...} (nothing written)."""
    sink: list = []
    files, parts = {}, []
    for ns in NAMESPACES:
        files[ns], p = needed_files(root, ns, hour)
        parts += p
    if parts:
        return {"status": "NOT_READY", "why": "open chunks", "parts": [str(p.relative_to(root)) for p in parts]}
    lo_ms, hi_ms = hour_ms(hour), hour_ms(hour_add(hour, 1))
    lo, nxt = first_id_at(lo_ms, symbol, get, sink), first_id_at(hi_ms, symbol, get, sink)
    if lo is None or nxt is None or nxt <= lo:
        return {"status": "NOT_READY", "why": "REST hour bounds unavailable", "rest": sink}
    hi = nxt - 1
    res = {"tool": "bin_continuity.py", "version": 2, "hour": hour, "symbol": symbol, "expected_ids": [lo, hi],
           "expected_count": hi - lo + 1, "bounds_source": "binance REST aggTrades, field f of the first aggregate "
           "at or after each hour start", "namespaces": {}}
    n = hi - lo + 1
    tmap = array("q", bytes(8 * n))
    union = 0
    for ns in NAMESPACES:
        flags, s = scan(files[ns], lo_ms, hi_ms, lo, hi, tmap)
        s["files"] = [str(f.relative_to(root)) for f, _ in files[ns]]
        res["namespaces"][ns] = s
        union |= int.from_bytes(flags, "little")
        del flags
    union_flags = bytearray(union.to_bytes(n, "little"))
    gaps = zero_runs(union_flags, lo)
    res["missing_everywhere"] = gaps[:LIST_CAP]
    res["missing_everywhere_ids"] = sum(b - a + 1 for a, b in gaps)
    groups: list = []
    for g in gaps:
        if groups and g[0] - groups[-1][-1][1] <= GROUP_IDS:
            groups[-1].append(g)
        else:
            groups.append([g])
    res["backfill"] = []
    for grp in groups:                                                # from the last captured trade before the gap
        a = grp[0][0]                                                 # a - 1 is captured unless a is the first id
        start_ms = tmap[a - 1 - lo] if a > lo else lo_ms
        res["backfill"] += backfill(grp, start_ms, symbol, get, sink, pause_s)
    res["backfill_note"] = ("REST aggregates prove the ids existed and give aggregated price/quantity/time; they are "
                            "not the original trade messages")
    res["status"] = "OK" if not gaps else ("AGG_ONLY" if all(x["complete"] for x in res["backfill"]) else "GAPS")
    res["rest_file"] = write_gz(out / f"rest_{hour}_{stamp}.jsonl.gz", sink)     # one file per attempt
    return res


def catch_up(root: str, out_dir: str, until: str, symbol: str = "BTCUSDT", get: Callable = http_get,
             pause_s: float = 0.2) -> dict:
    """state.json: next (the next hour to evaluate; set once, kept through NOT_READY), done_through, open (unresolved
    ranges), last_attempt; replaced atomically after every step.  Reports and evidence are published once and never
    rewritten: an hour whose report exists (published before an interruption) is recovered from that report."""
    root_p, out = Path(root), Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    state_p = out / "state.json"
    state = json.loads(state_p.read_text()) if state_p.exists() else {}

    def save() -> None:
        durable_write(state_p, json.dumps(state, indent=1).encode("utf-8"), overwrite=True)
    stamp = time.strftime("%Y%m%d%H%M%S", time.gmtime()) + f"_{os.getpid()}"
    if "next" not in state:                                           # the cursor is fixed before any evaluation
        state["next"] = hour_add(state["done_through"], 1) if state.get("done_through") else until
        save()
    summary = {"until": until, "processed": [], "retried": [], "not_ready": None}
    opened = state.setdefault("open", [])
    if opened:                                                        # retry earlier gaps first, own evidence file
        sink: list = []
        still = []
        for o in opened:
            r = backfill([o["range"]], o["start_ms"], symbol, get, sink, pause_s)[0]
            summary["retried"].append({"hour": o["hour"], **r})
            if not r["complete"]:
                still.append(o)
        rec = {"tool": "bin_continuity.py", "retry_at": stamp, "results": summary["retried"],
               "rest_file": write_gz(out / f"rest_retry_{stamp}.jsonl.gz", sink)}
        durable_write(out / f"retry_{stamp}.json", json.dumps(rec, indent=1).encode("utf-8"), overwrite=False)
        state["open"] = opened = still
        save()
    hour, n = state["next"], 0
    while hour <= until and n < MAX_HOURS:
        rp = out / f"continuity_{hour}.json"
        recovered = rp.exists()
        if recovered:                                                 # published before an interruption
            res = json.loads(rp.read_text())
        else:
            res = evaluate_hour(root_p, out, hour, symbol, get, pause_s, stamp)
            if res["status"] == "NOT_READY":
                summary["not_ready"] = {"hour": hour, "why": res["why"]}
                state["last_attempt"] = {"at": stamp, "hour": hour, "why": res["why"]}
                break
            res["open_ranges_after"] = len(opened) + sum(1 for x in res["backfill"] if not x["complete"])
            durable_write(rp, json.dumps(res, indent=1).encode("utf-8"), overwrite=False)
        for x in res["backfill"]:
            o = {"hour": hour, "range": x["range"], "start_ms": x["start_ms"]}
            if not x["complete"] and o not in opened:
                opened.append(o)
        summary["processed"].append({"hour": hour, "status": res["status"], "recovered": recovered,
                                     **{ns: res["namespaces"][ns]["missing_ids"] for ns in NAMESPACES}})
        state["done_through"], state["next"], state["open"] = hour, hour_add(hour, 1), opened
        save()
        hour, n = hour_add(hour, 1), n + 1
    save()
    summary["open_ranges"] = len(opened)
    summary["ok"] = (not opened and summary["not_ready"] is None
                     and all(p["status"] == "OK" for p in summary["processed"]))
    return summary


if __name__ == "__main__":
    pos = [x for x in sys.argv[1:] if not x.startswith("--")]
    opt = {sys.argv[i]: sys.argv[i + 1] for i in range(1, len(sys.argv) - 1) if sys.argv[i] in ("--until", "--symbol")}
    try:
        s = catch_up(pos[0], pos[1], opt["--until"], opt.get("--symbol", "BTCUSDT"))
    except Exception as e:  # noqa: BLE001
        print(f"ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    print(json.dumps(s, separators=(",", ":")))
    sys.exit(0 if s["ok"] else 2)
