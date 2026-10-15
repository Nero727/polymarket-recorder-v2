"""bin_continuity.py -- Binance trade continuity monitor and backfill for one UTC hour (rev 7 stage 1; QMS #117r1 S1-R4).

Binance trade ids (`t`) of one symbol are consecutive, so a missing id is a missed trade.  For hour H this reads the
BIN_TRADE envelopes of the raw namespaces `second` (the aux process) and `dev` (the main recorder, while it still
captures trades) and reports, per namespace:
  - trades, first/last id, duplicates, MISSING id ranges (including the gap to the previous hour's last id, kept in
    OUT_DIR/state.json), the longest receive gap between consecutive trades (stall);
  - observed delay t - E (ms): p50 / p99 / max (the stage-1 latency gates);
and, while both namespaces hold trades, the overlap comparison: ids in one but not the other (first and last minute of
the common span excluded).

--backfill: every id range missing from `second` and not present in `dev` is requested from Binance's public REST
endpoint /api/v3/aggTrades (startTime/endTime around the gap, paginated).  Aggregated trades carry the first/last trade
id they cover (f, l).  Each raw response (URL, request wall time, HTTP status, body, sha256) is stored in
OUT_DIR/backfill_<H>.jsonl.gz; the report states, per range, whether the returned aggregates cover it.  Backfill is
REST data (aggregated, no receive time), labelled as such; it never enters the raw capture tree.

Usage:  python3 bin_continuity.py RAW_ROOT YYYYMMDDHH OUT_DIR [--backfill] [--symbol BTCUSDT]
Exit 0 = continuous (or every gap backfilled); 2 = gaps remain; 1 = error.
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
from pathlib import Path
from typing import Callable, Optional

NAMESPACES = ("second", "dev")
EDGE_S = 60
REST = "https://api.binance.com/api/v3/aggTrades"


def hour_files(root: Path, ns: str, hour: str) -> list[Path]:
    out = []
    base = root / ns
    if not base.is_dir():
        return out
    for sd in sorted(base.iterdir()):
        if sd.is_dir() and sd.name.startswith("session_"):
            for n in sorted(os.listdir(sd)):
                if re.match(rf"^spot_.+_{hour}_\d{{3}}\.jsonl\.gz$", n):
                    out.append(sd / n)
    return out


def trades(files: list[Path]) -> list[tuple[int, int, float]]:
    """(trade id, event time E ms, receive wall t) of every BIN_TRADE msg."""
    out = []
    for f in files:
        for line in gzip.open(f, "rt", encoding="utf-8"):
            if '"f":"BIN_TRADE"' not in line or '"k":"msg"' not in line:
                continue
            e = json.loads(line)
            try:
                p = json.loads(e["p"])
            except (ValueError, TypeError):
                continue
            if isinstance(p, dict) and isinstance(p.get("t"), int) and isinstance(p.get("E"), int):
                out.append((p["t"], p["E"], e["t"]))
    return out


def pct(vals: list, q: float) -> Optional[float]:
    if not vals:
        return None
    s = sorted(vals)
    return s[min(len(s) - 1, max(0, -(-int(q * len(s) * 1000) // 1000) - 1))]


def gaps(ids: list[int], prev_last: Optional[int]) -> list[list[int]]:
    out, last = [], prev_last
    for i in ids:
        if last is not None and i > last + 1:
            out.append([last + 1, i - 1])
        last = i if last is None else max(last, i)
    return out


def summarise(tr: list, prev_last: Optional[int]) -> dict:
    if not tr:
        return {"trades": 0}
    tr = sorted(tr)
    ids = [t[0] for t in tr]
    uniq = sorted(set(ids))
    recv = sorted(t[2] for t in tr)
    delays = [t[2] * 1000.0 - t[1] for t in tr]
    return {"trades": len(tr), "unique": len(uniq), "duplicates": len(ids) - len(uniq), "first_id": uniq[0],
            "last_id": uniq[-1], "missing": gaps(uniq, prev_last),
            "longest_receive_gap_s": round(max((b - a for a, b in zip(recv, recv[1:])), default=0.0), 3),
            "delay_ms": {"p50": round(pct(delays, 0.5), 1), "p99": round(pct(delays, 0.99), 1),
                         "max": round(max(delays), 1)}}


def http_get(url: str) -> tuple[int, str]:
    req = urllib.request.Request(url, headers={"User-Agent": "rv4-continuity/1"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.status, r.read().decode("utf-8")


def backfill(ranges: list, around: dict, symbol: str, get: Callable[[str], tuple[int, str]], sink: list) -> list:
    """For each missing [a, b], request aggregates in [E_before - 1 s, E_after + 1 s]; report coverage."""
    out = []
    for a, b in ranges:
        lo_ms, hi_ms = around.get((a, b), (None, None))
        if lo_ms is None:
            out.append({"range": [a, b], "covered": False, "why": "no surrounding trade times"})
            continue
        covered: set = set()
        start = lo_ms - 1000
        while start <= hi_ms + 1000:
            end = min(hi_ms + 1000, start + 3_599_000)
            url = f"{REST}?symbol={symbol}&startTime={start}&endTime={end}&limit=1000"
            wall = time.time()
            try:
                status, body = get(url)
            except Exception as e:  # noqa: BLE001
                status, body = None, f"{type(e).__name__}: {e}"
            sink.append({"url": url, "request_wall": wall, "status": status, "body": body,
                         "body_sha256": hashlib.sha256(body.encode("utf-8")).hexdigest()})
            rows = []
            if status == 200:
                try:
                    rows = json.loads(body)
                except ValueError:
                    rows = []
            for r in rows if isinstance(rows, list) else []:
                f, l = r.get("f"), r.get("l")
                if isinstance(f, int) and isinstance(l, int):
                    covered.update(range(max(f, a), min(l, b) + 1))
            if len(rows) < 1000:
                start = end + 1
            else:
                start = max(start + 1, rows[-1].get("T", end) + 1)
        out.append({"range": [a, b], "covered": len(covered) == b - a + 1, "covered_ids": len(covered),
                    "missing_ids": b - a + 1})
    return out


def run(root: str, hour: str, out_dir: str, do_backfill: bool = False, symbol: str = "BTCUSDT",
        get: Callable[[str], tuple[int, str]] = http_get) -> dict:
    root_p, out = Path(root), Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    state_p = out / "state.json"
    state = json.loads(state_p.read_text()) if state_p.exists() else {}
    res = {"tool": "bin_continuity.py", "hour": hour, "symbol": symbol, "namespaces": {}}
    per = {}
    for ns in NAMESPACES:
        files = hour_files(root_p, ns, hour)
        tr = trades(files)
        per[ns] = tr
        prev = state.get(ns, {}).get("last_id")
        s = summarise(tr, prev)
        s["files"] = [str(f.relative_to(root_p)) for f in files]
        res["namespaces"][ns] = s
        if tr:
            state[ns] = {"last_id": s["last_id"], "hour": hour}
    if per["second"] and per["dev"]:                                  # overlap while both capture
        def inner(tr: list) -> set:                                   # ids away from the namespace's own edges
            lo_t, hi_t = min(t[2] for t in tr) + EDGE_S, max(t[2] for t in tr) - EDGE_S
            return {t[0] for t in tr if lo_t <= t[2] <= hi_t}
        a_all, d_all = {t[0] for t in per["second"]}, {t[0] for t in per["dev"]}
        lo_id, hi_id = max(min(a_all), min(d_all)), min(max(a_all), max(d_all))
        a_in = {i for i in inner(per["second"]) if lo_id <= i <= hi_id}
        d_in = {i for i in inner(per["dev"]) if lo_id <= i <= hi_id}
        res["overlap"] = {"id_range": [lo_id, hi_id], "missing_in_second": len(d_in - a_all),
                          "missing_in_dev": len(a_in - d_all)}
    remaining = []
    sec = res["namespaces"]["second"]
    if sec.get("trades"):
        dev_ids = {t[0] for t in per["dev"]}
        times = {t[0]: t[1] for t in per["second"]}
        for a, b in sec["missing"]:
            if all(i in dev_ids for i in range(a, b + 1)):
                continue                                              # the main recorder has them
            remaining.append((a, b))
        res["unresolved_ranges"] = [list(r) for r in remaining]
        if do_backfill and remaining:
            known = sorted(times)
            around = {}
            for a, b in remaining:
                before = [i for i in known if i < a]
                after = [i for i in known if i > b]
                around[(a, b)] = (times[before[-1]] if before else None, times[after[0]] if after else None)
                if around[(a, b)][0] is None or around[(a, b)][1] is None:
                    around[(a, b)] = (None, None)
            sink: list = []
            res["backfill"] = backfill(remaining, around, symbol, get, sink)
            bf = out / f"backfill_{hour}.jsonl.gz"
            with gzip.open(bf, "wt", encoding="utf-8") as fh:
                for r in sink:
                    fh.write(json.dumps(r, separators=(",", ":")) + "\n")
            res["backfill_file"] = {"name": bf.name, "sha256": hashlib.sha256(bf.read_bytes()).hexdigest()}
    state_p.write_text(json.dumps(state, indent=1))
    ok = not remaining or (do_backfill and all(x.get("covered") for x in res.get("backfill", [])))
    res["status"] = "OK" if ok else "GAPS"
    (out / f"continuity_{hour}.json").write_text(json.dumps(res, indent=1, default=str))
    return res


if __name__ == "__main__":
    a = [x for x in sys.argv[1:] if not x.startswith("--")]
    sym = next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == "--symbol"), "BTCUSDT")
    r = run(a[0], a[1], a[2], "--backfill" in sys.argv, sym)
    print(r["status"], r["hour"], {ns: {k: v for k, v in s.items() if k in ("trades", "missing", "delay_ms")}
                                   for ns, s in r["namespaces"].items()}, r.get("overlap"))
    sys.exit(0 if r["status"] == "OK" else 2)
