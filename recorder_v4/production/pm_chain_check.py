"""pm_chain_check.py -- Polymarket trades missed by the capture, against the chain (recorder v4 part 2;
DESIGN_PM_CHAIN.md revision 3; QMS #122r3 APPROVE).

For one sampled 15-minute window per hour: every V2 exchange OrdersMatched settlement of the window's two tokens is
enumerated twice, independently (provider A and provider B, address- and topic-filtered eth_getLogs, chunks of <= 100
blocks, split on failure or on the suspicious cap, never read as empty), and the two canonical log sets must be equal.
Settlements are linked to the recorder's last_trade_price notifications only by (transaction hash, token), separately
for the main stream (pm, namespace dev), the backup stream (pmb, namespace second) and their union.  A bucket without
any notification is a certain miss (MISSING_CERTAIN, corroborated by the receipt from provider B); a bucket with
notifications is NOTIFIED_UNDECIDED: no coverage or completeness is claimed (QMS #122r2).  The statistic is certain
misses / core groups, a lower bound for sampled core OrdersMatched groups absent from the receive interval
[wts-120, W], W = window end + 1,800 s, as of W.

Core: groups in blocks [first block with time >= wts+10, first block with time >= wts+890).  Pull range: blocks
[first block >= wts-120, first block >= wts+1020).  Outcomes per source: MISSING, NO_CERTAIN_MISS (not a completeness
certificate), INCONCLUSIVE (reasons), and NOT_READY (retried; after 20 h past the window end the window is closed as
INCONCLUSIVE inputs_expired, before the 24 h prune of local chunks).  Per window: pm_chain_<wts>.json and
pm_chain_<wts>_rpc.jsonl.gz (every RPC request and response of the resolving attempt), published once (temporary file,
fsync, hard link); state.json (cursor and pending windows) replaced atomically.  Each report also records, per
source, its `capture` span inside the receive interval (capture_span; descriptive, outcomes unchanged; QMS #129).

Memory: logs are kept only as normalized identity tuples; RPC responses are streamed to the evidence file.

Usage: pm_chain_check.py RAW_ROOT OUT_DIR [--all] [--now EPOCH]
Exit 0 = every window resolved this run is NO_CERTAIN_MISS for the union; 2 = otherwise; 1 = error.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import math
import os
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path
from typing import Callable, Optional

EXCHANGE = "0xe111180000d2663c0091e4f400237545b87b996b"
OM_V2 = "0x174b3811690657c217184f89418266767c87e4805d09680c39fc9c031c0cab7c"   # OrdersMatched (V2)
PROVIDER_A = ["https://polygon.drpc.org"]
PROVIDER_B = ["https://polygon-bor-rpc.publicnode.com", "https://polygon.gateway.tenderly.co"]
CHUNK = 100
CAP = 10_000
WINDOW_S, CORE_MARGIN_S, PAD_BEFORE_S, PAD_AFTER_S = 900, 10, 120, 120
W_AFTER_END_S = 1800
EXPIRE_AFTER_END_S = 20 * 3600
SAMPLE_PER_HOUR = 1


class NotReady(Exception):
    pass


# ------------------------------------------------------------------------------------------------------------ RPC
class Evidence:
    """Every RPC request and its raw response, streamed into a gzip file (one JSON line per call), so a window's
    evidence never sits in memory."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.fh = gzip.open(path, "wt", encoding="utf-8")
        self.calls = 0

    def write(self, provider: str, url: str, at: float, request: dict, raw: str) -> None:
        head = json.dumps({"provider": provider, "url": url, "at": at, "request": request}, separators=(",", ":"))
        body = raw.replace("\r", "").replace("\n", "")     # JSON whitespace only: strings cannot hold raw newlines
        self.fh.write(head[:-1] + ',"response":' + (body.strip() or "null") + "}\n")
        self.calls += 1

    def close(self) -> None:
        self.fh.close()


class Rpc:
    """JSON-RPC over a list of endpoints (first that answers); every request and raw response goes to the evidence."""

    def __init__(self, endpoints: list, label: str, evidence: Evidence, post: Optional[Callable] = None) -> None:
        self.endpoints, self.label, self.evidence = endpoints, label, evidence
        self.post = post or self._post

    @staticmethod
    def _post(url: str, body: dict) -> str:
        req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={
            "content-type": "application/json", "user-agent": "rv4-pm-chain/1"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:                   # the error body is evidence too
            body = e.read().decode("utf-8", errors="replace")
            return body if body.strip() else json.dumps({"http_status": e.code})

    def call(self, method: str, params: list, retries: int = 3):
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        last = None
        for url in self.endpoints:
            for attempt in range(retries):
                t = time.time()
                try:
                    raw = self.post(url, body)
                    raw = raw if isinstance(raw, str) else json.dumps(raw)
                except Exception as e:  # noqa: BLE001
                    resp = {"error": {"transport": f"{type(e).__name__}: {e}"}}
                    self.evidence.write(self.label, url, t, body, json.dumps({"transport_error": str(e)[:500]}))
                else:
                    try:
                        resp = json.loads(raw)
                        self.evidence.write(self.label, url, t, body, raw)
                    except ValueError:                        # kept verbatim (as a JSON string), never replaced
                        resp = {"error": {"unparsable_body": raw[:200]}}
                        self.evidence.write(self.label, url, t, body, json.dumps({"unparsed_body": raw}))
                if isinstance(resp, dict) and resp.get("result") is not None:
                    return resp["result"], url
                last = resp.get("error") if isinstance(resp, dict) else resp
                time.sleep(min(2.0 * (attempt + 1), 5.0) if self.post is Rpc._post else 0)
        raise NotReady(f"{self.label} {method}: {str(last)[:200]}")


class Chain:
    def __init__(self, a: Rpc, b: Rpc) -> None:
        self.a, self.b = a, b
        self.headers: dict = {}

    def header_time(self, n: int) -> int:
        if n not in self.headers:
            h, _ = self.a.call("eth_getBlockByNumber", [hex(n), False])
            self.headers[n] = int(h["timestamp"], 16)
        return self.headers[n]

    def finalized(self, rpc: Rpc) -> tuple[int, int]:
        h, _ = rpc.call("eth_getBlockByNumber", ["finalized", False])
        return int(h["number"], 16), int(h["timestamp"], 16)

    def first_at_or_after(self, ts: float, ref: tuple[int, int]) -> int:
        """Smallest block number whose header time >= ts (binary search from an estimate at ~2 s per block)."""
        guess = ref[0] - int((ref[1] - ts) / 2.0)
        lo, hi = guess - 300, guess + 300
        while self.header_time(lo) >= ts:
            lo -= 600
        while self.header_time(hi) < ts:
            hi += 600
        while hi - lo > 1:                                    # time(lo) < ts <= time(hi)
            mid = (lo + hi) // 2
            if self.header_time(mid) >= ts:
                hi = mid
            else:
                lo = mid
        return hi


def norm_log(lg: dict) -> tuple:
    return (lg["address"].lower(), lg["blockHash"].lower(), int(lg["blockNumber"], 16), lg["transactionHash"].lower(),
            int(lg["transactionIndex"], 16), int(lg["logIndex"], 16), tuple(t.lower() for t in lg["topics"]),
            lg["data"].lower())


def enumerate_logs(rpc: Rpc, lo: int, hi: int) -> dict:
    """Every exchange OrdersMatched log in blocks [lo, hi], by chunks of <= CHUNK blocks, split on failure or cap."""
    logs, failed, removed = [], [], 0

    def pull(frm: int, to: int) -> None:
        nonlocal removed
        params = [{"address": EXCHANGE, "topics": [OM_V2], "fromBlock": hex(frm), "toBlock": hex(to)}]
        try:
            res, _ = rpc.call("eth_getLogs", params)
        except NotReady:
            res = None
        if res is not None and len(res) < CAP:
            for lg in res:
                if lg.get("removed"):
                    removed += 1
                logs.append(lg)
            return
        if frm == to:
            failed.append(frm)
            return
        mid = (frm + to) // 2
        pull(frm, mid)
        pull(mid + 1, to)
    s = lo
    while s <= hi:
        e = min(s + CHUNK - 1, hi)
        pull(s, e)
        s = e + 1
    ids = {norm_log(lg) for lg in logs}
    return {"complete": not failed and not removed, "failed_blocks": failed, "removed": removed, "n_logs": len(logs),
            "set": ids}


def words(data: str) -> Optional[list]:
    h = data[2:] if data.startswith("0x") else data
    if len(h) % 64:
        return None
    return [int(h[i:i + 64], 16) for i in range(0, len(h), 64)]


def decode_groups(logset: set, tokens: set) -> tuple[list, dict]:
    """V2 exchange OrdersMatched groups of the window's tokens, plus counts of zero-share and malformed events."""
    groups, counts = [], defaultdict(int)
    for (addr, bhash, bnum, tx, txi, li, topics, data) in sorted(logset, key=lambda x: (x[2], x[5])):
        if addr != EXCHANGE or not topics or topics[0] != OM_V2:
            continue
        w = words(data)
        if len(topics) != 3 or w is None or len(w) != 4 or w[0] not in (0, 1):
            counts["malformed"] += 1
            continue
        token = str(w[1])
        if token not in tokens:
            continue
        side = "BUY" if w[0] == 0 else "SELL"
        shares = w[3] if side == "BUY" else w[2]
        if shares == 0:
            counts["zero_share"] += 1
            continue
        groups.append({"tx": tx, "token": token, "block": bnum, "block_hash": bhash, "log_index": li,
                       "side": side, "shares": str(shares), "maker_amount": str(w[2]), "taker_amount": str(w[3]),
                       "topics": list(topics), "data": data})
    return groups, dict(counts)


# ------------------------------------------------------------------------------------------------------- capture
def sessions(ns_dir: Path) -> list:
    if not ns_dir.is_dir():
        return []
    return [ns_dir / n for n in sorted(os.listdir(ns_dir)) if n.startswith("session_") and (ns_dir / n).is_dir()]


def recovered_spool(sd: Path, n: str, stream: str) -> Optional[tuple]:
    """(the recovered gz, its receive span) when the abandoned spool sd/n is accounted for by its recovery (raw_capture
    R7: a later writer, holding the namespace lock, copied the spool's complete-line prefix into
    <stem>.recovered.jsonl.gz with its manifest): the recovered manifest names this spool and stream; the spool's
    current bytes are the recorded original (sha256 and size: no writer has appended since, so none is alive); the
    recovered gz is the manifest's (size, sha256) and decompresses to the manifest's raw sha256 and line count; that
    content is exactly the spool's first prefix_bytes, and the rest of the spool (truncated_tail_bytes) holds no line
    end (a partial line was never a written reception).  The span is the min and max receive time t over the recovered
    lines.  None when any of this fails: the spool then still blocks (NotReady)."""
    stem = n[:-len(".jsonl.part")]
    try:
        m = json.loads((sd / f"{stem}.recovered.manifest.json").read_text(encoding="utf-8"))
        rec = m["recovery"]
        if m.get("stream") != stream or rec.get("part") != f"{sd.name}/{n}":
            return None
        spool = (sd / n).read_bytes()
        if len(spool) != rec["original_bytes"] or hashlib.sha256(spool).hexdigest() != rec["original_sha256"]:
            return None
        gz = sd / str(m["gz"])
        data = gz.read_bytes()
        if not gz.name == f"{stem}.recovered.jsonl.gz" or len(data) != m["gz_bytes"] \
                or hashlib.sha256(data).hexdigest() != m["gz_sha256"]:
            return None
        raw = gzip.decompress(data)
        k = int(rec["prefix_bytes"])
        if hashlib.sha256(raw).hexdigest() != m["raw_sha256"] or raw.count(b"\n") != m["raw_lines"] \
                or raw != spool[:k] or k + int(rec["truncated_tail_bytes"]) != len(spool) or b"\n" in spool[k:] \
                or (raw and not raw.endswith(b"\n")):
            return None
        ts = [float(json.loads(ln)["t"]) for ln in raw.splitlines()]
    except (OSError, ValueError, KeyError, TypeError, EOFError):
        return None
    if not ts or not all(math.isfinite(t) for t in ts):
        return None
    return gz, (min(ts), max(ts))


def capture_files(ns_dir: Path, stream: str, lo: float, hi: float) -> list:
    """Final chunks of a stream overlapping [lo, hi]; NotReady while an open .part may hold receptions <= hi.
    Fail closed (QMS #123 R1): a manifest that cannot be read, a chunk without its manifest, or a failure/recovery
    artefact of the stream makes the inputs unavailable (LookupError), because its receptions cannot be excluded.
    Except (2026-10-23): an abandoned spool accounted for by its verified recovery (recovered_spool) is the recovered
    chunk -- included when its receive span overlaps [lo, hi], else excluded -- and its recovery artefacts are part
    of it, not unaccounted receptions."""
    out = []
    for sd in sessions(ns_dir):
        names = sorted(os.listdir(sd))
        mans = {n[:-len(".manifest.json")] for n in names if n.endswith(".manifest.json")}
        accounted = {}
        for n in names:
            if n.startswith(stream + "_") and n.endswith(".jsonl.part") and ".recovered." not in n:
                r = recovered_spool(sd, n, stream)
                if r is not None:
                    accounted[n[:-len(".jsonl.part")]] = r
        for stem, (gz, span) in sorted(accounted.items()):
            if span[0] <= hi and span[1] >= lo:
                out.append(gz)
        for n in names:
            if not n.startswith(stream + "_"):
                continue
            if any(n == f"{s}.jsonl.part" or n.startswith(f"{s}.recovered.") for s in accounted):
                continue
            if ".failed." in n or ".recovered." in n:
                raise LookupError(f"inputs_unavailable: failure or recovery artefact {sd.name}/{n}")
            if n.endswith(".jsonl.gz") and n[:-len(".jsonl.gz")] not in mans:
                raise LookupError(f"inputs_unavailable: chunk without manifest {sd.name}/{n}")
            if n.endswith(".jsonl.part"):
                try:
                    with open(sd / n, encoding="utf-8") as fh:
                        first = fh.readline()
                    t0 = json.loads(first)["t"] if first.endswith("\n") else None
                except (OSError, ValueError, KeyError):
                    t0 = None
                if t0 is None or t0 <= hi:
                    raise NotReady(f"open chunk {sd.name}/{n}")
            elif n.endswith(".manifest.json") and ".ref." not in n:
                try:
                    m = json.load(open(sd / n))
                    span = (float(m["first_recv_wall"]), float(m["last_recv_wall"]))
                except (OSError, ValueError, KeyError, TypeError):
                    raise LookupError(f"inputs_unavailable: unreadable manifest {sd.name}/{n}")
                if not (math.isfinite(span[0]) and math.isfinite(span[1]) and span[0] <= span[1]):
                    raise LookupError(f"inputs_unavailable: invalid receive span {sd.name}/{n}")   # QMS #123r1
                if m.get("stream") != stream or m.get("status") != "complete" or m.get("gz") is None:
                    raise LookupError(f"inputs_unavailable: manifest not a complete {stream} chunk {sd.name}/{n}")
                if span[0] <= hi and span[1] >= lo:
                    gz = sd / m["gz"]
                    if not gz.is_file():
                        raise LookupError(f"inputs_unavailable: {sd.name}/{m['gz']}")
                    out.append(gz)
    return out


CAPTURE_GAP_S = 10.0


def capture_span(files: list, lo: float, hi: float) -> dict:
    """Descriptive (QMS #129; additive, outcomes unchanged): how much of the receive interval [lo, hi] the source's
    selected chunks span by their manifests' receive times -- first and last receive time, the gaps between
    consecutive chunks longer than CAPTURE_GAP_S, and `partial` when the capture starts or ends more than
    CAPTURE_GAP_S inside the interval or has such a gap (e.g. a capture started during the interval)."""
    spans = []
    for gz in files:
        try:
            m = json.load(open(str(gz)[:-len(".jsonl.gz")] + ".manifest.json"))
            spans.append((float(m["first_recv_wall"]), float(m["last_recv_wall"])))
        except (OSError, ValueError, KeyError, TypeError):
            return {"partial": None, "why": f"unreadable manifest of {Path(gz).name}"}
    if not spans:
        return {"partial": True, "first_recv": None, "last_recv": None, "gaps": []}
    spans.sort()
    gaps, end = [], spans[0][1]
    for a, b in spans[1:]:
        if a - end > CAPTURE_GAP_S and a > lo and end < hi:
            gaps.append([max(end, lo), min(a, hi)])
        end = max(end, b)
    first, last = spans[0][0], end
    return {"first_recv": first, "last_recv": last, "gaps": gaps[:20],
            "partial": first > lo + CAPTURE_GAP_S or last < hi - CAPTURE_GAP_S or bool(gaps)}


def notifications(files: list, tokens: set, lo: float, hi: float) -> dict:
    """identity -> {event, first_t, receptions}: last_trade_price events of the tokens received in [lo, hi],
    deduplicated by their full field set (QMS #122 R3)."""
    out: dict = {}
    for f in files:
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for ln in fh:
                if "last_trade_price" not in ln or '"k":"msg"' not in ln:
                    continue
                e = json.loads(ln)
                t = e.get("t")
                if not isinstance(t, (int, float)) or not lo <= t <= hi:
                    continue                                  # receptions outside the interval never count
                try:
                    p = json.loads(e["p"])
                except (ValueError, TypeError):
                    continue
                for ev in (p if isinstance(p, list) else [p]):
                    if not isinstance(ev, dict) or ev.get("event_type") != "last_trade_price":
                        continue
                    if str(ev.get("asset_id")) not in tokens:
                        continue
                    key = json.dumps(ev, sort_keys=True, separators=(",", ":"))
                    r = out.get(key)
                    if r is None:
                        out[key] = {"event": ev, "first_t": t, "receptions": 1}
                    else:
                        r["receptions"] += 1
                        r["first_t"] = min(r["first_t"], t)
    return out


# ------------------------------------------------------------------------------------------------------- linkage
def link(groups: list, core: tuple, notes: dict) -> dict:
    """Per (tx, token) bucket: c core groups, n notifications; MISSING_CERTAIN when n = 0, else NOTIFIED_UNDECIDED."""
    by_bucket = defaultdict(list)
    for g in groups:
        by_bucket[(g["tx"], g["token"])].append(g)
    nb = defaultdict(int)
    for r in notes.values():
        ev = r["event"]
        nb[(str(ev.get("transaction_hash") or "").lower(), str(ev.get("asset_id")))] += 1
    buckets, boundary = [], 0
    for key, gs in sorted(by_bucket.items(), key=lambda kv: (kv[1][0]["block"], kv[1][0]["log_index"])):
        if not core[0] <= gs[0]["block"] < core[1]:
            boundary += len(gs)
            continue
        n = nb.get(key, 0)
        buckets.append({"tx": key[0], "token": key[1], "block": gs[0]["block"], "c": len(gs), "n": n,
                        "status": "MISSING_CERTAIN" if n == 0 else "NOTIFIED_UNDECIDED",
                        "groups": [{k: g[k] for k in ("log_index", "side", "shares")} for g in gs]})
    chain_keys = set(by_bucket)
    ws_only = sorted({k for k in nb if k not in chain_keys})
    return {"buckets": buckets, "boundary_groups": boundary, "ws_only": [list(k) for k in ws_only]}


def fetch_receipt(rpc: Rpc, tx: str) -> Optional[dict]:
    try:
        r, _ = rpc.call("eth_getTransactionReceipt", [tx])
    except NotReady:
        return None
    return r


def receipt_ok(r: Optional[dict], gs: list) -> Optional[bool]:
    """For ONE bucket (QMS #123 R2): True = status 1 and every one of its groups' logs (emitter, log index, topics,
    data) is in the receipt; False = contradicted; None = no receipt."""
    if r is None:
        return None
    if int(r.get("status", "0x0"), 16) != 1:
        return False
    have = {(lg["address"].lower(), int(lg["logIndex"], 16), tuple(t.lower() for t in lg["topics"]), lg["data"].lower())
            for lg in r.get("logs", [])}
    return all((EXCHANGE, g["log_index"], tuple(g["topics"]), g["data"]) in have for g in gs)


# ---------------------------------------------------------------------------------------------------- one window
def tokens_of(raw: Path, wts: int) -> Optional[dict]:
    try:
        reg = json.load(open(raw / "dev" / "market_registry.json"))
    except (OSError, ValueError):
        return None
    for m in reg.get("markets", {}).values():
        if m.get("window_ts") == wts and str(m.get("slug", "")).startswith("btc-updown-15m-"):
            legs = {a.get("leg"): str(a.get("token_id")) for a in m.get("assets", [])}
            if set(legs) == {"UP", "DN"} and legs["UP"] != legs["DN"]:
                return legs
    return None


def check_window(raw: Path, wts: int, a: Rpc, b: Rpc, now: float) -> dict:
    """The report of one window, or raises NotReady."""
    end = wts + WINDOW_S
    W = end + W_AFTER_END_S
    res = {"tool": "pm_chain_check.py", "design": "DESIGN_PM_CHAIN.md revision 3 (QMS #122r3)", "window_ts": wts,
           "watermark_W": W, "receive_interval": [wts - PAD_BEFORE_S, W], "checked_at": now}
    legs = tokens_of(raw, wts)
    if legs is None:
        return {**res, "outcome": {s: {"outcome": "INCONCLUSIVE", "reasons": ["no_tokens"]}
                                   for s in ("main", "backup", "union")}}
    tokens = set(legs.values())
    res["tokens"] = legs
    if now < W:
        raise NotReady("before the watermark")
    files, unavailable = {}, {}                               # a capture problem affects only its source and
    for s, ns, st in (("main", "dev", "pm"), ("backup", "second", "pmb")):    # the union (QMS #123r1)
        try:
            files[s] = capture_files(raw / ns, st, wts - PAD_BEFORE_S, W)
        except LookupError as e:
            files[s], unavailable[s] = [], str(e)
    res["capture"] = {s: capture_span(files[s], wts - PAD_BEFORE_S, W) for s in files if s not in unavailable}
    if len(unavailable) == 2:
        return {**res, "outcome": {**{s: {"outcome": "INCONCLUSIVE", "reasons": [unavailable[s]]} for s in unavailable},
                                   "union": {"outcome": "INCONCLUSIVE", "reasons": list(unavailable.values())}}}
    chain = Chain(a, b)
    fa, fb = chain.finalized(a), chain.finalized(b)
    lo = chain.first_at_or_after(wts - PAD_BEFORE_S, fa)
    hi = chain.first_at_or_after(end + PAD_AFTER_S, fa) - 1
    core = (chain.first_at_or_after(wts + CORE_MARGIN_S, fa), chain.first_at_or_after(end - CORE_MARGIN_S, fa))
    if hi >= min(fa[0], fb[0]):
        raise NotReady("pull range not finalized at both providers")
    ea, eb = enumerate_logs(a, lo, hi), enumerate_logs(b, lo, hi)
    res["blocks"] = {"pull": [lo, hi], "core": [core[0], core[1] - 1], "finalized": {"A": fa[0], "B": fb[0]}}
    res["enumeration"] = {k: {kk: v for kk, v in e.items() if kk != "set"} for k, e in (("A", ea), ("B", eb))}
    reasons = []
    if not (ea["complete"] and eb["complete"]):
        reasons.append("enumeration_incomplete")
    if ea["set"] != eb["set"]:
        reasons.append("enumerations_differ")
        res["enumeration"]["difference"] = [list(x) for x in sorted(ea["set"] ^ eb["set"])[:50]]
    groups, counts = decode_groups(ea["set"], tokens)
    res["chain"] = {"groups": len(groups), "core_groups": sum(1 for g in groups if core[0] <= g["block"] < core[1]),
                    **counts}
    if res["chain"]["core_groups"] == 0:
        reasons.append("no_core_group")
    notes = {s: notifications(f, tokens, wts - PAD_BEFORE_S, W) for s, f in files.items()}
    union = dict(notes["main"])
    for k, r in notes["backup"].items():
        union[k] = {**r, "first_t": min(r["first_t"], union[k]["first_t"])} if k in union else r
    notes["union"] = union
    res["notifications"] = {s: {"distinct": len(v), "receptions": sum(r["receptions"] for r in v.values())}
                            for s, v in notes.items()}
    receipts: dict = {}
    res["outcome"] = {}
    gby = defaultdict(list)
    for g in groups:
        gby[(g["tx"], g["token"])].append(g)
    for s in ("main", "backup", "union"):
        lk = link(groups, core, notes[s])
        miss = [bk for bk in lk["buckets"] if bk["status"] == "MISSING_CERTAIN"]
        why = list(reasons)
        if s in unavailable:
            why.append(unavailable[s])
        if s == "union" and unavailable:
            why.extend(unavailable.values())
        no_capture = (not files[s]) if s != "union" else not (files["main"] or files["backup"])
        if no_capture:
            why.append("no_capture_files")                    # this source captured nothing in the interval
        for bk in (miss if not (no_capture or why) else []):  # receipts only where a miss could be stated
            if bk["tx"] not in receipts:
                receipts[bk["tx"]] = fetch_receipt(b, bk["tx"])         # fetched once per transaction,
            bk["receipt"] = receipt_ok(receipts[bk["tx"]], gby[(bk["tx"], bk["token"])])   # judged per bucket
        if any(bk.get("receipt", False) is None for bk in miss):
            why.append("receipts_unresolved")
        if any(bk.get("receipt") is False for bk in miss):
            why.append("receipt_contradicts_settlement")
        core_groups = sum(bk["c"] for bk in lk["buckets"])
        missed = sum(bk["c"] for bk in miss if bk.get("receipt") is True)
        out = {"core_buckets": len(lk["buckets"]), "core_groups": core_groups,
               "missing_certain_buckets": sum(1 for bk in miss if bk.get("receipt") is True),
               "missing_certain_groups": missed,
               "notified_undecided_buckets": sum(1 for bk in lk["buckets"] if bk["status"] == "NOTIFIED_UNDECIDED"),
               "lower_bound_miss_rate": (missed / core_groups) if core_groups else None,
               "boundary_groups": lk["boundary_groups"], "ws_only": lk["ws_only"],
               "missing": [bk for bk in miss] if not no_capture else [],
               "undecided": [{k: bk[k] for k in ("tx", "token", "c", "n")} for bk in lk["buckets"]
                             if bk["status"] == "NOTIFIED_UNDECIDED" and bk["c"] != bk["n"]]}
        if why:
            out.update(outcome="INCONCLUSIVE", reasons=why)
        elif missed:
            out["outcome"] = "MISSING"
        else:
            out.update(outcome="NO_CERTAIN_MISS", note="not a completeness certificate (QMS #122r2)")
        res["outcome"][s] = out
    if any(o.get("reasons") == ["receipts_unresolved"] for o in res["outcome"].values()):
        raise NotReady("receipts unresolved")
    return res


# ------------------------------------------------------------------------------------------------------- the run
def durable_write(path: Path, data: bytes, overwrite: bool) -> None:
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


def windows_of_hour(h: int, all_four: bool) -> list:
    ws = [h + k * WINDOW_S for k in range(4)]
    return ws if all_four else sorted(ws, key=lambda w: hashlib.sha256(str(w).encode()).hexdigest())[:SAMPLE_PER_HOUR]


def run(raw: str, out_dir: str, now: Optional[float] = None, all_four: bool = False,
        post: Optional[Callable] = None) -> dict:
    now = time.time() if now is None else now
    rawp, out = Path(raw), Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    sp = out / "state.json"
    state = json.loads(sp.read_text()) if sp.exists() else {}

    def save() -> None:
        durable_write(sp, json.dumps(state, indent=1).encode(), overwrite=True)
    ready_hour = int(now // 3600) * 3600 - 2 * 3600            # its windows' watermarks have passed
    if "next_hour" not in state:
        state["next_hour"] = ready_hour
        save()
    pending = state.setdefault("pending", {})
    while state["next_hour"] <= ready_hour:
        for w in windows_of_hour(state["next_hour"], all_four):
            pending.setdefault(str(w), {"first_attempt": now, "last_reason": None})
        state["next_hour"] += 3600
    save()
    summary = {"resolved": [], "not_ready": []}
    for w in sorted(pending, key=int):
        wts = int(w)
        rp = out / f"pm_chain_{wts}.json"
        if rp.exists():                                       # published before an interruption
            del pending[w]
            save()
            continue
        attempt = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now)) + f"_{os.getpid()}"
        evp = out / f"pm_chain_{wts}_rpc_{attempt}.jsonl.gz"  # one file per attempt; the report names its own
        evtmp = out / f".{evp.name}.tmp"
        ev = Evidence(evtmp)
        if now > wts + WINDOW_S + EXPIRE_AFTER_END_S:           # QMS #123 R3: never evaluate past the retention
            res = {"tool": "pm_chain_check.py", "window_ts": wts, "outcome": {
                s: {"outcome": "INCONCLUSIVE", "reasons": ["inputs_expired", str(pending[w].get("last_reason"))[:200]]}
                for s in ("main", "backup", "union")}}
        else:
            a, b = Rpc(PROVIDER_A, "A", ev, post), Rpc(PROVIDER_B, "B", ev, post)
            try:
                res = check_window(rawp, wts, a, b, now)
            except NotReady as e:
                pending[w]["last_reason"] = str(e)[:200]
                ev.close()
                evtmp.unlink()                                # only the resolving attempt's evidence is kept
                summary["not_ready"].append({"window_ts": wts, "why": str(e)[:200]})
                save()
                continue
        ev.close()
        with open(evtmp, "r+b") as fh:                        # (read-write: Windows refuses fsync on read-only)
            os.fsync(fh.fileno())
        os.link(evtmp, evp)                                   # a new name: never another attempt's file
        evtmp.unlink()
        res["rpc_evidence"] = {"name": evp.name, "sha256": hashlib.sha256(evp.read_bytes()).hexdigest(),
                               "calls": ev.calls}
        durable_write(rp, json.dumps(res, indent=1, default=str).encode(), overwrite=False)
        del pending[w]
        save()
        summary["resolved"].append({"window_ts": wts, **{s: res["outcome"][s]["outcome"] for s in res["outcome"]}})
    summary["ok"] = all(r.get("union") == "NO_CERTAIN_MISS" for r in summary["resolved"])
    return summary


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_root")
    ap.add_argument("out_dir")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--now", type=float, default=None)
    args = ap.parse_args()
    try:
        s = run(args.raw_root, args.out_dir, now=args.now, all_four=args.all)
    except Exception as e:  # noqa: BLE001
        print(f"ERROR {type(e).__name__}: {e}")
        sys.exit(1)
    print(json.dumps(s, separators=(",", ":")))
    sys.exit(0 if s["ok"] else 2)
