"""chain_recovered.py -- chain-recovered settlements: a separate dataset of the V2 exchange OrdersMatched settlements
that the chain check found certainly missed by BOTH captures (DESIGN_QUALITY_OPS.md section C; QMS #129 R3-R5).

Input: one published chain-check window only -- pm_chain_<wts>.json and the RPC evidence file it names (its sha256 is
checked).  No chain call is made.  Output: chain_recovered_<wts>.jsonl in OUT_DIR, written once (temporary file,
fsync, hard link): line 1 is the header, then one record per OrdersMatched log of every union MISSING_CERTAIN bucket
with a corroborating receipt.

Header (always written, also without records; QMS #129 R5) -- `status`:
  recovered         the union is MISSING: the records follow (decoded or withheld, see below);
  no_certain_miss   the union is NO_CERTAIN_MISS: no record (not a completeness certificate);
  inconclusive      the union is INCONCLUSIVE (its reasons are copied): no record;
  input_failed      the result or its evidence is missing, unreadable or does not match its sha256: no record.
It carries the window, every source's outcome, the inputs (names, sha256), this tool's sha256 and the note that the
window is a sample: nothing here is a rate for the hour, the day or the market.

Record (raw identity first; QMS #129 R4: every populated field comes from the saved evidence, else null):
  window_ts, leg (UP/DN from the result's token map), token_id; tx_hash, block_number, block_hash, tx_index, log_index;
  exchange (address), topic0, topics, data and its four words as integers (taker side flag, token id,
  makerAmountFilled, takerAmountFilled) -- from the eth_getLogs responses in the evidence; `enumerated_by` lists the
  providers whose saved eth_getLogs responses contain this exact log;
  finalized_at_check: true when the block is at or below both providers' finalized heads recorded in the result;
  receipt: provider, status, and the taker order's OrderFilled log (same transaction, orderHash = the OrdersMatched
  takerOrderHash): log index, topics, raw data words (makerAssetId, takerAssetId, makerAmountFilled,
  takerAmountFilled, fee, then two trailing words).
Decoding (only when that OrderFilled exists, its amounts equal the OrdersMatched words, one asset id is 0 and the other
is the token, and the side flag agrees: 0 = the taker gave asset 0 = BUY, 1 = the taker gave the token = SELL):
  taker_side, shares and usdc as exact decimal strings of base units / 10^6 (collateral USDC.e has 6 decimals; CTF
  outcome tokens are minted 1:1 per collateral base unit), price_fraction "usdc_units/share_units" in lowest terms and
  price_6dp (rounded half-even, marked rounded); fee_raw = the OrderFilled fee word, unit not decoded.  A zero share
  amount gives price null.  Otherwise `decode_status` = "withheld: <reason>" and every derived field is null.
Never known here and always null: execution time (block_time is filled only when that block's header is in the
evidence, and it is block time, not execution time), the maker orders, the notification grouping, off-chain timing.
Use: a separate dataset next to the recorded trades; never merged into books or last_trade_price streams, never used
to repair anything.

Usage: chain_recovered.py CHAIN_DIR OUT_DIR [WTS ...]   (no WTS: every published window without an output yet)
Exit 0 = every output written or present; 1 = an error.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import re
import sys
import time
from fractions import Fraction
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pm_chain_check as C  # noqa: E402

OF_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"   # OrderFilled (new exchange, 7 words)
NOTE = ("Sampled chain-check window: these records are settlements absent from both captures in its receive interval. "
        "They are not a loss rate for the hour, the day or the market, and are never merged into recorded data.")


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def words(data: str) -> Optional[list]:
    return C.words(data)


def load_evidence(p: Path) -> tuple[dict, dict, dict, list]:
    """(logs by (tx, log_index) -> {provider: log}, receipts by tx -> (provider, receipt), headers by number, urls)."""
    logs, receipts, headers, urls = {}, {}, {}, set()
    with gzip.open(p, "rt", encoding="utf-8") as fh:
        for ln in fh:
            e = json.loads(ln)
            urls.add(e.get("url"))
            resp = e.get("response")
            resp = json.loads(resp) if isinstance(resp, str) else resp
            res = (resp or {}).get("result")
            m = (e.get("request") or {}).get("method")
            if m == "eth_getLogs" and isinstance(res, list):
                for lg in res:
                    key = (lg["transactionHash"].lower(), int(lg["logIndex"], 16))
                    logs.setdefault(key, {})[e.get("provider")] = lg
            elif m == "eth_getTransactionReceipt" and isinstance(res, dict):
                receipts[res["transactionHash"].lower()] = (e.get("provider"), res)
            elif m == "eth_getBlockByNumber" and isinstance(res, dict) and res.get("number"):
                headers[int(res["number"], 16)] = res
    return logs, receipts, headers, sorted(u for u in urls if u)


def decode(om_w: list, of_lg: Optional[dict]) -> dict:
    out = {"taker_side": None, "shares": None, "usdc": None, "price_fraction": None, "price_6dp": None,
           "price_6dp_rounded": None, "fee_raw": None}
    if of_lg is None:
        return {**out, "decode_status": "withheld: no taker OrderFilled in the saved receipt"}
    v = words(of_lg["data"])
    if v is None or len(v) != 7:
        return {**out, "decode_status": "withheld: the OrderFilled data is not 7 words"}
    maker_asset, taker_asset, maker_amt, taker_amt, fee = v[:5]
    if (maker_amt, taker_amt) != (om_w[2], om_w[3]):
        return {**out, "decode_status": "withheld: OrderFilled amounts differ from OrdersMatched"}
    if (maker_asset, taker_asset) == (0, om_w[1]) and om_w[0] == 0:
        side, usdc_u, share_u = "BUY", maker_amt, taker_amt             # the taker gave collateral for the token
    elif (maker_asset, taker_asset) == (om_w[1], 0) and om_w[0] == 1:
        side, usdc_u, share_u = "SELL", taker_amt, maker_amt            # the taker gave the token for collateral
    else:
        return {**out, "decode_status": "withheld: asset ids or side flag do not match the token"}
    price = Fraction(usdc_u, share_u) if share_u else None
    return {"taker_side": side, "shares": units(share_u), "usdc": units(usdc_u),
            "price_fraction": f"{price.numerator}/{price.denominator}" if price is not None else None,
            "price_6dp": price_6dp(usdc_u, share_u) if share_u else None,
            "price_6dp_rounded": True if price is not None else None, "fee_raw": str(fee),
            "decode_status": "decoded"}


def units(n: int) -> str:
    """Exact decimal string of n base units / 10^6 (integer arithmetic; QMS #130 Q130-3)."""
    q, r = divmod(n, 10 ** 6)
    return f"{q}.{r:06d}".rstrip("0").rstrip(".")


def price_6dp(usdc_u: int, share_u: int) -> str:
    """usdc/shares to 6 places, rounded half-even by exact integer division (no float, no Decimal context)."""
    q, r = divmod(usdc_u * 10 ** 6, share_u)
    if 2 * r > share_u or (2 * r == share_u and q % 2 == 1):
        q += 1
    return f"{q // 10 ** 6}.{q % 10 ** 6:06d}"


def recover(chain_dir: Path, wts: int) -> tuple[dict, list]:
    rp = chain_dir / f"pm_chain_{wts}.json"
    head = {"tool": "chain_recovered.py", "tool_sha256": sha256_file(Path(__file__)), "window_ts": wts,
            "made_at": time.time(), "note": NOTE, "inputs": {}}
    try:
        res = json.loads(rp.read_text())
        head["inputs"]["result"] = {"name": rp.name, "sha256": sha256_file(rp), "design": res.get("design")}
        ev = res.get("rpc_evidence") or {}
        evp = chain_dir / str(ev.get("name"))
        if not ev.get("name") or not evp.is_file() or sha256_file(evp) != ev.get("sha256"):
            return {**head, "status": "input_failed", "why": "RPC evidence missing or not matching its sha256"}, []
        head["inputs"]["evidence"] = {"name": evp.name, "sha256": ev["sha256"]}
    except (OSError, ValueError) as e:
        return {**head, "status": "input_failed", "why": f"{type(e).__name__}: {str(e)[:200]}"}, []
    head["outcomes"] = {s: {k: o.get(k) for k in ("outcome", "reasons", "core_groups", "missing_certain_groups")}
                        for s, o in (res.get("outcome") or {}).items()}
    u = (res.get("outcome") or {}).get("union") or {}
    if u.get("outcome") == "NO_CERTAIN_MISS":
        return {**head, "status": "no_certain_miss"}, []
    if u.get("outcome") != "MISSING":
        return {**head, "status": "inconclusive", "reasons": u.get("reasons")}, []
    try:
        logs, receipts, headers, urls = load_evidence(evp)
    except (OSError, EOFError, ValueError, KeyError, TypeError, AttributeError) as e:   # QMS #130 (R5)
        return {**head, "status": "input_failed", "why": f"evidence unreadable: {type(e).__name__}: {str(e)[:200]}"}, []
    head["provider_urls"] = urls
    fin = (res.get("blocks") or {}).get("finalized") or {}
    legs = {v: k for k, v in (res.get("tokens") or {}).items()}
    recs = []
    for bk in u.get("missing") or []:
        if bk.get("receipt") is not True:
            continue
        tx = bk["tx"].lower()
        prov, rc = receipts.get(tx, (None, None))
        for g in bk.get("groups") or []:
            found = logs.get((tx, int(g["log_index"])), {})
            lg = found.get("A") or found.get("B")
            r = {"window_ts": wts, "leg": legs.get(str(bk["token"])), "token_id": str(bk["token"]), "tx_hash": tx,
                 "log_index": int(g["log_index"]), "enumerated_by": sorted(found)}
            if lg is None:
                recs.append({**r, "decode_status": "withheld: the log is not in the saved eth_getLogs responses"})
                continue
            w = words(lg["data"]) or []
            bn = int(lg["blockNumber"], 16)
            r.update(block_number=bn, block_hash=lg["blockHash"].lower(), tx_index=int(lg["transactionIndex"], 16),
                     exchange=lg["address"].lower(), topic0=lg["topics"][0].lower(), topics=lg["topics"],
                     data=lg["data"], words=[str(x) for x in w],
                     finalized_at_check=(all(isinstance(v, int) and bn <= v for v in fin.values()) if fin else None),
                     block_time=int(headers[bn]["timestamp"], 16) if bn in headers else None,
                     block_time_note="block header time, not execution time")
            of_lg = None
            if rc is not None:
                ofs = [x for x in rc.get("logs", []) if x["topics"][0].lower() == OF_V2
                       and x["topics"][1].lower() == lg["topics"][1].lower()]
                of_lg = ofs[0] if len(ofs) == 1 else None
                r["receipt"] = {"provider": prov, "status": rc.get("status"),
                                "taker_order_filled": None if of_lg is None else
                                {"log_index": int(of_lg["logIndex"], 16), "topics": of_lg["topics"],
                                 "words": [str(x) for x in (words(of_lg["data"]) or [])]}}
            ok = len(w) == 4 and lg["topics"][0].lower() == C.OM_V2 and lg["address"].lower() == C.EXCHANGE
            r.update(decode(w, of_lg) if ok else {"decode_status": "withheld: not a V2 OrdersMatched log"})
            recs.append(r)
    head.update(status="recovered", records=len(recs))
    return head, recs


def write(chain_dir: Path, out_dir: Path, wts: int) -> str:
    out_dir.mkdir(parents=True, exist_ok=True)
    p = out_dir / f"chain_recovered_{wts}.jsonl"
    if p.exists():
        return "exists"
    head, recs = recover(chain_dir, wts)
    data = "".join(json.dumps(x, separators=(",", ":")) + "\n" for x in [head] + recs).encode()
    C.durable_write(p, data, overwrite=False)
    return head["status"]


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    cdir, odir = Path(sys.argv[1]), Path(sys.argv[2])
    odir.mkdir(parents=True, exist_ok=True)
    todo = [int(x) for x in sys.argv[3:]] or sorted(int(m.group(1)) for m in (re.fullmatch(r"pm_chain_(\d+)\.json", q.name)
                                                                        for q in cdir.glob("pm_chain_*.json")) if m)
    rc = 0
    for w_ in todo:
        try:
            st = write(cdir, odir, w_)
            if st != "exists":
                print(f"chain_recovered {w_}: {st}")
        except Exception as e:  # noqa: BLE001
            print(f"chain_recovered {w_}: ERROR {type(e).__name__}: {e}")
            rc = 1
    sys.exit(rc)
