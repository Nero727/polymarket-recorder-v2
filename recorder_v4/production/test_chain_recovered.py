"""Tests of chain_recovered.py (DESIGN_QUALITY_OPS.md section C; QMS #129 R4, R5).  Offline: a chain-check result and
its RPC evidence file built from synthetic logs and receipts.

Run: python -m pytest -q test_chain_recovered.py
"""
import gzip
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import chain_recovered as CR  # noqa: E402
import pm_chain_check as C  # noqa: E402

WTS, TOKEN, TX = 1792089900, "6488195066495128170287692151246791567822809355263273526917647953273527531256", "0x" + "ab" * 32
TAKER_HASH, BLOCK = "0x" + "11" * 32, 95589975


def word(n):
    return f"{n:064x}"


def om_log(side, maker_amt, taker_amt, log_index=1227, token=TOKEN):
    return {"address": C.EXCHANGE, "topics": [C.OM_V2, TAKER_HASH, "0x" + "00" * 12 + "22" * 20],
            "data": "0x" + word(side) + word(int(token)) + word(maker_amt) + word(taker_amt),
            "blockNumber": hex(BLOCK), "blockHash": "0x" + "cd" * 32, "transactionHash": TX,
            "transactionIndex": hex(7), "logIndex": hex(log_index), "removed": False}


def of_log(maker_asset, taker_asset, maker_amt, taker_amt, fee=598920, order_hash=TAKER_HASH):
    return {"address": C.EXCHANGE, "topics": [CR.OF_V2, order_hash, "0x" + "00" * 32, "0x" + "00" * 32],
            "data": "0x" + "".join(word(x) for x in (maker_asset, taker_asset, maker_amt, taker_amt, fee, 0, 0)),
            "blockNumber": hex(BLOCK), "transactionHash": TX, "logIndex": hex(1226)}


def world(tmp_path, side=0, amounts=(12_400_000, 40_000_000), of=True, union="MISSING", of_amounts=None,
          assets=None, tamper=False, headers=False):
    d = tmp_path / "chain"
    d.mkdir(parents=True)
    lg = om_log(side, *amounts)
    rc_logs = [lg]
    if of:
        a = assets if assets is not None else ((0, int(TOKEN)) if side == 0 else (int(TOKEN), 0))
        rc_logs.append(of_log(a[0], a[1], *(of_amounts or amounts)))
    ev = [{"at": 1, "provider": p, "url": u, "request": {"method": "eth_getLogs"},
           "response": json.dumps({"result": [lg]})} for p, u in (("A", "https://a.example"), ("B", "https://b.example"))]
    ev.append({"at": 2, "provider": "B", "url": "https://b.example", "request": {"method": "eth_getTransactionReceipt"},
               "response": json.dumps({"result": {"transactionHash": TX, "status": "0x1", "logs": rc_logs}})})
    if headers:
        ev.append({"at": 3, "provider": "A", "url": "https://a.example", "request": {"method": "eth_getBlockByNumber"},
                   "response": json.dumps({"result": {"number": hex(BLOCK), "timestamp": hex(1792090000)}})})
    evp = d / f"pm_chain_{WTS}_rpc_x.jsonl.gz"
    evp.write_bytes(gzip.compress("".join(json.dumps(e) + "\n" for e in ev).encode()))
    sha = hashlib.sha256(evp.read_bytes()).hexdigest()
    bucket = {"tx": TX, "token": TOKEN, "block": BLOCK, "c": 1, "n": 0, "status": "MISSING_CERTAIN", "receipt": True,
              "groups": [{"log_index": 1227, "side": "BUY" if side == 0 else "SELL", "shares": "40000000"}]}
    out = {"outcome": union, "core_groups": 693, "missing_certain_groups": 1 if union == "MISSING" else 0,
           "missing": [bucket] if union == "MISSING" else []}
    if union == "INCONCLUSIVE":
        out["reasons"] = ["enumerations_differ"]
    res = {"tool": "pm_chain_check.py", "design": "DESIGN_PM_CHAIN.md revision 3 (QMS #122r3)", "window_ts": WTS,
           "tokens": {"UP": "1", "DN": TOKEN}, "blocks": {"finalized": {"A": BLOCK + 100, "B": BLOCK + 101}},
           "outcome": {"main": out, "backup": out, "union": out},
           "rpc_evidence": {"name": evp.name, "sha256": "0" * 64 if tamper else sha}}
    (d / f"pm_chain_{WTS}.json").write_text(json.dumps(res))
    return d


def lines(p):
    return [json.loads(x) for x in p.read_text().splitlines()]


def test_a_buy_is_decoded_from_the_takers_order_filled(tmp_path):
    d = world(tmp_path, headers=True)
    assert CR.write(d, tmp_path / "out", WTS) == "recovered"
    head, rec = lines(tmp_path / "out" / f"chain_recovered_{WTS}.jsonl")
    assert head["status"] == "recovered" and head["records"] == 1 and "not a loss rate" in head["note"]
    assert head["inputs"]["evidence"]["name"].endswith(".jsonl.gz")
    assert (rec["taker_side"], rec["shares"], rec["usdc"], rec["price_fraction"], rec["price_6dp"]) == \
        ("BUY", "40", "12.4", "31/100", "0.310000")
    assert rec["leg"] == "DN" and rec["enumerated_by"] == ["A", "B"] and rec["finalized_at_check"] is True
    assert rec["fee_raw"] == "598920" and rec["block_time"] == 1792090000 and rec["decode_status"] == "decoded"
    assert CR.write(d, tmp_path / "out", WTS) == "exists"                           # written once


def test_a_sell_maps_the_amounts_the_other_way(tmp_path):
    d = world(tmp_path, side=1, amounts=(40_000_000, 12_400_000))
    CR.write(d, tmp_path / "out", WTS)
    rec = lines(tmp_path / "out" / f"chain_recovered_{WTS}.jsonl")[1]
    assert (rec["taker_side"], rec["shares"], rec["usdc"], rec["price_fraction"]) == ("SELL", "40", "12.4", "31/100")
    assert rec["block_time"] is None                                                # no header in the evidence


def test_unsupported_decoding_is_withheld(tmp_path):
    for name, kw in {"no_order_filled": {"of": False}, "amounts_differ": {"of_amounts": (1, 2)},
                     "asset_ids": {"assets": (5, 6)}}.items():
        d = world(tmp_path / name, **kw)
        CR.write(d, tmp_path / name / "out", WTS)
        rec = lines(tmp_path / name / "out" / f"chain_recovered_{WTS}.jsonl")[1]
        assert rec["decode_status"].startswith("withheld") and rec["shares"] is None and rec["price_fraction"] is None, name
        assert rec["tx_hash"] == TX and rec["words"], name                          # raw identity stays


def test_a_zero_share_amount_has_no_price():
    out = CR.decode([0, int(TOKEN), 5, 0], of_log(0, int(TOKEN), 5, 0))
    assert out["decode_status"] == "decoded" and out["price_fraction"] is None and out["price_6dp"] is None


def test_a_header_is_written_for_every_other_status(tmp_path):
    for name, kw, want in (("ncm", {"union": "NO_CERTAIN_MISS"}, "no_certain_miss"),
                           ("inc", {"union": "INCONCLUSIVE"}, "inconclusive"),
                           ("bad", {"tamper": True}, "input_failed")):
        d = world(tmp_path / name, **kw)
        assert CR.write(d, tmp_path / name / "out", WTS) == want
        got = lines(tmp_path / name / "out" / f"chain_recovered_{WTS}.jsonl")
        assert len(got) == 1 and got[0]["status"] == want, name
    assert lines(tmp_path / "inc" / "out" / f"chain_recovered_{WTS}.jsonl")[0]["reasons"] == ["enumerations_differ"]


def test_amounts_and_prices_are_exact_for_huge_and_tie_values():
    big = 2 ** 255 + 123456                                                         # beyond any Decimal context
    assert CR.units(big) == f"{big // 10 ** 6}.{big % 10 ** 6:06d}".rstrip("0").rstrip(".")
    assert CR.units(40_000_000) == "40" and CR.units(12_400_000) == "12.4" and CR.units(1) == "0.000001"
    assert CR.price_6dp(1, 8_000_000) == "0.000000"                                 # 0.000000125 -> down
    assert CR.price_6dp(5, 10_000_000) == "0.000000" and CR.price_6dp(15, 10_000_000) == "0.000002"   # ties to even
    assert CR.price_6dp(big, big) == "1.000000"


def test_unreadable_evidence_still_writes_an_input_failed_header(tmp_path):
    d = world(tmp_path)
    ev = next(d.glob("*_rpc_*.jsonl.gz"))
    ev.write_bytes(gzip.compress(b"{not json\n"))
    res = json.loads((d / f"pm_chain_{WTS}.json").read_text())
    res["rpc_evidence"]["sha256"] = hashlib.sha256(ev.read_bytes()).hexdigest()
    (d / f"pm_chain_{WTS}.json").write_text(json.dumps(res))
    assert CR.write(d, tmp_path / "out", WTS) == "input_failed"
    assert lines(tmp_path / "out" / f"chain_recovered_{WTS}.jsonl")[0]["why"].startswith("evidence unreadable")
