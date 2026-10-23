"""Tests of pm_chain_check.py (DESIGN_PM_CHAIN.md revision 3; QMS #122r3).  Offline: a fake Polygon served to both
providers, and synthetic capture chunks.

Run: python -m pytest -q test_pm_chain_check.py
"""
import gzip
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pm_chain_check as C  # noqa: E402

WTS = 1792078200
T0 = WTS - 400                                    # time of block B0; one block every 2 s
B0 = 1000
UP, DN = "111", "222"
CORE_BLOCK, BOUNDARY_BLOCK = B0 + 300, B0 + 700


def block_of(t):
    return B0 + int((t - T0) // 2)


def om(block, tx, li, token, side=0, maker=10_000_000, taker=20_000_000):
    data = "0x" + "".join(f"{v:064x}" for v in (side, int(token), maker, taker))
    return {"address": C.EXCHANGE, "blockHash": "0x" + f"{block:064x}", "blockNumber": hex(block),
            "transactionHash": tx, "transactionIndex": "0x0", "logIndex": hex(li),
            "topics": [C.OM_V2, "0x" + "11" * 32, "0x" + "00" * 12 + "22" * 20], "data": data}


class FakeChain:
    def __init__(self, logs, drop_b=(), fail_a_blocks=(), receipts_unresolved=False, receipt_omits_token=None):
        self.logs, self.drop_b, self.fail_a_blocks = logs, set(drop_b), set(fail_a_blocks)
        self.receipts_unresolved, self.receipt_omits_token = receipts_unresolved, receipt_omits_token
        self.calls = []

    def __call__(self, url, body):
        prov = "A" if url in C.PROVIDER_A else "B"
        m, p = body["method"], body["params"]
        self.calls.append((prov, m))
        if m == "eth_getBlockByNumber":
            n = B0 + 5000 if p[0] == "finalized" else int(p[0], 16)
            return {"jsonrpc": "2.0", "id": 1, "result": {"number": hex(n), "timestamp": hex(T0 + 2 * (n - B0))}}
        if m == "eth_getLogs":
            f = p[0]
            lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
            if prov == "A" and any(lo <= b <= hi for b in self.fail_a_blocks):
                return {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "injected"}}
            out = [lg for lg in self.logs if lo <= int(lg["blockNumber"], 16) <= hi
                   and not (prov == "B" and lg["transactionHash"] in self.drop_b)]
            return {"jsonrpc": "2.0", "id": 1, "result": out}
        if m == "eth_getTransactionReceipt":
            if self.receipts_unresolved:
                return {"jsonrpc": "2.0", "id": 1, "result": None}
            tx = p[0]
            omit = self.receipt_omits_token
            return {"jsonrpc": "2.0", "id": 1, "result": {"status": "0x1", "logs": [
                lg for lg in self.logs if lg["transactionHash"] == tx
                and not (omit and C.words(lg["data"])[1] == int(omit))]}}
        raise AssertionError(m)


def registry(root, wts=WTS):
    d = root / "dev"
    d.mkdir(parents=True, exist_ok=True)
    (d / "market_registry.json").write_text(json.dumps({"markets": {"0xcid": {
        "slug": f"btc-updown-15m-{wts}", "window_ts": wts,
        "assets": [{"leg": "UP", "token_id": UP}, {"leg": "DN", "token_id": DN}]}}}))


def chunk(root, ns, stream, rows, idx=1, part=False):
    """rows: (receive time, payload object)."""
    sd = root / ns / "session_S"
    sd.mkdir(parents=True, exist_ok=True)
    lines = []
    for k, (t, p) in enumerate(rows):
        lines.append(json.dumps({"v": "raw1", "s": "S", "st": stream, "f": "PM:x", "e": 1, "o": k, "t": t, "m": k,
                                 "k": "msg", "pt": "text", "n": 1, "p": json.dumps(p)}, separators=(",", ":")) + "\n")
    stem = f"{stream}_S_2026101515_{idx:03d}"
    if part:
        (sd / (stem + ".jsonl.part")).write_text("".join(lines))
        return
    (sd / (stem + ".jsonl.gz")).write_bytes(gzip.compress("".join(lines).encode()))
    ts = [t for t, _ in rows]
    (sd / (stem + ".manifest.json")).write_text(json.dumps({"gz": stem + ".jsonl.gz", "stream": stream,
                                                             "status": "complete", "first_recv_wall": min(ts),
                                                             "last_recv_wall": max(ts)}))


def ltp(tx, token, size="10", ts="1"):
    return [{"event_type": "last_trade_price", "asset_id": token, "transaction_hash": tx, "side": "BUY",
             "size": size, "price": "0.5", "timestamp": ts, "market": "0xm", "fee_rate_bps": "0"}]


def check(tmp_path, chain, now=WTS + 900 + 3600):
    a = C.Rpc(C.PROVIDER_A, "A", C.Evidence(tmp_path / "ev.gz"), chain)
    b = C.Rpc(C.PROVIDER_B, "B", a.evidence, chain)
    try:
        return C.check_window(tmp_path / "raw", WTS, a, b, now)
    finally:
        a.evidence.close()


def setup(tmp_path, notified_main=("0xa", "0xb"), notified_backup=("0xa", "0xb"), late=()):
    root = tmp_path / "raw"
    registry(root)
    t = WTS + 300
    chunk(root, "dev", "pm", [(t, ltp(tx, UP)) for tx in notified_main] + [(WTS + 3000, {"x": 1})]
          + [(WTS + 900 + 1801, ltp(tx, UP)) for tx in late])
    chunk(root, "second", "pmb", [(t + 0.01, ltp(tx, UP)) for tx in notified_backup] + [(WTS + 3000, {"x": 1})])
    return [om(CORE_BLOCK, "0xa", 1, UP), om(CORE_BLOCK + 1, "0xb", 2, UP), om(BOUNDARY_BLOCK, "0xc", 3, UP),
            om(CORE_BLOCK + 2, "0xd", 4, "999")]                                       # another market's token


def test_all_notified(tmp_path):
    logs = setup(tmp_path)
    r = check(tmp_path, FakeChain(logs))
    assert r["blocks"]["core"] == [block_of(WTS + 10) + (0 if (WTS + 10 - T0) % 2 == 0 else 1), r["blocks"]["core"][1]]
    for s in ("main", "backup", "union"):
        o = r["outcome"][s]
        assert o["outcome"] == "NO_CERTAIN_MISS" and o["core_groups"] == 2 and o["boundary_groups"] == 1
        assert "not a completeness certificate" in o["note"]
    assert r["chain"] == {"groups": 3, "core_groups": 2}


def test_a_main_miss_covered_by_the_backup(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",))
    r = check(tmp_path, FakeChain(logs))
    m = r["outcome"]["main"]
    assert m["outcome"] == "MISSING" and m["missing_certain_groups"] == 1 and m["missing"][0]["tx"] == "0xb"
    assert m["missing"][0]["receipt"] is True and m["lower_bound_miss_rate"] == 0.5
    assert r["outcome"]["backup"]["outcome"] == "NO_CERTAIN_MISS" and r["outcome"]["union"]["outcome"] == "NO_CERTAIN_MISS"


def test_a_late_reception_is_not_credited(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",), notified_backup=("0xa",), late=("0xb",))
    r = check(tmp_path, FakeChain(logs))
    assert r["outcome"]["union"]["outcome"] == "MISSING" and r["outcome"]["union"]["missing_certain_groups"] == 1


def test_enumerations_that_differ_are_inconclusive(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",), notified_backup=("0xa",))
    r = check(tmp_path, FakeChain(logs, drop_b={"0xb"}))
    assert all(o["outcome"] == "INCONCLUSIVE" and "enumerations_differ" in o["reasons"] for o in r["outcome"].values())


def test_a_block_that_cannot_be_enumerated_is_inconclusive(tmp_path):
    logs = setup(tmp_path)
    r = check(tmp_path, FakeChain(logs, fail_a_blocks={CORE_BLOCK}))
    assert r["enumeration"]["A"]["failed_blocks"] == [CORE_BLOCK]
    assert all("enumeration_incomplete" in o["reasons"] for o in r["outcome"].values())


def test_unresolved_receipts_are_not_ready(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",), notified_backup=("0xa",))
    try:
        check(tmp_path, FakeChain(logs, receipts_unresolved=True))
        raise AssertionError("resolved without receipts")
    except C.NotReady as e:
        assert "receipts" in str(e)


def test_no_tokens_and_open_chunks(tmp_path):
    logs = setup(tmp_path)
    (tmp_path / "raw" / "dev" / "market_registry.json").write_text(json.dumps({"markets": {}}))
    r = check(tmp_path, FakeChain(logs))
    assert all(o["reasons"] == ["no_tokens"] for o in r["outcome"].values())
    registry(tmp_path / "raw")
    chunk(tmp_path / "raw", "dev", "pm", [(WTS + 2000, {"x": 1})], idx=2, part=True)
    try:
        check(tmp_path, FakeChain(logs))
        raise AssertionError("an open chunk inside the interval was ignored")
    except C.NotReady as e:
        assert "open chunk" in str(e)


def test_a_source_without_capture_is_inconclusive_and_fetches_no_receipts(tmp_path):
    logs = setup(tmp_path)
    for p in (tmp_path / "raw" / "second" / "session_S").iterdir():
        p.unlink()
    fc = FakeChain(logs)
    r = check(tmp_path, fc)
    assert r["outcome"]["backup"]["reasons"] == ["no_capture_files"] and r["outcome"]["backup"]["missing"] == []
    assert not any(m == "eth_getTransactionReceipt" for _, m in fc.calls)


def test_dedup_and_a_two_group_bucket(tmp_path):
    root = tmp_path / "raw"
    registry(root)
    t = WTS + 300
    chunk(root, "dev", "pm", [(t, ltp("0xa", UP)), (t + 1, ltp("0xa", UP)), (WTS + 3000, {"x": 1})])
    chunk(root, "second", "pmb", [(t, ltp("0xa", UP)), (WTS + 3000, {"x": 1})])
    logs = [om(CORE_BLOCK, "0xa", 1, UP), om(CORE_BLOCK, "0xa", 2, UP, maker=5, taker=7)]
    r = check(tmp_path, FakeChain(logs))
    assert r["notifications"]["main"] == {"distinct": 1, "receptions": 2} and r["notifications"]["union"]["distinct"] == 1
    o = r["outcome"]["union"]
    assert o["outcome"] == "NO_CERTAIN_MISS" and o["undecided"] == [{"tx": "0xa", "token": UP, "c": 2, "n": 1}]


def test_the_run_keeps_state_and_never_rewrites_a_report(tmp_path):
    logs = setup(tmp_path)
    fc = FakeChain(logs)
    now = WTS - WTS % 3600 + 2 * 3600 + 2400                         # the window's hour is ready
    s = C.run(str(tmp_path / "raw"), str(tmp_path / "out"), now=now, all_four=True, post=fc)
    rep = tmp_path / "out" / f"pm_chain_{WTS}.json"
    assert rep.exists() and any(x["window_ts"] == WTS for x in s["resolved"])
    first = rep.read_bytes()
    s2 = C.run(str(tmp_path / "raw"), str(tmp_path / "out"), now=now + 60, all_four=True, post=fc)
    assert s2["resolved"] == [] and rep.read_bytes() == first
    r = json.loads(rep.read_text())
    ev = tmp_path / "out" / r["rpc_evidence"]["name"]
    assert ev.name.startswith(f"pm_chain_{WTS}_rpc_") and all(json.loads(x) for x in gzip.open(ev, "rt"))


def test_an_unresolvable_window_expires_as_inconclusive(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",), notified_backup=("0xa",))
    fc = FakeChain(logs, receipts_unresolved=True)
    hour = WTS - WTS % 3600
    s = C.run(str(tmp_path / "raw"), str(tmp_path / "out"), now=hour + 2 * 3600 + 2400, all_four=True, post=fc)
    assert any(x["window_ts"] == WTS for x in s["not_ready"])
    s = C.run(str(tmp_path / "raw"), str(tmp_path / "out"), now=WTS + 900 + 21 * 3600, all_four=True, post=fc)
    r = json.loads((tmp_path / "out" / f"pm_chain_{WTS}.json").read_text())
    assert r["outcome"]["union"]["reasons"][0] == "inputs_expired"


def test_unreadable_or_unpaired_capture_is_unavailable_not_a_miss(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",), notified_backup=("0xa",))
    sd = tmp_path / "raw" / "dev" / "session_S"
    for name, content in (("pm_S_2026101515_009.manifest.json", "{broken"),
                          ("pm_S_2026101515_008.jsonl.gz", None),
                          ("pm_S_2026101515_007.failed.manifest.json", "{}")):
        p = sd / name
        if content is None:
            p.write_bytes(gzip.compress(b""))
        else:
            p.write_text(content)
        r = check(tmp_path, FakeChain(logs))
        assert r["outcome"]["main"]["outcome"] == "INCONCLUSIVE"
        assert "inputs_unavailable" in r["outcome"]["main"]["reasons"][0]
        assert r["outcome"]["union"]["outcome"] == "INCONCLUSIVE"
        p.unlink()


def test_each_bucket_needs_its_own_log_in_the_receipt(tmp_path):
    root = tmp_path / "raw"
    registry(root)
    chunk(root, "dev", "pm", [(WTS + 300, {"x": 1}), (WTS + 3000, {"x": 1})])     # capture, but no notification
    chunk(root, "second", "pmb", [(WTS + 300, {"x": 1}), (WTS + 3000, {"x": 1})])
    logs = [om(CORE_BLOCK, "0xa", 1, UP), om(CORE_BLOCK, "0xa", 2, DN)]       # one transaction, both tokens
    r = check(tmp_path, FakeChain(logs, receipt_omits_token=DN))
    m = r["outcome"]["main"]
    assert {bk["token"]: bk["receipt"] for bk in m["missing"]} == {UP: True, DN: False}
    assert m["outcome"] == "INCONCLUSIVE" and "receipt_contradicts_settlement" in m["reasons"]


def test_an_overdue_window_expires_without_being_evaluated(tmp_path):
    logs = setup(tmp_path)
    fc = FakeChain(logs)
    hour = WTS - WTS % 3600
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / "state.json").write_text(json.dumps({"next_hour": hour + 3600, "pending": {
        str(WTS): {"first_attempt": 0, "last_reason": "earlier outage"}}}))
    C.run(str(tmp_path / "raw"), str(tmp_path / "out"), now=WTS + 900 + 21 * 3600, post=fc)
    r = json.loads((tmp_path / "out" / f"pm_chain_{WTS}.json").read_text())
    assert r["outcome"]["main"]["reasons"][0] == "inputs_expired" and fc.calls == []


def test_an_orphan_evidence_file_is_never_attached_to_a_new_report(tmp_path):
    import hashlib
    logs = setup(tmp_path)
    out = tmp_path / "out"
    out.mkdir()
    orphan = out / f"pm_chain_{WTS}_rpc_20261015T000000Z_1.jsonl.gz"           # an interrupted earlier attempt
    orphan.write_bytes(gzip.compress(b"{}"))
    now = WTS - WTS % 3600 + 2 * 3600 + 2400
    C.run(str(tmp_path / "raw"), str(out), now=now, all_four=True, post=FakeChain(logs))
    r = json.loads((out / f"pm_chain_{WTS}.json").read_text())
    ev = out / r["rpc_evidence"]["name"]
    assert ev != orphan and orphan.exists()
    assert hashlib.sha256(ev.read_bytes()).hexdigest() == r["rpc_evidence"]["sha256"]


def test_invalid_manifest_spans_fail_closed_and_only_for_their_source(tmp_path):
    logs = setup(tmp_path, notified_main=("0xa",), notified_backup=("0xa", "0xb"))
    sd = tmp_path / "raw" / "dev" / "session_S"
    for span in (("NaN", WTS + 300), (WTS + 500, WTS + 100)):     # non-finite; reversed
        rows = [(WTS + 300, ltp("0xb", UP))]                      # the notification sits in the malformed chunk
        chunk(tmp_path / "raw", "dev", "pm", rows, idx=5)
        man = sd / "pm_S_2026101515_005.manifest.json"
        m = json.loads(man.read_text())
        m["first_recv_wall"], m["last_recv_wall"] = span
        man.write_text(json.dumps(m))
        r = check(tmp_path, FakeChain(logs))
        assert r["outcome"]["main"]["outcome"] == "INCONCLUSIVE"
        assert any("invalid receive span" in x for x in r["outcome"]["main"]["reasons"])
        assert r["outcome"]["backup"]["outcome"] == "NO_CERTAIN_MISS"            # the healthy source is evaluated
        assert r["outcome"]["union"]["outcome"] == "INCONCLUSIVE"
        man.unlink()
        (sd / "pm_S_2026101515_005.jsonl.gz").unlink()


def test_capture_span_marks_a_capture_that_starts_late_or_pauses(tmp_path):
    def ch(i, a, b):
        (tmp_path / f"pmb_x_{i:03d}.manifest.json").write_text(json.dumps({"first_recv_wall": a, "last_recv_wall": b}))
        return tmp_path / f"pmb_x_{i:03d}.jsonl.gz"
    full = C.capture_span([ch(1, 900.0, 1500.0), ch(2, 1500.5, 4000.0)], 1000.0, 3000.0)
    assert full["partial"] is False and full["gaps"] == []
    late = C.capture_span([ch(3, 1400.0, 4000.0)], 1000.0, 3000.0)                  # started inside the interval
    assert late["partial"] is True and late["first_recv"] == 1400.0
    gap = C.capture_span([ch(4, 900.0, 1500.0), ch(5, 1540.0, 4000.0)], 1000.0, 3000.0)
    assert gap["partial"] is True and gap["gaps"] == [[1500.0, 1540.0]]
    assert C.capture_span([], 1000.0, 3000.0)["partial"] is True


# ------------------------------------------------------------------ an abandoned spool accounted for by its recovery
def abandoned(root, rows, *, tail=b'{"v":"raw1","t":', sess="P", stem_hour="2026101515", ns="second",
              stream="pmb"):
    """An abandoned spool of session P (rows complete lines, then a partial line) and its recovery as raw_capture R7
    writes it: <stem>.recovered.jsonl.gz (the complete-line prefix) and <stem>.recovered.manifest.json."""
    import hashlib
    sd = root / ns / f"session_{sess}"
    sd.mkdir(parents=True, exist_ok=True)
    lines = b"".join((json.dumps({"v": "raw1", "s": sess, "st": stream, "f": "PMB:x", "e": 1, "o": k, "t": t, "m": k,
                                  "k": "msg", "pt": "text", "n": 1, "p": json.dumps(p)},
                                 separators=(",", ":")) + "\n").encode() for k, (t, p) in enumerate(rows))
    stem = f"{stream}_{sess}_{stem_hour}_003"
    spool = lines + tail
    (sd / f"{stem}.jsonl.part").write_bytes(spool)
    gz = gzip.compress(lines)
    (sd / f"{stem}.recovered.jsonl.gz").write_bytes(gz)
    man = {"gz": f"{stem}.recovered.jsonl.gz", "gz_bytes": len(gz), "gz_sha256": hashlib.sha256(gz).hexdigest(),
           "namespace": ns, "raw_bytes": len(lines), "raw_lines": lines.count(b"\n"),
           "raw_sha256": hashlib.sha256(lines).hexdigest(), "recovered_by_session": "Q", "session": sess,
           "status": "incomplete_tail", "stream": stream,
           "recovery": {"original_bytes": len(spool), "original_kept": True,
                        "original_sha256": hashlib.sha256(spool).hexdigest(), "part": f"session_{sess}/{stem}.jsonl.part",
                        "prefix_bytes": len(lines), "truncated_tail_bytes": len(tail)}}
    (sd / f"{stem}.recovered.manifest.json").write_text(json.dumps(man))
    return sd, stem


def test_an_accounted_abandoned_spool_outside_the_interval_no_longer_blocks(tmp_path):
    logs = setup(tmp_path)
    abandoned(tmp_path / "raw", [(WTS - 90000, {"x": 1}), (WTS - 86400, ltp("0xa", UP))])   # a day earlier
    r = check(tmp_path, FakeChain(logs))
    assert r["outcome"]["backup"]["outcome"] == "NO_CERTAIN_MISS" and r["outcome"]["union"]["outcome"] == \
        "NO_CERTAIN_MISS"


def test_an_accounted_abandoned_spool_inside_the_interval_is_read(tmp_path):
    logs = setup(tmp_path, notified_backup=("0xa",))
    abandoned(tmp_path / "raw", [(WTS + 301, ltp("0xb", UP))])        # 0xb only in the recovered copy
    r = check(tmp_path, FakeChain(logs))
    assert r["outcome"]["backup"]["outcome"] == "NO_CERTAIN_MISS"


def test_a_spool_that_changed_after_its_recovery_still_blocks(tmp_path):
    logs = setup(tmp_path)
    sd, stem = abandoned(tmp_path / "raw", [(WTS - 90000, {"x": 1})])
    with open(sd / f"{stem}.jsonl.part", "ab") as fh:
        fh.write(b"more")
    try:
        check(tmp_path, FakeChain(logs))
        raise AssertionError("a spool that grew after its recovery was accepted")
    except C.NotReady as e:
        assert "open chunk" in str(e)


def test_a_recovery_that_is_not_the_spools_prefix_still_blocks(tmp_path):
    logs = setup(tmp_path)
    sd, stem = abandoned(tmp_path / "raw", [(WTS - 90000, {"x": 1}), (WTS - 89000, {"x": 2})])
    import hashlib
    man = json.loads((sd / f"{stem}.recovered.manifest.json").read_text())
    other = gzip.compress(b'{"t": 1}\n')
    (sd / f"{stem}.recovered.jsonl.gz").write_bytes(other)
    man.update(gz_bytes=len(other), gz_sha256=hashlib.sha256(other).hexdigest(), raw_lines=1,
               raw_sha256=hashlib.sha256(b'{"t": 1}\n').hexdigest())
    (sd / f"{stem}.recovered.manifest.json").write_text(json.dumps(man))
    try:
        check(tmp_path, FakeChain(logs))
        raise AssertionError("a recovery that is not the spool's prefix was accepted")
    except C.NotReady:
        pass


def test_a_tail_with_a_line_end_is_not_a_partial_line(tmp_path):
    logs = setup(tmp_path)
    abandoned(tmp_path / "raw", [(WTS - 90000, {"x": 1})], tail=b'{"t": 2}\n{"v"')
    try:
        check(tmp_path, FakeChain(logs))
        raise AssertionError("a tail holding a complete line was accepted")
    except C.NotReady:
        pass
