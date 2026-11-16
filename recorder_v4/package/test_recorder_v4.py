"""Tests for recorder v4 (SPEC_V4.md; QMS #99 gates; QMS #100 counterexamples B1-B7; QMS #101 counterexamples
R1-R7 and the gate packets; QMS #102 interim counterexamples C1-C3).  Offline: no network.

Run: python -m pytest -q test_recorder_v4.py
"""
import ast
import gzip
import hashlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import raw_capture as rc  # noqa: E402
import raw_replay as rr  # noqa: E402
import ref_meta_outcome as rmo  # noqa: E402


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


V3 = _load("rec_v3", HERE / "reference_v3" / "recorder_v3_proposed.py")
V4 = _load("rec_v4", HERE / "recorder_v4_proposed.py")
UP, DN = "111", "222"
CID = "0x" + "ab" * 32
MKT = {"condition_id": CID, "slug": "btc-updown-15m-1", "window_ts": 1, "span_min": 15, "end_ts": 901.0,
       "up_token": UP, "dn_token": DN}


def until(fn, timeout=5.0):
    end = time.monotonic() + timeout
    while not fn() and time.monotonic() < end:
        time.sleep(0.01)
    return fn()


def stream(sink, name):
    return list(rr.iter_envelopes(sink.dir, name))


def sink_at(tmp_path, session="s", **kw):
    kw.setdefault("flush_s", 0.02)
    return rc.RawSink(tmp_path / "raw", session, "build", **kw)


# =========================================================================== RawSink basics
def test_exact_payload_round_trip(tmp_path):
    s = sink_at(tmp_path)
    payloads = ['[{"event_type":"book","bids":[{"price":"0.50","size":"10.000"}]}]',
                '{"unicode":"€ – ü","n":1e-7}', "not json {", "PONG", "", b"\x00\xffbinary"]
    for p in payloads:
        s.put("pm", "PM:x", 1, "msg", p)
    st = s.close()
    assert st["state"] == "closed" and s.clean(st)
    assert [rc.decode_payload(e) for e in stream(s, "pm")] == payloads


def test_chunks_manifests_contiguous_ordinals_and_durability(tmp_path):
    s = sink_at(tmp_path, chunk_max_bytes=2_000)
    ords = [s.put("pm", "PM:x", 1, "msg", '{"i":%d}' % i) for i in range(200)]
    st = s.close()
    mans = [json.loads(m.read_text()) for m in sorted(s.dir.glob("pm_*.manifest.json"))]
    assert len(mans) > 3 and all(m["status"] == "complete" for m in mans)
    assert sum(m["raw_lines"] for m in mans) == 200 and s.clean(st)
    assert not list(s.dir.glob("*.part")) and not list(s.dir.glob("*.tmp"))
    assert [e["o"] for e in stream(s, "pm")] == ords
    assert all(s.is_durable(o) for o in ords)


def test_overflow_is_counted_marked_and_never_clean(tmp_path):
    s = sink_at(tmp_path, queue_max=5)
    s.pause.set()
    res = [s.put_tracked("pm", "PM:x", 1, "msg", "x" * 50) for _ in range(5000)]
    s.pause.clear()
    st = s.close()
    dropped = st["dropped"]["pm"]
    assert dropped == sum(1 for _, ok in res if not ok) and dropped + st["written"]["pm"] == 5000
    assert not s.clean(st)
    loss = [json.loads(e["p"]) for e in stream(s, "ctrl")]
    over = [r for r in loss if r["event"] == "overflow_invalid_interval" and r["stream"] == "pm"]
    assert over and sum(r["count"] for r in over) == dropped        # one record per flush interval (coalesced)
    lost_o = [o for o, ok in res if not ok]
    assert all(any(r["first_o"] <= o <= r["last_o"] for r in over) for o in lost_o)
    kept = {e["o"] for e in stream(s, "pm")}
    assert all((o in kept) == ok for o, ok in res)
    assert all(s.is_lost(o) for o, ok in res if not ok)


# =========================================================================== B1: failures and shutdown
def test_open_failure_is_counted_and_the_writer_survives(tmp_path):
    s = sink_at(tmp_path)
    real_open = s._open_chunk
    calls = {"n": 0}

    def flaky_open(*a):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError(28, "INJECTED no space while opening chunk")
        return real_open(*a)
    s._open_chunk = flaky_open
    o1, _ = s.put_tracked("pm", "PM:x", 1, "msg", "first")
    o2, _ = s.put_tracked("pm", "PM:x", 1, "msg", "second")
    assert until(lambda: s.status()["written"].get("pm") == 1)
    assert s._writer.is_alive()
    st = s.close()
    assert st["failures"].get("open") == 1 and st["unwritten"]["pm"] == 1 and not s.clean(st)
    assert s.is_lost(o1) and s.is_durable(o2)
    loss = [json.loads(e["p"]) for e in stream(s, "ctrl")]
    assert any(r["event"] == "write_failure_invalid_interval" for r in loss)


def test_fsync_failure_does_not_advance_the_durability_watermark(tmp_path):
    s = sink_at(tmp_path, fsync_s=3600)          # rev6b: no fsync can happen before the fault is injected
    o, _ = s.put_tracked("pm", "PM:x", 1, "msg", "first")
    assert until(lambda: s.status()["written"].get("pm") == 1)
    real = s._chunks["pm"].fh

    class BadFsync:
        def write(self, x):
            return real.write(x)

        def flush(self):
            return real.flush()

        def fileno(self):
            raise OSError(5, "INJECTED fsync failure")

        def close(self):
            return real.close()
    s._chunks["pm"].fh = BadFsync()
    s.fsync_s = 0.05                             # now the writer's next fsync meets the injected failure
    assert until(lambda: s.status()["failures"].get("fsync", 0) >= 1)
    assert s.status()["last_fsync_wall"] is None and not s.is_durable(o)
    st = s.close()
    assert not s.clean(st)
    mans = [json.loads(m.read_text()) for m in s.dir.glob("pm_*manifest.json")]
    assert mans and all(m["status"] == "failed" and m["part_kept"] for m in mans)
    assert list(s.dir.glob("pm_*.jsonl.part"))


def test_close_timeout_reports_failed_shutdown_and_rejects_late_puts(tmp_path):
    s = sink_at(tmp_path)
    entered, release = threading.Event(), threading.Event()
    original = s._envelope

    def slow(rec):
        entered.set()
        release.wait(5)
        return original(rec)
    s._envelope = slow
    s.put("pm", "PM:x", 1, "msg", "in flight")
    assert entered.wait(2)
    st = s.close(timeout=0.05)
    assert st["state"] == "failed_shutdown" and st["writer_alive"] and st["inflight"] == 1 and not s.clean(st)
    release.set()
    o, ok = s.put_tracked("pm", "PM:x", 1, "msg", "after close")
    assert not ok and s.status()["rejected_after_close"]["pm"] == 1 and s.is_lost(o)
    until(lambda: not s._writer.is_alive())


# =========================================================================== B2: ownership
def test_duplicate_session_is_refused_and_published_data_untouched(tmp_path):
    s1 = sink_at(tmp_path, session="same")
    s1.put("pm", "PM:x", 1, "msg", "ORIGINAL")
    s1.close()
    before = {p.name: p.read_bytes() for p in s1.dir.iterdir()}
    with pytest.raises(FileExistsError):
        sink_at(tmp_path, session="same")
    assert {p.name: p.read_bytes() for p in s1.dir.iterdir()} == before


def test_a_live_writer_owns_its_namespace(tmp_path):
    s1 = sink_at(tmp_path, session="live")
    s1.put("pm", "PM:x", 1, "msg", "live first")
    assert until(lambda: s1.status()["written"].get("pm") == 1)
    with pytest.raises(RuntimeError):
        sink_at(tmp_path, session="intruder")
    s1.put("pm", "PM:x", 1, "msg", "live second")
    st = s1.close()
    assert s1.clean(st) and [rc.decode_payload(e) for e in stream(s1, "pm")] == ["live first", "live second"]
    sink_at(tmp_path, session="after").close()                  # the lock is free again after close


def test_abandoned_spool_is_recovered_without_modifying_the_original(tmp_path):
    old = tmp_path / "raw" / "dev" / "session_old"
    old.mkdir(parents=True)
    part = old / "pm_old_2026100812_001.jsonl.part"
    data = b'{"o":1}\n{"o":2}\n{"o":3,"p":"trunc'
    part.write_bytes(data)
    s = sink_at(tmp_path, session="new")
    s.close()
    rec = s.recovered[0]
    assert part.read_bytes() == data                                   # R7: the sole original is untouched
    assert rec["original_sha256"] == hashlib.sha256(data).hexdigest() and rec["truncated_tail_bytes"] == 17
    assert rec["tail_sha256"] == hashlib.sha256(b'{"o":3,"p":"trunc').hexdigest()
    man = json.loads((old / "pm_old_2026100812_001.recovered.manifest.json").read_text())
    assert man["status"] == "incomplete_tail" and man["raw_lines"] == 2 and not man["part_kept"]
    gz = gzip.decompress((old / man["gz"]).read_bytes())
    assert gz == b'{"o":1}\n{"o":2}\n' and not (old / "pm_old_2026100812_001.recovered.jsonl.part").exists()
    s2 = sink_at(tmp_path, session="newer")                           # recovered once, never again
    s2.close()
    assert s2.recovered == [] and part.read_bytes() == data


def test_a_preserved_failed_spool_is_not_relabelled(tmp_path):
    old = tmp_path / "raw" / "dev" / "session_old"
    old.mkdir(parents=True)
    (old / "pm_old_2026100812_001.jsonl.part").write_bytes(b'{"o":1}\n')
    (old / "pm_old_2026100812_001.manifest.json").write_text('{"status": "failed"}')
    s = sink_at(tmp_path, session="new")
    s.close()
    assert s.recovered == []
    assert json.loads((old / "pm_old_2026100812_001.manifest.json").read_text())["status"] == "failed"


def test_an_interrupted_recovery_is_redone_from_the_untouched_original(tmp_path):
    old = tmp_path / "raw" / "dev" / "session_old"
    old.mkdir(parents=True)
    part = old / "pm_old_2026100812_001.jsonl.part"
    data = b'{"o":1}\n{"o":2}\n{"o":3'
    part.write_bytes(data)
    (old / "pm_old_2026100812_001.recovered.jsonl.part").write_bytes(b'{"o":1}\n')     # crash mid-copy
    s = sink_at(tmp_path, session="new")
    s.close()
    assert part.read_bytes() == data
    assert any("interrupted_recovery_set_aside" in r for r in s.recovered)
    man = json.loads((old / "pm_old_2026100812_001.recovered.manifest.json").read_text())
    assert man["raw_lines"] == 2 and list(old.glob("*.recovered.jsonl.part.orphan-*"))


# =========================================================================== B3: replay validity
def _env(o, payload, k="msg", feed="PM:x", epoch=1, t=None):
    pt, p, n = rc.encode_payload(payload)
    return {"o": o, "p": p, "pt": pt, "n": n, "k": k, "f": feed, "e": epoch, "t": float(o if t is None else t)}


def _snap(price="0.50", tok=UP):
    return json.dumps({"event_type": "book", "asset_id": tok, "bids": [{"price": price, "size": "10"}],
                       "asks": [{"price": "0.60", "size": "5"}]})


def _chg(price, size, side="BUY", tok=UP):
    return json.dumps({"event_type": "price_change",
                       "price_changes": [{"asset_id": tok, "side": side, "price": price, "size": size}]})


def test_recorded_loss_invalidates_the_book_until_a_new_snapshot():
    r = rr.BookReplay(provisional_subscription_snapshot=False)
    for e in (_env(1, _snap()), _env(3, _chg("0.40", "2")),
              _env(4, {"event": "overflow_invalid_interval", "stream": "pm", "count": 1, "first_t": 2.0,
                       "last_t": 2.0}, k="status")):
        r.apply_envelope(e)
    assert not r.books[("PM:x", 1, UP)]["valid"]
    r.apply_envelope(_env(5, _chg("0.30", "1")))
    assert r.stats["change_while_invalid_kept_raw_only"] == 1
    r.apply_envelope(_env(6, _snap("0.40")))
    assert r.books[("PM:x", 1, UP)]["valid"] and r.best(r.books[("PM:x", 1, UP)])[0] == rr.Decimal("0.40")


def test_an_undecodable_or_unparseable_message_excludes_its_epoch_until_a_snapshot():     # QMS #104 ruling 3
    r = rr.BookReplay(provisional_subscription_snapshot=False)
    r.apply_envelope(_env(1, _snap()))
    r.apply_envelope(_env(1, _snap(tok=DN), feed="PM:other"))
    r.apply_envelope(_env(2, b"\xff\xfe{\"event_type\": \"price_change\"}"))          # invalid UTF-8, kept as bytes
    assert not r.books[("PM:x", 1, UP)]["valid"] and r.books[("PM:other", 1, DN)]["valid"]   # only that epoch
    assert r.invalidations[-1]["why"] == "undecodable_message at ordinal 2" and r.invalidations[-1]["feed"] == "PM:x"
    r.apply_envelope(_env(3, _snap("0.45")))
    assert r.books[("PM:x", 1, UP)]["valid"]
    r.apply_envelope(_env(4, "not json at all"))
    assert not r.books[("PM:x", 1, UP)]["valid"] and r.stats["books_invalidated_by_bad_message"] == 2
    r.apply_envelope(_env(5, "PONG"))                                                    # control text is harmless
    assert r.stats["control_text"] == 1 and r.stats["books_invalidated_by_bad_message"] == 2


def test_session_replay_applies_loss_from_its_start():
    r = rr.BookReplay(loss_intervals=[(2.0, 2.0)], provisional_subscription_snapshot=False)
    r.apply_envelope(_env(1, _snap()))
    r.apply_envelope(_env(3, _chg("0.40", "2")))
    assert not r.books[("PM:x", 1, UP)]["valid"]


def test_numeric_price_identity_binary_payloads_and_bad_sides():
    r = rr.BookReplay(provisional_subscription_snapshot=False)
    r.apply_envelope(_env(1, _snap("0.50")))
    r.apply_envelope(_env(2, _chg("0.5", "0")))
    assert r.books[("PM:x", 1, UP)]["bids"] == {}
    r2 = rr.BookReplay(provisional_subscription_snapshot=False)
    r2.apply_envelope(_env(1, _snap().encode()))
    assert r2.books[("PM:x", 1, UP)]["valid"]
    r2.apply_envelope(_env(2, _chg("0.55", "1", side="HOLD")))
    r2.apply_envelope(_env(3, _chg("nan", "1")))
    assert r2.stats["unsupported_side"] == 1 and r2.stats["malformed_change"] == 1
    assert r2.best(r2.books[("PM:x", 1, UP)])[0] == rr.Decimal("0.50")


# =========================================================================== B4: outcome identity and finality
def _gamma(winner_tok, status="resolved", cid=CID):
    ids = [UP, DN]
    return json.dumps({"conditionId": cid, "umaResolutionStatus": status, "clobTokenIds": json.dumps(ids),
                       "outcomePrices": json.dumps(["1" if t == winner_tok else "0" for t in ids])})


def _clob(winner_tok, cid=CID, order=(DN, UP)):
    return json.dumps({"condition_id": cid, "closed": True,
                       "tokens": [{"token_id": t, "winner": t == winner_tok} for t in order]})


def _chain(nums, den=1, ok=True, slots=(UP, DN)):
    return {"ok": ok, "chain_id": 137, "block_number": 95, "block_hash": "0xh", "denominator": den,
            "numerators": list(nums), "slot_positions": list(slots)}


def test_outcome_sources_are_compared_by_token_identity():
    assert rmo.interpret_outcome(CID, [UP, DN], _gamma(UP), _clob(DN), _chain([1, 0]))["state"] == "conflict"
    v = rmo.interpret_outcome(CID, [UP, DN], _gamma(UP), _clob(UP), _chain([1, 0]))
    assert (v["state"], v["winner_token"], v["winner_leg"]) == ("final", UP, "UP")


def test_final_requires_block_bound_chain_evidence():
    assert rmo.interpret_outcome(CID, [UP, DN], None, None, {"ok": False})["state"] == "pending"
    assert rmo.interpret_outcome(CID, [UP, DN], _gamma(UP), _clob(UP), {"ok": False})["state"] == "observed_unconfirmed"
    v = rmo.interpret_outcome(CID, [UP, DN], None, None, _chain([1, 0]))
    assert v["state"] == "final" and v["sources"]["chain"]["block_hash"] == "0xh"
    assert rmo.interpret_outcome(CID, [UP, DN], None, None, _chain([1, 1], den=2))["state"] == "split_payout"
    assert rmo.interpret_outcome(CID, [UP, DN], None, None, _chain([1, 0], slots=("9", "8")))["state"] == "identity_mismatch"
    assert rmo.interpret_outcome(CID, [UP, DN], _gamma(UP, cid="0xother"), None, None)["state"] == "identity_mismatch"


def test_read_payout_binds_every_call_to_one_finalized_block():
    calls = []

    def fake_rpc(url, method, params):
        calls.append((url, method, params))
        if method == "eth_chainId":
            return {"result": "0x89"}
        if method == "eth_getBlockByNumber":
            return {"result": {"number": "0x10", "hash": "0xfinal"}}
        data = params[0]["data"]
        if url == "p1" and data.startswith(rmo.SEL_PAYOUT_NUMERATORS):
            return {"error": "busy"}
        if data.startswith(rmo.SEL_PAYOUT_DENOMINATOR):
            return {"result": hex(1)}
        if data.startswith(rmo.SEL_PAYOUT_NUMERATORS):
            return {"result": hex(1 if data.endswith("0" * 64) else 0)}
        if data.startswith(rmo.SEL_GET_COLLECTION_ID):
            return {"result": "0x" + ("c1" if data.endswith("1") else "c2").rjust(64, "0")}
        return {"result": hex(int(UP) if data.endswith("c1") else int(DN))}
    out = rmo.read_payout(CID, rpc=fake_rpc, providers=["p1", "p2"])
    assert out["ok"] and out["block_hash"] == "0xfinal" and out["slot_positions"] == [UP, DN]
    assert out["numerators"] == [1, 0]
    assert all(c[2][1] == {"blockHash": "0xfinal"} for c in calls if c[1] == "eth_call")
    assert any(c[0] == "p2" for c in calls if c[1] == "eth_call")


# =========================================================================== B5: durable outcome ledger
class FakeSink:
    session = "fake_session"

    def __init__(self):
        self.recs, self.lost, self.durable_upto, self.accept, self.n = [], set(), 0, True, 0

    def put_tracked(self, *a, **k):
        self.n += 1
        if not self.accept:
            self.lost.add(self.n)
            return self.n, False
        self.recs.append((self.n, a))
        return self.n, True

    def put(self, *a, **k):
        return self.put_tracked(*a, **k)[0]

    def is_lost(self, o):
        return o in self.lost

    def is_durable(self, o):
        return o not in self.lost and o <= self.durable_upto


def _ledger(sink, path, final=True):
    getter = lambda url: {"url": url, "status": 200, "body": _gamma(UP) if "gamma" in url else _clob(UP)}  # noqa: E731
    reader = lambda cid: _chain([1, 0]) if final else {"ok": False}  # noqa: E731
    return rmo.OutcomeLedger(sink, path, getter=getter, payout_reader=reader, settle_s=0, poll_s=0)


def test_terminal_evidence_is_kept_until_durable_and_republished_after_loss(tmp_path):
    sink, state = FakeSink(), tmp_path / "ledger.json"
    led = _ledger(sink, state)
    led.register({**MKT, "end_ts": time.time() - 100})
    sink.accept = False
    led._step(CID, time.time())
    assert CID in json.loads(state.read_text())["markets"]
    assert led.markets[CID]["terminal"]["state"] == "final"
    sink.accept = True
    led._step(CID, time.time())
    assert len(sink.recs) == 4 and CID in led.markets
    sink.durable_upto = 10 ** 6
    led._step(CID, time.time())
    assert CID not in json.loads(state.read_text())["markets"]


def test_ledger_survives_restart_and_reports_corrupt_state(tmp_path):
    sink, state = FakeSink(), tmp_path / "ledger.json"
    led = _ledger(sink, state, final=False)
    led.register({**MKT, "end_ts": time.time() - 100})
    led2 = _ledger(sink, state, final=False)
    assert CID in led2.markets and led2.recovery_failure is None
    state.write_text("{not json")
    led3 = _ledger(sink, state)
    assert led3.recovery_failure["event"] == "outcome_state_corrupt" and led3.markets == {}
    assert list(tmp_path.glob("ledger.json.corrupt-*"))


def test_unresolved_markets_are_deferred_not_forgotten(tmp_path):
    sink, state = FakeSink(), tmp_path / "ledger.json"
    led = _ledger(sink, state, final=False)
    led.get = lambda url: {"status": 503}
    led.fast_window_s = 0
    led.register({**MKT, "end_ts": time.time() - 100})
    led._step(CID, time.time())
    assert led.markets[CID]["phase"] == "deferred" and led.markets[CID]["last_state"] == "pending"


def test_market_interest_is_registered_at_capture(tmp_path):
    led = rmo.OutcomeLedger(FakeSink(), tmp_path / "ledger.json")
    mgr = V4.RollingManager(log=lambda r: None, depth_n=999, span_min=15, series="btc", staleness_s=10,
                            prefetch_lead_s=120, linger_s=10, spot_fn=lambda: None, ledger=led)
    with patch.object(V4.MarketBookFeed, "start", return_value=True), \
            patch.object(V4.MarketBookFeed, "stop", return_value=None):
        mgr._ensure({**MKT, "end_ts": time.time() + 900})
        mgr.stop_all()
    assert CID in json.loads((tmp_path / "ledger.json").read_text())["markets"]


# =========================================================================== B6: credentials
CANARY = {"apiKey": "CANARY_KEY_123", "secret": "CANARY_SECRET_456", "passphrase": "CANARY_PASS_789"}


def _all_text(sink, extra=()):
    parts = [gzip.decompress(p.read_bytes()).decode() for p in sink.dir.glob("*.gz")]
    parts += [p.read_text(encoding="utf-8", errors="replace") for p in sink.dir.glob("*")
              if p.suffix in (".json", ".part")]
    return "".join(parts) + json.dumps(list(extra))


def test_no_credential_reaches_raw_or_legacy_on_any_path(tmp_path):
    s = sink_at(tmp_path)
    legacy = []
    feed = V4.PolyBoltRefFeed(log=legacy.append, raw=s, creds=CANARY)

    class BadWS:
        def send(self, payload):
            raise RuntimeError("INJECTED transport exception " + payload)
    feed._on_open(BadWS())
    feed._on_error(None, RuntimeError("echo " + CANARY["secret"]))
    feed._on_close(None, 4001, "closed with " + CANARY["apiKey"])
    feed._on_message(None, json.dumps({"op": "error", "echo": CANARY["passphrase"]}))
    s.close()
    assert not any(v in _all_text(s, legacy) for v in CANARY.values())
    assert any(json.loads(e["p"]).get("event") == "ref_payload_redacted" for e in stream(s, "ctrl"))


def test_auth_send_then_subscribe_order_and_redaction(tmp_path):
    s = sink_at(tmp_path)
    sent = []
    feed = V4.PolyBoltRefFeed(log=lambda r: None, raw=s, creds=CANARY)

    class WS:
        def send(self, x):
            sent.append(x)
    feed._ws = WS()
    feed._on_open(feed._ws)
    feed._handle(json.dumps({"op": "authed", "rid": "a1"}), time.time(), 0)
    s.close()
    assert [json.loads(x)["op"] for x in sent] == ["auth", "subscribe"] and feed.state == "subscribe_sent"
    assert not any(v in _all_text(s) for v in CANARY.values())


# =========================================================================== B7 / R5: reference supervision
class _WS:
    def __init__(self, fail_ops=()):
        self.sent, self.fail_ops = [], set(fail_ops)

    def send(self, x):
        op = json.loads(x).get("op")
        if op in self.fail_ops:
            raise RuntimeError("INJECTED send failure")
        self.sent.append(op)

    def close(self, **k):
        pass


def _ref(sink=None, **kw):
    feed = V4.PolyBoltRefFeed(log=lambda r: None, raw=sink, creds=CANARY, **kw)
    reasons = []
    feed.force_reconnect = lambda reason, cooldown_s=0: reasons.append(reason) or True
    return feed, reasons


def _frame(channel, seq, source="chainlink", snapshot=False):
    return json.dumps({"v": 1, "channel": channel, "seq": seq, "ts": 1, **({"snapshot": True} if snapshot else {}),
                       "payload": {"symbol": "btcusd", "value": "1", "timestamp": 1, "source": source}})


def _ack(ch, **kw):
    return json.dumps({"op": "subscribed", "channel": ch, "rid": "s1", **kw})


def _live(feed, ws=None):
    feed._ws = ws or _WS()
    feed._on_open(feed._ws)
    feed._handle(json.dumps({"op": "authed", "rid": "a1"}), time.time(), 0)
    for ch in V4.REF_CHANNELS:
        feed._handle(_ack(ch), time.time(), 0)
        feed._handle(_frame(ch, 1, snapshot=True), time.time(), 0)
    return feed


def test_reference_rejected_auth_backs_off_then_becomes_unavailable_and_reprobes(tmp_path):
    s = sink_at(tmp_path)
    feed, reasons = _ref(s, max_failures=3, unavailable_retry_s=50)
    feed._ws = _WS()
    feed._on_open(feed._ws)
    unavailable = json.dumps({"op": "error", "code": "auth_unavailable", "rid": "a1"})
    for _ in range(2):
        feed._handle(unavailable, time.time(), 0)
        assert feed.state == "auth_backoff"
        feed.supervise(feed._retry_at_mono + 0.1)
    feed._handle(unavailable, time.time(), 0)
    assert feed.state == "unavailable" and feed._ws.sent == ["auth", "auth", "auth"] and not feed._running
    with patch.object(V4.WsFeed, "start", return_value=True) as start:
        feed.supervise(feed._retry_at_mono - 1)
        assert not start.called
        feed.supervise(feed._retry_at_mono + 0.1)                      # slow re-probe: a new bounded cycle
        assert start.called and feed.failures == 0 and feed.state == "connecting"
    s.close()
    ev = [json.loads(e["p"]).get("event") for e in stream(s, "ctrl")]
    assert "reference_feed_unavailable" in ev and "reference_feed_retry" in ev


def test_reference_subscribe_send_failure_reconnects_instead_of_wedging():   # QMS #101 R5 counterexample
    feed, reasons = _ref()
    feed._ws = _WS(fail_ops=("subscribe",))
    feed._on_open(feed._ws)
    feed._handle(json.dumps({"op": "authed"}), time.time(), 0)
    assert reasons == ["ref_subscribe_send_failed"] and feed.state == "connecting"
    feed.supervise(time.monotonic() + 100_000)
    assert reasons[-1] == "ref_handshake_timeout"


def test_reference_every_handshake_state_times_out():
    for state in ("connecting", "auth_sent", "authenticated"):
        feed, reasons = _ref(handshake_timeout_s=5)
        feed._set(state)
        feed.supervise(feed._state_mono + 4)
        assert reasons == []
        feed.supervise(feed._state_mono + 6)
        assert reasons == ["ref_handshake_timeout"], state
    feed, reasons = _ref(handshake_timeout_s=5)
    feed._ws = _WS()
    feed._on_open(feed._ws)
    feed._handle(json.dumps({"op": "authed"}), time.time(), 0)
    feed._handle(_ack("price.crypto"), time.time(), 0)
    feed._handle(_frame("price.crypto", 1, snapshot=True), time.time(), 0)    # TWAP never confirmed
    feed.supervise(feed._state_mono + 6)
    assert reasons == ["ref_subscription_not_confirmed"] and feed.state == "connecting"


def test_reference_one_live_channel_cannot_hide_a_stale_one():           # QMS #101 R5 counterexample
    feed, reasons = _ref(stale_s=60)
    _live(feed)
    assert feed.state == "live"
    t0 = feed._chan_last["price.crypto.twap"]
    feed._chan_last["price.crypto"] = t0 + 899                          # the spot channel keeps ticking
    feed.supervise(t0 + 900)
    assert reasons == ["ref_channel_stale"]


def test_reference_live_needs_both_channels_and_resets_per_epoch():
    feed, reasons = _ref()
    feed._ws = _WS()
    feed._on_open(feed._ws)
    feed._handle(json.dumps({"op": "authed"}), time.time(), 0)
    feed._handle(_frame("price.crypto", 1), time.time(), 0)
    feed._handle(_frame("price.crypto.twap", 1), time.time(), 0)
    assert feed.state == "subscribe_sent"                               # frames alone: no acknowledgement yet
    feed._handle(_ack("price.crypto"), time.time(), 0)
    assert feed.state == "subscribe_sent"
    feed._handle(_ack("price.crypto.twap"), time.time(), 0)
    assert feed.state == "live" and feed.failures == 0
    feed._on_open(feed._ws)                                             # reconnect: freshness starts again
    assert feed._chan_last == {c: None for c in V4.REF_CHANNELS} and feed.state == "auth_sent"


def test_reference_source_is_checked_on_every_frame(tmp_path):
    s = sink_at(tmp_path)
    feed, _ = _ref(s)
    _live(feed)
    for seq, extra, src in ((2, {}, "chainlink"), (3, {}, "chainlink"), (6, {"dropped": 2}, "chainlink"),
                            (7, {}, "binance"), (8, {}, None)):
        msg = json.loads(_frame("price.crypto", seq, source=src))
        msg.update(extra)
        feed._handle(json.dumps(msg), time.time(), 0)
    s.close()
    ev = [json.loads(e["p"]) for e in stream(s, "ctrl")]
    names = [x.get("event") for x in ev]
    assert "ref_seq_gap" in names and "ref_dropped" in names and "ref_source_seen" in names
    bad = [x for x in ev if x.get("event") == "ref_source_mismatch"]
    assert [x["source"] for x in bad] == ["binance", None] and feed.source_mismatches == 2


# =========================================================================== R4: credential echoes
def _decoded_everything(sink):
    out = []
    for p in sink.dir.glob("*.gz"):
        for line in gzip.decompress(p.read_bytes()).decode("utf-8").splitlines():
            out.append(line)
            e = json.loads(line)
            if e["pt"] == "b64":
                out.append(rc.decode_payload(e).decode("utf-8", "replace"))
            try:
                out.append(json.dumps(json.loads(rc.decode_payload(e)), ensure_ascii=False))
            except (ValueError, TypeError):
                pass
    return "\n".join(out)


def test_credential_echoes_never_reach_derived_fields_or_binary_raw(tmp_path):    # QMS #101 R4 counterexamples
    creds = {"apiKey": "K/EY+canary==", "secret": "S3CRET/canary/LONG-" * 3, "passphrase": 'pass"canary'}
    s = sink_at(tmp_path)
    lifecycle = []
    feed = V4.PolyBoltRefFeed(log=lifecycle.append, raw=s, creds=creds)
    feed._ws = _WS()
    feed._on_open(feed._ws)                                             # state auth_sent
    feed._on_message(None, json.dumps({"op": creds["secret"]}))          # echoed into a derived, truncated field
    feed._on_message(None, json.dumps({"op": "pong", "echo": creds["passphrase"]}).encode())    # binary frame
    bs = chr(92)
    feed._on_message(None, '{"echo":"' + creds["apiKey"].replace("/", bs + "/") + '"}')         # escaped slash
    feed._on_message(None, '{"echo":"' + "".join(bs + "u%04x" % ord(c) for c in creds["apiKey"]) + '"}')
    feed._on_message(None, '{"echo":"K' + bs + 'u002fEY+canary=="}')                          # partial escape
    feed._on_error(None, RuntimeError("echo " + creds["secret"]))
    s.close()
    text = _decoded_everything(s) + json.dumps(lifecycle, ensure_ascii=False)
    for v in creds.values():
        assert v not in text and json.dumps(v)[1:-1] not in text and v[:40] not in text
    ev = [json.loads(e["p"]).get("event") for e in stream(s, "ctrl")]
    assert ev.count("ref_payload_redacted") == 5 and "ref_control_message" in ev
    raw = [e for e in stream(s, "ref") if e["k"] == "msg"]
    assert raw[1]["pt"] == "b64"                                         # binary stays binary, redacted


def test_partially_escaped_credential_echo_is_redacted_and_found_by_the_scan(tmp_path):   # QMS #102 C1
    import analyse_capture as ac
    secret = 'QMS102_DUMMY_"quoted/secret'
    bs = chr(92)
    leak = '{"op": "pong", "echo": "' + bs + 'u0051MS102_DUMMY_' + bs + '"quoted/secret"}'
    s = sink_at(tmp_path)
    feed = V4.PolyBoltRefFeed(log=lambda r: None, raw=s, creds={"apiKey": "K-1234567890", "secret": secret,
                                                                "passphrase": "P-1234567890"})
    feed._on_message(None, leak)
    feed._on_message(None, leak.encode())
    s.close()
    assert secret not in _decoded_everything(s)
    assert [json.loads(e["p"]).get("event") for e in stream(s, "ctrl")].count("ref_payload_redacted") == 2
    assert ac._holds_any(json.loads(leak), [secret]) and not any(f in leak for f in ac._secret_forms([secret]))


def test_reference_source_must_equal_the_provider_exactly(tmp_path):                       # QMS #102 C3
    s = sink_at(tmp_path)
    feed, _ = _ref(s)
    _live(feed)
    for seq, src in ((2, "not-chainlink"), (3, "Chainlink"), (4, "pyth")):
        feed._handle(_frame("price.crypto", seq, source=src), time.time(), 0)
    feed._handle(json.dumps({"v": 1, "channel": "price.crypto", "seq": 5, "snapshot": True,
                             "payload": {"symbol": "btcusd", "source": "pyth", "data": []}}), time.time(), 0)
    s.close()
    bad = [json.loads(e["p"]) for e in stream(s, "ctrl") if json.loads(e["p"]).get("event") == "ref_source_mismatch"]
    assert [x["source"] for x in bad] == ["not-chainlink", "pyth"]  # each new form reported (and every 1000th)
    assert feed.source_mismatches == 3                                   # incl. the snapshot batch; "Chainlink" matches


def test_reference_follows_the_documented_acks_errors_and_close_codes(tmp_path):
    s = sink_at(tmp_path)
    feed, reasons = _ref(s, refused_retry_s=1800)
    feed._ws = _WS()
    feed._on_open(feed._ws)
    assert json.loads(feed._ws.sent and json.dumps(feed._subscribe_request()))["subscriptions"][0]["filter"] == \
        {"symbol": "btcusd", "provider": "chainlink"}
    feed._handle(json.dumps({"op": "error", "code": "auth_invalid", "rid": "a1"}), time.time(), 0)
    assert feed.state == "unavailable" and not feed._running and feed._retry_at_mono > time.monotonic() + 1700
    feed2, reasons2 = _ref(s)
    _live(feed2)
    feed2._handle(_ack("price.crypto", provider="pyth"), time.time(), 0)  # a pin the server could not serve
    feed2._handle(json.dumps({"op": "error", "code": "rate_limited"}), time.time(), 0)
    assert reasons2 == ["ref_server_error"]
    feed3, _ = _ref(s)
    feed3._ws = _WS()
    feed3._on_open(feed3._ws)
    feed3._on_close(None, 4001, "auth")
    assert feed3.state == "unavailable"
    feed4, _ = _ref(s)
    feed4._on_close(None, 4003, "draining")
    assert feed4.state == "connecting"
    s.close()
    ev = [json.loads(e["p"]) for e in stream(s, "ctrl")]
    assert any(x.get("event") == "ref_provider_not_expected" and x.get("provider") == "pyth" for x in ev)
    reasons_unavail = [x.get("reason") for x in ev if x.get("event") == "reference_feed_unavailable"]
    assert reasons_unavail == ["ref_credentials_refused", "ref_closed_auth_failed"]


def test_an_enqueue_failure_is_counted_never_raised(tmp_path):
    s = sink_at(tmp_path)

    def boom(item):
        raise RuntimeError("INJECTED enqueue failure")
    real = s.q.put_nowait
    s.q.put_nowait = boom
    o, ok = s.put_tracked("pm", "PM:x", 1, "msg", "x")
    s.q.put_nowait = real
    st = s.close()
    assert not ok and s.is_lost(o) and st["unwritten"]["pm"] == 1 and st["failures"]["enqueue"] == 1
    assert st["accounting"]["pm"]["closes"] and not s.clean(st)


def test_projection_rejects_a_keepalive_order_the_clocks_contradict():                    # QMS #102 C2
    def book(bid):
        return json.dumps({"event_type": "book", "asset_id": UP, "market": CID, "timestamp": "1000000",
                           "bids": [{"price": bid, "size": "10"}], "asks": [{"price": ".9", "size": "10"}]})
    msgs = [(book(".4"), 1000.0, 1_000_000_000_000), (book(".5"), 1002.0, 1_002_000_000_000),
            (book(".6"), 1002.1, 1_002_100_000_000)]
    honest = rr.legacy_rows(V3, msgs, MKT, throttle_ms=100, depth_n=999)
    ka = {**[r for r in honest if r["t"] == 1002.0][0], "t": 1002.2, "m": 1_002_200_000_000, "exch": None, "k": 1}
    corrupted = [honest[0], ka]                                          # rows of 1002.0 and 1002.1 deleted
    st = Counter()
    placed = rr.legacy_projection(V4, "PM:x", MKT, msgs, [ka], 100, 999, actual=corrupted, stats=st)
    assert not rr.compare_rows(placed, corrupted)["equal"] and st["keepalive_unplaceable"] == 1
    assert st["keepalive_placements_rejected_by_clock"] >= 2


# =========================================================================== R1: admission vs close, producers
def test_a_submission_in_progress_when_close_starts_is_never_stranded(tmp_path):   # QMS #101 R1 counterexample
    s = sink_at(tmp_path)
    entered, resume = threading.Event(), threading.Event()
    original_put = s.q.put_nowait

    def paused_put(item):
        entered.set()
        assert resume.wait(5)
        return original_put(item)
    s.q.put_nowait = paused_put
    answer, closed = [], []
    producer = threading.Thread(target=lambda: answer.append(
        s.put_tracked("pm", "PM:x", 1, "msg", '{"event_type":"book"}')))
    producer.start()
    assert entered.wait(3)
    closer = threading.Thread(target=lambda: closed.append(s.close(timeout=5)))
    closer.start()
    time.sleep(0.2)
    assert not closed and s.state == "running"                     # close cannot overtake an admission
    resume.set()
    producer.join(5)
    closer.join(10)
    st = closed[0]
    assert answer == [(1, True)] and st["written"] == {"pm": 1} and st["qsize"] == 0 and st["pending"] == 0
    assert s.clean(st) and [rc.decode_payload(e) for e in stream(s, "pm")] == ['{"event_type":"book"}']


def test_clean_requires_closed_accounting_and_an_empty_pipeline(tmp_path):
    s = sink_at(tmp_path)
    s.put("pm", "PM:x", 1, "msg", "a")
    st = s.close()
    assert s.clean(st) and st["accounting"]["pm"] == {"in": 1, "out": 1, "closes": True}
    for key in ("pending", "qsize", "inflight", "compress_backlog"):
        assert not s.clean({**st, key: 1}), key
    assert not s.clean({**st, "accounting": {"pm": {"in": 2, "out": 1, "closes": False}}})


def test_feed_stop_reports_whether_its_thread_ended():
    feed = V4.MarketBookFeed(mkt=MKT, log=lambda r: None, depth_n=999)
    assert feed.stop() is True                                           # never started
    gate = threading.Event()
    feed._thread = threading.Thread(target=gate.wait, daemon=True)
    feed._thread.start()
    assert feed.stop(timeout=0.05) is False
    gate.set()
    assert feed.stop(timeout=2) is True


def test_reaped_feeds_are_kept_until_their_threads_are_verified():
    mgr = V4.RollingManager(log=lambda r: None, depth_n=999, span_min=15, series="btc", staleness_s=10,
                            prefetch_lead_s=120, linger_s=0, spot_fn=lambda: None, discover_fn=lambda *a, **k: None)
    with patch.object(V4.MarketBookFeed, "start", return_value=True), \
            patch.object(V4.MarketBookFeed, "stop", return_value=False):
        mgr._ensure({**MKT, "end_ts": time.time() - 5})
        mgr.tick()
    assert not mgr.feeds and [f.name for f in mgr.retired] == ["PM:" + MKT["slug"]]


def _short_run(tmp_path, stuck=None):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--raw-dir", str(tmp_path / "raw"),
                                            "--duration-s", "0.3", "--no-binance-trades"])
    rec = V4.Recorder(args)
    if stuck is not None:
        rec.mgr.retired.append(stuck)
    with patch.object(V4.WsFeed, "start", return_value=True), \
            patch.object(V4.RollingManager, "tick", return_value=None), \
            patch.object(V4, "_ntp_status", return_value={}):
        code = rec.run()
    return rec, code, json.loads((rec.raw.dir / "session_manifest.json").read_text())


def test_shutdown_verifies_every_producer_thread(tmp_path):
    rec, code, smf = _short_run(tmp_path / "ok")
    assert code == 0 and smf["clean"] is True
    stuck = SimpleNamespace(name="PM:stuck", _thread=SimpleNamespace(is_alive=lambda: True,
                                                                      join=lambda timeout=None: None),
                            _hb_thread=None, alive_threads=lambda: ["PM:stuck"])     # revision 6 feed interface
    rec, code, smf = _short_run(tmp_path / "stuck", stuck)
    assert code == 3 and smf["clean"] is False
    stop = [json.loads(e["p"]) for e in stream(rec.raw, "ctrl")
            if json.loads(e["p"]).get("event") == "producer_stop_timeout"]
    assert stop and stop[0]["alive"] == ["PM:stuck"] and stop[0]["stopped"]["producers"] is False


def test_a_feed_slower_than_two_seconds_to_stop_keeps_the_session_clean(tmp_path):   # rev 7 (2026-10-15 incident)
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--raw-dir", str(tmp_path / "raw"),
                                            "--duration-s", "0.3"])
    rec = V4.Recorder(args)
    seen = []
    real_stop = V4.WsFeed.stop

    def slow_stop(self, timeout=2.0):
        if self.name == "BIN_TRADE":
            seen.append(timeout)
            time.sleep(2.5)                                           # longer than the old 2 s limit
            return timeout >= 2.5
        return real_stop(self, timeout)

    with patch.object(V4.WsFeed, "start", return_value=True), \
            patch.object(V4.RollingManager, "tick", return_value=None), \
            patch.object(V4, "_ntp_status", return_value={}), patch.object(V4.WsFeed, "stop", slow_stop):
        code = rec.run()
    smf = json.loads((rec.raw.dir / "session_manifest.json").read_text())
    assert seen and seen[0] == V4.STOP_FEED_S and code == 0 and smf["clean"] is True
    assert V4.STOP_FEED_S <= V4.SHUTDOWN_TOTAL_S - V4.SINK_RESERVE_S and V4.SHUTDOWN_TOTAL_S < 180


def test_a_stuck_feed_cannot_push_the_shutdown_past_its_deadline(tmp_path):   # rev 7 (QMS #118 R2)
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--raw-dir", str(tmp_path / "raw"),
                                            "--duration-s", "0.3"])
    rec = V4.Recorder(args)
    seen = []
    real_stop = V4.WsFeed.stop

    def stuck_stop(self, timeout=2.0):
        if self.name == "BIN_TRADE":
            seen.append(timeout)
            time.sleep(timeout)                                       # never ends within what it is given
            return False
        return real_stop(self, timeout)

    with patch.object(V4.WsFeed, "start", return_value=True),             patch.object(V4.RollingManager, "tick", return_value=None),             patch.object(V4, "_ntp_status", return_value={}), patch.object(V4.WsFeed, "stop", stuck_stop),             patch.object(V4, "SHUTDOWN_TOTAL_S", 6.0), patch.object(V4, "SINK_RESERVE_S", 3.0):
        t = time.monotonic()
        code = rec.run()
        took = time.monotonic() - t
    smf = json.loads((rec.raw.dir / "session_manifest.json").read_text())
    assert seen and seen[0] <= 3.0 and took < 0.3 + 6.0 and code == 3 and smf["clean"] is False


# =========================================================================== R2: restart binding
CHILD = r'''
import os, sys, time
sys.path.insert(0, sys.argv[1])
import raw_capture as rc, ref_meta_outcome as rmo
root, state = sys.argv[2], sys.argv[3]
cid = "0x" + "ab" * 32
chain = {"ok": True, "chain_id": 137, "block_number": 95, "block_hash": "0x" + "12" * 32, "denominator": 1,
         "numerators": [1, 0], "slot_positions": ["111", "222"]}
sink = rc.RawSink(root, "before_crash", "b")
sink.pause.set()
time.sleep(0.3)
led = rmo.OutcomeLedger(sink, state, getter=lambda u: {"status": 503, "body": None}, payout_reader=lambda c: chain)
led.register({"condition_id": cid, "slug": "x", "end_ts": 1.0, "up_token": "111", "dn_token": "222"})
led._step(cid, time.time())
assert sink.status()["written"] == {}
os._exit(17)
'''


def test_restart_republishes_outcome_evidence_instead_of_trusting_new_ordinals(tmp_path):   # QMS #101 R2
    root, state = tmp_path / "raw", tmp_path / "raw" / "dev" / "outcome_ledger.json"
    child = subprocess.run([sys.executable, "-B", "-c", CHILD, str(HERE), str(root), str(state)],
                           capture_output=True, text=True)
    assert child.returncode == 17, child.stderr
    pre = json.loads(state.read_text())["markets"][CID]
    assert [b["session"] for b in pre["outbox"]] == ["before_crash"] * 4 and all(b["accepted"] for b in pre["outbox"])
    sink = rc.RawSink(root, "after_crash", "b", flush_s=0.01, fsync_s=0.02)
    for i in range(4):
        sink.put("ctrl", "unrelated", 0, "status", {"event": "unrelated", "i": i})
    assert until(lambda: sink.is_durable(4))
    led = rmo.OutcomeLedger(sink, state, getter=lambda u: {"status": 503}, payout_reader=lambda c: {"ok": False})
    led._step(CID, time.time())                                         # foreign acknowledgements -> republish
    assert CID in led.markets and all(b["session"] == "after_crash" for b in led.markets[CID]["outbox"])
    assert until(lambda: all(sink.is_durable(b["ordinal"]) for b in led.markets[CID]["outbox"]))
    led._step(CID, time.time())
    assert CID not in led.markets
    sink.close()
    got = [json.loads(e["p"]) for e in stream(sink, "outcome")]
    assert sorted(g["evidence_id"] for g in got) == sorted(b["evidence_id"] for b in pre["outbox"])
    assert any(g.get("state") == "final" for g in got)


# =========================================================================== R3: loss intervals in replay
def test_a_snapshot_inside_a_coalesced_loss_interval_does_not_restore_validity():   # QMS #101 R3 counterexample
    snap, change = _snap("0.50"), _chg("0.40", "1")
    for losses in ([(2.0, 4.0)], [{"event": "overflow_invalid_interval", "stream": "pm", "count": 2,
                                   "first_t": 2.0, "last_t": 4.0, "first_o": 2, "last_o": 4}]):
        r = rr.BookReplay(losses, provisional_subscription_snapshot=False)
        for e in (_env(1, snap), _env(3, snap), _env(5, change)):
            r.apply_envelope(e)
        assert not r.books[("PM:x", 1, UP)]["valid"] and r.stats["snapshot_inside_loss_interval"] == 1
        r.apply_envelope(_env(6, snap))
        assert r.books[("PM:x", 1, UP)]["valid"]


def test_in_stream_loss_record_applies_the_same_rule_and_retracts_top_changes():
    r = rr.BookReplay(provisional_subscription_snapshot=False)
    r.apply_envelope(_env(1, _snap("0.50")))
    r.apply_envelope(_env(3, _snap("0.55")))                            # inside an interval reported later
    r.apply_envelope(_env(5, {"event": "overflow_invalid_interval", "stream": "pm", "count": 2, "first_t": 2.0,
                              "last_t": 4.0, "first_o": 2, "last_o": 4}, k="status"))
    assert not r.books[("PM:x", 1, UP)]["valid"] and all(x[6] < 2 for x in r.top_changes)
    assert r.stats["top_changes_retracted_by_loss"] == 1
    r.apply_envelope(_env(6, _snap("0.45")))
    assert r.books[("PM:x", 1, UP)]["valid"]


def test_an_undeclared_ordinal_gap_invalidates_pm_books(tmp_path):
    s = sink_at(tmp_path)
    s.put("pm", "PM:x", 1, "msg", _snap("0.50"))
    s.put("spot", "BIN", 1, "msg", "{}")                                # ordinal 2: its chunk will vanish
    s.put("pm", "PM:x", 1, "msg", _chg("0.40", "1"))
    s.put("pm", "PM:x", 1, "msg", _snap("0.45"))
    s.close()
    for f in s.dir.glob("spot_*.jsonl.gz"):
        f.unlink()
    assert [(x["first_o"], x["last_o"], x["why"]) for x in rr.loss_intervals(s.dir)] == [(2, 2, "undeclared_ordinal_gap")]
    r = rr.replay_session(s.dir, provisional=False)
    assert r.stats["change_while_invalid_kept_raw_only"] == 1 and r.books[("PM:x", 1, UP)]["valid"]


def test_venue_disagreement_or_crossing_excludes_the_book_until_the_next_snapshot():
    r = rr.BookReplay(provisional_subscription_snapshot=False)
    k = ("PM:x", 1, UP)
    r.apply_envelope(_env(1, _snap("0.50")))
    bad = json.dumps({"event_type": "price_change", "price_changes": [
        {"asset_id": UP, "side": "BUY", "price": "0.48", "size": "1", "best_bid": "0.48", "best_ask": "0.60"}]})
    r.apply_envelope(_env(2, bad))
    assert not r.books[k]["valid"] and r.exclusions[0]["why"] == "venue_best_disagrees"
    n_top = len(r.top_changes)
    converge = json.dumps({"event_type": "price_change", "price_changes": [
        {"asset_id": UP, "side": "BUY", "price": "0.50", "size": "0", "best_bid": "0.48", "best_ask": "0.60"}]})
    r.apply_envelope(_env(3, converge))                                 # converging is not an explanation
    assert not r.books[k]["valid"] and len(r.top_changes) == n_top
    r.apply_envelope(_env(4, _snap("0.48")))
    assert r.books[k]["valid"] and r.exclusions[0]["to_o"] == 4 and r.summary()["exclusions_censored"] == 0
    cross = json.dumps({"event_type": "price_change", "price_changes": [
        {"asset_id": UP, "side": "BUY", "price": "0.61", "size": "1"}]})
    r.apply_envelope(_env(5, cross))
    assert not r.books[k]["valid"] and r.exclusions[-1]["why"] == "crossed_rebuilt_book"


# =========================================================================== R6: acceptance gates
def _packet(tmp_path, name, mutate=None, venue=(".49", ".49"), outcome=False, profile="public", ref=None,
            heartbeat=None):
    """A synthetic acceptance packet (the QMS #101 gate fixtures) analysed by analyse_capture."""
    import analyse_capture as ac
    root = tmp_path / name
    ld = root / "legacy"
    ld.mkdir(parents=True)
    feed, legacy_session = "PM:synthetic", "1000"
    mkt = {"condition_id": CID, "slug": "synthetic", "window_ts": 1000, "span_min": 15, "end_ts": 1900,
           "up_token": UP, "dn_token": DN}
    snap = json.dumps([{"event_type": "book", "asset_id": t, "market": CID, "timestamp": "1000000",
                        "bids": [{"price": ".49", "size": "10"}], "asks": [{"price": ".51", "size": "10"}]}
                       for t in (UP, DN)])

    def delta(price, vb):
        return json.dumps({"event_type": "price_change", "market": CID, "timestamp": "1000100", "price_changes": [
            {"asset_id": UP, "price": price, "size": "1", "side": "BUY", "best_bid": vb, "best_ask": ".51"}]})
    instream = snap.replace('"timestamp": "1000000"', '"timestamp": "1000050"')    # rev6: in-stream book event
    msgs = [(snap, 1000.0, 1_000_000_000), (instream, 1000.1, 1_100_000_000),
            (delta(".48", venue[0]), 1000.2, 1_200_000_000), (delta(".47", venue[1]), 1000.4, 1_400_000_000)]
    args = {"also_m5": False, "span_min": 15, "binance_trades": False, "pm_throttle_ms": 100.0, "depth_n": 999,
            "spot_throttle_ms": 0.0, "book_keepalive_s": 1.0, "meta_refresh_s": 60.0, "ref_expected_source": "chainlink",
            "ref_stale_s": 60.0}
    s = rc.RawSink(root / "raw", f"{legacy_session}_abcd1234", "build_x", flush_s=0.01)
    s.put("pm", feed, 1, "open", {}, t=999.0, m=999_000_000 if heartbeat else None)
    for m, t, mono in msgs:
        s.put("pm", feed, 1, "msg", m, t=t, m=mono)
    if heartbeat:                                                    # rev6b P6: recorded PING send clocks
        args["pm_text_ping_s"] = 10.0
        for i, (t, mono) in enumerate(heartbeat["pings"], 1):
            s.put("pm", feed, 1, "ping", {"text": "PING", "opcode": "text", "n": i}, t=t, m=mono)
            if i < len(heartbeat["pings"]):
                s.put("pm", feed, 1, "msg", "PONG", t=t + 0.001, m=mono + 1_000_000)
        s.put("pm", feed, 1, "close", {"code": None}, t=heartbeat["close"][0], m=heartbeat["close"][1])
    for f in ("BIN", "CB"):
        s.put("spot", f, 1, "open", {}, t=999.0)
        s.put("spot", f, 1, "msg", "{}", t=1000.0)
    gamma = {"conditionId": CID, "clobTokenIds": json.dumps([UP, DN]), "orderPriceMinTickSize": ".01",
             "orderMinSize": 5, "feeSchedule": {}, "description": "rules", "resolutionSource": "source"}
    clob = {"condition_id": CID, "tokens": [{"token_id": UP}, {"token_id": DN}], "minimum_tick_size": ".01"}
    for src, body in (("gamma", gamma), ("clob", clob)):
        s.put("meta", src, 0, "http", {"source": src, "cid": CID, "reason": "feed_start", "status": 200,
                                        "body": json.dumps(body)}, t=1000.0)
    if outcome:
        s.put("outcome", "ledger", 0, "status", {"event": "outcome_verdict", "cid": CID, "state": "final",
                                                  "sources": {"chain": {"block_hash": "0x" + "12" * 32}}}, t=1000.5)
    secret = 'QMS102_DUMMY_"quoted/secret'
    if ref is None:
        s.put("ctrl", "recorder", 0, "status", {"event": "reference_feed_disabled"}, t=1000.0)
    else:
        s.put("ref", "POLYBOLT", 1, "open", {}, t=999.0)
        last = 1001.0 if ref == "stale" else 1000.9
        for ch in V4.REF_CHANNELS:
            s.put("ref", "POLYBOLT", 1, "msg", _ack(ch), t=999.5)
            t = 1000.0
            while t <= last:
                src = "not-chainlink" if ref == "bad_source" and t > 1000.5 else "chainlink"
                s.put("ref", "POLYBOLT", 1, "msg", _frame(ch, 1, source=src), t=t)
                t += 0.1
        if ref == "stale":
            s.put("ctrl", "POLYBOLT", 1, "status", {"event": "reference_feed_unavailable", "reason": "x"}, t=1001.0)
        if ref == "secret":
            bs = chr(92)
            s.put("ref", "POLYBOLT", 1, "msg",
                  '{"op": "pong", "echo": "' + bs + 'u0051MS102_DUMMY_' + bs + '"quoted/secret"}', t=1000.5)
    fin = s.close()
    smf = {"raw_session": s.session, "legacy_session": legacy_session, "build": "build_x", "clean": s.clean(fin),
           "final_sink_status": fin, "args": args,
           "reference_feed": "disabled (no credentials)" if ref is None else "enabled",
           "stopped_wall": 1001.0 if ref is None else (1061.5 if ref == "stale" else 1001.0),
           "sources_sha256": {n: hashlib.sha256((HERE / n).read_bytes()).hexdigest() for n in ac.V4_SOURCES}}
    (s.dir / "session_manifest.json").write_text(json.dumps(smf), encoding="utf-8")
    rows = [{"t": 999.0, "ev": "session_start", "args": args},
            {"t": 999.5, "ev": "feed_start", "feed": feed, "cid": CID, "slug": "synthetic", "window_ts": 1000,
             "span": 15, "end_ts": 1900, "tokens_up_dn": [UP, DN]}] \
        + rr.legacy_rows(V3, msgs, mkt, throttle_ms=100.0, depth_n=999)
    if mutate:
        rows = mutate(rows, s.dir, root)
    (ld / f"recorder_{legacy_session}_20260101.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows),
                                                                    encoding="utf-8")
    env = {"POLY_API_KEY": "", "POLY_API_SECRET": "", "POLY_API_PASSPHRASE": ""}
    if ref is not None:
        env = {"POLY_API_KEY": "K-1234567890", "POLY_API_SECRET": secret if ref == "secret" else "S-1234567890",
               "POLY_API_PASSPHRASE": "P-1234567890"}
    with patch.dict(os.environ, env):
        return ac.analyse(str(ld), str(s.dir), None, False, -1000.0 if outcome else 1800.0, profile)


def test_gate_baseline_passes_only_when_every_mandatory_property_is_proven(tmp_path):
    base = _packet(tmp_path, "baseline")
    g = base["gates"]
    assert [g[k]["result"] for k in ("G1_integrity", "G2_accounting", "G3_pins_config", "G4_legacy_compatibility",
                                     "G5_book_replay", "G6_feeds", "G7_metadata_coverage")] == ["PASS"] * 7
    assert g["G8_outcomes"]["result"] == "NA" and base["overall"] == "INCOMPLETE"       # NA is not a pass
    full = _packet(tmp_path, "full", outcome=True)
    assert full["gates"]["G8_outcomes"]["result"] == "PASS" and full["overall"] == "PASS"
    assert any("untested" in q for q in full["qualifications"])                         # G9 stays visible
    ref = _packet(tmp_path, "ref_profile", outcome=True, profile="reference")
    assert ref["gates"]["G6_feeds"]["result"] == "FAIL" and ref["overall"] == "FAIL"


def test_gate_counterexamples_from_qms101_no_longer_pass(tmp_path):
    res = _packet(tmp_path, "missing_rows", lambda rows, d, root: rows[:2])
    assert res["gates"]["G4_legacy_compatibility"]["result"] == "FAIL" and res["overall"] == "FAIL"

    def corrupt(rows, d, root):
        i = next(i for i, r in enumerate(rows) if r.get("src") == "PM_BOOK")
        rows[i] = {**rows[i], "bid": 0.01}
        return rows
    res = _packet(tmp_path, "corrupt", corrupt)
    assert res["gates"]["G4_legacy_compatibility"]["result"] == "FAIL" and res["overall"] == "FAIL"

    def unmanifest(rows, d, root):
        for m in d.glob("pm_*.manifest.json"):
            m.rename(root / m.name)
        return rows
    res = _packet(tmp_path, "unmanifested", unmanifest)
    assert res["gates"]["G1_integrity"]["result"] == "FAIL" and res["overall"] == "FAIL"
    res = _packet(tmp_path, "closed_mismatch", venue=(".48", ".49"), outcome=True)
    g5 = res["gates"]["G5_book_replay"]
    assert g5["exclusions"] == 3 and g5["exclusions_by_reason"] == {"venue_best_disagrees": 1,      # + rev6 rule:
                                                                    "subscription_snapshot_provisional": 2}
    assert any(q.startswith("G5: 3 book intervals excluded") for q in res["qualifications"])


# =========================================================================== orchestration details
def test_raw_only_feeds_do_not_write_the_legacy_log(tmp_path):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--raw-dir", str(tmp_path / "raw")])
    rec = V4.Recorder(args)
    legacy = []
    rec.log = legacy.append
    rec.trades._on_open(None)
    rec.trades._on_close(None, 1000, "fixture close")
    assert legacy == []
    rec.raw.close()
    rec.evlog.close()
    assert any(json.loads(e["p"]).get("ev") == "ws_close" for e in stream(rec.raw, "ctrl"))


def test_drop_test_reconnects_every_enabled_feed():
    tree = ast.parse((HERE / "recorder_v4_proposed.py").read_text(encoding="utf-8"))
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.If)
                and any(isinstance(t, ast.Name) and t.id == "drop_done" for t in ast.walk(n.test)))
    called = []
    f = lambda name: SimpleNamespace(force_reconnect=lambda reason: called.append(name))  # noqa: E731
    me = SimpleNamespace(log=lambda r: None, bin=f("BIN"), cb=f("CB"), trades=f("BIN_TRADE"), ref=f("POLYBOLT"),
                         mgr=SimpleNamespace(feeds={"cid": f("PM")}, backups={"cid": f("PMB")}))   # rev6 pilot
    ns = {"self": me, "a": SimpleNamespace(drop_test_s=1), "drop_done": False, "now": 2, "anchor_wall": 0}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[node], type_ignores=[])), "drop", "exec"), ns)
    assert sorted(called) == ["BIN", "BIN_TRADE", "CB", "PM", "PMB", "POLYBOLT"]


def test_payload_clock_is_separate_from_the_legacy_event_clock():
    feed = V4.MarketBookFeed(mkt=MKT, log=lambda r: None, depth_n=999)
    feed._on_message(None, "PONG")
    assert feed.payload_age_s() is not None and feed.last_age_s() is None
    feed._on_message(None, json.dumps({"event_type": "best_bid_ask", "asset_id": UP, "best_bid": "0.5",
                                       "best_ask": "0.6"}))
    assert feed.payload_age_s() < 1.0 and feed._last_book_mono is None


# =========================================================================== legacy compatibility
def _pm_messages(n=60, spacing=0.02):
    t0 = 1000.0
    snap = json.dumps([{"event_type": "book", "asset_id": tok, "market": CID, "timestamp": "1",
                        "bids": [{"price": "0.49", "size": "100"}], "asks": [{"price": "0.51", "size": "80"}]}
                       for tok in (UP, DN)])
    msgs = [(snap, t0, 0)]
    for i in range(n):
        p = "0.%02d" % (45 + i % 5)
        body = {"event_type": "price_change", "market": CID, "timestamp": str(2 + i), "price_changes": [
            {"asset_id": UP, "price": p, "size": str(10 + i), "side": "BUY", "hash": "h%d" % i, "best_bid": "0.49",
             "best_ask": "0.51"},
            {"asset_id": DN, "price": "0.52", "size": "0" if i % 7 == 0 else "5", "side": "SELL", "hash": "g%d" % i}]}
        msgs.append((json.dumps(body), t0 + (i + 1) * spacing, (i + 1) * 1000))
    msgs.append((json.dumps({"event_type": "last_trade_price", "asset_id": UP, "market": CID, "price": "0.5",
                             "size": "3", "side": "BUY", "fee_rate_bps": "0", "timestamp": "99",
                             "transaction_hash": "0x" + "ab" * 32}), t0 + 5, 9_000_000))
    msgs.append((json.dumps({"event_type": "best_bid_ask", "asset_id": UP, "best_bid": "0.49", "best_ask": "0.51"}),
                 t0 + 6, 9_100_000))
    msgs.append(("PONG", t0 + 7, 9_200_000))
    return msgs


def test_legacy_rows_identical_between_v3_and_v4():
    msgs = _pm_messages()
    rows3, rows4 = rr.legacy_rows(V3, msgs, MKT), rr.legacy_rows(V4, msgs, MKT)
    assert rows3 == rows4 and len(rows3) > 3


def test_throttle_suppressed_updates_survive_in_raw(tmp_path):
    s = sink_at(tmp_path)
    rows = []
    feed = V4.MarketBookFeed(mkt=MKT, log=rows.append, depth_n=999, throttle_ms=100, raw=s)
    msgs = _pm_messages(n=60, spacing=0.02)
    for message, t, m in msgs:
        feed._raw_put("msg", message, t=t, m=m)
        if message not in ("PING", "PONG", "{}"):
            feed._handle(message, t, m)
    s.close()
    assert len([e for e in stream(s, "pm") if e["k"] == "msg"]) == len(msgs)
    assert len([r for r in rows if r["src"] == "PM_BOOK"]) < 2 * 60
    rep = rr.replay_session(s.dir, provisional=False)
    assert rep.stats["changes_applied"] == 120 and rep.stats["level_deleted"] >= 8


def test_metadata_collector_records_both_sources_on_start_and_reconnect():
    puts = []
    mc = rmo.MetadataCollector(lambda *a, **k: puts.append(a), refresh_s=999, min_gap_s=0,
                               getter=lambda url: {"url": url, "status": 200, "body": "{}"})
    seen = lambda: {(a[1], a[4]["reason"]) for a in puts}  # noqa: E731
    mc.start()
    mc.market_started({**MKT, "end_ts": time.time() + 900})
    # Wait for exactly the records asserted below, not for a record COUNT: with three sources per trigger since
    # revision 6, "4 records" could be 3 start fetches + 1 reconnect fetch, and stop() then (correctly) skips the
    # remaining reconnect fetches -- a scheduling race that failed once on the 2-vCPU box (Phase A, A5, 2026-10-10).
    assert until(lambda: {("gamma", "feed_start"), ("clob", "feed_start")} <= seen())
    mc.reconnected(CID)
    assert until(lambda: {("gamma", "reconnect"), ("clob", "reconnect")} <= seen())
    assert mc.stop()
    assert {("gamma", "feed_start"), ("clob", "feed_start"), ("gamma", "reconnect"), ("clob", "reconnect")} <= seen()


def test_http_error_bodies_are_kept():
    def boom(*a, **k):
        raise urllib.error.HTTPError("u", 503, "busy", {}, io.BytesIO(b'{"error":"maintenance"}'))
    with patch("urllib.request.urlopen", boom):
        obs = rmo.http_get("https://example.invalid/x")
    assert obs["status"] == 503 and obs["body"] == '{"error":"maintenance"}'


def _race_fixture():
    """Legacy rows of a real v3 race: the main-thread keepalive for UP runs inside a message, after its book update
    and before UP's throttle check, so the UP row of that message is suppressed (seen once in smoke 3)."""
    snap = json.dumps([{"event_type": "book", "asset_id": tok, "market": CID, "timestamp": "1",
                        "bids": [{"price": "0.49", "size": "100"}], "asks": [{"price": "0.51", "size": "80"}]}
                       for tok in (UP, DN)])
    both = json.dumps({"event_type": "price_change", "market": CID, "timestamp": "2", "price_changes": [
        {"asset_id": UP, "price": "0.50", "size": "7", "side": "BUY", "best_bid": "0.50", "best_ask": "0.51"},
        {"asset_id": DN, "price": "0.50", "size": "7", "side": "SELL", "best_bid": "0.49", "best_ask": "0.50"}]})
    msgs = [(snap, 1000.0, 1), (both, 1001.5, 2)]
    rows = []
    feed = V3.MarketBookFeed(mkt=MKT, log=rows.append, depth_n=999, throttle_ms=100)
    real = feed._throttled
    ka = {"t": 1001.504, "m": 3}

    def racing(tok, wall):
        if tok == UP and ka and wall == 1001.5:
            feed._last_emit[UP] = ka["t"]
            feed._log_book(UP, ka["t"], ka["m"], None, keepalive=True)
            ka.clear()
        return real(tok, wall)
    feed._throttled = racing
    for m, t, mono in msgs:
        feed._handle(m, t, mono)
    return msgs, rows


def test_projection_places_a_racing_keepalive_only_where_the_handler_could_have_run_it():
    msgs, actual = _race_fixture()
    kas = [r for r in actual if r.get("k") == 1]
    assert len(kas) == 1 and not any(r["leg"] == "UP" and r["t"] == 1001.5 for r in actual)
    naive = rr.legacy_projection(V4, "PM:x", MKT, msgs, kas, 100, 999)
    assert not rr.compare_rows(naive, actual)["equal"]                  # wall-time order alone cannot explain it
    st = Counter()
    placed = rr.legacy_projection(V4, "PM:x", MKT, msgs, kas, 100, 999, actual=actual, stats=st)
    assert rr.compare_rows(placed, actual)["equal"] and st == Counter({"keepalive_race_placed_inside": 1})
    bad = [dict(r, bid=0.01) if r.get("k") == 1 else r for r in actual]  # a corrupted keepalive matches no order
    st = Counter()
    placed = rr.legacy_projection(V4, "PM:x", MKT, msgs, kas, 100, 999, actual=bad, stats=st)
    assert not rr.compare_rows(placed, bad)["equal"] and st["keepalive_unplaceable"] == 1


def test_the_staged_package_is_self_contained(tmp_path):
    staged = tmp_path / "pkg"
    staged.mkdir()
    for line in (HERE / "SHA256SUMS").read_text().splitlines():
        name = line.split(maxsplit=1)[1].lstrip("*")
        (staged / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(HERE / name, staged / name)
    v3 = _load("staged_v3", staged / "reference_v3" / "recorder_v3_proposed.py")
    v4 = _load("staged_v4", staged / "recorder_v4_proposed.py")
    msgs = _pm_messages(10)
    assert rr.legacy_rows(v3, msgs, MKT) == rr.legacy_rows(v4, msgs, MKT)


def test_gate_reference_qualification_needs_the_whole_session_and_exact_sources(tmp_path):  # QMS #102 gates
    ok = _packet(tmp_path, "ref_ok", outcome=True, profile="reference", ref="ok")
    assert ok["gates"]["G6_feeds"]["result"] == "PASS" and ok["gates"]["G9_secrets"]["result"] == "PASS"
    assert ok["overall"] == "PASS"
    stale = _packet(tmp_path, "ref_stale", outcome=True, profile="reference", ref="stale")
    r = stale["gates"]["G6_feeds"]["reference"]
    assert stale["gates"]["G6_feeds"]["result"] == "FAIL" and r["unavailable_events"] == 1
    assert all(v["max_gap_s_incl_start_and_stop"] > 60 for v in r["channels"].values())
    bad = _packet(tmp_path, "ref_bad_source", outcome=True, profile="reference", ref="bad_source")
    assert bad["gates"]["G6_feeds"]["result"] == "FAIL"
    assert all(v["bad_source"] > 0 for v in bad["gates"]["G6_feeds"]["reference"]["channels"].values())
    leak = _packet(tmp_path, "ref_secret", outcome=True, profile="reference", ref="secret")
    assert leak["gates"]["G9_secrets"]["result"] == "FAIL" and leak["overall"] == "FAIL"


def _penv(o, t, k, payload, e=1):
    pt, p_, n = rc.encode_payload(payload)
    return {"o": o, "t": float(t), "m": int(t * 1e9), "f": "PM:x", "e": e, "k": k, "pt": pt, "p": p_, "n": n}


def test_an_exclusion_ends_at_the_recorded_epoch_close_or_is_censored():           # QMS #102r1 P2
    bad = json.dumps({"event_type": "price_change", "price_changes": [
        {"asset_id": UP, "side": "BUY", "price": "0.45", "size": "1", "best_bid": "0.44", "best_ask": "0.60"}]})
    base = [_penv(1, 1, "open", {}), _penv(2, 2, "msg", _snap("0.40")), _penv(3, 3, "msg", bad)]
    r = rr.BookReplay(provisional_subscription_snapshot=False)
    for e in base + [_penv(4, 10, "close", {})]:                       # explicit close, no later epoch
        r.apply_envelope(e)
    a = r.summary()
    assert a["exclusions_ended_at_recorded_epoch_end"] == 1 and a["exclusions_censored"] == 0
    assert a["excluded_seconds_observed"] == 7.0
    for e in (_penv(5, 20, "open", {}, 2), _penv(6, 21, "msg", _snap("0.50"), 2)):   # and after a later epoch
        r.apply_envelope(e)
    b = r.summary()
    assert b["exclusions_ended_at_recorded_epoch_end"] == 1 and b["excluded_seconds_observed"] == 7.0
    r2 = rr.BookReplay(provisional_subscription_snapshot=False)
    for e in base + [_penv(4, 9, "msg", _chg("0.30", "1"))]:           # no recorded end at all
        r2.apply_envelope(e)
    c = r2.summary()
    assert c["exclusions_censored"] == 1 and c["excluded_seconds_observed"] == 0
    assert c["excluded_seconds_censored_lower_bound"] == 6.0
    r3 = rr.BookReplay(provisional_subscription_snapshot=False)
    for e in base + [_penv(5, 30, "open", {}, 2), _penv(6, 31, "msg", _snap("0.50"), 2)]:   # no close, next open
        r3.apply_envelope(e)
    d = r3.summary()
    assert d["exclusions_ended_at_recorded_epoch_end"] == 1 and d["epoch_end_examples"][0]["endpoint"] == "next_epoch_open"


def test_a_clock_contradicted_default_keepalive_is_unplaceable():                    # QMS #102r1 P1
    def book(bid):
        return json.dumps({"event_type": "book", "asset_id": UP, "market": CID, "timestamp": "1000000",
                           "bids": [{"price": bid, "size": "10"}], "asks": [{"price": ".9", "size": "10"}]})
    msgs = [(book(".4"), 1000.0, 1_000_000_000_000), (book(".5"), 1002.0, 1_002_000_000_000)]
    actual = rr.legacy_rows(V4, msgs, MKT, throttle_ms=100, depth_n=999)
    ka = {**actual[-1], "t": 1002.2, "m": 1_001_000_000_000, "k": 1, "exch": None}   # clock before message 2
    actual.append(ka)
    for with_actual in (True, False):                                  # searched and no-search paths
        st = Counter()
        rr.legacy_projection(V4, "PM:x", MKT, msgs, [ka], 100, 999, actual=actual if with_actual else None, stats=st)
        assert st["keepalive_unplaceable"] == 1, with_actual


def test_gate_g4_fails_on_an_unplaceable_keepalive_even_when_rows_match(tmp_path):  # QMS #102r1 clock_fallback
    def add_impossible_keepalive(rows, d, root):
        last = next(r for r in reversed(rows) if r.get("src") == "PM_BOOK" and r.get("leg") == "UP")
        return rows + [{**last, "t": 1000.3, "m": 500_000_000, "k": 1, "exch": None}]
    res = _packet(tmp_path, "clock_fallback", add_impossible_keepalive, outcome=True)
    g4 = res["gates"]["G4_legacy_compatibility"]
    feed = next(iter(v for k, v in g4["feeds"].items() if k.startswith("PM:")))
    assert g4["result"] == "FAIL" and res["overall"] == "FAIL" and feed["keepalive_unplaceable_v3_v4"] == [1, 1]


# =========================================================================== QMS #102r1 handover helpers (rv4_tools)
import rv4_tools as rt  # noqa: E402


def test_credential_provisioning_parser_is_fail_closed_and_round_trips():
    assert rt.cmd_selftest_creds(SimpleNamespace(systemd=False)) == 0
    src = ("export CLOB_API_KEY=11111111-2222-3333-4444-555555555555\nCLOB_SECRET='QUJD+/RA=='\n"
           'CLOB_PASS_PHRASE="a1b2c3d4e5f6a7b8"\nPRIVATE_KEY=0xdeadbeef\nBUILDER_API_KEY=zzz\n')
    v = rt.parse_env_text(src, tuple(rt.SOURCE_KEYS))
    assert sorted(v) == sorted(rt.SOURCE_KEYS)                         # the private key is never even read
    enc = rt.encode_env({rt.SOURCE_KEYS[k]: x for k, x in v.items()})
    assert "PRIVATE" not in enc and "BUILDER" not in enc and enc.count("\n") == 3
    for bad in ('CLOB_SECRET=ab"cdefgh', "CLOB_SECRET=ab cdefgh", "CLOB_SECRET=ab$cdefgh"):
        with pytest.raises(rt.CredError) as e:
            rt.parse_env_text(src.replace("CLOB_SECRET='QUJD+/RA=='", bad), tuple(rt.SOURCE_KEYS))
        assert "cdefgh" not in str(e.value) and "QUJD" not in str(e.value)


def test_secret_scanner_fixtures(capsys):
    assert rt.cmd_selftest_scan(SimpleNamespace()) == 0
    assert '"result": "PASS"' in capsys.readouterr().out


def test_unit_info_is_an_allowlisted_projection():
    props = {"Id": "recorder_v3.service", "User": "ubuntu", "WorkingDirectory": "/home/ubuntu/rec", "MainPID": "123",
             "ActiveState": "active",
             "ExecStart": "{ path=/usr/bin/python3 ; argv[]=/usr/bin/python3 /home/ubuntu/rec/recorder.py "
                          "--out-dir /data/rec --pm-throttle-ms 100 --token SECRET_IN_ARGV ; ignore_errors=no }",
             "Environment": "REC_DEPTH_N=999 API_SECRET=SECRET_IN_ENV", "EnvironmentFiles": "/etc/x.env (ignore_errors=no)"}
    info = rt.sanitise_unit(props, ["REC_SPOT_THROTTLE_MS=50\nCLOB_SECRET=SECRET_IN_FILE\n"])
    assert "SECRET" not in json.dumps(info)
    assert info["recorder_settings"] == {"--out-dir": "/data/rec", "--pm-throttle-ms": "100", "--spot-throttle-ms": "50",
                                         "--depth-n": "999", "--book-keepalive-s": "1.0"}
    assert info["setting_sources"]["--book-keepalive-s"] == "default" and info["user"] == "ubuntu"
    assert info["interpreter"] == "/usr/bin/python3" and info["program"] == "/home/ubuntu/rec/recorder.py"


def test_probe_never_reads_and_select_session_requires_one(tmp_path, capsys):
    secret = tmp_path / "bot.env"
    secret.write_text("CLOB_SECRET=SHOULD_NEVER_BE_PRINTED\n")
    code = rt.cmd_probe(SimpleNamespace(deny=[str(secret), str(tmp_path / "missing")], deny_pid=[],
                                        writable=[str(tmp_path)], readonly=[], import_=["json"], tls=[],
                                        forbid_uid=[], expect_no_env=["RV4_TEST_NOT_SET_"]))
    printed = capsys.readouterr().out
    assert code == 1 and "SHOULD_NEVER" not in printed and '"detail": "opened"' in printed
    ns = tmp_path / "dev"
    (ns / "session_a").mkdir(parents=True)
    assert rt.cmd_select_session(SimpleNamespace(namespace_dir=str(ns))) == 0
    (ns / "session_b").mkdir()
    assert rt.cmd_select_session(SimpleNamespace(namespace_dir=str(ns))) == 1


def test_health_growth_rule_survives_day_rotation():
    assert rt.grew(None, "recorder_1_20261008.jsonl", 10) is None
    assert rt.grew(("recorder_1_20261008.jsonl", 500), "recorder_1_20261008.jsonl", 900) is True
    assert rt.grew(("recorder_1_20261008.jsonl", 500), "recorder_1_20261008.jsonl", 500) is False
    assert rt.grew(("recorder_1_20261008.jsonl", 9_000_000), "recorder_1_20261009.jsonl", 120) is True   # new day
    assert rt.grew(("recorder_1_20261008.jsonl", 9_000_000), "recorder_1_20261009.jsonl", 0) is False


def test_unit_info_follows_systemd_environment_precedence():                       # QMS #102r2 interim
    props = {"Id": "r.service", "User": "ubuntu", "ExecStart": "{ argv[]=/usr/bin/python3 /x/recorder.py ; }",
             "Environment": "REC_DEPTH_N=999 REC_PM_THROTTLE_MS=100", "EnvironmentFiles": "/etc/a.env /etc/b.env"}
    info = rt.sanitise_unit(props, ["REC_DEPTH_N=50\nREC_PM_THROTTLE_MS=120\n", "REC_PM_THROTTLE_MS=150\n"])
    assert info["recorder_settings"]["--depth-n"] == "50"                   # a file overrides Environment=
    assert info["recorder_settings"]["--pm-throttle-ms"] == "150"           # a later file overrides an earlier one
    props["ExecStart"] = "{ argv[]=/usr/bin/python3 /x/recorder.py --depth-n 7 ; }"
    assert rt.sanitise_unit(props, ["REC_DEPTH_N=50\n"])["recorder_settings"]["--depth-n"] == "7"   # argv wins


def test_heartbeat_is_found_behind_a_busy_tail(tmp_path):                         # QMS #102r2 interim
    f = tmp_path / "recorder_1_20261008.jsonl"
    rows = [json.dumps({"t": time.time() - 5, "ev": "heartbeat"})]
    rows += [json.dumps({"t": time.time(), "src": "PM_BOOK", "pad": "x" * 500}) for _ in range(2000)]   # ~1 MB after it
    f.write_text("\n".join(rows) + "\n")
    age = rt._last_heartbeat_age(f)
    assert age is not None and 4 <= age <= 60
    g = tmp_path / "recorder_1_20261009.jsonl"
    g.write_text("\n".join(rows[1:]) + "\n")
    assert rt._last_heartbeat_age(g) is None



# =========================================================================== revision 6 (QMS #103 / #103r1)
import book_poller as bp  # noqa: E402
import book_verify as bv  # noqa: E402
import pair_compare as pc  # noqa: E402


class _FakeSinkPut:
    """A put_tracked collector (stream, feed, epoch, kind, payload)."""

    def __init__(self):
        self.recs, self.lock, self.o = [], threading.Lock(), 0

    def __call__(self, stream, feed, epoch, kind, payload, t=None, m=None, pf=None):
        with self.lock:
            self.o += 1
            self.recs.append((stream, feed, epoch, kind, json.loads(json.dumps(payload, default=str))))
            return self.o, True

    def polls(self, event=None):
        return [r[4] for r in self.recs if r[3] == "poll" and (event is None or r[4].get("event") == event)]

    def http(self):
        return [r[4] for r in self.recs if r[3] == "http"]


def _book_body(cid=CID, asset=UP, ts="1", bids=(("0.49", "10"),), asks=(("0.51", "10"),)):
    return json.dumps({"market": cid, "asset_id": asset, "timestamp": ts, "hash": "h",
                       "bids": [{"price": p, "size": s} for p, s in bids],
                       "asks": [{"price": p, "size": s} for p, s in asks]})


def _obs(status=200, body=None, complete=True, **kw):
    t, m = time.time(), time.monotonic_ns()
    o = {"method": "GET", "url": "u", "status": status, "complete": complete, "headers": {}, "t_req": t, "m_req": m,
         "t_resp": t, "m_resp": m, "body": body if body is not None else "", "body_len": len(body or ""),
         "body_sha256": "x"}
    o.update(kw)
    return o


def _poller(getter, **kw):
    put = _FakeSinkPut()
    opts = dict(period_s=0.2, retry_delays=(0.05, 0.1), cutoff_s=5.0, tick_s=0.01, rate=100.0, burst=10.0)
    opts.update(kw)
    return bp.BookPoller(put, getter=getter, **opts), put


def _mkt_soon(end_in=60.0):
    return {"condition_id": CID, "slug": "s", "window_ts": int(time.time()), "end_ts": time.time() + end_in,
            "up_token": UP, "dn_token": DN, "span_min": 15}


def test_poller_periodic_slots_keep_a_monotonic_schedule_and_coalesce_registration():
    p, put = _poller(lambda url, timeout: (time.sleep(0.03), _obs(body=_book_body(asset=url.split("=")[1])))[1])
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.75)
    assert p.stop() is True
    created = [c for c in put.polls("created") if c["asset"] == UP and c["reason"] == "periodic"]
    t0 = put.polls("series_start")[0]["t0_m"]
    assert [c["slot"] for c in created][:4] == [0, 1, 2, 3]
    assert all(c["due_m"] == t0 + int(c["slot"] * 0.2 * 1e9) for c in created)   # HTTP time never shifts deadlines
    co = put.polls("coalesced")
    assert {c["reason"] for c in co} == {"registration"} and all(c["into"] for c in co)
    summ = [r[4] for r in put.recs if r[3] == "poll_summary"][0]
    assert summ["closes"] and summ["pending"] == 0 and summ["ledger"]["attempts_started"] == len(put.http())


def test_poller_retries_only_retryable_failures_and_keeps_every_attempt():
    seq = {UP: [_obs(status=None, complete=False, error_type="ConnectionResetError"), None],
           DN: [_obs(status=403, complete=False, body='{"error":"forb')]}   # QMS #104r2 N1: incomplete 4xx too

    def getter(url, timeout):
        asset = url.split("=")[1]
        nxt = seq[asset].pop(0) if seq[asset] else None
        return nxt if nxt is not None else _obs(body=_book_body(asset=asset))
    p, put = _poller(getter, period_s=60.0)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.6)
    assert p.stop()
    term = {t["asset"]: t for t in put.polls("terminal")}
    assert term[UP]["state"] == "completed" and term[UP]["attempts"] == 2
    assert term[DN]["state"] == "completed_unavailable" and term[DN]["attempts"] == 1    # 403 kept, not retried
    assert [x["attempt"] for x in put.http() if x["asset"] == DN] == [1]                  # no second request
    summ = [r[4] for r in put.recs if r[3] == "poll_summary"][0]
    assert summ["ledger"]["attempts_incomplete"] >= 1                                     # the observation is kept
    h = [x for x in put.http() if x["asset"] == UP]
    assert [x["attempt"] for x in h] == [1, 2] and h[0]["status"] is None


def test_poller_budget_cutoff_queue_bound_and_429_retry_after():
    p, put = _poller(lambda url, timeout: _obs(status=503, body="busy"), period_s=60.0)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.6)
    assert p.stop()
    assert all(t["state"] == "failed" and t["attempts"] == 3 for t in put.polls("terminal"))   # 1 + 2 retries
    p, put = _poller(lambda url, timeout: _obs(status=503, body="busy"), period_s=60.0, cutoff_s=0.06)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.6)
    assert p.stop()
    assert all(t["state"] == "failed" and t["attempts"] < 3 for t in put.polls("terminal"))  # no retry after cutoff
    p, put = _poller(lambda url, timeout: _obs(status=429, body="slow", headers={"retry-after": "30"}), period_s=60.0)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.4)
    assert p.stop()
    assert all(t["attempts"] == 1 for t in put.polls("terminal"))     # Retry-After 30 s defers past the cutoff
    gate = threading.Event()
    p, put = _poller(lambda url, timeout: (gate.wait(2), _obs(body=_book_body(asset=url.split("=")[1])))[1],
                     period_s=0.02, queue_max=3, workers=1)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.3)
    gate.set()
    assert p.stop()
    assert put.polls("refused") and p.closes()


def test_poller_reconnect_trigger_waits_for_the_epoch_snapshot_and_window_end_survives_unregister():
    p, put = _poller(lambda url, timeout: _obs(body=_book_body(asset=url.split("=")[1])), period_s=60.0,
                     snapshot_wait_s=5.0)
    feed = SimpleNamespace(name="PM:s", epoch=2, connected=True, _first_book_m={})
    p.start()
    m = _mkt_soon(end_in=0.5)
    p.register(m)
    p.attach(CID, feed)
    p.reconnected(CID, feed, 2)
    time.sleep(0.2)
    assert not [c for c in put.polls("created") if c["reason"] == "reconnect"]      # snapshot not yet seen
    feed._first_book_m[2] = time.monotonic()
    time.sleep(0.2)
    rc_ = [c for c in put.polls("created") if c["reason"] == "reconnect"]
    assert len(rc_) == 2 and all(c["snapshot_seen"] and c["feed"] == "PM:s" and c["epoch"] == 2 for c in rc_)
    p.unregister(CID)                                             # reaped before the nominal end
    time.sleep(0.6)
    assert p.stop()
    ends = [c for c in put.polls("created") + put.polls("coalesced") if c["reason"] == "window_end"]
    assert {c["asset"] for c in ends} == {UP, DN}
    assert all(h["epochs_req"]["PM:s"] == {"e": 2, "connected": True} for h in put.http())


def test_poller_stuck_worker_prevents_a_clean_stop():
    p, put = _poller(lambda url, timeout: (time.sleep(3.0), _obs())[1], period_s=60.0)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.2)
    assert p.stop(timeout=0.3) is False and p.stopped_clean is False


def test_http_get_raw_keeps_exact_bytes_error_bodies_and_incomplete_bodies(tmp_path):
    import http.server

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if "bad" in self.path:
                body = b'{"x":"\xff\xfe"}'
                self.send_response(200)
            elif "err" in self.path:
                body = b'{"error":"no book"}'
                self.send_response(404)
            else:
                self.send_response(200)
                self.send_header("Content-Length", "100")
                self.send_header("Retry-After", "7")
                self.end_headers()
                self.wfile.write(b'{"partial":')
                self.wfile.flush()
                self.connection.shutdown(2)
                return
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Set-Cookie", "secret=1")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    srv = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    bad = bp.http_get_raw(base + "/bad", 5)
    assert bad["status"] == 200 and bad["complete"] and "body_b64" in bad and bp.body_bytes(bad) == b'{"x":"\xff\xfe"}'
    assert "set-cookie" not in bad["headers"] and bad["body_sha256"] == hashlib.sha256(b'{"x":"\xff\xfe"}').hexdigest()
    err = bp.http_get_raw(base + "/err", 5)
    assert err["status"] == 404 and err["complete"] and err["body"] == '{"error":"no book"}'
    part = bp.http_get_raw(base + "/part", 5)
    assert part["complete"] is False and bp.body_bytes(part) == b'{"partial":' and part["headers"]["retry-after"] == "7"
    srv.shutdown()


# ---- G10 synthetic sessions
def _pc(ts, *changes, market=CID):
    return {"event_type": "price_change", "market": market, "timestamp": str(ts),
            "price_changes": [{"asset_id": tok, "price": p, "size": s, "side": side} for tok, side, p, s in changes]}


def _bk(ts, tok=UP, bids=(("0.49", "10"),), asks=(("0.51", "10"),)):
    return {"event_type": "book", "asset_id": tok, "market": CID, "timestamp": str(ts),
            "bids": [{"price": p, "size": s} for p, s in bids], "asks": [{"price": p, "size": s} for p, s in asks]}


def _g10(tmp_path, msgs, polls, *, windows=((1000.0, 1010.0),), series=(999.0, 1011.0), stop=1012.0,
         closes=(), losses=(), name="g10", ledger_fix=None, period=1.0, fill=True):
    """msgs: [(t, payload-or-list-or-raw-string, epoch)] on PM:s; polls: [(t_req, t_resp, asset, slot, [attempt
    dicts])] where an attempt dict has status/body/(epochs) keys.  One market per window; all on the same feed name.
    Revision 6b: the series schedule (period, start, end) is derived by the verifier, so with fill=True every
    expected slot the fixture does not list is written as an accounted 404 poll (as the real poller would record an
    unavailable response); fill=False leaves them missing."""
    s = rc.RawSink(tmp_path / name, "g10_sess", "b", flush_s=0.01)
    M = lambda t: int(round(t * 1e9))  # noqa: E731
    s.put("pm", "PM:s", 1, "open", {}, t=998.0, m=M(998.0))
    for t, ep in closes:
        s.put("pm", "PM:s", ep, "close", {"code": None}, t=t, m=M(t))
        s.put("pm", "PM:s", ep + 1, "open", {}, t=t + 0.001, m=M(t + 0.001))
    for t, payload, ep in msgs:
        s.put("pm", "PM:s", ep, "msg", payload if isinstance(payload, str) else json.dumps(payload), t=t, m=M(t))
    for rec in losses:
        s.put("ctrl", "sink", 0, "status", rec, t=rec["first_t"], m=M(rec["first_t"]))
    led = Counter()
    pid = 0
    for wi, (w0, w1) in enumerate(windows):
        cid = CID if wi == 0 else "0x" + ("%02x" % (wi + 1)) * 32
        for asset in (UP, DN):
            s.put("book", "BOOK", 0, "poll", {"event": "series_start", "cid": cid, "asset": asset, "slug": "s",
                                               "window_ts": w0, "end_ts": w1, "period_s": period, "t0_m": M(series[0])},
                  t=series[0], m=M(series[0]))
        mine = [p[:5] for p in polls if (p[5] if len(p) > 5 else 0) == wi]
        for asset in (UP, DN):                         # lifecycle triggers the real poller would account for
            if not any(p[2] == asset and p[3] == 0 for p in mine):
                s.put("book", "BOOK", 0, "poll", {"event": "trigger_dropped_shutdown", "cid": cid, "asset": asset,
                                                   "reason": "registration"}, t=series[0])
            s.put("book", "BOOK", 0, "poll", {"event": "trigger_dropped_shutdown", "cid": cid, "asset": asset,
                                               "reason": "window_end"}, t=w1)
        for t_req, t_resp, asset, slot, attempts in mine:
            pid += 1
            led["created"] += 1
            s.put("book", "BOOK", 0, "poll", {"event": "created", "poll_id": pid, "cid": cid, "asset": asset,
                                               "reason": "periodic", "slot": slot, "due_m": M(t_req)}, t=t_req)
            if slot == 0:
                led["created"] += 1
                led["coalesced"] += 1
                s.put("book", "BOOK", 0, "poll", {"event": "coalesced", "poll_id": 10_000 + pid, "cid": cid,
                                                   "asset": asset, "reason": "registration", "slot": None,
                                                   "due_m": M(t_req), "into": pid}, t=t_req)
            state = "failed"
            for i, at in enumerate(attempts, 1):
                body = at.get("body", "")
                ep = at.get("epochs", (1, 1))
                o = {"poll_id": pid, "attempt": i, "cid": cid, "asset": asset, "status": at.get("status", 200),
                     "complete": True, "body": body, "headers": {}, "m_req": M(t_req), "m_resp": M(t_resp),
                     "epochs_req": {"PM:s": {"e": ep[0], "connected": True}},
                     "epochs_resp": {"PM:s": {"e": ep[1], "connected": True}}}
                s.put("book", "BOOK", 0, "http", o, t=t_resp, m=M(t_resp))
                led["attempts"] += 1
                if bp.looks_like_book(o, cid, asset):
                    state = "completed"
                    break
                if o["status"] and 400 <= o["status"] < 500:
                    state = "completed_unavailable"
                    break
            led[state] += 1
            s.put("book", "BOOK", 0, "poll", {"event": "terminal", "state": state, "poll_id": pid, "cid": cid,
                                               "asset": asset, "slot": slot, "attempts": i, "due_m": M(t_req)},
                  t=t_resp)
        if fill:
            n_slots = int((series[1] - series[0]) // period) + 1
            for asset in (UP, DN):
                listed = {p[3] for p in mine if p[2] == asset}
                for k in range(n_slots):
                    if k in listed:
                        continue
                    pid += 1
                    due = series[0] + k * period
                    s.put("book", "BOOK", 0, "poll", {"event": "created", "poll_id": pid, "cid": cid, "asset": asset,
                                                       "reason": "periodic", "slot": k, "due_m": M(due)}, t=due)
                    s.put("book", "BOOK", 0, "http", {"poll_id": pid, "attempt": 1, "cid": cid, "asset": asset,
                                                       "status": 404, "complete": True, "body": "{}", "headers": {},
                                                       "m_req": M(due), "m_resp": M(due)}, t=due, m=M(due))
                    s.put("book", "BOOK", 0, "poll", {"event": "terminal", "state": "completed_unavailable",
                                                       "poll_id": pid, "cid": cid, "asset": asset, "slot": k,
                                                       "attempts": 1, "due_m": M(due)}, t=due)
                    led["created"] += 1
                    led["attempts"] += 1
                    led["completed_unavailable"] += 1
        for asset in (UP, DN):
            s.put("book", "BOOK", 0, "poll", {"event": "series_end", "cid": cid, "asset": asset, "slots": 9,
                                               "end_m": M(series[1])}, t=series[1], m=M(series[1]))
    ledger = {"created": led["created"], "coalesced": led["coalesced"], "refused": 0,
              **{st: led[st] for st in bp.TERMINAL_STATES}, "attempts_started": led["attempts"],
              "attempts_recorded": led["attempts"], "record_rejected": 0}
    if ledger_fix:
        ledger_fix(ledger)
    s.put("book", "BOOK", 0, "poll_summary", {"ledger": ledger, "pending": 0, "closes": True}, t=stop)
    s.close()
    return bv.verify(s.dir, stop_wall=stop), s.dir


def _rest(asset=UP, ts=1, bids=(("0.49", "10"),), asks=(("0.51", "10"),), **kw):
    return {"status": 200, "body": _book_body(asset=asset, ts=str(ts), bids=bids, asks=asks), **kw}


def _cls(res, i=1):
    return res["per_poll"][str(i)]["pm"]["class"]


def _base_msgs():
    """Subscription snapshot (provisional) + an in-stream snapshot, both assets, at 1000.0 / 1000.1."""
    return [(1000.0, [_bk(1, UP), _bk(1, DN)], 1), (1000.1, [_bk(2, UP), _bk(2, DN)], 1)]


def test_g10_same_millisecond_intermediate_states_and_inversions(tmp_path):
    msgs = _base_msgs() + [
        (1001.0, _pc(5, (UP, "BUY", "0.48", "7")), 1),                # state A (ts 5)
        (1001.1, _pc(5, (UP, "BUY", "0.47", "3")), 1),                # state A+B (ts 5)
        (1001.2, _pc(3, (UP, "SELL", "0.55", "9")), 1)]               # later arrival with an EARLIER timestamp
    mid = _rest(ts=5, bids=(("0.49", "10"), ("0.48", "7")))                                     # after event 1 only
    invented = _rest(ts=5, bids=(("0.49", "10"), ("0.48", "7"), ("0.47", "3")), asks=(("0.51", "10"), ("0.55", "9")))
    res, _ = _g10(tmp_path, msgs, [(1001.5, 1001.6, UP, 1, [mid]), (1001.5, 1001.6, UP, 2, [invented])])
    assert _cls(res, 1) == "compatible"
    assert res["per_poll"]["1"]["pm"]["distinct_candidate_states"] == 2
    assert _cls(res, 2) == "mismatch" and res["result"] is False   # filtering by ts <= 5 would invent this state


def test_g10_quiet_book_holds_within_a_live_epoch_and_is_censored_at_capture_end(tmp_path):
    live = [(1000.5 + 10 * i, "PONG", 1) for i in range(7)]           # the epoch stays observably live to 1060.5
    quiet = _rest(ts=2)                                                 # the in-stream book 60 s earlier, unchanged
    res, _ = _g10(tmp_path / "a", _base_msgs() + live,
                  [(1060.0, 1060.1, UP, 1, [quiet]), (1060.0, 1060.1, UP, 2, [_rest(ts=99)]),
                   (1060.0, 1060.1, UP, 3, [{**quiet, "epochs": (1, 2)}])], windows=((1000.0, 1100.0),),
                  series=(999.0, 1101.0), stop=1102.0)
    assert _cls(res, 1) == "compatible" and _cls(res, 2) == "no_candidate" and _cls(res, 3) == "uncomparable_epoch"
    res, _ = _g10(tmp_path / "b", _base_msgs(), [(1060.0, 1060.1, UP, 1, [quiet])],   # nothing observed after 1000.1:
                  windows=((1000.0, 1100.0),), series=(999.0, 1101.0), stop=1102.0)   # never held beyond capture
    assert _cls(res, 1) == "no_candidate"


def test_g10_identity_levels_aliases_units_and_depth_beyond_999(tmp_path):
    many = tuple(("0.%04d" % (5000 - k), str(k + 1)) for k in range(1200))
    msgs = [(1000.0, [_bk(1, UP, bids=many), _bk(1, DN)], 1), (1000.1, [_bk(2, UP, bids=many), _bk(2, DN)], 1)]
    alias = _rest(ts=2, bids=tuple((p + "0", s + ".0") for p, s in many))          # numeric aliases: equal
    deep = _rest(ts=2, bids=tuple((p, s if i != 1100 else str(int(s) + 1)) for i, (p, s) in enumerate(many)))
    unit = _rest(ts=2, bids=tuple((p, s if i != 3 else s + ".01") for i, (p, s) in enumerate(many)))
    wrong = {"status": 200, "body": _book_body(asset=DN, ts="2")}
    dup = {"status": 200, "body": _book_body(ts="2", bids=(("0.49", "1"), ("0.490", "2")))}
    missing = {"status": 200, "body": json.dumps({"market": CID, "asset_id": UP, "timestamp": "2", "bids": []})}
    res, _ = _g10(tmp_path, msgs, [(1001.0, 1001.1, UP, i, [r]) for i, r in
                                   enumerate([alias, deep, unit, wrong, dup, missing], 1)])
    assert [_cls(res, i) for i in range(1, 7)] == ["compatible", "mismatch", "mismatch", "invalid_wrong_identity",
                                                   "invalid_schema_ambiguity", "invalid_malformed"]
    d = res["per_poll"]["2"]["pm"]["differences"][0]
    assert d["count"] == 1 and d["examples"][0]["depth"] == 1100
    assert any("wrong identity" in p for p in res["problems"]) and res["result"] is False


def test_g10_loss_then_endpoint_equality_is_not_promoted_and_selection_ignores_agreement(tmp_path):
    msgs = _base_msgs() + [(1001.0, _pc(5, (UP, "BUY", "0.48", "7")), 1), (1001.2, _pc(6, (UP, "BUY", "0.47", "1")), 1)]
    loss = {"event": "overflow_invalid_interval", "stream": "pm", "count": 1, "first_t": 1000.9, "last_t": 1000.95,
            "first_o": 1, "last_o": 10_000}
    eq = _rest(ts=5, bids=(("0.49", "10"), ("0.48", "7")))
    res, _ = _g10(tmp_path / "a", msgs, [(1001.5, 1001.6, UP, 1, [eq])], losses=[loss])
    assert _cls(res, 1) == "loss_or_exclusion" and res["result"] is not False
    first_bad = _rest(ts=5, bids=(("0.49", "10"),))                       # valid response, disagrees
    res, _ = _g10(tmp_path / "b", msgs, [(1001.5, 1001.6, UP, 1, [{"status": 503, "body": "x"}, first_bad, eq])])
    assert _cls(res, 1) == "mismatch"                                    # first valid attempt selected, not the match


def test_g10_coverage_needs_two_full_windows_and_a_closed_ledger(tmp_path):
    live = [(1000.6 + 0.5 * i, "PONG", 1) for i in range(16)]         # live epoch through 1008.1
    msgs = _base_msgs() + [(1000.5, _pc(5, (UP, "BUY", "0.48", "7"), (DN, "SELL", "0.52", "7")), 1)] + live
    ok = lambda a, ts=5: _rest(asset=a, ts=ts, bids=(("0.49", "10"), ("0.48", "7")) if a == UP else (("0.49", "10"),),  # noqa: E731
                               asks=(("0.51", "10"),) if a == UP else (("0.51", "10"), ("0.52", "7")))
    polls = [(1001.0 + k, 1001.1 + k, a, k, [ok(a)], 0) for k in range(6) for a in (UP, DN)]   # the whole schedule
    kw = dict(windows=((1001.0, 1006.0),), series=(1001.0, 1006.5), stop=1008.0)
    res, _ = _g10(tmp_path / "one", msgs, polls, **kw)
    assert res["result"] is None and res["full_windows"] == 1 and not res["problems"]
    w = list(res["windows"].values())[0]
    assert all(v["slots"] == 5 and v["valid_fraction"] == 1.0 and v["comparable_fraction"] == 1.0
               for v in w["assets"].values())
    res, _ = _g10(tmp_path / "open", msgs, polls, ledger_fix=lambda led: led.update(completed=led["completed"] + 1), **kw)
    assert res["result"] is False and any("summary completed" in p for p in res["problems"])


def test_g10_missing_scheduled_slots_fail_instead_of_shrinking_the_denominator(tmp_path):   # QMS #104 P2a
    live = [(1000.6 + 10 * i, "PONG", 1) for i in range(185)]
    msgs = _base_msgs() + [(1000.5, _pc(5, (UP, "BUY", "0.48", "7"), (DN, "SELL", "0.52", "7")), 1)] + live
    ok = lambda a: _rest(asset=a, ts=5, bids=(("0.49", "10"), ("0.48", "7")) if a == UP else (("0.49", "10"),),  # noqa: E731
                         asks=(("0.51", "10"),) if a == UP else (("0.51", "10"), ("0.52", "7")))
    polls = [(1001.0, 1001.1, a, 0, [ok(a)], wi) for wi in (0, 1) for a in (UP, DN)]          # one response per asset
    res, _ = _g10(tmp_path, msgs, polls, windows=((1001.0, 1901.0), (1001.0, 1901.0)), series=(1001.0, 1901.0),
                  stop=1902.0, period=15.0, fill=False)
    assert res["result"] is False and res["schedule"]["missing_count"] == 2 * 2 * 61 - 4
    assert any("expected periodic slots have no logical record" in p for p in res["problems"])
    w = list(res["windows"].values())[0]
    assert all(v["slots"] == 60 and v["valid_fraction"] < 0.05 for v in w["assets"].values())   # denominator kept


def test_g10_a_wrong_identity_survives_a_successful_retry(tmp_path):                        # QMS #104 P2b
    wrong = {"status": 200, "body": _book_body(asset=DN, ts="2")}
    res, _ = _g10(tmp_path, _base_msgs(), [(1001.0, 1001.1, UP, 1, [wrong, _rest(ts=2)])])
    assert res["result"] is False and res["identity_failures"][0]["poll_id"] == 1
    assert res["identity_failures"][0]["attempt"] == 1 and _cls(res, 1) in ("compatible", "no_candidate")


def test_g10_out_of_window_invalid_evidence_cannot_excuse_a_mismatch(tmp_path):             # QMS #104 P2c
    msgs = [(1000.0, [_bk(1, UP), _bk(1, DN)], 1),                     # subscription snapshot: provisional (invalid)
            (1000.05, _pc(5, (UP, "BUY", "0.48", "9")), 1),             # skipped while invalid, venue ts 5
            (1000.1, [_bk(2, UP), _bk(2, DN)], 1)]                      # in-stream snapshot: valid
    msgs += [(1000.1 + 5 * i, "PONG", 1) for i in range(1, 8)]
    msgs += [(1030.0, _pc(5, (UP, "BUY", "0.48", "7")), 1)]            # valid ts-5 state at t=1030
    rest = _rest(ts=5, bids=(("0.49", "10"), ("0.48", "8")))           # REST disagrees with it
    res, _ = _g10(tmp_path, msgs, [(1031.0, 1031.1, UP, 1, [rest])], windows=((1000.0, 1040.0),),
                  series=(999.0, 1041.0), stop=1042.0)
    r = res["per_poll"]["1"]["pm"]
    assert r["class"] == "mismatch" and r["same_ts_event_skipped_while_invalid"] is False


def test_provisional_subscription_snapshot_rule():
    snap, chg = _snap("0.50"), _chg("0.40", "1")
    r = rr.BookReplay()
    r.apply_envelope(_env(1, snap, t=1.0))
    r.apply_envelope(_env(2, chg, t=2.0))
    assert not r.books[("PM:x", 1, UP)]["valid"] and r.stats["change_while_invalid_kept_raw_only"] == 1
    r.apply_envelope(_env(3, snap, t=3.0))                               # the next in-stream book event
    assert r.books[("PM:x", 1, UP)]["valid"]
    s = r.summary()
    assert s["exclusions_by_reason"] == {"subscription_snapshot_provisional": 1} and s["exclusions_closed_by_snapshot"] == 1
    r.apply_envelope(_env(4, snap, t=4.0, epoch=2))                     # every epoch starts provisional again
    assert not r.books[("PM:x", 2, UP)]["valid"]


# ---- recorder receive path
class _FakeWS:
    def __init__(self):
        self.sent = []
        self.sock = SimpleNamespace(sock=SimpleNamespace(getsockopt=lambda a, b: 1),
                                    headers={"sec-websocket-extensions": None})

    def send(self, data, opcode=None):
        self.sent.append((data, opcode))


def test_text_heartbeat_is_a_text_frame_and_pongs_are_counted_apart(tmp_path):
    s = rc.RawSink(tmp_path / "raw", "hb", "b", flush_s=0.01)
    feed = V4.MarketBookFeed(mkt=MKT, log=lambda r: None, depth_n=15, raw=s, text_ping_s=0.2)
    ws = _FakeWS()
    feed._ws = ws
    feed._on_open(ws)
    feed._epoch_open_m = time.monotonic() - 10
    feed._running = True
    th = threading.Thread(target=feed._heartbeat_loop, daemon=True)
    th.start()
    time.sleep(0.6)
    feed._on_message(None, "PONG")
    feed._on_pong(None, b"")
    feed._running = False
    feed._wake.set()
    th.join(2)
    pings = [x for x in ws.sent if x[0] == "PING"]
    import websocket
    assert pings and all(op == websocket.ABNF.OPCODE_TEXT for _, op in pings)
    assert feed.text_pings == len(pings) and feed.text_pongs == 1 and feed.protocol_pongs == 1
    s.close()
    kinds = Counter(e["k"] for e in stream(s, "pm"))
    assert kinds["ping"] == len(pings) and kinds["ctrl_pong"] == 1 and kinds["msg"] == 1
    opened = json.loads([e for e in stream(s, "pm") if e["k"] == "open"][0]["p"])
    assert opened["tcp_nodelay"] == 1 and opened["ws_extensions"] is None


def test_adaptive_reconnect_policy_is_bounded_and_pm_only(tmp_path):
    s = rc.RawSink(tmp_path / "raw", "rc", "b", flush_s=0.01)
    feed = V4.MarketBookFeed(mkt=MKT, log=lambda r: None, depth_n=15, raw=s, text_ping_s=10, adaptive_reconnect=True)
    waits = []
    feed._wake = SimpleNamespace(wait=lambda d: waits.append(d), set=lambda: None, clear=lambda: None)
    feed._epoch_data_m = time.monotonic() - 31                         # healthy for 31 s
    feed._reconnect_wait()
    for _ in range(9):                                                 # repeated failures: no data in the epoch
        feed._reconnect_wait()
    feed._on_error(None, SimpleNamespace(resp_headers={"retry-after": "45"}, status_code=429))
    feed._reconnect_wait()
    feed._epoch_data_m = time.monotonic() - 40                         # healthy again: reset
    feed._reconnect_wait()
    assert waits[0] <= 0.1 and waits[-1] <= 0.1
    bases = [0.5, 1, 2, 4, 8, 16, 30, 30, 30]
    assert all(b <= w <= b * 1.2 for w, b in zip(waits[1:10], bases))
    assert waits[10] == 45.0                                           # the longer server delay is respected
    s.close()
    plans = [json.loads(e["p"]) for e in stream(s, "pm") if e["k"] == "reconnect_plan"]
    assert len(plans) == 12 and plans[0]["step"] == "fast" and plans[10]["step"].endswith("+server_retry_after")
    slept = []
    bin_ = V4.BinanceFeed(log=lambda r: None)
    with patch.object(V4.time, "sleep", lambda d: slept.append(d)):
        bin_._reconnect_wait()
    assert slept == [1.5]                                              # every other feed keeps the v3 wait


def test_codec_utf8_path_and_pf_stamp(tmp_path):
    s = rc.RawSink(tmp_path / "raw", "u8", "b", flush_s=0.01)
    rows = []
    feed = V4.MarketBookFeed(mkt=MKT, log=rows.append, depth_n=15, raw=s, codec_utf8=True)
    snap = json.dumps([{"event_type": "book", "asset_id": UP, "market": CID, "timestamp": "1",
                        "bids": [{"price": "0.49", "size": "1"}], "asks": [{"price": "0.51", "size": "1"}]}])
    import websocket
    T, Bn = websocket.ABNF.OPCODE_TEXT, websocket.ABNF.OPCODE_BINARY
    feed.force_reconnect = lambda reason, **k: None
    feed._on_data_codec(None, snap.encode("utf-8"), T, True)          # rev6b P3: opcode-preserving adapter
    feed._on_data_codec(None, b'\xff\xfe', T, True)
    feed._on_data_codec(None, snap.encode("utf-8"), Bn, True)
    s.close()
    envs = [e for e in stream(s, "pm") if e["k"] == "msg"]
    assert envs[0]["pt"] == "text" and envs[0]["p"] == snap and isinstance(envs[0]["pf"], int)
    assert envs[1]["pt"] == "b64" and feed.utf8_invalid == 1
    assert envs[2]["pt"] == "b64"                                     # BINARY stays binary even when valid UTF-8
    assert any(json.loads(e["p"]).get("where") == "invalid_utf8_text" for e in stream(s, "pm") if e["k"] == "error")
    assert [r["src"] for r in rows if "src" in r] == ["PM_BOOK", "PM_BOOK"] and V4.MarketBookFeed(
        mkt=MKT, log=lambda r: None, depth_n=1)._codec_utf8 is False


def test_backup_feed_is_raw_only_and_keeps_its_own_clocks(tmp_path):
    s = rc.RawSink(tmp_path / "raw", "pmb", "b", flush_s=0.01)
    ctrl = []
    b = V4.PmBackupFeed(mkt=MKT, log=ctrl.append, raw=s)
    b._epoch = 1
    snap = json.dumps([{"event_type": "book", "asset_id": UP, "market": CID, "timestamp": "1", "bids": [], "asks": []}])
    b._on_message(None, snap)
    b._on_message(None, json.dumps({"event_type": "last_trade_price", "asset_id": UP, "price": "0.5", "size": "1",
                                    "side": "BUY"}))
    s.close()
    assert 1 in b._first_book_m and b.events == 2 and not hasattr(b, "book") and not ctrl
    assert {e["st"] for e in stream(s, "pmb")} == {"pmb"} and not list(stream(s, "pm"))
    assert b._subscribe_payload()["assets_ids"] == sorted([UP, DN])


def test_drop_plan_parsing_and_registry(tmp_path):
    assert V4._parse_drop_plan("300:pm, 900:pmb,1200") == [{"at_s": 300.0, "target": "pm", "fired": False},
                                                          {"at_s": 900.0, "target": "pmb", "fired": False},
                                                          {"at_s": 1200.0, "target": "all", "fired": False}]
    with pytest.raises(SystemExit):
        V4._parse_drop_plan("5:nonsense")
    path = tmp_path / "market_registry.json"
    reg = rmo.MarketRegistry(path, "sess1")
    reg.register(MKT, "PM:x")
    cm = json.dumps({"c": CID, "t": [{"t": UP, "o": "Up"}, {"t": DN, "o": "Down"}], "itode": True, "v": "v1",
                     "fd": {"r": 0.07}})
    reg.note_metadata(MKT, "clob_markets", {"status": 200, "body": cm, "t_resp": 5.0})
    reg.note_metadata(MKT, "clob_markets", {"status": 200, "body": cm, "t_resp": 6.0})
    reg.capture_ended(CID, "window_reap")
    reg.absent_window(2000, 15, {"reason": "test"})
    st = json.loads(path.read_text())
    m = st["markets"][CID]
    assert [a["label"] for a in m["assets"]] == ["Up", "Down"] and m["protocol"]["itode"] is True
    assert len(m["metadata_versions"]["clob_markets"]) == 1 and m["captures"][0]["end_reason"] == "window_reap"
    assert m["backfill"]["chain_trades"] == "pending" and "2000" in st["absent_windows"]
    rows = rmo.export_backfill(path)
    assert rows[0]["backfill_state"] == "pending" and rows[0]["protocol_version"] == "v1"
    later = json.dumps({"c": CID, "t": [{"t": UP, "o": "Up"}, {"t": DN, "o": "Down"}], "v": "v1"})   # itode omitted
    reg.note_metadata(MKT, "clob_markets", {"status": 200, "body": later, "t_resp": 9.0})               # QMS #104 M1
    m = json.loads(path.read_text())["markets"][CID]
    assert "itode" not in m["protocol"] and m["protocol"]["as_of"] == {"clob_markets": 9.0}
    assert [(o["wall"], o["fields"].get("itode")) for o in m["protocol_observations"]] == [(5.0, True), (9.0, None)]
    assert m["protocol_observations"][0]["last_wall"] == 6.0 and m["protocol_observations"][0]["count"] == 2
    a = json.dumps({"c": CID, "t": [], "v": "v1", "itode": True})                                # QMS #104r2 F1
    b = json.dumps({"c": CID, "t": [], "v": "v2"})
    path2 = tmp_path / "f1" / "market_registry.json"
    path2.parent.mkdir()
    reg3 = rmo.MarketRegistry(path2, "s")
    reg3.register(MKT, "PM:x")
    for body, t in ((a, 1.0), (b, 2.0), (a, 3.0)):
        reg3.note_metadata(MKT, "clob_markets", {"status": 200, "body": body, "t_resp": t})
    p = json.loads(path2.read_text())["markets"][CID]["protocol"]
    assert p["v"] == "v1" and p["itode"] is True and p["as_of"] == {"clob_markets": 3.0}
    reg3.note_metadata(MKT, "clob_markets", {"status": 200, "body": a, "t_resp": 4.0})               # repeated A
    m3 = json.loads(path2.read_text())["markets"][CID]
    assert m3["protocol"]["as_of"] == {"clob_markets": 4.0} and len(m3["protocol_observations"]) == 3
    assert len(m3["metadata_versions"]["clob_markets"]) == 2                    # the catalogue stays deduplicated
    path.write_text("{not json")
    reg2 = rmo.MarketRegistry(path, "sess2")
    assert reg2.recovery_failure["event"] == "market_registry_corrupt" and reg2.state["markets"] == {}
    assert list(tmp_path.glob("market_registry.json.corrupt-*"))


def test_metadata_collector_fetches_clob_markets_and_reports_registry_errors():
    got, notes = [], []
    meta = rmo.MetadataCollector(lambda *a: got.append(a), getter=lambda url: {"status": 200, "body": "{}"},
                                 min_gap_s=0, on_observation=lambda m, src, obs: notes.append(src))
    meta._fetch(MKT, "feed_start")
    assert [a[1] for a in got] == ["gamma", "clob", "clob_markets"] and notes == ["gamma", "clob", "clob_markets"]
    got.clear()
    meta = rmo.MetadataCollector(lambda *a: got.append(a), getter=lambda url: {"status": 200, "body": "{}"},
                                 min_gap_s=0, on_observation=lambda m, src, obs: 1 / 0)
    meta._fetch(MKT, "feed_start")
    assert sum(1 for a in got if a[0] == "ctrl") == 3 and sum(1 for a in got if a[0] == "meta") == 3


def test_pair_compare_claims_only_unambiguous_changes_and_keeps_the_full_gap(tmp_path):     # QMS #104 P5
    s = rc.RawSink(tmp_path / "raw", "pair", "b", flush_s=0.01)
    ev = lambda i: json.dumps(_pc(i, (UP, "BUY", "0.4%d" % (i % 10), str(i))))  # noqa: E731
    M = lambda t: int(round(t * 1e9))  # noqa: E731
    s.put("pm", "PM:s", 1, "open", {}, t=1.0, m=M(1.0))
    s.put("pmb", "PMB:s", 1, "open", {}, t=1.0, m=M(1.0))
    for i in range(10):
        s.put("pm", "PM:s", 1, "msg", ev(i), t=2 + i * 0.1, m=M(2 + i * 0.1), pf=i * 1000)
        s.put("pmb", "PMB:s", 1, "msg", ev(i), t=2 + i * 0.1, m=M(2 + i * 0.1) + 500_000, pf=i * 1000 + 300)
    s.put("pm", "PM:s", 1, "close", {"code": None}, t=3.0, m=M(3.0))                 # the EARLIEST marker
    s.put("pm", "PM:s", 1, "reconnect_plan", {"delay_s": 0.05}, t=3.05, m=M(3.05))
    for i in range(10, 13):                                            # real changes only the backup received
        s.put("pmb", "PMB:s", 1, "msg", ev(i), t=3.01 + (i - 10) * 0.01, m=M(3.01 + (i - 10) * 0.01))
    s.put("pmb", "PMB:s", 1, "msg", json.dumps({"event_type": "best_bid_ask", "asset_id": UP, "best_bid": "0.4"}),
          t=3.04, m=M(3.04))                                            # BBO: reported, never claimed
    s.put("pmb", "PMB:s", 1, "msg", ev(5), t=3.045, m=M(3.045))        # a duplicate copy: ambiguous excess
    s.put("pm", "PM:s", 2, "open", {}, t=3.2, m=M(3.2))
    for i in range(13, 15):
        s.put("pm", "PM:s", 2, "msg", ev(i), t=3.3 + (i - 13) * 0.01, m=M(3.3 + (i - 13) * 0.01))
        s.put("pmb", "PMB:s", 1, "msg", ev(i), t=3.3 + (i - 13) * 0.01, m=M(3.3 + (i - 13) * 0.01))
    s.close()
    m = pc.compare(s.dir)["markets"]["s"]
    e = m["events"]
    assert e["matched"] == 12 and m["claimed_additional_changes_trades"]["in_recorded_primary_gap"] == 3
    assert e["ambiguous_excess_backup_price_change"] == 1
    assert e["backup_only_other_best_bid_ask_in_recorded_primary_gap"] == 1
    g = [x for x in m["recorded_primary_gaps"] if x["to_epoch"] == 2][0]
    assert g["start_m"] == M(3.0) and g["end_m"] == M(3.3) and g["start_estimated"] is False   # full gap kept
    a = m["arrival_backup_minus_primary_ms_perf_unambiguous"]
    assert a["p50"] == 0.0003 and a["n"] == 9                          # the ambiguous key is excluded


def test_pair_compare_gaps_need_disconnect_evidence_and_windows_use_receive_time(tmp_path):   # QMS #104r2 F2
    ev = lambda i: json.dumps(_pc(i, (UP, "BUY", "0.4%d" % (i % 10), str(i))))  # noqa: E731
    M = lambda t: int(round(t * 1e9))  # noqa: E731
    s = rc.RawSink(tmp_path / "a", "pair", "b", flush_s=0.01)
    for st, f in (("pm", "PM:s"), ("pmb", "PMB:s")):
        s.put(st, f, 1, "open", {}, t=1.0, m=M(1.0))
    s.put("pm", "PM:s", 1, "error", {"where": "fragmented_message_opcode_unknown"}, t=2.0, m=M(2.0))   # no close
    for t, i in ((5.0, 1), (8.0, 2)):                                   # the primary keeps delivering data
        s.put("pm", "PM:s", 1, "msg", ev(i), t=t, m=M(t))
        s.put("pmb", "PMB:s", 1, "msg", ev(i), t=t, m=M(t))
    s.put("pmb", "PMB:s", 1, "msg", ev(3), t=6.0, m=M(6.0))            # backup-only, while the primary had data
    s.put("pm", "PM:s", 1, "close", {"code": None}, t=10.0, m=M(10.0))
    s.put("pm", "PM:s", 2, "msg", ev(4), t=11.0, m=M(11.0))
    s.put("pmb", "PMB:s", 1, "msg", ev(4), t=11.0, m=M(11.0))
    s.close()
    m = pc.compare(s.dir)["markets"]["s"]
    g = [x for x in m["recorded_primary_gaps"] if x["to_epoch"] == 2][0]
    assert (g["start_m"], g["end_m"]) == (M(10.0), M(11.0))             # not [2, 11]
    assert m["claimed_additional_changes_trades"] == {"in_recorded_primary_gap": 0, "outside_recorded_primary_gap": 1,
                                                      "at_start_stop_edge": 0}
    w = rc.RawSink(tmp_path / "w", "pair", "b", flush_s=0.01)           # window [1000, 1900) covered by both
    slug = "btc-updown-15m-1000"
    for t, i in ((900.0, 10), (1000.0, 11), (1950.0, 12)):
        w.put("pm", "PM:" + slug, 1, "msg", ev(i), t=t, m=M(t))
        w.put("pmb", "PMB:" + slug, 1, "msg", ev(i), t=t, m=M(t))
    for t, i in ((950.0, 20), (1500.0, 21), (1920.0, 22)):              # backup-only: prefetch, in window, linger
        w.put("pmb", "PMB:" + slug, 1, "msg", ev(i), t=t, m=M(t))
    w.close()
    r = pc.compare(w.dir)
    assert r["nominal_window_totals"]["windows"] == 1
    assert r["nominal_window_totals"]["claimed_outside_recorded_primary_gap"] == 1      # only t=1500
    assert r["covered_markets_prefetch_and_linger"] == {"claimed_linger_outside_recorded_primary_gap": 1,
                                                        "claimed_prefetch_outside_recorded_primary_gap": 1}
    assert r["totals"]["claimed_outside_recorded_primary_gap"] == 3        # the whole market capture


def test_latency_harness_end_to_end_small(tmp_path):
    import latency_harness as lh
    res = lh.client_main(SimpleNamespace(out_dir=str(tmp_path / "lat"), rate=300.0, seconds=3.0, connections=2,
                                         burst_every_s=1.0, burst_n=50, book_every=20, levels=20, pm_throttle_ms=100.0,
                                         depth_n=15, spot_rate=50.0, chunk_mb=1, fsync_s=1.0, text_ping_s=1.0,
                                         slow_legacy_ms=0.0, utf8_check="codec", port=0))
    assert res["sink_clean"] and all(v["missing"] == 0 and v["duplicated"] == 0 for v in res["ids"].values()),         {k: res[k] for k in ("sink_clean", "ids", "server", "feeds_stopped", "chunks_finalised_by_stream")}
    assert len(res["ids"]) == 2 and res["server"]["sent"] >= 900
    conns = res["server"]["connections"]
    assert all(c["text_pings"] >= 1 and c["opcodes"].get("1", 0) >= 2 for c in conns)   # text PING = opcode 1


def test_sync_uploads_finalised_artifacts_verifies_md5_and_prunes_only_verified(tmp_path, capsys):
    import rv4_tools as rt
    root = tmp_path / "raw"
    s = rc.RawSink(root, "syncsess", "b", flush_s=0.01)
    for i in range(5):
        s.put("pm", "PM:x", 1, "msg", '{"i": %d}' % i)
        s.put("ctrl", "recorder", 0, "status", {"event": "x", "i": i})
    s.close()
    (s.dir / "session_manifest.json").write_text('{"clean": true}', encoding="utf-8")
    (root / "dev" / "market_registry.json").write_text('{"version": 1, "markets": {}}', encoding="utf-8")
    (root / "dev" / "outcome_ledger.json").write_text("{}", encoding="utf-8")
    (s.dir / "pm_stray.jsonl.part").write_text("partial", encoding="utf-8")
    remote = tmp_path / "remote"
    args = ["sync", "--raw-root", str(root), "--namespace", "dev", "--remote", f"local:{remote}"]
    assert rt.main(args) == 0
    rep = json.loads(capsys.readouterr().out)
    up = remote / "dev" / s.dir.name
    names = sorted(p.name for p in up.iterdir())
    assert any(n.endswith(".jsonl.gz") for n in names) and "session_manifest.json" in names
    assert not any(n.endswith(".part") for n in names) and (remote / "dev" / "market_registry.json").exists()
    assert not (remote / "dev" / "outcome_ledger.json").exists() and rep["verified"] == rep["sessions"][s.dir.name]["artifacts"]
    gz = next(p for p in up.iterdir() if p.name.startswith("pm_") and p.name.endswith(".gz"))
    gz.write_bytes(b"tampered")                                   # the remote copy no longer matches
    assert rt.main(args + ["--prune", "--retain-days", "0"]) == 1  # immutable upload refuses; nothing unverified pruned
    rep = json.loads(capsys.readouterr().out)
    assert (s.dir / gz.name).exists() and rep["pruned_files"] == 2   # only the verified ctrl chunk + manifest went
    assert (s.dir / "session_manifest.json").exists() and (root / "dev" / "sync_pruned.jsonl").exists()
    gz.unlink()
    assert rt.main(args + ["--prune", "--retain-days", "0"]) == 0    # re-uploaded, verified, then pruned
    capsys.readouterr()
    assert not list(s.dir.glob("*.jsonl.gz")) and (s.dir / "session_manifest.json").exists()
    assert rt.main(args + ["--prune", "--retain-days", "30", "--dry-run"]) == 2     # QMS #104 D1: never a vacuous PASS


def test_durable_watermark_from_the_issue_ordered_deque_equals_the_minimum_rule(tmp_path):   # rev6 R6 measured
    import random as _r
    s = rc.RawSink(tmp_path / "raw", "wm", "b", flush_s=60, fsync_s=3600)
    s.pause.set()
    rnd = _r.Random(7)
    with s._lock:
        for o in range(1, 20001):
            s._ord = o
            s._pending.add(o)
            s._pending_order.append(o)
    ch = SimpleNamespace(unsynced=[o for o in range(1, 20001) if rnd.random() < 0.7])
    lost = [o for o in range(1, 20001) if o not in set(ch.unsynced) and rnd.random() < 0.5]
    with s._lock:
        for o in lost:
            s._pending.discard(o)
    s._mark_synced(ch)
    with s._lock:
        want = (min(s._pending) - 1) if s._pending else s._ord
        assert s.durable_ordinal == want and s._pending_order[0] == min(s._pending)
    s.pause.clear()
    s.close()


def test_g10_rest_timestamp_lag_stays_a_mismatch_with_a_later_state_diagnostic(tmp_path):    # SPEC finding 8
    msgs = _base_msgs() + [(1001.0, _pc(5, (UP, "BUY", "0.48", "7")), 1), (1001.1, _pc(8, (UP, "BUY", "0.47", "3")), 1)]
    lagging = _rest(ts=5, bids=(("0.49", "10"), ("0.48", "7"), ("0.47", "3")))     # the ts-8 state, stamped 5
    res, _ = _g10(tmp_path, msgs, [(1001.5, 1001.6, UP, 1, [lagging])])
    r = res["per_poll"]["1"]["pm"]
    assert r["class"] == "mismatch" and res["result"] is False
    assert r["diagnostic_equal_at_later_ts"][0]["ms_after_rest_ts"] == 3
    assert res["mismatches_equal_to_a_state_up_to_50ms_after_the_rest_ts"] == 1


def test_a_failing_registry_never_bypasses_the_raw_shutdown(tmp_path):                       # QMS #104 P1
    def boom(*a, **k):
        raise OSError(28, "synthetic registry write failure")
    with patch.object(rmo.MarketRegistry, "close_session", boom):
        rec, code, smf = _short_run(tmp_path / "reg")
    st = smf["final_sink_status"]
    assert code == 3 and smf["clean"] is False and "registry" in smf["cleanup_errors"]
    assert st["state"] == "closed" and not st["writer_alive"] and not st["compressor_alive"]
    assert st["qsize"] == 0 and st["pending"] == 0 and all(a["closes"] for a in st["accounting"].values())
    stop = [json.loads(e["p"]) for e in stream(rec.raw, "ctrl")
            if json.loads(e["p"]).get("event") == "producer_stop_timeout"]
    assert stop and stop[0]["stopped"]["registry"] is False and stop[0]["stopped"]["producers"] is True
    errs = []                                                       # a side-ledger failure at RUNTIME is recorded,
    mgr = SimpleNamespace(raw=SimpleNamespace(put=lambda *a, **k: errs.append(a)))     # never raised into the loop
    V4.RollingManager._side(mgr, "registry.register", boom)
    assert errs and errs[0][4]["event"] == "side_ledger_error" and "synthetic" in errs[0][4]["error"]


def test_retry_after_forms_and_safe_failures():                                              # QMS #104 P4
    import email.utils as eu
    now = 1_800_000_000.0
    assert bp.parse_retry_after("600", now) == 600.0 and bp.parse_retry_after(" 7 ", now) == 7.0
    assert abs(bp.parse_retry_after(eu.formatdate(now + 120, usegmt=True), now) - 120.0) < 1e-6
    assert bp.parse_retry_after(eu.formatdate(now - 50, usegmt=True), now) == 0.0
    for bad in ("inf", "nan", "-5", "soon", "", None):
        assert bp.parse_retry_after(bad, now) is None


def test_poller_honours_a_long_retry_after_and_survives_garbage(tmp_path):                  # QMS #104 P4
    import email.utils as eu
    date = eu.formatdate(time.time() + 600, usegmt=True)
    calls = Counter()

    def getter(url, timeout):
        a = url.split("=")[1]
        calls[a] += 1
        if a == UP:
            return _obs(status=429, body="slow", headers={"retry-after": date})
        if calls[a] == 1:
            return _obs(status=503, body="x", headers={"retry-after": "inf"})
        return _obs(body=_book_body(asset=a))
    p, put = _poller(getter, period_s=60.0, cutoff_s=5.0)
    p.start()
    p.register(_mkt_soon())
    time.sleep(0.6)
    assert p.stop()
    term = {t["asset"]: t for t in put.polls("terminal")}
    assert term[UP]["state"] == "failed" and term[UP]["attempts"] == 1 and calls[UP] == 1   # no early retry
    assert term[DN]["state"] == "completed" and term[DN]["attempts"] == 2                   # garbage ignored, retried
    assert put.polls("retry_after_unparsed") and all(th.is_alive() is False for th in p._threads)


def test_ws_server_delay_is_honoured_in_full_and_only_event_data_is_healthy(tmp_path):      # QMS #104 P4
    feed = V4.MarketBookFeed(mkt=MKT, log=lambda r: None, depth_n=15, text_ping_s=10, adaptive_reconnect=True)
    waits = []
    feed._wake = SimpleNamespace(wait=lambda d: waits.append(d), set=lambda: None, clear=lambda: None)
    feed._on_error(None, SimpleNamespace(resp_headers={"retry-after": "600"}, status_code=429))
    feed._reconnect_wait()
    assert waits == [600.0]                                         # no downward cap; stop() sets _wake
    feed._epoch_open_m, feed._epoch_data_m = time.monotonic(), None
    feed._on_message(None, "not json at all")
    assert feed._epoch_data_m is None                               # garbage never makes a connection healthy
    feed._on_message(None, 'not JSON "event_type"')                 # QMS #104r2 N1: a substring is not an event
    assert feed._epoch_data_m is None
    feed._on_message(None, json.dumps({"event_type": "best_bid_ask", "asset_id": UP}))
    assert feed._epoch_data_m is not None


def test_http_get_raw_short_encoded_body_is_incomplete(tmp_path):                           # QMS #104 P4
    import http.server

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", "10")
            self.end_headers()
            self.wfile.write(b"\x1f\x8b\x08")
            self.wfile.flush()
            self.connection.shutdown(2)

        def log_message(self, *a):
            pass
    srv = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    o = bp.http_get_raw(f"http://127.0.0.1:{srv.server_address[1]}/x", 5)
    srv.shutdown()
    assert o["complete"] is False and o["body_len"] == 3 and o["error_type"] == "ContentLengthMismatch"


def test_g6_checks_heartbeat_cadence_not_only_counts(tmp_path):                             # QMS #104 P6
    burst = [(1000.0 + i * 0.01, 1_000_000_000 + i * 10_000_000) for i in range(11)]    # 11 PINGs in 0.1 s
    res = _packet(tmp_path, "burst", heartbeat={"pings": burst, "close": (1120.0, 121_000_000_000)})
    hb = res["gates"]["G6_feeds"]["text_heartbeat"]
    row = hb["epochs"]["PM:synthetic"][0]
    assert res["gates"]["G6_feeds"]["result"] == "FAIL" and not hb["ok"]
    assert any("no PING in the last" in p for p in row["problems"]) and row["text_pings"] == 11
    steady = [(999.0 + 5 + 10 * i, 999_000_000 + (5 + 10 * i) * 1_000_000_000) for i in range(12)]
    res = _packet(tmp_path, "steady", heartbeat={"pings": steady, "close": (1120.0, 121_000_000_000)})
    hb = res["gates"]["G6_feeds"]["text_heartbeat"]
    assert hb["ok"] and hb["epochs"]["PM:synthetic"][0]["max_gap_s"] == 10.0
    assert hb["epochs"]["PM:synthetic"][0]["first_s"] == 5.0 and hb["epochs"]["PM:synthetic"][0]["tolerance_s"] == 1.0


def _one_shot_ws_server(send_frames):
    """A real local WebSocket server (latency_harness's frame code): accept one client, wait for its subscription,
    run send_frames(conn), keep the socket open briefly, then close."""
    import base64 as _b64
    import socket as _so
    import latency_harness as lh
    srv = _so.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)

    def run():
        s, _ = srv.accept()
        req = b""
        while b"\r\n\r\n" not in req:
            req += s.recv(4096)
        key = next(x.split(b":", 1)[1].strip() for x in req.split(b"\r\n") if x.lower().startswith(b"sec-websocket-key"))
        acc = _b64.b64encode(hashlib.sha1(key + lh.GUID.encode()).digest())
        s.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  b"Sec-WebSocket-Accept: " + acc + b"\r\n\r\n")
        c = lh._Conn(s)
        threading.Thread(target=c.reader, daemon=True).start()
        c.subscribed.wait(5)
        send_frames(c)
        time.sleep(1.5)
        srv.close()
    threading.Thread(target=run, daemon=True).start()
    return srv.getsockname()[1]


def test_codec_receive_path_preserves_opcode_fragments_and_invalid_text_on_a_real_socket(tmp_path):  # QMS #104 P3
    import latency_harness as lh
    body = json.dumps([{"event_type": "book", "asset_id": UP, "market": CID, "timestamp": "1",
                        "bids": [{"price": "0.49", "size": "1"}], "asks": [{"price": "0.51", "size": "1"}]}]).encode()

    def hdr(op, fin, n):
        b0 = (0x80 if fin else 0) | op
        return bytes([b0, n]) if n < 126 else bytes([b0, 126]) + n.to_bytes(2, "big")

    def frames(c):
        c.send(body, 1)                                                 # TEXT
        c.send(body, 2)                                                 # BINARY, identical octets
        half = len(body) // 2
        with c.lock:                                                    # TEXT in two fragments
            c.sock.sendall(hdr(1, False, half) + body[:half] + hdr(0, True, len(body) - half) + body[half:])
        c.send(b"\xff\xfe", 1)                                          # invalid TEXT
    results = {}
    for mode in ("codec", "library"):
        port = _one_shot_ws_server(frames)
        sink = rc.RawSink(tmp_path / mode, "p3", "b", flush_s=0.01)
        rows = []
        feed = V4.MarketBookFeed(mkt=MKT, log=rows.append, depth_n=15, raw=sink, codec_utf8=(mode == "codec"),
                                 adaptive_reconnect=True)
        feed.url = f"ws://127.0.0.1:{port}"
        feed.start(timeout=5.0)
        until(lambda: sum(1 for x in [feed.events] if x) and feed.events >= 3, timeout=5.0)
        time.sleep(0.5)
        assert feed.stop(timeout=10.0)
        sink.close()
        envs = [e for e in stream(sink, "pm")]
        results[mode] = {"msgs": [(e["pt"], raw_capture_payload(e)) for e in envs if e["k"] == "msg"],
                         "errors": [json.loads(e["p"]) for e in envs if e["k"] == "error"],
                         "rows": [r for r in rows if r.get("src") == "PM_BOOK"], "pf": all("pf" in e for e in envs if e["k"] == "msg")}
    c = results["codec"]
    assert [pt for pt, _ in c["msgs"]] == ["text", "b64", "text", "b64"] and c["pf"]
    assert c["msgs"][0][1] == body and c["msgs"][1][1] == body and c["msgs"][2][1] == body and c["msgs"][3][1] == b"\xff\xfe"
    assert any(e.get("where") == "invalid_utf8_text" for e in c["errors"]) and len(c["rows"]) == 3
    lib = results["library"]                                            # v3 library path: same first three, and the
    assert [pt for pt, _ in lib["msgs"]][:3] == ["text", "b64", "text"] and len(lib["rows"]) == 3   # invalid frame
    assert not any(m == b"\xff\xfe" for _, m in lib["msgs"])            # is lost (library closes the connection)


def raw_capture_payload(e):
    p = rc.decode_payload(e)
    return p if isinstance(p, bytes) else p.encode("utf-8")


def test_scanner_streams_large_tar_members_and_nested_tars(tmp_path):                      # QMS #104 ruling 7
    import base64
    import tarfile
    import rv4_tools as rt
    secret = "DUMMY+/stream==secret"
    pad = "".join(json.dumps({"v": "raw1", "pt": "text", "p": f"public {i}"}) + "\n" for i in range(50))
    leak = json.dumps({"v": "raw1", "pt": "b64", "p": base64.b64encode(json.dumps({"x": secret}).encode()).decode()})

    def tgz(members: dict) -> bytes:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as t:
            for name, data in members.items():
                ti = tarfile.TarInfo(name)
                ti.size = len(data)
                t.addfile(ti, io.BytesIO(data))
        return buf.getvalue()
    inner = tgz({"raw/pm_1.jsonl.gz": gzip.compress((pad + leak + "\n" + pad).encode())})
    (tmp_path / "evidence.tgz").write_bytes(tgz({"clean.txt": pad.encode(), "nested.tgz": inner}))
    sc = rt.Scanner([secret], whole_limit=64, line_limit=4096)        # every member above the limit: streamed
    sc.scan_path(str(tmp_path / "evidence.tgz"))
    res, code = sc.result()
    assert code == 1 and res["hit_paths"] == [f"{tmp_path / 'evidence.tgz'}!nested.tgz!raw/pm_1.jsonl.gz"]
    clean = rt.Scanner([secret], whole_limit=64, line_limit=4096)
    (tmp_path / "c.tgz").write_bytes(tgz({"a.jsonl.gz": gzip.compress(pad.encode())}))
    clean.scan_path(str(tmp_path / "c.tgz"))
    assert clean.result()[1] == 0 and clean.files == 2


def test_health_monitors_the_stopped_recorder_baseline_and_live_processes(tmp_path, capsys):  # QMS #104 H1
    import rv4_tools as rt
    assert rt.baseline_problems({"trades_sidecar.service": "active"}, {"recorder_v2.service": "inactive"},
                                {123: "999"}, {123: "999"}) == []
    assert rt.baseline_problems({}, {"recorder_v2.service": "active"}, {}, {}) == [
        "recorder_v2.service is active, expected to stay stopped (inactive)"]
    for unknown in ("unknown", "failed", ""):                       # QMS #104r2 F5: uncertainty is not "stopped"
        assert rt.baseline_problems({}, {"recorder_v2.service": unknown}, {}, {})
    assert rt.baseline_problems({"trades_sidecar.service": "failed"}, {}, {}, {})[0].endswith("expected active")
    assert rt.baseline_problems({}, {}, {7: None}, {7: "1"}) == ["process 7 vanished"]
    assert rt.baseline_problems({}, {}, {7: "2"}, {7: "1"}) == ["process 7 was replaced (start time changed)"]
    states = {"recorder_v2.service": "inactive", "trades_sidecar.service": "active"}
    with patch.object(rt, "_unit_active", lambda u: states[u]), patch.object(rt, "_start_time", lambda p: "55"):
        code = rt.main(["health", "--duration", "0", "--expect-inactive", "recorder_v2.service",
                        "--expect-active", "trades_sidecar.service", "--expect-pid", "4242",
                        "--watch-dir", str(tmp_path), "--min-free-gb", "0", "--min-mem-mb", "0"])
    assert code == 0 and json.loads(capsys.readouterr().out)["result"] == "OK"     # stopped recorder is healthy
    stops = []
    with patch.object(rt, "_unit_active", lambda u: "failed"), patch.object(rt, "_start_time", lambda p: "55"), \
            patch.object(rt.subprocess, "run", lambda *a, **k: stops.append(a[0])):
        code = rt.main(["health", "--duration", "0", "--expect-active", "trades_sidecar.service",
                        "--stop-unit", "rv4-smoke", "--watch-dir", str(tmp_path), "--min-free-gb", "0"])
    assert code == 1 and stops == [["systemctl", "stop", "rv4-smoke"]]          # only the private unit is stopped


def test_health_watch_ends_with_the_private_unit(tmp_path, capsys):                        # QMS #104 H3
    import rv4_tools as rt
    seq = iter([True, True, False])                           # running, running, then main process ended
    with patch.object(rt, "_unit_active", lambda u: "active"), patch.object(rt, "_unit_running", lambda u: next(seq)), \
            patch.object(rt.time, "sleep", lambda s: None):
        code = rt.main(["health", "--duration", "3600", "--interval", "1", "--grace", "0", "--until-done", "rv4-a5",
                        "--expect-active", "trades_sidecar.service", "--watch-dir", str(tmp_path),
                        "--min-free-gb", "0", "--min-mem-mb", "0"])
    r = json.loads(capsys.readouterr().out)
    assert code == 0 and r["result"] == "OK" and r["ended"] == "unit_done"
    stops = []
    with patch.object(rt, "_unit_active", lambda u: "failed"), patch.object(rt, "_unit_running", lambda u: False), \
            patch.object(rt.subprocess, "run", lambda *a, **k: stops.append(a[0])):
        code = rt.main(["health", "--duration", "3600", "--grace", "0", "--until-done", "rv4-a5",
                        "--stop-unit", "rv4-a5", "--expect-active", "trades_sidecar.service",
                        "--watch-dir", str(tmp_path), "--min-free-gb", "0"])
    r = json.loads(capsys.readouterr().out)
    assert code == 1 and r["ended"] == "breach" and stops == [["systemctl", "stop", "rv4-a5"]]   # a breach still wins


def test_unit_running_reads_substate_not_activestate():                                     # QMS #104 H3
    import rv4_tools as rt
    from types import SimpleNamespace
    for out, want in (("ActiveState=active\nSubState=running\n", True), ("ActiveState=active\nSubState=exited\n", False),
                      ("ActiveState=failed\nSubState=failed\n", False), ("ActiveState=inactive\nSubState=dead\n", False)):
        with patch.object(rt.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=out, returncode=0)):
            assert rt._unit_running("rv4-smoke") is want
    for out, rc in (("", 1), ("ActiveState=active\n", 0), ("ActiveState=inactive\nSubState=dead\n", 1)):  # #104r2 F5
        with patch.object(rt.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=out, returncode=rc)):
            assert rt._unit_running("rv4-smoke") is None                # a failed query is unknown, not "ended"


def test_health_never_turns_a_failed_unit_query_into_a_finished_run(tmp_path, capsys):      # QMS #104r2 F5
    import rv4_tools as rt
    with patch.object(rt, "_unit_active", lambda u: "active"), patch.object(rt, "_unit_running", lambda u: None), \
            patch.object(rt.time, "sleep", lambda s: None):
        code = rt.main(["health", "--duration", "0.2", "--interval", "0.01", "--grace", "0", "--until-done", "rv4-a5",
                        "--expect-active", "trades_sidecar.service", "--watch-dir", str(tmp_path),
                        "--min-free-gb", "0", "--min-mem-mb", "0"])
    r = json.loads(capsys.readouterr().out)
    assert code == 2 and r["result"] == "INCONCLUSIVE" and r["ended"] == "duration" and r["unit_query_errors"] >= 1
    seq = iter([None, None, False])                                     # transient errors, then a positive end
    with patch.object(rt, "_unit_active", lambda u: "active"), patch.object(rt, "_unit_running", lambda u: next(seq)), \
            patch.object(rt.time, "sleep", lambda s: None):
        code = rt.main(["health", "--duration", "3600", "--interval", "1", "--grace", "0", "--until-done", "rv4-a5",
                        "--expect-active", "trades_sidecar.service", "--watch-dir", str(tmp_path),
                        "--min-free-gb", "0", "--min-mem-mb", "0"])
    r = json.loads(capsys.readouterr().out)
    assert code == 0 and r["ended"] == "unit_done" and r["unit_query_errors"] == 2


def test_unit_info_fails_closed(tmp_path):                                                  # QMS #104 H1
    import rv4_tools as rt
    good = {"_rc": 0, "LoadState": "loaded", "Id": "x.service",
            "ExecStart": "{ path=/usr/bin/python3 ; argv[]=/usr/bin/python3 /opt/rec/recorder.py --depth-n 15 ; }"}
    info = rt.sanitise_unit(good, [])
    assert rt.unit_info_problems(good, [], info) == []
    missing = {"_rc": 0, "LoadState": "not-found"}
    assert any("not loaded" in p for p in rt.unit_info_problems(missing, [], rt.sanitise_unit(missing, [])))
    assert any("unreadable" in p for p in rt.unit_info_problems(good, ["/etc/x.env"], info))
    broken = {**good, "ExecStart": "garbage"}
    assert any("not parseable" in p for p in rt.unit_info_problems(broken, [], rt.sanitise_unit(broken, [])))
    assert rt.unit_info_problems({**good, "_rc": 4}, [], info)[0] == "systemctl show failed"


# =========================================================================== QMS #108 A: memory lifetime
class _ThreadFeed:
    """A WS connection stand-in whose threads can be marked ended (alive_threads(), as the real PM feed)."""

    def __init__(self, name):
        self.name, self.epoch, self.connected, self._first_book_m, self.alive = name, 1, True, {}, True

    def alive_threads(self):
        return ["recv"] if self.alive else []


def _mkt_n(i, end_in):
    return {"condition_id": "0x%064x" % (i + 1), "slug": f"s{i}", "window_ts": int(time.time()),
            "end_ts": time.time() + end_in, "up_token": f"u{i}", "dn_token": f"d{i}", "span_min": 15}


def _wait(cond, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(0.02)
    return cond()


def test_poller_releases_finished_markets_only_when_nothing_can_still_use_them():   # QMS #108 A
    p, put = _poller(lambda url, timeout: _obs(body=_book_body(asset=url.split("=")[1])), period_s=60.0)
    p.start()
    feeds = {}
    for i in range(24):
        m = _mkt_n(i, end_in=0.15)
        feeds[m["condition_id"]] = f = _ThreadFeed(f"PM:{m['slug']}")
        p.register(m)
        p.attach(m["condition_id"], f)
    assert _wait(lambda: p.status()["open_polls"] == 0 and p.status()["triggers_waiting"] == 0)
    assert p.status()["markets_held"] == 24                       # not yet unregistered: nothing is released
    for cid in feeds:
        p.unregister(cid)
    time.sleep(0.2)
    assert p.status()["markets_held"] == 24                       # their connections' threads still run
    for f in feeds.values():
        f.alive = False
    assert _wait(lambda: p.status()["markets_held"] == 0)
    assert not p._series and not p._markets and p.status()["markets_released"] == 24
    starts = len(put.polls("series_start"))
    p.register(_mkt_n(0, end_in=0.15))                           # a released market is never registered twice
    assert len(put.polls("series_start")) == starts == 48
    assert p.stop() and p.closes()
    summ = [r[4] for r in put.recs if r[3] == "poll_summary"][0]
    assert summ["closes"] and summ["pending"] == 0
    ends = put.polls("series_end")
    assert len(ends) == 48 and all(e["reason"] == "unregistered" for e in ends)   # evidence unchanged by release


def test_poller_keeps_a_market_with_an_open_poll_or_a_pending_window_end():         # QMS #108 A
    gate = threading.Event()
    p, put = _poller(lambda url, timeout: (gate.wait(3), _obs(body=_book_body(asset=url.split("=")[1])))[1],
                     period_s=60.0, workers=1)
    p.start()
    a, b = _mkt_n(1, end_in=0.1), _mkt_n(2, end_in=30.0)
    for m in (a, b):
        f = _ThreadFeed("PM:" + m["slug"])
        f.alive = False
        p.register(m)
        p.attach(m["condition_id"], f)
    time.sleep(0.3)
    p.unregister(a["condition_id"])
    p.unregister(b["condition_id"])
    time.sleep(0.3)
    assert a["condition_id"] in p._markets                       # its polls wait behind the blocked worker
    assert b["condition_id"] in p._markets                       # its window_end trigger is still due
    gate.set()
    assert _wait(lambda: a["condition_id"] not in p._markets)
    assert b["condition_id"] in p._markets
    assert p.stop() and p.closes()


def test_finalised_chunk_gz_sha256_is_the_file_digest(tmp_path):                    # QMS #108 A (streamed hash)
    s = sink_at(tmp_path, chunk_max_bytes=3_000)
    for i in range(300):
        s.put("pm", "PM:x", 1, "msg", '{"i":%d,"pad":"%s"}' % (i, "x" * 40))
    st = s.close()
    mans = sorted(s.dir.glob("pm_*.manifest.json"))
    assert len(mans) > 3 and s.clean(st)
    for mp in mans:
        m = json.loads(mp.read_text())
        assert m["gz_sha256"] == hashlib.sha256((s.dir / m["gz"]).read_bytes()).hexdigest()


def test_a_server_close_frame_handed_to_on_error_is_recorded_with_its_code(tmp_path):
    """websocket-client 1.9.0 passes the server's CLOSE frame (opcode 8) to on_error, and on_close then gets no code
    (QMS #149): the frame's status code and reason are recorded; other errors are recorded as before."""
    s = sink_at(tmp_path)
    feed = V4.MarketBookFeed(mkt=MKT, log=lambda r: None, depth_n=15, raw=s, text_ping_s=10, adaptive_reconnect=True)
    feed._on_error(None, SimpleNamespace(opcode=8, data=(1001).to_bytes(2, "big") + "going away".encode()))
    assert feed._last_close["close_code"] == 1001 and feed._last_close["close_reason"] == "going away"
    feed._on_error(None, SimpleNamespace(opcode=8, data=b""))                       # a close frame without a code
    feed._on_error(None, RuntimeError("boom"))
    assert feed._last_close["error"] == "RuntimeError" and "close_code" not in feed._last_close
    s.close()
    errs = [json.loads(e["p"]) for e in stream(s, "pm") if e["k"] == "error"]
    assert errs[0] == {"err": "server_close", "opcode": 8, "close_code": 1001, "close_reason": "going away",
                       "close_data_len": 12}
    assert errs[1]["err"] == "server_close" and errs[1]["close_code"] is None and errs[1]["close_data_len"] == 0
    assert errs[2] == {"err": "RuntimeError('boom')"}


# ---- QMS #159: raw_replay.ordinal_gaps / loss_intervals, the lean enumeration against the original
def _old_loss_intervals(session_dir, stream="pm", streams=None):
    """A verbatim copy of loss_intervals before QMS #159 (the set enumeration), the reference for equivalence."""
    recs = [(e, rec) for e, rec in rr._status_records(session_dir, streams) if rec.get("event") in rr.LOSS_EVENTS]
    declared = [rr.loss_interval(rec, e["t"]) for e, rec in recs if rr.is_pm_loss(rec, stream)]
    seen = set()
    for s in rc.STREAMS:
        seen.update(e["o"] for e in (streams[s] if streams is not None else rr.iter_envelopes(session_dir, s)))
    gaps, prev, missing = [], 0, 0
    for o in sorted(seen):
        if o > prev + 1:
            gaps.append((prev + 1, o - 1))
            missing += o - 1 - prev
        prev = o
    all_bounded = [(rec["first_o"], rec["last_o"]) for _, rec in recs if rec.get("first_o") is not None]
    pm_bounded = [(x["first_o"], x["last_o"]) for x in declared if x.get("first_o") is not None]
    counts_close = missing == sum(int(rec.get("count") or 0) for _, rec in recs)
    covered = all_bounded if counts_close else pm_bounded
    out = list(declared)
    for a, b in gaps:
        if any(lo <= a and b <= hi for lo, hi in covered):
            continue
        out.append({"first_o": a, "last_o": b, "first_t": None, "last_t": None, "why": "undeclared_ordinal_gap"})
    return out


def _streams_from(ords: dict, losses=()):
    """{stream: [envelopes]} with the given ordinals (other streams empty) and ctrl loss records."""
    out = {s: [{"o": o, "t": float(o), "k": "msg", "p": "{}"} for o in ords.get(s, [])] for s in rc.STREAMS}
    for k, rec in enumerate(losses):
        out["ctrl"].append({"o": 10_000 + k, "t": 1.0, "k": "status", "p": json.dumps(rec)})
    out["ctrl"].sort(key=lambda e: e["o"])
    return out


def test_ordinal_gaps_lean_equals_the_set_enumeration_on_random_streams():
    import random
    rnd = random.Random(159)
    for _ in range(300):
        pool = sorted(rnd.sample(range(1, 400), rnd.randint(0, 120)))
        ords = {s: [] for s in rc.STREAMS}
        for o in pool:
            ords[rnd.choice(rc.STREAMS)].append(o)
            if rnd.random() < 0.05:                                      # a repeat in another stream
                ords[rnd.choice(rc.STREAMS)].append(o)
        for s in ords:
            ords[s].sort()
        st = _streams_from(ords)
        assert rr.ordinal_gaps(None, st) == rr._gaps_legacy([st[s] for s in rc.STREAMS])


def test_ordinal_gaps_edge_cases():
    empty = _streams_from({})
    assert rr.ordinal_gaps(None, empty) == ([], 0)                          # no ordinal: no gap at all
    st = _streams_from({"pm": [5, 6, 9], "ctrl": [7], "spot": [6, 6, 12]})
    assert rr.ordinal_gaps(None, st) == ([(1, 4), (8, 8), (10, 11)], 7)       # the leading gap, no trailing gap


def test_a_late_decrease_restarts_every_source_on_the_original_enumeration():
    st = _streams_from({"pm": [1, 2, 30, 4], "spot": [3, 40]})              # pm decreases after provisional gaps
    legacy = rr._gaps_legacy([st[s] for s in rc.STREAMS])
    assert rr.ordinal_gaps(None, st) == legacy == ([(5, 29), (31, 39)], 34)


def test_one_shot_sources_take_the_original_enumeration():
    base = _streams_from({"pm": [2, 3], "spot": [5]})
    reads = {"n": 0}

    def once(xs):
        for x in xs:
            reads["n"] += 1
            yield x
    st = {s: once(v) for s, v in base.items()}
    assert rr.ordinal_gaps(None, st) == ([(1, 1), (4, 4)], 2) and reads["n"] == 3   # read exactly once


def test_loss_intervals_identical_for_pm_and_pmb_with_declared_losses():
    ords = {"pm": [1, 2, 3, 8, 9, 20], "pmb": [4, 5, 21, 22], "spot": [6, 30]}
    cases = [
        [],                                                                         # every gap undeclared
        [{"event": "overflow_invalid_interval", "stream": "pm", "first_o": 7, "last_o": 7, "count": 1}],
        [{"event": "overflow_invalid_interval", "stream": "spot", "first_o": 10, "last_o": 19, "count": 10}],
        [{"event": "write_failure_invalid_interval", "stream": "pmb", "first_o": 23, "last_o": 29, "count": 7},
         {"event": "overflow_invalid_interval", "dropped_by_stream": {"pm": 3}, "first_o": 10, "last_o": 19,
          "count": 10}],
        [{"event": "overflow_invalid_interval", "stream": "pm", "first_o": 7, "last_o": 7, "count": 99}],   # counts off
    ]
    for losses in cases:
        st = _streams_from(ords, losses)
        for stream in ("pm", "pmb"):
            assert rr.loss_intervals(None, stream, st) == _old_loss_intervals(None, stream, st), (losses, stream)


# ---- m5 instance (2026-11-16): a market-only second process for the BTC Up/Down 5-minute markets
def _m5_args(tmp_path, *extra):
    return V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--raw-dir", str(tmp_path / "raw"),
                                            "--raw-namespace", "m5", "--span-min", "5", "--no-spot",
                                            "--no-binance-trades", "--no-legacy-log", "--duration-s", "0.3", *extra])


def test_the_defaults_keep_the_main_recorder_unchanged(tmp_path):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--raw-dir", str(tmp_path / "raw")])
    assert args.spot is True and args.legacy_log is True and args.span_min == 15
    rec = V4.Recorder(args)
    assert isinstance(rec.bin, V4.BinanceFeed) and isinstance(rec.cb, V4.CoinbaseFeed)
    assert isinstance(rec.evlog, V4.EventLog) and rec.evlog.current_path().parent == tmp_path / "legacy"
    rec.raw.close()
    rec.evlog.close()


def test_m5_instance_runs_without_spot_trades_reference_or_legacy_log(tmp_path):
    with patch.dict(os.environ, {}, clear=True):                      # the m5 unit has no credentials file
        rec = V4.Recorder(_m5_args(tmp_path))
    assert rec.bin is None and rec.cb is None and rec.trades is None and rec.ref is None
    assert rec.latest_spot() is None and rec.mgr.span_min == 5
    with patch.object(V4.WsFeed, "start", return_value=True), \
            patch.object(V4.RollingManager, "tick", return_value=None), \
            patch.object(V4, "_ntp_status", return_value={}), patch.dict(os.environ, {}, clear=True):
        code = rec.run()
    smf = json.loads((rec.raw.dir / "session_manifest.json").read_text())
    assert code == 0 and smf["clean"] is True
    assert rec.raw.dir.parent.name == "m5" and rec.raw.dir.name.startswith("session_")
    assert smf["args"]["span_min"] == 5 and smf["args"]["spot"] is False and smf["args"]["legacy_log"] is False
    assert not (tmp_path / "legacy").exists()                         # nothing written outside the raw tree
    events = {json.loads(e["p"]).get("event") for e in stream(rec.raw, "ctrl")}
    assert {"spot_feeds_disabled", "legacy_log_disabled", "reference_feed_disabled"} <= events
    assert not any(e["st"] == "spot" for e in rr.iter_envelopes(rec.raw.dir, "spot"))


def test_no_legacy_log_without_raw_capture_is_refused(tmp_path):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "legacy"), "--no-legacy-log"])
    with pytest.raises(RuntimeError, match="needs --raw-dir"):
        V4.Recorder(args)
    assert V4.main(["--out-dir", str(tmp_path / "legacy"), "--no-legacy-log"]) == 2
    assert not (tmp_path / "legacy").exists()


def test_drop_test_skips_spot_feeds_that_are_off():
    tree = ast.parse((HERE / "recorder_v4_proposed.py").read_text(encoding="utf-8"))
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.If)
                and any(isinstance(t, ast.Name) and t.id == "drop_done" for t in ast.walk(n.test)))
    called = []
    f = lambda name: SimpleNamespace(force_reconnect=lambda reason: called.append(name))  # noqa: E731
    me = SimpleNamespace(log=lambda r: None, bin=None, cb=None, trades=None, ref=None,
                         mgr=SimpleNamespace(feeds={"cid": f("PM")}, backups={}))
    ns = {"self": me, "a": SimpleNamespace(drop_test_s=1), "drop_done": False, "now": 2, "anchor_wall": 0}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[node], type_ignores=[])), "drop", "exec"), ns)
    assert called == ["PM"]


def test_m5_discovery_uses_the_5m_slug_on_5_minute_boundaries_and_names_the_feed():
    seen = []
    now = 1794783123.0                                                # inside the 22:50 UTC window of 2026-11-15
    w = 1794783000

    class Resp:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return self.body

    def fake_urlopen(req, timeout=None):
        url = req.full_url
        seen.append(url)
        slug = url.split("slug=")[1]
        ts = int(slug.rsplit("-", 1)[1])
        ev = [{"markets": [{"question": "Bitcoin Up or Down - November 15, 5:50PM-5:55PM ET", "closed": False,
                            "acceptingOrders": True, "conditionId": f"0x{ts:x}", "clobTokenIds": json.dumps(["1", "2"]),
                            "endDate": None}]}]
        return Resp(json.dumps(ev).encode())

    with patch("urllib.request.urlopen", fake_urlopen), patch.object(V4.time, "time", return_value=now):
        m = V4.discover_active_market("btc", None, 5)
    slugs = [u.split("slug=")[1] for u in seen]
    assert slugs == [f"btc-updown-5m-{w + 300 * k}" for k in range(6)]
    assert m["slug"] == f"btc-updown-5m-{w}" and m["window_ts"] == w and m["end_ts"] == w + 300 and m["span_min"] == 5
    feed = V4.MarketBookFeed(mkt={**m, "up_token": "1", "dn_token": "2"}, log=lambda r: None, depth_n=999)
    assert feed.name == f"PM:btc-updown-5m-{w}" and not feed.name.startswith("PM:btc-updown-15m-")
