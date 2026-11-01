"""Tests of prune_rpc.py (QMS #178 D2, R3, R4): the chain check's RPC evidence is pruned locally only once
chain_recovered.py has consumed it validly and every file is md5-equal on Drive.
Run: python -m pytest -q test_prune_rpc.py
"""
import gzip
import hashlib
import json
import os
import pathlib
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import chain_recovered as CR  # noqa: E402
import prune_rpc as P  # noqa: E402
import pytest  # noqa: E402

W = 1792627200
NOW = W + 10 * 86400
EV = f"pm_chain_{W}_rpc_20261022T004012Z_4242.jsonl.gz"


def md5(p):
    return hashlib.md5(p.read_bytes()).hexdigest()


def world(tmp, consumed=True, status_override=None, age_days=8):
    chain, rec = tmp / "pm_chain", tmp / "chain_recovered"
    chain.mkdir()
    rec.mkdir()
    ev = chain / EV
    ev.write_bytes(gzip.compress(b'{"kind": "rpc"}\n', mtime=0))
    rp = chain / f"pm_chain_{W}.json"
    rp.write_text(json.dumps({"tool": "pm_chain_check.py", "window_ts": W,
                              "rpc_evidence": {"name": EV, "sha256": hashlib.sha256(ev.read_bytes()).hexdigest()},
                              "outcome": {"union": {"outcome": "NO_CERTAIN_MISS"}}}))
    t = NOW - age_days * 86400
    os.utime(rp, (t, t))
    if consumed:
        assert CR.write(chain, rec, W) == "no_certain_miss"           # the real consumer
        if status_override:
            p = rec / f"chain_recovered_{W}.jsonl"
            head = json.loads(p.read_text().splitlines()[0])
            p.write_text(json.dumps({**head, **status_override}) + "\n")
    return chain, rec


def drive(chain, rec, **broken):
    lists = {P.REMOTE_CHAIN: {p.name: md5(p) for p in chain.iterdir()},
             P.REMOTE_RECOVERED: {p.name: md5(p) for p in rec.iterdir()}}
    for where, name in broken.items():
        lists[P.REMOTE_CHAIN if where == "on_chain" else P.REMOTE_RECOVERED][name] = "0" * 32
    return lambda target: lists[target]


def prune(tmp, chain, rec, listing, **kw):
    return P.run(chain, rec, P.Ledger(tmp / "l.jsonl"), listing=listing, now=NOW, say=lambda *_: None, **kw)


def test_consumed_and_on_drive_is_pruned_with_its_record(tmp_path):
    chain, rec = world(tmp_path)
    assert prune(tmp_path, chain, rec, drive(chain, rec)) == 0
    assert not (chain / EV).exists() and (chain / f"pm_chain_{W}.json").exists()
    steps = [r["step"] for r in P.Ledger(tmp_path / "l.jsonl").lines()]
    assert steps == ["intent", "done"]
    intent = P.Ledger(tmp_path / "l.jsonl").lines()[0]
    assert intent["recovered_status"] == "no_certain_miss" and intent["drive_md5"] == intent["md5"]


@pytest.mark.parametrize("case", ["no_output", "input_failed", "other_report", "other_evidence", "young",
                                  "drive_evidence", "drive_report", "drive_recovered", "sha_mismatch"])
def test_every_unmet_condition_keeps_the_evidence(tmp_path, case):
    over = {"input_failed": {"status": "input_failed"},
            "other_report": {"inputs": {"result": {"sha256": "x"}, "evidence": None}},
            "other_evidence": None}.get(case)
    chain, rec = world(tmp_path, consumed=case != "no_output", status_override=over,
                       age_days=3 if case == "young" else 8)
    if case == "other_evidence":
        p = rec / f"chain_recovered_{W}.jsonl"
        head = json.loads(p.read_text().splitlines()[0])
        head["inputs"]["evidence"] = {"name": EV, "sha256": "f" * 64}
        p.write_text(json.dumps(head) + "\n")
    if case == "sha_mismatch":
        (chain / EV).write_bytes(b"tampered")
    broken = {"drive_evidence": {"on_chain": EV}, "drive_report": {"on_chain": f"pm_chain_{W}.json"},
              "drive_recovered": {"on_recovered": f"chain_recovered_{W}.jsonl"}}.get(case, {})
    assert prune(tmp_path, chain, rec, drive(chain, rec, **broken)) == 0
    assert (chain / EV).exists()
    assert not [r for r in P.Ledger(tmp_path / "l.jsonl").lines() if r["step"] == "intent"]


def test_a_delayed_consumer_still_gets_its_evidence_and_the_same_disposition(tmp_path):
    chain, rec = world(tmp_path, consumed=False, age_days=30)         # chain_recovered has not run for 30 days
    assert prune(tmp_path, chain, rec, drive(chain, rec)) == 0
    assert (chain / EV).exists()                                    # kept: not consumed yet
    assert CR.write(chain, rec, W) == "no_certain_miss"             # the late run reads it, as it would have at once
    assert prune(tmp_path, chain, rec, drive(chain, rec)) == 0
    assert not (chain / EV).exists()


def test_an_attempt_no_report_names_is_kept(tmp_path):
    chain, rec = world(tmp_path)
    other = chain / f"pm_chain_{W}_rpc_20261022T000000Z_1.jsonl.gz"
    other.write_bytes(b"older attempt")
    os.utime(other, (NOW - 30 * 86400,) * 2)
    prune(tmp_path, chain, rec, drive(chain, rec))
    assert other.exists() and not (chain / EV).exists()


def test_a_failed_ledger_write_deletes_nothing(tmp_path, monkeypatch):
    chain, rec = world(tmp_path)
    monkeypatch.setattr(P.Ledger, "add", lambda self, rec: (_ for _ in ()).throw(OSError("ledger")))
    with pytest.raises(OSError):
        prune(tmp_path, chain, rec, drive(chain, rec))
    assert (chain / EV).exists()


def test_an_interrupted_deletion_is_reconciled_or_redone(tmp_path, monkeypatch):
    chain, rec = world(tmp_path)
    real = pathlib.Path.unlink

    def boom(self, *a, **k):
        raise KeyboardInterrupt

    monkeypatch.setattr(pathlib.Path, "unlink", boom)
    with pytest.raises(KeyboardInterrupt):
        prune(tmp_path, chain, rec, drive(chain, rec))
    monkeypatch.setattr(pathlib.Path, "unlink", real)
    assert (chain / EV).exists() and len(P.Ledger(tmp_path / "l.jsonl").open_intents()) == 1
    listing = drive(chain, rec)
    assert prune(tmp_path, chain, rec, listing) == 0                # redone with every check
    assert not (chain / EV).exists() and P.Ledger(tmp_path / "l.jsonl").open_intents() == []
    led = P.Ledger(tmp_path / "l2.jsonl")                           # unlinked, but its done line was lost
    led.add({"step": "intent", "path": str(chain / EV)})
    P.run(chain, rec, led, listing=listing, now=NOW, say=lambda *_: None)
    assert led.open_intents() == [] and led.lines()[-1].get("reconciled") is True


def test_dry_run_and_a_busy_lock_do_nothing(tmp_path):
    chain, rec = world(tmp_path)
    assert prune(tmp_path, chain, rec, drive(chain, rec), dry=True) == 0 and (chain / EV).exists()
    lk = tmp_path / ".pm_chain.lock"
    held = P.lock(lk)
    try:
        args = [str(chain), str(rec), str(tmp_path / "l.jsonl"), str(lk)]
        assert P.main(args, listing=drive(chain, rec)) == 3 and (chain / EV).exists()
    finally:
        held.close()


def test_a_failed_directory_sync_deletes_nothing_and_dry_runs_write_nothing(tmp_path, monkeypatch):   # #178r1-5
    chain, rec = world(tmp_path)
    led = P.Ledger(tmp_path / "new" / "l.jsonl")
    assert P.run(chain, rec, led, listing=drive(chain, rec), now=NOW, dry=True, say=lambda *_: None) == 0
    assert not (tmp_path / "new").exists() and (chain / EV).exists()
    monkeypatch.setattr(P, "fsync_dir", lambda d: (_ for _ in ()).throw(OSError("dir fsync")))
    with pytest.raises(OSError):
        P.run(chain, rec, led, listing=drive(chain, rec), now=NOW, say=lambda *_: None)
    assert (chain / EV).exists()


def test_a_retry_after_a_failed_ledger_sync_deletes_nothing(tmp_path, monkeypatch):        # #178r2-1
    chain, rec = world(tmp_path)
    monkeypatch.setattr(P, "fsync_dir", lambda d: (_ for _ in ()).throw(OSError("dir fsync")))
    for _ in range(2):
        with pytest.raises(OSError):
            P.run(chain, rec, P.Ledger(tmp_path / "led" / "l.jsonl"), listing=drive(chain, rec), now=NOW,
                  say=lambda *_: None)
        assert (chain / EV).exists()
