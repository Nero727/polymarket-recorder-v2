"""Tests for rv4_aux.py (recorder v4 rev 7 stage 1; DESIGN_REV7.md, QMS #117r1).  Offline: no network.

Run: python -m pytest -q test_rv4_aux.py
"""
import hashlib
import json
import sys
import time
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import recorder_v4_proposed as V4  # noqa: E402
import rv4_aux as AUX  # noqa: E402


def aux_run(tmp_path, extra=(), stop=None):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "unused"), "--raw-dir", str(tmp_path / "raw"),
                                            "--raw-namespace", "second", "--duration-s", "0.3", "--book-poll-s", "0",
                                            *extra])
    rec = AUX.AuxRecorder(args)
    patches = [patch.object(V4.WsFeed, "start", return_value=True), patch.object(V4, "_ntp_status", return_value={})]
    if stop is not None:
        patches.append(patch.object(V4.WsFeed, "stop", stop))
    for p in patches:
        p.start()
    try:
        code = rec.run()
    finally:
        for p in patches:
            p.stop()
    smf = json.loads((rec.raw.dir / "session_manifest.json").read_text())
    streams = sorted({p.name.split("_")[0] for p in rec.raw.dir.iterdir() if p.name.endswith(".jsonl.gz")})
    return rec, code, smf, streams


def ctrl_records(rec):
    import gzip
    out = []
    for p in sorted(rec.raw.dir.glob("ctrl_*.jsonl.gz")):
        for ln in gzip.open(p, "rt", encoding="utf-8"):
            e = json.loads(ln)
            out.append(json.loads(e["p"]) if e["pt"] == "json" else e["p"])
    return out


def test_aux_runs_binance_trades_only_and_closes_clean(tmp_path):
    rec, code, smf, streams = aux_run(tmp_path)
    assert code == 0 and smf["clean"] is True and smf["cleanup_errors"] == {}
    assert smf["aux"]["role"] == "aux" and smf["aux"]["stage"] == 1
    assert smf["aux"]["components"] == {"binance_trades": True, "pm": False, "spot": False, "meta": False,
                                        "outcome": False, "poller": False, "ref": False, "legacy_log": False}
    assert smf["aux"]["source_sha256"] == hashlib.sha256((HERE / "rv4_aux.py").read_bytes()).hexdigest()
    assert smf["build"] == AUX.aux_build_id() != V4._build_id()
    assert rec.raw.dir.parent.name == "second"                       # its own namespace
    assert set(streams) <= {"ctrl", "spot"}                          # no pm, pmb, book, meta, outcome, ref
    assert isinstance(rec.trades, V4.BinanceTradeFeed) and rec.poller is None and rec.ref is None


def test_aux_heartbeat_marks_the_disabled_parts(tmp_path):
    rec, code, smf, _ = aux_run(tmp_path, extra=("--raw-status-s", "0.01"))
    hb = [r for r in ctrl_records(rec) if isinstance(r, dict) and r.get("event") == "heartbeat"]
    assert hb, "no raw heartbeat"
    feeds = {f["feed"]: f for f in hb[-1]["feeds"]}
    assert feeds["OFF:BIN"]["state"] == "disabled" and feeds["OFF:CB"]["state"] == "disabled"
    assert "BIN_TRADE" in feeds and hb[-1]["book_poller"] is None


def test_aux_records_no_absent_windows(tmp_path):
    rec, code, smf, _ = aux_run(tmp_path)
    p = rec.registry.path                                            # never written when nothing is registered
    reg = json.loads(p.read_text()) if p.exists() else {}
    assert not reg.get("absent_windows") and not reg.get("markets")


def test_aux_slow_trade_stop_stays_clean(tmp_path):
    seen = []
    real = V4.WsFeed.stop

    def slow(self, timeout=2.0):
        if self.name == "BIN_TRADE":
            seen.append(timeout)
            time.sleep(2.5)
            return timeout >= 2.5
        return real(self, timeout)

    rec, code, smf, _ = aux_run(tmp_path, stop=slow)
    assert seen == [V4.STOP_FEED_S] and code == 0 and smf["clean"] is True


def test_aux_needs_a_raw_dir(tmp_path):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "u")])
    try:
        AUX.AuxRecorder(args)
    except SystemExit as e:
        assert "--raw-dir" in str(e)
    else:
        raise AssertionError("aux started without a raw dir")
