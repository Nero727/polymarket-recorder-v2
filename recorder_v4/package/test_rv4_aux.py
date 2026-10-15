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


def aux_run(tmp_path, extra=(), stop=None, setup=None):
    args = V4.build_argparser().parse_args(["--out-dir", str(tmp_path / "unused"), "--raw-dir", str(tmp_path / "raw"),
                                            "--raw-namespace", "second", "--duration-s", "0.3", "--book-poll-s", "0",
                                            *extra])
    rec = AUX.AuxRecorder(args)
    if setup is not None:
        setup(rec)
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
    assert smf["aux"]["role"] == "aux" and smf["aux"]["stage"] == 2
    assert smf["aux"]["components"] == {"binance_trades": True, "pm": False, "pm_backup": False, "spot": False,
                                        "meta": False,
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


def fake_market(now=None, ended=False):
    now = time.time() if now is None else now
    wts = int(now // 900 * 900) - (3600 if ended else 0)
    return {"condition_id": "0xc1d" + str(wts), "slug": f"btc-updown-15m-{wts}", "window_ts": wts, "end_ts": wts + 900,
            "span_min": 15, "up_token": "111", "dn_token": "222", "question": "Bitcoin Up or Down?"}


def test_pm_backup_runs_backup_feeds_only_and_closes_clean(tmp_path):
    mkt, feeds = fake_market(), []

    def setup(rec):
        rec.mgr.discover_fn = lambda series, excl, span: mkt if excl is None else None
        real = rec.mgr._ensure

        def spy(m):
            real(m)
            feeds.extend(f for f in rec.mgr.feeds.values() if f not in feeds)
        rec.mgr._ensure = spy
    rec, code, smf, streams = aux_run(tmp_path, extra=("--pm-backup",), setup=setup)
    assert isinstance(rec.mgr, AUX.BackupOnlyManager) and code == 0 and smf["clean"] is True
    assert smf["aux"]["components"]["pm_backup"] is True and smf["aux"]["components"]["pm"] is False
    assert [type(f) for f in feeds] == [V4.PmBackupFeed] and feeds[0].name == "PMB:" + mkt["slug"]
    assert feeds[0]._raw_stream == "pmb" and rec.mgr.backups == {} and rec.mgr.meta is None and rec.mgr.poller is None
    assert not feeds[0].alive_threads()
    reg = json.loads(rec.registry.path.read_text())
    assert reg["markets"][mkt["condition_id"]]["captures"][0]["feed"] == "PMB:" + mkt["slug"]
    assert "pm" not in streams and "book" not in streams and "meta" not in streams


def test_the_backup_subscription_equals_the_main_recorders(tmp_path):
    mkt = fake_market()
    for custom in (False, True):
        main = V4.MarketBookFeed(mkt=mkt, log=lambda r: None, depth_n=999, custom_features=custom)
        backup = V4.PmBackupFeed(mkt=mkt, log=lambda r: None, raw=None, custom_features=custom)
        assert backup._subscribe_payload() == main._subscribe_payload()


def test_ended_windows_are_reaped_and_recorded(tmp_path):
    old = fake_market(ended=True)

    def setup(rec):
        rec.mgr.discover_fn = lambda series, excl, span: None
        with patch.object(V4.WsFeed, "start", return_value=True):
            rec.mgr._ensure(old)
    rec, code, smf, _ = aux_run(tmp_path, extra=("--pm-backup",), setup=setup)
    reg = json.loads(rec.registry.path.read_text())
    cap = reg["markets"][old["condition_id"]]["captures"][0]
    assert rec.mgr.feeds == {} and cap["end_reason"] == "window_reap" and code == 0 and smf["clean"] is True
