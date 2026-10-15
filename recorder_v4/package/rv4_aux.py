"""rv4_aux.py -- recorder v4 rev 7 auxiliary capture process, stages 1-2 (DESIGN_REV7.md; QMS #117, #118, #120).

A second capture process on the box's second core, with its own raw namespace (`second`; "aux" is a reserved device
name on Windows, where the Drive copy is browsed), session and ordinals.  Stage 1: Binance trades (raw-only
BinanceTradeFeed), next to the main recorder's own copy.  Stage 2 (--pm-backup): a second, independent Polymarket
market connection per market (raw-only PmBackupFeed, stream `pmb`) through BackupOnlyManager, the main recorder's market
discovery with backup feeds only.

AuxRecorder subclasses the main Recorder, so the reviewed run loop, raw heartbeat, clock status, session manifest and
clean-shutdown accounting run unchanged.  It builds only the raw sink, the market registry of its namespace, the
Binance trade feed and (stage 2) the backup market manager; every component the main program has and aux does not run
is an inert stand-in whose stop reports success: spot BIN/CB (`OFF:BIN`, `OFF:CB`, state "disabled" in the
heartbeat), metadata, outcome ledger, REST poller, PolyBolt (no credentials in this unit), the legacy log and, without
--pm-backup, the PM market manager.  The session-stop census and the absent-window check stay with the main recorder.

The build id hashes the v4 sources plus this file; the session manifest gains `aux` = {role, stage, source sha256,
components}.

Usage:  python3 rv4_aux.py --raw-dir DIR --raw-namespace second --out-dir UNUSED [main recorder options]
"""
from __future__ import annotations

import hashlib
import json
import pathlib
import secrets
import sys
import threading
import time
from typing import Any, Optional

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import raw_capture  # noqa: E402
import recorder_v4_proposed as R  # noqa: E402
import ref_meta_outcome  # noqa: E402

AUX_STAGE = 2


class Off:
    """Inert stand-in for a component the aux process does not run (feed, metadata, ledger)."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.connected = False
        self.epoch = 0
        self.events = 0
        self.reconnects = 0
        self.state = "disabled"
        self._text_ping_s = 0.0
        self._thread = None
        self._hb_thread = None
        self.last_px = None
        self.markets: dict = {}
        self.recovery_failure = None

    def start(self, *a: Any, **k: Any) -> bool:
        return True

    def stop(self, *a: Any, **k: Any) -> bool:
        return True

    def force_reconnect(self, *a: Any, **k: Any) -> bool:
        return False

    def supervise(self, *a: Any, **k: Any) -> None:
        return None

    def last_age_s(self) -> Optional[float]:
        return None

    def payload_age_s(self) -> Optional[float]:
        return None

    def alive_threads(self) -> list:
        return []


class OffLog:
    """The aux process writes no legacy log."""

    def log(self, row: dict) -> None:
        return None

    def close(self) -> None:
        return None

    def current_path(self) -> str:
        return ""


class NoMarkets:
    """Without --pm-backup: no PM market is captured by aux.  The attributes the run loop, heartbeat and shutdown read."""

    def __init__(self, raw: Any) -> None:
        self.raw = raw
        self.feeds: dict = {}
        self.backups: dict = {}
        self.retired: list = []
        self.backup = False
        self.pm_codec_utf8 = False
        self.pm_text_ping_s = 0.0

    def tick(self) -> None:
        return None

    def emit_keepalives(self, *a: Any) -> int:
        return 0

    def snapshot(self) -> list:
        return []

    def supervise_backups(self) -> None:
        return None

    def stop_all(self) -> None:
        return None

    def _side(self, what: str, fn: Any, *args: Any) -> None:     # same contract as RollingManager._side
        try:
            fn(*args)
        except Exception as e:  # noqa: BLE001
            if self.raw is not None:
                self.raw.put("ctrl", "recorder", 0, "status", {"event": "side_ledger_error", "what": what,
                                                               "error": type(e).__name__ + ": " + str(e)[:200]})


class BackupOnlyManager(R.RollingManager):
    """Stage 2 (--pm-backup): the main recorder's market discovery, prefetch, window reaping and staleness supervision,
    unchanged, but each market gets ONLY the raw-only PmBackupFeed (stream `pmb`, feed `PMB:<slug>`), with the same
    subscription as the main recorder's MarketBookFeed so its messages can be byte-identical to main's.  No metadata,
    outcome ledger, REST poller or legacy keepalive; the aux market registry records the pmb captures."""

    def __init__(self, *, raw: Any, registry: Any, raw_log: Any, args: Any) -> None:
        super().__init__(log=raw_log, depth_n=args.depth_n, span_min=args.span_min, series=args.series,
                         staleness_s=args.staleness_s, prefetch_lead_s=args.prefetch_lead_s, linger_s=args.linger_s,
                         spot_fn=lambda: None, raw=raw, custom_features=args.pm_custom_features, registry=registry,
                         raw_log=raw_log, pm_text_ping_s=args.pm_text_ping_s,
                         pm_adaptive=(args.pm_reconnect == "adaptive"), pm_codec_utf8=(args.pm_utf8_check == "codec"))

    def _ensure(self, mkt: dict) -> None:
        cid = mkt["condition_id"]
        if cid in self.feeds:
            return
        feed = R.PmBackupFeed(mkt=mkt, log=self.raw_log, raw=self.raw, custom_features=self.custom_features,
                              text_ping_s=self.pm_text_ping_s, adaptive_reconnect=self.pm_adaptive,
                              codec_utf8=self.pm_codec_utf8)
        feed.trade_stats = {}                                     # read by the reap row and the snapshot
        self._side("registry.register", self.registry.register, mkt, feed.name)
        ok = feed.start(timeout=10.0)
        self.feeds[cid] = feed
        self.log({"t": time.time(), "ev": "feed_start", "feed": feed.name, "cid": cid, "slug": mkt["slug"],
                  "window_ts": mkt["window_ts"], "end_ts": mkt["end_ts"], "connected": ok})

    def emit_keepalives(self, *a: Any) -> int:                   # raw only: no legacy book keepalive rows
        return 0


def aux_build_id() -> str:
    h = hashlib.sha256(R._build_id().encode())
    h.update((HERE / "rv4_aux.py").read_bytes())
    return h.hexdigest()


class AuxRecorder(R.Recorder):
    def __init__(self, args: Any) -> None:                        # deliberately NOT super().__init__ (see module doc)
        if not args.raw_dir:
            raise SystemExit("rv4_aux.py needs --raw-dir")
        self.args = args
        self.session_id = str(int(time.time()))
        self.evlog = OffLog()
        self.log = self.evlog.log
        self.build = aux_build_id()
        self.raw_clean: Optional[bool] = None
        self.raw_session = f"{self.session_id}_{secrets.token_hex(4)}"
        self.raw = raw_capture.RawSink(args.raw_dir, self.raw_session, self.build,
                                       namespace=args.raw_namespace, queue_max=args.raw_queue_max)
        self.registry = ref_meta_outcome.MarketRegistry(
            pathlib.Path(args.raw_dir) / args.raw_namespace / "market_registry.json", self.raw_session)
        self.meta = Off("meta")
        self.ledger = Off("ledger")
        self.poller = None
        self.ref = None
        self.trades = R.BinanceTradeFeed(log=self._raw_lifecycle_log, raw=self.raw) if args.binance_trades else None
        self.bin = Off("OFF:BIN")
        self.cb = Off("OFF:CB")
        self.mgr = (BackupOnlyManager(raw=self.raw, registry=self.registry, raw_log=self._raw_lifecycle_log, args=args)
                    if args.pm_backup else NoMarkets(self.raw))
        self.mgr5 = None
        self._drop_plan = R._parse_drop_plan(args.drop_plan)
        self._absent_checked: set = set()
        self._stop = threading.Event()

    def _registry_census(self, anchor_wall: float) -> None:      # aux captures no market: nothing is absent
        return None

    def _note_absent_window(self, now: float, anchor_wall: float) -> None:
        return None

    def _raw_session_manifest(self, anchor_wall: Optional[float], anchor_mono_ns: Optional[int],
                              final_status: Optional[dict] = None, cleanup_errors: Optional[dict] = None) -> None:
        super()._raw_session_manifest(anchor_wall, anchor_mono_ns, final_status, cleanup_errors)
        path = self.raw.dir / "session_manifest.json"
        man = json.loads(path.read_text(encoding="utf-8"))
        if "aux" not in man:
            man["aux"] = {"role": "aux", "stage": AUX_STAGE,
                          "source_sha256": hashlib.sha256((HERE / "rv4_aux.py").read_bytes()).hexdigest(),
                          "components": {"binance_trades": self.trades is not None, "pm": False,
                                         "pm_backup": isinstance(self.mgr, BackupOnlyManager), "spot": False,
                                         "meta": False, "outcome": False, "poller": False, "ref": False,
                                         "legacy_log": False}}
            raw_capture.atomic_replace_json(path, man)


def main(argv: Optional[list] = None) -> int:
    args = R.build_argparser().parse_args(argv)
    return AuxRecorder(args).run()


if __name__ == "__main__":
    sys.exit(main())
