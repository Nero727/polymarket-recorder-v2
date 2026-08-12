"""test_trades_sidecar.py — the six v3 cases Sol's audit requires (dispatch 21).

Covers v3 S1-S5 + v4 R1 (temporal closure), R2 (real injection), R3 (deadline abandonment). S1 out-of-order pages · S2 null-ID dedup · S3a API failure · S3b page-ceiling
exhaustion · S4 backfill-off-supervisor-thread (heartbeat continuity) · S5 stop-timeout.
All network injected; no live calls. Run: python3 -m unittest test_trades_sidecar -v
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import trades_sidecar as ts  # noqa: E402

W0, W1 = 1_000_000.0, 1_000_900.0   # window bounds
CID = "0xtestcondition"


def _row(tid, tts, price=0.5, size=10.0, asset="A1", side="SELL"):
    r = {"timestamp": tts, "price": price, "size": size, "asset": asset,
         "side": side, "proxyWallet": "0xw"}
    if tid is not None:
        r["transactionHash"] = tid
    return r


def _pages(fetch_pages):
    """Build a fetch_fn serving fetch_pages[offset_index]; [] beyond."""
    def fetch(url):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        idx = int(q["offset"][0]) // ts._BACKFILL_PAGE
        if isinstance(fetch_pages, Exception):
            raise fetch_pages
        return fetch_pages[idx] if idx < len(fetch_pages) else []
    return fetch


def _events(out_dir):
    rows = []
    for fn in os.listdir(out_dir):
        with open(os.path.join(out_dir, fn), encoding="utf-8") as f:
            rows += [json.loads(x) for x in f if x.strip()]
    return rows


class BackfillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_s1_out_of_order_page_does_not_stop_enumeration(self):
        # page0: only pre-window rows (v2 would have stopped) — page1 holds an in-window trade.
        pages = [[_row("a", W0 - 50)], [_row("b", W0 + 10)], []]
        # make page0/page1 full-length so pagination continues to the short page (natural stop)
        pages[0] = pages[0] * ts._BACKFILL_PAGE
        pages[1] = [_row(f"b{i}", W0 + 10 + i) for i in range(ts._BACKFILL_PAGE)]
        rep = ts.backfill_window(CID, W0, W1, self.out, set(), fetch_fn=_pages(pages), page_sleep_s=0, now_fn=lambda: W1 + 61.0)
        self.assertEqual(rep["event"], "window_complete")
        self.assertEqual(rep["terminal_reason"], "natural")
        self.assertEqual(rep["backfill_added"], ts._BACKFILL_PAGE)   # all page-1 in-window rows

    def test_s2_null_id_trade_not_double_counted(self):
        live = {ts._trade_key(None, W0 + 5, 0.42, 7.0, "A1")}
        pages = [[_row(None, W0 + 5, price=0.42, size=7.0)]]
        rep = ts.backfill_window(CID, W0, W1, self.out, live, live_in_window=1,
                                 fetch_fn=_pages(pages), page_sleep_s=0, now_fn=lambda: W1 + 61.0)
        self.assertEqual(rep["backfill_added"], 0)
        self.assertEqual(rep["live_completeness"], 1.0)

    def test_s3a_fetch_error_yields_incomplete_and_gap(self):
        rep = ts.backfill_window(CID, W0, W1, self.out, set(),
                                 fetch_fn=_pages(RuntimeError("boom")), page_sleep_s=0,
                                 now_fn=lambda: W1 + 61.0)
        self.assertEqual(rep["event"], "window_incomplete")
        self.assertEqual(rep["terminal_reason"], "fetch_error")
        self.assertIsNone(rep["live_completeness"])
        ev = _events(self.out)
        self.assertTrue(any(r.get("event") == "gap" and r.get("reason") == "backfill_fetch_error"
                            and r.get("market") == CID for r in ev))
        self.assertFalse(any(r.get("event") == "window_complete" for r in ev))

    def test_s3b_page_ceiling_is_incomplete_not_silent_success(self):
        full = [[_row(f"p{p}_{i}", W0 + 1 + (p * ts._BACKFILL_PAGE + i) % 890)
                 for i in range(ts._BACKFILL_PAGE)] for p in range(ts._BACKFILL_PAGE_CEILING + 5)]
        rep = ts.backfill_window(CID, W0, W1, self.out, set(), fetch_fn=_pages(full), page_sleep_s=0, now_fn=lambda: W1 + 61.0)
        self.assertEqual(rep["event"], "window_incomplete")
        self.assertEqual(rep["terminal_reason"], "page_ceiling")
        self.assertIsNone(rep["live_completeness"])
        self.assertEqual(rep["backfill_pages"], ts._BACKFILL_PAGE_CEILING)


class SlotTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _slot(self):
        mkt = {"condition_id": CID, "slug": "test-slug", "window_ts": W0, "end_ts": W1,
               "span_min": 15}
        # never let the recorder hit the network: idle fetch returns []
        slot = object.__new__(ts._Slot)
        slot.mkt = mkt
        slot.cid = CID
        slot.window_ts, slot.end_ts, slot.last_beat = W0, W1, 0.0
        slot.rec = ts.TaggedTradesRecorder(CID, os.path.join(self.out, "x.jsonl"),
                                           window_bounds=(W0, W1), cadence_s=0.05,
                                           fetch_fn=lambda url: [])
        slot.rec.start()
        return slot

    def test_s4_finalize_returns_before_slow_backfill_finishes(self):
        slot = self._slot()
        release = threading.Event()
        entered = threading.Event()

        def slow_fetch(url):
            entered.set()
            release.wait(timeout=5.0)
            return []

        orig = ts._fetch_json
        ts._fetch_json = slow_fetch          # effective now: backfill resolves fetch at call time (R2)
        try:
            t0 = time.time()
            job = slot.finalize(self.out)
            elapsed = time.time() - t0
            self.assertIsNotNone(job)
            self.assertLess(elapsed, 3.0)          # supervisor path not blocked by pagination
            self.assertTrue(entered.wait(timeout=3.0))   # the FAKE fetch ran — no network path
            self.assertTrue(job.alive())           # backfill genuinely on its own thread
            release.set()
            job.thread.join(timeout=5.0)
        finally:
            ts._fetch_json = orig
        ev = _events(self.out)
        self.assertTrue(any(r.get("event") in ("window_complete", "window_incomplete") for r in ev))

    def test_s5_stop_timeout_emits_incomplete_never_clean_marker(self):
        slot = self._slot()
        blocker = threading.Event()

        class FakeThread:
            def is_alive(self):
                return True

            def join(self, timeout=None):  # noqa: ANN001
                blocker.wait(timeout=0.01)

        slot.rec.stop()                     # stop the real thread first
        slot.rec._thread = FakeThread()     # then simulate a hung poll thread
        th = slot.finalize(self.out)
        self.assertIsNone(th)               # no backfill launched on unsafe ledger
        ev = _events(self.out)
        self.assertTrue(any(r.get("event") == "gap" and r.get("reason") == "stop_timeout" for r in ev))
        inc = [r for r in ev if r.get("event") == "window_incomplete"]
        self.assertEqual(len(inc), 1)
        self.assertEqual(inc[0]["terminal_reason"], "stop_timeout")
        self.assertIsNone(inc[0]["live_completeness"])
        self.assertFalse(any(r.get("event") == "window_complete" for r in ev))


class V4Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_r1_open_window_never_complete(self):
        # natural page exhaustion while the window is still OPEN -> incomplete, no ratio
        pages = [[_row("a", W0 + 10)]]
        rep = ts.backfill_window(CID, W0, W1, self.out, set(), fetch_fn=_pages(pages),
                                 page_sleep_s=0, now_fn=lambda: W1 - 890.0)
        self.assertEqual(rep["event"], "window_incomplete")
        self.assertEqual(rep["terminal_reason"], "shutdown_before_window_close")
        self.assertIsNone(rep["live_completeness"])
        ev = _events(self.out)
        self.assertFalse(any(r.get("event") == "window_complete" for r in ev))

    def test_r1_pre_open_window_never_complete(self):
        rep = ts.backfill_window(CID, W0, W1, self.out, set(), fetch_fn=_pages([[]]),
                                 page_sleep_s=0, now_fn=lambda: W0 - 500.0)
        self.assertEqual(rep["event"], "window_incomplete")
        self.assertEqual(rep["terminal_reason"], "shutdown_before_window_close")

    def test_r1_closed_window_still_completes(self):
        rep = ts.backfill_window(CID, W0, W1, self.out, set(), fetch_fn=_pages([[_row("a", W0 + 10)]]),
                                 page_sleep_s=0, now_fn=lambda: W1 + 61.0)
        self.assertEqual(rep["event"], "window_complete")
        self.assertEqual(rep["terminal_reason"], "natural")

    def test_r3_deadline_abandonment_is_market_tagged_and_uncontradicted(self):
        job = ts.BackfillJob(CID, "test-slug", W0, W1)
        release = threading.Event()

        def blocked_then_nonempty(url):
            release.wait(timeout=10.0)
            return [_row("late1", W0 + 20)]      # NON-EMPTY page after abandonment (dispatch-23)

        def worker():
            ts.backfill_window(CID, W0, W1, self.out, set(), fetch_fn=blocked_then_nonempty,
                               page_sleep_s=0, now_fn=lambda: W1 + 61.0, job=job)

        job.thread = threading.Thread(target=worker, daemon=True)
        job.thread.start()
        time.sleep(0.1)
        abandoned = ts.drain_backfills([job], self.out, deadline_s=0.3)
        self.assertEqual(len(abandoned), 1)
        ev = _events(self.out)
        self.assertTrue(any(r.get("event") == "gap" and r.get("reason") == "backfill_shutdown_deadline"
                            and r.get("market") == CID for r in ev))
        inc = [r for r in ev if r.get("event") == "window_incomplete"]
        self.assertEqual(len(inc), 1)
        self.assertEqual(inc[0]["terminal_reason"], "shutdown_deadline")
        release.set()                      # worker resumes with a non-empty page AFTER abandonment
        job.thread.join(timeout=5.0)
        ev2 = _events(self.out)
        self.assertFalse(any(r.get("event") == "window_complete" for r in ev2))
        self.assertEqual(sum(1 for r in ev2 if r.get("event") == "window_incomplete"), 1)
        # dispatch-23 critical: NO trade row may follow the terminal marker
        self.assertFalse(any(r.get("event") == "trade" and r.get("src") == "backfill" for r in ev2))

    def test_r3_committed_completion_is_honored_by_drain(self):
        # worker-wins lock ordering: terminal committed -> drain must NOT abandon (dispatch-23)
        job = ts.BackfillJob(CID, "test-slug", W0, W1)
        job.terminal = "natural"

        class FakeAlive:
            def is_alive(self):
                return True

            def join(self, timeout=None):  # noqa: ANN001
                pass

        job.thread = FakeAlive()
        abandoned = ts.drain_backfills([job], self.out, deadline_s=0.05)
        self.assertEqual(abandoned, [])
        self.assertEqual(_events(self.out), [])          # drain wrote NOTHING for a committed job
        self.assertEqual(job.terminal, "natural")

    def test_r3_suppressed_return_contract(self):
        job = ts.BackfillJob(CID, "test-slug", W0, W1)
        job.terminal = "shutdown_deadline"               # foreign terminal already committed
        rep = ts.backfill_window(CID, W0, W1, self.out, set(),
                                 fetch_fn=_pages([[_row("x", W0 + 1)]]), page_sleep_s=0,
                                 now_fn=lambda: W1 + 61.0, job=job)
        self.assertEqual(rep["event"], "window_incomplete")
        self.assertEqual(rep["terminal_reason"], "aborted")
        self.assertFalse(rep["persisted"])
        self.assertEqual(_events(self.out), [])          # nothing written

    def test_r3_multi_job_hard_deadline(self):
        class FakeAlive:
            def is_alive(self):
                return True

            def join(self, timeout=None):  # noqa: ANN001
                if timeout and timeout > 0:
                    time.sleep(min(timeout, 5.0))

        jobs = []
        for i in range(3):
            j = ts.BackfillJob(f"{CID}{i}", f"slug{i}", W0, W1)
            j.thread = FakeAlive()
            jobs.append(j)
        t0 = time.time()
        abandoned = ts.drain_backfills(jobs, self.out, deadline_s=0.05)
        elapsed = time.time() - t0
        self.assertLess(elapsed, 0.25)                   # hard global deadline, no per-job minimum
        self.assertEqual(len(abandoned), 3)
        ev = _events(self.out)
        tagged = {r.get("market") for r in ev if r.get("event") == "window_incomplete"}
        self.assertEqual(tagged, {f"{CID}{i}" for i in range(3)})


class V6Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    @staticmethod
    def _dead_job(cid, terminal):
        class Dead:
            def is_alive(self):
                return False

            def join(self, timeout=None):  # noqa: ANN001
                pass

        j = ts.BackfillJob(cid, "slug", W0, W1)
        j.thread = Dead()
        j.terminal = terminal
        return j

    def test_v6_dead_uncommitted_job_classified_by_loop_cleanup(self):
        j = self._dead_job(CID, None)
        live = ts.classify_dead_jobs([j], self.out)
        self.assertEqual(live, [])
        ev = _events(self.out)
        self.assertTrue(any(r.get("event") == "gap" and
                            r.get("reason") == "backfill_worker_died_uncommitted" and
                            r.get("market") == CID for r in ev))
        inc = [r for r in ev if r.get("event") == "window_incomplete"]
        self.assertEqual(len(inc), 1)
        self.assertEqual(inc[0]["terminal_reason"], "worker_died_uncommitted")
        self.assertEqual(j.terminal, "worker_died_uncommitted")
        # idempotent: a second cleanup pass writes nothing more
        ts.classify_dead_jobs([j], self.out)
        self.assertEqual(sum(1 for r in _events(self.out) if r.get("event") == "window_incomplete"), 1)

    def test_v6_dead_committed_job_removed_silently(self):
        j = self._dead_job(CID, "natural")
        live = ts.classify_dead_jobs([j], self.out)
        self.assertEqual(live, [])
        self.assertEqual(_events(self.out), [])
        self.assertEqual(j.terminal, "natural")

    def test_v6_live_job_retained_untouched(self):
        class Alive:
            def is_alive(self):
                return True

            def join(self, timeout=None):  # noqa: ANN001
                pass

        j = ts.BackfillJob(CID, "slug", W0, W1)
        j.thread = Alive()
        live = ts.classify_dead_jobs([j], self.out)
        self.assertEqual(live, [j])
        self.assertEqual(_events(self.out), [])
        self.assertIsNone(j.terminal)


if __name__ == "__main__":
    unittest.main(verbosity=2)
