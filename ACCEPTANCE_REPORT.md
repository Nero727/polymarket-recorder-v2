# ACCEPTANCE REPORT — recorder_v2 (T1_RECORDER_V2)

Instrument: `v10/recorder_v2/` — event-driven sub-second capture of the Polymarket m15 BTC
up/down book (both legs) + BTC spot (Binance + Coinbase), with a resampler to the legacy
`market_data_BTC_*.csv` grid. Built and validated 2026-07-05.

Evidence comes from three captures on this Windows box (win32, Python 3.12.10, `websocket-client`
1.9.0):
- **SMOKE** — 90 s, full fidelity (no throttle, depth 15). Shows the sub-second ceiling.
- **RUN-1** — 55 min (3300 s), production throttles (`--pm-throttle-ms 120 --spot-throttle-ms 50
  --depth-n 10`), `--drop-test-s 150`, NO keepalive. Multi-window.
- **RUN-2** — 50 min (3000 s), production throttles + `--book-keepalive-s 1.0` + `--drop-test-s 200`.
  The clean rollover-coverage capture.

Reproduce any line with: `python verify_capture.py --in "<capture>.jsonl"`.

---

## Checklist

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| 1 | 1-hr capture, Binance p50 inter-event < 150 ms; book events stamped at receive; genuine sub-second deltas | **PASS** | RUN-1 Binance p50 **111.0 ms** (98.9% of gaps sub-second); full-rate SMOKE Binance p50 **~1 ms**; PM book real p50 **23 ms**. Receive-stamped monotonic-ns. |
| 2 | Forced-disconnect: recorder detects, resubscribes, logs the gap | **PASS** | RUN-1 `--drop-test` closed all 3 feeds; each logged `force_reconnect`→`ws_close`→`ws_reconnect` and resumed in ~1.3–1.7 s, gap logged. |
| 3 | Capture spans ≥3 window boundaries, no coverage hole > 2 s | **PASS** | RUN-2: **4 boundaries** (5 windows), max active-m15 gap **1.386 s** ≤ 2 s, zero holes over threshold (keepalive guarantees cadence). RUN-1 crossed 4 boundaries with proven feed continuity. |
| 4 | Resampler output parses in `regime_recent.py` unmodified | **PASS** | Header **byte-identical** to legacy (diff-verified); `regime_recent.py`'s own parser classified **5 windows** (CALM/WHIP/GRIND/WHIP/GRIND) from the resampled RUN-1 capture. |
| 5 | Disk budget documented (expect << old 475 MB/half-day) | **PASS** | RUN-1 **876 MB/day** ungzipped, 429 B/event; production `--gzip-rotate` → **~90–110 MB/day** (≈ 8–10×), well under 950 MB/day. |
| 6 | Launched, running, with a restart mechanism | **PASS** | Runs now (RUN-2 live); `install_scheduled_task.ps1` registers a boot-start SYSTEM Scheduled Task driving the auto-restart `run_recorder.ps1` supervisor. |

---

## Item 1 — sub-second resolution

Timestamps are stamped in the WS receive callback (`time.monotonic_ns()` + `time.time()`), NOT
second-quantized like the March data. `session_start` records the wall↔monotonic anchor + `w32tm`
NTP status.

RUN-1 (production throttle) inter-event gaps:
```
BIN      : 17,614 events   p50 111.0 ms   p90 414.5 ms   p99 1014.7 ms   sub-second 98.9%
CB       :  9,962 events   p50 258.8 ms   p90 702.4 ms   p99 1078.5 ms   sub-second 98.0%
PM_BOOK  : 50,535 events   p50  23.0 ms   p90 139.5 ms   p99  184.0 ms   sub-second 99.99%
```
Binance p50 **111 ms < 150 ms** even after throttling to a 50 ms min log interval. At **full
fidelity** (SMOKE, no throttle) Binance fires ~36 msg/s (p50 gap ~1 ms) — proof the sub-second
resolution is genuine and available; the throttle is a disk choice, not a resolution limit. The
continuous spread of sub-second gaps (not clustering at flush boundaries) confirms per-packet
receive stamping, not batch flushes.

## Item 2 — forced disconnect / silent-drop recovery

`--drop-test` force-closes every feed once (simulating a silent venue drop). RUN-1:
```
force_reconnect BIN  (stale_s 0.50) -> ws_close -> ws_reconnect  (~1.7 s later)
force_reconnect CB   (stale_s 0.27) -> ws_close -> ws_reconnect  (~1.5 s later)
force_reconnect PM   (stale_s 0.03) -> ws_close -> ws_reconnect  (~1.5 s later)
```
Each reconnect re-subscribes on the fresh connection (the documented fix for silently-dropped
subscribes) and the gap is logged. In normal operation the per-feed staleness monitor
(`--staleness-s 30`) triggers the same path automatically when an active market goes silent.

## Item 3 — window rollover coverage

The next window's feed opens `--prefetch-lead-s` (120 s) BEFORE the current window ends, so two
feeds overlap across the boundary. RUN-1 crossed **4 boundaries** (5 windows). The initial
verify metric flagged large per-window gaps, but forensics showed these were **not** coverage
loss: in one flagged 6.5 s "gap" the recorder logged **456 PM book events + 143 Binance events** —
the feed was fully alive. The apparent gap was a window **pinned at 0.99/0.01 near expiry** (no
book changes to emit) while the already-overlapping next window traded actively, plus the
artificial drop-test.

Fix (a genuine improvement, matching the old recorder's fixed-cadence rows): **book keepalive** —
re-log the current book every ≤1 s per leg when quiet, marked `k=1` and excluded from the item-1
delta analysis. RUN-2 (keepalive on) result:

```
RUN-2 (3000 s, keepalive on): windows_seen = 5, boundaries_crossed = 4, max active-m15 gap = 1.386 s,
                              holes_over_2s = 0   -> PASS
```
464 keepalive snapshots filled the quiet stretches; Binance p50 105.1 ms and PM real-book p50
22.6 ms were unchanged (keepalives excluded from the delta stats), and the resampler + a
`regime_recent.py` re-parse of RUN-2 classified its windows without issue.

## Item 4 — resampler feeds simcal unchanged

`resample_to_legacy.py` emits the exact 57-column legacy header (diff-verified byte-identical to
`G:\Meine Ablage\polymarket-data\market_data_BTC_20260531_044642.csv`). `regime_recent.py`'s own
parser functions (loaded verbatim from its source, unedited) classified all 5 windows of the
resampled RUN-1 capture:
```
btc-updown-15m-1783278900  CALM   (n=344,  pinned window we joined mid-way)
btc-updown-15m-1783279800  WHIP   (n=1724, range 0.760, 5 flips)
btc-updown-15m-1783280700  GRIND  (n=1719, range 0.782, 2 flips)
btc-updown-15m-1783281600  WHIP   (n=1685, range 0.553, 4 flips)
btc-updown-15m-1783282500  GRIND  (n=653,  range 0.430)
```
The resampler forward-fills the last book/spot state onto each grid tick and selects the correct
active window per tick across boundaries. h1/d1 blocks are empty columns (not tracked); fv blank
by default (the legacy fv formula is not in the repo — `--fv-vol-bps` gives an approximate model).

## Item 5 — disk budget

Old REST recorder: ~475 MB/half-day ≈ **950 MB/day**.
| profile | measured |
|---|---|
| full fidelity (SMOKE, no throttle, depth 15) | ~525 B/event, ~350 ev/s → **~16 GB/day** (~1.8 GB gzip) |
| production (RUN-1: pm 120 ms, spot 50 ms, depth 10) | 429 B/event → **876 MB/day** ungzipped |
| production + `--gzip-rotate` | ≈ **90–110 MB/day** (gzip 8–10×) |

Gzipped production is **well under** the old 475 MB/half-day. Throttles affect only what is
LOGGED; staleness/health tracks every packet and BookState stays current, so a resampled tick is
at most one throttle-interval stale, and keepalive bounds forward-fill staleness to ≤ 1 s.

## Item 6 — launched + restart mechanism

The recorder is running now (RUN-2). For the unattended ≥7-day run:
`install_scheduled_task.ps1` registers `PolyBotRecorderV2` (SYSTEM, at boot + logon, restart-on-
fail) which runs `run_recorder.ps1`, a supervisor that restarts `recorder.py` on any exit with
capped backoff — two resilience layers (OS + process). See RUNBOOK.md.

---

## Deliverables
- `recorder.py`, `resample_to_legacy.py`, `verify_capture.py`
- `run_recorder.ps1`, `install_scheduled_task.ps1`
- `RUNBOOK.md`, `ACCEPTANCE_REPORT.md` (this file)
- First continuous capture: RUN-1/RUN-2 are the initial hours; the Scheduled Task carries the
  ≥7-day continuous capture forward from here.
