# RUNBOOK — recorder_v2 (T1: sub-second market capture)

Event-driven recorder for the spot-presence build (`v10/live_test/BUILD_SPOT_PRESENCE_2026-07-05.md`).
Captures the Polymarket m15 BTC up/down **order book** (both legs) + **BTC spot** (Binance
+ Coinbase) over websockets, timestamping at packet receive with a monotonic clock, into one
rotating JSONL event log. It is BOTH the current-era validation dataset (the "does the
seconds-scale repricing gap still exist below 500 ms?" instrument) AND the prototype of the
live engine's feed (T4 consumes it).

Only third-party dependency: `websocket-client` (`pip install websocket-client`). Python 3.9+.

---

## Files in this folder
| file | what |
|---|---|
| `recorder.py` | the recorder: PM book + Binance + Coinbase WS feeds, reconnect/heartbeat/staleness, no-gap window rollover, rotating JSONL. |
| `resample_to_legacy.py` | converts the event log → the 57-column `market_data_BTC_*.csv` legacy grid so `v10/analysis/simcal/*` runs unchanged. |
| `verify_capture.py` | reads a capture and prints the acceptance evidence (inter-event p50, reconnect gaps, boundary coverage, disk budget). |
| `run_recorder.ps1` | supervised launcher (restarts recorder.py on any exit, capped backoff). Production throttle profile baked in. |
| `install_scheduled_task.ps1` | registers the supervisor as a boot-start Windows Scheduled Task (the restart mechanism). |
| `RUNBOOK.md` | this file. |
| `ACCEPTANCE_REPORT.md` | acceptance checklist with per-item evidence from the validation run. |

---

## Where files land
- **Raw event log:** `C:\polybot_recorder\raw\recorder_<sessionid>_<YYYYMMDD>.jsonl` — a **NON-OneDrive
  local disk** path (OneDrive sync corrupts long-running appends — see the trap below). One file per
  UTC day (daily rotation); `--gzip-rotate` gzips each closed day to `.jsonl.gz`.
- **Supervisor logs:** `C:\polybot_recorder\supervisor\supervisor_<stamp>.log`.
- **Resampled legacy CSVs:** you choose (`--out`); park them next to the old data on the G: mount
  (`G:\Meine Ablage\polymarket-data\`) so simcal scripts find them, OR keep local and point the
  analysis at them.

Change the raw dir with `--out-dir` / `-OutDir` / `REC_OUT_DIR`. **Do not** point it inside
`C:\Users\...\OneDrive\...`.

---

## Start / stop / monitor

### One-off foreground run (testing, or a bounded capture)
```powershell
# 1-hour acceptance-style capture at full spot fidelity (proves sub-second deltas):
python recorder.py --out-dir C:\polybot_recorder\raw --duration-s 3600
# multi-day production profile by hand:
python recorder.py --out-dir C:\polybot_recorder\raw --pm-throttle-ms 120 --spot-throttle-ms 50 --depth-n 10 --gzip-rotate
```
Stop with Ctrl-C (flushes and tears down cleanly; every line is flushed on write, so a hard kill
loses nothing already written).

### Supervised (auto-restart) run
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\run_recorder.ps1
```
Restarts recorder.py on any exit with capped exponential backoff.

### Unattended boot-start (the >=7-day mechanism)
```powershell
# from an ELEVATED PowerShell, once:
.\install_scheduled_task.ps1                 # registers "PolyBotRecorderV2" (SYSTEM, at boot + logon)
Start-ScheduledTask -TaskName PolyBotRecorderV2
```
Two resilience layers: OS (Scheduled Task, survives reboot + restarts the task) and process
(supervisor loop, survives crashes).

### Monitor
```powershell
# is it up + capturing?  (last heartbeat has per-feed connected/age/reconnects + latest spot)
Get-Content (Get-ChildItem C:\polybot_recorder\raw\*.jsonl | Sort LastWriteTime | Select -Last 1) -Tail 40 |
  Select-String '"ev":"heartbeat"' | Select -Last 1
# task status
Get-ScheduledTask -TaskName PolyBotRecorderV2 | Get-ScheduledTaskInfo
# full health/acceptance snapshot of everything captured so far
python verify_capture.py --in "C:\polybot_recorder\raw\recorder_*.jsonl*"
```
A `heartbeat` line every `--heartbeat-s` (default 30 s) reports each feed's `connected`, seconds
since last event (`age_s`), lifetime `events`/`reconnects`, and the live m15/m5 feed set. Silent
WS drops show up as `force_reconnect` → `ws_reconnect` pairs with the `stale_s` gap they covered.

---

## Event-log schema (JSONL, one object per line)
Price events (`src`):
- `PM_BOOK`: `t` (recv wall epoch), `m` (recv monotonic ns), `cid`, `slug`, `wts` (window-start epoch),
  `span` (minutes), `leg` (`UP`/`DN`), `exch` (venue ts), `bid`,`ask`,`bid_sz`,`ask_sz`,`mid`,`spread`,
  `xs` (crossed), `bids`,`asks` (top-N `[px,size]`).
- `BIN`: `t`,`m`,`px` (mid), `bid`,`ask`,`bid_sz`,`ask_sz`.
- `CB`: `t`,`m`,`px` (last), `bid`,`ask`,`bid_sz`,`ask_sz`,`exch`.

Control events (`ev`): `session_start` (schema version, host, wall↔monotonic anchor, NTP status, args),
`window_open` (slug, wts, span, spot `start_price` at open), `feed_start`, `window_prefetch`,
`window_reap`, `ws_open`/`ws_close`/`ws_reconnect`/`force_reconnect`, `heartbeat`, `session_stop`.

Timestamps: every event carries wall (`t`) + monotonic (`m`); `session_start` records the
wall↔monotonic anchor and the machine's NTP/`w32tm` status for provenance. Timestamps are stamped in
the WS receive callback — NOT second-quantized like the old March data.

---

## Resample to the legacy grid
```powershell
python resample_to_legacy.py --in "C:\polybot_recorder\raw\recorder_*_20260705.jsonl*" `
    --out "G:\Meine Ablage\polymarket-data\market_data_BTC_v2_20260705.csv" --grid-ms 500
```
- Emits the exact 57-column `market_data_BTC_*.csv` header (byte-identical — diff-verified against
  the real files). Forward-fills the last book/spot state onto each grid tick.
- m15 (and m5 with `--also-m5` capture) blocks are filled from the event log; **h1/d1 blocks are
  emitted as empty columns** (this recorder does not track hourly/daily windows) — schema-compatible;
  `regime_recent.py` and the m15 simcal scripts key only off the m15 block.
- **fv columns are blank by default.** The legacy recorder's exact fair-value formula lived on the
  old recording box and is not in the repo; `--fv-vol-bps V` fills them with an *approximate* normal
  model `P(BTC_end>strike)` — use only if a downstream script needs a non-empty fv, and treat it as
  approximate, not the legacy value.
- `--grid-ms` sets the sample interval (500 ms default; use 250/100 to expose finer structure).

---

## Disk budget (acceptance #5)
Old REST recorder: ~475 MB / half-day ≈ **~950 MB/day** (full depth ladder every ~0.67 s row).

recorder_v2, **measured**:
| profile | rate | per day (ungzipped) | per day (gzip ≈ 8–10×) |
|---|---|---|---|
| full fidelity (no throttle, depth 15) | ~525 B/event, ~350 ev/s | ~16 GB | ~1.8 GB |
| **production** (`--pm-throttle-ms 120 --spot-throttle-ms 50 --depth-n 10 --gzip-rotate`) | ~8–9 KB/s | ~0.7–0.8 GB | **~80–110 MB** |

Full fidelity is for the 1-hour acceptance test (it must prove genuine sub-second deltas). The
production profile coalesces deep-ladder book churn and caps Binance's ~36 msg/s to ~20/s — both
still sub-second — and gzips each rolled day. **Gzipped production lands well under the old
475 MB/half-day.** The throttles only affect what is LOGGED; connection-health/staleness tracks
every packet, and BookState stays current so a resampled tick is at most one throttle-interval stale.

Actual numbers from the validation run are in `ACCEPTANCE_REPORT.md`.

---

## Known traps (each cost real debugging before — see project memory)
- **Venue WS subscriptions drop SILENTLY.** Handled: per-feed staleness detection (no book event
  for `--staleness-s` on an ACTIVE market ⇒ force close+reconnect, which re-subscribes on the fresh
  connection), heartbeat, and every reconnect logged with the `stale_s` gap it covered. A fresh feed
  gets a grace period measured from feed-start (not window-open) so a feed launched into an
  already-open window isn't reconnected on sight.
- **Window rollover.** The NEXT window's feed is opened `--prefetch-lead-s` (120 s) BEFORE the current
  window ends, so two feeds overlap across the boundary and the m15 book stream is never gapped.
  Discovery uses the deterministic per-window slug `btc-updown-15m-<epoch>` (the bulk endpoint
  surfaces zombie markets — see `stage0d_book_capture.py`).
- **Clock.** Receive-time monotonic + wall anchor on every event; NTP status in the header.
- **OneDrive.** Raw capture defaults to a non-OneDrive local path. Never point `--out-dir` into a
  OneDrive-synced folder — sync contention corrupts long-running appends.

---

## Troubleshooting
- **`ModuleNotFoundError: websocket`** → `pip install websocket-client` (NOT `websocket`).
- **`discovery_miss` repeating** → Gamma slow/down, or no open m15 window right now. The recorder
  keeps retrying every `--discovery-poll-s`; spot capture is unaffected. Check
  `verify_capture.py` / a heartbeat for `m15_feeds`.
- **Heartbeat shows a feed `connected:false` for long** → network path to that venue is down; the
  feed auto-reconnects with backoff. Binance/Coinbase are independent, so BTC spot survives a PM
  outage and vice-versa.
- **Disk filling faster than expected** → raise `--pm-throttle-ms` / `--spot-throttle-ms`, lower
  `--depth-n`, ensure `--gzip-rotate` is on.
- **Forced-disconnect drill** → `--drop-test-s N` force-reconnects every feed once at N seconds so
  you can see detect→resubscribe→gap-log in the output (used for acceptance #2 evidence).
