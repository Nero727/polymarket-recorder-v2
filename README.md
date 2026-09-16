# polymarket-recorder-v2

Event-driven sub-second capture stack for Polymarket BTC up/down markets:
order books (both legs) + BTC spot (Binance/Coinbase) over websockets, plus an
all-participant trades sidecar (public Data API) with end-of-window backfill
and per-window completeness markers.

Capture-only — no credentials, no order placement. See **INSTRUCTIONS.md** for
deploy/run (Linux systemd + Windows Scheduled Task), **RUNBOOK.md** for
operations, **ACCEPTANCE_REPORT.md** for validation evidence.

Tests: `python3 -m unittest test_trades_sidecar -v` (16 tests, network injected).

## Deployed build: recorder v3 (PM_TRADE) — 2026-09-16

Production on the AWS box runs **v3**, which adds a `PM_TRADE` stream (individual trades
with tx hash, normalized from the raw venue feed) alongside the existing book/spot capture,
and moves supervision to **systemd directly** — no shell wrapper, no `tee`, no second
restart loop. Signals and cleanup are contained in the unit cgroup.

| artifact | sha256 |
|---|---|
| `recorder.py` (v3) | `7ecf436beab48094ae7fc2087daca9e641101a7598afb324b118be4bf64418e6` |
| `recorder_v2.service` (v3 unit) | `6d871d69d1cec42aed0162a0edce7d41e0ed75f288800b5d97c2527e92bac5da` |
| `trades_sidecar.py` (v6) | `7bf1ab7fd56107746015e6b66aa145fa24144f56ece39552cf779d08cd6dfbe5` |

Capture profile: m15 only, `--pm-throttle-ms 100`, `--spot-throttle-ms 50`,
`--depth-n 999` (full book), `--book-keepalive-s 1`, `--staleness-s 30`, `--gzip-rotate`.
Output schema_version is now **3**.

`run_recorder.sh` and `run_recorder_100ms.sh` are the **retired** supervisor wrappers, kept
for historical reference only; v3 does not use them. The `run_recorder_100ms.sh` profile
(100 ms / depth-999) was folded directly into the unit at cutover.

`qms80_r12/` holds the acceptance package used for that cutover: the pinned proposal,
checkers (`onbox_gate.py`, `smoke_check_pm_trade.py`), property/replay tests, the
acceptance procedure, and text evidence from the on-box runs. Capture files are excluded
by `.gitignore`; see `qms80_r12/fixtures/onbox_runs_2026-09-16/CAPTURE_LOCATION.md`.
