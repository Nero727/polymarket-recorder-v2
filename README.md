# polymarket-recorder-v2

Event-driven sub-second capture stack for Polymarket BTC up/down markets:
order books (both legs) + BTC spot (Binance/Coinbase) over websockets, plus an
all-participant trades sidecar (public Data API) with end-of-window backfill
and per-window completeness markers.

Capture-only — no credentials, no order placement. See **INSTRUCTIONS.md** for
deploy/run (Linux systemd + Windows Scheduled Task), **RUNBOOK.md** for
operations, **ACCEPTANCE_REPORT.md** for validation evidence.

Tests: `python3 -m unittest test_trades_sidecar -v` (16 tests, network injected).
