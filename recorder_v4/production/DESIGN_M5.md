# Recorder v4: the BTC Up/Down 5-minute markets (m5), 2026-11-16

Operator request (2026-11-15): record the Polymarket BTC Up/Down 5-minute markets alongside the 15-minute ones, with
the same content, envelope and clock, without changing anything about the 15-minute capture; install only when it
cannot invalidate the running soak (T0 2026-11-15T16:00Z, closure from 2026-11-22T16:04Z).

## 1. Facts checked (Gamma and CLOB public API, 2026-11-15 22:52Z, windows 22:45 and 22:50 UTC)

| | 5-minute | 15-minute |
|---|---|---|
| slug | `btc-updown-5m-<window start, epoch s>` (series `btc-up-or-down-5m`) | `btc-updown-15m-<start>` |
| created | ~24 h ahead (startDate 2026-11-14T22:59Z for the 11-15 22:50Z window) | ~24 h ahead |
| settlement | Chainlink BTC/USD TWAP data stream `btc-usd-twap-60s-streams`; cryptoMarketConfig `btc-5m-twap-60` (twapLookbackSeconds 60), resolutionMechanism oracle, fallback none | the same stream; `btc-15m-twap-60` |
| fees | feeType crypto_fees_v2; feeSchedule rate 0.07, exponent 1, takerOnly, rebateRate 0.2; makerRebatesFeeShareBps 10000; clob-markets fd {r 0.07, e 1, to true} | identical |
| taker delay | clob-markets `itode: true` | `itode: true` |
| tick / minimum size | 0.01 / 5 | 0.01 / 5 |

The settlement reference is the one the main recorder already records (PolyBolt Chainlink price and 60 s TWAP); no new
reference feed.

## 2. Design

A second capture process, `recorder_v4_m5`, running the v4 recorder with `--span-min 5 --raw-namespace m5`:

- **Main recorder untouched.** Its installed files (/home/ubuntu/rv4), unit and drop-ins are not changed and it is not
  restarted.  The m5 process runs its own copy in /home/ubuntu/rv4m5: recorder_v4_proposed.py with two new switches
  (below) and raw_capture.py, ref_meta_outcome.py, book_poller.py byte-identical to the main recorder's copies (the
  installer checks this).
- **Two new switches, both default on** (so the main recorder's behaviour is unchanged under its current arguments):
  `--spot/--no-spot` (Binance and Coinbase spot feeds; every use of them is guarded) and `--legacy-log/--no-legacy-log`
  (the legacy event log; off needs `--raw-dir`).  The m5 process runs `--no-spot --no-binance-trades --no-legacy-log`
  and has no credentials file, so no reference feed: spot, Binance trades and the reference stay in the main
  recorder.  Each switch-off is stated in the raw ctrl stream (`spot_feeds_disabled`, `legacy_log_disabled`,
  `reference_feed_disabled`) and in the session manifest's args.
- **Same content as 15-minute markets:** the full market channel for both tokens raw as received (book, price_change,
  last_trade_price, tick_size_change, best_bid_ask, new_market), the same envelope (raw1) and receive stamps; metadata
  (Gamma, CLOB, clob-markets incl. itode and fees) at feed start, every 60 s, reconnect and window end; the outcome
  ledger and verdicts; the market registry; REST /book verifier; connection open/close/ping/pong records per epoch.
- **Names and files:** feeds `PM:btc-updown-5m-<W>` (the slug decides it; never the `PM:btc-updown-15m-` prefix);
  files `/srv/rv4prod/raw/m5/session_<id>/pm_<session>_<YYYYMMDDHH>_<part>.jsonl.gz` (+ book, meta, outcome, ctrl),
  uploaded to `Recorder v4 raw/m5/` on Drive.  Nothing is written into `dev` or `second`.
- **Early subscription:** the rolling manager subscribes the next window 120 s before it starts (prefetch) and keeps
  it 10 s after its end (linger), as for 15-minute windows.
- **Clock:** the same host clock (chrony) and the same receive-stamp code as the main recorder.  `CPUWeight=100`
  (main 1000), `MemoryMax=384M`.
- **Upload:** sync_rv4raw.sh's NAMESPACES `dev second` -> `dev second m5`; the existing per-namespace loop uploads,
  md5-checks, seals (/var/lib/rv4_seal/m5) and deletes verified box copies older than 24 h.
- **Usability check:** `m5_windows.py` (read-only, on demand) applies the operator's rule: a window is usable when both
  tokens' book is known by W+5 s, coverage reaches W+295 s, and every hole is bounded by records (a close, then a new
  epoch); an epoch without a close record (its session ended) is an unmarked gap.
- **Not in scope:** the 15-minute quality machinery (segments, coverage, labels, chain checks, soak checks,
  service_check, restore test) is not extended to m5; a backup connection for m5; any other market.

## 3. Load (preliminary; to be measured on the box before install)

Workstation, 2026-11-15 22:56-23:17 UTC (Sunday evening), one connection per market opened 120 s before the start and
closed 10 s after the end, both spans at once: **5-minute 502 frames/s, 15-minute 348 frames/s; 5-minute/15-minute =
1.44 in frames and 1.51 in compressed bytes.**  The m5 recorder itself on the workstation (same hours): ~18 % of one
core at ~580 lines/s; resident memory flat at ~45 MB for 11 minutes.

Scaled by the main recorder's 15-minute pm stream (day seals, 2026-11-09..14: 2.34-2.86 GB/day compressed,
24-30 M lines/day, busiest hour 515 lines/s):

| | 15-minute (measured) | 5-minute (estimate) |
|---|---|---|
| pm messages | 280-350/s average, 515/s peak hour | 400-500/s average, ~740/s peak hour |
| compressed per day | 2.3-2.9 GB | 3.5-4.3 GB (+ ~30 MB meta/outcome/book/ctrl) |
| CPU (box) | main recorder 0.39 core (lifetime average, incl. spot) | ~0.2-0.3 core average (main's ~0.67 ms per line) |
| memory | main 472 MiB anonymous after 3 days | ~60-100 MiB at start, growing with the registry (below) |

- **Drive:** today ~6.0-6.6 GB/day (dev + second) with 278.6 GB free on 2026-11-15 -> full in ~6 weeks; with m5
  ~10-11 GB/day -> full in ~4 weeks.  Drive capacity needs an operator decision either way.
- **Box disk:** m5 keeps ~1-2 days on the box (+4-8 GB); free 15-19 GB today.
- **CPU:** both t3a.medium and t3.small have 2 vCPU at a 20 % baseline each (0.4 vCPU sustained).  The box already
  averages ~1.2 vCPU busy over 13 days (incl. the niced quality jobs) with 0.8 % steal, i.e. it runs above baseline
  without throttling (consistent with unlimited credits; not checked in the console).  m5 adds ~0.2-0.3 vCPU.
- **Memory after the return to t3.small (2 GiB):** main (cap 527M planned) + aux (~200 MiB) + m5 + the quality jobs;
  to be measured; it may not fit without lower caps.

## 4. Known limitation, inherited (operator decision, not fixed here)

The market registry (`market_registry.json`) is rewritten in full, with fsync, after every metadata observation,
registration and capture end (`atomic_replace_json`: `json.dump(indent=1, sort_keys=True)`, the pure-Python encoder).
Main: 3,489 markets, 27.5 MB, ~6 rewrites/min, 61 MiB in memory, ~3 s per serialisation on the box.  In the main
recorder's pm stream (hour 2026111520, messages within 20 s of a window boundary excluded), receive lag (envelope `t`
minus the payload's exchange `timestamp`) is higher in the 3 s after a metadata observation: median 23-26 ms vs
11.4 ms, p90 106-138 ms vs 27 ms, p99 299-513 ms vs 118 ms (~13 % of messages).  Consistent with the rewrite holding
the CPU and the interpreter lock; the metadata fetch itself is not excluded as a cause.  m5 would add markets three
times as fast (288/day): its registry reaches the main recorder's present size in ~12 days and keeps growing.

## 5. Install

`install_m5.sh --after-closure`: refuses before every declared soak's closure time; checks every incoming file and the
main recorder's modules against pins; replaces the sync script under the sync's own lock; hashes the main and aux
recorders' files, units, drop-ins and MainPIDs before and after (any difference rolls everything back).
`--rollback` removes the unit and code and restores the sync script; recorded m5 data and seals stay.
Harness: test_install_m5.sh (11 checks, scratch tree, stub systemctl), to run on the box at staging.

Proposed time: after the soak closure (2026-11-22 16:04Z) and the 2026-11-23 00:35Z upload; before it, a 1-2 h staging
run of the m5 process on the box into a scratch namespace to measure CPU, memory and rates under the box's load.  The
first complete hour is the first full hour after the service starts (the window running at the start is joined late).
