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
- **Usability check:** `m5_windows.py` (read-only, on demand) applies the operator's rule (revised after QMS #194 R1):
  the book of both SUBSCRIBED tokens (the epoch's `sent` record; an epoch without its `open` record or a two-id
  subscription is rejected) is valid at W+5 and at W+295, and every hole of that validity intersecting [W+5, W+295] is
  marked.  Marked ends: a `close` record; a recorded pm loss interval (raw_replay's rule: all books of the session
  invalid from first_t, valid again only at a snapshot after last_o / last_t); an undecodable or unparseable message
  (its epoch's books invalid until the next snapshot).  Unmarked: an epoch's end without a close record.  An unclosed
  epoch whose last record is after W+295 leaves no hole in the required interval.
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

`install_m5.sh --after-certificate` (revised after QMS #194 R2, R3):
- gate: refuses unless the latest declared soak is certified (`soak/certificate_<t0>.json` with that declaration's
  configuration.identity and a verdict starting "certified", written only after the reviewer's certificate), every
  declaration's closure time has passed, and at least one declaration exists;
- checks every incoming file and the main recorder's modules against pins; replaces the sync script under the sync's
  own lock;
- guard: the main and aux units' fragments and every effective drop-in (systemctl FragmentPath, DropInPaths), the main
  recorder's code and both running MainPIDs, before and after; an unreadable input or a recorder not running refuses;
  a difference after the install is an INCIDENT (m5 rolled back, exit 2; the main/aux change is not undone by it);
- `--rollback` stops m5 and verifies it stopped before removing its unit and code, restores the sync script, checks
  every step and reports ROLLBACK INCOMPLETE otherwise; recorded m5 data and seals stay.
Harness: test_install_m5.sh (22 checks, scratch tree, stub systemctl), run on the box as root after the gate.

Order (QMS #194 R2, R4): the soak's own obligations first and unchanged (the E4 Drive-only restore of one soak day per
namespace stays inside the soak interval; closure; final upload and seals; R2 finalization; the S6 report committed and
uploaded; the certificate).  Then the harness and a 1-2 h staging run of the m5 process on the box under the real unit
sandbox and the rv4capture identity into a scratch namespace (NamespaceLock's open/fsync of /srv/rv4prod/raw, session
creation, durable writes, stop/restart, rollback; measured CPU, memory, disk and upload headroom and the effect on the
main and aux recorders, also for t3.small), reported before the install.  The first complete hour is the first full
hour after the service starts (the window running at the start is joined late).

## 6. Review record

- QMS #194 (2026-11-16, fresh session, gpt-6-astra, static review of b317ee5): REVISE.  R1 m5_windows.py passed
  edge-crossing unmarked gaps (an unmarked hole from W+2 to W+10, or from W+290 to W+299, was outside its "inner"
  test), inferred the tokens from the books that arrived, and only listed loss evidence; R2 closure time and a
  scheduled upload are not completion evidence: defer staging and the install until the soak is certified, fail
  closed without a declaration; R3 the guard missed ordinary unit drop-ins, and the rollback neither verified that m5
  stopped nor checked its steps; R4 stage on the box under the real sandbox after the gate.  Non-blocking: section 4
  is an operator disclosure, causation not isolated; 1.44 / 1.51 are stream ratios, not host-load ratios.
  Revision 1 (cda410b): R1 (m5_windows.py, 13 tests incl. the three counterexamples), R2 (the certificate gate; this
  order), R3 (guard and rollback; harness 18 checks), R4 (this order; staging not yet possible).
- QMS #194 revision 1 (same session, gpt-6-astra, static): APPROVE WITH CHANGES; the edge-crossing cases fixed, the
  unclosed-epoch policy (counts to its last record; W+299 usable, W+294 not) accepted, the order accepted, E4
  remark withdrawn, section 4 stays an operator disclosure.  Bounded changes, made: (1) a span ended by an
  invalidation excludes its end, so a loss or malformed message exactly at W+295 fails, with or without a later
  snapshot (new test; it fails on cda410b's m5_windows.py); (2) rollback needs positive evidence that m5 runs no
  process (LoadState loaded or not-found, ActiveState inactive or failed, MainPID 0, every query successful) before
  removing its unit and code, reports a failed disable, and keeps unit and code on any unknown; the guard checks the
  DropInPaths query and every hash; (3) the certificate's t0 must equal the declaration's.  Harness 22 checks
  (+ stale certificate, DropInPaths failure, failing m5 queries while running, rollback with nothing installed).
  Conditions kept: the harness and the staging run only after the certificate, reported before the install.

## 7. Operator go without a certificate (2026-12-04)

The operator gave the go ("You have the go", 2026-12-04) to install m5 now.  The situation differs from section 5:
the soak of 2026-11-15 failed on the missed S4, so no certificate will exist, and the main and aux recorders have
been stopped on the operator's order since 2026-11-27 17:36Z (they stay stopped until the operator says otherwise).
Changes, everything else as approved at QMS #194 revision 1:

- **`install_m5.sh --operator-go`**: skips the certificate gate (logged as "gate skipped on the operator's go").  The
  guard accepts a main or aux unit that is known stopped (MainPID 0 and ActiveState inactive or failed; any other
  state with MainPID 0 refuses) and records it; the before/after comparison is unchanged, so a main or aux start or
  stop during the install that persists to the final snapshot is an INCIDENT (m5 rolled back, exit 2); a start
  followed by a stop between the two snapshots is not detected (QMS #274 Q1).  `--after-certificate` behaves as
  before.
- **Waiver of #194r1's condition** ("harness and staging only after the soak certificate, reported before the
  install"): the soak of T0 2026-11-15 missed its mandatory S4, so the certificate will never exist; on the
  operator's go the harness ran on the box without it and the staging run is the first hours of the real install
  (below).  Recorded here as an explicit replacement (QMS #274 Q4).
- **m5 records spot and Binance trades itself**: the unit drops `--no-spot --no-binance-trades` and adds
  `--spot-throttle-ms 50` (the main recorder's value), so the m5 data stands alone while main and aux are stopped.
  Both feeds are public; m5 still has no credentials file and no reference feed (the Chainlink settlement reference
  is not recorded while main is stopped; outcomes are, by the outcome ledger).  If main runs again, spot is recorded
  twice (harmless; can be switched off with a unit change).  Spot lifecycle rows go to the legacy log, which m5 does
  not write; the spot data itself and its connection records are in the raw streams.
- **Disk guard for m5**: rv4prod-watch guards only main and aux.  `m5_diskguard.py`, run every minute as root by
  `/etc/cron.d/rv4-m5-diskguard`, stops m5 (`systemctl stop --no-block`) below 6 GB free unless it is known stopped,
  logs to syslog, never deletes.  Installed before m5 starts (both modes); `--rollback` removes it only after m5 is
  positively stopped.  It measures `/`; /srv/rv4prod/raw is on the same filesystem (findmnt 2026-12-05: both
  /dev/nvme0n1p1 ext4).  If it fires, confirm the stop from systemd (the guard logs only the request).  If a preflight
  refuses because a guard file already exists, establish who owns it before following the "use --rollback first"
  hint: `--rollback` removes both guard paths without checking their hashes (QMS #274).
- **Harness**: 29 checks (+ E4 guard files; O1-O6 operator go: stopped main/aux accepted and recorded, rollback,
  main starting during the install = INCIDENT, MainPID 0 but not known stopped = refused, certificate mode unchanged,
  guard already present = refused).  It stubs systemctl: it exercises neither cron nor a low-space stop.
- **Staging**: main and aux are stopped, but the nightly sync, the quality jobs and the watch timer still share the
  host.  The 1-2 h staging run is the first 1-2 h of the real install: CPU, memory and disk growth measured, the
  control and manifest records inspected (raw frames of both spot venues and Binance trades, `reference_feed_disabled`),
  the first complete UTC hour checked with m5_windows.py; acceptance stays open through the first md5-verified
  nightly sync of namespace m5; any failure -> `--rollback` and a report.
- **Load with spot and trades**: main's spot streams wrote 0.16 MB/s uncompressed (2026-10-15); with Binance trades
  m5 is estimated at ~5-7 GB/day compressed (to be measured), kept on the box ~1-2 days by the nightly sync.
- **Review and install record**: QMS #274 (2026-12-05, fresh session, gpt-6.2-astra, static review of 1fd4025..b2173c4):
  APPROVE WITH CHANGES; the changes were these notes (Q1 claim narrowed, the waiver recorded, the filesystem mapping
  checked, the guard-ownership caution, acceptance open through the first nightly m5 sync).  Harness on the box
  2026-12-05: 29/29.  Installed `install_m5.sh --operator-go` 2026-12-05 09:33:13 UTC (main and aux unchanged,
  inactive; 21 guarded items); first session 1796463194_af076beb; m5 records PM btc-updown-5m, BIN, CB, BIN_TRADE;
  ctrl states reference_feed_disabled and legacy_log_disabled.
