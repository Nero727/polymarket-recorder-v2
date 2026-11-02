# Remaining accuracy items after the restore stage — design for review (QMS #129)

Astra's #126 list, items still open after the restore test and stage 3: (A) routine book validation (#126.1),
(B) coverage and provenance per hour (#126.2), (C) chain-recovered settlements as a separate dataset (#126.4-6),
(D) repeated restores (#126.3, "monthly and after format/restore changes").  Every tool is read-only on the raw tree,
runs at the lowest priority in a capped scope on the box, writes its own outputs once, and uploads them to Drive
"Recorder v4 quality/<kind>".  Nothing changes the recorders.

## A. Book validation, routinely (#126.1)
Tool: the approved part-1 pipeline (quality-pipeline branch: `segments.py`, QMS #112/#113; G10 evidence via
`g10_bound.py`), unchanged.  It labels per asset-epoch every valid segment, gap, loss bracket, reset/rebase and
unvalidated interval, and per window the exposure split valid / quarantined / excluded / unknown.
Where it runs is a resource decision (section A2); the operator has ruled out heavy jobs on the workstation.
- **A1 Unit:** one UTC hour H of one main session, viewed with one context hour on each side (H-1..H+1, local
  chunks), run at H+2:50 for H, so every chunk is final and still local (24 h retention).  Output
  `segments_<session>_<H>.json` (segments, exposure of the windows that start in H, reasons).  G10 evidence per view
  when A2 allows it; without G10 a window is reported `valid_unqualified` (the approved rule), never qualified.
- **A2 Resources:** the box (t3.small, 2 vCPU, 1.9 GB) runs at ~30-60 % of its CPU and has ~0.6-0.8 GB available;
  see A3 and A4.
- **A3 Measurement (2026-10-16, on the box, scope MemoryMax 400M / CPUQuota 50 %, nice 19, idle I/O):** segments.py
  (the box copy equals quality-pipeline HEAD, sha256 81dda7c1...) on a 3-hour view of session 1792070252_3cfb1ec8
  (2026101608..10, symlinks to the local chunks): exit 0, user CPU 481 s, wall 16 min 17 s, peak RSS 220 MB;
  11 windows reported, 10 valid_unqualified ("no G10 evidence"), 1 not inside the view.  G10 (g10_bound.py) peaked at
  0.63 GB per 3-hour view on the workstation, more than the box can spare (~0.6 GB available).
- **A4 Plan (operator's default: no cost, no downtime):** segments hourly on the box as in A1, without G10, in a scope
  capped at 400 MB and half a core (about 8 min CPU per hour); every window stays valid_unqualified by the approved
  rule.  G10 is added only if the operator chooses a larger instance; then the same unit gains its G10 view.

## B. Coverage and provenance per hour (#126.2)
`coverage.py`, hourly (like timing.py) per namespace and session, for the previous complete hour, one streaming pass
over the hour's chunks (manifests checked as in timing.py; a mismatch makes the hour FAILED).  Output
`coverage_<ns>_<session>_<H>.json`:
- **Feeds:** per feed (each PM market connection, PMB, Binance spot/trades, Coinbase, the reference feed) the
  connection epochs touching the hour (open / close / reconnect records with receive and monotonic time, the
  subscribed set when recorded), messages per minute, the longest receive silence per epoch, ws/parse/subscribe
  errors, and the uncovered intervals (no epoch open).  Silence is reported, never interpreted as loss.
- **Declared losses:** the sink's drop/unwritten counters and loss records of the hour (none expected; any is listed).
- **Markets:** windows of the hour registered vs expected (the registry census), subscriptions sent per window.
- **Versions:** build sha, envelope version, args, sources_sha256, python and host from the session manifest; a change
  inside an hour (a new session) is listed with both sessions.
- **Clock evidence:** a pointer to the hour's timing evidence (T4 chrony samples, already hourly); the watchdog's
  `chronyc tracking` lines (in the root-only health log /var/lib/rv4prod_health) are extracted once a day by a new
  root cron line into an ubuntu-readable file (only those lines and their timestamps) and uploaded to Drive
  "Recorder v4 quality/health"; the report itself needs no new privileges.
Coverage is descriptive: it states what was connected and received; it does not certify completeness.

## C. Chain-recovered settlements (#126.4-6)
`chain_recovered.py` runs after each chain-check window is published, from that window's files only (its result and
its RPC evidence file; no new chain calls), and writes `chain_recovered_<wts>.jsonl` plus a header record:
- **Scope:** only the OrdersMatched logs of buckets that are MISSING_CERTAIN for the union (missed by both captures)
  with a corroborating receipt; per-source misses are listed by reference, not copied.  NO_CERTAIN_MISS, undecided and
  INCONCLUSIVE windows produce no records.  The header repeats the window's sampled status; nothing is a loss rate.
- **Identity per record (raw, no rounding):** chain id 137; exchange address and topic0 with the label
  "CTF exchange V2 OrdersMatched"; tx hash, tx index, log index, block number and block hash (finalized at the check);
  the raw topics and data words (side flag, token id, makerAmountFilled, takerAmountFilled as integers); the token's
  market slug and outcome leg from the registry; the evidence file name and sha256 and the provider agreement.
- **Derived fields, labelled as such:** `taker_side` (the taker order's side flag: 0 = BUY, 1 = SELL, as the exchange
  records it), `shares` and `usdc` as exact decimal strings (6 decimals), `price` as the exact fraction
  usdc/shares in lowest terms plus its decimal to 6 places marked rounded; `block_time` is the block header time
  ("block time, not execution time").  Unknown and left null: fees (not in OrdersMatched), the maker orders, the
  notification grouping, the time the trade was matched off-chain.
- **Dedup / aggregation:** one record per (tx hash, log index); never aggregated; a later run never rewrites a file.
- **Use:** a separate dataset next to the recorded trades; never merged into books, never into last_trade_price
  streams, never used to repair anything.

## D. Repeated restores (#126.3)
A monthly cron (the 3rd, 03:30 UTC) runs `restore_test.sh day:<D>` for the newest day D whose seals are complete in
both namespaces and whose next seals exist; if no such day exists, the namespace-scoped day restores of the newest
complete seals.  Also by hand after any change of the chunk format, pmb_ref's format or the restore tool.
Results go to Drive "Recorder v4 quality/restore" as today; a failure is reported in the log and the next status.

## Questions for Astra (#129)
1. A: is the hourly 3-hour view acceptable as the unit (vs the day view), and is "segments without G10 =
   valid_unqualified" the right interim when G10 cannot run on the box?
2. B: anything required for provenance that this omits?
3. C: is the record schema and the scope (union certain misses only) correct under your #126.4-6 constraints?
4. D: is the monthly choice of day sound?

## Implementation (built for code review #130; response to #129 R1-R6)
- **R1 (A):** `segments_unit.py` reports only windows starting in H; validated windows copy segments.py's per-leg split
  unchanged (valid_unqualified = otherwise-valid time without G10; quarantined/excluded/unknown with reasons); every
  other case is `unvalidated` with its reason (run failed, inventory incomplete, context hour missing, not inside the
  view, not reported).  The scope caps wrap segments.py only, so a killed run is still recorded.
- **R2 (B):** `coverage.py` timelines come from evidence only: open/close records and the 30-s heartbeats (a heartbeat
  lists every active feed; absence counts only for feeds the heartbeats track); disagreeing points without a change
  record, and unseeded starts, are `unknown`; seeding from the previous hour's output within 60 s.  Sink deltas need
  two heartbeats, else `unknown`; any input problem gives `input_incomplete` with counts marked as lower bounds.
- **R3:** every output names its inputs (chunk gz sha256, evidence sha256, registry sha256, timing evidence or
  `missing`), the tool's own sha256, arguments and limits; coverage enumerates every session with files in the hour.
- **R4/R5 (C):** `chain_recovered.py` decodes amounts only from the taker's OrderFilled in the saved receipt (asset 0
  = collateral, amounts equal to the OrdersMatched words, side flag consistent), else `withheld`; zero shares give a
  null price; block_time only from a saved header; finality from the result's finalized heads; a header with
  status recovered / no_certain_miss / inconclusive / input_failed is always written.  Tried on 17 real windows: 17
  settlements recovered, all decoded.
- **R6:** caps per job (segments 400 MB / 50 % / 40 min; coverage 300 MB / 50 % / 20 min; chain_recovered 250 MB);
  the shared heavy lock serializes validation and restores (validation skips, restores wait up to 2 h); QMS #130
  Q130-2: a validation is launched only outside 00:00-02:59 UTC and only if its enforced end (RuntimeMaxSec 2400 s)
  falls before 00:00 UTC, checked at every launch; validation needs >= 6.5 GB free; the monthly restore labels a
  namespace-only result `partial` (restore_test.py `scope_coverage`).
- **Own additions:** the chain check records each source's `capture` span inside its receive interval (additive,
  outcomes unchanged) after its first window scored the backup as missing 906/906 while the backup had started 26
  minutes into that window's receive interval; its coverage labels show it.  The daily chrony extract is a root cron
  file running `health_chrony.sh` (only the time and the chrony CSV of each health line).
- **#130 fixes:** Q130-1 coverage verifies every chunk before reading it (only verified chunks count), makes every
  timeline of a session-hour with any input problem `unknown` for the whole hour and never seeds from it; it records
  manifest and seed-file sha256 (R3).  Q130-2 as above.  Q130-3 chain_recovered formats amounts and the 6-place price
  with exact integer arithmetic (half-even); unreadable evidence gives an `input_failed` header (R5).

## A5. G10 on the t3.small (QMS #133 design; operator 2026-10-17)
Context: #132 recommended C (t3.small, G10 retroactively plus a weekly sample).  Measured on the box (2026-10-17, one
3-hour view): G10 via g10_bound.py takes 6.6 min CPU and 426 MB peak (not the 0.63 GB of the workstation estimate), so
the operator chose to try G10 hourly on the t3.small behind a memory admission check, with C as the fallback.
- **Same view:** segments_unit.py runs g10_bound.py (approved, unchanged) on the unit's own 3-hour view first (the
  binding requires identical files), then segments.py with `--g10-evidence` of that file; windows are qualified,
  quarantined or unqualified by the approved rules; the evidence file is kept and uploaded with the result.
- **Limits:** its own scope: MemoryMax 500 MB, no swap, CPUQuota 50 %, RuntimeMaxSec 1800 s, nice 19, idle I/O; the
  unit admits a launch only outside 00:00-02:59 UTC and only if both enforced ends (G10 1800 s + segments 2400 s +
  margin) fall before 00:00 UTC; the shared heavy lock serializes it with restores.
- **Memory admission:** G10 starts only when MemAvailable (/proc/meminfo) >= 900 MB at launch.  Otherwise the whole unit
  is deferred (nothing written) and retried by a later run; a unit whose hour is older than 18 h and still not
  admitted runs segments without G10, its windows `valid_unqualified` with the reason "G10 deferred: memory".
- **Failure:** a G10 exit != 0 (incl. a kill at the cap) gives no evidence: segments still runs and the windows carry
  "G10 run failed: <exit>"; the unit records the G10 exit, its peak memory (scope accounting) and the admission value.
- **Review after 48 h:** deferrals per day, G10 failures, peak memory, the recorder's anon and PSI, CPU average.  If G10
  is deferred or failing on more than 20 % of hours, or the recorder shows memory pressure, fall back to C (G10
  retroactively plus a weekly sample) by switching the step off (an argument in segments_hourly.sh).
- **#133 R1/R2 as built:** sizes in MiB.  Before each stage (G10, then segments): MemAvailable >= stage cap +
  (recorder cap - current) + (aux cap - current) + sum over running capped scopes of (cap - current) + 300 MiB host
  reserve; else deferred (an hour older than 18 h runs segments without G10).  Before launch and every 2 s during a
  stage: MemAvailable < 300 MiB or the recorder's memory PSI "some avg10" >= 5 % kills the stage's named scope, writes
  OUT/G10_OFF (fallback C until removed by hand) and defers the unit.  Scope names are unique per launch.  The hourly
  job starts units while it is younger than 25 min (up to 3), and stops at the first deferral.
- **#134 fixes:** the segments admission applies to every hour (an hour never admitted is recorded `unvalidated` only
  after 19.5 h, before its chunks age out); required memory readings fail closed (missing recorder cgroup, uncapped or
  unreadable limits, missing PSI -> defer and G10_OFF; a stopped aux unit counts as no headroom); pressure is checked
  immediately before every launch; on a stop the fallback is written first, the named scope (uuid-unique) is killed
  and confirmed empty, else exit 4 and segments_hourly.sh starts no heavy work while a stage scope still runs; the G10
  evidence is archived only with a completed result; every window carries the unit's G10 status.
- **#182r1 fix (G10 telemetry race):** a listed, non-required scope whose memory files fail to read counts as
  vanished only when its cgroup is seen gone within 0.6 s; otherwise, and for required readings, fail closed as
  before.  On 11-01 22:27 a union scope ending latched G10_OFF.  Details: DESIGN_SOAK.md, the #182 revision;
  install_g10race.sh.

## A6. Validation worker (QMS #137; operator 2026-10-18)
Context: with G10, one unit (G10 then segments) takes 29-31 min at half a core.  The hourly runner started units only
in its first 25 min, so it did about one data hour per clock hour and the lag grew ~3 h/day.  Four of six runs on the
morning of 2026-10-18 completed G10 and were then refused before segments, so their evidence was discarded.  In all four,
G10 ended while the :07 timing job's capped scope was running; the deferral reason was not logged.  #137 approved
P3 -> P2a -> P1 with conditions R1-R5.  Built:
- **P3 / R5 (decision log):** every unit decision is one line in `segments/decisions.jsonl`: UTC time, session,
  hour, attempt id, stage, outcome, reason, admission components incl. each competing capped scope with headroom,
  the fallback state, wait seconds, stage wall times and `g10_discarded`.  It rotates once at 5 MB.
  segments_hourly.log rotates once at 20 MB.
- **P2a / R3 (bounded wait):** after a completed G10 stage the unit confirms that stage's scope is empty (30 s, else
  exit 4).  If the segments admission is refused while this run holds evidence, it waits up to 10 min, polling every
  15 s with no stage running.  Every poll re-checks pressure and telemetry (a reason persists G10_OFF and defers, as
  before any launch) and the launch cutoff, and the admission is recomputed.  Before segments.py starts, the view's
  source files (size and mtime of every symlink target and of the session manifest) must equal those taken when the
  view was built, no chunk file may have appeared for its hours since, and >= 6.5 GB must be free; otherwise the unit
  defers and the evidence is discarded.  Without
  evidence a refusal defers at once, as before.  The approved 18 h / 19.5 h branches are unchanged; they apply on
  memory refusal only.
- **P1 / R1, R2, R4 (worker):** cron every 10 min.  A run yields at once if a restore is waiting, takes the heavy lock
  with -n, and starts new units only while it is younger than 40 min, at most 3 per run; then it releases the lock.
  - Before every unit it re-checks: no waiting restore, >= 6.5 GB free, a successful scope query with no
    rv4-g10/rv4-seg scope.  It then recomputes the oldest pending hour.
  - A deferred, not-ready or failed hour backs off for 20 min; two consecutive deferrals, exit 4 or an error end the
    batch.
  - Restore handoff: restore_test.sh writes `.heavy.want` (its PID) while it waits up to 2 h for the lock and removes
    only its own flag; a flag older than 3 h is ignored.  The worker starts nothing while the flag is fresh.  (The
    bound given at #137 is corrected under the #138 fixes below.)
  - Session-hours that left the 20 h window without a result get an explicit `unvalidated` record via
    `segments_unit.py sweep`, under the lock.
  - Uploads only when something new was written, or after a failed upload.
  - Views of a killed unit older than 3 h are removed under the lock; backoff marks older than a day are deleted.
- **Not built:** P2b (evidence kept across runs), P4 (scheduling coordination with the light jobs), P5 (CPUQuota 100 %,
  fewer replays) and a shared admission budget for all quality jobs.  They wait until the decision log shows whether
  they are needed.
- **CPU (#137 correction):** during catch-up about two units per clock hour run, i.e. ~0.5 vCPU for validation alone,
  above the t3.small's 0.4 vCPU host baseline (Unlimited credits).  At steady state it is one unit per data hour, the
  same as before.
- **#138 fixes (REVISE Q138-1..3):**
  - Q138-1: one session-hour per unit call (`--session`, now required), so the gates (off switch, waiting restore,
    disk, live scopes, lease) apply between any two units, also between two sessions of one hour.  A finished
    segments stage's scope must be empty (30 s), like G10's, else exit 4.  Every attempt counts toward MAX_UNITS.
    Handoff bound for a waiting restore, with backstops: G10 1800 + 300 + ~105 s, 30 s, wait 600 s, segments
    2400 + 300 + ~105 s, 30 s, upload 300 s: <= ~100 min of its 2 h.
  - Q138-2: the sweep runs inside the batch, after the same gates, bounded by 48 records, the batch deadline, a
    waiting restore and the disk reserve, streamed and resumable.  (Its seal discovery is replaced by #138r1 below.)
  - Q138-3: G10 labels: "evidence produced" (G10 completed), "evidence used" (passed to segments.py and archived with
    the result), "evidence passed; segments run failed", "evidence produced, not used (segments not admitted)"; the
    sweep says "no completed validation (aged out)" and does not claim that G10 never ran.
  - Decision records always carry the common fields (utc, session, hour, attempt, stage, outcome, reason, admission,
    fallback, waited_s, wall_s, g10_evidence_held, g10_discarded, unit_wall_s); stages may add their own.
  - rollback_worker.sh (installed with the worker): writes `.worker_off` (no new batch or item), takes the heavy lock
    (up to 3 h), requires a successful scope query with no stage scope, then restores the saved files and crontab
    and removes the switch.  install_worker.sh refuses to run while `.worker_off` exists.
  - CPU: only wall time is logged; CPUQuota=50 % is a ceiling, so CPU use is not inferred from wall time.
- **#138r1 fixes (REVISE Q138r1-1, -2):**
  - Q138r1-1, a bounded sweep:
    - it runs in its own capped scope (`rv4-sweep-<time>-<pid>`: MemoryMax 200 MB, no swap, CPUQuota 50 %,
      RuntimeMaxSec 300 s), so discovery is bounded in memory and time as well as writing;
    - the batch deadline, a waiting restore, the off switch, the record limit and the disk reserve are checked
      before every seal, every session directory and every record, i.e. also during discovery;
    - the live-scope gate of the worker and of rollback_worker.sh includes `rv4-sweep-*`, so no later item starts
      while a sweep scope lingers;
    - its lines go to the log as they are written (tee).
  - Q138r1-2, durable discovery:
    - every day seal from SWEEP_SINCE (20261016, the first day of hourly validation) is traversed, oldest first and
      at most 2 unaccounted seals per run, until all its session-hours have a result;
    - then `segments/.swept/<day>.json` (with the seal's sha256) marks the day as accounted, and it is skipped from
      then on;
    - a changed seal is traversed again; an unreadable seal is reported on every run and never marked;
    - a day with hours not yet due stays unaccounted;
    - the session directories on the box are listed after the seals (hours not sealed yet);
    - so an hour remains discoverable however long the sweep is deferred, while its day seal exists.
  - Reason text of an aged-out record: "not validated within 20 h (backlog, repeated deferral, or before hourly
    validation started)".
- **#138r2 fix (REVISE Q138r2-1):** open (unaccounted) seals are attempted in rotation.
  - A call starts after the day it attempted last (`segments/.swept/.cursor`) and wraps around; every attempt
    counts toward the 2 per call, failed or not.
  - So malformed seals are reported and retried on every pass, never marked, and can no longer keep a later valid
    seal from its turn.
  - (#138r3-1) A marked seal counts as accounted only while its content still has the marked sha256: every call
    hashes every in-scope seal again, so size and mtime prove nothing.  A changed seal is open again.  The sweep reads
    a seal once and hashes and parses the same bytes.
  - halted() runs before every seal is hashed, before every open seal is parsed, before every session directory and
    before every record (#138r3 N2).  Every open seal is attempted within ceil(open / 2) calls that no limit ends
    early (N1).
  - SWEEP_SINCE now also applies to the hours found in the session directories on the box.
- **Patch 1 (QMS #140; found 2026-10-18 in the first worker runs):**
  - The hour check `ls "$sd" | grep -q "_${HOUR}_"` ran under `set -o pipefail`.  When grep exits at its first
    match, ls can get SIGPIPE (exit 141), so the pipeline failed at random (box: 141 in 3-4 of 5 tries per hour)
    and hours that HAVE chunks were skipped.
  - The runner had this since QMS #129.  It explains "nothing pending" while hours had no result, e.g.
    2026101722-2026101804 of session 1792238196_b6ad44f2.
  - The fix: a pipe-free check, `find "$sd" -maxdepth 1 -name "*_${HOUR}_*" -print -quit`.  Harness case N (4,000
    files in the session directory) fails on 2f4eb2d and passes here.
  - Skipped hours either get validated later or are recorded explicitly by the sweep.
  - Installed by install_worker_p1.sh (only segments_hourly.sh).

## A7. Box memory: the aux watch, and swap for validation only (QMS #144; operator 2026-10-18)
- **Operator:** "move what you can to the swaps", then: "make it work with the resources given" (no larger instance).
- **Measured** (the watchdog's minute health log, from the restart 10-17 11:56):
  - Both recorders' anonymous memory follows a flattening curve.
    - Main: 41 MB at start, 255 MB after 27 h, lately about 1 MB/h; its cap is 527 MiB.
    - Aux: about 0.75 of main.  It reached its 200 MiB cap and was OOM-killed on 2026-10-18 14:33:34 UTC after 26.6 h.
  - That restart: systemd restarted it at 14:33:39, and the open chunks were recovered.  The gap from the old session's
    last envelope to the new one's first was 8.8 s (window 14:30, hour 14).  After the restart the aux was back at
    42 MB within 27 minutes.
- **#144 APPROVE WITH CHANGES** (R1-R4): both recorders keep swap off.  Swap is used for validation only, through a
  separate, guarded trial.
- **R1, built here: aux_mem_watch.py.**
  - It runs as root from /etc/cron.d/rv4-aux-mem-watch, every 5 min at minutes 2, 7, ..., so never within 2 min of a
    quarter hour.
  - When aux anon >= 170 MiB: a clean `systemctl restart`, then a check that capture resumed (a new session whose pmb
    and spot chunks have a first envelope and keep growing within 120 s).
  - It does not restart when:
    - the unit is not active (it never starts a stopped unit, e.g. one the disk guard stopped);
    - free disk is below the aux guard plus 0.5 GB;
    - a planned restart happened less than an hour ago.
  - Every interruption is recorded, with the streams, the gap (envelope times) and the windows and hours it
    overlaps.  The kinds are planned_start, then planned (restart rc, resumed), unplanned (cause from the journal,
    e.g. oom-kill), inactive, and planned_incomplete (a run that died mid-restart).
  - Records go to /var/lib/rv4_auxwatch/interruptions.jsonl, with a readable copy in
    rv4_quality/health/aux_interruptions.jsonl.
  - The main recorder is never touched; only a warning is printed when its headroom is below 100 MiB.
  - Nothing reads namespace second as complete: the reader refuses trades_tape_backup and binance_trades, and
    coverage and the chain check describe the capture as it is.
  - The 14:33 OOM is backfilled once after install (`--backfill`).
  - The leak diagnosis stays a separate task.
- **Read-only check on the box** (2026-10-18 ~15:40 UTC, nothing written): unit state, aux 41 MiB and main 248 MiB
  anon.  The 14:33 gap computed from the real sessions is 8.8 s (window 1792333800), and the journal cause reads
  oom-kill.
- **Next (R2-R4):**
  - segments at 300 MiB without swap;
  - a separately guarded G10 trial with bounded swap: device IO and both recorders' guards, aggregate swap
    reservation, no restore during the trial, numeric bounds fixed in advance, and a rollback that stops the active
    scope.
- **#145 REVISE (R1) fixed: persistent reconciliation.**
  - Every interruption (planned, planned_incomplete, unplanned, inactive, and a restart that did not resume) stays
    open in the state until both boundaries are known.  Each run reconciles every open one, whether or not anything
    else changed.
  - The start is the old session's last envelope time (start_bound `envelope`).  While that is unreadable, it is the
    previous check, or for a backfill the old session's start (start_bound `previous check`).
  - An interruption resolves with the first later session that has a first envelope in every stream and is
    capturing: envelopes within FRESH_S = 300 s, or a later session exists.
  - While unresolved, an `open` record gives the conservative windows and hours through the current run, each time
    they grow.  On resolution, a linked `resolved` record gives the final gap.
  - The restart of an interruption that is already open (e.g. an inactive unit) is not a second interruption.
  - Q1: the restart trigger counts anon + kernel + shmem, not anon alone.
  - Framing corrected: the cron offsets avoid quarter hours only at the start; a shutdown can cross one.
  - Stalls inside a running session remain coverage.py's to report.
- **End-to-end dry run on the box** (2026-10-18 15:38 UTC, records into /tmp, removed; no restart, aux at 46 MiB):
  - a baseline run;
  - a backfill of the 14:33 OOM;
  - a second run that resolved it: gap 8.8 s, start_bound envelope, nothing left open.
- **#145r1 REVISE (R1, R2) fixed.**
  - R1: an interruption whose old boundary is unknown is never closed.  The new boundary is persisted once known, a
    linked `open` record gives the conservative coverage (fallback start through the new boundary), and `resolved`
    follows only when the old boundary becomes readable.
  - R2: when the resolving session is not the newest, its own end is opened as a chained interruption in the same
    reconciliation, so sessions A -> B -> C between two checks give two interruptions, A->B and B->C.
  - Both are tested, and the box dry run repeated (15:42 UTC): the 14:33 OOM resolves, 8.8 s, nothing open.
- **R2-R4, built for code review QMS #146: segments at 300 MiB, and the guarded G10 swap trial** (segments_unit.py;
  install_worker_p2.sh replaces only that file, under the heavy lock).
  - Segments: MemoryMax 400 -> 300 MiB, no swap (measured peak 220 MB).
  - The trial is OFF until OUT_DIR/G10_SWAP_TRIAL is written by hand: {"phase": "baseline" | "trial", "units": n}.
    It ends after n logged stages of that phase, or at once when G10_SWAP_TRIAL_FAILED exists.  A malformed flag
    means no trial.
  - **Baseline phase** (fresh baseline, R4): the normal caps (G10 500 MiB, no swap), with the trial's monitor measuring
    only.
  - **Trial phase:** G10 at MemoryMax 300 MiB with MemorySwapMax 512 MiB.
    - Admission is the unchanged RAM formula at 300 MiB, plus SwapFree >= 512 + 256 MiB.  With less free swap the
      unit runs the normal caps and does not count.
    - One swap stage at a time: worker stages are serialized by the heavy lock, which the restore test also takes, so
      no restore runs concurrently (R2).  No other job uses swap.
  - **Monitor (StageWatch), polled with the memory checks every 2 s of the G10 stage.**  In the trial phase each
    bound stops the stage (fail closed):
    - either recorder's io stall (its cgroup io.pressure "some" total) > 500 ms over 10 s (5 %);
    - the root device (nvme0n1, shared with the recorders) busy > 80 % over 10 s (io_ticks);
    - either recorder's memory PSI some avg10 >= 5 %;
    - either recorder's newest open chunk older than 60 s (liveness);
    - any of these readings missing (e.g. a stopped aux unit).
    A recorder cgroup recreated by a restart starts its io window again, so it is not read as a stall.  The scope's
    memory.peak and memory.swap.peak are kept.  In the baseline phase, breaches are only recorded.
  - **Stop, failure and rollback (R3, R4):** a stop persists G10_SWAP_TRIAL_FAILED first (not G10_OFF), then the
    existing stop path kills the scope and confirms it empty.  The unit is deferred, with no result written, and is
    retried later with the normal caps.  A G10 exit != 0 under the trial does the same.  So no later stage uses swap,
    and the old caps and admission apply again.
  - Every trial or baseline stage appends one line to OUT_DIR/g10_swap_trial.jsonl (fsync), bound to the session,
    hour, attempt, tool sha256 and caps, with rc, stop reason, wall time and the metrics.  The decision record of the
    stage carries a summary.  A stop reason on a deferred unit is recorded as before; stale G10 evidence cannot be
    reused (the evidence path is the run's own temporary file).
  - **#146 R1, the order of failure handling.**
    - A failed swap stage latches G10_SWAP_TRIAL_FAILED BEFORE the trial log is written.  A stop latches it inside
      the stop path, before the kill.
    - A trial-log failure is unavailable evidence: in the trial phase it latches the trial off, keeping the first
      reason.
    - If the trial cannot be switched off, the unit returns deferred_scope_alive (the worker stops all work, exit 4).
      So does a scope not confirmed empty, whatever the logging did.
  - **Acceptance bounds, fixed before the trial:** compare the 3 trial stages with the 3 baseline stages.  Adopt only
    if all of these hold:
    1. no stop, no G10_SWAP_TRIAL_FAILED, and every trial stage produced evidence (rc 0) within G10_MAX_S;
    2. for each recorder: io_stall_us per stage <= max(2 x the baseline maximum, 200 ms), and io_stall_max_window_us
       <= 250 ms;
    3. dev_util_max <= max(the baseline maximum + 0.20, 0.50);
    4. both recorders' mem_psi_max < 1 %, and live_age_max_s <= 15 s;
    5. no recorder restart or OOM during a trial stage (planned aux restarts are recorded by aux_mem_watch and are
       excluded, with the stage repeated);
    6. the live capture during each trial stage is not worse than during the baseline stages (#146 R2).
       - "During" means the stage's execution interval [stage_start_utc, stage_end_utc], which is logged with the
         contemporaneous capture hours (capture_hours) and sessions (capture_sessions, start and end, dev and
         second).  These are distinct from the historical input session and hour being validated.
       - Compared, for both namespaces and every affected stream (PM in dev, PMB in second, BIN_TRADE in dev and
         second), over the capture hours that overlap the stage intervals, trial versus baseline:
         - bin_continuity delay_ms p99 of dev and second <= the baseline p99 x 1.25 + 20 ms, and max <= 2 s;
         - coverage: no unknown or disconnected span of these feeds that overlaps a trial stage interval, unless an
           equal one overlaps a baseline stage interval;
         - receive gaps (coverage's longest gap per epoch) inside the stage intervals no longer than the baseline's.
    Three swap stages are an initial experiment.  Adoption (making the trial caps the default) is a separate change
    with its own review.
  - **Read-only check on the box** (2026-10-18 ~16:15 UTC, no write, no stage): SwapFree 4022 MiB; need at 300 MiB =
    846 vs MemAvailable 1148.  7 polls of StageWatch: no breach, device busy 0.1 %, liveness ages <= 0.1 s, PSI 0.
- **#146r1 REVISE (R1) fixed.**  My #146r1 claim that "a failed swap stage latches first" was false: the evidence was
  removed before the latch.  Now:
  - the latch is persisted first;
  - removing the run's own evidence file (discard) and the existence check (safe_is_file) cannot raise;
  - the view's temporary directory is cleaned with ignore_cleanup_errors;
  - so no cleanup failure can bypass the latch or the scope wait, or turn deferred_scope_alive into exit 1.
  Tested: a PermissionError on removal still latches, defers, and keeps the scope wait (deferred_scope_alive).

## A8. Box services (operator 2026-10-18; QMS #147 Q3)
- **Found:** an inventory taken before any further memory work showed services left over from before v4 still
  running.  They had run since the 2026-10-17 power-offs (07:15, 11:54 UTC), because they were enabled at boot:
  - recorder_v2.service: the old book recorder, writing /var/lib/polybot_recorder/raw at ~1.8 GB/day;
  - trades_sidecar.service: Polymarket's public trades, to /var/lib/polybot_recorder/trades_raw, ~40 MB/day;
  - idle docker/containerd (no containers), multipathd, ModemManager, udisks2 and fwupd.
  In total ~110-120 MiB RSS.  I had relied on a note that v2 stayed stopped instead of checking.
- **Done ~17:10 UTC** (operator yes):
  - stopped and disabled recorder_v2, docker(.socket), containerd, multipathd(.socket), ModemManager and udisks2;
    fwupd (a static, on-demand unit) stopped;
  - deleted v2's raw/ (2.3 GB).
  - MemAvailable +60 MiB at once; free disk 13.75 GB.
- **Kept:**
  - trades_sidecar: an independent record of venue trades.  It shares only v2's code directory (/opt/recorder_v2,
    unchanged), with no unit dependency on recorder_v2;
  - recorder_v4's legacy-format log in /var/lib/polybot_recorder/raw_v4;
  - amazon-ssm-agent and snapd.
- **Feed discontinued:** Drive "Task 7 GM Data" (sync_task7.sh) no longer receives v2 book files (recorder_*.jsonl.gz of
  /var/lib/polybot_recorder/raw) from 2026-10-18 17:10 UTC.  The v4 legacy-format book files (raw_v4) and the venue
  trades (trades_raw) continue unchanged.  The script skips absent files, so nothing fails.
- **Verified:** no unit depends on the disabled ones; all of them stay disabled after a reboot; recorder_v4,
  recorder_v4_aux, trades_sidecar and rv4prod-watch.timer are enabled.
- **Next:** a check after every boot that flags unexpected services (QMS #147 Q2, item b).

## A9. Operations batch 1 (built for QMS #148; QMS #147 Q2 b, f, g and the added items)
- **Safe recovery after the aux disk guard** (aux_mem_watch.py):
  - an aux unit is started again only if all three hold:
    - rv4prod-watch's aux_disk_guard_stop record lies within 300 s before the unit became inactive;
    - free space on / is >= 8 GB (the guard's 6 GB + 2 GB, so the two never alternate);
    - no HOLD file exists.
  - A unit stopped by hand, or failed, is never started.
  - Records guard_resume_start, then guard_resume (rc, resumed); the gap is the `inactive` interruption, resolved as
    usual.
- **Service drift (b)** (service_check.py; hourly at :50 and @reboot, ubuntu crontab; report only).  Against a baseline
  written once at install from the reviewed state (QMS #147 Q3), it reports:
  - new running services (units active for < 10 min are listed as transient, not warned);
  - new enabled unit files (services, sockets, timers);
  - failed units;
  - expected units that are not active;
  - the boot time and the first run after a boot.
- **Local retention margin** (service_check.py): the hours until the aux (6 GB) and main (1.5 GB) disk guards would
  trip if the nightly delete stopped.  The rate is the decline of free space over the last 2-6 h of its own records,
  outside 00:00-02:59 UTC.  Below 24 h to the main guard is a warning.  This states the margin; it adds none.
- **Daily denominators (f, E1)** (rv4_summary.py, run by eligibility_run.sh in its own capped scope).  Written once
  for every day whose 24 hours have labels, per use through rv4_research.select (current mode):
  - items and the 96 windows by state;
  - the chain-check statements of the eligible trade items;
  - the label (file, version, sha256) of every hour, so the counts can be reproduced by a historical read.
  - Uploaded with the labels.
- **Sustained validation evidence (g)** (worker_report.py; daily 23:30 UTC).  For yesterday:
  - the expected session-hours (from the dev day seal) and their outcomes: validated, partly_unvalidated,
    unvalidated with reasons, missing;
  - the G10 statuses;
  - latency from the end of the hour to the result (p50, p90, max);
  - the decisions by stage and outcome, the deferral reasons and the hours the sweep recorded.
- **Read-only checks on the box** (2026-10-18 ~17:45 UTC, outputs into /tmp, removed):
  - service_check: baseline 23 running, 81 enabled; no warning; free 13.7 GB; swap used 45 MiB.
  - worker_report 20261017: 26 session-hours; 20 validated, 5 partly, 1 unvalidated.  G10 evidence used for 19.
    Latency p50 2.8 h, p90 12.8 h, max 18.8 h (the look-back is 20 h).
  - rv4_summary 20261016:
    - book_m windows: 0 eligible, 67 not eligible, 29 unknown;
    - trades_tape_main windows: 28 eligible, 40 not eligible, 28 unknown;
    - eligible trade items: 52 not_checked, 4 checked_no_certain_misses_main.
- install_ops_b1.sh:
  - the watch is replaced atomically under its own lock; eligibility_run.sh under the label lock;
  - the baseline is written once;
  - three crontab lines are added;
  - any failure undoes the recorded changes.
- **#148 REVISE (R1-R3) fixed.**
  - R1, guard recovery.  Accepted only for an `inactive` unit (never `failed`), with exactly one record
    "aux_guard": {"action": "aux_disk_guard_stop", "stop_rc": 0} inside its last lifecycle:
    ActiveEnterTimestamp < record t <= InactiveEnterTimestamp + 2 <= t + 302.
    - A start by anyone after the guard stop moves ActiveEnterTimestamp past the record.
    - A record is used once, persisted before the start.
    - A failed guard stop, two candidates, or an unreadable health log decline recovery.
    - The operator's override is HOLD.  No claim that timing alone proves who stopped the unit.
  - R2, the summary is a one-time current-mode observation.  The stale counts cannot be reproduced from the label
    pins, since a historical read skips the freshness check, so it stores observed_items and stale_hours.
    windows_by_best_state counts any eligible item and is labelled as not complete-window coverage.
  - R3, one locked phase.  install_ops_b1.sh runs every change and any rollback as
    `sudo flock AUXLOCK sudo -u ubuntu flock LABEL_LOCK bash install_ops_b1.sh --locked`, so the aux watch and the
    label runner cannot run from before the first replacement until the commit or the completed rollback.  A lock not
    obtained changes nothing.  The report-only crontab lines are added last and removed first.
  - Non-blocking notes applied:
    - worker_report --catchup fills missing days; the cron line uses --catchup 20261016;
    - the report names its two cohorts;
    - the baseline is called the live state at install, not a certified inventory.
- **#148r1 REVISE (R1): automatic guard recovery is OFF** (GUARD_RECOVERY = False; the installer checks it).
  - rv4prod-watch records the aux stop before it queues `systemctl stop --no-block`, and stop_rc 0 only means the
    stop was accepted.  An operator stop between the guard's state query and its stop is indistinguishable, so no
    guard record proves who stopped the unit.
  - An aux unit the guard stopped stays stopped until started by hand.  The watch's log says so, the `inactive`
    interruption keeps its coverage, and service_check.py warns hourly (expected unit not active).
  - The recovery code path stays for a later design with verified stop attribution; enabling it is a reviewed
    change.
  - The removal of the v2 writes keeps the disk well above the 6 GB guard on current evidence; that is no guarantee.
  - Report jobs already launched by cron are not stopped by a rollback.  They read only and write only their own
    output, which a rollback leaves in place.

## A10. Operations batch 2 (built for QMS #151; DESIGN_RESEARCH_READY.md H1 approved at #150r2)
- **session_boot.py** (new; root, /usr/local/lib/rv4prod; /etc/cron.d/rv4-session-boot, every minute): the
  affirmative session-to-boot evidence of H1.
  - Per run, the boot id; per recorder unit, its MainPID, its process start time and command line, and the raw session
    directories it holds open.
  - `observed` only when the boot id, MainPID, start time and command line are each the same before and after the
    fd scan, and the command line names the unit's script (#150r2 note 1).  Otherwise `raced`, `unreadable` or
    `inactive`, and nothing is attributed.
  - Appended on a change and hourly to /var/lib/rv4_sessionboot/session_boot_<D>.jsonl (fsync), and copied to the
    health folder.
  - attribute() is the consumer's rule: a session under two boots or two processes is a conflict and fails closed.
  - Probe on the box 2026-10-18 ~21:20 UTC (uptime 120191.9 s; read-only, before any install): both units
    `observed`.  The start ticks are 639 and 11782247 at 100 Hz, matching the main start 6.4 s after the 11:56:29
    boot and the aux restart at 20:40:11.
- **health_upload.py** (new), called by coverage_hourly.sh in place of `rclone copy --immutable`.
  - Found 2026-10-18: --immutable refuses a changed file, so every growing health file stayed on Drive as first
    uploaded.  Drive had aux_interruptions.jsonl at 860 bytes against 1701 on the box, and service_check.jsonl at 807
    against 2572; the 20:14 run logged "health upload failed".  The box copies are complete.  The Drive copy of
    aux_interruptions.jsonl is an exact prefix of the box file (md5 9802e4ab... over the first 860 bytes).
  - Rule: upload a file that is absent; leave one with the same size and md5; replace a Drive copy only when it is a
    strict prefix of the local snapshot (append-only growth).  Anything else is never overwritten: it is uploaded
    beside the Drive copy as <name>.conflict_<md5 prefix> and reported.  Every upload is verified by a new listing.
- **install_ops_b2.sh:** every change and any rollback run under coverage_hourly.sh's lock.  One run of session_boot
  must observe both units before the cron file is installed (last).  A rollback moves the first run's records into
  the run's records.
- **Incident, hour 2026101817 G10 (my error).**
  - install_aux_diag.sh replaced recorder_v4_proposed.py, test_recorder_v4.py and SHA256SUMS in /home/ubuntu/rv4_7b
    at 20:40:11-12, while that hour's G10 stage ran (20:20:02-20:41:40).
  - rv4_7b is the aux recorder's package AND the package of the quality tools.  g10_bound.py binds the package's
    SHA256SUMS before and after its verification, so it stopped: "STOP: the view changed while it was verified",
    rc 1.
  - It is recorded: decisions.jsonl `failed 1`; the hour's result has g10.error.  The hour's segments result
    validated at 20:53, without G10 evidence.
  - Stored evidence of earlier hours is not affected.  segments.py receives only the G10 evidence of the same unit
    run (`--g10-evidence` of the kept attempt; segments_unit.py ~line 851) and checks its binding against the package
    in that run.  Every earlier unit finished before 20:40 (hour 16's segments stage at 20:16:23).  The labels check
    eligibility.py's rule version, not the package.
  - The G10 swap trial's first baseline stage is this one.  It failed for a non-memory reason, so it does not count
    toward the 3 baseline stages.
  - Rule from now: any install that changes /home/ubuntu/rv4_7b also holds the worker's heavy lock
    ($Q/.heavy.lock), so no validation stage reads the package while it changes.
- **#151 REVISE, fixed (for #151r1).**
  - R1: the identity check is exact.  The command line must START with the unit's interpreter, `-B` and absolute
    script path (ENTRY, read from the units' ExecStart on 2026-10-18).  The kernel's /proc/PID/exe must be the
    interpreter's resolved file.  The exe link is read before and after the fd scan, like the start time.  A
    changed ExecStart, or an interpreter replaced on disk, makes the unit `unreadable` (fail closed) until ENTRY is
    updated by a reviewed change.
  - R2: attribute() validates every complete line (record FORMAT 2: a valid boot id, exactly the ENTRY units, known
    statuses, and for `observed` a positive PID, a start time and valid session names) and raises EvidenceError
    otherwise.
  - R3: new and conflict destinations are uploaded with `--ignore-existing`.  A conflict name that already holds
    other bytes is kept and reported, and nothing is uploaded over it.  A prefix replacement re-lists the Drive copy
    first.  Single-writer requirement stated: a listing is not a compare-and-swap.
  - R4: session_boot holds /var/lib/rv4_sessionboot.lock (outside the state directory) and never creates the state
    directory; the installer creates it.  The rollback removes the cron file, waits past the next minute boundary,
    and moves the state and the health copies under that lock.  Only then are the lock file and the cron log removed,
    and only then is restored.ok written.
  - Probe on the box ~21:30:41 UTC (uptime 120851.9 s; read-only; scratch copy removed): both units `observed`
    under the exact checks, and the probe's record passes check_record.
  - Incident ruling (#151): hour 2026101817 stays as recorded.  Any supplementary run needs its own design that
    preserves the original result.  The heavy-lock rule holds only if every package change and its rollback hold
    the lock throughout and the package-reading stages have quiesced.  It does not by itself make a change safe for
    the live aux recorder or for other package readers.
- **#151r1 REVISE (R4 only; R1-R3 resolved), fixed (for #151r2).**  A timed wait cannot fence a delayed cron child,
  and an unlinked lock inode splits serialization.  Now a lifecycle fence instead:
  - each install draws a generation id G.  The cron line passes `--generation G`; STATE/generation = G is created
    under the lock, and every record carries G;
  - the lock file /var/lib/rv4_sessionboot.lock is permanent and never removed, so every run, install step and
    rollback locks one inode;
  - a run writes only under the lock, and only when STATE/generation is its own G.  A rollback moves the state
    under the lock; no timed wait.
  - Restored-state contract: all changes undone except two retained artifacts without evidence, the lock file and
    the cron log, which a delayed cron shell may still create or append to.  The first run's records go into the
    run's records.
  - Tests: test_session_boot_lifecycle.py ran on the box with real processes and flock(1), in a scratch directory
    (removed): ALL PASS for 4 scenarios:
    - S1: a run paused between the lock open and the lock, across a rollback plus a reinstall with a new
      generation, writes nothing;
    - S2: the rollback waits for a run that holds the lock, and moves its writes away;
    - S3: a run started after the rollback writes and creates nothing;
    - S4: a normal run's record carries G.
    The lock inode is the same throughout every scenario.  The installer harness passes cases A-J (J: a rerun after
    a rollback succeeds with a new generation).
- **#151r2 APPROVE; INSTALLED 2026-10-18 21:43:45 UTC** (records rv4prod_records/install_ops_b2; generation
  d9696e7a219b7bd68d80ec419e7b1776).
  - First observation: boot d2137d07-1323-485e-946a-e008e7f6927a; main PID 655 with dev/session_1792238196_b6ad44f2;
    aux PID 75599 with second/session_1792356012_87efad33.
  - The cron runs at 21:44, 21:45 and 21:46 logged nothing (no change, no error), and the health copy is identical.
  - Astra's qualifications: the real-process tests exercise a stand-in for the installer, not install_ops_b2.sh end
    to end.  The Drive prefix replacement relies on the single-writer premise.

## A11. First decoded server close: 1013 "slow consumer: send buffer full" (2026-10-18; facts, cause not confirmed)
- The aux close-code diagnostics (installed 20:40:12) recorded, on the backup feed PMB:btc-updown-15m-1792357200
  at 21:11:30.99 UTC: `{"err": "server_close", "opcode": 8, "close_code": 1013, "close_reason": "slow consumer:
  send buffer full", "close_data_len": 33}`.  Three follow-on error records (a subscribe on the closed socket and two
  AttributeErrors) came within 0.3 s.  These were the only 4 error records of that session up to 21:51.
- Our receive delay on that feed (receive wall time minus the exchange `timestamp`, 10-s buckets, the 240 s before
  the close; about 500-850 messages/s):
  - the median stayed 9-13 ms throughout;
  - p90 and max spiked twice: 591 / 993 ms around -130 s, and 286 / 731 ms in the last 10 s.
  - No growing backlog: brief sub-second stalls or bursts, not a sustained lag.
- At the time: the worker's hour-18 segments stage ran (21:10:06-21:21:22; nice 19, CPU quota 50%).  pmb_ref did not
  (21:25-21:29).  The pmb part rotation was at 21:09:05.
- Box: no CPU steal seen; both recorders' memory pressure (PSI) was 0.  The units' memory.events `max` counts
  (main 128841, aux 12296) are page-cache trimming at the cap, without measurable stall.  The aux unit runs at Nice=5,
  the main at 0.  A 21:52 snapshot showed the CPU between 45 % idle and ~95 % busy in bursts.
- The main recorder (2026-10-10 build, no close codes) logged 30 server close frames over 10-17/18, spread over the
  minutes of the hour.  Whether they are also 1013 is unknown until a planned main upgrade.
- Not yet established: the cause of the stalls (CPU contention with the validation stages, the recorder's own
  processing, GC, or bursts).  Next, a diagnostic design for review:
  - compare the close-frame times with the background-job intervals, against their time share;
  - a light per-second CPU and run-queue sampler;
  - candidate mitigations to evaluate, not to adopt yet: the recorders' CPU weight or nice, the stages' CPU quota,
    and the socket receive buffer.

## A12. coverage.py epoch-interval evidence (QMS #152, #152r1) -- INSTALLED 2026-10-18 22:03:23 UTC
- coverage.py 7f020086... (records rv4prod_records/install_cov_m).  Hours run from 22:12 on carry the m fields;
  every earlier coverage file stays as written, without them, and is not backfilled.
- #152 Q1: the hourly evidence is sufficient.  The intervals themselves are the producer's job:
  - require an open;
  - carry the first close-or-error across hours;
  - cap the interval at the epoch's own evidence;
  - reject an epoch with m_missing;
  - exclude input_incomplete hours.
- #152 Q2: any error record ends admissibility, conservatively.  It must never be labeled a physical disconnect;
  the connection may survive the error.
- #152 R1 (fixed): the installer's parent no longer records "nothing changed" when a change was recorded.  A locked
  phase that ended without an outcome is restored and verified under the lock again.
  - My earlier installers share the old parent-side pattern.  All 17 of their record directories have `done`, none
    has stopped.txt, and there is no .failed_ directory.  So no current record shows a false restoration; that is not
    proof that none ever happened (#152r1).  New installers use the corrected pattern.

## A13. bin_windows (QMS #153, #153r1) -- INSTALLED 2026-10-18 22:23:43 UTC
- bin_windows.py 1f4e42cf... and bin_windows_hourly.sh d0501741... in rv4_quality; ubuntu crontab at :32 (records
  rv4prod_records/install_bin_windows).  One manual run of the runner was started at 22:23:49, as approved, so that the
  main session's oldest hours get evidence before tonight's raw cleanup (00:35).
- #153 fixed:
  - R1: the edge witnesses' ids are included in the conflict check.
  - R3: every line is parsed structurally, and a BIN_TRADE envelope must have an exact integer m.  An unparseable
    line makes every window invalid.
  - R2: the runner keeps dispositions.  No input gives a .absent.json (unknown); three failed attempts give a
    .failed.json (unknown).  MAX counts real work only.
- Framing (mine, corrected): the raw cleanup deletes a local chunk only after its Drive copy is md5-equal and its
  day's seal is on Drive, so the raw data is not lost, only computing from the local copy.  Astra (#153r1): Drive
  retention and the precedence of evidence made later from a restore are not verified.  Existing outputs are skipped,
  not revalidated.  The failed disposition records the count and the last exit only.

## A14. bin_windows memory fix (QMS #154, #154r1) -- INSTALLED 2026-10-19 21:40:14 UTC; and the state on 10-19
- Finding (my sizing error): on busy hours bin_windows.py (#153r1) exceeded its 300 MB stage cap.  It was OOM-killed
  11 times on 10-19; hours 2026101823, 2026101913 and 2026101914 got the runner's failed disposition (unknown).
- Fix: compact typed arrays (about 40 bytes per trade).  Measured on the box:
  - 2026101916: output identical to the old evidence except tool_sha256 and made_at, peak RSS 69 MiB;
  - 2026101913: 578701 trades, peak 93 MiB, 4 windows contiguous;
  - 2026101914: 659960 trades, peak 106 MiB.
  Astra's notes: wall times are rounded to microseconds, values are limited to signed 64-bit, and conflicts are
  detected by a 64-bit digest.  Out-of-range inputs can now fail an hour.
- #154 R1 (fixed): the installer's parent recovers under the lock whenever a change has no verified restore, also when
  die() had already written stopped.txt.  install_cov_m.sh has the same gap; it ran once (done), with no false record.
- Re-runs (approved): one hour at a time, 2026101823 first, under the runner lock and scope, with binding checks.
  The failed dispositions stay, and unknown windows stay unknown.
- Also found on 10-19 (open):
  - G10 failed (-9, over its 500 MiB) on every hour since 2026101820.  The data volume about doubled (pm stream
    0.9-1.0 GB/h on 10-18 -> 1.5-2.1 GB/h).  Those hours validated without G10 evidence, so none of them qualifies for
    book_m.  The swap trial (A7) resumed: one more baseline unit (units 4, because hour 17's does not count), then the
    trial phase.
  - rv4_summary.py has been OOM-killed at its 200 MB cap every 10 min since 2026-10-18 22:00 (123 kills).  The
    summaries for 10-17 and 10-18 are missing; the labels themselves are written.
  - Server closes 1013 "slow consumer" on the backup: 28 from 10-18 21:00 to 10-19 21:00 (coverage error details).
    Cause not confirmed (A11).

## A15. rv4_summary memory fix (QMS #155) -- INSTALLED 2026-10-19 21:48:49 UTC
- rv4_summary.py 3372e760... (records rv4prod_records/install_summary_mem).  It now makes 24 hourly reads with slim
  items instead of one whole-day read.  Labels reach 19 MB each, and a whole day exceeded the 200 MB scope; it was
  OOM-killed every 10 min from 10-18 22:00 (123 kills).
- Box measurement: 2 days in 8 s, peak RSS 107 MiB, so the 200 MB cap stays.  summary_20261016 is equal to the old
  code's output in its labels and every use field.
- Corrections (Astra #155):
  - not "at most one hour's document": the comprehension variable keeps the previous item (with its _doc) while the
    next read runs, so two hourly documents can overlap.  Retention is still bounded, not day-sized.
  - "output unchanged" means the summary data for fixed inputs; tool_sha256 changes, and current-mode observations
    can vary if evidence changes during the read.
- The summaries for 10-17 and 10-18 should appear with the next eligibility_run.sh runs (at most 2 days per run).

## A16. G10 swap trial: FAILED, fail closed (2026-10-19 22:26 UTC)
- Baselines (normal caps: 500 MiB, no swap):
  - 2026101817: rc 1, a non-memory failure (A10); does not count;
  - 2026101818 and 2026101819: rc 0;
  - 2026101917: rc -9, after the data volume doubled.
  The recorders were healthy throughout.  The worst 10-s io-stall window was 236-346 ms on 10-18 and 12 ms / 4 ms on
  10-19; memory PSI <= 0.37 %.
- The first trial stage (2026101918; 300 MiB RAM + 512 MiB swap) was stopped by StageWatch after 377 s: "root device
  busy 85% over 8 s" (bound 80 %).  The swap peak was 330 MiB.  During the stage the worst io-stall window was main
  203 ms and aux 285 ms, memory PSI main 0.45 %, live age 0.4 s.
- G10_SWAP_TRIAL_FAILED was latched, and the unit was deferred and retried with the normal caps (as designed, A7 R3).
  Acceptance bound 1 fails, so swap is not adopted.  At the current volume, G10 swapping saturates the disk the
  recorders share.
- Consequence: G10 at the 500 MiB cap passes quiet hours only (2026101919 produced evidence at 21:32).  Busy hours stay
  without G10 evidence, so they do not qualify for book_m (recorded, not hidden).
- Next: reduce G10's memory at code level (a design for review: profile book_verify on a busy hour first).
- A14 addendum (2026-10-20 08:29 UTC): my #154 bundle said that the runner would retry 2026101915 by itself after the
  install.  Its third attempt came before the 21:40 install, so the hour got a failed disposition.  It was re-run once
  by hand with the approved procedure: the runner lock and scope, binding checks all OK, 4 windows contiguous.

## A17. Diagnosing the 1013 "slow consumer" closes (design for QMS #157; Astra #156 priority 1)
**Evidence so far (read-only, 2026-10-18 21:00 .. 10-20 09:27 UTC):**
- Backup: 39 server closes (codes 1013 and 1001).  Main (10-10 build, no codes): 12 close frames.  Only one main
  close lies within 60 s of a backup close (0.3 s apart).  So the two connections mostly close independently, and
  the backup about 3x as often.
- The closed feed is always the window in progress.  The offsets from the window start spread over 8..781 s; none
  falls in the last 2 minutes.
- Background jobs are not over-represented at the backup closes:

  | job | share of closes | share of time |
  |---|---|---|
  | pmb_ref | 10 % | 14 % |
  | worker G10 | 10 % | 16 % |
  | coverage | 3 % | 4 % |
  | bin_windows | 3 % | 3 % |

  31 of the 39 closes happened during no tracked job.  The worker's segments stage is not yet in this check.
- Both recorders wait for CPU.  Their cgroup cpu.pressure "some" totals are 5.6 % of wall time (main, 69 h) and
  3.2 % (aux, 11 h); the system's cpu "some" avg300 was 9 % at 09:30.  Main shows 22 M file refaults: page-cache churn
  at its memory cap.
- The DELTA pairs show the backup up to ~4-6 s behind main in some hours (2026101904: the backup was first in only
  15 % of pairs).
- The kernel's receive buffer can grow to 14.8 MB per socket (tcp_rmem max).  A "send buffer full" close therefore
  means either that our process left MBs unread (Recv-Q), or that the server or Cloudflare closed for its own
  reasons while we kept up.  Sampled once, idle: every Recv-Q was 0.
**Design: ws_lag_sampler.py** (a root system unit, read-only; Nice 10, CPUQuota 5 %, MemoryMax 50M).  Once a second:
- per TCP socket of either recorder process (inodes from /proc/PID/fd, matched with /proc/net/tcp; MainPID from
  systemctl): the remote address, rx_queue and tx_queue (bytes);
- per recorder cgroup: the cpu.pressure some total, cpu.stat usage_usec, memory.current, and memory.stat pgscan and
  workingset_refault_file;
- system-wide: /proc/pressure/cpu and /proc/loadavg.
- It writes compact JSON lines to /var/lib/rv4_wslag/wslag_<D>.jsonl (about 26 MB/day).  Day files are gzipped the
  next day and kept 7 days.
- It never touches the recorders, their units or the raw tree.
**Analysis after >= 24 h**, per close (backup closes from the coverage error records, main closes from the legacy
log): over the 30 s before the close, the closed connection's maximum rx_queue (the socket that disappears at the
close) and the recorder's CPU-pressure growth.
**Decision rule, fixed now:**
- If rx_queue exceeded 1 MiB in the 30 s before >= 80 % of the closes, the cause is local: we consumed too slowly.
  Candidate fixes then target the recorder: CPU weight or nice, worker quotas, and the read path.
- If rx_queue stayed below 64 KiB before >= 80 % of the closes, the cause is not our consumption (server or proxy
  side).  Then the remedy is faster reconnection and the union tape's redundancy; the cause cannot be fixed locally.
- Otherwise: mixed; report both and decide per finding.
**Capture protection meanwhile:** each close costs one connection a few seconds until it reconnects.  Main and backup
closes rarely coincide (1 of 39), which is exactly the gap the union tape (H1) covers.
**#157 APPROVE WITH CHANGES; the implementation (for #157r1):**
- R1: no cause verdicts.  The analysis will report observed receive backlog / no observed backlog / insufficient
  evidence per close.  1 MiB, 64 KiB and 80 % are exploratory summaries only.  tcp_rmem max is only a ceiling.  Low
  Recv-Q does not exclude brief stalls, TLS or userspace buffering, or path effects.
- R2: ws_lag_sampler.py records:
  - a header (format, sha256, config, boot id, and per unit the PID, start time, cgroup and netns) at start, at every
    day change and at every identity change;
  - per second: the UTC and monotonic time, the delay against the schedule, the sample's own duration, the seconds
    missed, and per unit the PID, start time, [inode, rx_queue, tx_queue, state] of every TCP socket (tcp and tcp6,
    from the process's own net tables), cpu.pressure, usage_usec, memory.current, pgscan and workingset_refault_file;
  - socket open/gone events with the tuple and the last queues.
  Every failed read is null plus an error entry.  The analysis joins closes to connections by the unit and the time
  window, keeps 1013, 1001 and unknown separate, and reports eligible and excluded counts with the observation time.
- R3: a root unit, read-only except /var/lib/rv4_wslag:
  - CapabilityBoundingSet CAP_SYS_PTRACE CAP_DAC_READ_SEARCH; NoNewPrivileges; ProtectSystem=strict;
    ProtectHome; PrivateTmp; the kernel-tunables, modules and cgroups protections; AF_UNIX only;
  - Nice 10, idle IO, CPUQuota 5 %, MemoryMax 50M; Restart=on-failure every 60 s, at most 5 per hour;
  - no dependency on the recorders;
  - it pauses below 7 GiB free or above 400 MiB in its directory; 7 days kept, no compression (about 50 MB/day
    expected).
  The sandbox was verified on the box: one --once sample inside a transient unit with the same properties read both
  recorders' sockets with no errors.
- R4: withdrawn: close-time separation does not show union coverage.  The union interval rules of H1 (epoch
  evidence, both connections' gaps, actual overlap) decide completeness.  No recorder tuning from this evidence alone.
**#157r1 REVISE, fixed (for #157r2):**
- R1: an fd listing, an fd readlink error other than a closed fd, or a missing tcp or tcp6 table makes the unit's
  socket list null (unknown), with an error entry.  No lifecycle event is inferred, and the last complete baseline is
  kept.
- R2: lifecycle:
  - checkpoints (every socket's inode, local and remote address) at start, day, resume, a new process identity, and
    the return of an unavailable unit;
  - open/gone keyed by inode and tuple;
  - samples carry pid, start and netns;
  - a pause is an unknown interval: no sampling, header or lifecycle event, and a checkpoint after the resume.
- R3: the rollback requires disable --now to succeed.  Within 30 s the unit must be inactive or failed (transitional
  states are waited out, query errors fail closed), disabled, and with no sampler process left; only then is anything
  moved or removed.  Otherwise there is no restored.ok.
- R4: one Writer for every record.  The guard is re-checked every 30 s and every 256 KiB written; outside the bounds
  only pause/resume markers may use a 64 KiB per-day reserve.  So the directory stays within DIR_MAX + reserve +
  guard window.
- Tests: pytest 9 passed; the installer harness passed cases A-J (I: a failing disable; J: a stuck transitional
  state).  The sandbox probe on the box: no errors, both recorders' sockets, two checkpoints.
**#157r2 REVISE (R2a, R2b, R3), changed for #157r3** (my "R1-R4 fixed" and "the exact bound" claims at #157r2 were
overstated):
- R2a: each unit's observation is bracketed by two identity reads.  It is accepted only if they agree, the process is
  in /system.slice/<unit>.service, and -- on any identity differing from the last accepted one -- a fresh MainPID query
  still names it.  Otherwise the unit's evidence is null with `unverified` and nothing is committed.
- R2b: sample() is side-effect free and returns a commit.  run() commits only after the header and the sample were
  accepted.  A rejected write starts an unknown interval (a pause marker), and the header and a full checkpoint stay
  pending until written.
- R3: pgrep's exit status is checked: 1 = no process, 0 = wait, anything else fails closed before anything is moved.
- Tests: pytest 11 passed; the installer harness passed A-L (K: pgrep error; L: a sampler process still found).  The
  sandbox probe on the box: no errors, both recorders verified, two checkpoints.
**#157r3 APPROVE; INSTALLED 2026-10-20 12:56:35 UTC** (bd7737a; records rv4prod_records/install_wslag).
- The installer's check passed: 12 samples, main 5 / aux 2 sockets.
- After about 65 s: 0.4 s CPU, 8 MiB memory, 3.6 ms per sample, no errors, nothing missed, about 660 B per line
  (about 57 MB/day).  Near the 7th day the 400 MiB bound will pause it; this is bounded, not a fault.
- Astra's non-blocking corrections:
  - sample() still updates the PID cache;
  - an unverified observation commits checkpoint flags;
  - the docstring's "never exceeds DIR_MAX_B + RESERVE_B + GUARD_BYTES" is not a strict bound (a record written at a
    guard boundary can exceed it).
  To be corrected in the analysis round.
- Next: the analysis after >= 24 h, per #157 R1/R2 (observed backlog / no observed backlog / insufficient evidence,
  per close, with the codes separate).

## A18. G10 memory: the root cause and an exact lean fix (design for QMS #159; Astra #156 priority 2)
**Profile (g10_profile.py; hour 2026102004; the G10 scope of 500 MiB under the heavy lock; tracemalloc 1 frame;
2026-10-20).**
- RSS was flat at about 100 MiB (20 MiB traced) for 1005 s.  Then the replay phase began, and RSS grew about
  2 MiB/s (224 -> 337 MiB in 60 s) until the scope killed the process at 13:17:31 (anon-rss 509 MB).
- Growing allocation sites: json decoder objects (661k, 28 MiB and rising), raw_replay.py:445 (16 MiB in 5 objects,
  doubling), book_verify.py:73 (_dec Decimals, 324k, 32 MiB, flat).  tracemalloc's own tables inflate RSS; the
  ratios hold.
**Root cause:** raw_replay.loss_intervals (called by book_verify._ConnReplay for pm and for pmb) builds
`seen = set(every envelope ordinal of every stream)` over the view and then `sorted(seen)`.
- Ordinals per 3-hour view (manifest raw_lines): 2026101919, which passed, 4,996,059; 2026102004 6,090,711;
  2026102011 5,995,830 (failed).  pm alone is 3.7-4.6 M and spot 1.2-1.5 M.
- A set of about 6 M ints plus its sorted list is roughly 350-480 MB.  With the ~100 MB baseline that crosses
  500 MiB right where the data volume put the busy hours.
**Fix (exact):** loss_intervals keeps its semantics; only how the ordinals are enumerated changes.
- Each stream's ordinals are merged lazily (heapq.merge over per-stream generators).  A repeat of the previous
  ordinal is skipped (the set deduplicated it).  The gaps are computed on the fly, the leading gap (1 .. first-1)
  included, in constant memory.
- Precondition: every stream's ordinals are non-decreasing (iter_envelopes sorts them; g10_bound's ChunkStream
  enforces it).  If any stream yields a smaller ordinal than its previous one, the function falls back to the
  original set-and-sort computation.
- So the output is identical for every input; only the peak memory differs.
**Where:**
- (a) in the package, raw_replay.py: the fix sits at the source, for every caller.  SHA256SUMS changes, so the G10
  binding records the new rule version by itself; the package tests must pass.  It is installed into rv4_7b under
  the heavy lock AND the aux lock (A10 rule).  Neither recorder imports raw_replay (checked: recorder_v4_proposed.py,
  rv4_aux.py, raw_capture.py).
- (b) an override in g10_bound.py, with the patch identity added to the G10 binding.
- My recommendation is (a).
**Validation before adoption:**
- unit tests: old against new on random multi-stream ordinal sets (leading, interior and trailing gaps; repeats
  across streams; declared intervals of every kind; unsorted input -> the fallback), with identical output;
- on the box, in a scratch run of the G10 scope: a quiet hour, old against new, with identical G10 evidence apart from
  the binding's package hash.  Then a busy hour (2026102004 or later) with the new code only, RSS sampled without
  tracemalloc.
- Adopt only if the busy hour completes inside 500 MiB.  If it does not, the next allocation site is profiled
  (BookReplay and the _ConnReplay structures) and a further design follows; nothing else changes meanwhile.
**Questions:** Q1 is the equivalence argument sound?  Q2 (a) or (b)?  Q3 is the validation sufficient?

## A18 results: the lean loss_intervals, built and validated (for the QMS #160 code review)
**#160r5: APPROVE, no required changes** (Astra, header-verified; RC1-upgrade-handoff closed after #160 -> r1 -> r2 ->
r3 -> r4 -> r5).  **INSTALLED 2026-10-20**, the worker first:
- install_worker_pkgcheck.sh, 17:26:08 UTC, exit 0: segments_hourly.sh b0b11474...;
- install_pkg_lean.sh, 17:26:09 UTC, exit 0: raw_replay.py 3c2aa9d5..., test_recorder_v4.py 07cd9395..., SHA256SUMS
  567e8c36...; the manifest verifies.
Neither recorder restarted.  Astra's notes: the box transcripts disclosed one omitted line (the step-5 mixed-copy
check's sha256sum output); test_scan_errno.sh asserts the new scanner and only prints the old one for comparison.
**#159: APPROVE WITH CHANGES (R1, R2).**  What was built, and where:
- d89706f: the package files (raw_replay.py, test_recorder_v4.py, SHA256SUMS) and g10_validate.py.
- 0ee5951: install_pkg_lean.sh and its harness.
- 5b2298e: the ChunkStream STOP tests (test_g10_chunkstream.py).  I missed this R2 item at d89706f.
**R1 as built (raw_replay.ordinal_gaps, used by loss_intervals).**
- The lean path is taken only when every source is repeatable: streams None (iter_envelopes is called anew), or every
  stream object's iter() is not the object itself.
- The lean path, in order:
  - _checked per-stream generators: a decrease raises _Disorder; the source is closed when the generator ends;
  - heapq.merge;
  - adjacent deduplication;
  - _gap_walk: prev=0 gives the leading gap; there is no trailing gap.
- On _Disorder, every generator is closed (finally), and nothing provisional is returned.  The original set
  enumeration then reruns over fresh sources from their beginning.
- One-shot sources (iter(x) is x) take the original enumeration before anything is consumed.
- Only _Disorder is caught; ChunkStream's STOP (SystemExit) propagates.
- The rest of loss_intervals is unchanged: the declared intervals, counts_close and covered.
- Memory is O(streams + gaps) in the merge.  The default iter_envelopes path still materializes each stream (#159
  note).
**R2 as built.**
- The package tests (127 pass: test_recorder_v4.py 119, test_rv4_aux.py 8) cover:
  - random multi-stream sets with cross-stream repeats (300 draws);
  - the edge cases: no ordinal, the leading gap, a repeat within a stream, no trailing gap;
  - a late decrease after provisional gaps;
  - one-shot sources, read exactly once;
  - loss_intervals for pm and pmb against a verbatim copy of the old function, under five declared-loss cases: PM,
    non-PM, mixed with dropped_by_stream, and mismatching counts.
- test_g10_chunkstream.py (4 pass):
  - ordered ChunkStreams take the lean path and give the original result;
  - a repeat inside a chunk, a repeat across chunks, and overlapping chunks are each a STOP from both ordinal_gaps and
    loss_intervals, and the fallback never runs.
- On the box: g10_validate.py ran in the G10 stage's scope (500M, no swap, CPUQuota 50%, nice 19, ionice idle), under
  the heavy lock.
  - Quiet hour 2026101922, the same view for both:
    - old: rc 0, peak 455.0 MiB, 1264.9 s;
    - new: rc 0, peak 122.2 MiB, 1600.7 s;
    - the evidence is identical, and the binding differs only in sha256sums;
    - the old-bound evidence checked against the new package is not bound ("other rule version").
  - Busy hour 2026102004, new code only: rc 0, peak 139.2 MiB, 1560.1 s.  The production old code was OOM-killed on
    this hour at 07:06.
**CPU time.**  Not a correctness question; it is reported because of RuntimeMaxSec 1800.
- The two quiet runs consumed 625.4 s (old) and 785.4 s (new) of CPU (systemd scope accounting), both at the 50%
  quota.
- The old code's production run of the same hour (04:21) consumed 648.3 s.  Its other three successful production
  runs (2026101919..21) consumed 612.7-647.4 s.  So the new run's +160 s is outside the old code's spread.
- Isolated benchmark (bench_g10_gaps.py; one hour of 1,852,666 envelopes; the heavy lock held), CPU seconds:
  - parse only 26.5;
  - legacy 30.8 and 34.1;
  - lean 34.8 and 34.6;
  - the outputs are identical.
  The merge costs about 2 s per pass per hour, inside the 3.3 s spread of two identical legacy passes.  That is
  roughly 10-15 s per G10 run (two calls over a three-hour view).
- The rest of the +160 s is not explained.  There is one new-code quiet run only, and the cause is not established.
- Margin: 1600.7 s and 1560.1 s against 1800 s.  A stage that reaches 1800 s fails closed: the stage has a record,
  and the hour's windows have no G10 evidence.  That is today's state of every busy hour, through OOM
  (2026102012 and 2026102013 were killed in production at 15:17 and 15:45).
- Not in this change: both _ConnReplay calls compute the same all-stream ordinal_gaps, which is two full passes over
  the view.  Sharing one would save a pass (about 80 s of CPU at about 14 us per envelope).  It is a book_verify
  change: a later design.
**Install (install_pkg_lean.sh).**
- It runs under the aux watch's lock and the heavy lock.
- Its steps:
  - checks the old and new pins, and that the copy matches its manifest;
  - validates the backups;
  - replaces atomically;
  - verifies the new manifest and the import.
- It uses the corrected parent of #154 R1, and its harness passes 8 cases.
- Neither recorder imports raw_replay, so nothing restarts.
- After the install, the production G10 runs are observed (rc, CPU, wall time) for the first busy hours.
**Questions:** Q1 does the build meet R1 and R2?  Q2 install now, given the CPU facts, or run more first?  Q3 is
anything wrong in the installer?

**#160: REVISE.**  The code meets #159 R1/R2, and the CPU increase is a non-blocking availability note.  The
installer is blocked by two findings:
- R1: the locks were released when the locked child died, before the parent re-took them for recovery.
- R2: the records directory was not owned exclusively.
**#160r1 (install_pkg_lean.sh rewritten; test_install_pkg_lean.sh rewritten for Linux).**
- R1: a supervisor takes both locks once and holds them until done or a verified restore.
  - It runs the locked phase as a child.  If a change was recorded without done or restored.ok (the child killed,
    or die() killed inside its restore), the supervisor restores and verifies under the same locks.
  - The whole run is in its own session (setsid -w), so no terminal signal reaches the lock holders.  INT, TERM, HUP
    and PIPE are ignored from the supervisor down.
  - Residual: only a SIGKILL of the supervisor itself releases the locks before a restore.  The session then re-takes
    them and restores (case K).  In that window a waiting job could see a partly replaced package.
  - The only reader of raw_replay in rv4_7b is the G10/segments stage under the heavy lock.  The aux recorder runs
    from rv4_7b but does not import raw_replay.  No consumer checks the package against its manifest (segments.py
    records the SHA256SUMS hash in the binding; it does not verify the files).
- R2: the session owns $R/.install_pkg_lean.lock (flock -n on fd 8) for the whole lifecycle: the record-directory
  check, archival, creation, preflight, mutation and recovery.  It creates $L with mkdir without -p.
- Harness: it runs on the box (the real flock and setsid; a sandbox; stubbed sudo, a flock wrapper, python3, cp,
  install, mkdir).  12 cases, 17 checks, ALL PASS.  The new cases:
  - I: the locked phase is killed between replacements while a heavy-lock reader and an aux-lock reader wait.  Both
    see only the old package, with a verified manifest, after restored.ok.
  - J: a second invocation during a run stops at the installer lock and leaves the run's records untouched; the run
    completes.
  - K: the supervisor itself is killed; the session re-takes the locks and restores.
  - L: a second invocation before the first has created its records stops at the installer lock; one run's records
    only.
- The same harness against 0ee5951's installer reproduces both defects:
  - I fails: both readers saw the new raw_replay.py against the old manifest ("raw_replay.py: FAILED").
  - L fails: two runs shared one records directory.
  - G, H and K fail: there was no restore under the same locks.
- Framing (#160): rc 0 means g10_bound completed and wrote its evidence, not that G10 passed.
  - book_verify's overall result was False in all three runs.
  - The recorded problems are of the view-cut kind, identical between old and new on the quiet hour: "no
    poll_summary record (the poller did not shut down cleanly)", "4 records: series_end_without_start", and series
    with no recorded scheduling end.
  - The busy hour also has 2 comparable unexplained mismatches.  There is no old run of that hour (the old code is
    OOM-killed there).
  - Busy hour 2026102004, the same 3-hour view (gaps_compare.py, the heavy lock held, a 650M scope): the original
    enumeration and the lean merge give identical gaps -- one leading gap 1..109,263,379 (the session's ordinals
    before the view) and no interior gap; CPU 107.5 s (legacy) and 104.1 s (lean); peak RSS 558.1 MiB, from the
    legacy set.  So that hour's loss intervals do not depend on the change, and its 2 mismatches are not produced
    by it (loss_intervals is the only caller of ordinal_gaps; the rest of raw_replay is unchanged).
- #160 non-blocking notes:
  - iter(x) is not x proves repeatability only for the inspected sources (lists, ChunkStream); the docstring states
    the contract.
  - counts_close=True is now covered outside the package: test_loss_intervals_counts_close.py (3 cases, against the
    verbatim old function).  Every gap is explained when the declared counts close.  The package and its manifest
    are unchanged.

**#160r1: REVISE.**  R2 is resolved, and child-death recovery is repaired.  Two points block:
- RC1: case K showed an eventual restore, not exclusion.  After the supervisor's death, a waiting consumer could use a
  mixed copy, and no consumer checks the copy against its manifest.
- RC2 (my mis-framing): a SIGKILL is not the only gap.  A failed restore also released the locks (`restore || true`,
  then exit).
**#160r2.**
- Consumption fails closed.  The only reader of these files is the worker (segments_hourly.sh): G10 and segments.py,
  through PKG.  Under the heavy lock, before anything in a batch, it runs `sha256sum -c --quiet --strict SHA256SUMS`
  in the copy.
  - A mismatch or a missing manifest means no sweep and no unit, only a log record; every later run checks again.
  - Every mixed state of the three files fails this check.  SHA256SUMS lists raw_replay.py and test_recorder_v4.py,
    and it is replaced last and restored first.
  - Worker harness case O (3 checks).
  - It goes in first, by install_worker_pkgcheck.sh: one file, an atomic rename, the same lifecycle pattern.  Its
    harness has 10 cases, ALL PASS on the box.
  - install_pkg_lean.sh's preflight requires it (case P).
- Both locks are held as long as any installer process lives.
  - The lock chain is two root flock processes, then setpriv, which drops to ubuntu without closing descriptors (sudo
    would close them).  So the supervisor and the locked phase each inherit both lock descriptors.
  - Checked on the box: both lock files are open in the ubuntu process, held while it runs, and released after.
  - A surviving locked phase keeps the consumers and the session's recovery waiting:
    - K: it completes, and nothing is undone (--recover never undoes done);
    - K2: it fails and restores.
- Restores:
  - 3 attempts under the supervisor; restored.ok is written only after a verified old copy.
  - The locks are released before a verified outcome only when both supervised processes are SIGKILLed (M), or when
    every restore attempt failed (N).  The worker then refuses the mixed copy.
  - The session re-takes the locks for 3 more attempts.  Failing that: RESTORE INCOMPLETE, the records kept, a rerun
    refuses, and `--rescue` recovers under the installer lock and both locks.
- The aux recorder runs from rv4_7b but reads none of the three files.
  - Its import closure within rv4_7b is rv4_aux, book_poller, raw_capture, recorder_v4_proposed and
    ref_meta_outcome.
  - None of these refers to SHA256SUMS, raw_replay or test_recorder_v4, or imports dynamically (checked on the box,
    AST closure and grep).
  - The harness's aux-lock consumer still applies the worker's check.
- Harness (on the box, the real flock and setsid): 16 cases (A-P), ALL PASS.
  - M: both supervised processes are killed between replacements while a heavy-lock and an aux-lock consumer wait.
    Neither used a mixed copy.
  - N: every restore fails (6 attempts) while the consumers wait.  Both refused the mixed copy; there is no
    restored.ok; the records are kept; a rerun refused; --rescue restored and verified.

**#160r2: REVISE.**  RC2 is resolved for post-mutation recovery.  RC1 stays open:
- A worker invocation that started from the OLD script and paused before its flock -n 9 survives the worker upgrade
  and the package preflight.  After an interrupted install with exhausted restores, it would run an unchecked batch
  on a mixed copy.  "Every consumer checks" was mis-framed.
- Also, the no-change stops wrote restored.ok without any restore.
**#160r3.**
- Drain (install_pkg_lean.sh).  Inside both locks and before any change, the locked phase lists every live process
  holding an older segments_hourly.sh: a deleted or different inode among /proc/*/fd, scanned as root.
  - It waits up to DRAIN_S (120 s) for them to end.  The locks are held, so any that reaches flock -n meanwhile fails
    and exits.
  - If any remains, it STOPs before any change.
  - New invocations run the installed checking worker (its hash is in the preflight).  So no older worker exists when
    the copy is first changed, and none can start after.
  - The scan on the box today finds no descriptor holding the worker script (no false positive).
- Markers: a stop before any change writes unchanged.ok; restored.ok only follows a verified restore; a rerun proceeds
  after either.  The same applies in install_worker_pkgcheck.sh.
- Regression (test_upgrade_handoff.sh, on the box; the real old and new worker scripts with their external commands
  stubbed; the real flock and setsid):
  1. the old worker pauses immediately before its lock attempt;
  2. the worker is upgraded;
  3. the package install, with the both-killed injection, drains, names the old invocation, and STOPs before any
     change (unchanged.ok; the old coherent copy);
  4. released, the old invocation's batch ran only on the coherent old copy;
  5. with no old invocation left, failing restores leave a mixed copy: the new worker refuses it (no stage);
     --rescue restores; the worker runs again;
  6. the install completes, and the worker runs on the new copy.
  No stage at any step saw a mixed copy.  ALL PASS (12 checks).  The installer harnesses still pass (10 and 16
  cases).

**#160r3: REVISE.**  RC1-upgrade-handoff stays open.
- old_workers discarded the scan's errors: the exit status and stderr of `sudo -n find` inside a for-list.  A failed
  or incomplete scan looked empty, and drain also accepted a failure of old_workers.
- Non-blocking: when the first backup failed, die() wrote restored.ok without any restore.
**#160r4.**
- The scan (old_workers) is one root Python pass (`sudo -n /usr/bin/python3 -I -`, the program on stdin) over every
  /proc/PID/fd/N.  It prints each descriptor whose target is the worker path, or that path " (deleted)", with another
  inode than the installed file.
  - A process or descriptor that is gone when examined is skipped: listdir, readlink or stat fails and the path no
    longer exists.
  - Anything else that cannot be examined is printed as INCOMPLETE, with exit 2.
  - A failure of sudo, python3 or the stat of the installed file is a nonzero exit.
- drain STOPs before any change on every nonzero exit, with unchanged.ok.
- Checked on the box: as root, three scans completed with exit 0.  As ubuntu, the scan reports INCOMPLETE (Errno 13
  on other users' /proc/PID/fd) and exits 2, so an unprivileged scan fails closed.
- Markers: restore_once writes unchanged.ok when no change was recorded (the first backup failed), never restored.ok.
  The same applies in install_worker_pkgcheck.sh.  Case Q in both installer harnesses.
- The handoff regression gains 3a and 3b, with the old invocation paused before its lock attempt and the both-killed
  injection set:
  - 3a: the scan fails with no output and exit 1;
  - 3b: the scan reports itself incomplete (exit 2);
  - 3c: the real root scan finds the old invocation.
  Each is a STOP before any change: unchanged.ok, no mutated, the coherent old copy.  The old invocation stays paused
  through all three.  Released, its batch ran on the coherent copy only; no stage at any step saw a mixed copy.
  ALL PASS (15 checks).  The installer harnesses pass: 11 cases (worker) and 17 (package), with the scan running
  as root through the real sudo.
- My harness error on the way: the handoff harness's sed turned the installer's /usr/bin/python3 into python3 (meant
  for the workers only), so its first r4 run scanned unprivileged.  That run failed closed (exit 2 INCOMPLETE ->
  STOP), and the sed now applies to the workers only.

**#160r4: REVISE.**  RC1-upgrade-handoff stays open: os.path.exists and lexists, used as the disappearance probe,
return False on lookup errors too.  An examination error followed by a probe error therefore skipped a live old
worker; "anything else is INCOMPLETE" was not implemented.  Accepted: the drain's handling of a nonzero scan exit, and
both unchanged.ok fixes.
**#160r5.**
- The scanner has no second probe.  The failing call's own errno decides:
  - ENOENT or ESRCH means the process or descriptor is gone (skipped);
  - every other error is INCOMPLETE, with exit 2.
  This applies to the listing of /proc/PID/fd, and to readlink and stat of each descriptor.
- Before/after on the box (test_scan_errno.sh: the scanner extracted from each installer and run as root).  A live
  process holds a replaced file (a deleted inode).  With no injection, both versions name it.  Under each injection,
  the follow-up lookups (stat of /proc/PID, lstat of the descriptor) fail the same way:
  - EACCES on listing its descriptors: the #160r4 scanner returned exit 0 with nothing found (the live holder
    skipped); the new one returns exit 2 INCOMPLETE;
  - EIO on readlink: likewise;
  - EPERM on stat: likewise.
- The handoff regression runs the actual scanner, with the paused old worker alive, under the same injections:
  - 3d: EACCES on listing its descriptors;
  - 3e: EIO on readlink;
  - 3f: EPERM on stat.
  Each gives exit 2 INCOMPLETE and a STOP before any change (unchanged.ok, no mutated, the coherent old copy).
- 3g (genuine disappearance): a pid and a descriptor that do not exist are added to the listings, so their lookups
  give real kernel ENOENTs.  They are skipped, the scan completes, it still names the old invocation, and the drain
  STOPs.
- The cases kept: 3a (no output, exit 1), 3b (incomplete, exit 2), 3c (the real root scan), and steps 4-6.  ALL PASS.
- Also: the records directory is moved aside with mv -T and a nanosecond stamp in both installers.  Two failed runs in
  one second would otherwise nest one directory inside the other; now a clash fails closed ("cannot move ... aside").

## A19. Label build memory (QMS #161): the label runner killed every 10 minutes since 2026-10-20 13:51 UTC
**#161: APPROVE, no required changes** (Astra, header-verified; design and code in one round).  **INSTALLED
2026-10-20 15:22:53 UTC** (install_labels_mem.sh, exit 0; eligibility.py 7dcc2725...).  Astra's notes are applied
below: the chronology of 2026101720, "identical after the tool sha256 substitution", the catch-up as an estimate.
**Facts.**
- eligibility_run.sh runs eligibility.py in a 200M scope with no swap.  Since 13:51 every run has been killed by the
  memory cgroup (anon-rss about 203 MB).  The last labels written were the format-3 v2 labels of 2026101717..19, at
  13:50 (the #158 rebuild).
- The run stops at 2026101720 (2026-10-17 20:00 UTC; correction #161: not the hour the data volume doubled, which
  was 10-18 20:00).  Its v1 label is 19,015,500 B with 39,372 admitted segments; the legs' segment lists are 89% of
  the bytes.  It is the largest label of all (the next is 2026101802 at 6,161,471 B), so the probe below covers the
  largest rebuild of the backlog.
- Every later hour waits behind it, because the run is one process and goes deadline-first.  At 15:20:
  - 2026101600..2026101719 (44 hours) are at format 3;
  - 2026101720..2026101914 (43 hours) are still format 2 v1;
  - 2026101915 and 2026101916 are past their deadline and have no label.
- The evidence is intact.  A build finds the sessions from the raw listing OR the day seal, so a raw deletion does not
  change a later label.
**Cause, measured on the box (2026101720).**
- The build alone peaks at 174 MiB (a 600M probe scope).  The parts: about 39k segment dicts, then
  json.dumps(indent=1), which with an indent uses the pure-Python encoder and joins a list of every small chunk, then
  the 18 MB string.
- run() parses the previous version (19 MB) only for its digest and keeps it alive during the build.  The previous
  hour's document is also alive during the next build.
- The old code reproduces the kill in the production scope (15:12:40 UTC, anon-rss 202,872 kB).  In a 450M scope it
  completes, with a peak of 233.0 MiB.
**Fix (eligibility.py; output unchanged).**
- write_once streams json.dump into its temp file: the same encoder and arguments as json.dumps, so the same text for
  the same document.
- run() keeps only the previous version's digest and uses; the parsed document is dropped before the build.  Each
  hour's document is dropped before the next hour.
- The label format, the rule and the uses are unchanged, so the install supersedes no label.  New labels' tool_sha256
  names the new file.
**Validation.**
- Tests: 36 pass.  A new test checks that write_once's bytes equal json.dumps's for a built label, extended with
  non-ASCII text, a Path (default=str), a 2**70 int, a float and None.
- On the box, the new code in the production scope built 2026101720 v2 and 2026101721 v1, with a peak of 80.3 MiB in
  42.7 s.  The old code (450M scope, the same time and the same seeded v1) built the same two labels.  They are
  identical after the tool sha256 substitution (it appears once in each); the whole files differ in that value.
- Install: install_labels_mem.sh under $Q/.eligibility.lock, with the corrected parent of #154 R1.  Its harness passes
  8 cases.
**After the install.**
- 45 builds are due, at 12 per run: about four runs (about 40 min) -- an estimate; the backlog's progress is
  observed after the install.
- RuntimeMaxSec is 300 s, and 12 busy builds may take up to about 240 s.  A run cut short keeps every label already
  linked (write_once is link-based), and the next run continues.  A cut inside a write leaves only a dot-temp file.
**Not in this change (notes).**
- Every segment repeats its feed and asset (78 characters), so a compact label would be about half the size.  That
  is a format change, for later.
- The kills were visible only in the runner's log.  The health upload could carry the newest labelled hour and its lag
  behind the deadline.
**Questions:** Q1 is the identity argument (json.dump against json.dumps) sound?  Q2 is the validation sufficient to
install?  Q3 anything blocking in the catch-up?

## A20. The G10 stage's CPU quota (design and code for QMS #162)
**#162: APPROVE, no required changes** (Astra, header-verified).  **INSTALLED 2026-10-20 19:34:58 UTC**
(install_unit_g10cpu.sh, exit 0; segments_unit.py b11086c1...).  Astra's framing corrections, applied:
- CPUQuota=100% is a ceiling, not a reserved core.
- Nice does not order CPU between cgroups.  The recorders' services and system.slice all have cpu.weight 100
  (read 19:34), so nothing favours the recorders over a stage.  The protection is spare capacity (2 cores, the
  recorders about a quarter of one), and it is not guaranteed.  A lower CPUWeight for the stage scopes is the lever
  if the 1013 analysis shows contention.
- cpu.pressure measures stalls, not use.  The 41% idle was a five-second reading, and about 1010 s is an estimate.
- A completed validation costs about 1008 s of CPU against about 900 s for a timeout.
**Facts (2026-10-20, after the lean package was installed at 17:26).**
- The first two production G10 stages on it, 2026102015 (17:30-18:00) and 2026102016 (18:02-18:32), both ended at
  RuntimeMaxSec 1800 ("Failed with result 'timeout'").  Each was at its CPU ceiling: 896.4 s and 897.8 s of the 900 s
  that half a core gives in 30 minutes.
- No OOM.  The scope's reported memory peak of 500.0M for 2026102016 includes the page cache of the chunks it read.
  The process itself peaks around 120-140 MiB (A18 results).
- Profile (g10_stacks.py: stack sampling every 50 ms; hour 2026102015; the stage's scope but RuntimeMaxSec 4200;
  under the heavy lock): rc 0, 1008.3 s CPU, 2020.1 s wall, 26,167 samples.
  - gzip decompression: 68% (exclusive gzip.py:read, the zlib time included);
  - JSON decoding: about 11%;
  - the replay and the checks: about 18%;
  - ChunkStream iteration: 80% inclusive;
  - loss_intervals (its two calls): 26% inclusive.
- The box during a G10 stage: about 40% idle.  The recorders' own CPU pressure (cpu.pressure, some, avg10/avg60) is
  1-7%.  The G10 scope was throttled 13,795 times (645 s) at its quota.
- So the binding limit is the stage's own cap, not the box.
**Change (segments_unit.py).**
- scope_cmd chooses the quota from the stage named: CPUQuota G10_CPU_PCT=100 (one core) for rv4-g10-*, and
  STAGE_CPU_PCT=50 for every other stage (segments).
- G10_MAX_S stays 1800, so the worker's handoff and launch bounds are unchanged.
- The total CPU per hour is unchanged: a busy hour still needs about 1000 s.  It ends sooner: about 1010 s of wall
  on one uncontended core, against 1800.  The timed-out runs now spend 900 s each and give no evidence.
- Test: test_the_cpu_quota_follows_the_stage (100% for G10, including the swap-trial scope; 50% for segments; one
  CPUQuota each).  test_segments_unit.py: 48 pass.
**Effects.**
- The recorders keep the other core.  They run at nice 0, the stages at nice 19 (CFS weight 1024 against 15).
- When other half-core hourly jobs overlap a G10 stage (timing.py at :07, coverage, bin_windows, labels, pm_chain),
  the box is briefly over 2 cores of demand.  The niced jobs then yield to the recorders.
- The 1013 analysis (due 10-21 about 13:00, from the sampler since 12:56) will show whether stage overlap
  correlates with closes.  The quota can go back to half a core with the same installer pattern.
**Install: install_unit_g10cpu.sh.**
- It is install_worker_pkgcheck.sh (QMS #160r2-r5) with this file, its pins (old fe2450a6..., new b11086c1...), mode
  644, and an import check that the installed module gives 100% to G10 and 50% to segments.
- Its harness test_install_unit_g10cpu.sh is derived the same way: 11 cases, ALL PASS on the box.
**Not in this change.**
- The hours whose G10 failed keep their written results without G10 evidence: the OOMs since 2026101820, and the
  timeouts of 2026102015 and 2026102016.  Re-running them would replace written results: a separate decision.
- Less work per stage: sharing the duplicate ordinal pass would save about 13%.  Decompression dominates and comes
  back on every pass over the view.  A later design.
**Questions:** Q1 is one core for the G10 stage acceptable for the recorders under the stopping rule?  Q2 is the
change correct?  Q3 is the installer, derived from the approved pattern, correct?

## A21. The recorders' CPU weight (design for QMS #163; operator yes 2026-10-20)
**#163r1: APPROVE, no required changes** (Astra, header-verified).  **APPLIED 2026-10-20 20:14:42 UTC**
(apply_recorder_cpuweight.sh 2b01516e..., exit 0).  Both units are at cpu.weight 1000, with drop-ins
/etc/systemd/system.control/<unit>.d/50-CPUWeight.conf.  There was no restart: recorder_v4 MainPID 655 (since 10-17
11:56:34) and recorder_v4_aux MainPID 205973 (since 10-20 10:32:11) are unchanged.  Astra's note: the signal trap
ends before the done marker, and harness E shows TERM only.
**Facts (2026-10-20).**
- The first one-core G10 stage, 2026102017 (19:50:05-20:04:04, 804.5 s CPU), completed with evidence.  Sampler
  (ws_lag_sampler, 1 s) by window:

  | window | main: cpu | main: stall | main: rxq>0 | main: rxq p99 | aux: stall | aux: rxq p99 |
  |---|---|---|---|---|---|---|
  | no G10, 19:20-19:50 | 0.17 core | 3.5% | 10% of samples | 16.7 KB | 1.9% | 3.1 KB |
  | G10 at half a core, 18:02-18:32 | 0.19 | 6.5% | 12% | 25.7 KB | 3.8% | 5.8 KB |
  | G10 at one core, 19:50-20:04 | 0.27 | 14.7% | 38% | 62.9 KB | 8.2% | 37.2 KB |

- The cause is not separated: the one-core window spans the 20:00 boundary, and the recorders' own load was about 50%
  higher.  Whether any close followed is part of the 1013 analysis.
- Nothing favours the recorders today.  Both recorder services, cron.service (every cron job runs there), the
  rv4-*/run-* stage scopes and rv4-wslag are siblings in system.slice, all at cpu.weight 100.  Root level: system.slice
  100, user.slice 100.  Nice orders processes only inside one cgroup (#162).
**Change.**
- `systemctl set-property recorder_v4.service CPUWeight=1000` and the same for recorder_v4_aux.service.  Each is live
  and needs no restart: the cgroup's cpu.weight now, plus a persistent drop-in
  /etc/systemd/system.control/<unit>.d/50-CPUWeight.conf.
- Under contention, each recorder cgroup gets 10x the share of a weight-100 sibling.  When the recorders are idle,
  nothing is reserved, and G10 keeps the spare CPU.
**Execution (apply_recorder_cpuweight.sh).**
- Before: each unit is active; its MainPID, ActiveEnterTimestamp and drop-in paths are recorded; it has no control
  drop-in yet.  Otherwise it stops with nothing changed.
- After: cpu.weight is 1000; MainPID and ActiveEnterTimestamp are unchanged; the drop-in holds CPUWeight=1000.
- Any failure after the first change sets both units back to 100, checks them, and STOPs.  The records directory is
  exclusive.
- Rollback by hand: `set-property <unit> CPUWeight=100`, never `systemctl revert` (it removes drop-ins).
**Tested on the box.**
- Two persistent scratch units: applied, weight 1000, drop-ins written, the same PIDs and start times.
- A rerun refuses; a unit with a control drop-in, and an inactive unit, give nothing changed; the hand rollback gives
  100.
- Two transient units (set-property writes no drop-in for them): the post-check failed, and the script rolled back.
- The scratch units are removed.
**Verification after the change:** the sampler's stall and backlog for the recorders during the next busy G10
stages, against the table above.
**#163: APPROVE WITH CHANGES** (Astra, header-verified).
- R1: before any change, both units' live cpu.weight must read exactly 100, and every baseline read (identity,
  CPUWeight setting, drop-in paths) must succeed.  Otherwise the script stops with nothing changed.
- R2: the rollback returns its outcome.  "rolled back" is written only after each unit's live weight and systemd
  setting read 100.  Otherwise ROLLBACK INCOMPLETE names the units on stderr and in the record, with exit 2.
- Added: an INT/TERM/HUP trap from the first change on, which rolls back the same way.
- Notes applied: a weight is a relative share under contention, not strict priority; the sampler comparison is
  confounded.
- test_apply_recorder_cpuweight.sh (on the box, persistent scratch units, a sudo stub for the injections): A success;
  B a live weight of 200 (stop, nothing changed); C a failed post-check (rolled back, verified, exit 1); D the rollback
  failing too (ROLLBACK INCOMPLETE, exit 2, never "rolled back"); E TERM after the first change (rolled back,
  verified); F a rerun refuses; G an inactive unit.  ALL PASS; the scratch units are removed.
**Questions:** Q1 is the weight change safe for the recorders (no restart; nothing reserved)?  Q2 is the script
correct, the rollback included?  Q3 is 1000 right, or should the stage scopes get a lower weight instead?

## A22. Disk margin in the evening (2026-10-20; an operational note, no code change)
**What happened.**
- At 20:38 free space was 7.6 GB and falling.  The sampler paused itself three times at its 7 GiB floor (pause/resume
  markers: 30 s at 20:09, 185 s at 20:20, 276 s at 20:29).
- The thresholds below it:
  - aux_mem_watch skips a planned aux restart below 6.5 GB (the aux was at 163 MiB of its 170 MiB restart point);
  - rv4prod-watch stops the aux below 6.0 GB, and recovery is off, so it stays stopped until started by hand;
  - the main recorder's floor is 1.5 GB.
- With the operator's yes, the nightly sync_rv4raw.sh ran early (20:51:35-21:08:08), under its own rules: it md5-checks
  everything (dev 1100 files, second 570, none missing or different) and deletes only pairs older than RETAIN_MIN
  whose day seal is on Drive.  It deleted 606 files (3458 MB), and free space went to 10.78 GB.
**My error.**  I first projected "6 GB by about 21:55" from a 2-minute du/df sample (about 1.26 GB/h).  The open chunk
files (.part) are plain JSONL and are compressed only at rotation: a pm .part of 102 MB becomes a gz of about 26 MB.
So the sample overstated the net rate by about 2-3x.
**The real rates** (gz bytes per hour of data, from the files on the box):
- dev (main): 105-200 MB/h, the same on 10-19 and 10-20;
- second (aux backup pmb): about the same, until stage 3 compacts it about 29 h after the hour (10-19's is nearly
  gone);
- the legacy v4 log (raw_v4/recorder_<sid>_<day>.jsonl): uncompressed all day, 2.37 GB by 21:00; compressed at
  midnight (10-19's is 165 MB);
- net: about 0.3-0.5 GB/h in busy hours.  The day's average is 13 GB free after the 00:55 cleanup down to 7.4 GB at
  20:55, about 0.28 GB/h.
- The evening low point would probably have reached the aux guard around midnight.
**Follow-up (a design for Astra, after the 1013 analysis).**  The largest daytime consumer that can be removed is the
legacy v4 log: compress it hourly, or retire it if the task-7 sync no longer needs it.

## A23. The 1013 analysis over 24 h: results (the analysis round of A17; QMS #164, #164r1)
**#164: REVISE (R1-R3), answered in #164r1.**
- R1: every observation in the window is now validated.  A missing, unverified or incomplete observation is unknown,
  never "no socket".  The process identity must stay the same, and at least 24 samples before and 4 after the close
  are required.
- R2: no backlog, cause or remedy wording.
- R3: the counts are corrected.
The re-run (wslag_close_analysis.py at #164r1) gives the same categories for all 63 closes.  Verified observations:
recorder_v4 85,046 of 85,046 samples, recorder_v4_aux 85,042.  The excluded counts are unique records and are
unchanged.
**#164r1: ACCEPT** (Astra, header-verified) as sampled observational evidence: no cause is inferred, and no recorder
tuning is authorized by it.
**Tool:** wslag_close_analysis.py as reviewed at #164r1 (commit f4aef59, blob 1e6ad401...; the first run used b039bbc,
ef24f32d...), per #157 R1/R2 and #164 R1-R3.
- Closes come from the hourly coverage files (the recorders' own records):
  - backup: PMB `error` records with detail server_close, the code from close_code when recorded, else "unknown"
    (kept separate; none occurred in this window);
  - main: PM `error` records whose detail is a raw websocket close frame (the 10-10 build decodes no code: "unknown").
  Every other error (client-side connection loss, ping/pong timeouts, the reassembly patch, subscribe, other feeds)
  is excluded and counted.
- Join, by the unit and the time window:
  - "close_wait": the socket that was ESTABLISHED in the last sample at or before the close and is in CLOSE_WAIT
    (the server's FIN) within 5 s after it;
  - "established_then_gone": only when no socket shows CLOSE_WAIT, the sockets established before and absent from
    every sample within 5 s.
  A disappearance alone is not the key: the closed socket's descriptor lingers about 30 s while other sockets come
  and go.
- Per close: the joined socket's largest rx_queue over the 30 s before the close, and the recorder's CPU stall share
  there.  It is insufficient evidence on a sampler pause or a unit read error in the window, on fewer than 24 samples,
  on no joined socket, or on candidates that disagree.
**Window:** 2026-10-20 12:57 to 2026-10-21 13:00 UTC (86,580 s).  85,046 samples; the sampler paused 1,534 s at its
7 GiB disk floor (10-20 evening, A22).  The recorders' CPUWeight changed from 100 to 1000 at 20:14:42 inside the window
(A21).

| unit, code | closes | eligible | >= 1 MiB | 64 KiB-1 MiB | < 64 KiB | max rx_queue median / max | CPU stall median / max |
|---|---|---|---|---|---|---|---|
| backup, 1013 | 29 | 27 | 0 | 0 | 27 (100%) | 643 B / 47,150 B | 3.1% / 23.0% |
| backup, 1001 | 3 | 3 | 0 | 0 | 3 | 1,254 B / 1,254 B | 3.6% / 3.9% |
| main, unknown | 31 | 31 | 0 | 4 | 27 (87.1%) | 3,161 B / 137,335 B | 5.2% / 28.9% |

- Joins (corrected, #164 R3): backup 1013, 26 close_wait, 1 successful established_then_gone and 2 unmatched; backup
  1001, 3 close_wait; main, 29 close_wait and 2 established_then_gone.
- Insufficient evidence: the 2 unmatched backup 1013 closes.
- Excluded unique error records: main 3 client-side connection losses, 1 ping/pong timeout, 12 on the CB feed.
  Backup 6 connection losses, 1 ping/pong timeout, 1 AttributeError, 1 reassembly patch, 1 subscribe.
**What was observed (sampled observations only; #157 R1, #164 R2).**
- None of the 61 eligible closes had a sampled maximum rx_queue of 1 MiB or more on the joined socket in the 30 s
  before the close.
- 27 of the 29 backup 1013 closes are eligible, and all 27 had sampled maxima below 64 KiB (median 643 bytes);
  2 remain insufficient evidence.
- Limits:
  - rx_queue is sampled once a second, so a brief stall between samples, buffering in TLS or in the client library,
    and path effects are not observed;
  - CLOSE_WAIT shows the peer's FIN, not the application's reason for the close;
  - the join is a candidate join by unit and time, not proof of the endpoint.
- Exposure: the window is 86,580 s.  The sampler recorded 1,534 s of pauses; the verified observations are given
  above.
- The recorders' CPUWeight changed inside the window, so no configuration comparison follows.
- Faster reconnection and the union tape's redundancy (H1) remain resilience hypotheses, to be tested on their own;
  this analysis does not validate them.  No recorder tuning follows from it (#157 R4).
**Owed from #157r2 (non-blocking, the sampler's docstring):** the PID-cache update in sample(), checkpoint flags from
an unverified observation, and the "never exceeds" disk bound.  These are text corrections for the next sampler
install.

## A24. Automatic restarts after library updates (QMS #167; operator decision 2026-10-22)
- Observed 2026-10-22: unattended-upgrade installed liblzma5/xz-utils 06:33:34-06:33:40 UTC (/var/log/apt/history.log).
  needrestart (apt post-invoke, mode automatic) then restarted every service using the old library at 06:33:45,
  both recorders included, together with networkd, resolved, journald, cron and trades_sidecar.
  - recorder_v4_aux was back at 06:34:04 (19 s down) and recorder_v4 at 06:34:13 (28 s down).
  - The main session 1792238196_b6ad44f2 closed with every stream's accounting closing ("RAW SESSION NOT CLEAN"
    because the BIN_TRADE producer did not confirm its stop; exit 3).  The new main session is 1792650853_838b93e3.
  - Both capture paths were down at the same time.  The backup cannot cover that, nor a host or network failure
    shared by both paths (#167r1 framing note).
- Decision (operator): the updates stay automatic; needrestart's restart of the two recorder services does not.
  needrestart_rv4.conf, installed as /etc/needrestart/conf.d/rv4_recorders.conf, sets override_rc 0 for exactly
  recorder_v4.service and recorder_v4_aux.service.  It prevents only needrestart-driven restarts: a reboot, a manual
  restart or systemd's own Restart= handling of a failed service still restart them (#167 framing note).
  - needrestart 3.6 evals conf.d/*.conf after its main config and dies on a parse error.  It takes the first
    override_rc pattern (hash order) that matches the unit name; no default pattern matches these units, so exactly
    one decides (check_needrestart_rv4.sh reproduces both rules).
  - needrestart also restarts interpreters whose script files changed, so the override also covers a deployment of
    a new recorder file during an apt run.
- Consequence: after a library update the recorders keep the old library until a planned restart.
  `needrestart -r l -b` lists them meanwhile.  Follow-ups: a staggered planned restart (aux first, main after aux
  is capturing again), and service_check reporting a recorder that needs a restart.
- Tests: test_needrestart_rv4.sh (against the box's needrestart.conf: default, the drop-in, a broken drop-in,
  look-alike names) and test_install_needrestart_rv4.sh (success, not the reviewed file, the target exists,
  needrestart failing after the install, a second run): ALL PASS on the box.
- **#167: REVISE** (the sources were not inspected: my prompt said "do not run anything").  **#167r1: APPROVE, no
  required changes** (Astra, header-verified, commit 29ce42f).  INSTALLED 2026-10-22 14:51 UTC as
  /etc/needrestart/conf.d/rv4_recorders.conf (records /home/ubuntu/rv4prod_records/install_needrestart_rv4): the
  check shows recorder_v4 and recorder_v4_aux at 0 (one pattern each), cron at the default; the recorders were not
  restarted.  Restarts from now on are planned and staggered: aux first, main only after aux is capturing again.
