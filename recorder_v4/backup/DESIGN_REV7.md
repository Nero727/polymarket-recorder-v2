# Recorder v4 rev 7 — second capture process + lossless backup compaction, revision 1 (QMS #117 REVISE R1–R4)

Supersedes DESIGN_GAPFILL.md. Nothing is ever deleted unless it can be rebuilt byte-for-byte. Rev 7 is now delivered
in three stages, each reviewed and gated before the next. **This review: approve stage 1 for building; comment on the
stage 2–3 plan.**

## Evidence (2026-10-15; production box t3.small, 2 vCPU, 1.9 GB; scripts and outputs in `backup/evidence/`)
- **The single process falls behind in bursts.**
  - 12:30:02–09 UTC: Binance trades peaked at 2,608 msg/s and PM at 1,320 msg/s. Observed delay reached 5.2 s for
    Binance and 2.1 s for PM, in the same seconds. Every BIN_TRADE delay > 1 s in that hour came from this episode.
  - At the 14:45 open the recorder used 93% of one core while the box used 110% of 200%.
- **The backup is almost all copies.** 99.963% of pilot backup msg envelopes have byte-identical payload text in the
  primary (same market, ±30 s).
- **Reference coding worked on the pilot:** it rebuilt all 4 chunks byte-identically; 68.1 MB became 8.66 MB (12.7%).

## Stage 1 — Binance trades move to a second process (no storage change)
**Revision 2 (after QMS #118, 2026-10-15): stage 1 is split.**
- **1a (now):** aux runs next to the unchanged main recorder, which keeps capturing Binance trades; nothing is handed
  off, so an aux stop loses no data. Needs #118 R1 (installer), R2 (shutdown deadline), R5 (continuity), R6 (watchdog);
  built on branch `recorder-v4-rev7` (eaa7768). The raw namespace is `second` ("aux" is a reserved name on Windows).
- **1b (later):** the handoff (main gains `--no-binance-trades`, Gates A/B, rollback). Needs #118 R3, R4, R7, R8, R9 and
  its own review; `deploy_7.sh` and `rollback_7.sh` exit at once until then.
- Changed from below: the shutdown budget is one deadline from the start of shutdown (170 s, 60 s of it reserved for
  the raw sink), not 90 s for the stop steps; continuity bounds every hour by Binance REST (first trade id at each
  hour start), so an empty or cut-off hour shows as missing ids.

**Aux process** (`recorder_v4_aux.service`, raw namespace `aux`, own session and ordinals; program `rv4_aux.py`):
- `AuxRecorder` subclasses the main `Recorder`, so the tested run loop, raw heartbeat, clock status, session manifest
  and clean-shutdown accounting run unchanged.
- It constructs only: RawSink, BinanceTradeFeed and the market registry (in its own namespace).
- It disables, with inert stand-ins whose stop returns success: spot BIN/CB, metadata, outcome ledger, REST poller,
  PolyBolt (no credentials in its environment), and the legacy log.
- No PM connection in stage 1.
- Its session manifest adds `aux_source_sha256` (rv4_aux.py), and its build id hashes rv4_aux.py with the v4 sources.

**Unit** (aux):
- MemoryMax 200M, `Nice=5`, the same sandbox as main, no credentials;
- `ExecCondition` requires ≥ 4 GB free (main's is ≥ 2.5 GB, so aux stops first and main keeps its reserve);
- the watchdog gains aux health: active, restarts, heartbeat age, memory.

**Main** (rev 7 package, one restart):
- **Shutdown budget:** each feed stop waits ≤ 10 s, and all stop steps plus the producer check share one 90 s budget
  (TimeoutStopSec = 180). Aux inherits this.
- **`--no-binance-trades`,** but only AFTER aux has passed its gate (R4).

**Upload/prune:** `sync_rv4raw.sh` loops over namespaces `dev` and `aux` with its existing per-file md5 verification
and ordinary-pair prune. Aux chunks are ordinary pairs. Timing also runs on aux BIN_TRADE.

**Rollout and gates (R4):**
1. **Start aux while main still captures BIN_TRADE** (overlap). Gate A, after ≥ 2 h:
   - aux: 0 restarts, RSS < 150 MB, every finalised chunk verifies against its manifest;
   - **completeness:** the set of Binance trade ids (`t`) in aux contains every trade id main captured in the overlap
     (excluding the first and last minute);
   - box available memory ≥ 400 MB.
2. **Deploy main rev 7 with `--no-binance-trades`.** This is the 6f/6g procedure, with the narrow 6f stop-artefact
   exception (Astra #117 (c)).
   - Gate B, over the next 24 h: main 0 unexpected restarts; aux 0 restarts; box available memory ≥ 300 MB.
   - Main PM observed-delay p99 per hour is no worse than the same hour the previous day; at least 20 of 24 hours.
   - The window-open seconds' max delay is reported for both feeds.
3. **Rollback:**
   - if aux stops or misses trade ids, `rollback_7.sh` restores main's `--binance-trades` (unit only) and restarts main;
   - aux trade capture is never the only copy until Gate A has passed.

## Stage 1b — PARKED (revision 3, 2026-10-15, after QMS #119)
#119 accepted a manual rollback only with delivered 24/7 alerts and operator response deadlines (otherwise automatic
main restarts). The only gain of 1b is a lower receive-time lag at busy window opens, while the exchange timestamps
(Polymarket `timestamp`, Binance `E`/`T`) are recorded in every message anyway. So main keeps capturing Binance trades
and aux keeps its copy (two independent captures). `deploy_7.sh` / `rollback_7.sh` stay inert.

## Stage 2 — Polymarket backup capture in aux + compaction dry run (revision 3; for design review #120)
Goal: an independent second Polymarket connection in a separate process, covering the main recorder's reconnect gaps
and its restart gaps (25–35 s at the 2026-10-15 13:17 restart), stored losslessly at ~13 % of its size. Main is not
touched; nothing is deleted in stage 2.

**2.1 Capture.**
- `rv4_aux.py` component `pm_backup` (flag `--pm-backup` on the aux unit): a `RollingManager` subclass that starts,
  per market, ONLY the existing raw-only `PmBackupFeed` (stream `pmb`, feed `PMB:<slug>`, rev 6 pilot code, Phase A
  tested); the same discovery as main (BTC 15-min up/down, same lead and linger); no legacy log, REST poller, metadata
  or outcome ledger (main keeps those). The aux market registry records the pmb captures.
- Cost: aux's raw-only Binance trade capture used 0.012 cores (2026-10-15 15:44–16:40), main 0.30; pmb is expected at a
  few % of a core. Gate: aux memory peak < 150 MB (MemoryMax 200M), 0 restarts.
- Measured value (Phase A pilot): 123 backup-only events inside primary gaps and 58 outside recorded gaps, against
  708,411 matched; plus every main restart.

**2.2 Storage policy (#117r1 R2a).**
- Full pmb pairs are never uploaded in full: `sync_rv4raw.sh` skips `pmb_*` and `*.ref.*` files explicitly (no upload,
  no prune) in stage 2. They stay local until stage 3 deletes them after verified compaction; never evicted by age.
- Degraded policy, explicit: the backup is the capture allowed to stop for disk. The watchdog's aux guard moves from
  4 GB to 6 GB free and stops aux (pmb and the Binance copy); main still captures both and keeps its own 1.5 GB guard.
  The health line records `pmb_local_bytes` every minute.
- Budget: pmb ≈ main pm ≈ 4.4 GB/day gz; 13 GB free today → about 1.5 days until the 6 GB guard. Stage 2 therefore
  runs about 24 h; then stage 3 (reviewed) or the operator decides.

**2.3 Compactor `pmb_ref.py`** (hourly, cron :25, only final chunks; its own flock; never deletes anything).
- Witnesses: the main `pm` chunks of namespace `dev` from every session overlapping [first_recv_wall − 30 s,
  last_recv_wall + 30 s] of the pmb chunk. Each must be final and verify against its manifest (gz_bytes, gz_sha256)
  before use; its md5 is computed then (for stage 3's Drive check).
- Encoding (the PoC format, version 1): per line a shape id (dictionary of key tuples), ints as deltas, floats as
  IEEE-754 bit deltas, strings dictionary-coded, all varints; payload `REF(witness index, ordinal)` when a witness `msg`
  of the same market slug has a byte-identical payload text within ±30 s of monotonic time (CLOCK_MONOTONIC is shared
  by all processes on the box), else `LIT(text)`. Streaming with bounded digest windows.
- Rebuild before publication: decode from the local witness files; raw sha256 and raw line count must equal the pmb
  manifest's; otherwise no ref pair is published, the source stays, the failure is recorded.
- Hash semantics (#117r1 R3): `<chunk>.ref.manifest.json` = {format, encoder sha256, source {gz, gz_bytes, gz_sha256,
  raw_sha256, raw_lines}, witnesses [{namespace, session, gz, gz_bytes, gz_sha256, raw_sha256, md5}], ref {name,
  bytes, sha256 of the compressed body}, rebuild {verified: true, raw_sha256, raw_lines}}. A pair is complete when both
  files exist, the body's sha256 equals the manifest's, and the rebuild is verified. Publication: body (tmp, fsync,
  rename), then the manifest (tmp, fsync, rename) as the commit marker; a body without a manifest is redone.
- Limits (#117r1 R2b): starts only with ≥ 8 GB free; before each chunk requires free ≥ 6 GB + 2 × source gz; scope
  MemoryMax 250M, CPUQuota 50 %, nice 19, ionice idle; output written only next to its source in the aux session.
- Dry-run gates for stage 3: ≥ 24 h of chunks, every rebuild identical, ref ≤ 20 % of source, encoder peak < 250 MB,
  < 5 min CPU per hour of data.

## Stage 3 — upload and deletion (plan; reviewed again before building)
- `sync_rv4raw.sh` uploads complete ref pairs explicitly (body, then manifest; md5-verified).
- A full pmb pair is deleted (gz first, then its manifest) only when: its ref pair is verified on Drive; every witness
  named in the ref manifest is on Drive with the recorded md5; the local rebuild was verified. Drive objects are never
  deleted. A manifest without its gz plus a verified-ref record = an interrupted deletion, completed idempotently.
- Daily remote rebuild of one chunk on the box (ref pair and witnesses downloaded from Drive into a temporary
  directory, rebuilt, raw sha256 compared). Gate before deletion is enabled: end-to-end upload → delete → remote rebuild,
  and a crash at each publication and deletion step.

## Question for Astra (#120)
Approve stage 2 (2.1–2.3) for building? Name anything that would still lose or corrupt data, or block stage 3.
