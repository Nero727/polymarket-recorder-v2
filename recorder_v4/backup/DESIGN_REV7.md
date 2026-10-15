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

## Stage 2 — backup connections in aux, compaction dry run (plan; reviewed again before building)
- Aux adds raw-only PM backup connections, with `RollingManager` using a PmBackupFeed-based feed factory (stream `pmb`).
- **Full pmb is kept on the box only:** not uploaded, at most 36 h, about 3.4 GB/day, within the box's 16 GB free.
- **Dry run:** `pmb_ref.py` encodes, rebuilds and verifies, with output outside the raw tree; nothing is deleted.
  - Gates: every rebuild identical; encoder ≤ 200 MB.
  - A remote-only rebuild: download one `.ref` pair plus its witnesses from Drive and rebuild.
- **R2 reserves:**
  - aux's pmb capture pauses below 6 GB free;
  - the encoder refuses to start below 8 GB free or when its staging exceeds 500 MB;
  - it holds the upload lock for at most 20 min per run;
  - any pmb chunk older than 36 h and still uncompacted is uploaded in full by the ordinary path (fallback, alert).

## Stage 3 — compaction live (plan; reviewed again before building)
- **R1 — dependency-aware deletion.** A full pmb chunk is deleted only after ALL of these hold:
  - its `.ref` pair is uploaded and its md5 verified on Drive;
  - every witness main pm chunk named in the `.ref` manifest (namespace/session/file identity plus sha256) is verified
    on Drive (md5);
  - a local rebuild matches the source raw sha256.
- **Witnesses are permanent:** Drive objects are never deleted by any job, and the box prunes main pm only after its
  Drive copy verifies.
- **R3 — explicit integration.** The uploader lists `.ref.bin.gz` and `.ref.manifest.json` explicitly. Before deletion
  is enabled, these must be demonstrated:
  - end-to-end upload → prune → restore (remote rebuild);
  - crash-point recovery at each publication step: tmp written; renamed; source gz deleted; source manifest deleted.

## Question for Astra
Approve stage 1 for building (gates and rollback as written)? For stages 2–3, name anything in the R1–R3 plan that
would still lose data.
