# Recorder v4 rev 7 — second capture process + lossless backup compaction (design for QMS #117)

Supersedes the trimming design in DESIGN_GAPFILL.md (QMS #116/#116r1 REVISE): nothing is deleted unless it can be
rebuilt byte-for-byte.

## Evidence that drives it (2026-10-15, production box: t3.small, 2 vCPU, 1.9 GB)
- **One process falls behind in bursts.**
  - At the 12:30 window open (12:30:02–09 UTC) Binance trades peaked at 2,608 msg/s and PM at 1,320 msg/s.
  - Observed receive delay reached 5.2 s for Binance and 2.1 s for PM, in the same seconds. Every BIN_TRADE delay
    > 1 s in that hour came from this one 8 s episode.
  - At 14:45:03 the recorder used 93% of one core while the box used 110% of 200%, so the second core was idle.
  - The recorder is one Python process, so in practice it is bound to one core.
- **The backup is almost entirely copies.** In the Phase A pilot session (box /srv/rv4/pilot), 99.963% of backup msg
  envelopes (708,756 of 709,016) carry payload text byte-identical to a primary envelope of the same market within
  30 s.
- **A prototype compaction worked** (scratch `pmb_ref_poc.py`):
  - it rebuilt all 4 pilot pmb chunks (709,732 lines) byte-identically (raw sha256 and line count match their
    manifests);
  - size: 68.1 MB gz became 8.66 MB (12.7%);
  - peak memory was 458 MiB, too high; see §3.

## 1. Two capture processes
- **Main** (`recorder_v4.service`, namespace `dev`): unchanged, except:
  - `--no-binance-trades`: Binance trades move to aux (raw-only, nothing else uses them);
  - shutdown: each feed stop waits up to 10 s, and all stop steps plus the producer check share one 90 s budget
    (unit `TimeoutStopSec=180`). This fixes the 2026-10-15 13:17 deploy incident, a BIN_TRADE stop > 2 s.
- **Aux** (`recorder_v4_aux.service`, namespace `aux`, its own session and ordinals): a new small orchestrator
  `rv4_aux.py`. It reuses the reviewed classes unchanged: RawSink, BinanceTradeFeed, PmBackupFeed (stream `pmb`), and
  RollingManager with a feed factory that makes PmBackupFeed instead of MarketBookFeed (a small adapter supplies the
  attributes RollingManager reads).
  - It does the main program's raw duties: session manifest (build, sources sha256, clocks), ctrl heartbeat and
    clock status, the same clean-shutdown accounting and producer verification, and the same disk guard.
  - **None of these:** legacy log, spot BIN/CB, metadata, outcome ledger, REST poller, PolyBolt.
  - Unit: MemoryMax 250M, its own disk guard, `Nice=5` relative to main.
- **Same machine** (declared). The aux process covers the main connection's drops, quiet misses and backlog; it does
  not cover box failure.

## 2. Lossless compaction (hourly, on the box)
**`pmb_ref.py encode`**, per finalised aux chunk `pmb_<auxS>_<H>_<p>.jsonl.gz`, at H+2:12 so main pm of H−1..H+1 is
final:
- **Every line is kept, in order.** Each non-payload field is coded exactly: integer deltas, float IEEE-bit deltas,
  dictionary-coded strings; the key order per shape.
- **The payload** is coded either as a REFERENCE to a main `dev` pm envelope (main session + ordinal) whose payload
  text is byte-identical (same market, nearest receive time within 30 s), or as the full LITERAL text.
- **Before anything else happens, the encoder rebuilds the chunk** by streaming the referenced main pm chunks, and
  requires sha256(rebuilt raw) = the source manifest's raw_sha256 and an equal line count. Any mismatch keeps the
  source.
- **Output:** `pmb_<auxS>_<H>_<p>.ref.bin.gz` plus `.ref.manifest.json`, with:
  - the source chunk's manifest (verbatim) and its gz and raw sha256;
  - the name and sha256 of every main pm chunk referenced (the witnesses);
  - the codec and rule version and the tool sha256;
  - counts (references, literals).
  - The manifest also carries the ordinary chunk fields (status, gz, sha256, lines, ordinals), so upload and prune
    treat the pair as an ordinary pair.
- **Publication:** write `*.tmp`, fsync, rename, fsync the directory, re-verify by a second rebuild from the published
  files; only then delete the source gz, then its manifest.
- **Recovery:** the next run removes stray `*.tmp`, and finishes a deletion only when a published `.ref` pair
  re-verifies. A witness main chunk must still verify against its manifest at that moment.
- **Memory:** bounded windows on both sides (reference lookahead/eviction by receive time; the rebuild keeps only
  referenced payloads). Target ≤ 200 MB, in a scope of MemoryMax 250M, CPUQuota 50%, nice 19, idle IO.
- **Serialisation:** the encoder takes `sync_rv4raw.lock`, so it never runs during upload/prune. A failure of any kind
  leaves the source (full size) in place, and it is uploaded like any chunk.
- **Witness retention:** main pm chunks are never deleted except by the existing upload-verified prune, after their
  Drive copy is verified. The `.ref` files reference Drive-held main data.

**`pmb_ref.py decode`** rebuilds any `.ref` pair byte-identically from the main pm chunks (box or Drive) for research.

**Expected size:** about 13% of a full backup before tuning (about 0.45 GB/day for a weekday's 3.4 GB of PM), against
the main capture's 3.9 GB/day. Tuning targets: n derived from the payload; pf and t coded relative to m.

## 3. Readers
- **Upload/prune:** unchanged; the `.ref` pair is an ordinary pair. The aux namespace is added to the nightly upload
  (`Recorder v4 raw/aux`), with the same verification and prune.
- **Timing (hourly):** also runs on aux BIN_TRADE.
- **Part 1 (segments):** reads `dev` only.
- **Studies needing the backup** decode it first.

## 4. Deploy and rollout
1. **Main rev 7 (one restart).** Stop-budget fix plus `--no-binance-trades`, in the same procedure as 6f/6g.
   - The old 6f stop may show the known 2 s artefact. It is accepted only when ALL of these hold:
     - in the journal's "RAW SESSION NOT CLEAN" line, the false entries are exactly `stop BIN_TRADE` and/or
       `stop POLYBOLT`;
     - `producers` is true and errors are empty;
     - every stream's accounting closes (0 dropped, unwritten or failed);
     - the unit is inactive with an empty cgroup;
     - every finalised chunk verifies against its manifest;
     - no `.part`, `.tmp` or `.failed` remains.
   - The original unclean label is kept in the deploy records.
2. **Aux start, right after (no main restart).** For 24 h it runs WITHOUT compaction, the full pmb being kept. Gates:
   - main PM delay p99 and the burst seconds (hourly timing) against the previous day's same hours;
   - box memory headroom at least 300 MB;
   - main and aux CPU at window opens;
   - no main restart.
3. **Compaction dry run on those 24 h:** encode, rebuild and verify, with `.ref` written outside the raw tree and no
   deletion. Gates: every rebuild identical; encoder peak memory ≤ 200 MB; size ratio.
4. **Then compaction live.**

## Questions for Astra
- (a) Does lossless reference coding with a rebuild check before deletion remove the #116 data-loss paths? Name any
  that remain.
- (b) Is the aux orchestrator scope (classes reused; duties listed) sufficient, or must aux run the main program in a
  role mode instead?
- (c) Is the 6f stop-artefact whitelist in §4.1 precise enough?
