# Space-saving PM backup ("gap-fill") — design, revision 1 (QMS #116 REVISE R1–R6)

**Goal.** Cover what the primary PM connection misses, at a small fraction of a full backup's storage (about
3.4 GB/day):
- the 5–10 reconnect gaps a day (0.15–0.5 s each);
- quiet misses. In the Phase A pilot (3 windows, `A7_pair_pilot.json`):
  - the backup carried 58 price-change events the primary lacked OUTSIDE any recorded gap;
  - it carried 123 such events inside the recorded gaps (658 ms);
  - 708,411 events matched.

The backup is trimmed hourly. Only messages PROVEN to be copies of primary messages are deleted.

## 1. Capture — recorder rev 6h
- **`--pm-backup` on.** This is the reviewed pilot: a raw-only second connection per market, stream `pmb`, with its own
  epochs. It shares the process, sink and disk, so it covers connection-level misses only.
- **Shutdown (R6).**
  - Each feed stop waits up to 10 s, instead of 2 s.
  - All stop steps and the final producer check share one 90 s budget, so the total stays below the unit's
    `TimeoutStopSec=180`.
  - Cause: on 2026-10-15 the BIN_TRADE thread needed more than 2 s, and that made a complete session "not clean".
- **The memory cap stays at 527 MiB (answer (d)).**
  - The watchdog already alerts on memory.
  - Dual capture is qualified in phase 1 (§5) before deletion is switched on.

## 2. Trim — what is deleted (R1, R2)
**When.** Hour H is trimmed at H+2:12, so pm, pmb and ctrl of H−1, H and H+1 are all finalised and immutable.

**Pass A — copy proof, one streaming pass over pm and pmb merged by global ordinal, per market:**
- **Event identity:** `json.dumps(event, sort_keys=True, separators=(",",":"))`, pair_compare's rule; full content.
- **Matching:** each pmb event is matched one-to-one to a pm event with identical identity within ±30 s of receive time
  (FIFO), keeping multiplicity.
- **Ambiguity:** an identity seen more than once on either side within the window is ambiguous and never matched.
- **A pmb envelope is DELETABLE only when** it parses, every event in it is a dict with a one-to-one match, and none
  is ambiguous. The pm envelopes holding the matches are its *witnesses*.
- **Everything else is KEPT:** unmatched, ambiguous, unparseable, non-dict or unknown content; any envelope whose ±30 s
  window reaches beyond the loaded neighbour hours; every non-`msg` envelope (open, close, reconnect, sent, error,
  ping).
- **Memory:** bounded by the window. About 30 s × 2,000 events/s per market, a few MB.

**Pass B — replay chains around primary gaps:**
- A recorded primary gap is pair_compare's definition: from the earliest disconnect evidence of the old epoch to the
  first payload of the next.
- For each gap and asset, the chain runs from the backup's latest `book` event BEFORE the gap start (in the same backup
  epoch) through gap end + 10 s.
- **Every** pmb envelope of that market in that span is KEPT, whether or not it is a copy.
- A chain that would need data across a backup epoch end or a loss interval, or that has no backup book in its epoch,
  is kept as far as it goes and labelled `replayable: false`.

## 3. Output — exact and bound (R3)
**Files.** Per source chunk `pmb_<S>_<H>_<p>.jsonl.gz`:
- `pmb_<S>_<H>_<p>.kept.jsonl.gz`: the kept envelopes, byte-identical lines, in ordinal order;
- `pmb_<S>_<H>_<p>.kept.manifest.json`, which an ordinary chunk reader can use: status, gz name, hashes, line count,
  first/last ordinal, stream `pmb`.

**The trim manifest also records:**
- the session and build; the tool sha256 and rule version;
- the source chunk: name, gz and raw sha256, lines, first/last ordinal;
- the sha256 of every pm and ctrl input chunk;
- kept counts by reason, and the replay chains (market, asset, gap, span, first book ordinal, `replayable`);
- **the omission ledger**, embedded as base64 gzip with its sha256: for every deleted pmb envelope, its ordinal and
  the witness pm ordinal for each of its events (delta-encoded).

**Exactness.** The ledger lists the deleted ordinals exactly. Source ordinals = kept ∪ deleted, which is checked before
writing. Nothing outside pmb is ever excused: the ledger covers pmb ordinals only, and part 1's loss rule treats only
those as intentionally omitted.

## 4. Safety (R4, R5)
- **Publication:**
  - write `*.tmp`, fsync, re-read and verify (hashes, counts, kept ∪ deleted = source), rename, fsync the directory;
  - only then delete the source gz and then its manifest.
- **Recovery:** the next run removes stray `*.tmp`, and finishes a deletion whose verified outputs exist. Anything
  unexpected leaves the source in place and logs why.
- **Serialisation:** the trimmer takes `sync_rv4raw.lock` (`flock -w 600`), so it never runs during the nightly
  upload/prune.
- **Witnesses:** pm witness chunks are ordinary chunks, uploaded and kept like all pm data. The trimmer checks that
  each witness chunk still verifies against its manifest before deleting anything.
- **Readers, before deletion is enabled:**
  - the nightly upload and prune treat `.kept` pairs as ordinary pairs (same manifest fields) — this needs a test
    run;
  - segments.py (part 1) accepts `.kept` pmb files and the ledger's intentional omissions.
- **Resources:**
  - the trimmer runs in its own systemd scope (MemoryMax 250M, CPUQuota 50%, nice 19, idle IO), separate from the
    recorder;
  - any limit hit, error or missing input stops the trim and keeps the originals.
- **Fallback storage:** if trimming stops, pmb stays full: about 3.4 GB/day on the box (pruned after upload like
  everything else) and on Drive. The run log alerts at once.

## 5. Rollout
1. **Phase 1.** Deploy rev 6h (backup on, shutdown fix), with the trimmer in dry-run: it writes `.kept` outputs and
   ledgers under `trim_dryrun/`, outside the raw tree, and deletes nothing.
   - Qualify over at least 6 hours: recorder CPU, memory and PM delay p50/p99 (hourly timing) against the hours
     before; the trimmer's peak memory and CPU; retained bytes per hour; chain counts.
2. **Phase 2.** Enable deletion only if phase 1 is clean.

## 6. Deploy rev 6h (R6)
- The 6f/6g procedure, plus the unit's ExecStart gaining `--pm-backup` (unit swap and daemon-reload).
- **The exception for the running 6f's 2 s artefact.** An unclean old-session stop is accepted ONLY on the pinned 6f
  build (manifest 09b5e437…), and only when ALL of these hold:
  - per the journal's "RAW SESSION NOT CLEAN" line, the false entries are exactly `stop <feed>` keys and
    `producers` is true;
  - errors are empty;
  - every stream's accounting closes, with no dropped, unwritten or failed records;
  - the unit is inactive and its cgroup empty;
  - no `.part`, `.tmp` or `.failed` chunk remains.
- The original unclean label is kept in the deploy records.

## Question for Astra
Do R1–R6 close as written? Name any remaining data-loss or unsafe-deploy path.
