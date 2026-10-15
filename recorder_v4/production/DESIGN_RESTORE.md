# Restore test and chain-check coverage labels — recorder v4, revision 1 (QMS #127 R1–R6)

## 1. Independent anchors of completeness (R1, R2)
The restore test never infers completeness from the files that survive. Two anchors, both written on the box from the
local chunks before any local deletion and stored on Drive:
- **Closed session:** the recorder's final `session_manifest.json` (state snapshot on Drive) gives `final_sink_status`:
  per-stream line counts (`accounting.<stream>.out`, all `closes`), the total ordinals issued (`ordinal`) and
  `chunks_finalised`. Example, session 1791733632_b24e1484 (dev, 2026-10-11 15:47 to 2026-10-15 13:17 UTC): book 159,683,
  ctrl 11,841, meta 20,247, outcome 3,120, pm 131,005,037, ref 665,398, spot 56,096,723 = 187,962,049 = `ordinal`.
  A closed-session restore passes only if exactly `chunks_finalised` chunks are restored, every stream's restored line
  count equals its `out`, and every ordinal of the session occurs exactly once (a bitmap over the ordinal range; a
  duplicate or a missing ordinal fails).
- **Day seal** (for sessions still open): `rv4_seal.py`, run by the nightly sync after its uploads and before its prune,
  writes `seal/<namespace>/<day>.json` for the previous UTC day: for every session, every chunk manifest whose hour lies in
  the day (stream, gz, gz_bytes, gz_sha256, raw_sha256, raw_lines, first/last ordinal, part), per-stream line totals, and
  the day's ordinal boundaries; it verifies before sealing that all of the day's chunks are final and present locally,
  that each stream's parts are contiguous, and that the day's first ordinal is the previous day's last + 1 (from the
  previous seal) — otherwise the seal is written as `incomplete` with the reasons and no deletion relies on it. The seal is
  uploaded (md5-verified) before the prune runs. A day-restore passes only against a `complete` seal: exactly the sealed
  chunks, each matching its sealed identity, every ordinal of the day's range exactly once, and the range adjoining the
  neighbouring days' seals (or the session's start/end).
A declared capture loss in ctrl explains a gap in what the recorder received; it never excuses a missing archived
object or a missing recorded ordinal (R2).

## 2. Restore test (`restore_test.py`) (R3–R5)
- **Scope:** one closed session, or one sealed day of every session of both namespaces. Expected streams per namespace:
  `dev` = book, ctrl, meta, outcome, pm, ref, spot; `second` = ctrl, spot and pmb. Sparse streams are expected exactly as
  the anchor lists them (no invented empty hours). pmb is valid as (a) reference body + reference manifest + source
  manifest, or (b) the full chunk + its manifest (fallback); a pmb chunk with neither fails.
- **Per chunk:** download from Drive; gz bytes and sha256 against the anchor and the manifest; md5 against the Drive
  listing; streamed decompression gives raw_sha256 and raw_lines; every line's envelope carries the session id and an
  ordinal; ordinals strictly increase within the chunk and match first/last; each ordinal is set in the bitmap (already
  set = duplicate = failure).
- **pmb references:** every named witness is fetched from Drive even when it lies outside the target day or session;
  the reference body, reference manifest and source manifest are checked against each other (source gz_sha256 and
  raw_sha256 equal in both manifests); the rebuild streams its reconstructed lines through the same per-line checks
  (envelope, session, ordinals into the second namespace's bitmap) and must give the source manifest's raw_sha256 and
  raw_lines (`pmb_ref.rebuild` gains an optional per-line callback; nothing else in it changes).
- **Pass (R4):** the whole expected scope was verified — every anchored chunk, every dependency and every required
  metadata file — with this invocation's valid result and the supervisor's normal completion. Aborted, partial, skipped,
  unsealed or metadata-missing runs are not a pass.
- **Bounds (R5):** the worker runs under the stage 3 supervisor (capped scope, RuntimeMaxSec, confirmed-empty
  termination, scratch removed only then). Every download — chunks, witnesses, reference files, manifests, metadata —
  is admitted against one aggregate scratch budget (SCRATCH_MAX_B = 1 GB) with its declared size; the supervisor polls
  the scratch size, the disk reserve (6.5 GB) and the deadline, and kills on a breach; rclone `--max-transfer`
  (hard cutoff) per download. Files are deleted from scratch as soon as no remaining check needs them.
- **Output:** `restore_<scope>_<invocation>.json` uploaded to Drive "Recorder v4 quality/restore" (a Drive write, not
  to the raw archive).

## 3. Chain-check coverage labels
`pm_chain_coverage_<day>.json`: every 15-minute window of the day, checked or not; per checked window its outcome per
source, core groups, certain misses, undecided buckets; unchecked windows with their reason. Certain-miss counts are
lower bounds within the checked windows only; no rate is stated for unsampled windows, the day or the market.

## 4. Deletion order (R6)
1. Tonight's dry run checked by hand. 2. Closed-session restore of 1791733632_b24e1484 passes (main), and the sealed
day 2026-10-15 restore passes for both namespaces including every compacted backup chunk. 3. **Canary:** one compacted
backup chunk, chosen after (2), is re-verified from Drive, deleted alone (`pmb_stage3.py prune --canary <chunk>`), then
rebuilt again from Drive only. 4. Only then ENABLE_DELETION. The Drive witnesses, source and reference manifests and the
versioned decoder (`pmb_ref.py` format 1, kept in the repository and on the box) are retained for the lifetime of every
dependent backup; the gate evidence names the archive inventory and format it verified. Until step 4 the backup may
pause at the aux disk guard: future backup coverage is lost, records already persisted are not.

## Question for Astra (#127r1)
Do R1–R6 close? Approve this revision for building?

## 5. Implementation notes (built for code review; where the build interprets or departs from sections 1-4)
- **Scratch budget 400 MB, not 1 GB.** Chunks are at most ~28 MB and a reference pair's witnesses ~80 MB (three, measured
  on the box); free space is ~11 GB against the aux guard's 6 GB.  Admission at RESERVE_B + HEADROOM_B + 400 MB = 6.9 GB,
  kill below 6.5 GB, so a restore never takes the box below the aux guard.  Deadline TOTAL_MAX_S = 5 h.
- **Boundaries.** A closed session that began before the first seal (b24e1484) has no previous seal and does not start
  at ordinal 1: its day start is labelled `closed_session_anchor`, and a day pass with such a label counts only together
  with that session's closed-session restore (the result lists them in `closed_session_dependencies`).  An open session
  without the next day's seal is aborted before any chunk download (its end boundary needs that seal); so the 2026-10-15
  day restore runs after the 2026-10-17 00:35 sync.  A lost tail ordinal of a day cannot be seen inside that day; the
  next seal's adjacency catches it.
- **Seal statuses** complete / incomplete / `empty` (a namespace with no session in the day; the day restore accepts it).
  The sync seals every unsealed past day (catch-up, at most 7) before its local cleanup; if sealing or the seal upload
  fails, that namespace's cleanup is skipped for the run.
- **Scope of the day check.** Unsealed chunks of the day are looked for in the sealed sessions' Drive directories; a
  session absent from the seal altogether is not discovered by the restore (the seal reads every local session
  directory).
- **Anchor of b24e1484.** Its manifest says `clean: false` because the Binance-trade producer did not stop within its
  timeout (`"stop BIN_TRADE": false` in the stop log); the sink itself closed with every stream's accounting closing,
  written = received, and no record rejected after close.  The final sink status is used as the anchor; the result
  records `clean` and the cleanup errors.
- **Per-line read.** Session, stream and ordinal are read from the envelope prefix (the first `,"s":"` and `,"o":` are the
  envelope's: JSON strings escape `"`), cross-checked by a full JSON parse of each chunk's first line and every
  100,000th; integrity of every byte comes from raw_sha256.
- **Supervisor and canary.** `pmb_stage3.supervise` is the former `supervise_rebuild` with the worker, names and limits
  as parameters (stage 3 behaviour unchanged).  `pmb_stage3.py prune --canary <session dir>/<pmb gz> --delete` deletes
  that one chunk by the reference-pair rule (1)-(4) without the enable flag, touches nothing else, and exits 1 unless
  exactly that chunk was (or in a dry run would be) deleted; the re-check is `restore_test.sh chunk:<ns>/<dir>/<gz>`.
- **Coverage labels** (`pm_chain_coverage.py`) are written once per day by the hourly chain job, only when none of the
  day's sampled windows is pending; unchecked windows are labelled not sampled, before the check started, or no result.
