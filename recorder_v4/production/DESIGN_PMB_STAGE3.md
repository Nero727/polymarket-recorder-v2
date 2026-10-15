# Rev 7 stage 3 — upload the compacted backup, delete the full backup chunks (design for QMS #124)

**Why now.** Stage 2 (live since 2026-10-15 17:39 UTC) keeps every full backup chunk (`pmb_*.jsonl.gz`, ~4.4 GB/day)
on the box; with 13 GB free and the aux guard at 6 GB, the backup would pause in about 1.5 days. Live results so far:
three chunks compacted to 10.3–11.0 % of their size, ≈ 99.9 % of backup payloads byte-identical to main's, every
rebuild identical, independent `verify` ok. Nothing below touches the main recorder or the main stream's data.

## What goes to Drive ("Recorder v4 raw/second/session_*/")
`sync_rv4raw.sh` (nightly 00:35 UTC, its flock) uploads in namespace `second`, besides the Binance-trade chunks:
- the **reference pairs** `pmb_*.ref.gz` and `pmb_*.ref.manifest.json` (only complete pairs: both files present, the
  body's sha256 equal to the manifest's, `rebuild.verified` true; checked before listing);
- the **source manifests** `pmb_*.manifest.json` (≈ 0.9 KB each; the full chunk's identity and accounting);
- never a full `pmb_*.jsonl.gz` (except the fallback below).
Uploads are md5-verified as today (`rclone check`). No Drive object is ever deleted by any job.

## Deletion of a full backup chunk (new `pmb_stage3.py`, nightly 02:15 UTC, under the sync flock)
A full chunk `X = pmb_<session>_<hour>_<part>.jsonl.gz` is deleted only when ALL hold, checked in this run:
1. Its local reference pair is complete (above) and its manifest names X's `gz_sha256` and `raw_sha256`.
2. Drive holds the reference body, the reference manifest and X's source manifest with md5 equal to the local files.
3. Every witness listed in the reference manifest (namespace `dev`, session, gz) is on Drive with md5 equal to the md5
   recorded in the reference manifest at compaction (that md5 was taken after the witness verified against its own
   manifest by size and sha256).
4. The daily remote rebuild (below) passed within the last 48 h.
Then: X is deleted, a ledger line is written ({X, gz_sha256, raw_sha256, ref sha256, Drive md5s, time}) and fsynced,
then X's source manifest is deleted. A source manifest without its gz is completed (deleted) only if the ledger records
X's deletion and condition 2 still holds; otherwise it is kept and reported. The ledger is uploaded with the state
snapshots. Local reference pairs whose source is deleted are removed after 24 h when Drive holds them md5-equal.
Deletion runs as the capture user (the files are its); the Drive md5 listings are made by the ubuntu wrapper (rclone)
and passed as files.

## Daily remote rebuild (proof that Drive alone suffices)
Each night before deletion: one reference pair uploaded the previous day (deterministic choice: lowest
sha256(name)), its source manifest and all its witnesses are downloaded from Drive into a temporary directory on the
box (~80 MB), rebuilt with `pmb_ref.py verify` and compared with the source `raw_sha256` and `raw_lines`. The result
(pass/fail, names, hashes) is written to a dated file and uploaded. A failed or missing remote rebuild blocks all
deletions (condition 4) and is reported.

## Fallback and degraded operation (#117r1 R2a)
- A full chunk without a complete reference pair 36 h after its end (compaction failed, deferred or witnesses gone) is
  uploaded in full by the sync (md5-verified) and from then on pruned as an ordinary pair by the existing rule; the
  log reports each such chunk. No full chunk is ever deleted without either its verified reference pair or itself on
  Drive.
- Drive unavailable: nothing is deleted; full chunks accumulate; the aux guard (6 GB) pauses the aux process (backup and
  its Binance copy); the main recorder is unaffected. The health line already records `pmb_local_bytes`.

## Gates before deletion is enabled (#117r1 R3)
- Dry run first night (`DRYRUN=1`: lists what would be deleted, deletes nothing) and its listing checked by hand.
- Offline tests: every deletion condition false in turn → nothing deleted; interruption between gz and manifest
  deletion → completed next run from the ledger; a ledger entry without Drive copies → kept; remote rebuild fail →
  nothing deleted; fallback upload path.
- End to end on the box before enabling: upload → remote rebuild → deletion of one chunk → a second remote rebuild of
  that chunk from Drive only.

## Question for Astra (#124)
Approve this stage 3 design for building? Name anything that could delete a backup chunk whose content is not
recoverable from Drive, or any unsafe production path.
