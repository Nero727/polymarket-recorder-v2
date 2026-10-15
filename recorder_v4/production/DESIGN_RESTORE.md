# Restore test and chain-check coverage labels — recorder v4 (design for QMS #127; from QMS #126 items 3, 7, 8)

## 1. Restore test (`restore_day.py`)
**Purpose.** Prove that one UTC day of the archive on Drive ("Recorder v4 raw") reconstructs exactly, without the box's
local copies: every main chunk, and every compacted backup chunk together with the main chunks it references. Run
once now for 2026-10-14 (main only; the backup started 2026-10-15), once for 2026-10-15 after tonight's upload (main and
backup), then monthly by cron and after any change of the chunk or reference format.

**Inventory (from Drive only).** `rclone lsjson --hash` of every session folder of namespaces `dev` and `second`; the
day's files are those whose name carries an hour of the day (`*_<YYYYMMDD>HH_*`). Required: for every session active
that day, every stream (book, ctrl, meta, outcome, pm, ref, spot; pmb only as reference pairs) has every hour of the
session's span within the day with contiguous parts, and every gz has its manifest and vice versa. Missing or orphan
files are failures. The state snapshots (`state/<day>/`) are listed and their JSON parsed.

**Per chunk (hour by hour, in ordinal order).** Download the hour's manifests and gz files into a scratch directory,
then check: gz bytes and sha256 against the manifest; the downloaded bytes' md5 against the Drive listing; streamed
decompression gives the manifest's raw_sha256 and raw_lines; every line is a JSON envelope of this session and
namespace; ordinals strictly increase inside the chunk and match first/last_ordinal.

**Per session and day.** The union of all streams' ordinals over the day is contiguous from the day's first to its last
ordinal; any gap is listed with the neighbouring chunk names (a gap the recorder declared as a loss in ctrl is reported
as declared, not as a restore failure). The session manifest snapshot's sources and build match the chunks' build.

**Compacted backup (namespace `second`).** Every reference pair of the day is rebuilt with `pmb_ref.verify` from the
downloaded reference body, its source manifest and its witnesses (main pm chunks downloaded from Drive), and must give
the source manifest's raw_sha256 and raw_lines; every witness is also checked against the md5 recorded in the
reference manifest. Witness chunks are kept in scratch only while a reference still needs them.

**Bounds.** Scratch holds at most the current hour plus the pm chunks still needed as witnesses (≈ 3 hours of pm,
< 1 GB); before each hour's download free space must be ≥ 6 GB + 0.5 GB + the hour's declared bytes, else the run stops
as aborted. Downloads use rclone `--max-transfer` (hard cutoff) at the declared bytes; the run executes under the stage 3
supervisor pattern (capped scope: MemoryMax 250M, CPUQuota 50 %, nice 19; RuntimeMaxSec; confirmed-empty termination;
scratch removed only after that). Read-only towards Drive and the raw tree.

**Output.** `restore_<day>_<invocation>.json` (per file result, per session ordinal coverage and gaps, per reference
pair result, totals, pass / failed / aborted) uploaded to Drive "Recorder v4 quality/restore". Pass = no failure.

## 2. Chain-check coverage labels (QMS #126 item 7)
`pm_chain_coverage.py` (run at the end of each hourly chain check) writes `pm_chain_coverage_<day>.json`: for every
15-minute window of the day, checked or not; for a checked one, its outcome per source (main, backup, union), core
groups, certain misses and undecided buckets; for unchecked ones, the reason (not sampled, NOT_READY pending,
inconclusive). The statement "certain misses / core groups" is given only over the checked windows, labelled as a
sampled lower bound, never as a day or market rate.

## 3. Order (QMS #126 item 8)
Stage 3 deletion is enabled only after: (a) tonight's dry run is checked by hand, (b) the 2026-10-15 restore test passes
including every compacted backup chunk uploaded that night, and (c) one chunk is taken end to end (upload, deletion,
rebuild from Drive). Until then the backup may pause at the aux disk guard (backup coverage lost, no data lost).

## Question for Astra (#127)
Approve this design for building? Name anything that would let a restore test pass while the archive is not
reconstructable, or an unsafe production path.
