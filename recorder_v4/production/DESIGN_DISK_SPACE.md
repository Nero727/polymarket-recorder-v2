# Disk space: what uses it, what can be saved (design for QMS #178)

The operator's request (2026-11-01): "Why not just keep [the backup's data] for a day, check if it's needed, and delete
it if not?", then "Have Astra look at it as well, and then build a solution that would save disk space."  Drive is now
400 GiB (304 GiB free).  The box has 51 GB (17 GB free) and its aux guard trips at 6 GB.

## Measurements (2026-11-01, read-only)

**Drive, our folders.**
- Recorder v4 raw dev S2 (since 10-22): 28.99 GB.  Its sealed daily volume is 1.88-3.60 GiB, depending on market
  activity (10-26..10-31 dev seals).
- Recorder v4 raw second: 5.10 GB in total since 10-15.
- Recorder v4 quality: 5.76 GB.  Of that, labels are 3.74 GB (1,564 files), pm_chain 1.22 GB and segments 0.58 GB.
- Daily growth: main ~2.8 GiB, backup ~0.4 GiB, quality ~0.36 GiB.  That is ~3.5 GiB/day, so ~87 days of room.

**Box.**
- The quality tree is 6.0 GB and is never pruned, so it grows ~0.4 GB/day: labels 3.5 GB, pm_chain 1.5 GB (of which
  the _rpc evidence files are 1.2 GB), segments 0.55 GB.
- Main raw waits for the 00:35 upload: up to one day, 1.9-3.6 GiB.
- Full backup chunks wait for stage 3 at 02:15: 2.1-2.8 GiB/day.
- The main recorder's old-format log (/var/lib/polybot_recorder/raw_v4) reaches ~2.5 GB uncompressed by midnight and
  is gzipped to ~130 MB at rotation.  Task 7 is retired, so it is no longer uploaded or deleted.
- The aux guard tripped at 00:00 on 10-31: the daily low comes just before the 00:35 sync.

**Compression tests.**
- A label (24,659,411 bytes) gzipped at -6 is 942,545 bytes (26x smaller).
- One main pm chunk (26,337,444 bytes at gzip -6; 268 MB raw), at 50% of one core:
  - gzip -9: 24,903,405 bytes (-5%), 21 s;
  - zstd -19: 19,179,635 bytes (-27%), 472 s.

## Findings
- **F-a The operator's idea already exists for the backup: stage 3 (#124).**
  - A full backup chunk is kept until its reference pair is complete and on Drive md5-equal, with its witnesses
    there, and the daily remote rebuild has passed.  It is then deleted, about a day after it was written.
  - The reference pair is ~10% of the chunk: ~99.9% of backup payloads are byte-identical to the main's.
  - What remains on Drive, ~0.4 GB/day, is the backup's own content (residual payloads, spot, ctrl).  This is what
    the union and the restore test need.
  - Dropping more of it saves at most ~0.3 GB/day and breaks the union's re-verification.  Not proposed.
- **F-b The main raw stream dominates Drive (~80%) and cannot be recompressed on this box.**
  - zstd -19 saves 27% but costs ~8 CPU-minutes per chunk.  At ~90 chunks/day that is ~12 CPU-hours a day on a
    t3.small.  gzip -9 saves 5%.
  - Not proposed.  The long-run remedy for Drive is a retention or archive policy, which is a separate design before
    Drive fills (~late January).
- **F-c The box loses margin to quality files that only grow, and to the old-format log.**  D1-D3 address these.

## Proposal
**D1. Labels stored gzip-compressed, with an unchanged identity.**
- A label's identity stays its LOGICAL name eligibility_<H>_v<k>.json plus the sha256 of its JSON content (the
  decompressed bytes).  For every existing label that equals today's file sha256, so the supersession chain,
  summaries' pins (historical reads) and exports keep matching.
- Storage form: eligibility_<H>_v<k>.json.gz, gzip with mtime 0.
- eligibility.py writes .json.gz.  versions() / LABEL_RE in eligibility.py and rv4_research.py accept both forms.
  If one version exists in both forms, it is `invalid` unless the content sha256 is equal.
- sha256() of a label, everywhere (supersedes, label_for, as_of pins), is the content hash.  valid_label compares
  supersedes.file with the logical name.  eligibility_run.sh uploads *.json.gz (--immutable).
- One-time conversion (convert_labels.py), under the eligibility flock:
  1. Per file: write .json.gz.tmp, decompress it and require sha256 equal to the .json's file sha256, rename it.
  2. Upload the .gz files and md5-check them on Drive.
  3. Only then delete the .json (box and Drive, permanently), one ledger line per file.
- Effect: box 3.5 -> ~0.15 GB; Drive 3.7 -> ~0.15 GB; growth ~0.23 -> ~0.01 GB/day.  F1's rebuild churn still costs
  CPU but ~1 MB per version instead of ~25 MB.

**D2. Local pm_chain RPC evidence pruned once on Drive.**
- Nightly: a pm_chain_<W>_rpc_<attempt>.jsonl.gz older than 7 days is deleted from the box when its Drive copy
  (quality/pm_chain) is md5-equal.  One ledger line per file.
- Reports (pm_chain_<W>.json, which labels bind) and coverage labels stay local.  Nothing reads an rpc file after its
  report is written: pm_chain_check.py writes it once and the report names it.
- Effect: box -1.1 GB now, -0.08 GB/day.

**D3. The old-format log's closed files deleted daily** (operator decision 2026-11-01: Task 7 data not used is deleted).
- Nightly at 03:00: every /var/lib/polybot_recorder/raw_v4/recorder_*.jsonl.gz that no process holds open is deleted
  as its owner, with a ledger line (name, size, sha256).
- The live file is never touched.  Ending the writer itself is a main-recorder change, so it waits for the next
  recorder upgrade.

**D4. Operator actions, outside this build.**
- Grow the EBS volume by 20 GB (~$2/month; growpart + resize2fs online).
- On the operator's yes, delete obsolete box files: old VS Code server copies (~3 GB), Docker images (Docker
  disabled, 1.9 GB) and the 10-10 recorder test runs /srv/rv4 (1.2 GB).
- A new service_check baseline, after trades_sidecar was stopped and disabled on 11-01.

**Net effect.**
- Box: ~+4.7 GB now, and growth of the quality tree drops from ~0.4 to ~0.1 GB/day.  With D4: ~+30 GB.
- Drive: -3.6 GB now and ~-0.22 GiB/day (~92 days of room).

**Install** (the install_labels_p3 pattern):
- pinned files, the eligibility flock held, a verified restore of the old files on failure;
- conversion dry-run first;
- harness: both label forms, the conversion's equality check, the supersession chain across the conversion,
  historical pins from an existing summary resolved after conversion.

## Questions for Astra (#178)
- Q1 Is F-a right: does stage 3 already implement "keep a day, check, delete" for the backup?  Is any further backup
  reduction admissible or worth it?
- Q2 D1's identity rule and conversion: does anything (pins, supersession, exports, summaries, the .stats cache)
  break or reuse stale evidence?
- Q3 D2 and D3: safe as specified?
- Q4 Anything here that could lose or mislabel data, or endanger the recorders or the restore?

## Revision 1, the build (after #178: APPROVE WITH CHANGES, R1-R4)
**My error at #178.**  D2 said nothing reads an rpc file after its report is written.  That is false:
chain_recovered.py (run by pm_chain_hourly.sh) reads and verifies it, and writes `input_failed` once, and finally, when
it is missing.  My search for `_rpc` missed it because the file is found through the report's rpc_evidence.  F-b is
corrected too: zstd -19 is rejected under this box's CPU budget, not "impossible".

**R1 (eligibility.py, rv4_research.py: identical Label, LabelError, label_versions; a test checks the source is
identical).**
- One logical version per H and k, whatever its stored forms; the forms are collapsed before ordering and predecessor
  selection.
- Label.read() returns the content bytes and their sha256: the bytes parsed are the bytes hashed.  Every other stored
  form must have the same streamed digest.
- An unreadable or conflicting form raises LabelError:
  - the reader returns `invalid` for the newest version and for a historical lookup that must pass it, never an older
    version;
  - the producer reports "refused: ..." and supersedes nothing.
- supersedes.file and select's label_file stay the logical .json name, and label_sha256 is the content sha256.  For
  every existing plain label that equals its file sha256.
- write_label publishes eligibility_<H>_v<k>.json.gz (gzip, mtime 0, no name in the header) only when neither form
  exists.  Its content is the bytes write_once wrote (tested).
- Only labels are hashed decompressed.  The .stats cache and every evidence hash are unchanged.

**R2 (convert_labels.py).**
- It is separate from the install, which only adds the readers and the .gz producer.
- It holds the eligibility lock (busy: exit 3).
- It runs per-version steps, each in a fsynced ledger: gz (written, decompressed and checked, linked; an existing .gz
  is checked, never replaced); upload (immutable) and one md5 listing; local deletion (intent, unlink, done); remote
  deletion (intent, deletefile, done).
- A failed check, remote call or ledger write deletes nothing more.  Restart is idempotent; open intents are
  reconciled; stale temporary files are cleared under the lock.
- --rollback writes the plain .json of every version stored only as .gz (write-once, sha256 checked), so code that
  reads .json only sees every version again.
- It keeps a 7 GB free-disk reserve and runs in a capped scope (200 MB, half a core).
- eligibility_run.sh uploads both forms with --immutable; the summary upload is unchanged.

**R3 (prune_rpc.py, prune_rpc.sh, 03:20 ubuntu cron).**
- It runs under the pm_chain lock.
- A report-bound evidence file is deleted only when:
  - the report names it with an equal sha256;
  - chain_recovered_<W>.jsonl exists with status recovered, no_certain_miss or inconclusive, bound to the report's
    current sha256 and to that evidence;
  - the evidence, the report and the chain_recovered output are md5-equal on Drive;
  - the report is older than 7 days.
- Unnamed attempts and anything uncertain are kept.
- A test with the real chain_recovered.py checks that a consumer delayed 30 days keeps its evidence and gets the same
  disposition.

**R4 (prune_rpc.py; legacy_prune.py, root, /etc/cron.d/rv4-legacy-prune, 03:00).**
- Both tools fsync an intent (path, size, sha256, identity) before the unlink and a done line after it.  Open intents
  are reconciled at the next start; a failed ledger write deletes nothing.
- legacy_prune.py deletes a file only when all of these hold:
  - it is a regular file with one link, directly in raw_v4, named recorder_<s>_<day>.jsonl.gz;
  - its day is after 20261004 (the Task 7 exclusion) and before today, and it is at least 6 h old;
  - no /proc fd holds it.  Any inspection error stops the run; run as ubuntu on the box it stopped with exit 2 and the
    file kept.
  - its identity is unchanged after re-inspection and again before the unlink through the directory's descriptor.
- Its records say "intentional irreversible discard".

**Evidence.**
- PC: 210 passed, 7 Linux-only skipped.  The suites: test_label_gz 19, test_prune_rpc 13, and test_eligibility_research,
  test_label_union, test_rv4_summary, test_union_windows, test_chain_recovered, test_pm_chain_check and
  test_service_check updated for the .gz producer.
- Box: test_legacy_prune 7 passed (as root, in a temporary directory); test_install_disk178.sh A-J ALL PASS.
- Real data, read-only:
  - the new reader (f7d4da97), in historical mode on each summary's pins, reproduces every item count of all 8 daily
    summaries 10-22..10-29;
  - prune_rpc --dry-run: 231 evidence files would be deleted, the rest kept;
  - legacy_prune --dry-run: nothing to discard (only the live file).

**Install, conversion, rollback.**
1. install_disk178.sh, under both locks: pinned files; on failure every change is undone and verified.
2. After a few eligibility runs, check that new labels are .json.gz and that the reader and the summary run ok.
3. convert_labels.py --dry-run, then the real run in a capped scope.  The ledger is
   /home/ubuntu/rv4_quality/label_convert/ledger.jsonl.
4. [OBSOLETE since revision 2: use `install_disk178.sh --rollback`, the one entry point.]  Rollback after the conversion, under the eligibility lock: first `convert_labels.py --rollback`, verified, then the
   installer's backups (rv4prod_records/install_disk178/*.before) back in place.  Never the old code over .gz-only
   labels.
5. The prune jobs run nightly from the next 03:00/03:20.

## Revision 2 (after #178r1: REVISE, five blocking items)
- **178r1-1 (rv4_research.valid_label).**
  - An unreadable or conflicting predecessor is `invalid` unconditionally.
  - supersedes.sha256 must be a 64-hex string before it is compared.
  - No stand-in value exists that input could also contain.
  - Tested: a corrupt or conflicting v1, crossed with a missing or null sha in v2, is invalid in label_for and in
    select; a non-hex sha is invalid.
- **178r1-2 (install_disk178.sh).**
  - The supervising process opens both locks on fds 8 and 9 and holds them from before the first change until it
    exits.
  - The worker (--locked, which checks that it holds them) and the recovery (--recover) inherit them, so a killed
    worker releases nothing.
  - Every restore first materializes the .gz-only labels.  If that fails, the restore is REFUSED and the new code,
    which reads both forms, stays.  This covers a recovery after a genuinely lost lock.
  - The harness uses the real flock with a competing lock client (flock -n every few ms):
    - G and H: no competitor holds the lock between the installer's lock and its exit;
    - the same check against the e01f97a installer fails.  This is supporting evidence only: on that installer the
      mark is taken just before its flock wait.
- **178r1-3 (one rollback entry point).**
  - `install_disk178.sh --rollback`, before or after the bulk conversion, under one lock owner, in this order: take
    the locks; materialize through the pinned convert_labels.py --rollback --lock-fd 8; verify every logical version;
    then restore the old files and remove the new ones, our crontab line (only ours, checked absent) and the cron.d
    file.
  - --lock-fd is accepted only when the fd is the lock file (same device and inode) and an exclusive non-blocking
    flock on it succeeds.  There is no skip-lock option.
- **178r1-4 (disk).**
  - Before any write, rollback checks its whole expansion (gzip ISIZE) against free space minus RESERVE, and checks
    each write again before it starts.
  - The forward conversion checks free space minus the write's own bound (input + 1 MiB) minus RESERVE.
  - Materialization runs with ulimit -v 1 GiB, nice 19 and ionice idle.
  - Insufficient space at the preflight: nothing is written and the new code stays (harness L; test_label_gz).  A
    refusal at a later per-write check can leave earlier labels already materialized (harmless: they equal their .gz),
    and old code stays gated: the restore is refused.  The reserve is a check, not an atomic reservation.
- **178r1-5 (durability).**
  - Each ledger's new directories and its first file entry are fsynced into their parents before the first deletion
    can follow.  Every new .gz is directory-fsynced before its .json can be deleted, and every materialized .json
    before a restore is declared.  A failure stops everything (tests inject a failing dir fsync).
  - Dry runs create no ledger and reconcile nothing.
- **Evidence.**
  - PC: 219 passed, 10 Linux-only skipped.
  - Box, as root: test_legacy_prune 9 and the inherited-lock test 1 passed.
  - Box harness test_install_disk178.sh, real flock, A-N ALL PASS:
    - K: rollback before any bulk conversion, a .gz-only label materialized;
    - L: rollback refused for lack of space;
    - M: rollback with a competitor;
    - N: --recover after a lost lock.

## Revision 3 (after #178r2: REVISE; 178r1-1..4 closed, two blockers)
- **178r2-1 (retries never take existence for durability).**
  - Each Ledger fsyncs its directory and every ancestor directory before THIS process's first line counts, whether a
    previous failed run created them or not.  The line itself is fsynced every time.  An intent always precedes its
    deletion, so a failed sync stops the deletion.
  - convert_labels.py fsyncs the label directory right before every local deletion (the .gz entry, whoever made it)
    and before a rollback is declared complete (every plain name, including names a failed earlier attempt linked).
  - Tests: the first attempt and a retry on the same state, with the sync still failing, delete and restore nothing:
    - conversion with every directory sync failing;
    - conversion with only the ledger directory's sync failing;
    - rollback;
    - prune_rpc;
    - legacy_prune (on the box).
  - With the sync restored, the label directory and the ledger directory with its parent are fsynced before the
    first unlink.
- **178r2-2 (crontab).**
  - cron_remove reads the whole crontab first; a failed read changes nothing.  A filter error is told apart from an
    intentionally empty result.
  - It writes only when our line is present, then reads back and requires the result to equal the old crontab without
    our line.  Every failure leaves no restored.ok or rolled_back.ok.
  - cron_add likewise requires the result to be exactly the old crontab plus our line.
  - Harness O, with three unrelated jobs:
    - a failing read: the crontab is unchanged, no restored.ok and no rolled_back.ok;
    - a partial read (the first line, then exit 1): the same;
    - a failing read-back: no restored.ok, and the crontab holds every unrelated job with only ours removed.
- **Line endings.**  Revision 2's patch scripts wrote convert_labels.py, prune_rpc.py and legacy_prune.py with CRLF
  (Python's write_text on Windows).  They stay CRLF, uniformly, so this diff is small.  The harness is LF, as bash
  needs.
- **Evidence.**
  - PC: 223 passed, 11 Linux-only skipped.
  - Box, as root: test_legacy_prune 10 and the inherited-lock test 1 passed.
  - Box harness, real flock: A-N and O (read, partial, verify), 23 checks, ALL PASS.

**#178r3: APPROVE** (Astra, header-verified, commit fdb5a66).  178r2-1 and 178r2-2 are closed, with no new blockers.
- Non-blocking corrections:
  - install_disk178.sh lines 17-18 overstate one guarantee.  A failed crontab READ leaves the crontab unchanged.  A
    failed READ-BACK does not undo a write that already succeeded; it only withholds restored.ok and rolled_back.ok.
    The installer is left as reviewed; this record is the correction.
  - Crontab equality is compared after the shell strips trailing newlines, not byte for byte.
**D1-D3 INSTALLED 2026-11-01 10:12 UTC** (install_disk178.sh, exit 0; records in rv4prod_records/install_disk178).
- Every file matches its pin: eligibility.py 2822a05d, rv4_research.py b13eef2d, eligibility_run.sh c1c0a170,
  convert_labels.py ab587e0f, prune_rpc.py 657fff42, prune_rpc.sh 6485db4a, /usr/local/lib/rv4prod/legacy_prune.py
  d3ba2efc.
- /etc/cron.d/rv4-legacy-prune is in place.  The ubuntu crontab equals the old one plus the prune_rpc line.
- The eligibility runs since then exited 0.  The installed reader reads the newest real labels (2026103111 v1;
  2026101821 v27 with its chain).
- The bulk conversion is the separate next step.
**Label conversion DONE 2026-11-01 11:02-12:26 UTC** (unit rv4-label-convert-202611011102: capped at 200 MB and half a
core, idle I/O; exit 0; ledger /home/ubuntu/rv4_quality/label_convert/ledger.jsonl).
- The first label from the new producer, 2026103112 v1 at 11:00:47, read back correctly before the conversion: it is
  ok in label_for, its logical name and content sha256 hold, select gives all 8 items eligible, and Drive holds it
  md5-equal.  It is 2,080,710 bytes of JSON in a 101,520-byte gzip.
- The dry run listed 1,586 versions and created no ledger.
- The real run: 1,586 .gz made and verified, 1,586 local .json deleted, 1,586 remote .json deleted, each with intent
  and done lines; 0 open intents.  Its peak of 200.0M is the cgroup cap, page cache included; no OOM kill.
- Box: labels 3.5 GB -> 173 MB; free 16 -> 19 GB.  Drive: the labels folder 3.74 GB -> 175 MB (1,587 .gz and 15
  summaries); Drive used 91.65 -> 88.35 GiB.
- Afterwards, the installed reader (b13eef2d), in historical mode on each summary's pre-conversion pins, reproduced
  every item count of all 8 daily summaries 10-22..10-29 on the gzip-only labels.
- The eligibility runner skipped while the conversion held the lock, then resumed at 12:30 (2026103113 v1 .gz, exit 0).
