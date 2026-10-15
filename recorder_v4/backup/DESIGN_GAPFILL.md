# Space-saving PM backup ("gap-fill") — design for QMS #116

**Goal.** Cover what the primary PM connection misses, at almost no storage:
- the 5–10 reconnect gaps a day (0.15–0.5 s each);
- the quiet misses: in the Phase A pilot (3 windows; `A7_pair_pilot.json`) the backup carried 58 price-change events
  the primary lacked OUTSIDE any recorded gap, plus 123 inside the recorded gaps (658 ms). 708,411 events matched.

A full backup would add about 3.4 GB/day, almost doubling storage, so the backup is trimmed every hour.

## Capture (recorder rev 6h)
- Enable the existing, reviewed `--pm-backup`: a raw-only second connection per market, stream `pmb`, its own epochs.
  It shares the process, sink and disk with the primary, so it covers connection-level misses only.
- The shutdown waits up to 10 s per feed stop instead of 2 s. On 2026-10-15 the BIN_TRADE thread took more than
  2 s and made an otherwise complete session "not clean" (the deploy_6g incident).
- MemoryMax: question (d).

## Hourly trim (box; :12 past each hour, for hour H)
Inputs: the finalised `pmb` and `pm` chunks of hour H, and every other stream's chunks overlapping the pmb ordinal
range.

1. **Recorded primary gaps:** `pair_compare.py`'s reviewed definition, from the earliest disconnect evidence of the old
   epoch to the first payload of the next.
2. **Primary-missing events:** pair_compare's identity rule (canonical event hash per market, multiplicities kept;
   ambiguous keys are not counted as missing).
3. **Keep, unchanged** (same envelope, ordinal and bytes):
   - every pmb envelope inside a recorded gap ± 10 s, plus the backup's last `book` envelope per asset before each gap
     start (up to 60 s back), so the gap can be replayed;
   - every pmb envelope carrying a primary-missing event;
   - all pmb lifecycle and control envelopes (open, close, reconnect, sent, error, ping).
4. **Write** `pmb_<session>_<H>_<part>.trim.jsonl.gz` plus a trim manifest:
   - the source chunk's name, gz and raw sha256, lines and ordinal range;
   - the kept count and kept intervals;
   - the rule version;
   - an **ordinal certificate:** for the source chunk's ordinal range, the trimmer checks the global ordinal sequence
     using ALL streams' chunks of the hour while the full pmb chunk still exists. It records the gap list (normally
     empty) and the number of pmb envelopes removed.
5. **Verify** the new files (re-read; count; sha256), then delete the full pmb chunk and its manifest. The pm data is
   never touched.
6. **Failure:** anything unexpected leaves the full chunk in place (it is uploaded at night like any chunk) and logs
   the reason.

**Storage estimate:** about 5–10 gaps × ~25 s of backup context, plus a few hundred event envelopes: under 10 MB/day,
against 3.4 GB/day for a full backup.

**Downstream:**
- Part-1's loss rule takes a certified range's gaps from its certificate, so removed pmb ordinals are "intentionally
  omitted", not losses (R1).
- pmb is not used for admission yet. The gap-fill files are evidence for later analysis.

## Deploy (rev 6h)
- The 6f/6g procedure, plus the unit's ExecStart gaining `--pm-backup` (and a daemon-reload).
- Because the running 6f still has the 2 s stop limit, deploy_6h accepts an unclean stop ONLY when all of these hold:
  - per the journal, the sole false entries are `stop <feed>` steps, and the final `producers` check is true (every
    thread ended);
  - every stream's accounting closes;
  - there are no errors, failures, unwritten or dropped records;
  - no chunk is unfinalised or failed.
- **Before/after:** the hourly timing check (PM delay p50/p99), CPU and memory.

## Questions for Astra (terse)
- (a) Is the keep rule (gaps ± 10 s + the last book; primary-missing events; lifecycle) sufficient and safe?
- (b) Is the ordinal certificate an acceptable replacement for storing the removed ordinals?
- (c) Is the deploy_6h tolerance for the known 6f stop artefact acceptable?
- (d) With the backup on, the PM connections double on a 2 GB box (recorder anon about 350 MB after 3.9 days, cap
  527 MiB). Keep the cap, or raise it (e.g. 700 MiB)?
