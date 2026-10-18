# Recorder v4: research-ready labels and independent completeness/timing evidence (DESIGN revision 2, QMS #139r2)

Revision 1 answered #139 R1-R6; revision 2 answers #139r1 R1-R4.  Context:
- your #136 gaps 2 and 3;
- the worker (gap 4) is in its supervised trial, which by itself does not close gap 4;
- the operator's stopping rule applies to the reviews.
Build order, as ruled: these contracts; then the F1/F2 collectors and reports; then E and its reader.

**Scope cut in r2:** every use that needs absolute (UTC) time is NOT supported in r2 (`book_utc`, and the τ-variants
of trades and Binance); the reader refuses them.  F2 is collected and reported as conditional consistency evidence,
never used for admission.  A later revision may add UTC uses with their own clock contract.

## C. Contracts

**C1. Time domains.**
- Every recorded envelope carries receive wall time t, monotonic ns m (CLOCK_MONOTONIC: system-wide on one boot,
  so it is shared by the main and aux processes) and a global ordinal o.
- **D_m:** order and durations on one boot, from m.  No wall clock is needed.  Every r2 use is in D_m.
- t (wall) and venue timestamps are carried as recorded and are never used for admission in r2.  Venue offsets stay
  UNBOUNDED (DESIGN_TIMING.md).

**C2. Intervals and book reconstruction (#139r1 R1).**
- An admitted segment of a leg is a half-open range of positions [(o_s, i_s), (o_e, i_e)) in one (session, feed,
  epoch, asset), with its m range.  Positions are (o, i) = the state after event i of envelope o (segments.py R2).
- A segment starts at a trusted snapshot: the snapshot event that anchors it is the event at its start position.
  Rebases also start new segments.
- An event belongs to the segment iff its position is >= the start and < the end; the position decides, never m.
- For a window W and leg L, the reader yields one block per admitted segment that intersects W, in position order.
  Each block is:
  1. a `reset` record: discard all book state;
  2. the segment's anchoring snapshot (`init`);
  3. if the segment starts before W: every event from the snapshot up to W's start (`init`);
  4. the segment's events inside W (`data`), up to the segment end or W's end.
- Every event is yielded exactly once per window.  Book state never carries across a block boundary, so it never
  crosses an excluded, quarantined or unknown gap, or an epoch boundary.  No book state is admitted inside a gap.

**C3. Evidence states and precedence.**
- Each required input is exactly one of:
  - `invalid`: unreadable, hash or binding mismatch;
  - `missing`: absent, or overdue past its deadline;
  - `stale`: newer relevant evidence exists that the label did not evaluate (C5);
  - `failed`;
  - `passed`.
- Precedence: invalid > missing (`unknown`) > stale > failed (`not_eligible`) > passed (`eligible`).
- Only `eligible` is admitted.  The label lists every input with its state.

**C4. Uses and their executable predicates (rule version r2).**  A study declares one use before reading.
Notation: W = window, L = leg, S = session.
- **`book_m`:**
  - segments: W `validated` and `qualified`.  The qualified contract includes G10 evidence bound to the view with
    floors met, and no unresolved provenance (segments.py B5);
  - L has at least one admitted segment intersecting W;
  - coverage: every hour touched by [W - 120 s, W + 900 s] has session status `ok` for S;
  - archive: the day seal(s) of those hours are `complete` and on Drive.
- **`trades_tape(source)`**, source in {main, backup}:
  - coverage `ok` for every touched hour, for the source's connection;
  - the source's epochs cover W's receive interval;
  - if W was chain-checked: certain misses of THAT source = 0.  A check with certain misses fails the use;
  - the label states `checked_no_certain_misses_<source>` or `not_checked`.  An unchecked window gets no individual
    completeness statement; only F1's descriptive figures apply.
- **`binance_trades`:** bin_continuity `ok` (no trade-id gap) for every touched hour.
- **Not supported in r2** (the reader refuses): `book_utc`, every τ-variant, `settlements_reconstructed` (recovered
  settlements stay a separate dataset with block time).

**C5. Freshness: the evidence generation (#139r1 R3).**
- Each label records its evidence generation G: for every relevant evidence path, its file name and sha256 at
  evaluation.
- Relevant evidence per use:
  - `book_m`: the segments results for H, including any re-labelled versions; the coverage files of the touched
    hours; the seals;
  - `trades_tape`: those, plus pm_chain_<W>.json and its coverage label;
  - `binance_trades`: the bin_continuity files.
- **Current read** (the default): before admitting W, the reader lists the relevant evidence as it is now.  If any
  path in G changed, or a relevant file exists that G lacks, W is `stale` and refused, until a label whose G matches
  is published.  The checked G is pinned in the export manifest.
- **Historical read** (explicit `as_of=<label sha256>`): reads under that label's G, and the export is marked
  `historical`, never `current`.

## E. Research label (gap 2)

**E1. Production (best effort; correctness does not depend on it).**
- eligibility.py runs every 10 min in a capped scope (200 MB, no swap, half a core, RuntimeMaxSec 300 s, nice 19).
  It reads evidence files only and needs no heavy lock.
- One record per UTC hour H from 20261016 on: labels/eligibility_<H>_v<k>.json, covering every window starting in
  H and every dev session with chunks in H (found from the box and the day seals).  A window no session captured is
  `not_captured`.
- **Deadline-first:** hours past their deadline (H_end + 22 h) are worked first, oldest first.  If a full label
  cannot be built (an input missing or the job's time limit is near), a placeholder version is published with those
  fields `unknown`.  Later evidence gives v(k+1); no version is ever rewritten.
- Bounded recovery: at most 12 hours per run, deadline-first.  No claim is made that a scheduler guarantees
  publication through an outage.  Publication is best effort, and the reader (E4) makes correctness independent
  of it.
- A daily summary gives, per use, the denominators of all expected windows, including `not_captured`, `unknown`,
  `stale` and `invalid`.

**E2. Binding.**  Each label names:
- S and the windows;
- the view's raw chunk set (gz names and gz_sha256 from their manifests);
- the segments result and its segments file;
- the coverage, timing, chain-check and bin_continuity files;
- the seals, all with sha256;
- tool sha256, rule version and G.
A field passes only if its input's binding is consistent: same session, the same chunk set as the segments result,
and the window inside the input's scope.

**E3. Authoritative version.**
- The reader takes the highest v(k) of the hour; each version names the sha256 of the version it supersedes.
- If the highest version is unreadable or invalid, its windows are `invalid`, with no fallback to an older version.
- Freshness (C5) applies on top: the highest version can still be `stale`.

**E4. Enforced reader, rv4_research.py.**  The only supported read path:
- **Expected-window accounting, independent of the producer (#139r1 R2):**
  - for the requested range the reader enumerates every 15-minute window itself, from the calendar;
  - it maps each window to its hour record;
  - a window whose hour has no valid record, or only a placeholder for the needed fields, is `unknown`;
  - every expected window appears in the result and the manifest with its state, so denominators include producer
    failures.
- `select(range, use)` evaluates the C4 predicate from the label's input states plus the C5 freshness check.  It
  never trusts a stored boolean, and it yields the eligible windows.
- `events(W, L, use)` yields the C2 blocks.
  - Before the first record, every chunk read (from the box or a Drive restore) is verified against the label's bound
    gz_sha256; a mismatch refuses.
  - Non-eligible windows raise NotEligible.
- **Override.**  `override=Override(reason)` reads anyway.  The export is then `status: nonconforming`, in its
  manifest and in its file name suffix `.nonconforming`.  It is never reported as eligible.
- **Manifest of every export:**
  - the use and the rule version;
  - read mode: current with the pinned G, or historical with as_of;
  - every expected window with its state and its label (file, version, sha256);
  - the predicate's input states;
  - the time domain (D_m);
  - the admitted segments (positions and m);
  - the chunk hashes read;
  - exclusions per reason;
  - overrides.

## F. Completeness and timing evidence (gap 3: partial evidence, not a completeness certificate)

**F1. Trade-notification check: sampling, denominators, descriptive and window-level statistics.**
- **Unchanged:** one window per hour chosen by the smallest sha256(str(window_ts)), fixed before the data; the two RPC
  enumerations; certain misses only.  The sample stays at one per hour for now.
- **Daily report** pm_completeness_<D>.json, also over 7 and 30 days:
  - the frame (all windows of D with their capture state per source);
  - the selected, checked and unavailable windows, with reasons.  Unavailable checks are counted, never dropped;
  - **descriptive figures** per source: core groups, certain misses, the pooled certain-miss proportion, the
    per-window miss-count distribution, and the windows with >= 1 certain miss;
  - **window-level bound,** stated as conditional: k windows with >= 1 certain miss among n checked windows give a
    Clopper-Pearson 95 % upper bound on the share of captured windows with at least one certain miss.  It is
    conditional on two assumptions, stated with the counts:
    - (a) the hash selection behaves like a random sample of the frame.  It is fixed in advance and independent of
      the data, but that does not prove randomness with respect to misses;
    - (b) unavailable checks are unrelated to misses.
    With k = 0 the bound is 1 - 0.05^(1/n).  With n = 0, no bound is estimable and the report says so.
  - **no population bound on the share of missed trades:** the pooled proportion is descriptive only.
- **Detection limits:** only on-chain settlements are visible; quotes and book changes are not covered; certain misses
  are lower bounds within checked windows; unsampled windows get no individual statement.
- **Book-message indicators** (descriptive): rebases that changed the rebuilt book, G10 unexplained mismatches,
  detected loss intervals, backup-only messages.

**F2. Independent-reference clock consistency measurement (report only in r2; #139r1 R4).**
- **Measurement.**
  - Hourly at :03, capped scope (50 MB, 60 s).  4 SNTP v4 requests to each of time.cloudflare.com, time.google.com
    and ptbtime1.ptb.de, all within one run of a few seconds.
  - Per request: wall time and CLOCK_MONOTONIC ns at send and receive, and the server's stratum, leap indicator,
    reference id, root delay, root dispersion and the four timestamps.
  - Also, before and after the run: chrony tracking (system time offset, frequency, residual frequency, skew, last
    offset, leap status).
- **Validation:**
  - mode 4;
  - stratum 1-15;
  - leap indicator != 3;
  - the origin timestamp equals our transmit timestamp;
  - non-zero receive and transmit timestamps;
  - round trip < 200 ms;
  - root delay/2 + root dispersion < 10 ms;
  - per request, |Δwall - Δmono| < 1 ms (no step during it).
  Failing packets are kept and marked.
- **Per valid packet,** at its monotonic midpoint m_p: offset θ, round trip δ, and the interval
  [θ - δ/2 - e_srv, θ + δ/2 + e_srv] for the local wall-clock error, with e_srv = root delay/2 + root dispersion +
  e_ref.  e_ref = 1 ms is a declared ASSUMPTION about the servers' UTC error, not a validated accuracy.
- **Transport to a common instant.**  Every packet interval is moved from m_p to the run's common instant m*, the
  median of the m_p, by widening it by
  `r × |m* - m_p| / 1e9 s + |sys_offset|`, where:
  - r = (|residual_freq| + skew) ppm × 1e-6 + 100 ppm × 1e-6, the last term a declared margin for slew;
  - sys_offset = the larger |system time offset| chrony reports before or after the run (the slew still pending).
  The run fails closed (`inconclusive`) when:
  - the chrony tracking before or after is missing;
  - |sys_offset| > 1 ms;
  - the leap status is not Normal;
  - the run spans more than 10 s of m;
  - the run lies within ±24 h of a scheduled leap second (Google smears leap seconds; Cloudflare and PTB are
    assumed not to).
- **Result per run:** `consistent` at m*, with the intersection of the transported intervals of the valid packets of
  at least 2 servers, if non-empty.  It is reported as the interval and its larger |endpoint|, "conditional on
  e_ref = 1 ms and the declared rate assumptions".  Otherwise the run is `inconsistent` or `inconclusive`.
  Chrony's B_ref is reported beside it, never merged.
- No propagation to other instants and no admission use in r2.

## Questions for Astra (#139r2)
1. Does C2 (one block per admitted segment, each starting with reset + anchoring snapshot) close #139r1 R1?
2. Does reader-side expected-window accounting (E4) close R2, with publication best effort?
3. Does the evidence generation with current versus historical reads (C5) close R3?
4. With F2 report-only and every UTC use unsupported in r2, are the transport rule and its fail-closed conditions
   acceptable as a conditional consistency measurement (R4)?
5. Anything else blocking under the stopping rule before F1 and F2 are built?

## Implementation of F1 and F2 (built for code review QMS #141)
- **F2:** ntp_check.py + ntp_hourly.sh (cron :03, capped scope 50 MB / 60 s, UDP 123 outbound only), output
  ntp/ntp_<YYYYMMDDHH>.json, written once and uploaded to Drive "Recorder v4 quality/ntp".  Exactly the r2 rules:
  validation, transport to m*, fail-closed conditions, the wording, and report only.  The run-wide wall-minus-monotonic
  check (#139r2 note) is included.
  - Trial run on the box, 2026-10-18 ~12:04 UTC, one-off, output removed: `consistent`, intersection [-10.8, +8.1] ms
    (bound 10.8 ms, conditional on e_ref).  Cloudflare reported root delay/2 + dispersion of ~10.1 ms, so 3 of its 4
    packets were rejected.  Google stratum 1, RTT ~18 ms; PTB stratum 1, RTT ~28 ms.  Chrony at the time: system time
    -5.9 µs.
- **F1:** pm_completeness.py (run by pm_chain_hourly.sh for 2 days ago and yesterday, written once when final),
  output pm_chain/pm_completeness_<D>.json, uploaded with the chain-check results.  The day is final when every hour
  is enqueued and nothing is pending.  Window-level one-sided Clopper-Pearson (n = 0: no bound), pooled proportion
  descriptive, rolling 7 / 30 days with non-final days listed, descriptive book indicators.
- **Defect found while building F1:** pm_chain_coverage.py (QMS #127r1) wrote "yesterday's" label at 00:40, before the
  day's last hour was enqueued, so that hour's sampled window was labelled "no result" for good.  Seen in the
  20261017 label for window 23:15, whose check finished at 01:40.
  - Fixed: a day is final only when every hour is enqueued.
  - An early label is superseded once, by pm_chain_coverage_<D>_v2.json naming the first label's sha256; the first
    label is never changed.
- Installer install_f12.sh: the five files, plus the crontab line at :03.
- **Before the #141 review finished** (the first dispatch stopped at model capacity, unanswered), its in-progress notes
  named three gaps.  Fixed before re-sending:
  - F1 and the coverage labels only revisited the last two days.  Both now catch up on every day since 20261015 with
    no output (`--catchup`, at most 7 writes per run, resumed by the next run); a day that is not final is reported
    as such.
  - F2 left no file when a run failed.  An exception now writes a failure record for the hour; ntp_hourly.sh writes
    one (`--record-failure HOUR RC`) when the process did not finish, e.g. killed by its scope.  Hours in which the
    job did not run at all are counted as missing by readers.
  - The book indicators could read missing evidence as zero.  They now report their denominators: hours with results
    of 24, results unreadable, G10 evidence expected / read / missing; the status is `PARTIAL` unless all are
    present.
- **#141 REVISE (R1, R2) fixed:**
  - R1: G10 evidence counts as read only with evidence.classes.pm and both counters as non-negative integers; an
    empty or partial file counts as missing (PARTIAL), and a valid zero stays a zero.
  - R2: chrony readings with a non-finite value or a negative skew are rejected (inconclusive with the reason), and
    a run whose transport terms or endpoints are not finite is inconclusive.

## Implementation of E, part 1: the book_m use (built for code review QMS #142)
- **eligibility.py** (producer; eligibility_run.sh every 10 min, capped scope; labels/eligibility_<H>_v<k>.json,
  uploaded to Drive "Recorder v4 quality/labels"):
  - every hour from 2026101600 is built once its deadline (H end + 22 h) has passed, deadline-first, at most 12 per
    run;
  - per (session, window): the inputs segments_result, segments_file, coverage_dev and seal (with the Drive md5),
    each with file key, sha256 and state;
  - per leg: the admitted segments from the segments file (feed PM:<slug>, the asset, epochs not quarantined,
    intersecting [m0, m1)), each ended at its loss-onset bound when it ended in a loss;
  - evidence keys are "<root>:<relative path>", so a reader maps the roots to its own copies;
  - a coverage file that lacks the session counts as `failed` when the session had no capture in that hour (it
    started later), and as `invalid` only when the session has chunks there;
  - a new version is written only when the content identity (sha256 of every key, and the Drive md5) differs; a
    stat cache, which is not a label, avoids re-hashing.
- **rv4_research.py** (reader; a library):
  - select(): enumerates the calendar windows itself; the newest version is authoritative with no fallback (an
    invalid newest version or a broken supersession chain makes the hour `invalid`);
  - the C4 predicate is recomputed from the recorded input states;
  - C5 freshness by sha256 in current mode, a pinned label in historical mode;
  - events(): one pass over the verified pm chunks of the view, walking the admitted segments in position order, with
    reset, the anchoring snapshot, init and data, every event once;
  - export(): events.jsonl.gz and manifest.json, with `.nonconforming` names under an override.
- **Supported in part 1: book_m only.**  trades_tape and binance_trades follow in part 2; until then select() refuses
  them.
- **Dry run on the box** (2026-10-18 ~12:40 UTC, into /tmp, not installed): 38 hour labels (2026101600-2026101713)
  in 4 bounded runs.
  - 10-16: 0 eligible, 32 not eligible, 160 unknown.  G10 (needed for `qualified`) only started on 2026-10-17, and
    hourly validation and coverage started during 10-16.
  - 10-17 up to 13:00: 50 eligible, 42 not eligible (validation failed or unqualified 60 reasons; a leg fully
    quarantined by R3 10), 76 unknown (not due yet).
- **#142 REVISE (R1-R3) fixed:**
  - R1: as_of=None is current mode (freshness on); any dict, also {}, is historical; an unpinned hour gives
    `unknown` (never the newest label).
  - R2: freshness applies before `not_captured`; a stale hour never asserts no capture.
  - R3: every evidence file is read once per build (Store.snap).  Its sha256 in G, every decision, the seal md5 and
    the segments parse use those same bytes, and later reads in the build return them again, so G is never
    overwritten.  Evidence replaced during a build is recorded with the bytes that were used, and the reader then
    finds it stale.
  - The reader likewise reads each raw chunk once and decompresses the bytes it verified.
- **#142r1 REVISE (R1) fixed:** a historical pin must be a 64-hex sha256 string; None, empty, malformed or
  non-string pins give `unknown` without selecting any label (tested).

## Implementation of E, part 2: trades_tape_main and binance_trades (built for code review QMS #143)
- **Part 1 installed** 2026-10-18 12:52:59 UTC (install_labels.sh, 7d43650).  The first run (13:00) built 12 hour
  labels (the per-run cap) and uploaded all 12 to Drive.
- **Part 1 defect, found on the installed labels (fixed here):** when the segments result failed (validated but
  unqualified, legs present), the leg's admitted segments were recorded as `missing`, and missing outranks failed.  So
  failed windows read `unknown` instead of `not_eligible`: 30 of the 96 items of 10-16 00:00-12:00.  The direction
  was conservative (nothing was admitted); the denominators were wrong.  Now:
  - the producer writes `not_evaluated` with the blocking input;
  - the reader counts a leg's derived part only when the inputs it is derived from passed; otherwise those inputs
    decide.  It also derives the inputs each use needs for W (kinds, hours, days) itself, and one the label lacks is
    `invalid`.
- **Choices put to the review:**
  - trades_tape_main uses the segments result as a gate, not its qualification.  The gate passes when W is
    validated, mapped to [m0, m1), and its unqualified reasons are only book-only ones: G10 reasons, the REST poll
    ledger, and book-stream attribution (an allowlist; any other reason fails it, closed).
  - "Epochs cover W" is the leg's unknown_ns = 0 in the segments result (no epoch open, or a loss onset bracket, is
    unknown time).
  - The tape is the last_trade_price events received in [m0, m1): a receive-time tape in D_m.
  - The chain check is a namespace-level statement (every dev session), bound by window and tokens.  Without a
    report:
    - an unsampled window, or one the day's chain coverage label calls unchecked, is `not_checked`;
    - a sampled window before its day label is final is `missing`.
  - binance_trades reads the dev session's BIN_TRADE messages in [m0, m1).  It needs, for every hour of
    [W - 120 s, W + 1020 s), all three of:
    - dev continuity complete (stricter than the union status `OK`);
    - the maximum receive delay below 120 s;
    - S the only dev session with chunks in that hour.
  - trades_tape(backup) is refused: the backup stream's chunks are compacted by stage 3, and its namespace has no
    labels.
  - Freshness is per use: chain-check files are not evidence of book_m or binance_trades, and continuity files are
    not evidence of book_m or trades_tape_main.
  - A label of the part-1 format (uses_supported differs) reads `unknown` for the new uses and is superseded by the
    next runs in the new format (12 hours per run, deadline-first).
- **Dry run on the box** (2026-10-18 ~13:10 UTC, into /tmp, not installed; 39 hour labels in 4 bounded runs), as
  items:

  | span | use | eligible | not_eligible | unknown |
  |---|---|---|---|---|
  | 10-16 | book_m | 0 | 134 | 58 |
  | 10-16 | trades_tape_main | 56 (52 not_checked, 4 checked_no_certain_misses_main) | 80 | 56 |
  | 10-16 | binance_trades | 52 | 16 | 28 |
  | 10-17 00-15 h | book_m | 55 | 81 | 0 |
  | 10-17 00-15 h | trades_tape_main | 68 (60 not_checked, 8 checked_no_certain_misses_main) | 68 | 0 |
  | 10-17 00-15 h | binance_trades | 36 | 32 | 0 |

  - The 10-16 unknowns are hours without coverage files: coverage started during 10-16.
  - Trade-tape reasons on 10-17 (an item can have several):
    - the gate failed (34 items);
    - certain chain misses (24 items, i.e. 12 checked windows);
    - unknown time on the legs (26 items).
- **Finding: sub-second reconnects of the main market connection.**
  - Every leg with unknown time (74 leg items on 10-16 and 10-17 to 15:00) has only `no_connection`, 0.1-1.2 s.  The
    connection logged an error, planned a reconnect and reopened within about 0.1-1.2 s, inside W.
  - The error is recorded only as the library's frame object (`<websocket._abnf.ABNF object ...>`), so the cause is
    not recorded.  It is not known whether the venue or the network closes the connection.
  - A union with the backup connection (part 3) could cover these gaps where the two connections did not drop
    together.
- **Binance continuity failures on 10-17:**
  - three hours where dev missed 5-6 trade ids that the aux namespace captured (union `OK`);
  - the 07:17 and 11:56 restarts: 1,823 and 1,018 ids missing in dev, and two dev sessions in those hours.
- **Not built yet:** the E1 daily summary per use (denominators of all expected windows).
- **#143 REVISE (R1) fixed: binance_trades withdrawn.**
  - Astra (Q4): bin_continuity's delay is receive time t minus event time E, while completeness is counted by trade
    time T.  So max(t - E) < 120 s bounds neither t - T nor a received message's T relative to the checked hours.
  - Also, continuity reads neighbouring-hour chunks, so sole-session ownership of the hour does not prove ownership
    of every counted id.
  - The use is now refused by the reader, and the producer no longer builds it (no continuity input, no --cont).
  - A later part may bring it back with a proof that needs no clock bound, for example trade-id contiguity checked
    inside the tape.  That gets its own design review.
- **Non-blocking notes applied:**
  - Q3: the chain-check statement's scope is written into every chain_check_main input and into the export
    manifest: the dev namespace and the sampled core settlements over the check's receive interval; not a
    completeness certificate, not proof that the session was notified of every trade in W;
  - the chain counts must be non-negative integers, not booleans (tested).

## H. Part 3 design (r3, for design review QMS #150; your #147 Q2 c, e and the added items)
Unchanged: C1-C5, E1-E4 and the r2 uses.  Every new use stays in D_m (the receive monotonic clock, shared by both
recorders on one boot).  Operator scope: Binance trades are in scope.

**H1. trades_tape_union: main + backup** (your #147 Q2 c: verified reads, deduplication, provenance, admission,
completeness checks).
- Sources for (W, L):
  - main: the dev session S of the label (PM:<slug>);
  - backup: every second-namespace session B with pmb chunks overlapping W (PMB:<slug>, the same subscription).
- Verified backup reads.  Per backup chunk the binding is its SOURCE manifest (gz_sha256, raw_sha256, lines), bound
  in the label.
  - The reader takes the local full chunk if its gz_sha256 matches.
  - Else it rebuilds the chunk from its reference pair and the dev witnesses (pmb_ref.py, the same rebuild stage 3
    proves nightly) and requires raw_sha256 and lines equal to the source manifest.
  - Else it raises IntegrityError: the read refuses, nothing is assumed.
  - The producer (no chunk reads) records per chunk which path is available (full, reference pair, neither).
    Neither makes the backup input `missing`.
- Coverage in D_m.  Per (W, L), the main gaps are the intervals of [m0, m1) where no main epoch is open, or inside a
  main loss bracket (segments.py).  The backup gaps are the intervals with no backup epoch open.
  - Needed: epoch intervals in m for both namespaces, from an evidence file.  coverage.py already reads every chunk
    and every open/close/reconnect/error record; it gains, per session and feed, the m of each epoch's open, of its
    last message and of its close or error (new fields only; its existing outputs unchanged).
  - The union covers W when (main gaps) intersected with (backup gaps) is empty.  The label records both gap lists
    and the union's residual gaps.
  - Stated limit: the backup has no loss detection (no validation of namespace second).  An undetected loss inside an
    open backup epoch is not seen; the union claim is "at every instant one connection had an open epoch (main also
    without a detected loss)".
- Deduplication, a multiset union of identical events.  Identity of an event = its canonical JSON (sorted keys) as
  received; payloads are byte-identical across the two connections (stage 3: ~99.9 %).
  - Per identity, count = max(count in main, count in backup) over [m0, m1).  Two genuine trades with identical
    events stay two, if either connection saw both.
  - Each yielded event carries its provenance: main, backup or both; its m is the first receipt, its o that
    receipt's.
- Admission (C3 states, C4 predicate, recomputed by the reader):
  - main-side inputs as trades_tape_main, except the epochs part, which is replaced by union coverage;
  - backup-side inputs: coverage_second of each hour touched with B status ok; the second-namespace day seal complete
    and on Drive; every backup chunk's binding available;
  - union coverage passes;
  - chain check, union outcome: NO_CERTAIN_MISS gives `checked_no_certain_misses_union`; MISSING fails; INCONCLUSIVE
    or unchecked gives `not_checked`.
  - trades_tape_main stays unchanged and separate.

**H2. Interval timing evidence** (your #147 gap 4: one conditional NTP bound is not continuous timing evidence).
- What D_m needs: durations and order come from m, with no wall clock.  The wall clock enters only where a window's
  UTC boundaries are mapped to [m0, m1).  A clock error e at a boundary moves events within e of it into the
  neighbouring window.
- Per window, the label records `boundary_clock` at m0 and at m1:
  - chrony's own estimate from the per-minute samples of the day's extract (health/chrony_<D>.jsonl):
    |system time offset| + root delay/2 + root dispersion, from the samples at most 60 s on either side of the
    boundary.  Missing samples make it `unknown`;
  - the nearest hourly F2 run (ntp_<H>.json): `consistent` with its bound, or not, as a separate, independent figure;
  - both are labelled as what they are: chrony's model of its error (conditional on Amazon Time Sync), and F2's
    conditional consistency.  Neither is a certified UTC bound.
- Use: a statement on every item (`boundary_clock_ms`), not an admission gate in r3.  A study can require, say,
  <= 10 ms to treat window membership as exact to 10 ms.  Observed today: chrony ~0.4 ms, F2 bound ~11 ms.
- Freshness: the chrony extract and the ntp files are evidence keys (C5).  The extract of day D exists from
  D+1 00:20, so early hours of a day get `unknown` timing until the label is rebuilt.

**H3. The explicit scientific completeness claim** (your #147 Q2: an explicit claim), written per use into the
reader's manifest and DESIGN.  Also stated always: only messages Polymarket sent and our connection received can be
recorded; venue-side non-publication is outside any claim.
- **book_m, eligible (W, L):**
  - What it means: every book and price_change message of L's asset that the main connection received inside each
    admitted segment is yielded once, in received order, each block starting from an anchoring snapshot.
  - Also: book state never crosses a gap, the hour was cross-checked against REST snapshots (G10 floors met), and
    detected losses end segments.
  - Not claimed: messages lost without detection between G10 samples; the book outside admitted segments.
- **trades_tape_main, eligible (W, L):**
  - What it means: every last_trade_price notification of L's asset that the main connection received in [m0, m1),
    with an epoch open throughout and no detected loss.
  - With `checked_no_certain_misses_main`: no sampled core settlement of the window was certainly missed (a lower
    bound only).
  - With `not_checked`: no window-level statement.
  - Not claimed: notifications Polymarket did not publish.  Certain misses on BOTH connections occur (e.g. 10-17
    20:00, 93 of 5564).
- **trades_tape_union:** the same, over the union, with the union statement and H1's backup limit.
- **binance_trades:** H4's claim.
- Denominators: always the E1 daily summary (a one-time observation).  Eligibility is never completeness of the
  whole window across sessions and legs.

**H4. binance_trades r3** (your #143 R1 and #147: id contiguity proves internal continuity, not edges or timing).
- The tape: S's BIN_TRADE trade events received in [m0, m1) (a receive-time tape in D_m; trade time T is carried as
  received, never used).
- Evidence, a new hourly tool bin_windows.py.  It runs after the hour's segments result exists, so the mapping
  [m0, m1) is the validated one.  It reads S's spot chunks of the window's hours, which are verified against their
  manifests.  Per window it writes:
  - the trade ids received in [m0, m1): first, last, count, duplicates;
  - whether they are contiguous;
  - the predecessor (first - 1): received by S, with its m, which must be < m0;
  - the successor (last + 1): received by S, with its m, which must be >= m1;
  - the receive-delay figures (t - T, descriptive).
- Predicate:
  - the segments gate (mapping), coverage_dev and seal as now;
  - bin_windows says contiguous, the predecessor received before m0, the successor received at or after m1, and no
    duplicate id with different content.
  - Then no trade id between the predecessor and the successor is missing from S's capture, and the window's tape is
    exactly the ids S received in [m0, m1).
  - Edge semantics by construction: a trade received after m1 belongs to the next window; T is not used.
- The reader verifies the same facts from the chunks while it reads.  A mismatch raises IntegrityError.
- Not claimed: correct time assignment by trade time; bounds on receive delay.  The tape is by receive time.
- bin_continuity stays as the namespace-level cross-check (descriptive in the label).

**H5. Order of work after approval:**
1. coverage.py m-intervals and bin_windows.py (evidence first);
2. then the producer and reader for trades_tape_union and binance_trades;
3. boundary_clock;
4. the claim text in the reader's manifest.
Each with a code review.

**Questions:**
- Q1 H1: are the verified backup read path, the epoch-coverage rule and the multiset union sound?
- Q2 H2: is per-window boundary_clock (chrony + F2, as a statement, not a gate) the right timing evidence for D_m?
- Q3 H3: is the claim text right, and is anything over- or under-claimed?
- Q4 H4: does contiguity plus received predecessor and successor, in the receive-time domain, close #143 R1?
- Q5 anything missing for the goal under the stopping rule?
