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

## H. Part 3 design (r3 revision 2, for QMS #150r2; answers #150 R1-R4 and #150r1 R1-R2)
- Unchanged: C1-C5, E1-E4 and the r2 uses.  Every new use stays in D_m, the receive monotonic clock (the epoch of
  CLOCK_MONOTONIC is one boot).
- Binance trades are in scope (operator).
- Changes from r3 are marked with the finding they answer.

**H1. trades_tape_union: main + backup.**
- **Sources.**
  - Main: the dev session S.
  - Backup: the second-namespace sessions B1..Bk with pmb chunks overlapping the context range (below).
  - Overlapping backup sessions in m (two at once) make the window `invalid`: the counting rule assumes the backup
    sessions follow each other in time (#150 R1).
- **One boot, affirmatively (#150 R2; #150r1 R2).**
  - Fact used: a recorder process creates exactly one raw session, once, at start (raw_session = start second plus
    a random token), and only that process writes into it.  A process runs within one boot.  So one observation of
    a session's directory held open by a live recorder process in boot X proves that every envelope of the session
    was written in boot X.
  - New evidence, session_boot.py (root cron every minute; read-only /proc): per run, the kernel boot id
    (/proc/sys/kernel/random/boot_id) and, per recorder unit, its MainPID, the process start time and the raw
    session directories it holds open (/proc/PID/fd).  Appended to /var/lib/rv4_sessionboot/session_boot_<D>.jsonl
    when anything changes and hourly otherwise; copied to health/ with the health files.
  - A session is attributed to boot X only by such a record.  A union is admitted only if S and every Bi are
    attributed to the same boot id.  A missing, unreadable or conflicting attribution (a session seen in two boots,
    which would be an integrity failure) makes the window `unknown` or `invalid` for the union (C3).
  - Not used as proof: boot_t from service_check, session-id timestamps between boots, or agreement of wall minus
    monotonic offsets.  Sessions that ended before session_boot.py ran, or that lived less than a minute unseen, are
    never attributed: their windows are not union-eligible.  No recorder restart is needed.
  - Binding (C5): the attributing record lines (file, byte offset, sha256 of the line).  The file is append-only,
    and a later line cannot revoke an earlier observation.
- **Verified backup reads.**  Per backup chunk the binding is its source manifest (gz_sha256, raw_sha256, lines).
  - Read the full local chunk if its gz_sha256 matches.
  - Else rebuild it from its reference pair and the dev witnesses (pmb_ref.py) and require raw_sha256 and lines equal
    to the source manifest.
  - Else IntegrityError.
  - The producer records which path is available per chunk; neither path makes the input `missing`.
- **Epoch intervals (#150 R2).**  coverage.py gains, per session and feed, every epoch's half-open interval in m:
  - start: the m of the epoch's `open` record;
  - end: the m of its `close` or `error` record, whichever comes first.  When there is no terminating record (a
    crash, or the session's last hour), the end is the m of the epoch's last envelope of any kind: an epoch is never
    extended past its own evidence;
  - a reconnect starts a new epoch at its open;
  - an hour whose coverage is input_incomplete gives no intervals for that hour (its feeds are `unknown`).
  - The coverage files are evidence keys (C5), with the source manifests they verified.
- **Coverage.**
  - main gaps = [m0, m1) minus the main epochs, plus main's loss brackets (segments file);
  - backup gaps = [m0, m1) minus the backup epochs.
  - The union covers W only if main gaps intersected with backup gaps is empty.  The label lists both and the
    residue.
  - Stated limit: an open backup epoch is availability, not proof of loss-free delivery (namespace second has no
    loss detection).
- **Occurrence matching and time assignment (#150 R1; #150r1 R1: one canonical matching, independent of W).**
  - An occurrence = one received notification (event index i of envelope o) on one connection, with its receipt m.
    Its identity = its canonical JSON (sorted keys).  Its stable coordinates = (m, source: main 0 / backup 1,
    session id, chunk sequence, line, event index); all orders below are by these coordinates.
  - The universe U, fixed per boot and never per window: every occurrence of S and of every backup session
    attributed to S's boot.
  - The canonical matching on U, per identity X: the two-pointer greedy over X's main list and X's backup list.  With
    heads a (main) and b (backup): pair them if |m_a - m_b| <= DELTA, else the head with the smaller coordinates is
    unmatched; an exhausted list leaves the other's rest unmatched.
  - Reset gaps make it local without changing it: merge X's occurrences of both sources in order; a reset gap is
    two consecutive merged occurrences more than DELTA apart.  Greedy never pairs across a reset gap.  Before it
    touches the first occurrence after the gap, it resolves every occurrence before the gap, because a head before
    the gap and a head after it differ by more than DELTA.  So greedy over one segment (the occurrences between two
    reset gaps) gives exactly the pairs that greedy over all of U gives.
  - The producer reads, per identity with an occurrence in [m0 - DELTA, m1 + DELTA], the whole segments that
    intersect that range.  It reads backward and forward through the contributing sessions' chunks until it finds a
    reset gap, or the first or last occurrence of X in U.  Every chunk it reads is verified and bound (C5), together
    with DELTA, the coordinate order and the matching version.
  - Fail closed: a segment that needs a chunk that is unreadable or not verified, or an hour of a contributing
    session that is input_incomplete, makes the window `unknown` for the union.  A segment longer than 600 s makes
    it `not_eligible`, with the reason recorded.
  - DELTA is measured before the build from byte-identical notifications in main and backup (H5 step 1), and is
    recorded: p99.9 of |m_main - m_backup| plus margin.
  - Each output occurrence (a pair or a single) is assigned its FIRST receipt m.  Only then is it filtered into W by
    m0 <= first m < m1.  Adjacent windows read the same segments, so each occurrence and each pair lands in exactly
    one window.  Reading W1 and W2 apart gives the same as reading them together.
  - Tests include #150r1's example: main receipts [-5.2, -4.4, ..., 0.4] and backup receipts [-4.8, -4.0, ..., 0.8],
    DELTA = 1, a boundary at 0.  Also asymmetric reception and boundary-straddling copies.
  - Provenance per output occurrence: main, backup or both, with both receipts.
  - What this is: the multiset of observed notifications under this matching rule.  It is not a reconstruction of
    uniquely identified trades: identical payloads do not prove one trade, and two genuine identical trades seen one
    per connection within DELTA would be merged.
  - The label and the manifest report, per window, the counts of pairs, main-only and backup-only occurrences, and
    of "near" pairs (|delta m| > DELTA/2), so the merging risk is visible.
- **Admission.**
  - Main-side inputs as trades_tape_main, except that its epochs part is replaced by union coverage.
  - Backup-side inputs: coverage_second for each touched hour, status ok for each Bi; the second-namespace day seal
    complete and on Drive; every backup chunk binding available.
  - The boot attribution and union coverage pass, and every needed segment was read.
  - The chain statement as in H3.

**H2. Boundary clock evidence (#150 R3: descriptive, never a certified tolerance).**
- The wall clock enters D_m only where a window's UTC boundaries are mapped to [m0, m1).  Whether that mapping is
  valid (no clock step or reversal in the window's span) is decided by the segments gate, as today.
- boundary_clock is separate, descriptive evidence.  Per boundary (m0, m1):
  - the chrony samples nearest before and nearest after it, each within 60 s, from health/chrony_<D>.jsonl, with
    their times kept;
  - per sample, |system time offset| + root delay/2 + root dispersion; the boundary figure is the larger of the two;
  - `unknown` when a sample is missing, the leap status is not Normal, or chrony's last offset differs between the
    two samples by more than the figure (a possible step between samples);
  - the nearest F2 run within 1 h: its result and bound, as a second figure, with its assumptions.
- Wording, in the label and the manifest: "conditional estimates of the wall-clock error near the boundary
  (chrony's own model; F2's conditional consistency).  Not a certified tolerance, and not a validation of the
  UTC-to-m mapping."
- A study may SELECT windows by these figures as a stated condition.  Nothing calls membership exact.

**H3. The explicit scientific completeness claim (#150 R4 on scope; R1 on identity).**  Stated always: only messages
Polymarket sent and our connections received can be recorded; venue-side non-publication is outside every claim.
- **book_m, eligible (W, L):**
  - every book and price_change message of L's asset that the main connection received inside each admitted
    segment, once, in received order, each block from an anchoring snapshot;
  - book state never crosses a gap;
  - the hour was cross-checked against REST snapshots (G10 floors met); detected losses end segments.
  - Not claimed: losses undetected between G10 samples; the book outside admitted segments.
- **trades_tape_main, eligible (W, L):**
  - the multiset of last_trade_price notifications of L's asset that the main connection received in [m0, m1), with
    an epoch open throughout and no detected loss.  These are notifications, not uniquely identified trades.
- **trades_tape_union:** H1's observed-notification multiset under the matching rule, with H1's backup limit.
- **binance_trades:** H4.
- **Chain statements (#150 R4).**
  - checked_no_certain_misses_main / _union mean only this: the chain check of the window found no certain miss
    among the sampled core settlements of the window's tokens.  The check covers notifications of the namespace
    (main: every dev session; union: dev and second) over its receive interval [W - 120 s, W + 2700 s].
  - That scope is recorded with the statement.  It never proves that S, or the admitted backup sessions, received
    every notification within W.
  - not_checked means no window-level statement.
- Denominators: the E1 daily summary, a one-time observation.  Eligibility is never complete-window coverage across
  sessions and legs.

**H4. binance_trades (Q4 approved in principle; #150 notes).**
- The tape: S's BIN_TRADE trade events received in [m0, m1), a receive-time tape in D_m; trade time T is carried
  and never used.
- Evidence, bin_windows.py, hourly after the hour's segments result exists, so the mapping is the validated one.
  It reads S's spot chunks of the hours needed, including neighbouring hours for the edge witnesses, each verified
  against its manifest.  Per window it writes:
  - the ids received in [m0, m1): first, last, count, duplicates (same id; differing content flagged);
  - whether they are contiguous;
  - the predecessor (first - 1), received by S at m < m0;
  - the successor (last + 1), received by S at m >= m1;
  - the delay figures (t - T, descriptive).
  The file is bound to S, the segments result's sha256 and the chunks' gz_sha256, and is an evidence key (C5).
- Trade-ID semantics: Binance's trade stream id `t` per symbol (BTCUSDT) is the trade id: one per trade,
  consecutive, never reused.  The tool checks that the symbol is BTCUSDT and every event is a `trade` event.
- Predicate, fail closed:
  - the segments gate, coverage_dev and seal as now;
  - bin_windows contiguous, with both edge witnesses received in their required ranges, no conflicting duplicate,
    and at least one trade in W.
  - Never eligible otherwise, with C3's precedence: unreadable or mismatched evidence (a chunk that does not verify,
    a file that does not parse) is `invalid`; absent evidence is `unknown`; a failed predicate (a missing witness, an
    empty window, a gap in the ids) is `not_eligible`.
- The reader verifies the same facts while it reads; a mismatch raises IntegrityError.
- Claim: no trade id between the received predecessor and the received successor is missing from S's capture, and
  the tape is exactly the ids S received in [m0, m1).  Not claimed: trade-time completeness or delay bounds.  This
  supersedes the trade-time containment of #143 for this receive-time use only.

**H5. Order of work after approval:**
1. session_boot.py (first, since attribution starts only once it runs), coverage.py epoch intervals, bin_windows.py,
   and the DELTA measurement (evidence first);
2. then the producer and reader for trades_tape_union and binance_trades;
3. boundary_clock;
4. the claim text in the reader's manifest.
Each with a code review.

**Questions (r3 revision 2):**
- Q1 Do the canonical matching on U and the reset-gap locality argument close #150r1 R1?
- Q2 Does session_boot attribution close #150r1 R2?
- (#150r1 approved the design of H2-H4: Q2-Q4 YES; H4 now states C3's precedence, as noted.)

**H1 DELTA measurement (H5 step 1; delta_measure.py, read-only; 2026-10-19).**  Main S = session_1792238196_b6ad44f2;
backup = the aux sessions of each hour.  Pairs are byte-identical last_trade_price notifications (canonical JSON,
including transaction_hash), paired with a provisional bound of 10 s.
- 2026101916 (one aux session): 2959 pairs (main 2964, backup 2962); |d| p50 2.1 ms, p90 46 ms, p99 239 ms, p99.9
  1.257 s, max 1.269 s; the backup was first in 50.8 %.  The run's JSON was not kept (my error); these figures are from
  its printed summary.
- 2026101904, 2026101911 (two aux sessions: the 11:47 restart) and 2026101920:
  measurements/delta_2026101904_11_20.json.
  - Overall: 11007 pairs (main 11050, backup 11041); |d| p50 3.6 ms, p90 135 ms, p99 1.72 s, p99.9 3.95 s, max
    6.07 s; 98.1 % within 1 s, 99.2 % within 2 s, 99.98 % within 5 s.
  - 2026101904: p99 3.55 s, p99.9 3.98 s; the backup was first in only 15 %.  The backup lagged by up to ~4 s in that
    hour, which fits the slow-consumer pattern (A11; cause not confirmed).
  - Unpaired: 43 main-only and 34 backup-only.  Each is either a notification missing on one connection or a pair
    more than 10 s apart; not yet separated.
- No identity was repeated in either source (with transaction_hash every notification was unique), so the reset-gap
  segments are single identities and a wide DELTA has no merging risk in these hours.
- Proposal for the producer review (not decided): DELTA = 10 s (p99.9 3.95 s plus margin, above the max 6.07 s).
  Before fixing it: re-run with a larger probe bound to separate pairs beyond 10 s from one-sided notifications.
- Two of the first run's hours (2026101815, 2026101821) had no full backup chunks left (stage 3 compacted them on
  10-19 02:15; only ref pairs remain).  The tool reported nothing for them (my error), and they were mis-read as
  zero backup occurrences.  It now records chunks per session-hour and flags hours without any.

**H4 BUILT and INSTALLED (2026-10-20 13:12 UTC; QMS #158 REVISE -> #158r1 APPROVE).**
- eligibility.py (label format 3) records binance_trades per (session, window): segments_gate, coverage_dev, seal and
  bin_windows (bound to S, H and the CURRENT segments result's sha256, with every chunk verified).  The window's ids
  (first, last, count, witnesses, the bound spot chunks) are kept for the reader.
- rv4_research.py reads it leg-less from the bound spot chunks, and checks by itself the contiguity, the count, both
  edge witnesses and conflicting duplicate ids (#158 R1).  Any mismatch raises IntegrityError before any record is
  yielded.
- Reading needs the bound spot chunks of H-1..H+1 on the box; older hours need a restore from Drive.  Every
  format-2 label is superseded as v(k+1) by the runner.
- Box probe (2026102004, an override because the day was not sealed yet): 24518 events, ids contiguous and equal to
  the label's.  Astra: this approval confirms R1 statically, not live readiness.
- **Re-probe with a 60 s bound (Astra #156 note; 2026-10-20; measurements/delta_2026102002_06_10_12_probe60.json).**
  Hours 2026102002, 06, 10 and 12 (the 10-19 hours were already compacted by stage 3; the tool now flags hours
  without full backup chunks):
  - 10585 pairs; |d| p50 2.8 ms, p99 0.82 s, p99.9 3.36 s, max 4.11 s; 100 % within 5 s.  No pair lies between 5 and
    60 s, so the unmatched notifications are one-sided, not pairs further apart.
  - Unmatched: 118 main-only (112 in hour 10, which holds a planned aux restart: the backup's restart gap) and 20
    backup-only.
  - Over the 7 measured hours the largest |d| is 6.07 s.  DELTA = 10 s keeps a margin; it is still to be fixed in the
    producer's review.

**H1 + H2 implementation plan (H5 steps 2-3; for QMS #165, before building; #165 REVISE -- see r1 below).**  The design is approved (#150r2;
#150r1 for H2-H4).  Step 1 is done: session_boot.py, the coverage epoch intervals, bin_windows.py and the DELTA
measurements.  These are the choices left open, for a ruling before the build.

*H1 producer: union_windows.py*
- When it runs: hourly, after the hour's segments result exists (like bin_windows), under the heavy lock (it reads
  raw chunks).  It runs in its own capped scope: 300 MiB, no swap, half a core, RuntimeMaxSec 900, nice 19, ionice
  idle.
- Output: union_windows/session_<S>/union_<S>_<H>.json, one record per window of H.  It is an evidence key (C5).
- Window range: [m0, m1) from the hour's segments result (the validated mapping), as bin_windows does.
- DELTA = 10 s, fixed now.  Over 7 measured hours: max |d| 6.07 s, p99.9 at most 3.98 s, and no pair between 5 and
  60 s with the 60 s probe.
- What is read:
  - S's pm chunks and every backup session's pmb chunks whose envelopes overlap
    [m0(first window) - DELTA - one chunk, m1(last window) + DELTA + one chunk].
  - The read extends chunk by chunk outward until every identity with an occurrence in [m0 - DELTA, m1 + DELTA] has
    its segment closed: a reset gap (> DELTA), or the first or last occurrence in U.  If that needs a chunk that does
    not exist yet, the record is `unknown` and the next run retries; one that cannot be verified is likewise
    `unknown`.
  - In the measured hours every identity occurs once per source (transaction_hash), so a segment is one identity.
- Parsing: a substring prefilter ("last_trade_price") selects the envelopes to json-parse.  The event type is then
  checked exactly, and every parsed event is an occurrence.
- Verified backup reads (as designed):
  - the full local chunk, if its gz_sha256 matches the source manifest;
  - else a rebuild from its reference pair and the dev witnesses (pmb_ref.py), with raw_sha256 and lines equal to the
    source manifest;
  - else `unknown`.
  The path used is recorded per chunk.  The producer normally runs before stage 3 compacts the chunks (about 29 h
  after the hour); the rebuild path serves late runs and the reader.
- Boot attribution: S and every Bi must be attributed to one boot id by session_boot lines.  Each line is bound by
  (file, byte offset, sha256 of the line).  Missing evidence is `unknown`; conflicting evidence is `invalid`.
- Union coverage: from coverage_dev / coverage_second epochs (open_m to term_m, else last_env_m) of the window's
  feeds (PM:<slug>, PMB:<slug>), plus main's loss brackets from the segments file.  W is covered only if main gaps
  intersected with backup gaps is empty in [m0, m1).  Both gap lists and the residue are recorded.
- States:
  - `covered`;
  - `not_eligible`: a residue, a segment longer than 600 s, or overlapping backup sessions;
  - `unknown`: evidence missing or unverifiable, or attribution missing;
  - `invalid`: conflicting attribution, or evidence that does not match.
- Recorded per window: the counts of pairs, main-only, backup-only and near pairs (|d| > DELTA/2); DELTA; the
  matching version; the bindings (chunks with path and sha256, the coverage files, the session_boot lines, the
  segments result's sha256).

*H1 label and reader*
- eligibility.py, label format 4: a trades_tape_union use.  Its inputs are those of H1 Admission: the main-side
  inputs of trades_tape_main with the epochs part replaced by union coverage; coverage_second for each touched hour
  with status ok for every Bi; the second day seal complete and on Drive; the union_windows record; the chain
  statement.
- rv4_research.py: the reader re-derives the occurrences of W from the bound chunks (the same verified reads,
  rebuild included), runs the canonical matching on the needed segments, and must reproduce the producer's counts
  exactly, else IntegrityError before anything is yielded.  It yields each occurrence with its provenance (main,
  backup or both) and both receipts.  Older hours need the chunks on the box, or a restore from Drive.
- Tests: #150r1's example (main receipts [-5.2, -4.4, ..., 0.4], backup [-4.8, ..., 0.8], DELTA 1, a boundary at 0),
  asymmetric reception, boundary-straddling copies, repeated identities across a reset gap, a segment of more than
  600 s, the rebuild path, each attribution failure, and reading W1 and W2 apart against together.

*H2 boundary_clock (in the same label format 4)*
- Per window boundary (m0, m1 at the UTC boundaries): the chrony samples nearest before and nearest after it, each
  within 60 s, from health/chrony_<D>.jsonl.  These are the watchdog's per-minute `chronyc -c tracking` CSV.
- Figure per sample: |system time offset| + root delay / 2 + root dispersion (CSV fields 5, 11, 12).  The boundary
  figure is the larger of the two.
- `unknown` when a sample is missing, the leap status (field 14) is not Normal, or the last offset (field 6) differs
  between the two samples by more than the figure.
- The nearest F2 run (ntp/ntp_<H>.json) within 1 h: its result and bound, with its assumptions.
- The wording as designed.  Two facts to note:
  - the samples come about 61-65 s apart, so some boundaries will have no sample within 60 s on one side and read
    `unknown`;
  - the chrony file for day D exists from 00:20 on D+1, so early hours of D are labelled `unknown` first and
    superseded once it appears.
- Format 4 supersedes every label, as format 3 did (the build peaks at about 80 MiB since #161).

*Order:* producer and tests, then a box check on recent hours against delta_measure's pairs; then the label and
reader; then H2.  Each step gets its own code review.

**Questions (#165):**
- Q1 Fix DELTA = 10 s?
- Q2 Is the reading rule sound: the hour's range plus DELTA plus a chunk, extended until every segment closes; the
  prefilter; a missing or unverifiable chunk is `unknown`?
- Q3 Are the schedule and caps right: hourly after segments, under the heavy lock, 300 MiB, half a core, 900 s?
- Q4 Is it enough for the reader to reproduce the producer's counts (else IntegrityError)?
- Q5 H2 at 60 s with about 61-65 s sample spacing: accept the resulting `unknown`s, or ask for denser chrony samples?

**H1 + H2 implementation plan r1 (for QMS #165r1; answers #165 R1-R5).**  Q1 (DELTA = 10 s, a versioned matching
parameter, not a delay or uniqueness guarantee) and Q5 (60 s; the gaps are `unknown`) are approved.  The r0 plan
above stands where it is not changed here.
- Correction: overlapping backup sessions are `invalid`, as approved in H1, not `not_eligible`.
- Note: the 60 s probe covered other hours than the 10 s probe.  It does not show that the earlier unmatched
  notifications were one-sided.

*R1 Inventory and closure.*
- The inventory of a source is, per session, the ordered list of its chunk manifests of the stream: pm for main;
  pmb for backup, with each compacted chunk represented by its reference-pair manifest, which names the source
  chunk.
- It covers every session of the source attributed to S's boot whose chunks overlap the context range, including any
  session met during the outward extension.
- It is complete over an interval when, per session:
  - the hours run consecutively;
  - the parts of each hour are consecutive from 1, and every chunk has status complete;
  - consecutive chunks have increasing, non-overlapping ordinal ranges;
  - the interval lies within the session's span, or between consecutive sessions, where the restart gap is a known
    absence of that source (no connection).
- "One chunk" means the next chunk in that inventory order, not a duration.  The inventory is bound as the list of
  (session, stream, hour, part, gz_sha256 or the reference manifest's sha256) and its digest.
- Closure: per relevant identity X (an occurrence in [m0 - DELTA, m1 + DELTA]), its segment is closed only by a reset
  gap that lies inside the read range of BOTH sources, with both inventories complete there.  That is, no occurrence
  of X in either source within more than DELTA of the segment's first and last occurrence, inside verified coverage.
  - Local end of file, or absence from a listing, is never closure.
  - The closure witnesses are recorded: per side, the chunks that cover the gap.
- Admission (label) checks the producer's inventory against the day seals of every touched day.  Each session/stream/
  hour listed by the seal must equal the inventory.  A seal that is missing, or a difference, means not admitted:
  `unknown` while the seal is pending, `invalid` on a contradiction.
- New relevant chunks, sessions or attributions make the evidence stale.  The label runner re-checks the inventory
  digest, and the union runner recomputes (R4).

*R2 Structural parsing.*  No substring prefilter.
- Every envelope of the read chunks is parsed: line JSON; exact integer m; the feed; the kind.
- For msg envelopes of the window's feed (PM:<slug> / PMB:<slug>), the payload is parsed and every event is examined.
  An event with event_type exactly "last_trade_price" and the leg's asset is an occurrence, keeping its event index.
- A relevant envelope or payload that does not parse, or an m that is not an exact integer, is `invalid` for every
  window of the hour, never skipped.
- Cost estimate: a full parse of 1.85 M envelopes is about 27 s of CPU per hour of one source (#160 benchmark); about
  four source-hours per run.  RuntimeMaxSec 900 at half a core leaves a margin, to be confirmed in the box check.

*R3 Failure table* (producer and label; the reader raises IntegrityError before yielding on any of these):

| condition | state |
|---|---|
| an expected input absent: the segments result, a coverage hour, an attribution not yet observed, the next hour not complete, a seal pending | `unknown` |
| a chunk with neither a full local copy nor a reference pair (absent) | `unknown` |
| the full copy mismatches but the reference pair rebuilds and verifies | use the rebuild; both facts recorded |
| the full copy mismatches and there is no reference pair; or a rebuild that does not verify | `invalid` (a demonstrated mismatch) |
| conflicting boot attribution; overlapping backup sessions; malformed relevant evidence; an inventory that contradicts a seal | `invalid` |
| a union coverage residue; a segment longer than 600 s | `not_eligible` |
| otherwise | `covered` |

*R4 Runner, publication, dispositions.*
- union_windows_hourly.sh (outside any capped scope; cron; it takes the heavy lock with flock -n, like the worker)
  launches union_windows.py per hour in its capped scope.  The caps stay: 300 MiB, no swap, half a core,
  RuntimeMaxSec 900, nice 19, ionice idle.
- After each launch it writes a durable per-hour disposition: written, not_ready, deferred_input, oom, timeout,
  failed, with the exit code, the time and the scope result.  It is written atomically (tmp, fsync, rename) under
  union_windows/dispositions/.
- Every expected window of the hour is accounted for, by a record or by the hour's disposition.
- Publication is atomic: union_<S>_<H>_v<k>.json (tmp, fsync, link).  Each version records its dependency digest:
  the segments result's sha256, the coverage files, the session_boot lines, the inventory digest, DELTA and the
  matching version.
- There is no exists-skip.  The runner recomputes an hour whose dependency digest changed, and retries hours whose
  disposition is not `written`, at most N hours per run, oldest first.  A new version supersedes the old; the label
  runner picks the newest version and checks its digest against the current inputs.

*R5 Reader and H2 bindings.*
- The reader verifies, before yielding anything:
  - the label's current segments hash and the exact S, H, W, m0, m1 binding;
  - every source manifest and chunk, by the same verified reads (rebuild included);
  - the boot evidence lines (file, offset, sha256);
  - the complete context and closure (R1) and the coverage and admission evidence;
  - the matching version, DELTA, the coordinate order, and the feed and asset selection.
  It then computes independently the canonical pairs, both receipt coordinates and the first-receipt half-open
  membership.  Only then does it compare the counts with the producer's.  Any mismatch raises IntegrityError.
- H2: each boundary binds the two chrony sample lines (file, byte offset, sha256 of the line), the parse rule (the
  CSV field numbers and units: seconds), and the F2 file (name, sha256) with its assumptions.
  - Absent inputs are listed: no chrony file yet, no sample within 60 s, no F2 run within 1 h.  The label runner
    supersedes the label when they arrive.
  - The wording stays descriptive only.
- Current mode (rv4_research): the freshness checks extend to the union version and inventory digest, and to the
  chrony and F2 inputs.  Historical reads stay explicitly pinned and marked historical.

**Questions (#165r1):** Q1 Do R1-R5 as specified close #165?  Q2 Is checking the inventory against the day seals at
admission the right completeness anchor?

**H1 implementation plan r2 (for QMS #165r2; answers #165r1 R1-R4).**  r1's R2 (structural parsing), the overlap
correction and R5 are accepted; DELTA = 10 s and H2 (60 s, `unknown`) stay approved.  r2 replaces r1's R1 and R4 and
adds the seal anchor.

*R1 Normalized source-chunk inventory.*
- Each inventory entry is one SOURCE chunk, normalized from its original chunk manifest.  After stage 3 compacts a
  backup chunk, its manifest stays beside the reference pair (rv4_seal recognises a reference file only there).
- The entry binds: session, stream, hour, part, first_ordinal, last_ordinal, raw_lines, raw_sha256, gz_sha256 and
  status (complete required).
- For a compacted chunk, the reference manifest's `source` block (gz, gz_sha256, raw_sha256, raw_lines) must equal the
  entry.  The reference manifest is bound separately (file, sha256).
- At admission every entry must also equal its seal entry (R3).
- Read and closure bounds use only verified envelope m (the m field of the parsed envelopes of read chunks), never
  receipt-wall extrema.  A chunk is in the read range when its envelopes' m overlap it.  The wall span from the
  manifest is used only to find candidate chunks, which are then verified and read.

*R2 Candidate sessions and known absence.*
- Candidates first, before any boot filter: every session of namespace second, and the main session S, with a chunk
  whose manifest wall span overlaps the context's wall span widened by 120 s.  They are taken from the local
  manifests and the bound seals of the touched days.
- Then per candidate:
  - attributed to S's boot (a session_boot line): included;
  - attributed to another boot: positively excluded, the attributing line recorded;
  - unattributed: the window is `unknown`.
- Main occurrences come from S only (H1).
- Known absence (no connection of a source over an interval) only from affirmative evidence:
  - inside a session: between its coverage epochs (a close or error record ends an epoch; the next open starts
    one);
  - between consecutive backup sessions B_i and B_i+1 of S's boot, all of:
    - B_i's end accounted (its final session manifest, its seal's end check: last equals the final ordinal);
    - B_i+1's start accounted (its first chunk, adjacency first = 1);
    - no other candidate session of the namespace overlapping the interval;
    - session_boot's records of the aux unit over the interval showing no other session held open.
  - Anything less: the interval is unknown for that source, and a segment that needs closure across it is `unknown`.

*R3 The day-seal anchor (necessary, with boundary accounting).*
- For every namespace and day touched by the context: a seal that is present, `complete` and md5-equal on Drive,
  bound (file, sha256).
- Bidirectional equality on the context projection: (session, stream, hour) for the candidate sessions, the streams
  pm (S) and pmb (backups), and the hours of the read range.  The set of source-chunk identities and hashes in the
  inventory must equal the seal's set.  Every inventory entry is in the seal, and every seal entry is in the
  inventory.
- Boundary accounting wherever closure or coverage relies on a session boundary inside the context:
  - a session's day-end tail: the next day's seal is present, complete and adjacent (its first = this day's
    last + 1), or the session is closed and its seal end check holds;
  - a session's start: adjacency first = 1.
  A complete day seal alone is never proof of an ongoing session's tail.
- Pending proof (the next seal not yet written) is `unknown`, so the label is superseded later.  Any contradiction is
  `invalid`.
- Consequence: windows whose context reaches an open session's last chunks of a day wait for the next day's seal,
  about a day.  This is an availability cost.

*R4 Runner ledger.*
- Expected hours: every hour of S with a segments result, from H1's start hour on.  This set is independent of any
  launch.
- The ledger has one file per expected hour (union_windows/ledger/<S>_<H>.json), created `pending` when the hour
  becomes expected.  The runner's own short lock is used for ledger updates only.
- Per run:
  1. Update the ledger for newly expected hours.
  2. Try the heavy lock (flock -n).  If it is busy, append `deferred: heavy lock busy at T` to each pending hour's
     entry, then exit.
  3. Before each launch, write `attempt <id> started at T` with the expected maximum duration.
  4. After it, write the outcome: written, not_ready, deferred_input, oom, timeout, failed, with the exit code and
     the scope result.
  5. On a later run, an `attempt started` without an outcome and older than its maximum becomes `interrupted` and is
     retried.
- Eventual processing:
  - oldest pending first, at most N per run;
  - a failed hour backs off for BACKOFF_MIN, so other hours get their turn;
  - after K failed attempts the entry is `failing` and stays a record that service_check reports hourly.  It is never
    dropped.
- Durability:
  - every record and evidence version is written to a temporary file, fsynced, then hard-linked or renamed;
  - the containing directory is then fsynced (os.open + fsync).
- Disagreement recovery:
  - a published evidence version whose ledger entry is not `written`: the next run verifies its dependency digest
    and records `written` from it;
  - a ledger `written` whose version is missing or does not verify: `lost publication`, then a recompute.
  - The label reads only a verified version that matches the ledger.

**Questions (#165r2):** Q1 Do R1-R4 as specified close #165r1?  Q2 Is the availability cost of R3 (waiting for the
next seal at day ends) acceptable, or should the reader allow a pinned historical read before it?

**H1 implementation plan r3 (for QMS #165r3; answers #165r2 R1-R2; everything else in r2 stands).**  #165r2 accepted
the normalization, seal accounting and ledger durability, and the seal wait (Q2: before the required seals a read
stays `unknown`, pinned or not).  The accepted reset-gap closure semantics and current-input freshness checks are kept
unchanged.

*R1 Complete candidate discovery (replaces r2's 120 s wall filter).*
- Candidate sessions: every session listed in the seals of the touched days, of both namespaces (dev for S, second
  for the backups).  There is no wall filter on sessions.  A touched day is a UTC day containing any instant of the
  widened wall span [ctx_lo - B, ctx_hi + B].
  - The producer's hourly run, before those seals exist, also takes every session directory present on the box for
    those days.  That run is provisional (`seal_pending`).
  - Admission requires the seals (r2 R3).  Bidirectional equality is checked on the FULL projection: all sessions and
    chunks of the touched days for the two streams (pm of S, pmb of the backups), not a filtered subset.
- Chunks: every chunk of a candidate session whose manifest wall span intersects the widened span is read, and its
  envelopes' m are verified.  A chunk is excluded only by verified m (after reading), or by the bound below.
- The bound B (a verified, conservative wall-to-m relation; B = 600 s):
  - the widened span lies inside hours of S whose segments results are validated (the UTC-to-m mapping's clock checks
    pass: no step or reversal).  These results are bound;
  - for every envelope read, of every source, |(t - m) - offset_S| <= TAU, where offset_S is the validated mapping's
    offset and TAU = 1 s.  The observed extremes of (t - m) are recorded per source;
  - a single boot (the attribution, r2) makes m one clock for every included session.
  - Then a chunk whose manifest wall span lies wholly outside the widened span cannot hold an envelope with m in the
    context (B >> TAU).  If any condition fails, the window is `unknown`.
- The same rule applies to each outward extension step (it widens the span and re-applies discovery, including
  newly touched days) and to touched-day discovery.

*R2 No absence from sampled observations.*
- Inferring interval-wide absence from session_boot records is prohibited; they only attribute sessions to a boot.
- Between two sessions of a source, the interval is `unknown` for that source.  A segment whose closure needs absence
  of X there makes the window `unknown`.
- The cost: windows with a relevant occurrence within DELTA of a backup restart gap, about two restarts a day of
  about 9 s each.
- Inside a session, absence comes only from that session's own connection records, as approved (r1): the coverage
  epochs, where a close or error record ends an epoch and the next open starts one.

**Questions (#165r3):** Q1 Do R1-R2 close #165r2?  Q2 Are B = 600 s and TAU = 1 s acceptable as the verified bound,
given the validated mappings (fixed, versioned parameters)?

**H1 implementation plan r4 (for QMS #165r4; answers #165r3 R1; R2 and everything else stand).**  #165r3 is right
that r3's bound was circular: it was checked only on the chunks selected by wall time.  r4 replaces it with a clock
bound from system-wide evidence, independent of which chunks are read.  It covers every envelope of every process in
the boot.

*Why a system-wide bound exists.*
- Each envelope carries t (CLOCK_REALTIME) and m (CLOCK_MONOTONIC), read by the recorder at receipt.  In the Linux
  timekeeper, REALTIME = MONOTONIC + wall_to_monotonic.  That offset changes only when the real-time clock is set or
  stepped (settimeofday, ADJ_SETOFFSET, a leap second, a resume from suspend).
- NTP slewing adjusts both clocks alike and leaves t - m unchanged.
- So within one boot, t - m of any envelope differs from the boot's offset only by the clock steps that happened
  before the envelope's receipt.

*The bound tau, from system-wide evidence (bound into the admitted evidence):*
- The boot's journal is complete from the kernel's first message ("Linux version ..."; checked through
  `journalctl --list-boots` and the first entry of boot b).  It records every step chronyd made ("System clock was
  stepped by X").
  - In this boot: one step, +1.507453 s at 2026-10-17 11:56:42.  makestep 1 3 allows steps only in chrony's first
    three updates.
- chrony's per-minute tracking samples for every day of the boot (health/chrony_<D>.jsonl, each file bound by
  sha256) give:
  - the largest gap G between consecutive samples;
  - the largest |system time offset| E;
  - the leap status (Normal is required in every sample).
- A step by anything other than chrony (an external clock set) is not in chrony's log.  But after its first updates
  chrony only slews, at no more than maxslewrate = 83.3 ms/s (the chrony default; the config is bound).  So such a
  step is still visible as a large offset in the next sample unless it is at most 0.0834 x G.
- Hence tau = (the sum of |logged steps| after the earliest envelope considered) + 0.0834 x G + E.
  - Measured from S's start to the end of 10-20: 4,940 samples, G = 65.4 s, E = 61.5 us, all Normal.
  - So tau = 1.507 + 5.45 + 0.00006, about 6.96 s.
- Exclusion by wall span is allowed only when B >= 4 x tau, with B = 60 s.  Otherwise, or when any input of tau is
  missing (a day of the boot without its chrony file, a journal that does not start at the boot), the window is
  `unknown`.
- The current day's chrony file exists from 00:20 the next day.  So, like the seal wait, admission waits for it.

*Discovery with the bound (replaces r3's R1):*
- Candidate sessions: every session of both namespaces in the seals and local listings of the boot's days.  A session
  with any chunk whose manifest wall span intersects [ctx_lo - B, ctx_hi + B] must be attributed to S's boot, or the
  window is `unknown`.  Sessions wholly outside the span are excluded by the bound, whatever their attribution.
- Days: a day is excluded only if all of it lies outside [ctx_lo - B, ctx_hi + B].
- Chunks: every chunk of an included session whose manifest wall span intersects the span is read; every other chunk
  is excluded by the bound.  The manifest wall span is the receipt wall time of its first and last envelope.
- Data check: every envelope read must satisfy |(t - m) - offset(m)| <= tau, where offset(m) is the boot's offset
  before or after the logged steps.  A violation is `invalid`: the clock evidence and the data disagree.
- Outward extension steps and the touched days follow the same rule.

**Questions (#165r4):** Q1 Does this bound close #165r3 R1?  Q2 Is the slew-rate argument (no external step larger
than 0.0834 x G can escape the per-minute samples) acceptable, with the chrony config bound as evidence?

**H1 implementation plan r5 (for QMS #165r5; answers #165r4 R1; operator choice 2026-10-21: build the m-index).**
**#165r5: APPROVE, no required changes** (Astra, header-verified).  Conditions noted for the build:
- a finite stop bound is used only for a genuinely closed sink (final_sink_status present and clean); otherwise the
  span's upper end is open, or the session is `unknown`;
- the provenance of a callback-supplied m matters: put_tracked keeps it.
Astra's corrections:
- the session manifest is written after bin/cb startup; the anchor precedes it, which is what the bound needs;
- a future boot-id upgrade cannot attribute old sessions retrospectively.  r4
is withdrawn: a sampled clock record cannot bound an external +X/-X step pair between samples, and makestep's limit
applies per chronyd start.  r5 uses NO wall time and NO clock-step argument for discovery.  It selects by monotonic
time only, from evidence that covers every envelope.  R2 and everything else accepted stays.

*1. Session spans (the recorder's own clocks).*
- Each raw session's manifest holds anchor_mono_ns, CLOCK_MONOTONIC read at the start of run(), before any feed or
  connection is started; the session manifest is written right after it (recorder_v4_proposed.py run() and
  `_raw_session_manifest`).  A closed session's manifest also holds clocks_at_stop, read when the final manifest is
  written with the closed sink's final status.
  - Every envelope's m is a CLOCK_MONOTONIC reading of that process taken after the anchor: put() stamps it, or a
    receive callback passes it.  For a closed session it is also taken before the stop clocks.
  - So the session's span [anchor_mono_ns, stop_mono] (open sessions: [anchor_mono_ns, +inf)) contains every m of
    the session, read or unread.
  - Examples: S = [8,269,145,948 ns, open]; the closed dev session 1791637022 (an earlier boot) =
    [2,151,705 s, 2,248,314 s].
- Discovery: every session of both namespaces in the complete inventory (every seal of every day, and the local
  listings), each with its manifest, from the box or from the Drive state snapshot.
  - A session whose span is numerically disjoint from the context [ctx_lo, ctx_hi] is excluded, whatever its boot.
    If it is in S's boot it holds no envelope there; if it is in another boot it is outside U.
  - A session whose span intersects the context must be attributed to S's boot (session_boot), else the window is
    `unknown`.
  - A missing or unreadable session manifest is `unknown`.  The manifests are bound (file, sha256).
- Known limit: sessions of an earlier boot intersect numerically once this boot's uptime reaches theirs.  Boot -2's
  v4 sessions start at about 24.9 days of uptime, so from about 2026-11-11 such windows are `unknown`.  This lasts
  until those sessions are attributed by other evidence (for example a recorder upgrade that writes the boot id
  into the session manifest) or the box reboots.  Wall-minus-monotonic offsets are not used to attribute them.

*2. Chunk ranges: the m-index.*
- For every chunk of an intersecting session (pm of S, pmb of each intersecting backup session) there is an index
  entry: the exact min and max m over ALL its envelopes, from a full structural read of the verified chunk.
  - The read is verified by gz_sha256 for a full chunk, or by raw_sha256 and lines for a verified rebuild from its
    reference pair.
  - Every line is parsed, and m must be an exact integer; a malformed line makes the entry `invalid`.
- The entry also binds the session, stream, hour, part, the ordinal range, raw_sha256, gz_sha256 and the line count.
  It is stored once per chunk (mindex/<namespace>/<session>/<stream>_<hour>_<part>.json; atomic; bound by sha256).
- Selection: the chunks of the candidate sessions whose [min_m, max_m] intersects the context.  A chunk of a
  candidate session without an index entry is `unknown`.  No wall timestamp is used.
- The inventory completeness rules of r2 R3 (complete seals, bidirectional equality, boundary accounting) apply to
  the candidate sessions' chunks.

*3. The m-index job.*
- chunk_mindex.py, hourly, with the r2 R4 runner ledger: pending, attempt and outcome records; dispositions;
  directory fsync.
- It runs under the heavy lock in a capped scope: 200 MiB, half a core, RuntimeMaxSec 900, nice 19, ionice idle.
- It indexes every finalized pm and pmb chunk on the box that has no entry yet.  That is before stage 3 compacts a
  pmb chunk (about 29 h); a compacted one is indexed through the verified rebuild.
- Cost: a structural read of about 2 x 1.4 M envelopes per hour, about 40 s of CPU.

*4. One-time backfill.*
- The chunks of this boot's candidate sessions that are no longer on the box are streamed back from Drive one at a
  time: S's pm chunks of 10-17..10-20 (about 11 GB), and the pmb chunks of this boot's earlier backup sessions.
- Each is verified against its seal entry, indexed, and its local copy deleted.  Until the backfill is done, the
  windows that need those entries are `unknown`.

**Questions (#165r5):** Q1 Does this close #165r4 R1 (no wall-based exclusion; spans and chunk ranges cover every
envelope)?  Q2 Are the session spans from the recorder's anchor and stop clocks acceptable as complete m bounds for a
session?

**H1 step 1 build: the m-index job (for QMS #166 code review; plan r5 sections 2-3 with the r2 R4 ledger).**
**#166: REVISE** (Astra, header-verified; R1 discovery failures were silent, R2 the heavy lock did not outlive the
runner shell, R3 the batch could reach the maintenance window).  Q1 (the verified rebuild) and Q2 (service_check
later) were accepted.  **#166r1: REVISE** (R2 and R3 closed; R1: a matching name or any entry could resolve a
discovery problem).  This section is the r2 build.  **#166r2: APPROVE, no required changes** (Astra,
header-verified, commit bb41fc2; R1 closed, R2/R3 remain closed).  Non-blocking, for the next change to this code: a
finding's `claimed` fields are refreshed only when its state or reason changes, so a changed claimed digest with the
same reason keeps the earlier one (the finding stays open; ref_moot does not use claimed).
Files: chunk_mindex.py (the tool and the ledger), chunk_mindex_hourly.sh (the runner, cron :47), install_mindex.sh
(new files plus one crontab line), and four tests: test_chunk_mindex.py (39 unit tests), test_chunk_mindex_hourly.sh
(the runner with stubs, 8 cases), test_chunk_mindex_scope.sh (the lock and the enforced end under the real sudo and
systemd, 3 cases) and test_install_mindex.sh (8 cases); the three shell harnesses run on the box.
- Listing: every complete pm manifest of dev and pmb manifest of second, and every pmb chunk whose manifest stage 3
  has removed, from its reference manifest's source block.  Hour and part come from the file name and must agree
  with the manifest; the gz name must be the file's; sha256s and counts must be well formed.
- Discovery (#166 R1): every other relevant manifest file (pm_* in dev, pmb_* in second) gets a durable record,
  never dropped: `excluded` (status not complete, a .recovered or .failed artefact; the day seal counts these as
  incomplete evidence) or `open` (unreadable, malformed, contradicting its name, its directory or its chunk manifest),
  with its kind and what the file claims (its identity fields).  An open record is resolved only when its own file
  validates, or, for a reference manifest, when its chunk's ledger record was listed from a validated full chunk
  manifest, is written, and its entry verifies against that identity and was read from the full gz (#166r1 R1).  A
  matching name or an entry alone never resolves one.  A record whose file has gone stays, marked gone.  ledger.json lists the open ones; a missing namespace directory is an error, never an
  empty inventory.  The box has one recovered artefact today (second, session 1792238195, 2026101814 part 003).
- Reads (section 2): the full gz when it is on the box (gz bytes and sha256, then raw sha256 and lines); otherwise,
  for a pmb chunk, the verified rebuild from the reference pair with the installed decoder
  (/usr/local/lib/rv4prod/pmb_ref.py, its sha256 in the entry).  The reference manifest must name the chunk; the
  body and every witness must have the recorded bytes and sha256; the rebuilt lines must give the source's raw
  sha256 and line count.  A missing witness or body makes the chunk `gone`; a difference is a `mismatch` with a
  failure record and no entry.  An entry made from a reference manifest alone has null ordinals: missing evidence,
  which the producer's seal-bound admission must supply and check.
- Ledger: one record per listed chunk, never dropped.  States: pending, written (entry_status ok or invalid),
  mismatch, gone, failing, conflict; `gone` is left only through an entry (the backfill: `file` for a full chunk,
  `ref` for a reference pair).  Attempt and outcome records; a stale attempt is settled as interrupted; K_FAIL = 3
  and a 2 h backoff; settle leaves a record already settled for the attempt as it is (a replay counts nothing twice).
  Lost publication and recovery from a published entry follow R4.
- Records, attempt files, failure and discovery records and the status are written with a temporary file, fsync,
  rename and a directory fsync.  Entries are written once with a hard link.  The progress lines are fsynced.
- The heavy lock (#166 R2): `run` (select, then batch) takes it with flock -n on a descriptor of its own Python
  process inside the capped scope, so it is held exactly as long as that process lives: also after the runner shell
  is killed (S1), and through the scope's stop phase until the SIGKILL (S2: SIGTERM ignored, the lock held at +4.5 s,
  released at +7.3 s with Result timeout).  Busy: exit 75 before anything is selected, and the run is deferred
  (R4).  After the batch the runner waits for the scope to be empty (by ActiveState, not is-active, which is false
  while a scope is deactivating), at most TimeoutStopSec + 5 s, and settles only if it is empty then; otherwise the
  run fails without settling and the next ledger settles the attempt once it is stale.  The ledger, defer and settle
  steps run in capped scopes of their own, outside the heavy lock.
- The maintenance window (#166 R3): the cutoff is 23:58 UTC.  Each scope is launched with RuntimeMaxSec computed
  just before its launch, so that its enforced end (RuntimeMaxSec + TimeoutStopSec 10 s) lies before the cutoff, the
  batch's 60 s before so the settle fits.  The batch's cooperative deadline is RuntimeMaxSec - 60 s; a batch needs
  at least 180 s or is not launched (deferred, nothing selected).  Shown with a fake clock: a ledger taking 4 min at
  23:47 launches the batch at 23:51 with RuntimeMaxSec 350; one taking 8 min launches none.
- How often the lock is free: the worker's 10-minute ticks found it held at 49, 55 and 70 of the 126 ticks between
  03:00 and 23:59 on 10-18, 10-19 and 10-20 (39%, 44%, 56%), and at 47 of 84 on 10-21 between 03:00 and 16:59 (56%).
  At the :50 tick it was held 11 of 21, 9 of 21, 11 of 21 and 6 of 14 times (segments_hourly.log).  So about half
  the hourly runs get the lock.
- Lifecycle on the box (sync_rv4raw.sh, pmb_stage3.py): the raw sync never uploads a full pmb chunk (only its
  manifest and reference pair; the full chunk only as the 36 h fallback).  The stage-3 prune deletes the full pmb
  chunk (gz and manifest) after its day's seal; the reference pair stays for 24 h more.  The daily 00:35 sync deletes
  a dev chunk once it is older than 24 h and its day's seal is on Drive md5-equal, so day D's dev chunks leave at
  D+2 00:35.  A compacted chunk can thus be rebuilt on the box for about a day; after that the backfill rebuilds it
  from Drive's reference pair and witnesses.
Deviations from the plan text, for the review:
- D1 A deferral is a counter plus the last time and reason in each pending record, not one appended line per run.
- D2 service_check does not yet report failing, conflict, mismatch, gone or open discovery records.
  mindex/.status/ledger.json lists them now.  The service_check change is planned with the union producer's
  install, which adds its own ledger to service_check (accepted at #166 Q2).
- D3 Cost.  The plan estimated about 40 s of CPU per hour.  The box shows 5 pm and 5 pmb chunks per hour.  A full
  read costs 5.0-7.3 s of CPU per pm chunk; the probe measured 2 real pm chunks in 20.2 s wall and 10.0 s CPU at
  half a core.  A rebuild costs more: 2 real compacted pmb chunks (3 witnesses each) took 29.7 and 34.1 s wall,
  14.8 and 17.0 s CPU, 51 and 72 MB peak.  The ledger over 346 chunks took 0.34 s CPU and 20 MB.  New pmb chunks
  are normally read from their full gz (the prune runs only after the day's seal), so the steady state is about
  50-75 s of CPU per hour; the catch-up (about 245 pm, 100 full pmb and 140 compacted pmb chunks) is about 70 min of
  CPU, roughly 10 runs that get the lock.

**H1 step 1 update: the m-index throughput (for QMS #168).**  Installed #166r2 on 2026-10-21 18:12 UTC.  From then
until 2026-10-22 14:47, 6 of the 19 runs got the heavy lock (32%); each wrote 27-45 chunks before its 840 s budget
(about 45 at half a core), 248 in 21 h, about 12 per hour against the 10 the box makes.  Every run from 07:47 to 14:47
was deferred: in busy hours the worker holds the lock at :47.  140 chunks became `gone` before they were indexed (67
of S's 10-20 pm chunks, 73 compacted pmb chunks of 10-20) and wait for the backfill.  The update changes only the
runner and the crontab line (chunk_mindex.py unchanged):
- the batch scope gets CPUQuota 100% instead of 50%.  It runs only while its process holds the heavy lock, so the
  worker's G10 (one core, #162) cannot run at the same time; the recorders keep CPUWeight 1000 (#163).  The
  bookkeeping steps stay at 50%;
- MAX 120 instead of 60 (the 840 s budget still bounds a batch);
- cron 17,47 instead of 47: two tries an hour, each still flock -n with a deferral when busy (R4).
Installer install_mindex_r2.sh (pinned old and new runner; holds the m-index runner lock, so no run is in progress;
the runner and the crontab backed up and restored on any failure) and test_install_mindex_r2.sh (7 cases on the box);
test_chunk_mindex_hourly.sh R1-R9 (R9: the quotas) and test_chunk_mindex_scope.sh pass on the box with the new runner.
**#168: APPROVE, no required changes** (Astra, header-verified, commit 6a14115).  Framing note: the higher
throughput is not shown yet (both cron times can stay contended); the 140 `gone` chunks still need the backfill.
INSTALLED 2026-10-22 14:57 UTC (records /home/ubuntu/rv4prod_records/install_mindex_r2): the runner 5318121d, cron
17,47; chunk_mindex.py unchanged (85210c36).  To watch: lock acquisitions per day and the pending backlog.

**H1 step 4 design: the backfill from Drive (for QMS #169, design review before building; plan r5 section 4).**
Facts (box, 2026-10-22):
- This boot started at 1792238189 (/proc/stat btime, 10-17 11:56:29 UTC).
- The local seals (/var/lib/rv4_seal/<ns>/<day>.json, 10-15..10-21) list, for this boot's sessions (session id epoch
  >= btime), 933 pm (dev) and pmb (second) chunks without an m-index entry: dev 51/110/144/66/89 and second
  51/110/144/72/96 on 10-17..10-21.  The second seal of 10-18 is `incomplete` (the recovered artefact).  Some of
  10-21's are still on the box for the hourly job.
- Each seal entry gives the chunk's gz, gz_bytes, gz_sha256, raw_sha256, raw_lines and ordinals.
- Drive holds a dev chunk's gz and manifest, and a pmb chunk's source manifest and reference pair (never its full
  gz).  A 26.8 MB chunk took 6-9 s to copy with rclone, 0.2 s CPU, 64 MB RSS.
Proposal: no separate job.  The m-index ledger and batch take the backfill over, so it gets the same records,
attempts, settle, heavy lock, quotas and cutoff (#166r2, #168).
- D1 Inventory: `ledger` also reads every local seal.  Each sealed chunk of a stream it indexes (pm of dev, pmb of
  second) in a session of this boot (session id epoch >= btime) becomes a record, if it has none, with the seal
  entry's identity.  This attribution only chooses what to index; it never admits data (the producer's
  session_boot rule decides admission).  A seal that does not parse is an open discovery record.  A seal entry that
  names another gz_sha256 than an existing record is a conflict.
- D2 A record not on the box is `gone`, as now.  The batch takes pending records first (oldest first), then `gone`
  ones (oldest first) with Drive as the source, within the same budget:
  - dev pm: rclone copyto the gz and the manifest into OUT/.scratch/<attempt>/, with --max-transfer bounded by the
    recorded bytes.  Both must equal the record's identity (bytes, sha256, and the manifest's identity fields); then
    the full read (index_one, source "drive").
  - pmb: the reference manifest and body from Drive; every witness gz from Drive into a small witness cache (at most
    6 dev chunks, oldest evicted; each verified against the witness record's bytes and sha256); then the verified
    rebuild (index_rebuild, source "drive").  A dev chunk downloaded for its own entry stays in the cache as a
    witness, since pmb chunks follow their witnesses in hour order.
  - The scratch and the cache are removed at the end of every batch; free disk must be >= 6.5 GB before each
    download (the worker's floor).
- D3 Outcomes: as for box reads, plus `missing` (a new terminal state, listed in needs_attention): neither the box
  nor Drive has the file.  An rclone failure is an attempt failure (K_FAIL, backoff).  settle also applies outcomes to
  `gone` records (today it changes only pending ones).
- Cost: about 15 s of wall time per pm chunk (download plus read at one core), about 20 s per pmb chunk; the 933 are
  about 4.5 h of batch time, some 20 batches that get the lock, so 1-2 days at two tries an hour.
- Ordering with the planned move of old raw days from Drive to S3 (operator, 2026-10-22): no day leaves Drive before
  its chunks have entries or are `missing`; the move tool checks the ledger.
Questions (#169): Q1 integrate into the m-index (recommended) or a separate one-time job?  Q2 is the boot attribution
by session id epoch >= btime acceptable for choosing what to index?  Q3 the new state `missing`?  Q4 anything in D1-D3
that could admit a wrong entry or lose a chunk without a record?
**#169: APPROVE WITH CHANGES** (Astra, header-verified).  Q1 integrate; Q2 the epoch filter is a work-selection
heuristic, not boot attribution and not a complete candidate inventory (my "attribution" was wrong); Q3 `missing` only
with positive, recorded absence, never a reason to delete; Q4 R1-R3.  Design r1 (what is built):
- r1-R1 (disk and subprocesses):
  - Scratch OUT/.scratch/<attempt>/ holds every downloaded file (bodies, manifests, partials) and the witness cache.
    It is bounded by SCRATCH_MAX_B = 400 MB in all.
  - A transfer is admitted only if free disk minus its maximum size (recorded bytes, or 1 MiB for a manifest of
    unknown size) stays >= 6.5 GB, and the scratch plus it stays <= SCRATCH_MAX_B.  rclone gets --max-transfer equal
    to that maximum.
  - At the start of every `run` (the heavy lock already held, so no other batch lives) every leftover scratch
    directory is removed.
  - rclone is a child of the batch process inside the capped scope.  It inherits the heavy-lock descriptor
    (pass_fds), so the lock is held until the last download process is gone, even if the Python parent dies.
- r1-R2 (seal discovery and identity):
  - Every seal file is validated: day and namespace against its name, sessions, and every chunk entry (stream,
    hour within the day, part, gz name from session/stream/hour/part, sizes and counts as integers, sha256s,
    ordinals).
  - A seal or entry that fails is an open discovery record, never dropped.  So is an expected seal that is absent
    or unreadable: every day from the boot day to yesterday, both namespaces.
  - A seal entry is compared on every identity field (gz, gz_bytes, gz_sha256, raw_sha256, raw_lines, ordinals)
    with the box's manifest and any existing record; a difference is a conflict, plus a discovery record.
  - Records keep the seal's provenance: path, sha256, day, status.  An incomplete seal's valid entries are indexed
    with that status kept; neither it nor the filtered inventory says a day is complete.
- r1-R3 (absence): `missing` only when an rclone listing of the remote directory succeeded and did not contain the
  needed object (the chunk's gz or manifest; for pmb the reference manifest or body, or a witness on neither the box
  nor Drive).  The record keeps the absent objects, the remote paths, the listing time and the attempt.  Every rclone
  error, timeout or authorization failure is an attempt failure (K_FAIL, backoff).  Moving raw days off Drive (the
  S3 work) is a separate design: it needs independently verified S3 copies of every original, reference body,
  manifest and cross-day witness, and fails closed on any day without full ledger coverage or with open discovery or
  conflict records.  An m-index entry is not raw data.

**H1 step 4 build: the backfill (for QMS #170 code review; design #169 r1).**  chunk_mindex.py and the runner change;
the crontab does not.  Installer install_mindex_r3.sh (both files pinned old and new; the runner lock held; backups and
a verified restore).
- Seals (r1-R2): seal_inventory() and seal_identity() validate every seal and every entry of an indexed stream, and
  record an absent expected seal.  Findings are discovery records (session_dir "seals") that resolve only when the
  seal validates (or when the seal inventory ran and the finding is gone).  identity_diff() compares gz, gz_bytes,
  gz_sha256, raw_sha256, raw_lines, and the ordinals where both listings have them.  A seal that disagrees with the
  box's manifest is a conflict plus a discovery record.  Records keep `seal` (path, sha256, day, status,
  session_status), and the seal fills the ordinals a reference manifest lacks.
- Drive (r1-R1, r1-R3):
  - `run --drive` builds Rclone(remote, the lock descriptor).  Every rclone child gets pass_fds = (lock,) and a
    timeout.
  - ls() returns None only for exit 3 with "directory not found"; any other failure raises TransportError (an
    attempt failure).  fetch() passes --max-transfer = the maximum size; exit 8 (cut) or any failure is a
    TransportError.
  - Scratch is bounded by SCRATCH_MAX_B (400 MB) and RESERVE_B (6.5 GB); it is removed at the start of every `run`
    (under the lock) and at the end of every batch.  The witness cache keeps at most 6 dev chunks.
  - `missing` comes only from a successful listing that lacks a needed object; its paths and the listing time go
    into the record.
  - settle applies outcomes to `gone` records; `deferred` (disk) is neither a failure nor a change.
- The #166r2 non-blocking note is applied: a finding's reason, kind, name, claimed and path are refreshed whenever
  they change.
Tests: test_chunk_mindex.py 39 and test_chunk_mindex_backfill.py 15 (seals, Drive, absence, transport failures,
disk deferral, scratch, a compacted chunk rebuilt from Drive with its witness from the cache, rclone's arguments and
exit codes) pass on the workstation.  On the box: test_chunk_mindex_hourly.sh R1-R9, test_chunk_mindex_scope.sh S1-S4
(S4: a child given the lock descriptor holds the lock after its parent is SIGKILLed) and test_install_mindex_r3.sh A-G
all pass.
Real-data probe (box, scratch output, an empty raw root so that every sealed chunk is `gone`, half a core, no heavy
lock):
- ledger over the real seals: 1181 sealed chunks of this boot, no discovery finding, 7.3 s wall, 25 MB;
- run --max 8 from Drive: 5 pm read from their gz and 3 pmb rebuilt (witnesses from the cache), all `ok`, with seal
  ordinals; 269 s wall, 86 s CPU, 70 MB peak; the scratch removed.
**#170: REVISE** (Astra, header-verified; r1-R1 not fully met: an unvalidated reference manifest could steer
downloads outside the scratch or past its accounting; r1-R2 not fully met: contradictory duplicate seal claims
overwrote each other silently, and seal-versus-record conflicts lacked discovery records and provenance; r1-R3 not met:
I treated rclone exit 3 as absence, a deviation from #169, and cached listings were restamped).  The r1 build:
- R1: ref_schema() validates a reference manifest from Drive before any dependent listing, download or cache change:
  - the source block equals the record (namespace, session directory, gz, sizes, sha256s, raw_lines);
  - ref: name = <stem>.ref.gz, bytes a non-negative integer, sha256;
  - witnesses: namespace dev, a session_<id> directory, a pm_<id>_<hour>_<part>.jsonl.gz name, gz_bytes a
    non-negative integer, gz_sha256; a dictionary is present.
  A failure is a durable mismatch with a failure record, never missing.  Scratch.get() takes only a non-negative
  integer size and a plain relative path that resolves inside the scratch, eviction included, and refuses before
  any transfer.  Admission still bounds every transfer by its maximum size; rclone's --max-transfer stops a larger
  object (exit 8, no file left: measured on the box 2026-10-22).
- R2:
  - cmd_ledger compares every claim of a chunk (the box's manifest and every seal entry, duplicates included)
    before one is used.  Any difference makes the record a conflict that keeps conflicting_claims (each with its
    source and provenance) and writes one discovery record per seal claim.
  - A listing that differs from an existing record is a conflict too, with a discovery record (the seal's, or the
    box manifest's).
- R3: every non-zero rclone exit is a TransportError.  An absent directory counts only when a successful listing of
  its parent lacks it (evidence: the listed parent, its observation time, directory_absent).  Listings are cached
  per batch together with their own observation time; each absent object's evidence names its listing, never
  restamped.
Tests: 77 on the workstation (the backfill file now 38: malformed reference manifests of 8 kinds with no transfer
after the manifest, unsafe scratch paths and sizes, contradictory duplicates in both orders, seal vs record, box vs
seal provenance, parent-listing absence, a failing parent listing, cached evidence).  On the box: the hourly and scope
harnesses pass.  The scope harness's S1 now finds its own scope through /proc/self/cgroup: once it had picked the
production batch running at the time (a harness fault only; production was only read).  Real rclone: a non-existent
directory raises TransportError; the dev parent listing returns 7 session directories (S's included); 3 more Drive
chunks read and verified.  The #168 update shows in production: the 15:17 run wrote 70 chunks in one batch (about 45
before).
**#170r1: REVISE** (R1 and R3 closed; R2 not: every claim was compared only with the first, and identity_diff ignores
an ordinal that one side lacks, so a box listing from a reference manifest (no ordinals) let two seal claims with
contradictory ordinals pass, and the first one's would have been published; my "every claim compared" was false).
The r2 build:
- claims_conflict() compares all listings of a chunk at once: every IDENT field across all of them, and each ordinal
  across those that know it.  An unknown ordinal never masks two known ones that differ.
- cmd_ledger gathers, per chunk, the box's listing and every seal claim, and treats the existing record as one more
  claim (its comparison runs against the original listings, not a merged one).  A conflict keeps all of them, the
  record's included (the #170r1 non-blocking note), with one discovery record per listing (claim_findings: each seal
  claim, the box's manifest or reference manifest).
- When nothing conflicts, the known ordinals fill a listing that lacks them.
Tests: 81 on the workstation, new:
- a box reference without ordinals plus two seal claims with contradictory ordinals, in both orders: a conflict
  with box, seal and seal claims, three discovery records, nothing published;
- an existing record without ordinals, then those claims: a conflict that keeps the record's claim too;
- agreeing seal ordinals fill the box listing.
Real data (box, scratch output, the real raw tree and seals): 1327 records (409 pending, 918 gone), no conflict, one
excluded discovery record (the recovered artefact), nothing in needs_attention; 8.3 s wall, 27 MB.
**#170r2: APPROVE, no required changes** (Astra, header-verified, commit 2ef2452; R1-R3 closed).  Non-blocking note:
when listings already conflict, the record's claim is kept but its fields are not compared, so record-only
differences are not added to the conflict's field list (publication is blocked anyway).  INSTALLED 2026-10-22 15:40
UTC with install_mindex_r3.sh (records /home/ubuntu/rv4prod_records/install_mindex_r3): chunk_mindex.py 63248fc8, the
runner 7a55b470, cron unchanged (17,47).

**H1 step 5: the union producer, implementation choices (for QMS #171, a design check before building; the plan is
r0-r5 as approved, with r5's monotonic discovery replacing r3/r4's wall rules).**  union_windows.py writes, per hour H
of S with a segments result, one versioned record per window W and leg L (UP, DN; the asset from the segments
result), like trades_tape_main.
- C1 Inputs per (W, L):
  - the segments result (m0, m1, slug, the leg's asset) and its segments file: the leg's loss brackets [onset, end)
    of the feed PM:<slug>, from the records with loss_onset_lower, as trades_tape_main's unknown_ns uses them;
  - coverage_dev and coverage_second of every hour touched by the context;
  - the session_boot day files of the boot (session_boot.attribute(), the reviewed consumer rule; a conflict or an
    EvidenceError is `invalid`);
  - the session manifests (spans);
  - the m-index entries and records (chunk selection);
  - the raw chunks.
- C2 Epoch intervals (H1 "Epoch intervals"), assembled per (session, feed, epoch) across the hours' coverage files:
  - start = the epoch's open_m, from the hour that holds its open record, looked for back to 3 hours before m0's
    hour;
  - end = its term_m (first close or error), from the first hour that holds one, else last_env_m of the latest
    covered hour that holds the epoch;
  - every hour needed for this must exist with the session's status ok (input_incomplete or absent -> `unknown`).
    An epoch without a found open is `unknown`, never assumed open.
  - main gaps(L) = [m0, m1) minus S's PM:<slug> epochs, plus L's loss brackets; backup gaps = [m0, m1) minus the
    union of the attributed backup sessions' PMB:<slug> epochs.  covered iff their intersection is empty; both lists
    and the residue are recorded.
- C3 Discovery and reading (r5):
  - Candidates are every session directory of dev and second on the box and every session in any local seal.  Spans
    come from the local session manifest: [anchor_mono_ns, the closed sink's stop monotonic, only when
    final_sink_status is present and clean], else [anchor, +inf).  A missing manifest is `unknown` for a window whose
    context the session could reach.
  - A span that intersects the context must be attributed to S's boot (main: S only; backup: every such second
    session), else `unknown`.  Two attributed backup sessions whose spans overlap inside the context are `invalid`.
  - Chunks are selected by m-index [min_m, max_m] against the context.  A chunk of an intersecting session with no
    entry, or a record that is not `written`, is `unknown`.  The reads are the verified reads of the m-index
    (index_one / index_rebuild semantics: full gz, else the rebuild; a demonstrated mismatch is `invalid`).
- C4 Context and extension:
  - The initial context is [m0 - DELTA - X, m1 + DELTA + X] with X = 60 s.
  - Every identity (canonical JSON) with an occurrence in [m0 - DELTA, m1 + DELTA] must have its segment closed: on
    each side, a reset gap (> DELTA, no occurrence of X in either source) that lies inside the read context, with
    both sources' chunk selections complete there, or the identity's first or last occurrence in U, which needs the
    context to reach the session span's end.
  - If one is not closed, X doubles (60, 120, 240, 480, 600 s), and chunks and sessions are re-selected.  A segment
    still open at X = 600 s is `not_eligible` ("segment longer than 600 s").
- C5 Seals: the producer records the inventory (session, stream, hour, part, gz_sha256 or reference manifest sha256)
  and its digest, and `seal_pending` while a touched day's seal is absent.  The seal check (bidirectional equality,
  boundary accounting) is the label's admission step, not the producer's.
- C6 Runner: union_windows_hourly.sh, the m-index runner's pattern:
  - a per-hour ledger with pending/written/not_ready/deferred_input/failed/failing, attempts and outcomes;
  - the batch process holds the heavy lock on its own descriptor; capped scope 300 MiB, half a core, RuntimeMaxSec
    900, the 23:58 cutoff; cron 27,57 (between the m-index's 17 and 47);
  - versioned atomic publication union_<S>_<H>_v<k>.json with a dependency digest (segments result sha256, coverage
    and session_boot file sha256s, the inventory digest, DELTA, the matching version); a changed digest is
    recomputed.
  - An hour is ready when H+1's coverage files of both namespaces exist and H's m-index records of the selected
    chunks are written.
Questions (#171): Q1 per (W, L) with the leg's own loss brackets, as trades_tape_main?  Q2 the epoch assembly (back to
3 hours; no open found -> `unknown`)?  Q3 the extension schedule up to 600 s?  Q4 spans from the local session
manifests, a missing one `unknown`?  Q5 the seal check at admission only, `seal_pending` recorded by the producer?
Q6 the runner as described?
**#171: APPROVE WITH CHANGES** (Astra, header-verified).  Q1, Q2, Q4, Q5 approved; Q3 and Q6 with changes:
- R1: closure needs the first/last occurrence in all of U with complete verified evidence; a span endpoint, an open
  session's tail or inter-session absence never closes a segment.
- R2: measure a segment's actual receipt span; reaching X = 600 s is not a demonstrated overlong segment, and
  missing evidence stays `unknown`.
- R3: bind and freshness-check every input consulted: the loss file, session manifests, index entries and record
  states, discovery and input-presence sets.
- R4: an index entry is used only with status ok and verified against its source identity; a written record can
  carry an invalid entry; validate the whole extended context.

**Open design question found while building (for QMS #172): chunks the producer has not seen.**  Selection by the
m-index excludes a chunk only by its own verified [min_m, max_m].  An open main session S keeps writing chunks, and at
any run some of its latest chunks are not indexed yet, and its open .part file is no chunk at all.  The recorder
gives no recorded bound between an envelope's m and its write position:
- put() stamps m just before taking the ordinal, but a receive callback passes its own m (recv_mono_ns, stamped at
  frame receipt in the websocket thread; recorder_v4_proposed.py lines 552, 564, 388);
- the sink's max_queue_age_s measures dequeue minus enqueue time, not age relative to m (raw_capture.py lines 237,
  444).
Taken strictly, any later or unindexed chunk could hold an occurrence inside a closed context, so no window of an
open session could close (R1).  The data (box, 2026-10-23): over 982 consecutive-chunk boundaries (994 chunks) of 12 sessions
(2 dev, 10 second; all `ok` m-index entries), no chunk's min_m lies below the running maximum m of the chunks before
it.  The smallest margin is +0.026 to +0.082 ms per session, so every chunk begins after its predecessor ended.
Options:
- (C) Chunk-order monotonicity as checked, versioned evidence: M1 every chunk entry's min_m >= the running max_m of
  its session's earlier chunks - L, with L = 1 s.
  - The m-index checks M1 for every chunk as it indexes it, and records the margin.
  - The producer excludes a session's later chunks (indexed or not, the open .part included) once an indexed chunk
    has max_m - L > ctx_hi, and its earlier chunks once an indexed chunk has min_m + L < ctx_lo.  Only the session's
    chunks between those two are read, all of them indexed and verified.
  - The record binds the M1 evidence (the margins of the chunks used) and states the assumption for the chunks not
    yet indexed.
  - A violation found later (a chunk with min_m < the running max - L) marks every record whose context the chunk
    reaches stale and invalid, and the label and reader refuse them; the producer recomputes.
  - This is detected continuously, not fail-safe: a study could read a window before a violating chunk is indexed
    (the index lags hours).
- (B) A recorder-side bound (rev 8): the sink records each chunk's enqueue monotonic range, and flags (in the
  manifest, with ordinals) every envelope whose m is more than MAX_LAG before its enqueue time.  Non-flagged
  envelopes then provably satisfy m >= enqueue - MAX_LAG.  This needs a reviewed recorder upgrade and a planned,
  staggered restart of both recorders.
Question (#172): is (C) acceptable under the stopping rule, with the monitoring and invalidation as described, or is
(B) required before union windows are admitted?
**#172: REVISE (B required for the open-session path)** (Astra, header-verified).
- C cannot admit open-session windows: an unseen delayed receipt could change the matching, the receipt time or the
  completeness before the retrospective invalidation (R1).
- B as written is not enough either: an arbitrarily delayed flagged envelope is the same counterexample.  An
  open-session path needs a durable receipt-completeness frontier: pending callbacks, queues, open parts, and loss
  or lag exceptions (R2).  The two exclusion directions need different bounds (R3).
- Framing correction: fully inventoried, closed and verified sessions need no recorder upgrade.
Decision for the build (C3' replaces C3/C4's selection for now): the producer certifies a window only from closed,
complete evidence.
- Every session whose span reaches the context (S, and every second session) must be:
  - closed with a clean final sink (final_sink_status: state closed, every stream's accounting closes with in == out,
    no dropped, unwritten, rejected_after_close or failure, pending 0; the stop bound comes from clocks_at_stop);
  - complete for every UTC day it covers: each day's seal of its namespace lists the session `complete`, the seal's
    adjacency and end checks included, so its seal-listed chunks of the stream are all of its chunks;
  - fully indexed: every such chunk's m-index record is `written` with an entry of status ok that verifies against
    the seal identity (#171 R4).
- Exclusion and selection then use each chunk's verified [min_m, max_m]; nothing is assumed about unseen data.
- A window whose context reaches an open session, a session with a pending or incomplete day seal, or a chunk not
  yet indexed is `unknown` with that reason ("session open", "seal pending", ...).  The producer recomputes it when
  the input changes.
- Cost: union windows of the running main session wait until its next planned restart; those of 10-17..10-22 (S1 =
  1792238196_b6ad44f2, closed cleanly 10-22 06:34) can be produced once their backfill is indexed.  A recorder-side
  frontier (B with R2-R3) stays a later option, not part of this build.
  Correction (found while building): S1's final SINK is clean, but its manifest says `clean: false`: at the stop
  (the needrestart restart, 10-22 06:34:12) the Binance-trade producer did not stop within the shutdown budget
  ("producers_stopped": {"stop BIN_TRADE": false}, journal), so the recorder exited 3.  The sink accounting closes
  for every stream (pm 153,545,897 in = out), nothing dropped, unwritten or rejected after close.

**H1 step 5 build (union_windows.py, union_windows_hourly.sh; for QMS #173 code review).**  Built to C1-C6 with
#171 R1-R4 and the #172 decision.  Choices made against the box's real files while building:
- K1 Final sink, not the manifest's `clean` flag (#172's wording): a session is closed when final_sink_status is
  state closed with every stream's accounting closing (in == out), nothing dropped, unwritten, rejected after close
  or failed, pending/qsize/inflight 0 and an integer ordinal; its stop is the earliest monotonic reading of
  clocks_at_stop.  The flag is recorded beside it (main_session.manifest_clean).  It also covers producer stops, which
  say nothing about the PM sink's completeness.  QUESTION Q1 below.
- K2 Wall time first.  A session's monotonic span is comparable only within its boot, and a pre-reboot session's
  span overlaps today's numbers (second/session_1792221447: mono 9.9e9..1.66e13, inside S1's span).  Backup
  candidates are first set aside when their wall time [id time, stopped_wall or bound] is disjoint from the window's
  [window_ts - 2,450 s, window end + 2,450 s] (the largest context, 650 s, plus 1,800 s slack); only the rest are
  compared by monotonic span and attribution.
- K3 Sessions that ended without a final status.  The boot-time aux session 1792238195_ae2b052e was OOM-killed
  10-18 14:33 (the known aux OOM, fixed since); it has no final status and predates session_boot, so under C3 it
  "reaches" every later window and blocks all of them as unattributed.  Bound used: raw_capture's NamespaceLock is an
  exclusive flock held for the writer's lifetime ("one live writer per namespace", B2), and a session directory is
  created only after taking it; so a session without a final status that has a later session in its namespace had
  lost its writer before that session began (here 1792334019_a7051447, whose manifest records recovering the dead
  session's spools).  Its data lies before the later session's id time + 300 s (the id is taken just before the
  lock).  Such a session is `ended`: irrelevant when outside the window's wall range, else `unknown`.  With no later
  session it is open.
- K4 The text "PONG" message: the venue's reply to the recorder's text heartbeat PING arrives as an ordinary text
  message (make_v4.py, analyse_capture.py); it is skipped.  Every other payload of a wanted feed must parse (else
  `invalid`).  On hour 2026102205, 189 PONGs in one chunk and no other non-JSON payload.
- K5 No included backup session: closure needs backup absence inside one included backup session (#171 R1), so a
  window with a trade and no backup of S's boot is `unknown`, never main-only covered.
- K6 Binding (#171 R3): files by sha256 (segments result and file, seals, session manifests, coverage files of
  H-3..H+1 of every session used, m-index entries); m-index records by their state (they are rewritten as attempts
  accrue); session_boot by the evidence line (file, offset, sha256, boot) of each session consulted plus a digest of
  the conflicts list (the day files grow by heartbeats).  The dependency digest covers these and the tool's sha256;
  publication is union_<S>_<H>_v<k>.json, a new version only on a changed digest.
- K7 Context steps 60, 120, 240, 480, 640 s; a segment whose READ occurrences span more than 600 s is not_eligible
  (#171 R2); one still open at 640 s is `unknown`.
- K8 Runner (C6 simplified): no separate per-hour ledger; each result has an attempt record.  A result whose every
  leg is decided (no `unknown`) by this tool version is settled and skipped.  Due rules: blocked before any chunk
  read (open session, pending seal or index): every run; read and unchanged: 6 h, doubling, at most 7 days; read and
  changed: 1 h; raised: 1 h doubling; a `started` marker written before each result backs off a run killed inside it
  (so a result that always gets killed cannot starve the others).  At most 3 results that read chunks per run; none
  started within 450 s of the deadline (one hour measured 241-346 s).  Scope as C6: 300 MiB, half a core, RuntimeMaxSec 900, cutoff 23:58, cron
  27,57, the heavy lock held by the Python process (busy: exit 75, deferred); a killed run's scratch is removed under
  the lock.
- Real data (probe with the index requirement relaxed to the chunks indexed so far, probe code only): hour
  2026102205 of S1 with backup 1792626724_cfd5bc45, 5 main chunks (box gz) and 5 backup chunks (box rebuild), 241 s
  at half a core: all 8 legs `covered`, every trade a pair (98 to 560 per leg), no single.  Window 1792645200 shows
  the union's use: main has 7 gaps of about 0.15 s (1.16 s in all; the main tape alone is not covered there), the
  backup covers each.  Hour 2026102204 (same sessions), 346 s, peak RSS 74 MiB under the 300 MiB cap: all 8 legs
  `covered`; window 1792643400 has 2 backup-only notifications (UP) and 1 main-only (DN) beside 120 and 231 pairs,
  with a 0.68 s main gap and a 0.39 s backup gap that do not meet.
- Status: S1 has 197 pm chunks `gone` awaiting the Drive backfill, so all S1 windows are `unknown` (index pending)
  until it completes; S2 windows are `unknown` (session open) until the next planned restart.
Questions (#173): Q1 K1 (sink cleanliness, the flag recorded) acceptable, or must manifest `clean` be true?  Q2 K3's
successor bound from the namespace lock?  Q3 K2's wall pre-filter and slack?  Q4 K8's runner in place of C6's ledger?
**#173: REVISE** (Astra, header-verified, commit 3b50b93).  Q1 K1 accepted (#172 requires a clean final sink, not
`clean: true`; S1 must not be called a clean shutdown -- its producers did not all stop in time).  Q2 K3's numerical
bound rejected (R3: the lock serializes writers; it does not bound the time from a pre-lock id to the acquisition).
Q3 the wall pre-filter rejected (R2: slack is not an evidenced clock-error bound).  R1: monotonic exclusion before
attribution.  Q4 attempt records accepted, but R4: settled() skipped revalidating the dependencies; R5: publication
compared only the dependency digest, so a changed read outcome could be discarded.  Framing: the relaxed-index probe
shows feasibility, not #172 compliance; the harness stubs systemd, so real cgroup enforcement is not shown by it.

**H1 step 5 r1 (for QMS #173r1; answers R1-R5).**  No wall time anywhere.
- R2/R3 Each listed backup session P gets a span on its OWN monotonic clock:
  - from its anchor_mono_ns: run() takes it after the constructor created the RawSink (which took the namespace
    lock) and before any feed starts, and every pmb envelope's m is stamped at frame receipt by a started feed
    (recorder_v4_proposed.py run() lines 1675-1676; RawSink in __init__ line 1619; rv4_aux.py lines 176-177);
  - to its stop: the earliest clocks_at_stop reading, taken in _raw_shutdown after raw.close() returned, so after
    every write;
  - without a final status: to the first anchor_mono_ns, after its own, of a second session attributed by
    session_boot to S's boot (R3's "upper bound taken after the successor's acquisition"; ordering by monotonic
    readings, never by session ids).  Argument: if P is of S's boot, its writer and that session's writer hold one
    namespace lock in one boot, so their lifetimes are disjoint; P's anchor is earlier, so P's writer had ended
    before the other took the lock, which precedes its anchor.  Without such an anchor P is unbounded.
- R1 (QUESTION Q1 below) A span wholly before or after the context sets P aside, attributed or not.  Case analysis:
  if P is of S's boot, its readings are on S's clock and it holds nothing in the context; if it is not, it is no part
  of S's boot's union (H1: U is S's boot's sessions only) and its data cannot enter or be missing from it.  Either way
  no occurrence of U lies in P inside the context, without attribution and without comparing clocks of two boots.  A
  session attributed to another boot is excluded; one whose span may reach the context needs attribution to S's
  boot and complete evidence, else `unknown`.  The record lists per leg the counts set aside (after, before by stop)
  and every session bounded by a later anchor, with that anchor's session.
- On the box (14 second sessions): 1792079054 and 1792085939 (the 09-15 boot; anchors 2.59e15 and 2.60e15 ns, above
  every reading of this boot so far) are after; 1792221447 (stop 1.66e13) is before for every context after this
  boot's first 4.6 h; the 10-18 OOM-killed 1792238195 (no final status) is bounded by the anchor of 1792356012
  (1.178e14, 10-18 20:41, the first second session session_boot attributes); 1792334019 (unattributed, closed,
  stop 1.178e14) is before after that.  So S1's windows up to about 10-18 20:41 stay `unknown`; later ones can be
  certified.  Probe (index relaxed, probe code only): hour 2026102205 as before, all 8 legs `covered`, with 4 sessions
  after, 8 before by stop and 1792238195 before by the anchor of 1792356012 (+ the included 1792626724 = 14); hour
  2026101812, all 8 legs `unknown` ("second/session_1792238195_ae2b052e may reach the context and is not attributed
  to a boot"), 0.3 s, no read.
- R4 A result is skipped only when this tool version decided it (at least one leg, none `unknown`) AND every bound
  input revalidates: file:/bytes: by sha256 (the run's cache re-reads a file whose size or mtime changed),
  mindex_record: by state, session_boot: by the evidence line and the conflicts digest, unavailable: by the box
  presence, listing: by containment.  The listing may grow without invalidating: a session created after the
  listing has its anchor after it, and the producer lists only after S's end-day seal exists, so after every context
  of S (if the new session is of S's boot it holds nothing there; if not, it is no part of U).  A session that left
  the listing invalidates.  A result whose inputs changed is due at once, whatever its backoff; an unreadable prior
  output is reported, recomputed and superseded, and the run goes on.
- R5 Publication: a new version when the dependency digest OR the result digest changes (sha256 of the session,
  hour, main session evidence, windows with every state, reason, count and gap, and the read outcomes; not the time).
  A failed read is recorded in reads with its error and bound: an unavailable chunk by the box presence of its gz and
  reference manifest, a mismatch by the sha256 of the box files involved, so a repair revalidates as changed.
- Tests: 45 (#173's validations as cases: spans before and after, an unattributed reaching span, a same-boot backup
  whose wall times are far from W, the next-anchor bound, no later anchor, a later anchor with an older id, a late
  anchor; coverage change, appended conflicting boot evidence, an empty then populated result, an unreadable prior
  output with a second result, a new and a lost session; a restored chunk, a detected mismatch).  155 with the
  m-index and session_boot suites; harness U1-U7 ALL PASS on the box.
Question (#173r1): Q1 Is R1's case-analysis exclusion (a span on the session's own clock that misses the context,
attributed or not) acceptable?  With R1 read as "unknown unless attributed", the five second sessions that
predate session_boot would make every window of every session `unknown`, permanently.
**#173r1: REVISE** (Astra, header-verified, commit 325f71f).  R1, R2, R3, R5 closed; Q1 yes (the case analysis is
sound; #173's attribution prerequisite was stronger than needed; it accepts the exclusion proof, not attribution).
R4 open: (R4a) a session first seen in a later listing is not proof of a later creation -- a restored historical
directory or a newly available seal can add an old candidate; (R4b) a failed rebuild bound only the gz and the
reference manifest, not the reference body or the witnesses, so their repair left a stale `invalid` settled; a
mismatch in a Drive copy has no local identity to revalidate.  My "a newly listed session was created later" was
wrong.

**H1 step 5 r2 (for QMS #173r2; answers R4a, R4b).**
- R4a A listing that gained sessions revalidates only if every added session is provably irrelevant to every leg's
  context in the result, by the selection's own rules: attributed to another boot, or its own-clock span (anchor to
  stop, else to the first later anchor of S's boot) misses every context.  Anything else (no manifest, a span that
  may reach, no context to test against) recomputes.  A lost session still recomputes.
- R4b A Mismatch carries every file its read used: the gz; or the reference manifest, its body and every witness.
  Each box file among them is bound by sha256 (bytes:), so its repair revalidates as changed.  A file outside the box
  (a Drive copy in the scratch) binds retry:<chunk> instead: retry keys never count as changed, and a result with one
  is never settled, so it is recomputed on the backoff (1 h after a changed result, then 6 h doubling, at most 7 d).
- Tests 49 (new: a restored historical session that may reach the context, a newly available seal naming a session
  without a manifest, a repaired reference body with the body and witness bound, a Drive-copy mismatch kept on the
  retry path); 159 with the m-index and session_boot suites; harness U1-U7 ALL PASS on the box.
**#173r2: APPROVE, no required changes** (Astra, header-verified, commit 4958d25; R4a and R4b closed).  Non-blocking
notes, for the next reviewed change: the sessions_listed docstring still states the rejected creation-time argument;
a dedicated witness-only repair test.  Framing: the harness stubs systemd (wrapper behaviour, not cgroup enforcement);
the remote retry is a capped backoff, not a completion guarantee.  Installer: install_union.sh (the install_mindex.sh
pattern; adds the session_boot.py link to the installed reviewed copy at /usr/local/lib/rv4prod, pinned
e3be343b, and the cron line 27,57); harness test_install_union.sh A-I ALL PASS on the box.
**H1 step 5 INSTALLED 2026-10-23 08:51 UTC** (#173 REVISE -> #173r1 REVISE -> #173r2 APPROVE; the files of 4958d25):
/home/ubuntu/rv4_quality/union_windows.py (880c8272), union_windows_hourly.sh (31dd2f82), the session_boot.py link,
cron 27,57; records /home/ubuntu/rv4prod_records/install_union; pushed 5bb7801.  First run 08:57: deferred (the
heavy lock was held: the m-index batch of :47 runs up to 15 min while the Drive backfill keeps it busy).  Expected
while the backfill lasts; afterwards the m-index batches are short.

**Label format 4, the union reader and H2: implementation choices (for QMS #174, a design check before building; the
plan is #165 r0 "H1 label and reader" and "H2 boundary_clock" with r1 R3-R5, as approved).**
- L1 eligibility.py LABEL_FORMAT 4, USES + trades_tape_union; new evidence roots union (rv4_quality/union), health
  (the chrony copies) and ntp.  Per (S, W) a record trades_tape_union = {inputs, statement, legs, boundary_clock}:
  - inputs: segments_gate, coverage_dev of H and the dev seal of H's day exactly as trades_tape_main; union_record;
    seal_second; chain_check_union;
  - union_record: the newest union_<S>_<H>_v<k>.json.  Invalid when it does not parse, is not this tool's
    (tool union_windows.py), names another S or H, or its bound segments result (file:<path>) is not the sha256 the
    label read (stale evidence, as bin_windows); else per leg covered -> passed, not_eligible -> failed, unknown ->
    missing, invalid -> invalid, with its reasons.  No union record: missing.  The label does not revalidate the
    union's own bound inputs; the reader does (L5);
  - legs: per L the union leg as recorded (state, reasons, counts, outputs_sha256, backup_sessions, context_ns).
  - A new union version of the hour is a new relevant file, so the label is rebuilt (indexed like the segments
    results; the stat cache as now).
- L2 chain_check_union: pm_chain_<W>.json's outcome.union with trades_tape_main's validation (bound to W and its
  tokens, a consistent day label); statements checked_no_certain_misses_union / checked_certain_misses_union (failed)
  / not_checked; the scope recorded with it: the dev and second namespaces, the sampled core settlements of the
  window's tokens over the check's receive interval, neither a completeness certificate nor proof that S and the
  included backup sessions received every notification in W (H3).
- L3 seal_second: for each day W touches, the second seal lists every backup session the union record included for
  W as `complete`, and is on Drive (drive:Recorder v4 raw/second/seal) with the same md5; else failed / missing /
  invalid as the dev seal.  (The producer already required complete seals on every day of each included session.)
- L4 boundary_clock (H2), per boundary b in (W, W + 900):
  - the chrony samples nearest before and after b within 60 s, from health/chrony_<D>.jsonl of b's day (and of the
    neighbouring day when b is within 60 s of midnight); each sample bound by (file, byte offset, sha256 of the line);
  - a sample's figure = |field 5| + field 11 / 2 + field 12 (seconds, chronyc -c tracking: system time offset, root
    delay, root dispersion); the boundary figure is the larger of the two;
  - `unknown` when a sample is missing or does not parse, field 14 is not Normal, or field 6 (last offset) differs
    between the two samples by more than the figure; else `estimated` with the figure;
  - F2: of ntp/ntp_<h>.json for b's hour and its neighbours, the run nearest b within 1 h: result.status, bound_s,
    the assumptions, the file's sha256; none -> listed absent;
  - absent inputs are listed; a later chrony or F2 file supersedes the label (the chrony file of D exists from about
    00:20 on D+1).  Descriptive only: never part of any predicate; the wording of H2 is recorded with it.
- L5 rv4_research.py use trades_tape_union:
  - select(): as trades_tape_main, with the union record, seal_second and chain_check_union inputs and the per-leg
    union state, precedence C3; freshness (current mode) re-hashes the union, health and ntp keys too;
  - events(): IntegrityError unless the union record's tool_sha256 is the sha256 of the union_windows.py the reader
    imports (its own directory); then it recomputes the leg through that module (union_windows.leg_tape: fresh Inputs
    over the roots raw, mindex, cov, health, seals; the verified reads, rebuild included; the canonical matching), and
    requires state, counts, outputs_sha256 and backup_sessions equal to the label's leg, else IntegrityError before
    anything is yielded.  It yields per output, in first-receipt order: kind (pair, main_only, backup_only), m (the
    first receipt), m_main and m_backup (None when absent), and the event (the parsed canonical JSON);
  - an eligible item requires the leg `covered` and every other input passed; the statement as L2.
- L6 union_windows.py: match() also returns, per output, the identity and both receipts (outputs_sha256 unchanged);
  leg_tape() exposes them for the reader.  With it the #173r2 notes: the sessions_listed docstring states the
  affirmative exclusion of added sessions; a witness-only repair test.  Any change of the file is a new tool_sha256,
  so every union result is recomputed once; now that is cheap: S1's 197 chunks still await the backfill, so the
  results computed so far are blocked before any read.
- L7 Format 4 supersedes every label (every hour since 2026101600 is rebuilt, 12 per run, peak about 80 MiB as #161).
Questions (#174): Q1 L1's union_record rules (the stale rule; no revalidation by the label)?  Q2 L3 scoped to W's
touched days?  Q3 L4's parse and `unknown` rule?  Q4 L5 recomputation through the producer's own module with the
tool_sha256 check?  Q5 L6 now?
**#174: APPROVE WITH CHANGES** (Astra, header-verified; design approval only, not implementation).  Q2, Q4, Q5 yes; Q1
conditional, Q3 amended:
- R1 the reader revalidates the union record's whole dependency generation (coverage, seals, m-index states, boot
  evidence and conflicts, added inventory candidates under the approved exclusion rules), not only the union file's
  hash or the outputs; a newer union version is detected with no fallback; the evaluated generation is bound in the
  label and the export and rechecked before yielding; a historical read reproduces the pinned evidence or refuses.
- R2 leg_tape keeps every gate of Hour.produce (main-session completeness, boot conflicts, the validated mapping) and
  the exact binding S, H, W, m0, m1, slug/feed, asset/leg, the segments result's sha256, the matching version, DELTA
  and the coordinate order, compared with the pinned record before any output.
- R3 H2: finite values only, no negative delay or dispersion, abs(last offset after - before) > figure, malformed
  evidence `unknown` with reasons; F2 status and bound checked for consistency; H2 never in a predicate.

**Label format 4, the union reader and H2: build (for QMS #175 code review; design #174 with R1-R3).**
- union_windows.py (L6): match() keeps per output the identity and both receipts (outputs_sha256 and counts
  unchanged); Hour.produce(only=(W, L)) runs one leg through the same gates; leg_tape() returns the leg record, the
  outputs and the binding (S, H, W, m0, m1, slug, feeds, leg, asset, the segments result's sha256) with matching,
  DELTA, the steps and the coordinate order.  #173r2 notes: the sessions_listed docstring; a witness-only repair test.
- eligibility.py format 4 (L1-L4, L7) and rv4_research.py trades_tape_union (L5 with R1-R2), rv4_summary.py counting
  its statements.  The reader derives the union roots from the producer layout when not given.
- Found while building, fixed in format 4 (a mislabel in format 3): chain reports with outcome INCONCLUSIVE carry no
  tokens and no group counts (the check could not run), so format 3 labelled every sampled window with such a report
  `invalid` ("the report's tokens are not the window's") where the rule says passed with not_checked.  Format 4 accepts
  an INCONCLUSIVE report bound to W (tool, window_ts; the day label consistent) as passed, not_checked, for main and
  union.  On the box 95 reports are INCONCLUSIVE (47 MISSING, 22 NO_CERTAIN_MISS).
- Found, NOT fixed here (pm_chain_check.py, a separate change): since 10-18 every sampled check is INCONCLUSIVE with
  "open chunk session_1792238195_ae2b052e/pmb_..._2026101814_003.jsonl.part" -- the abandoned spool of the 10-18
  OOM-killed aux session, recovered at 14:33 by 1792334019, is taken for a chunk still being written.
- Tests: union 53 (4 new), test_label_union.py 29 (#174 validations: valid new coverage with the same counts stale,
  an old relevant session added, a newer union version, a historical pin with changed evidence, conflicting main boot
  evidence, a different m0 or asset, another producer version; H2: NaN, inf, negative delay and dispersion, a
  malformed time, an abnormal leap status, a last-offset jump of either sign, a sample beyond 60 s, F2 consistent
  without a bound; the INCONCLUSIVE fix); 232 with the label, m-index, session_boot and summary suites.
- Box probe (format 4 for hour 2026102205 into a probe directory, the union root the probe union records; nothing
  installed): every union input passed and both legs covered in the 4 windows; the main chain record passed with
  not_checked; boundary figures 0.49-0.57 ms, one boundary unknown (no sample within 60 s after it); F2 consistent,
  bound 10.8 ms; 5.4 s, 62 MB.
**#175: REVISE** (Astra, header-verified, commit 43abf95).  #174 R2 met; R1 and R3 not; and:
- 175-R1 every unbound union version counted as new, so a fresh v2 label with v1 kept stayed stale; the last check
  before yielding did not repeat the newest-version check.
- 175-R2 changed() skipped drive: but not drive2: metadata (no root), so unchanged early hours were rebuilt every run
  and consumed the 12-build budget.
- 175-R3 a malformed nearer chrony sample was skipped in favour of a farther valid one (estimated instead of unknown).
- 175-R4 my framing was false: pm_chain_check emits INCONCLUSIVE also after a check that ran, with tokens, counts and
  even verified certain misses (receipts_unresolved, receipt_contradicts_settlement); only the unavailable case (no
  tokens, no counts) may pass not_checked.
**r1 (for QMS #175r1):** 175-R1 per session of the hour the newest union version must be the pinned one (older ones do
not matter; a newer one, readable or not, is stale), repeated right before the first output; 175-R2 drive2: skipped
like drive:; 175-R3 the nearest line on each side is chosen by its time, then validated (a malformed nearest sample is
unknown), and a line without a readable time makes the boundary unknown; 175-R4 an INCONCLUSIVE report passes
not_checked only without tokens and counts; with evidence its tokens and counts are validated as for the other
outcomes, and verified certain misses fail it (checked_certain_misses_<source>), for main and union, the day label
consistency kept.  Tests: label-union 48 (19 new: #175's validations); 251 with the other suites.
**#175r1: REVISE** (Astra, header-verified, commit fcc769b).  175-R1, R3, R4 closed; 175-R2 reopened (175r1-R1): run()
indexed every union version of an hour while the label binds only the newest, so a retained v1 always looked unseen
and the hour was rebuilt every run, consuming the build budget.  Correction of my wording (non-blocking note): an
INCONCLUSIVE report passes not_checked also when it carries valid tokens and counts with zero certain misses; the
tokenless, countless case is only the validation shortcut, and not_checked is never completeness evidence.
**r2 (for QMS #175r2):** run() indexes only the newest union version per session and hour (by version number, so an
unreadable newer one still counts and rebuilds without fallback).  Test: with v1 and v2 retained and a budget of one
build, three runs reach every hour, three more rebuild nothing, an unreadable v3 rebuilds the hour as invalid.
**#175r2: APPROVE, no required changes** (Astra, header-verified, commit b36c609; 175r1-R1 closed).  Non-blocking:
the retained-version test puts v1/v2 in the last hour, not an early one ahead of pending hours (it still catches the
defect).  Installer install_label4.sh (the install_labels_p3.sh pattern; four files; the label runner's AND the union
runner's lock, since a union batch reads its own file for its tool_sha256); harness test_install_label4.sh A-H ALL
PASS on the box.
**Label format 4 INSTALLED 2026-10-23 09:29 UTC** (#174 -> #175 -> #175r1 -> #175r2 APPROVE; b36c609's files):
eligibility.py (8506da9d), rv4_research.py (17caaf59), rv4_summary.py (90e38291), union_windows.py (b4b10113: one new
tool_sha256, so every union result is recomputed once); records /home/ubuntu/rv4prod_records/install_label4.  The label
runner supersedes every format-3 label (12 per run).

**Before the soak (for QMS #176: code review of B1-B3, design check of the soak plan S1-S6).**
- B1 pm_chain_check.py (refines #123 R1, which made any recovery artefact `inputs_unavailable`): an abandoned spool
  accounted for by its verified recovery is the recovered chunk.  Accounted means: the recovered manifest names the
  spool and stream; the spool's bytes are the recorded original (sha256, size: no writer appended since); the
  recovered gz verifies (size, sha256, raw sha256, lines); its content is exactly the spool's first prefix_bytes and
  the rest holds no line end (a partial line was never a written reception).  Its receive span is the min and max t of
  the recovered lines; it is included when that overlaps [lo, hi], else excluded; its .part and .recovered.* files
  no longer block.  Anything else blocks as before.  Why: since 10-18 every sampled check was INCONCLUSIVE
  (inputs_expired, "open chunk session_1792238195_ae2b052e/pmb_..._2026101814_003.jsonl.part").  On the box that
  spool is accounted (recovered span 10-18 14:32:24-14:33:34) and a recent window's backup files resolve (6).
  5 new tests (outside and inside the interval; a spool grown after its recovery; a recovery that is not the
  prefix; a tail with a line end): 22 in all.
- B2 service_check.py: the research pipeline, report only: m-index records needing attention, its last run failed,
  the union runner's last run failed or errors, union results whose attempt record says error, and either runner's
  last run older than 4 h.  Box housekeeping with it: reset-failed of the 201 transient run-*.scope units left failed
  by the OOM episodes of 10-18..10-21 (none since); a new baseline with rv4-wslag.service (#157), the old one moved
  aside (the tool's rule: a new baseline is a reviewed change).
- B3 rv4_research.py export manifest: H3's claim text: the scope (only what Polymarket sent and our connections
  received), the use's claim, the chain statements' meaning, the denominators' source.
- Not changed, and why: the main recorder runs rev6e (/home/ubuntu/rv4, bc2d6058), whose feed stop timeout is 2 s; its
  Binance-trade feed needs up to about 11 s (websocket-client 1.9.0 selects with ping_timeout 8 s, close waits up to
  3 s), so every stop of the main reports `stop BIN_TRADE: false` and `clean: false` while the sink closes cleanly and
  every producer has stopped before it.  Rev 7 (the aux) budgets 10 s.  Under K1 (#173 Q1) this does not affect the
  union evidence; upgrading the main recorder is not part of this work.
**Soak plan (QUESTION Q1).**
- S1 Start when B1-B3 are installed; no recorder change; main S2 (rev6e, since 10-22 06:34) and the aux as running.
- S2 Seven days.
- S3 Daily criteria, from existing evidence: both recorders active with no unplanned restart (session_boot: the same
  sessions apart from the planned restart); every day seal of both namespaces complete; every coverage hour ok for
  every session; no sink loss (final sinks clean at stops; loss intervals none unexplained); m-index attention 0 and
  every sealed chunk indexed within 24 h; union results for every hour of the closed sessions and format-4 labels for
  every hour, none raised; the daily Drive sync and the monthly restore test pass (and one manual restore during the
  soak); service_check without warnings beyond documented ones; disk margin >= 24 h; MemAvailable >= 300 MiB.
- S4 Day 4: a planned, staggered restart (aux first; main once session_boot observes the new aux session and its first
  coverage hour is ok).  Stop criteria: final sinks clean and every producer stopped before the sink closed (the
  rev6e flag above accepted).  The restart gap is measured.  S2's windows become certifiable after its seals and index.
- S5 A recorder or data fault (a lost hour, an unclean sink, a crash) restarts the seven days after its fix; a fault
  of a quality tool is fixed and the soak continues when no data was lost or mislabelled.
- S6 A soak report: the daily evidence, the union and label outputs with their denominators, and a DELTA re-probe on
  the union singles (an identity seen by one source within 60 s of the other's copy would show DELTA too small).
- Known risk outside the plan: Drive has 13.2 GiB free and fills about 2026-10-26/27 (the operator's decision on
  freeing space or S3 storage is pending); without it the daily sync fails and S3 fails.
**#176: B1-B3 APPROVE; the soak plan APPROVE WITH CHANGES** (Astra, header-verified, commit 6444602).
- R1 sufficient verified backup capacity for the soak and its evidence finalization is a START CONDITION, recorded
  with its remedy; never free space by deleting the only restorable copy; the daily sync and the manual restore stay.
- R2 the exact seven-day interval with every expected hour and window enumerated independently of the outputs; at the
  end the sessions are closed safely (the staggered restart's safeguards) or certification is explicitly deferred; the
  final seals, index, union results and format-4 labels are awaited, unresolved hours and windows recorded, and no
  passing report while required evidence is missing; the report and its denominators bound to the final evidence.
- Notes: B1's recovered chunks have no recorded receive span in capture_span (descriptive); a warning-free
  service_check is not evidence of fresh outputs; B3's claim_scope names Polymarket also for binance_trades exports
  (to be scoped by use); S4's rev6e flag is accepted only with positive evidence that every producer stopped before
  the sink closed and the final sink is clean; in S6 an equal identity within 60 s is a matching candidate, not proof
  that DELTA is too small.
**B1-B3 INSTALLED 2026-10-23 09:45 UTC** (install_b176.sh, harness A-H ALL PASS): pm_chain_check.py (d38b2bf6),
service_check.py (b5181d1c), rv4_research.py (292772de).  Housekeeping: 201 transient scopes failed on 10-18..10-21
reset (149 run-r*, 52 rv4-g10/rv4-seg; none later); a new service_check baseline (24 running, 81 enabled; the old one
kept as service_baseline.20261018.json); service_check: ok=True.
**#177: readiness assessment of the run 10-22..10-29 -- NO research-readiness certificate** (Astra, header-verified;
on a read-only extract of the box, qms177_review/README.md c9446741..., opinion.json).
- Q1 Main 7-day endurance is supporting evidence, not complete reception.  Verified eligible subsets support
  explicitly conditional book-segment, main received-notification and Binance receive-time studies.  There is no
  current-run union use.
- Q2 The split retrospective counting rule is REJECTED: it started before B1-B3 and had no day-4 restart.  After R1 and
  S3 margins hold: one common seven-day interval declared in advance, S4 on day 4, safe closure, R2 finalization.
- Blocking:
  - F1 union republication: a reviewed dependency scoping, or proof of bounded post-S2 throughput.  Removing
    set_aside.after alone is insufficient.
  - F3 validation throughput, with a machine-readable tool-unassessed vs data-failed category in exports and
    denominators.
  - F4 every export binds a quality report: sampling design, sampled/conclusive/inconclusive/unchecked counts,
    pre-selection miss rates.
  - F5 >= 24 h local margin and remote capacity through soak and finalization.
- Not blocking: F2 main memory (a headroom trigger and planned restarts).
- Corrections to my framing:
  - the label lag is mostly the designed 22 h deadline;
  - not all 30 unvalidated windows are proven pipeline failures;
  - not all 584 republications are the counter;
  - the stopping-rule text was not in the prompt.
- Astra on the 10-27 Drive deletions: removing the sole copies of v4 sessions 2d18ab6e and b24e1484 violates R1's
  no-sole-copy principle.  They are recorded as irrecoverable and archive claims exclude them.
**2026-11-01: Task 7 collection retired; unused Task 7 data deleted (operator decision: "Delete any data we haven't
used for task 7").**  Task 7 used 2026-09-16 10:30Z .. 2026-10-04 16:15Z; its frozen archive is on the operator's PC.
trades_sidecar stopped and disabled; the sync_task7.sh cron lines retired.  Deleted permanently, each file listed with
its hash first (box /home/ubuntu/drive_cleanup/manifest_20261101.jsonl): Drive "Task 7 GM Data" files dated 10-05 or
later (42) and "trades_raw" before 09-16 (54), 1.92 GiB; box sidecar day files (23) and closed old-format logs (7),
1.22 GB.  Irrecoverable (the last copies of that market data, per #177 F5): recorder_1790836080 10-05..10-08 and the
old-format logs of sessions 1791637022 (10-11) and 1791733632 (10-15); archive claims exclude 10-05..10-15.
The main recorder still writes its old-format log (raw_v4, gzipped at midnight); retiring it is a recorder change for
the next planned restart.

**#190 (2026-11-15, PROPOSED with the soak change set; operator: "Yeah over 1% please").  Label rule r3.**
- trades_tape_main's chain_check_main: a conclusive MISSING main check whose certain misses are > 0 and at most 1% of
  the window's core groups (missing * 100 <= core) passes as `checked_misses_within_1pct_main`, with the counts, the
  ratio and max_pct in its detail; more than 1% fails as before (`checked_certain_misses_main`); INCONCLUSIVE with
  certain misses still fails (#175 R4); the union source is unchanged.  The statement says the window's tape is known
  to be incomplete; a strict study can exclude it by the disclosed counts.
- Relabel: labels of an older rule from 2026110900 on (the failed T0 2026-11-09 soak and after) are superseded under
  r3 by the label runner; older hours keep r2 unless rebuilt for another reason.
- rv4_research.py reads r2 and r3 labels (r2 differs only by the stricter chain rule), checks a within-1% statement
  against its counts, refuses it in a label before r3, and discloses each item's chain detail.
- trades_tape_union is outside the certified scope from #190 (QMS #189 Q2); its producer is retired.  Label format 4
  keeps the record; the reader's manifest states in_certified_scope.
