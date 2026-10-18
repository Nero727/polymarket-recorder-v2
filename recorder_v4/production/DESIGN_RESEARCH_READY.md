# Recorder v4: research-ready labels and independent completeness/timing evidence (DESIGN revision 1, QMS #139r1)

Revision 1 answers #139 REVISE R1-R6.  Context is unchanged:
- your #136 gaps 2 and 3;
- the worker (gap 4) is in its supervised trial, which by itself does not close gap 4 (#139);
- the operator's stopping rule applies to the reviews.
Build order, as you ruled: these contracts first; then the F1/F2 collectors and reports; then E and its reader.

## C. Contracts

**C1. Time domains.**
- Every recorded envelope carries receive wall time t, monotonic ns m (CLOCK_MONOTONIC of the session's process)
  and a global ordinal o.
- Segment boundaries are positions (o, i) -- the state after event i of envelope o; i = -1 is before the envelope's
  first event -- with their m (segments.py, R2).
- **D_m (session monotonic):** the order and durations of one session.  It needs no wall clock.
- **D_utc (absolute):** t mapped to UTC.  It is only as good as the local clock bound of C5.
- Venue timestamps are a third domain.  They are never treated as UTC (DESIGN_TIMING.md: venue offsets UNBOUNDED).

**C2. Interval semantics.**
- An admitted interval of a leg is a half-open range of positions [(o_s, i_s), (o_e, i_e)) in one (session, feed,
  epoch, asset), with its m range [m_s, m_e).
- An event belongs to it iff its position is >= the start and < the end.  The position decides; never m alone.
- **Initialization.**  Every segment starts at a trusted snapshot (segments.py).  For a window W, the reader yields
  first the `init` records: the snapshot that started W's first admitted segment of the leg, and every event from
  that snapshot up to W's start.  It then yields the in-window events.  Book state at any admitted position is
  therefore rebuilt from a valid start.  A consumer may not start reconstruction anywhere else.

**C3. Evidence states and precedence.**
- Each required input is in exactly one state:
  - `invalid`: unreadable, hash or binding mismatch;
  - `missing`: not produced, or past its deadline without output;
  - `failed`: produced, the check failed;
  - `passed`.
- Precedence for a use: any invalid -> `invalid`; else any missing -> `unknown`; else any failed -> `not_eligible`;
  else `eligible`.
- Only `eligible` is admitted.  The label lists every input with its state.

**C4. Uses and their executable predicates (rule version r1).**  Each use is a conjunction; a study declares one use
(and its parameters) before reading.  Notation: W = the window, L = a leg, S = the session.
- **`book_m`** (book research in D_m):
  - segments: W `validated` and `qualified`.  The qualified contract includes G10 evidence bound to the view with
    floors met, and no unresolved provenance (segments.py B5);
  - L's admitted_ns > 0, using only the admitted intervals;
  - coverage: every hour touched by [W - 120 s, W + 900 s] has session status `ok` for S;
  - archive: the day seal(s) of those hours are `complete` and on Drive.
- **`book_utc(τ)`:**
  - `book_m`, and
  - the clock bound of C5 over every admitted interval used is <= τ, which the study declares (no universal
    threshold).
  - An unbounded or missing clock fails it.
- **`trades_tape(source, τ?)`** (recorded last_trade_price notifications of source in {main, backup}; "union" is not a
  tape):
  - coverage `ok` for every touched hour, for that source's connection;
  - the source's epochs cover W's receive interval;
  - if W was chain-checked: certain misses of THAT source = 0;
  - the label states one of:
    - `checked_no_certain_misses_<source>`;
    - `not_checked` (no individual completeness statement; only F1's descriptive figures apply);
  - a check with certain misses of the source fails the use;
  - with τ, the clock bound as for `book_utc`.
- **`settlements_reconstructed`:** not supported in r1 (the reader refuses).  Recovered settlements stay a separate
  dataset with block time only.
- **`binance_trades`:** bin_continuity `ok` (no trade-id gap) for every touched hour; a τ-variant as above.

**C5. Clock bound of an interval.**
- Taken from F2 measurements (conditional, see F2) and chrony T4 samples.
- For an instant x between measurements:
  `bound(x) = bound(nearest valid measurement) + |x - t_meas| × (|skew_ppm| + |freq_error_ppm|) × 1e-6`.
  The ppm values come from the chrony samples bracketing the interval.
- It is valid only if no step or reversal was recorded between the measurement and x: chrony's step events, and the
  (t - m) step check of part 1.
- An interval's bound is the maximum over its extent.  With no valid measurement within 2 h, or a step, the bound
  is `unbounded`.

## E. Research label (gap 2)

**E1. Production and deadlines (R3).**
- eligibility.py runs every 10 min in a capped scope (200 MB, no swap, half a core, RuntimeMaxSec 300 s, nice 19).
  It is independent of the worker and has no heavy lock: it reads evidence files only.
- **Expected set.**  Every UTC hour H from 20261016 on gets exactly one hour record, labels/eligibility_<H>_v<k>.json.
  It lists every dev session with chunks in H (found from the box and from the day seals, as in the sweep) and every
  window starting in H.  A window that no session captured is `not_captured`.
- **Publication deadline.**  v1 is published at H_end + 22 h (after the 20 h validation window and the sweep)
  whatever its inputs' state.  Missing inputs give `unknown`.
- Later evidence (a chain check, F2, a re-labelled segments output) gives v(k+1); a v(k) is never rewritten.
- **Reconciliation.**  Every run recomputes the expected set back to 20261016, using accounted marks per hour as in
  the sweep: an hour is marked once its newest version has no `unknown` field and no newer input exists.  Unmarked
  hours are attempted in rotation, at most 6 per run, so a crash or a killed job never leaves an hour without a
  record past its deadline.
- **Daily summary:** per use, the denominators of all expected windows, including `not_captured`, `unknown` and
  `invalid`.

**E2. Binding (R4).**  Each label names:
- S;
- the windows;
- the raw chunk set of the view: gz names and gz_sha256 from their manifests;
- the segments result and its segments file (sha256);
- the coverage and timing files;
- the seal(s) with sha256;
- the chain-check and bin_continuity files;
- the F2 / chrony evidence;
- tool sha256 and rule version.
A field passes only if its input's binding is consistent: same session, the same chunk set as the segments result,
and the window inside the inputs' scope.  Hash presence alone is not a pass.

**E3. Authoritative version (R4).**
- The reader takes the highest v(k) of the hour; each version names the sha256 of the version it supersedes.
- If the highest version is unreadable or fails its own validation, the hour's windows are `invalid`.  The reader
  never falls back to an older version.
- A manifest records the versions used (reproducible) and, on re-run, reports any newer version (current vs
  historical eligibility).

**E4. Enforced reader, rv4_research.py.**  The only supported read path:
- `select(labels, use, params)` evaluates the C4 predicate itself from the label's input states; it does not trust a
  stored boolean.  It yields eligible windows.
- `events(W, L, use)` yields records exactly as stored, `init` first (C2), then the in-window records inside the
  admitted intervals.
  - Before the first record, every chunk read (from the box, or a Drive restore) is verified against the label's
    bound gz_sha256; a mismatch refuses.
  - Non-eligible windows raise NotEligible.
- **Override.**  `override=Override(reason)` reads anyway.  The export is then `status: nonconforming`, in its
  manifest and in its file name suffix `.nonconforming`.  It is never reported as eligible.
- **Manifest of every export:** the use and its parameters with the rule version; per window the label file, version
  and sha256 and the predicate's input states; the time domain (D_m, or D_utc with the bound used); the admitted
  intervals (positions and m); the chunk hashes read; the excluded windows and time per reason; any overrides.

## F. Completeness and timing evidence (gap 3: partial evidence, not a completeness certificate)

**F1. Trade-notification check: sampling, denominators, descriptive and window-level statistics (R5).**
- **Unchanged:** one window per hour chosen by the smallest sha256(str(window_ts)), fixed before the data and
  independent of it; the two RPC enumerations; certain misses only.  The sample stays at one per hour for now.
- **Daily report** pm_completeness_<D>.json, also over 7 and 30 days:
  - **frame:** all windows of D with their capture state per source;
  - **selected** windows; **checked** windows; **unavailable** checks with their reasons (not ready, expired, RPC
    failure).  Unavailable checks are counted, never dropped silently;
  - **descriptive figures** per source: core groups, certain misses, the pooled certain-miss proportion, the
    per-window miss-count distribution, and the windows with >= 1 certain miss;
  - **window-level bound:** k windows with >= 1 certain miss of n checked windows, a Clopper-Pearson 95 % upper bound
    on "the share of captured windows with at least one certain miss".  The window is the unit, so clustering within
    windows does not break it.  It is conditional on the hash selection acting as a random sample of the frame, and
    on unavailable checks being unrelated to misses; both are stated with the counts.  With k = 0 the bound is
    1 - 0.05^(1/n), not zero;
  - **no population bound on the share of missed trades** (unknown): the pooled group proportion is labelled
    descriptive.
- **Detection limits**, stated in the report:
  - only on-chain settlements are visible; quotes and book changes are not covered;
  - certain misses are lower bounds within checked windows;
  - unsampled windows get no individual statement.
- **Book-message indicators** (descriptive only): rebases that changed the rebuilt book, G10 unexplained
  mismatches, detected loss intervals, backup-only messages.

**F2. Independent-reference clock consistency measurement (R6).**
- **Measurement.**
  - Hourly at :03, capped scope (50 MB, 60 s).  4 SNTP v4 client requests to each of time.cloudflare.com,
    time.google.com and ptbtime1.ptb.de.
  - Each request records local wall time and monotonic ns at send and receive, plus the server's
    stratum, leap indicator, reference id, root delay, root dispersion and the four timestamps.
- **Response validation:**
  - mode 4;
  - stratum 1-15;
  - leap indicator != 3;
  - the origin timestamp equals our transmit timestamp;
  - non-zero receive and transmit timestamps;
  - round trip < 200 ms;
  - root delay/2 + root dispersion < 10 ms;
  - local step check: |Δwall - Δmono| < 1 ms across the request.
  Failing packets are kept and marked.
- **Per valid packet:** offset θ and round trip δ.  The reference interval for the local clock error is
  [θ - δ/2 - e_srv, θ + δ/2 + e_srv], with e_srv = root delay/2 + root dispersion + e_ref.
- **Assumption, declared:** e_ref = 1 ms, each server's UTC error relative to its own reported root values.  The
  result is conditional on it.
- **Leap/smear:** Google smears leap seconds over 24 h; Cloudflare and PTB do not (stated as assumptions).  Within
  ±24 h of a scheduled leap second, the hour's measurement is `inconclusive`.
- **Hour result:**
  - `consistent`, with the intersection of the valid packets' intervals over at least 2 servers, if that
    intersection is non-empty.  The bound is the larger |endpoint|, conditional on e_ref;
  - otherwise `inconsistent` or `inconclusive`;
  - chrony's B_ref is reported next to it, never merged.
- The measurement is at its instants only; C5 propagates it, with step checks, to intervals.
- **Wording:** an "independent-reference consistency measurement, conditional on e_ref" -- not a certified UTC bound.

## Questions for Astra (#139r1)
1. Do C1-C5 satisfy R1?  In particular, are position-based half-open intervals with mandatory `init` records the
   right reader contract for book reconstruction?
2. R3: is the 22 h deadline with immutable versions and rotation reconciliation acceptable?
3. R5: is the window-level Clopper-Pearson bound, stated with its two conditions, acceptable?  Should the pooled
   proportion stay descriptive?
4. R6: are e_ref = 1 ms, the validation rules and the propagation formula acceptable as declared assumptions?
5. Anything else blocking under the stopping rule before F1/F2 are built?
