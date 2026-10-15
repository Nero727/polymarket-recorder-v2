# Part 3 — sub-second timing: pre-registration (approved: QMS #114r2 APPROVE WITH CHANGES; R3-T applied verbatim)

Contract R6 (QMS #112): no safe-horizon formula. Instead, per-feed and per-event-type delay diagnostics, and
horizon-sensitivity tests declared in advance under clock-offset, differential-latency, burst and missingness
assumptions. A horizon whose assumptions cannot be bounded is reported as unqualified.

**What #114 established (REVISE, T1–T7).**
- The capture can describe timing. It cannot identify which venue clock is offset or which path is delayed.
- Delay quantiles are not bounds. A feed can carry a constant extra 200 ms with zero jitter. BIN_TRADE jitter says
  nothing about BIN quotes. The p1 of `d` bounds a venue offset in at most one direction.

So part 3 delivers three separate things and never one combined "qualified" label:

| | Output | Labels |
|---|---|---|
| A | timing evidence, measured | per assumption: BOUNDED (independent evidence) or UNBOUNDED |
| B | the sensitivity of a caller's statistic over declared scenarios | STABLE or SENSITIVE *within the declared scenarios*; always conditional |
| C | the statistic with its interval | estimate and interval; says nothing about timestamp validity |

A null interval does not invalidate timing, and a significant one does not validate it.

## A. Timing evidence (per UTC hour and pooled per day; per feed × event type)

- **T0 schema and clock-domain inventory.** This replaces assertions about fields (the sample inventory is in
  `results/time_inventory_20261014_13-15.txt`). It reports:
  - per feed and event type: venue-time field presence, parse failures, digits/units, quantization (share on whole
    seconds, on 10 ms) and ties;
  - a clock-domain table: what each timestamp is assumed to mean, marked *assumed* unless documented.
  - Encoded resolution only permits investigation. Accuracy and semantics remain unqualified.
  - Measured on the 2-hour sample:

    | Feed / event | Venue time present | Encoding | Notes |
    |---|---|---|---|
    | PM, all 6 event types (4.17 M events) | 100% (`timestamp`) | 13 digits, read as ms (unit assumed); about 10% on a 10 ms grid | ties with the previous event of the connection, counted within a chunk: 35% (price_change), 99.6% (book) |
    | BIN_TRADE (757 k) | 100% (`E`, `T`) | read as ms (assumed); about 8% on a 10 ms grid | `E ≥ T` in every record |
    | BIN quotes (2.19 M) | no `E`/`T` field (only these were checked) | — | receive time only |
    | CB ticker (74.8 k) | 100% (`time`) | 6 fractional digits, counted without parsing the timestamp | — |
    | POLYBOLT (2 × 7,142) | 100% (`ts`, payload `timestamp`) | 100% whole seconds | these venue timestamps do not resolve sub-second event times; no cause asserted |
    | PM text frames | 824 payloads unparseable as JSON | — | not shown to be event-free |

    These are sampled encoding observations, not API guarantees.
- **T1 observed delay `d = t − venue_time`.** An observed difference of two clocks, not a latency.
  - Reported: n, quantiles with the count in each tail, share below zero.
  - PM per event type, per event and per message. BIN_TRADE `t − E` and `E − T`. CB `t − time`. PolyBolt `t − ts`
    only where its resolution allows. BIN quotes have no venue time, hence no `d`.
- **T2 order and gaps, in monotonic receive time `m`, per connection epoch:**
  - receive-gap distribution and the longest gaps;
  - venue-time inversions and ties;
  - bunching: receive gap < 1 ms while venue time advanced ≥ 50 ms.
- **T3 load (offset-invariant).** These measures do not change under a constant clock offset:
  - per-second message counts;
  - the within-second spread of `d` (p99 − p50 inside the second);
  - bunching;
  - heartbeat payload age and sink queue age, reported as 30-second samples, never as per-second evidence.
- **T4 local reference clock.** Each chrony record: offset, root delay, root dispersion, frequency, skew, update
  interval, leap status, and the sample's age at the time of use.
  - Plus part 1's sampled (t − m) offset and its steps.
  - `B_ref = |offset| + root_delay/2 + root_dispersion` is chrony's error estimate against the AWS reference at the
    sample.
  - Between samples, the stated model is `B_ref + skew × age`, labelled an *assumption*. A step or reversal between
    samples makes the interval UNBOUNDED.
  - B_ref concerns the local clock only. It bounds neither venue clocks nor network or callback delay.
- **T5 BTC-related observations.** BIN_TRADE trades, BIN quotes, CB ticker trades and PolyBolt prices are different
  event and price definitions. No cross-feed latency is identified; only each feed's own diagnostics are reported.
- **Exposure and denominators:** eligible seconds per feed and per connection (masks below), with excluded and
  unknown time.

**Evidence status per assumption:**

| Assumption | Status |
|---|---|
| local wall-clock error | BOUNDED only under chrony's model and the between-sample assumption; otherwise UNBOUNDED |
| venue clock offset | UNBOUNDED |
| network/path and callback delay | UNBOUNDED |
| differential latency between feeds | UNBOUNDED |

## Masks (direct evidence only; prospective rules)

- **PM:** inside part-1 admitted segments.
- **Other feeds:** the connection epoch is open per its raw open/close/reconnect records, with no lifecycle record
  inside the interval.
- **All feeds:** outside every part-1 loss interval, including the loss-onset bracket.
- **Heartbeats** are not used to certify an interval.
- **Full support:** a comparison interval (lookback (τ − h, τ] or lookahead (τ, τ + h]) is eligible only if it is
  observed in full within eligible time for every feed it uses, inside one segment and one connection epoch, with no
  join across boundaries.
- **Missing comparisons** are excluded and counted, never treated as "no move".
- **Under a scenario** (section B), support is checked on the ORIGINAL observations the shifted comparison needs.
  - A comparison window that maps to original times crossing a segment end, an epoch boundary or a loss is
    unsupported. It is excluded and counted; it never contributes a "no move".

## B. Scenario sensitivity (declared now; scenarios, not bounds)

**Clock basis, declared per statistic before it is run.**
- A statistic is either receive-time or venue-time, never both.
- **Receive-time statistics**, including the worked example, use monotonic `m` only. The local wall-clock error ε does
  not enter them.
- **Venue-time statistics** use venue timestamps. ε applies only where they are mapped to local wall time (part 1's
  t − m mapping).

**Transformations (frozen):**

| Kind | Reference | Shifted feed | Formula |
|---|---|---|---|
| receive-time | X (anchor feed; PM in the worked example) | Y (the comparison feed; BIN_TRADE) | `m'_Y = m_Y − Δ − κ·burst_Y(m_Y)`; `m'_X = m_X` |
| venue-time | — | each venue-timed feed F | `v'_F = v_F + O_F`; ε shifts every wall-mapped local time alike |

- **Sign of Δ.** Δ > 0 means Y's path is Δ slower than X's, so Y's events happened earlier than they were received.
- **κ** applies to Y only, in Y's burst seconds.
- **The common-translation check.** Shifting X and Y by the same constant leaves S unchanged and is reported as a
  check. It is not generalised to time-varying shifts.

**Burst predicate (frozen; computed once on unshifted data, before any perturbation).**
- Bins are seconds of monotonic time: `floor(m / 1e9)`.
- A second of feed Y is a burst when its message count is ≥ 20 and ≥ 3 × the median per-second count of the same feed
  in the same UTC hour.
- For a venue-timed Y, a second is also a burst when the within-second spread of `d` (p99 − p50, at least 10 messages)
  is ≥ 3 × the hour's median spread.
- These thresholds are fixed now and never calibrated on the confirmation dates.
- A constant venue offset changes neither condition.

**Joint scenario grid, every combination evaluated (illustrative defaults):**

| Parameter | Values | Applies to |
|---|---|---|
| ε | {−B_ref, 0, +B_ref}, by time | venue-time statistics only |
| Δ | {−500, −250, −100, −50, −25, 0, +25, +50, +100, +250, +500} ms | receive-time statistics |
| κ | {0, +100, +250} ms | receive-time statistics |
| O_F per venue-timed feed | {−250, −100, 0, +100, +250} ms, jointly across feeds | venue-time statistics |

- A study freezes its own grid (these defaults or a declared replacement) and its clock basis before inference.
- Stability inside ±500 ms does not cover seconds-long delays. Such stress scenarios (e.g. Δ = ±2 s, ±5 s) are added
  where a study's horizons reach that far, and no finite grid is called a bound.

**Cohort.**
- The main comparison uses the anchors eligible under EVERY grid scenario (the intersection), with its size and the
  exclusions per reason reported.
- Scenario-specific cohorts are optional, with their own denominators, and are labelled "changed cohort".

**Output:**
- the full table of S over the grid, its range, and the scenarios where its sign differs from the
  Δ = κ = O = ε = 0 baseline;
- **STABLE within the declared scenarios** = the same sign at every tested grid point. Otherwise SENSITIVE;
- a finite grid gives "scenarios tested", not a worst case, because non-monotone statistics can change between grid
  points;
- every result says "conditional on the declared ranges";
- identical pinned configuration and inputs must give an identical scenario table and eligibility counts.

## C. Inference (pre-registered)

- **Horizons:** H = [25, 50, 100, 250, 500, 1000, 2000, 5000] ms, all reported.
- **Test family:**
  - eight two-sided tests of S(h) = 0 at the zero-shift baseline, on the main common-eligible cohort, with Holm's correction at α = 0.05 across the eight horizons;
  - percentile window-cluster bootstrap, 2,000 replicates, seed 20261015; report pointwise 95% intervals from the 2.5th and 97.5th percentiles, not simultaneous intervals;
  - for each horizon let S_hat be the observed ratio of sums and S_star[b] its window-bootstrap replicate; use the approximate null-centered two-sided bootstrap p-value p = (1 + count_b(|S_star[b] - S_hat| >= |S_hat|)) / 2001, then apply Holm;
  - scenario-grid results are conditional sensitivity results, not an additional search for a significant scenario; any inferential claims across scenarios require a separately predeclared test family;
  - zero eligible denominators or undefined bootstrap ratios make the affected inference unavailable, with the reason reported; undefined replicates are never silently dropped or redrawn.
- **Estimator:**
  - each window's numerator and denominator are computed on the original data, with the original neighbours (no
    comparison crosses a window, segment or epoch boundary);
  - the bootstrap then resamples whole windows (both PM legs and every feed together) and recomputes the ratio
    Σ numerator / Σ denominator;
  - no event streams are spliced, so no artificial neighbours arise.
- **Day bootstrap:** resamples whole days and is reported alongside. With five days it does NOT establish
  dependence-robust coverage, and it is labelled so.
- **Hourly results** are descriptive only.
- **Data roles:**
  - the inspected sample (2026-10-14 13–15 UTC) is demonstration only;
  - the confirmation dates are the UTC calendar days 2026-10-19, 20, 21, 22 and 23 (Mon–Fri), named now, before
    capture;
  - an incomplete date stays in the accounting with its missing exposure, and no date is replaced;
  - five days support descriptive estimates and window-cluster inference conditional on independent windows, not a
    confirmatory claim. Such a claim needs a longer, prospectively chosen sample.
- **Every run records:** the dates, the literal horizons, the test rule, the bootstrap method, the replicate count
  and the seed.
- **Where the confirmation run executes** is the operator's decision. Heavy jobs do not run on the workstation without
  the operator's OK.

## Worked example (demonstration; frozen now)

- **PM event:**
  - a change of the UP-equivalent mid of a leg's rebuilt book, inside an admitted segment;
  - mid = (best bid + best ask)/2 for UP, and 1 − mid for DN;
  - computed after each applied event; a message's events are netted into one change at the message's receive
    time; zero net change is not an event;
  - direction = sign of the change; both legs count, in the same window cluster.
- **BIN_TRADE move:**
  - a nonzero change of trade price against the previous trade of the connection;
  - trades in the same receive envelope are netted;
  - direction = sign. BTC up ↔ UP mid up.
- **Statistic, in receive time `m`:** S(h) = P(a same-direction BIN_TRADE move in (τ − h, τ]) −
  P(a same-direction BIN_TRADE move in (τ, τ + h]), over PM events τ whose lookback and lookahead are both fully
  supported.
  - The second term is the time-reversed control.
  - The denominator and exclusions are reported.
- **Ties (symmetric):** an anchor with a same-direction BIN_TRADE move at exactly its (shifted) `m` is ambiguous.
  - It is excluded and counted in the primary estimate.
  - As a sensitivity, both allocations (tie → lookback, tie → lookahead) are reported with the same denominator, and
    neither is called the physical order.
  - Admission ordinals never order events of different feeds.
- **Labelled:** "descriptive association on the inspected sample; not confirmatory, not causal price discovery".

## Deliverables

- **`timing.py`:** A (T0–T5, exposure), with part 1's input binding.
- **`scenarios.py`:** applies the B grid to a caller's statistic, and does the C bootstrap with synchronized window
  clusters.
- **The worked example** on the inspected sample.
- **Fixtures:**
  - a constant differential delay with zero jitter, which must stay UNBOUNDED and never be qualified by its zero
    spread;
  - a shared versus a differential offset (a shared offset leaves receive-time cross-feed S unchanged);
  - timestamp ties and quantization (whole-second values flagged);
  - a burst mask unchanged under a constant +200 ms offset;
  - an outage between two healthy heartbeats, made ineligible by its raw lifecycle records;
  - a clock step, and an hour without a clock record;
  - (R1) a shifted comparison crossing a segment end or a loss: unsupported, never a zero-move; identical config and
    inputs giving an identical scenario table and counts;
  - (R2) swapping only the admission ordinals of equal-`m` cross-feed events leaves the tie-excluded estimate
    unchanged;
  - (R3) an incomplete preselected day kept with missing exposure; resampling creating no comparison across window
    boundaries; the run record carrying dates, horizons, test rule, bootstrap method, replicates and seed.

## Implementation notes from QMS #114r2 (non-blocking)
- The burst predicate is an OR: the count condition, or (for venue-timed feeds) the spread condition. Implement it literally, including zero medians, and report the flagged fraction.
- Report the exposure lost to the window-boundary exclusion.
- The five named dates support the declared descriptive and conditional analysis, not dependence-robust confirmation.
