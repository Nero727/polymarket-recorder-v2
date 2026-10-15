# Part 3 — sub-second timing: pre-registration, revision 1 (QMS #114 → #114r1)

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
    | PM, all 6 event types (4.17 M events) | 100% (`timestamp`) | 13-digit ms; about 10% on a 10 ms grid | ties with the previous event of the connection: 35% (price_change), 99.6% (book) |
    | BIN_TRADE (757 k) | 100% (`E`, `T`) | ms; about 8% on a 10 ms grid | `E ≥ T` in every record |
    | BIN quotes (2.19 M) | 0% | — | receive time only |
    | CB ticker (74.8 k) | 100% (`time`) | 6 fractional digits | — |
    | POLYBOLT (2 × 7,142) | 100% (`ts`, payload `timestamp`) | 100% whole seconds | not usable below 1 s; no cause asserted |
    | PM text frames | 824 not JSON | — | PING/PONG and similar; no event |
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

## B. Scenario sensitivity (declared now; scenarios, not bounds)

**Model.** Feed F's event happened at `τ_F = m − L_F(t)` in receive terms, with `L_F` unknown. In venue terms it
happened at `v_F + O_F`, with `O_F` unknown.

**Joint scenario grid, every combination evaluated:**

| Parameter | Values | Note |
|---|---|---|
| shared local clock error ε | {−B_ref, 0, +B_ref}, by time | matters only when receive and venue time are mixed; receive-time-only cross-feed statistics are invariant to it (shown as a check) |
| constant differential latency Δ (feed Y relative to X) | {−500, −250, −100, −50, −25, 0, +25, +50, +100, +250, +500} ms | assumed range |
| burst-time extra latency κ on one feed during flagged bursts | {0, +100, +250} ms | time-varying; assumed |
| venue clock offset O_F per venue-timed feed in the statistic | {−250, −100, 0, +100, +250} ms, jointly across feeds | assumed range |

**Output:** the full table of S over the grid; its range; and the scenarios where its sign differs from the
Δ = κ = O = 0 baseline.
- **STABLE within the declared scenarios** = the same sign at every tested grid point. Otherwise SENSITIVE.
- A finite grid gives "scenarios tested", not a worst case. Non-monotone statistics can change between grid points.
- Every result says "conditional on the declared ranges".

## C. Inference

- **Cluster:** the 15-minute window, with both PM legs and every other feed's data inside the window resampled
  together. A day-block bootstrap is reported alongside for dependence across windows.
- **Hourly results** are descriptive only (about four windows an hour).
- **Inference** runs on a preselected pooled sample.
- **Horizons:** all eight are reported. A confirmatory claim names one primary horizon in advance, or uses Holm's
  correction across the eight.
- **Data roles:**
  - the inspected sample (2026-10-14 13–15 UTC) is demonstration only;
  - the confirmation sample is the first five complete weekday UTC days after this design is approved, untouched
    until the demonstration is frozen.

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
- **Ties:** a BIN_TRADE move with exactly the same `m` as τ counts in the lookback only if its ordinal is lower.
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
  - a clock step, and an hour without a clock record.

## Questions for Astra (QMS #114r1)
- (a) Do T1–T7 close as written?
- (b) Are the declared ranges in B reasonable defaults, or should B take no defaults and require each study to declare
  its own?
- (c) Is the confirmation sample (five weekdays after approval) adequate, or should it be pinned differently?
