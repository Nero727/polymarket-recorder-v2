# Part 3 — sub-second timing qualification: pre-registration (for QMS #114)

Contract R6 (QMS #112): no safe-horizon formula. Instead, per-feed and per-event-type delay diagnostics, and
horizon-sensitivity tests declared in advance under clock-offset, differential-latency, burst and missingness
assumptions. A horizon whose assumptions cannot be bounded is reported as unqualified.

## What the data has

**Receive clocks.** Every envelope carries `t` (CLOCK_REALTIME) and `m` (CLOCK_MONOTONIC), and received messages also
carry `pf` (perf counter). All three are stamped first in the connection's callback, one message at a time per
connection.

**Venue time by feed:**

| Feed | Venue time | Resolution | Usable below 1 s? |
|---|---|---|---|
| PM (every event type) | `timestamp` per event | ms | yes; semantics undocumented |
| BIN_TRADE | `E` event time, `T` trade time | ms | yes |
| BIN (book ticker) | none (update id only) | — | receive time only |
| CB ticker | `time` | µs | yes |
| POLYBOLT | `ts` / payload `timestamp` | whole seconds | no |

**Local clock evidence:**
- a ctrl `clock` record every 10 minutes: chrony offset to the AWS time source, root delay, root dispersion,
  frequency, and wall/mono/perf pairs;
- a ctrl heartbeat about every 30 s: per-feed payload age and sink state;
- part 1's sampled (t − m) offset and its steps.

## Diagnostics (descriptive; per UTC hour; per feed × event type)

- **T1 delay** `d = t − venue_time`: n, p0.1, p1, p50, p95, p99, max and the share below zero.
  - PM: per event type, and per message (its first event) as well as per event.
  - BIN_TRADE: `t − E` and `E − T` separately. CB: `t − time`.
  - This is not network delay: the venue clock is unknown.
- **T2 order:**
  - venue-time inversions in receive order per connection (count, largest);
  - bunching: messages received < 1 ms after the previous one of the same connection while venue time advanced
    ≥ 50 ms.
- **T3 local load:** heartbeat payload age and sink queue age; per-second message rate; per-second p99 of `d`.
- **T4 local clock:** chrony offset, root delay and root dispersion; the bound
  `B_clock = |offset| + root_delay/2 + root_dispersion` against the AWS reference; the sampled (t − m) offset and its
  steps.
- **T5 cross-feed:** BIN_TRADE, BIN and CB carry the same BTC price. Their differential delay is not identified; only
  the spread of each feed's `d` is described.

## Qualification of a timing claim

- **What a claim is.** A statistic `S(h)` at horizon h from the grid H = {25, 50, 100, 250, 500, 1000, 2000, 5000} ms,
  computed per UTC hour. An example is a lead-lag share.
- **How it is tested.** S is recomputed under every perturbation below. All bounds come from T1–T4 of the same hour,
  never from S.
- **Verdict per hour and horizon:**
  - **QUALIFIED:** under every perturbation, S has the same sign as the baseline and its 95% interval excludes zero.
  - **UNQUALIFIED:** some perturbation flips the sign, or its interval includes zero.
  - **UNBOUNDED:** a perturbation's bound cannot be computed for that hour (e.g. no clock record, or no venue time for
    a venue-time claim). This is reported as unqualified.
- **Intervals:** block bootstrap by minute, keeping the two tokens of a window together.

**Perturbation set (declared now):**

| | Assumption | Shift | Applies to |
|---|---|---|---|
| P1 | local clock error | all receive times ± `B_clock` (hour maximum) | claims mixing receive and venue time |
| P2 | venue clock offset | the feed's venue times ± its hour's p1 of `d` | venue-time claims; labelled *conditional* (an offset can exceed this in one direction) |
| P3 | differential latency | feed Y's receive times ± [(p95 − p50) of `d_Y` + (p95 − p50) of `d_X`] | cross-feed receive-time claims; BIN (no venue time) uses BIN_TRADE's jitter as a declared proxy |
| P4 | bursts | drop seconds whose p99 `d` exceeds 3 × the hour's median per-second p99, or with bunching | all |
| P5 | missingness | PM restricted to part-1 admitted segments; other feeds to seconds without reconnect or loss and with heartbeat payload age < 1 s | all |

## Deliverables

- **`timing.py`:** T1–T5 per hour as JSON, with the same input binding as part 1.
- **`qualify.py`:** applies P1–P5 to a caller's `S(h)` and returns, per hour and horizon, QUALIFIED / UNQUALIFIED /
  UNBOUNDED with the perturbed values.
- **One worked example on the sample, as a demonstration only.**
  - S(h) = the share of PM mid changes inside admitted segments that a same-direction BIN_TRADE price move preceded
    within h, minus the same share against a time-reversed control.
- **Fixtures:** a constant venue clock offset, a burst, a missing venue time, a clock step, and an hour without a
  clock record.

## Questions for Astra (QMS #114)
- (4a) Are T1–T5 the right diagnostics? What is missing?
- (4b) Are the bounds acceptable? In particular: P2 is bounded only one way, and P3 uses a proxy for feeds without
  venue time.
- (4c) Is the rule "same sign and interval excluding zero under every perturbation" acceptable? Should the bootstrap
  block be the minute or the window?
- (4d) Should part 3 include the worked example, or stop at diagnostics plus the library?
