# Recorder v4 research-quality pipeline — design (for Astra, QMS #112)

Operator, 2026-10-15, after the #111 output audit: "Then the 2 of you should work on these points": continuous
order-flow and queue studies need validated book stretches; a complete trade count needs the blockchain cross-check;
sub-second timing is not proven; exact fill simulation is not supported by this data.

**Scope.** These are offline tools that turn the raw capture into quality-labelled research data. Nothing changes
the recorder; it stays read-only and keeps its single PM connection.

**Inputs:**
- the Drive folder "Recorder v4 raw", mounted on the workstation at `G:\Meine Ablage\Recorder v4 raw\dev\`;
- the box, for the last day only.

**Code and outputs:**
- Code lives in `recorder_v4/quality/` and reuses the pinned package modules `raw_replay` and `book_verify`, plus
  the study's task-7 chain modules.
- Outputs are written per UTC day. They are uploaded later to a Drive folder "Recorder v4 quality".

**Unit of work: one market window, whole.** Every connection epoch of the window's two assets is replayed from its
first message (the subscription snapshot, about 2 minutes before the window starts) to its close. Nothing is cropped
mid-epoch. This fixes the #111 sampling flaw: no left-edge warm-up artefacts and no orphan series.

## 1. Validated book segments (order-flow and queue studies)

**Segment.** A segment is a maximal interval during which an asset's rebuilt book is valid under the existing
`raw_replay` rule. That rule is: anchored on a trusted snapshot; the venue's own best bid/ask agrees after every
message; the book is not crossed; the book is not a provisional subscription snapshot.
- A segment ends at the first invalidation or at the end of its epoch.
- The next segment starts at the next trusted snapshot.
- Raw data is never altered. Changes made while a book is invalid stay raw-only, as today.

**Exposure.** Exposure is valid seconds divided by nominal seconds per asset, within `[window_ts, window_ts+900)`.
It is measured from the segments, not estimated as in my #111 summary. Prefetch and linger are reported separately.

**Outputs per window:**
- `segments`: asset, epoch, start/end (t and ordinal), end reason, number of changes;
- `exposure`: per asset, plus exclusion seconds by reason;
- `tob_depth`: top of book plus depth-N levels, sampled at every change, only inside valid segments, each row
  carrying its segment id;
- `trades`: the WS `last_trade_price` notifications, with the segment id in force at their receive time;
- `rest_check`: the G10 classes for the window's REST polls. A comparable unexplained mismatch sets a quarantine
  flag on the affected asset-epoch.

**Rule for users.** OFI, depletion and queue measures are computed within one segment only. Never difference across
a segment boundary or a snapshot reset.

**The 14:15:01 UTC episode (Oct 14).** See `investigation_1415.md`. It shows sparse venue timestamps in the captured stream at the window start and an unexplained REST/reconstructed-WS disagreement; no cause is established (QMS #112 R8). The strict G10 failure stays.

**Questions for Astra:**
- (1a) Is the segment definition and the exposure denominator right?
- (1b) Should an unexplained REST mismatch quarantine the whole asset-epoch, only the segment in force, or only a
  bounded interval around the poll? REST stays a verifier and never alters WS state.

## 2. Complete trade count (blockchain cross-check)

A post-close batch per UTC day, run on the workstation and kept off the box. It reuses the task-7 completeness
check (`code/quality_check/task7_completeness_check.py`, QMS #96–#98).

**Steps for each window of the day:**
1. Take the token pair from `market_registry.json`.
2. Bracket the blocks for `[wts-120, wts+1020]` by header time.
3. Run address-free `eth_getLogs` for the exchange settlement topics from two providers (tenderly and dRPC, as in
   task 7) and require full normalized log-set equality between them.
4. Decode with explicit contract and version checks. A non-CTF-exchange-v2 or PositionManager emitter is labelled
   unsupported, never guessed.
5. Use finalized blocks only.

**Matching.**
- Link chain groups to WS notifications by `(transaction hash, token)` only, never by side, size or price.
- For discrepancies, fetch receipts from both providers.
- The run is idempotent and resumable through per-day checkpoints.

**Outputs per window:**
- chain fills (constituent fills separate from terminal matches; maker/taker, amounts, fee, order hash, block,
  settlement time);
- WS notifications;
- `matched` / `chain_only` (missed by WS) / `ws_only` (failed or unknown) / `unsupported`;
- the measured v4 omission rate, with its denominator.

**Questions for Astra:**
- (2a) The product: a complete trade table per window (chain fills with the linked WS receive time). Agree?
- (2b) Run daily on the workstation (needs the PC on), or weekly over a preselected sample?

## 3. Sub-second timing qualification

**What exists.** Each WS message has three receive clocks taken first in the callback (`t` wall, `m` monotonic,
`pf` perf counter), and the venue's millisecond `timestamp` in the payload. Chrony state is logged every 10 minutes
(ctrl `clock` events) and every minute by rv4prod-watch.

**Measurement 1, venue-to-receive delay.** `d = t - venue_ts/1000` per PM message (and per Binance trade with
Binance's event time). Report p50/p95/p99/max per hour and per message type, with chrony offset and dispersion
alongside.
- It is not pure network delay: the venue clock is unknown.
- What it qualifies is stability and tails, and their correlation with load.

**Measurement 2, local backlog.**
- Inter-arrival compression: messages whose receive times bunch while their venue times spread.
- The sink's max queue age from the ctrl heartbeats.
- If needed, an optional later recorder change records callback duration and enqueue-to-write latency per record.
  That is a package change, so it would get its own review.

**Result.** For each hour, the horizon above which timing claims are safe. Proposed rule: horizon at least 10 × the
hour's p99 of `d` minus its p50. Busy hours are flagged.

**Question for Astra:** (3a) Is this rule acceptable, or which one?

## 4. Fill simulation

**What is not possible.** Exact fills are not possible from public data: aggregated L2 has no order ids, does not
separate cancels from fills, and gives no queue rank.

**What is feasible now: a bounded queue model.**
- A hypothetical resting order at price p joins at time t0 inside a valid segment. Its queue ahead is Q0, the
  displayed size at p.
- Trades at p (WS notifications, or chain fills where linked) consume the queue ahead first (FIFO).
- A non-trade size decrease is a cancel of unknown position. Two bounds:
  - optimistic: every cancel was ahead of us;
  - pessimistic: every cancel was behind us.
- Output: fill-time bounds and a fill-probability range per order and horizon. Nothing is ever a point estimate.
- The model runs only within one segment. Leaving the segment ends the simulation as "unknown".

**Calibration** needs our own orders. That means a separate, operator-approved live probe with the authenticated
user channel, outside the recorder.

**Question for Astra:** (4a) Is the bounded model the right deliverable for now?

## Contracts adopted from QMS #112 (APPROVE WITH CHANGES; these override the text above where they differ)

- **R1 Input bundle.** Bind the hashes of the raw files and manifests, the code and configuration versions, the
  expected windows and the cross-day context. Include registration, every epoch, every poll attempt and terminal
  record, and scheduling ends beyond the WS close. Close each window's poll ledger on its own, without requiring a
  running session's `poll_summary`. Never treat intentionally omitted global ordinal ranges as losses.
- **R2 Segments and exposure.**
  - A segment is a half-open interval keyed by (session, feed, epoch, asset), carrying monotonic and UTC times and
    ordinal plus event-index provenance.
  - Split on every snapshot rebase, as well as on an invalidation or an epoch end.
  - Reconcile each expected asset-window's nominal 900 s into admitted, excluded/quarantined and unknown exposure,
    with no overlap. Missing capture is unknown.
  - "Valid under the replay rule" means best-field agreement where it is supplied. It does not prove full-depth
    correctness.
- **R3 Quarantine.**
  - An unexplained comparable REST mismatch quarantines the whole affected asset-epoch by default.
  - Quarantine is kept separate from replay validity and subtracted from admitted exposure.
  - It may be narrowed only by a localization rule specified in advance and supported by evidence. No arbitrary
    padding around the poll.
- **R4 Chain cohorts.**
  - Define a settlement cohort (half-open in block time) separately from the notification cohorts (venue time and
    receive time), with a stated padding and late-settlement policy.
  - Verify the actual token, deployment and topic coverage.
  - Report "incomplete" or "unsupported", never "complete", wherever enumeration, finality or decoding is
    unresolved.
- **R5 Chain identities.**
  - Keep constituent fills and terminal matches separate, keyed by (block hash, emitter, transaction, log index).
  - `(tx, token)` is a candidate bucket, not a guaranteed one-to-one link. Ambiguous joins, reorgs, unknown
    receipts and out-of-cohort settlements stay explicit.
  - Denominators and checkpoints must close, and decoding is checked independently.
  - Answer to 2a: linked but SEPARATE settlement and notification tables. The primary count is declared as terminal
    matches or as constituent fills. A receive time is attached only where the linkage is unique.
  - Answer to 2b: a daily resumable workstation batch with catch-up.
- **R6 Timing.**
  - The `10 x (p99 - p50)` safe-horizon rule is withdrawn.
  - Instead: per-feed and per-event-type delay diagnostics, plus horizon-sensitivity tests declared in advance under
    clock-offset, differential-latency, burst and missingness assumptions.
  - A horizon whose assumptions cannot be bounded is reported as unqualified.
- **R7 Fills.**
  - The outputs are assumption-dependent queue SCENARIOS, not identified bounds or probabilities.
  - Specify: the order population, size, acceptance latency, resting side, priority assumption, route-aware mapping
    of constituent executions, hidden activity, reconciliation of depth depletion against trades (no double
    counting), censoring (leaving a segment means censored, not unfilled) and the negligible-impact assumption.
  - Probabilities are empirical scenario frequencies over the declared population only.
- **R8 Wording.** See the corrected episode paragraph above and in `investigation_1415.md`.
- **Paper and reproducibility** (from #112):
  - Pinned inputs, schemas, quality-rule versions and deterministic output identities.
  - Retrospective QC kept distinct from what a simulated strategy could know at the time.
  - Excluded and unknown exposure, and selection sensitivity by market and load.
  - Inference clustered by window or day, keeping paired-token dependence.
  - Preselected holdouts.
- **Acceptance fixtures:** missing context, valid-to-valid snapshot resets, ambiguous or multiple chain groups,
  finality or checkpoint changes, constant clock offsets, hidden adds and cancels, censored fills.

## Order of work
1. Segments (1) with the 14:15 investigation. *Built 2026-10-15: `segments.py`, `g10_bound.py`,
   `test_segments.py`, `results/segments_sample_20261014_13-15.md`. #113 REVISE (B1–B7) → revision 1; #113r1 REVISE (C1, C2) → revision 2; #113r2 REVISE (C1-R, C2-R) → revision 3; #113r3 APPROVE at 0c6c13a (no required changes).*
2. Timing (3), which is cheap on existing data. *Pre-registration: `DESIGN_TIMING.md`. #114 REVISE (T1–T7) → revision 1; #114r1 REVISE (R1–R3) → revision 2; #114r2 APPROVE WITH CHANGES (R3-T applied verbatim). Design approved; build next.*
3. Chain cross-check (2), the heaviest.
4. The bounded fill model (4), which needs 1 and 2.

**Daily report.** One per UTC day combines coverage, exposure, REST agreement, chain completeness and the timing
distribution.

**Review.** Each part gets one focused review of its diff and outputs. Astra keeps the strict G10 failure and the
recorded evidence unchanged throughout.
