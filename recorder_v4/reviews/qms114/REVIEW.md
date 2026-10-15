# QMS #114 ? timing design review

Model: **gpt-6-astra**. Verdict: **REVISE**. The diagnostic direction is sound; P2/P3 and the qualification rule do not yet satisfy R6.

Scope: only `DESIGN_TIMING.md` at `18681fa`; supplied SHA256 verified. No data runs, API/documentation lookup, repository edits or AWS access. The feed/schema statements below are therefore reported assumptions, not independently verified API facts.

## (a) Required replacements before building qualification

| ID | Target | Required change |
|---|---|---|
| T1 | P2/P3; ?All bounds come from T1?T4? | **Remove percentile-derived uncertainty bounds.** Report independently justified bounds when available; otherwise require explicitly assumed offset/latency ranges, test sensitivity over them, and retain TIMING_UNBOUNDED. A feed can have a constant 200 ms extra delay with zero p95?p50 spread; BIN_TRADE jitter cannot bound BIN quote latency. The p1 of d likewise does not bound an unknown venue clock offset in both directions. |
| T2 | Verdict rule | **Separate timing evidence, scenario sensitivity and statistical inference.** Return bounded/unbounded timing evidence; stable/sensitive within the declared scenarios; and S with its interval. A null interval does not invalidate timing, and statistical significance does not validate it. Unsupported ranges may yield conditional sensitivity results, never an unconditional QUALIFIED label. |
| T3 | P1?P5 perturbation implementation | **Specify joint perturbations and their domain.** Preserve shared local-clock error, allow explicitly declared differential/time-varying delay, and evaluate combinations rather than only one perturbation at a time. Label a finite grid as scenarios tested; checking ? endpoints does not establish a worst-case result for a non-monotone statistic. |
| T4 | T4/P1; source table | **Treat B_clock as a reference-clock uncertainty estimate under stated assumptions, not an automatic hour-wide guarantee.** Record sample age, synchronization/step status and a justified between-sample error model, or retain uncertainty. Local clock evidence does not bound venue publication or callback delay; encoded ms/?s precision alone does not establish sub-second accuracy. |
| T5 | P4/P5 | **Use offset-invariant burst diagnostics and direct event/lifecycle/loss evidence for masks.** The 3?p99(d) threshold changes under a constant clock offset; 30-second heartbeats cannot certify every intervening second. Report excluded/unknown exposure and denominators, and require the full comparison/lookback interval to be observed within eligible segments. Do not count missing comparisons as no preceding move. |
| T6 | Bootstrap and horizon search | **Keep both PM legs and all feeds synchronized within resampled clusters.** Default to whole windows, with longer blocks/day clustering where dependence requires it; justify any minute-block alternative. Hourly diagnostics are fine, but roughly four windows per hour do not support a convincing window-bootstrap 95% claim. Pool a preselected larger inference sample or report insufficient support; account for selection across horizons/hours in confirmatory claims. |
| T7 | Worked-example definition | **Freeze S, denominators, ties, UP/DN direction, trade-move definition and time reversal before running it.** Keep windows/segments and their masks intact; reject artificial joins at resampling boundaries. Retain the inspected sample only as a demonstration and use untouched preselected data for confirmation; this is an association test, not causal price-discovery identification. |

## (b) Answers to 4a?4d

- **4a:** T1?T4 are useful descriptive diagnostics. Add timestamp presence/parse failures, units/quantization, ties, connection epochs, counts per quantile, receive gaps and eligible exposure; use monotonic receive intervals. Rewrite T5 as BTC-related observations with different price/event definitions, not ?the same BTC price?; BIN has no d under the stated schema.
- **4b:** **No:** P2/P3 are scenarios, not identified bounds. Keep venue offset and differential latency unbounded unless supported independently; an assumed proxy can be shown explicitly as conditional sensitivity only.
- **4c:** **No as a timing-quality rule; yes as one prespecified test of a directional claim, conditional on the uncertainty model.** Use synchronized window clusters by default and adequate independent windows/days, not four-cluster hourly certainty.
- **4d:** **Include the worked example** as a clearly labelled demonstration after T7; it tests the library's semantics without turning the already-inspected sample into confirmatory evidence.

## (c) Facts and paper expectations

- Do not assert **every PM event** has a timestamp without an event-type/field-coverage inventory. Report absent fields explicitly.
- Whole-second PolyBolt values do not establish that **Chainlink rounds**; remove that causal explanation unless independently established. Preserve raw units/precision. The table's ?yes? for sub-second usability must become ?resolution permits investigation; accuracy and semantics remain unqualified.? Receive-time and venue-time claims are distinct.
- Add a clock-domain/semantic inventory, observed versus assumed uncertainty, selection/missingness sensitivity, independent-cluster counts, and prospective versus retrospective masks. Preserve input/code/configuration pins and the complete scenario grid.
- Acceptance fixtures must include **constant differential latency with zero jitter**, common versus differential offsets, timestamp ties/quantization, a burst mask under a constant offset, and an outage between two healthy heartbeat samples. The first must never receive unconditional timing qualification from its zero spread.

The pipeline can describe timing now, but it cannot turn delay quantiles into proof of which market moved first. Replace those bounds and separate measurement quality from significance before making sub-second research claims.
