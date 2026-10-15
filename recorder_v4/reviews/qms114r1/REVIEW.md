# QMS #114r1 — timing design review

Model: gpt-6-astra. **Verdict: REVISE — three narrow design repairs.**

Reviewed only DESIGN_TIMING.md and the inventory script/output. The design pin matches a86bfebe02de5de4034d6bcf4a9cb6a6d609124ba20b401c79da0b7fb53ffeca. No data runs, repository edits or AWS access.

T1, T2 and T4 close in substance. T3/T5 need an executable scenario/support contract; T6 needs a complete inference pre-registration; T7 needs symmetric treatment of unresolved ties. The separation of timing evidence, conditional sensitivity and inference is correct.

| Required change | One-line ruling |
|---|---|
| R1 — B grid and Masks (T3/T5) | Freeze the per-feed time transformation, burst predicate and reference/sign conventions; check full support under every scenario and use a common eligible cohort for the main sensitivity comparison. |
| R2 — Worked example, Ties (T7) | Treat equal-monotonic-time cross-feed moves symmetrically: exclude/count ambiguous comparisons or report both tie allocations; ordinal admission order must not manufacture a physical lead. |
| R3 — C, Inference (T6) | Restore the literal eight-horizon list, pin calendar dates and the primary test before inspection, retain incomplete dates as missing exposure, and qualify inference from only five day clusters. |

**Why these block.** R1 presently leaves “flagged bursts” and the transformation itself unspecified, including how shifted comparisons near losses or segment ends obtain support. Different implementations can give different S. Preserve the original evidence masks and evaluate the observations each scenario requires; do not silently turn shifted missing coverage into “no move.” Freeze burst flags before perturbation. Keep receive-time calculations on monotonic time; the wall-clock error applies to the wall/venue mapping. A constant common translation is an invariance check, not proof of invariance to arbitrary time-varying shifts.

R2 currently places an equal-time, lower-ordinal move in lookback, but the corresponding higher-ordinal move enters neither side. With otherwise empty intervals, changing only admission order changes S from +1 to 0. That is an asymmetric recording-order effect.

R3 must also retain original boundary context during resampling: compute per-window numerator/denominator contributions first, resample windows jointly across feeds/legs, and resample complete days for the day analysis; do not concatenate shuffled events and create new neighbors.

**Answers to the file’s questions.**

(a) T1/T2/T4 close; T3/T5/T6/T7 close only after R1–R3.

(b) Keep the proposed ranges as explicitly illustrative defaults. Each study must freeze its selected grid and clock basis before inference; stability inside ±500 ms does not cover the previously reported seconds-long delay scenarios. Include such stress scenarios when relevant, without calling any finite grid a bound.

(c) Five fixed weekdays are a reasonable initial descriptive sample, not demonstrated sufficiency for confirmatory inference. Five day clusters cannot establish reliable dependence-robust interval coverage. Report that limitation, and preselect a longer duration justified by the intended precision/dependence model if that claim is required. Name the dates explicitly; “complete” must mean calendar days, not days selected for successful capture. Restore H = {25, 50, 100, 250, 500, 1000, 2000, 5000} ms.

**Inventory corrections, non-blocking for the design.** The script establishes 824 unparseable/text payloads, not that all are PING/PONG or contain no event. PM ties are counted within chunks because last_v resets; BIN quotes were checked for E/T only; CB’s fractional digits were counted without a timestamp parse. Millisecond modulo checks assume the unit. Describe these as sampled encoding observations, not API guarantees. Replace PolyBolt “not usable below 1 s” with “these venue timestamps do not resolve sub-second event times.”

The revised plan correctly separates what the clocks show from what the scenarios assume. Fix the three remaining details before building, because they can change the reported lead–lag result.