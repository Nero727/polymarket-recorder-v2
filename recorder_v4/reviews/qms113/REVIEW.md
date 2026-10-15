# QMS #113 ? focused part-1 review

Model: **gpt-6-astra**. Verdict: **REVISE**.

Scope: the three requested files only, plus the existing #112 requirements. The two supplied Python hashes match. No repository edits, AWS access, production-data replay or suite rerun. Four tiny synthetic helper checks confirmed the denominator, loss-boundary, overlapping-epoch and absent-G10 behaviours below. The sample figures remain reported results, not independently re-derived figures.

## (a) Required changes

| ID | File / line | Required change and demonstrated reason |
|---|---|---|
| B1 | `segments.py:507?555` | Preserve both expected leg slots when a market or its token identities are missing; put their exposure in unknown. An empty registry currently reports 96 missing windows but **zero nominal and unknown seconds**, rather than 172,800 nominal asset-seconds. Reject duplicate/conflicting market mappings and incomplete asset pairs. |
| B2 | `segments.py:319?341` | End admitted exposure at the loss's recorded onset, or conservatively bracket an unknown onset; retain the later detection position separately. A declared loss beginning at w+99 currently closes the segment at the next PM envelope, w+100, incorrectly admitting the intervening second. For untimed ordinal gaps, do not invent an exact onset at the first later message. |
| B3 | `segments.py:382?420,440?503` | A later open of the same feed must terminate the previous epoch's eligibility no later than that open; preserve an inferred/censored endpoint and uncertainty. Reject or explicitly resolve overlapping epochs instead of unioning stale validity. With epoch 1 lacking a close and epoch 2 invalid during [w+100,w+200), the current exposure calculation admits all 900 seconds by retaining epoch 1 to the view end. |
| B4 | `segments.py:98?214,559?575` | Validate an expected input inventory and per-window registration/poll closure, not just hashes of files that happen to be present. Check session/stream/build bindings, global duplicate ordinals, required context and orphan/failed/recovered artifacts; missing context must be incomplete/unknown. Deleting a stream removes it from the current common-range calculation; fixed -180/+930 margins do not prove registration-to-terminal-poll coverage. |
| B5 | `segments.py:525?533,572?575` | Separate replay-only output from research admission. Missing G10 evidence currently means an empty quarantine and ordinary admitted exposure. Require matching session/input hashes, rule version, per-window comparison coverage and resolved context before admission; absent, stale or unresolved evidence must be explicitly unqualified. Keep valid comparisons and mismatches from usable windows when unrelated boundary windows are incomplete. |
| B6 | `segments.py:424?437,468?497`; results note | Validate the wall/monotonic mapping and distinguish the fixed 900-second nominal cohort from mapped monotonic elapsed duration. Detect clock reversals/discontinuities rather than bisecting unsorted wall times. Replace the claim that the observed 512 ?s offset spread is an error bound: it is a sampled diagnostic, not a bound on unsampled clock movement or clock accuracy. |

The sampled-state invariant is useful, but cannot establish correct duration boundaries or input completeness; it also only counts violations. Make detected invariant violations, impossible intervals and failed accounting explicit failures, rather than returning success with research-admitted outputs.

## (b) Streaming loss rule

**Acceptable; calling the memory-heavy pinned function is not required.** The two equivalence fixtures are a start, not proof for clipped views. Define clipping/count reconciliation explicitly and compare small fixtures covering losses crossing either view edge, outside-view declarations, time-only and ordinal losses, mixed PM/non-PM losses, overlapping declarations, and missing/duplicate records. Do not compare an inside-view missing count with unadjusted counts from all declarations and claim general equivalence. B2 is an exposure-timing defect even when the loss list matches the pinned function.

## (c) Rebases

**Keep every rebase as the primitive segment boundary.** Publish a derived stretch identifier joining only adjacent, depth-confirming rebases within the same eligible asset-epoch, with the constituent boundaries retained. Do not turn rebase jumps into orders/cancels, cross an invalid/quarantined interval, or treat an unchanged snapshot as proof of complete intervening order flow. A short median is not a reason to erase boundaries.

## (d) REST localization

Keep whole-asset-epoch quarantine for current unexplained mismatches. Pre-register evaluation on later, preselected data if useful, but the proposed two-matching-endpoints condition is **not sufficient to narrow quarantine**: a missed addition followed by removal, or an absolute-size overwrite, can leave both endpoints equal. Narrowing needs evidence establishing the relevant error's temporal extent, plus a sensitivity analysis against whole-epoch quarantine. Whole-epoch quarantine need not be permanent if such evidence is obtained.

## (e) Missing acceptance fixtures

Add the B1?B6 counterexamples: missing market/pair; delayed loss detection; missing close followed by a new open; missing entire stream and trailing poll context; cross-session/duplicate inputs; absent or wrong-view G10; clock step/reversal. Also test multiple events at one receive timestamp with exact event-index boundaries, a snapshot inside a loss interval, and a transient missing update whose snapshot endpoints agree. Any detected invariant violation must prevent a qualified result.

## Results-note qualifications

- The 1.0 s unknown total is summed **asset-book exposure**: two assets times the two connection gaps, not 1.0 s of unique connection downtime.
- Change ?No invariant violation in 209 checks: open segments always equal the replay's valid books of live epochs.? to ?No invariant violation was found at the 209 sampled checks.?
- Change ?The wall-to-monotonic offset moved 512 ?s over the view, which is the mapping error bound for window edges.? to ?The sampled wall-to-monotonic offset spread was 512 ?s; this is not an established error bound for window edges.?
- Non-blocking capacity qualification: change ?Memory stays flat: chunks are streamed.? to ?Chunk input is streamed; ordinal runs, replay history and segments are retained, so this sample does not establish constant memory use or day-scale peak memory.? The implementation retains these growing collections; streaming the input alone does not bound memory.
- The rebase percentages and snapshot-endpoint caution are appropriately framed as auxiliary evidence. The supplied tests do not validate the 79.4% figure against the failures above; no claim here that each failure occurred in this particular sample.

The segment approach is useful, but the current implementation can count missing or uncertain periods as usable data. Fix those accounting and input checks before using its admitted percentages or segments for research.
