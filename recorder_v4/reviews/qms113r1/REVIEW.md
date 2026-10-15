# QMS #113 revision 1 ? focused re-review

Model: **gpt-6-astra**. Verdict: **REVISE ? two remaining blockers (B4, B5).**

Reviewed the requested changes at `031ca71` against B1?B7. All three supplied Python hashes match. No production-data rerun, full test-suite run, repository edits or AWS access. Three small synthetic helper checks reproduced the findings below; the sample numbers are reported evidence, not independently re-derived here.

## Required changes

| ID | Location | Required change / failing input |
|---|---|---|
| C1 (B4) | `segments.py:649?711` (`ledger_index`, `window_ledger`) | Validate poll state, HTTP/terminal identity and referenced ownership, not merely attempt counts: `state="completed", attempts=0` with no HTTP records currently returns no ledger problem; periodic slots pointing to poll 999 with no created/terminal record also return no problem. Require a real attempt for completed HTTP polls, an explicitly legal zero-attempt terminal state where applicable, and every coalesced owner to resolve to a consistent created-and-terminal poll; retain explicit refusal/drop accounting separately. Propagate relevant parser/ledger errors to the affected window. |
| C2 (B5) | `segments.py:727?759` (`load_g10`, `g10_quarantine`) | Do not apply mismatches from evidence whose session/input provenance is inapplicable. An entry explicitly rejected as `other session` still quarantines the current `(feed, epoch=1, asset)`; two recorder sessions can observe the same market and reuse epoch numbers. With good current-session evidence also supplied, the window can qualify while losing exposure to the foreign mismatch. Apply quarantine only to evidence proven applicable to the current session and compared inputs; unresolved provenance makes the relevant qualification unknown, not an asserted current-session mismatch. |

C1 is a ledger-completeness check, so acceptable floors in other periodic comparisons cannot excuse it. Ignoring the global G10 result remains appropriate for unrelated boundary problems, but must not discard relevant local integrity failures. Add regression fixtures through qualification for both C1 cases and for **good current evidence plus foreign-session mismatches**; the latter must not change current-session quarantine or admitted exposure.

## B1?B7 disposition

| Requirement | Ruling |
|---|---|
| B1 | **Closed.** Missing/conflicting identities retain both nominal leg slots as unknown. |
| B2 | **Closed for the specified receipt-order contract.** The last captured message of the same connection is an acceptable conservative lower bracket; keeping detection separately and removing the bracket from admission repairs the demonstrated error. This uses serialized per-connection callback order, not global ordering of receive clocks, and does not locate the true loss time. |
| B3 | **Closed.** Supersession ends the stale epoch; later old-epoch messages disqualify the window. |
| B4 | **Partly closed.** Session/envelope inventory, duplicate-ordinal and missing-context checks improve the contract; C1 remains. |
| B5 | **Partly closed.** Missing evidence no longer means zero mismatches; bindings and per-window floors are implemented. C2 remains. Change the existing test that endorses quarantine from inapplicable evidence. |
| B6 | **Closed as a diagnostic policy.** Fixed nominal and mapped elapsed time are separate; step/reversal handling and corrected offset-spread wording are acceptable. The 2 ms + 500 ppm threshold and sampled clock checks do not certify timestamp accuracy or exclude unsampled movements. |
| B7 | **Closed for detected failures.** Detected invariant/interval/accounting failures now prevent qualified admission and return failure. |

The streaming clipped loss rule is acceptable as declared; it need not call the memory-heavy pinned function. Primitive rebase boundaries, auxiliary stretch IDs and whole-epoch quarantine remain appropriate. Until several bound G10 views cover a day, uncovered windows correctly remain unqualified; that is an implementation limit, not an additional blocker.

The corrected sample-note qualifications are appropriate, and no claim is made here that either remaining defect occurred in that sample. The new G10 fixtures manufacture summary evidence, so passing them does not itself prove the pinned verifier-to-ledger integration for malformed local records.

Most of the earlier accounting defects are repaired, but incomplete poll evidence and evidence from another session can still misclassify usable data. Fix these two paths before using the admitted totals in research.
