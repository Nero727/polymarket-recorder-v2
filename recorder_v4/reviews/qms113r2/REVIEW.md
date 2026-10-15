# QMS #113 revision 2 ? C1/C2 only

Model: **gpt-6-astra**. Verdict: **REVISE ? two remaining attribution defects.**

The supplied `segments.py` and `test_segments.py` hashes match. Review was limited to this diff and its immediate C1/C2 context. No production-data replay, suite rerun, repository edit or AWS access. Small synthetic checks are recorded in `focused_checks.json`.

| Item | Ruling and required change |
|---|---|
| **C1 ? not fully closed** | Validate identity on known identity-bearing records before storing them, and attribute conflicting duplicate poll IDs to **all implicated identities**, not only the incoming one; if attribution cannot be resolved, record a global error. |
| **C2 ? not fully closed** | Separate session mismatch from build mismatch in `load_g10`: only a present, valid, explicitly different session ID establishes foreign evidence; a missing session ID or a different build in the same session is unresolved provenance and must disqualify the windows it names. |

**C1 failing inputs ? `segments.py:669?691`.** Starting with a closed four-poll ledger:
- Add `kind=http, poll_id=999, attempt=1, status=200, complete=true`, without cid/asset: `load_ledger` records no global/scoped error and `window_ledger` returns no problem. The record disappears from qualification. The new unattributable-record test covers an unknown event, not this known-kind path.
- Add a second `created` for poll 1 naming `(OTHER,999)`: only that incoming identity receives the duplicate error; the original `(0xc,111)` ledger still returns no problem. Keep both affected identities unqualified instead of implicitly choosing the first record as authoritative.

The original zero-attempt-completed and nonexistent-owner paths are repaired. Keep the legal expired/refusal/drop outcomes. Add the two identity cases above through `run()` qualification; unique poll-ID linkage can locate the affected window, but must not silently erase a malformed record.

**C2 failing input ? `segments.py:847?848,880?882`.** Supply good current evidence plus evidence with the **same session S** and a different build. The tuple comparison labels the latter `other session`; `g10_unresolved` then ignores it, and `g10_window` returns no problem. This contradicts the intended unresolved-provenance rule. The genuinely foreign-session and same-session/tampered-file cases are repaired; add same-session/different-build and missing-session-ID fixtures alongside them.

B1?B3, B6 and B7 remain closed; this review does not reopen them. The sample totals remain reported results: neither residual defect is asserted to have occurred in that sample, and no production-data rerun is needed to demonstrate these repairs.

The original failures are fixed, but two identity checks can still let uncertain evidence pass qualification. Fix these narrow paths before treating the admitted exposure as ready for research.
