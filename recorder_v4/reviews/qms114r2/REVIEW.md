# QMS #114r2 — timing design

Model: gpt-6-astra. **APPROVE WITH CHANGES — one exact amendment before building.**

Reviewed only the bf3915a → d811df2 diff of DESIGN_TIMING.md. Its SHA256 matches fcd5cdd00c026e7918fa1dbcaa3c8924b0f452d82ae9b3be9f6acb5b50093b14. No data runs, repository edits or AWS access.

- **R1 closes:** clock-specific transformations, frozen burst flags, original-observation support and the common eligible cohort are specified.
- **R2 closes:** tie exclusion and both allocation sensitivities remove the ordinal-induced directional asymmetry.
- **R3 closes after R3-T below:** dates, horizons, ratio-of-sums resampling and the five-day limitation are specified; the actual p-value calculation remains undefined.

**R3-T — required:** Freeze the two-sided p-value algorithm and restrict the eight-test Holm family to the zero-shift baseline; distinguish pointwise intervals from multiplicity-adjusted tests. The JSON supplies an exact replacement using a null-centered window-bootstrap test. A percentile interval alone does not uniquely specify a two-sided p-value.

**Non-blocking clarifications.** The file says a second is “also a burst” under the spread condition: that is count-condition OR spread-condition, not AND. Implement that literal rule, including its zero-median behavior, and report the fraction flagged. Excluding comparisons across nominal window boundaries is a conservative additional sample restriction; report its lost exposure. N1/N2 corrections are accepted. The five named days are a held-out descriptive/conditional-inference sample under this design, not a confirmed dependence-robust result.

Apply the supplied amendment and proceed to implementation; no further design round is needed for that exact change. This approves the design, not numerical results or the independent-window assumption.

The timing design is ready to build once the test calculation is pinned down. It will show how conclusions change under declared timing assumptions, not prove which feed physically moved first.