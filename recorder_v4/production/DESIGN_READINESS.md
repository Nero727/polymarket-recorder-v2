# Research readiness: the #177 blockers F1, F3, F4 and B3 (design revision 1, for QMS #179r1)

Revision 1 answers #179 (REVISE, R1-R5).  Your #177 rulings: F1, F3 and F4 block readiness; F5 blocks the start.  F5
is accepted as met (#179).  F2 is non-blocking.  The soak machinery is #180.  Measurements are read-only, from the box.
**Correction of my #179 framing:** the evidence does not show that the 30 unvalidated windows were caused by memory.
- What the evidence shows: 527 G10 admission deferrals and 44 G10 kills at its 500 MiB cap (signal 9) in
  segments/decisions.jsonl, 6 segments kills at its 300 MiB cap on 10-30, and a validation lag that tracks whether
  the aux ran.
- Each unvalidated window's cause is its recorded reason, and only that.

## F1 -- union republication: context-relevant dependencies (R1)
**Cause.**
- An UNDECIDED result (a leg `unknown`; S1 has 274 such legs for good) is recomputed on its backoff.
- Each recompute binds every listed backup session (manifest, attribution) and every second seal read while listing.
  It also records `excluded_sessions` and `set_aside.after` in its legs.
- So a new aux session, a new day's seal or a session on another boot changes both digests, and a new version
  follows.
**Design.**
- NEEDED: over every (leg, X step) context, a listed backup session is NEEDED when any of these holds:
  - it is included;
  - it is set aside `before` (stop or next anchor);
  - it is unattributed and reaching (unknown);
  - its manifest is invalid or missing;
  - it is the next anchor that bounds a NEEDED open session (own_span's "anchor of X").
  A session that is only ever `after` (anchor beyond the context) or `excluded` (another boot) is never NEEDED.
- A never-NEEDED session leaves every digested field:
  - its bound keys: session_boot:second/session_<sid> and file:<raw>/second/session_<sid>/session_manifest.json;
  - bound["listing:second"].  It stays present even when the retained list is empty, so every revalidation still
    lists afresh and proves every extra listed session irrelevant;
  - the leg records: `excluded_sessions` is removed (it holds only never-NEEDED sessions), and set_aside keeps only
    before_stop and before_next_anchor.
- Kept:
  - session_boot:conflicts (global);
  - every next-anchor dependency actually used;
  - every seal that sealed() reads for a NEEDED session.
  Inputs._list() reads seals for discovery only and binds nothing.
- One function shapes the result and prunes the bindings.  Both the producer and leg_tape call it, so the reader's
  recomputation compares like with like.
- Unchanged:
  - revalidate(): the bound listing must still be listed, and every extra listed session must be irrelevant by its
    CURRENT manifest and attribution, re-derived at every revalidation (producer, label producer, reader);
  - publication on either digest;
  - the reader's checks.
- Discovery file: each run replaces union/session_<S>/.discovery/<H>.json with the listing it saw and, per never-NEEDED
  session, its classification, manifest sha256 and attribution.  It is the LATEST discovery evidence for current
  exclusion checks, undigested, and not historical audit evidence.
- One-time cost: the tool sha256 changes, so every result is recomputed once (one version and one label rebuild per
  hour).
- Tests (the World fixture).  An undecided result recomputed on its backoff keeps both digests and its version after
  each of:
  - a new aux session after S's stop;
  - a session attributed to another boot;
  - a new second seal day (discovery only).
  These invalidate and recompute:
  - a later session changed to anchor inside a context;
  - a changed next-anchor session;
  - a new boot conflict;
  - a removed NEEDED session.
  Also: a crashed NEEDED session bounded by the next session's anchor keeps that session bound; an empty retained
  listing still lists and checks; leg_tape and the producer give equal leg records; all existing tests pass.

## F3 -- capacity and the tool/data distinction (R2, R3, R4)
**(a) Capacity: option A, the host resize (the operator's decision; nothing is bought by this design).**
- t3.small -> t3.medium (2 -> 4 GiB, the same 2 vCPUs, about +$17/month).
- In the same reviewed change, the per-process caps are raised for the measured kills: SEG_CAP_MIB 300 -> 600 and
  G10_CAP_MIB 500 -> 800.
  - Admission accounting is unchanged: need = stage cap + recorder and aux headroom + the running scopes' headroom +
    the 300 MiB host reserve.  With ~3 GiB available that is ~1.4-1.7 GiB.
  - The recorder and restore guards are unchanged.
- Instrumentation: segments_unit.py already polls every 2 s while a stage runs.  It also reads the stage scope's
  memory.peak and records the maximum (peak_mib) in decisions.jsonl.  The caps are then checked against the measured
  peaks; no cap is certified from estimates.
- Without option A: no cap remedy is available on 2 GiB, the capacity proof cannot pass, and F3 stays open.
- The resize is a SEPARATE PLANNED HOST OUTAGE before the soak (R3), not the S4 staggered restart.  Procedure
  (resize_outage.sh plus the operator's console step):
  1. Outside 00:00-03:00, after the nightly sync, with no heavy job running.
  2. Stop the aux, then the main.  Each final manifest must give positive evidence:
     - state closed;
     - received == written for every stream;
     - dropped, unwritten and pending empty;
     - rejected_after_close empty.
     The evidence is recorded, and S2 is closed safely this way.
  3. The operator stops the instance (stop, never terminate), changes the type and starts it.  The EBS root volume
     and every file persist.  If there is no Elastic IP, the public address changes and the ssh alias is updated.
  4. After boot the units start on a NEW boot: a new monotonic clock domain.  Before anything else: session_boot
     attributes both new sessions to the new boot, both units are active, and the first coverage hour of each is
     `ok`.
  5. The common capture gap is recorded: the last envelope of the earlier-stopping old session to the first envelope
     of the later-starting new one, in UTC (chrony-disciplined; the domains differ).  So are every affected hour and
     window.
  6. No cross-boot assumption: the union already excludes other-boot sessions; S2 and the old aux sessions are
     closed on the old boot.
- Capacity acceptance (the S3 criteria added; measured in the soak, #180).  Clock origins: H's end is H + 1 h UTC, the
  same clock as segments_unit's last chance; a window's end is W + 900 s UTC.
  - Assessed hour: an hour H is ASSESSED only when all of these hold:
    - its segments result exists by H end + 20 h;
    - every window is `validated`;
    - its g10.status is "evidence used" (G10 enabled, it ran, its evidence is bound);
    - G10_OFF is absent.
    "G10 deferred: memory", "G10 run failed: n", "no G10 evidence", "evidence produced, not used", G10_OFF and any
    unvalidated window are NOT assessed.
  - Pass rule, as amended at #183/#184r1 (DESIGN_SOAK.md E2 and the declaration's f3 carry the same rule):
    - every required dev session-hour (>= 60 s of overlap) assessed: its result by the deadline, G10 evidence used,
      no G10_OFF;
    - every independently enumerated window validated by a session whose lifetime contains [W - 180, W + 930], or
      exempt only through a gated planned main restart (straddle or warm-up, with the cause proven from recorded
      fields), the exempt windows kept in the denominators as planned_restart validation exposure;
    - zero OBSERVED OOM kills of pipeline scopes (rv4-seg-, rv4-g10-, rv4-union-, run-r), counted once per scope;
    - every launched g10 or segments attempt's sampled working-set proxy (anon + kernel + shmem, ws_proxy_v1) below
      its cap in exact bytes; memory.peak stays recorded as cache-inclusive.
    The claim is limited to the measured workload, configuration and interval: sampled observations and zero
    observed kills, no proven maximum or guaranteed headroom.
  - Also by their deadlines:
    - a label for every hour by H end + 22 h + 6 h;
    - a chain-check result for every sampled window by window end + 20 h (pm_chain_check's own expiry);
    - union results for every hour of a closed session within 24 h of its close.
  - Representative peak: the soak itself, plus the backlog after the resize, which includes S2's union (~300 hours)
    and the one-time F1 recompute.
  - Tool-unassessed exposure is reported.  A timely `validated` result without G10 evidence never counts as assessed.

**(b) The reason classifier (R4): total, over structured reasons; labels unchanged.**
- Each reason of a non-eligible item (from select/evaluate: input kind, state and detail; or select's label,
  freshness or capture records) gets a class.  The item's category is the highest class present, in this order:
  1. `integrity`: any of
     - an input or the union leg `invalid`;
     - a label `invalid`;
     - "absent from the label";
     - "the window is neither covered nor not_captured";
     - a statement that does not match its state;
     - "leg absent from a passed result".
  2. `freshness`: the evidence changed since the label (`stale`).
  3. `request`: a historical read without a valid pin.
  4. `label_absent`: no label for the hour.
  5. `predicate_failed` (a predicate evaluated on the data failed; not a claim of proven capture loss): any of
     - admitted=failed;
     - epochs=failed;
     - chain_check_main or _union failed: MISSING, or INCONCLUSIVE with verified certain misses (format 4 fails both);
     - coverage_dev or _second failed (status not ok, or "the session has no capture in that hour");
     - seal failed (the session seal not complete);
     - union leg not_eligible (residue, a segment over 600 s);
     - a segments_result `validated` whose unqualified reasons include "G10 coverage below the floors ...";
     - segments_gate failed with a blocking reason (clock step or reversal, overlapping epochs);
     - bin_windows failed (gap, no_predecessor, no_successor).
  6. `unclassified`: a reason this table does not know, or a non-eligible item with an EMPTY reason list.  An empty
     list never means `not_assessed`.
  7. `evidence_incomplete` (local evidence absent: proves local absence only, not capture loss): segments unvalidated
     "context hour missing ..." or "inventory incomplete" (any non-OK segments status).
  8. `not_assessed` (tool failure, backlog or pending input): any of
     - segments unvalidated "not validated within 20 h ...", "run failed", "not reported by segments", "not inside
       the view", "memory not admitted before the chunks age out";
     - unqualified "no G10 evidence", "G10 deferred: memory", "G10 run failed: n", "evidence produced, not used";
     - union_record missing;
     - seal or seal_second missing (the Drive copy not listed yet);
     - chain_check missing (sampled, no result before the day label);
     - bin_windows missing because the segments gate is not passed.
  `not_captured` items (no session captured the window, with no other reason) are their own category, `no_capture`.
- Mixed reasons: a segments result with both "G10 coverage below the floors" and "no G10 evidence" is
  predicate_failed.  The per-reason classes are kept, so the tool part stays visible.
- Every item keeps its original reasons, their per-reason classes (`reason_classes`) and `category`.  This includes
  exports and overridden (nonconforming) exports.
- Summaries:
  - observed_items gain "c";
  - each use counts items by (state, category) and by reason class;
  - new summaries carry "classification_version": 1;
  - summaries are write-once per day.  Days already summarized keep their old files, which are identifiable by the
    missing field, and none is rewritten or re-labelled.
- Exposure units: summary counts are ITEMS (session x window x leg), never unique elapsed time.  Elapsed book-leg time
  (valid, quarantined, excluded, unknown) is reported separately, from the segments results, per (session, window,
  leg), over mapped elapsed ns.
- Tests: a replay of every reason string in the production labels 10-16..11-01, each with a class, plus synthetic
  cases:
  - stale, absent label, unpinned, not_captured;
  - empty reasons, an unknown reason;
  - mixed floor and tool;
  - admission age-out;
  - INCONCLUSIVE with verified misses;
  - the old-summary distinction.

## F4 -- chain-check disclosure bound to every trade-tape export (R5)
**The universe.**
- `export(..., universe={"start_ts", "end_ts"})` is REQUIRED for trades_tape_main and trades_tape_union.
- The universe's windows are enumerated independently (windows_between).  Every item must lie in it.
- The totals come from the universe, before any eligibility filtering.  A filtered item list changes nothing in
  them.
**Evidence, validated.**
- For each day D the universe touches, the preferred coverage label is pm_chain_coverage_<D>_v2.json if present,
  else _<D>.json.  It must have:
  - tool pm_chain_coverage.py and day D;
  - 96 unique rows that cover D exactly;
  - typed fields;
  - checked rows with per-source outcomes in {MISSING, NO_CERTAIN_MISS, INCONCLUSIVE} and non-negative integer
    counts.
- A v2 must name its base file and sha256, and the base must exist and match.
- Each checked row of a universe window must agree with its report pm_chain_<W>.json (tool, window, per-source
  outcome and counts).
- Where a label's chain_check input names a report, that report's sha256 must equal the one read.
- Just before the manifest is written, every bound file is re-read.  A changed sha256, or a newly appeared _v2, makes
  the export nonconforming ("chain evidence changed during the export").  There is no fallback to an older version.
- Outcomes:
  - a missing day label: nonconforming ("chain coverage pending", .nonconforming file names);
  - invalid or contradictory evidence: never conforming.
**Totals, per source (main, backup, union), each universe window once.**
- Window counts: expected, sampled, checked, conclusive (MISSING + NO_CERTAIN_MISS), and inconclusive.
- INCONCLUSIVE with verified certain misses: counted separately, with its groups.  Those windows are excluded from the
  tapes, and that is stated.
- Unchecked windows, by reason.
- core_groups and missing_certain_groups over the conclusive windows, and their ratio (null when the denominator is
  0).
- The backup's denominator is kept separate.
**Per exported item:** sampled or not, the per-source outcome, and the label's statement.
**Statements.**
- Sampling: one window per hour, the lowest sha256(str(window_ts)) of the hour's four (pm_chain_check.py:560); fixed
  and data-independent.
- Receive interval [W - 120 s, W + 2700 s]; core blocks [wts+10, wts+890).
- Scope: main = the dev namespace (every session); union = dev + second (every session).  This is not a statement
  about the selected session's or leg's tape.
- Lower bounds within conclusive sampled windows only, and the selection effect.
**Tests:**
- partial-day and multi-day universes;
- an entirely excluded day;
- filtered items;
- duplicate session and leg items;
- zero denominators;
- an absent or corrupt v2;
- a changed or newly preferred report;
- INCONCLUSIVE with verified misses;
- unchanged pre-selection totals under filtering;
- the current-run figures reproduced from copies of the day labels.

## B3 -- claim scope per use (approved at #179)
CLAIM_SCOPE becomes per use.  Binance exports say "only messages Binance sent and our connection received".

## F2 -- the main recorder's memory (non-blocking)
- Trigger: a planned restart when the main's non-reclaimable headroom falls below 40 MiB (62 MiB on 11-01, about
  -5 MiB/day).
- The resize outage resets it, and so does the soak's S4.

## Order
1. Build the F1, F3b, F4/B3 code and the F3a cap and peak instrumentation, with tests and an installer (the
   install_disk178 pattern).  Code review, then install.
2. If the operator approves A: the resize outage (closes S2).  Then measure the backlog: the F1 recompute, S2's
   union and peak_mib.
3. #180, then the declared soak.

## Questions for Astra (#179r1)
- Q1 Do R1-R5 stand answered?
- Q2 Are the caps (600 / 800 MiB with A, checked against the recorded peaks) and the assessed-hour rule an admissible
  capacity remedy and proof?
- Q3 Is the resize procedure safe?
- Q4 Anything that could lose or mislabel data, or endanger the recorders or the restore?

**#179r1: APPROVE WITH CHANGES** (Astra, header-verified, commit 32f99b8).  R1, R2, R4 and R5 are answered.  One
required change, 179r1-R1, to the resize gate (R3), adopted:
- Before the console stop, for BOTH old sessions, these must hold and be persisted:
  - the unit is inactive with no remaining unit processes;
  - the main exit succeeded (status 0);
  - the final manifest has clean: true and empty cleanup_errors;
  - the full clean-sink predicate holds (raw_capture.py:637-644): no failures or loss; accounting closed; no queued,
    inflight, pending or compression work; no live sink workers.
- Anything missing or failed HALTS the resize and is recorded as an incident.  Sink counters never stand in for a
  producer stop.
**Consequence (measured 11-01).**
- The running main recorder (rev6e, /home/ubuntu/rv4, bc2d6058) cannot pass this gate.  Its own stop record on 10-22
  says producers_stopped {"stop BIN_TRADE": false}, exit 3, clean: false.  Its feed-stop timeout is 2 s.
- The rev 7 package (/home/ubuntu/rv4_7b), which the aux runs, carries a main recorder with STOP_FEED_S 10 s within
  SHUTDOWN_TOTAL_S 170 s (the unit's TimeoutStopSec is already 180).  All 11 stopped aux sessions on rev 7 ended
  clean: true.
- So a main-recorder upgrade to rev 7 comes first, as its own planned transition whose rev6e stop is recorded as a
  known incident with its sink evidence.  It is designed and reviewed in #180.  The resize gate and S4 apply only to
  rev 7 stops.
Non-blocking, adopted:
- "Common gap" means the conservative interruption envelope.  Each recorder's interval is kept, and their
  intersection is reported separately.
- "No 2 GiB remedy" is withdrawn as an impossibility claim.  F3 stays open without A or another reviewed remedy, and
  the raised caps install only with A.
- peak_mib is planned instrumentation.  A missing reading is never a peak below the cap.  Signal 9 alone is not an
  OOM cause.

**#183 (PROPOSED, for design review): the peak measure, and the 2 GiB evidence.**  Found on the box on 2026-11-02,
read-only, while preparing the soak:
- **peak_mib cannot show headroom.**  It is the scope's memory.peak, which counts page cache charged to the scope.
  Segments reads three hours of chunks, more than its cap, so the cache fills the cgroup to the limit and the kernel
  reclaims it.  From 11-01 00:00 to 11-02 14:00, 36 of the 40 segments `result` records give peak_mib 300 = cap,
  30 of them `validated`.  On this host and workload the rule "recorded peak_mib below each cap" therefore failed
  nearly every hour, healthy runs included.  (Corrected at #183: that it fails on any host size was not shown.)
- **The 2 GiB host does OOM-kill segments.**  rv4-seg scopes failed with result 'oom-kill' on 10-20 (3), 10-21 (2),
  10-27 (1), 10-30 (6) and 11-01 (2; anon-rss 304,908 and 304,920 kB, i.e. at the 300 MiB cap; hours 2026110114 and
  2026110115 of S2 ended `unvalidated`, "run failed").  rv4-g10 had 17 OOM kills on 10-20 and none since.  run-r
  scopes (eligibility, pm_chain_check) hit their runtime limit 1-4 times on most days from 10-23 to 11-01, and
  rv4-union scopes 3 times (10-25, 10-28).
Proposal:
- P1 (instrumentation, segments_unit.py): in the same 2-s poll that reads memory.peak, also read the scope's
  memory.stat and keep the largest anon + kernel + shmem (the non-reclaimable formula of aux_mem_watch.py and
  soak_sampler.py), and read memory.events' oom_kill.  Record nonrec_peak_mib and oom_kills beside peak_mib, which
  stays recorded and is labelled cache-inclusive.  A missing reading stays unknown, never below the cap.
- P2 (pass rule): "recorded peak_mib below each cap" becomes "recorded nonrec_peak_mib below each cap", with zero
  OOM kills (journal and memory.events).  A 2-s sample can miss a short spike; the OOM count catches a spike that
  reached the cap.
- P3: nothing else changes: the caps, the admission accounting, the guards.  With option A the caps become 600/800
  automatically (stage_caps).
Questions: Q1 Is non-reclaimable (anon + kernel + shmem), sampled every 2 s, the right capacity measure?  Should the
pass rule keep a margin below the cap (for example 90 %) because of the sampling?  Q2 Given the OOM history, can
F3(a) plausibly pass on the 2 GiB host at 300/500, or should the record say plainly that the capacity certificate
needs option A?  (Option A remains the operator's decision.)  Q3 Should run-r and union runtime-limit stops count
against F3(a) like OOM kills?  They are missed work, not memory faults, and the deadlines already catch late
results.

**#183: APPROVE WITH CHANGES** (Astra, header-verified; a design to build only, F3 stays open).
- Q1: anon + kernel + shmem is a useful SAMPLED proxy, not an exact non-reclaimable peak (kernel includes
  reclaimable memory); no mandatory 90 % margin, which could not bound unseen spikes.
- Q2: a pass at 300/500 is logically possible but not a realistic planning assumption; plan for option A or another
  demonstrated remedy, and A guarantees nothing by itself.  The operator then approved A for one month (t3a.medium,
  2026-11-02; DESIGN_SOAK.md RZ).
- Q3: runtime-limit stops are recorded, non-blocking when the work meets its deadlines.
- 183-R1: the proxy and the OOM count are described as sampled observations and zero OBSERVED kills; the claim is
  limited to the measured workload, configuration and interval.
- 183-R2: a per-launch record (scope, launch id, exact cap from the launch command, polls and valid samples, the
  scope's memory.events, a terminal read after the end flagged only when it happened); explicit no-launch records;
  rv4-union in the OOM matching; kills counted once per scope from the unit results, the kernel records and
  memory.events.
- 183-R3: soak_check and the declaration changed together: every launched g10/segments attempt record needs valid
  ws_proxy_v1 evidence with max_b < cap_b in exact bytes; a missing, malformed or legacy record fails.
Built for the code review #185: segments_unit.py (ws_launch, ws_sample, ws_rec; the decision records carry `ws`),
soak_check.py (ws_problem; KERNEL_OOM_SCOPE; check_pipeline), soak_declare.py (f3.working_set, oom_scopes,
runtime_limit_stops, capacity_claim_scope).
- R5's tests also cover an unchecked day row against a checked report, and evidence that appears late.

**#179r2 (code review, commit b8d87c7): REVISE** (Astra, header-verified).  The installer, F1, B3 and the conditional
F3a caps passed.  Three F4 blockers, all answered in #179r3 (rv4_research.py):
- 179r2-R1, typed evidence.  A day label is validated against the schema pm_chain_coverage.py and pm_chain_check.py
  write:
  - 96 dict rows with integer window_ts covering the day;
  - boolean sampled, equal to the sampling rule, and boolean checked;
  - an unchecked row has a non-empty reason;
  - a checked row has exactly main, backup and union.  MISSING and NO_CERTAIN_MISS carry both counts (MISSING with
    certain misses, NO_CERTAIN_MISS without).  INCONCLUSIVE carries both counts or neither, since its early outcomes
    (inputs_expired, no_tokens) have none.  Counts are integers with 0 <= certain misses <= core groups.
  An invalid label contributes NO rows: its windows are counted only as unchecked "day label invalid", and no missing
  count is ever read as zero.  Malformed rows never raise.
- 179r2-R2, binding.  A v2 binds its base (file and sha256) in the disclosure, and the final recheck re-reads it.
  The report an item's selection used is bound too, with an absent one bound as None.  Every evidence file is hashed
  and parsed from one read.
- 179r2-R3, the export's use.  It is `use`, else that of every item.  A mixed list (in either order), a use outside
  USES, an item without a use, or an empty list without `use` is refused before anything is written.  A trade-tape
  export needs a finite universe with start < end even when no item remains; its disclosure is then the pre-selection
  one, with the same conformity rules.
Non-blocking notes, also adopted:
- A nested segments reason keeps the class of each sub-reason (`reason_classes`), so a tool part beside a floor
  failure stays visible.  The category is unchanged (the smallest class).
- `read` entries keep their original reasons, including in overridden exports.
Real data (read-only, 11-01): the 18 production day labels 10-14..10-31 (two of them v2) validate with no problem; 24
sampled windows a day; counts are absent only on the 99 inputs_expired INCONCLUSIVE windows.

**#179r3: APPROVE** (Astra, header-verified, commit 568f4b2).  R1-R3 closed, both F3b notes fixed, no required
changes.  Scope: installation only.  The capacity, backlog and soak proof stay open, and so does the #180 main-recorder
transition.  Two corrections to my #179r3 framing, adopted:
- The mutation tests change the evidence after the disclosure and before the events are written, not during the event
  iteration.  They still cover the interval between binding and the final recheck.
- The reason replay covers 10-16..10-31: its end, 11-01 00:00 UTC, is exclusive.  "10-16..11-01" in the #179r2 and
  #179r3 prompts was wrong.
**Installed 2026-11-01T19:41:48Z** by install_readiness179.sh (records:
/home/ubuntu/rv4prod_records/install_readiness179; rollback:
`bash /home/ubuntu/rv4_r179_incoming/install_readiness179.sh --rollback`).  Installed: union_windows.py
a2407f20, rv4_research.py 81653163, rv4_summary.py be31dd89, segments_unit.py 835aaaec.  The backups match the old
pins.  On the 1905 MiB host the caps in force are 300/500 MiB.
