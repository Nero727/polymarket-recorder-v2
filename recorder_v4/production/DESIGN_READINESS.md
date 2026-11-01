# Research readiness: the #177 blockers F1, F3, F4 and B3 (design for QMS #179)

Your #177 rulings: F1 (union republication), F3 (validation throughput, and tool-unassessed vs data-failed) and F4
(chain-check disclosure) block readiness, and F5 (storage) blocks the start.  F5 since 11-01: Drive 400 GiB (308 free),
labels gzip (#178, installed), the box 25 GB free (~35 h above the aux guard at the nightly low).  The soak machinery
(declaration, daily checker, staggered restart, report) is a separate design (#180), not here.  Measurements below are
read-only, from the box.

## F1 -- union republication: context-relevant dependencies
**Cause (measured from union_windows.py and its outputs).**
- A DECIDED result is already settled: revalidate() accepts added backup sessions that irrelevant() proves out of
  every context, and the runner skips the hour.
- An UNDECIDED result (any leg `unknown`) is recomputed on its backoff (6 h doubling, at most 7 d).  S1 has 274 such
  legs, permanently: backup ae2b052e predates session_boot.  Each recompute binds, for every listed backup session,
  its manifest (file:), its attribution (session_boot:), and every second-namespace seal file read while listing
  (Inputs._list binds each seal by sha256).  It also counts set_aside.after into the leg record.  So a new aux session
  (about two a day) or a new day's seal changes both dependency_digest and result_digest.  A new version follows, and
  the label is rebuilt (on 10-29: 80 label rebuilds against 20 first builds).
**Design.**
- Hour.backups() records, per listed backup session and over every (leg, X step) context of the result, whether it
  was ever NEEDED or only `after`/`excluded`:
  - `after`: its own-clock anchor is beyond the context;
  - `excluded`: attributed to another boot;
  - NEEDED: included, set aside as `before` (stop or next anchor), unattributed and reaching (unknown), manifest
    invalid or missing, or the next anchor that bounds a NEEDED open session's span (own_span's "anchor of X").
- After Hour.produce(), for every session that was never NEEDED, its keys leave `bound`: session_boot:second/
  session_<sid> and file:<raw>/second/session_<sid>/session_manifest.json.  It also leaves bound["listing:second"],
  which becomes the listing minus those sessions.
- Inputs._list() reads seals for DISCOVERY only and binds nothing.  A seal a NEEDED session's evidence uses is still
  bound by sealed().
- The leg record keeps set_aside.before_stop and before_next_anchor.  set_aside.after is removed (it was the only
  record of `after` sessions and changes with every new one).
- Unchanged:
  - revalidate(): the bound listing must still be listed, and every extra listed session must be provably irrelevant,
    re-derived from its CURRENT manifest and attribution at every revalidation (producer, label producer, reader).  A
    later session that becomes relevant (a changed manifest, a new attribution, a reboot) therefore invalidates the
    record on its next read, exactly as now.
  - publication on dependency_digest or result_digest;
  - the reader's recomputation (leg_tape).
- Audit trail, not digested: each run replaces union/session_<S>/.discovery/<H>.json with the listing it saw and, per
  excluded session, its classification, manifest sha256 and attribution.  Q1 asks whether that, plus re-derivation at
  every read, is the retained exclusion evidence you asked for.
- One-time cost: the tool sha256 changes, so every result is recomputed once (one version per hour, one label
  rebuild).  Then none, until relevant evidence changes.
- Tests (the World fixture):
  - a later aux session after S's stop, a new day's second seal, or a session on another boot: `unchanged`, no new
    version;
  - a later session whose manifest is changed to anchor inside a context: revalidate fails and the record is
    recomputed;
  - a crashed NEEDED session bounded by the next session's anchor: that session stays bound;
  - an undecided hour recomputed on its backoff with only later sessions added: `unchanged`;
  - every existing test passes.

## F3 -- validation throughput and the tool/data distinction
**Cause (measured, 10-22..11-01: segments_hourly.log and segments/decisions.jsonl).**
- Median validation lag per day was 1.5-4.3 h on the four days the aux was down, and 13-18 h (max 19.7 h, the
  last-chance is 20 h) on the five days it ran.
- 537 G10 admission deferrals in decisions.jsonl (its whole history).  Typical: need 986-1192 MiB against 819-932 MiB available.  need = the stage cap
  (500) + the recorders' headroom + the running capped scopes' unused headroom (177-385: labels, union, chain check)
  + the 300 MiB host reserve.
- 6 segments OOM kills at the 300 MiB cap on 10-30.
- 30 windows unvalidated over the run.  The cause is memory on a 2 GiB t3.small with both recorders running.
**(a) Capacity.**
- Option A, recommended: t3.small -> t3.medium (4 GiB, same vCPUs; about +$17/month, the operator's decision).
  - It is one stop/start, which restarts both recorders.  It is done as the planned staggered restart below and also
    closes S2.
  - Expected: MemAvailable ~3 GiB, so G10 admission passes with every other scope running.
  - Afterwards, an F2 option: raise the main recorder's MemoryMax (a separate reviewed change).
- Option B, software only: one shared heavy-job queue (labels, union, chain check, summary, stage 3, segments/G10) so
  that G10 admission never counts other scopes' headroom.  Measured available with nothing else running is
  ~930-1000 MiB against a need of ~807, so it is marginal and not robust.  Rejected unless A is refused.
- Either way, the soak's daily checker (#180) records, per day: validation lag (median, max), deferrals, OOM kills,
  unvalidated hours, label lag against the 22 h deadline, and the union backlog after a session closes.
  - S3 gains the criteria: every hour validated within 20 h, no pipeline OOM kill, and labels for every hour by its
    deadline + 6 h.
  - Unvalidated items are reported, never recovered silently.
**(b) A machine-readable reason category on every non-eligible item** (rv4_research.select, export, rv4_summary; the
labels are unchanged).
- `reason_category` is one of:
  - `integrity`: any input or the label invalid;
  - `assessed_failed`: at least one reason is a predicate evaluated on the data that failed;
  - `not_assessed`: every reason is a tool failure, backlog or pending input.
- assessed_failed reasons:
  - admitted=failed (no admitted segment: quarantined epoch);
  - epochs=failed (unknown_ns > 0);
  - chain_check_main/_union failed (MISSING: certain misses);
  - coverage_dev or coverage_second failed (session not ok);
  - seal failed (the session seal is not complete);
  - union leg not_eligible (residue, a segment over 600 s);
  - segments_result failed with status validated and every unqualified reason "G10 coverage below the floors ...";
  - segments_gate failed with a blocking reason (clock step or reversal, overlapping epochs, missing chunks);
  - bin_windows failed (gap, no_predecessor, no_successor);
  - segments unvalidated "inventory incomplete" or "context hour missing" (capture or box data, not the tool).
- not_assessed reasons:
  - segments unvalidated "not validated within 20 h ...", "run failed", "not reported by segments", "not inside the
    view";
  - unqualified "no G10 evidence", "G10 deferred: memory", "G10 run failed ...";
  - union_record missing ("no union record yet");
  - seal_second or seal missing (the Drive copy is not listed yet);
  - chain_check missing (sampled, no result before the day label);
  - bin_windows missing because the segments gate is unvalidated.
- A reason outside this table is `unclassified`, and the export records it.  A test replays every reason string
  observed in production labels 10-16..11-01 and requires a category for each.
- Exports list the category per excluded item.  Daily summaries count items by (state, reason_category) and
  exposure by category.

## F4 -- chain-check disclosure bound to every trade-tape export (rv4_research.export)
Every trades_tape_main or trades_tape_union export manifest gets a `chain_check` section:
- sampling: one window per hour, fixed by pm_chain_check.py.  Of the hour's four windows it is the one with the
  lowest sha256(str(window_ts)): deterministic, independent of the data.  The receive interval is
  [W - 120 s, W + 2700 s] with core blocks [wts+10, wts+890).
- coverage labels: the pm_chain_coverage_<D>.json of every day the export's windows touch, with file and sha256 (the
  _v2 file when it exists).  A missing day label makes the export nonconforming ("chain coverage pending"), so there
  is no conforming trade-tape export without its report.
- totals over the export's interval, per source (main, backup, union), from those labels:
  - expected windows, sampled, conclusive (MISSING + NO_CERTAIN_MISS), inconclusive, and unchecked (not sampled,
    before start, no result);
  - core groups and certain misses over the conclusive windows, and their ratio;
  - the backup's own denominator kept separate.
- per exported window: its sampled status and outcome (or `not_checked`).
- statement: "certain-miss counts are lower bounds within sampled conclusive windows; no rate is stated for unsampled
  windows, the day or the market.  Selection: a sampled window with a certain miss is excluded from the trade tapes,
  while unsampled windows stay eligible as not_checked; a checked-only study must select that stratum explicitly and
  still cannot claim complete trades."
- The current-run figures (main 371/162,256 = 0.229%, union 236/162,256, 87/168 conclusive windows MISSING, 17/185
  inconclusive) are reproduced from the day labels by a test on a copy.

## B3 -- claim scope per use (your #176 note)
CLAIM_SCOPE becomes per use.  Binance exports say "only messages Binance sent and our connection received"; the
Polymarket uses keep theirs.

## F2 -- the main recorder's memory (not blocking; your #177 ruling)
- Trigger: plan a staggered restart when the main's non-reclaimable headroom (aux_mem_watch's figure, 62 MiB on 11-01,
  about -5 MiB/day) falls below 40 MiB, or before the soak starts, whichever is first.
- The soak's day-4 restart (S4) resets it again.

## Order
1. F1, F3b and F4/B3 code, with tests and an installer of the install_disk178 pattern.  Code review, then install.
2. Option A (if approved by the operator) as the planned staggered restart.  It closes S2.  Watch the one-time union
   and label recompute and the S2 union backlog clear, which is the F1 and F3 capacity proof.
3. #180, the soak machinery, then the prospective soak.

## Questions for Astra (#179)
- Q1 F1: is excluding never-NEEDED sessions from bound and from the result (re-derived at every read, audit file
  undigested) sound?  Does anything admit stale evidence or miss a newly relevant session?
- Q2 F3a: is the capacity option A, measured as above, an admissible remedy, and are the added S3 criteria enough to
  demonstrate it?
- Q3 F3b: is the category table right?  Is any reason misfiled?
- Q4 F4 and B3: are the disclosure contents and the nonconforming rule right?
- Q5: anything that could lose or mislabel data, or endanger the recorders or the restore?
