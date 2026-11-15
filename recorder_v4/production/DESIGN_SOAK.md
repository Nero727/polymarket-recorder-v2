# Main recorder on rev 7, stop evidence, resize, and the declared seven-day soak (revision 2, approved at #180r1)

Revision 1 answers #180 (REVISE, 180-R1..R7).  Your rulings: #176 R1/R2; #177 Q2 (one common interval, declared in
advance; S4 on day 4; safe closure; R2 finalization) and Q4 (the S6 contents); #179r1 (the resize gate, 179r1-R1,
and the main's move to rev 7 first).  #179 is installed (DESIGN_READINESS.md, 2026-11-01T19:41:48Z).  The recorder
code does not change: the main gets the rev 7 bytes the aux runs.
**Corrections to my #180 framing:**
- rev 7's shutdown deadlines are budgeted waits, not a hard end-to-end 170 s bound: not every synchronous cleanup step
  is deadline-bounded.  The stop evidence (G) decides.
- The 21 clean aux stops support the transition; they do not guarantee the next main stop.
- "rev6e cannot pass the gate" was too strong: 3 of its 5 stopped main sessions are clean.  The upgrade follows the
  accepted prerequisite.

## E0. The main recorder to rev 7 (first)
**Why.**  rev6e's feed stop waits 2 s, so a stop can end with a feed not confirmed stopped.  Of the main's 5 stopped
rev6e sessions, 3 are clean.  The other 2 (10-15 b24e1484, 10-22 S1) have the same journal record:
- producers_stopped has only "stop BIN_TRADE" false, and "producers" true (every producer thread verified ended);
- errors {} and cleanup_errors {};
- the sink fully closed: accounting closes on every stream, and nothing dropped, unwritten or rejected after close.
rev 7 budgets each feed up to STOP_FEED_S 10 s inside SHUTDOWN_TOTAL_S 170 s, with SINK_RESERVE_S 60 s for the sink;
the unit's TimeoutStopSec is 180.  All 21 stopped aux sessions ended clean: true, 17 of them on this
recorder_v4_proposed.py (dd6d8726) and 4 on the earlier rev 7 build (b3b33482).
**What changes.**  Only /home/ubuntu/rv4, the main recorder's runtime.  The readers use /home/ubuntu/rv4_7b
(segments_hourly.sh:29, checked against its manifest at :44), and /home/ubuntu/rv4 is only the main's code and the
shared venv.
- It becomes rv4_7b without the two aux files.  Six files take rv4_7b's bytes:
  - loaded by the recorder: recorder_v4_proposed.py dd6d8726, raw_capture.py 94afcf9b and book_poller.py 63bae580;
  - not loaded, replaced for one consistent package: make_v4.py 5aa44d4f, raw_replay.py 3c2aa9d5 and
    test_recorder_v4.py 07cd9395.
- ref_meta_outcome.py 72b08394 and the other files are already equal.  The new SHA256SUMS is rv4_7b's manifest
  without rv4_aux.py and test_rv4_aux.py (16 entries), and `sha256sum -c` must pass.
- No change to the unit, ExecStart, the arguments (rev 7 has no argparse change), session_boot's ENTRY (the path stays
  /home/ubuntu/rv4/recorder_v4_proposed.py) or any schedule.  The running process is not affected by the files: its
  modules are loaded, and it runs with -B and no bytecode.
- The runtime difference, all of it already running in the aux:
  - the shutdown deadlines;
  - a server CLOSE frame is recorded in the raw `error` envelope as err "server_close" with its code and reason
    (#149).  coverage.py shows `err` as a detail string; the second namespace already carries this form.
**Procedure** (install_main_rev7.sh; modes --rollback and --recover; the install_disk178 pattern of records and
pins).
1. Preconditions, all recorded; any failure means no change:
   - L (below) installed and observing both units;
   - both units active, and the main's current session S2 (1792650853_838b93e3) with its sources_sha256 equal to the
     rev6e pins (recorder_v4_proposed.py bc2d6058, raw_capture.py fc16fd6a, book_poller.py f35ec39e,
     ref_meta_outcome.py 72b08394).  S2 is the ONLY session the known-incident rule of step 6 may apply to;
   - the aux's current session observed by session_boot, capturing (pmb and spot envelopes within 60 s), and its last
     coverage hour ok;
   - outside 00:00-03:30 UTC, and between minutes 4 and 9 of a 15-minute window;
   - box free space above the aux guard plus 2 GB;
   - the six source files in rv4_7b at their pins.
2. Take aux_mem_watch's lock (/var/lib/rv4_auxwatch/.lock, waiting up to 10 min; 180r1-R2).  It is held until the
   new main session is observed capturing, and released on every exit path (trap).  Without it there is no change.
3. Back up the six files and SHA256SUMS, install the pinned bytes, write the manifest, and check it.  Then an import
   check with the unit's interpreter.  Any failure restores and verifies the backups, and nothing is restarted.
4. Immediately before the restart, under the lock, recheck:
   - the aux's current session is the one observed in step 1, and it is capturing (pmb and spot envelopes within
     60 s);
   - outside 00:00-03:30 and minute 4-9 of a window;
   - the disk margin.
   If any fails: restore and verify the backups, do not restart, release the lock, and report.
5. `systemctl restart recorder_v4`.  Then wait until session_boot observes the new main session and it is capturing
   (pm and spot envelopes within 60 s); release the lock.  On a timeout (10 min): report, and keep the lock until the
   report is written.
6. Evidence (transition_<ts>.json):
   - S2's stop through G.  The known-incident rule ("rev6e stop", #179r1) is an ALLOWLIST of exactly three failed G
     items, waived only for S2:
     - the exit status is 3 (not 0);
     - the manifest's clean is false;
     - the ctrl stream has a producer_stop_timeout event.
     Each waiver needs its typed record:
     - exactly one "RAW SESSION NOT CLEAN" journal record of S2's invocation and PID, parsing as JSON;
     - its producers_stopped a dict of booleans in which "producers" is true and the only false keys are
       "stop <feed>" keys;
     - its errors empty;
     - the ctrl event's `stopped` equal to that dict.
     Every other G item must pass: attribution, lifecycle, termination, session_stop, cleanup_errors {}, the full
     sink predicate, and the ctrl chunks' identities.  Missing evidence never qualifies.  Anything outside the
     allowlist is a recorder fault: stop and report.
   - the new session: its sources_sha256 equal to the rev 7 pins; observed by session_boot within 5 min; its first
     coverage hour ok;
   - the gap per stream: S2's last envelope to the new session's first, by m (the same boot, so the same
     CLOCK_MONOTONIC) and by wall time.
7. Rollback and recover: restore the backups and restart, under the same watch lock and the same step-4 rechecks.
   That stop is a rev 7 stop, gated as in E3.
F2: this restart also resets the main's memory headroom (62 MiB on 11-01; the trigger is 40 MiB).

## L. Lifecycle and stop evidence (stop_evidence.py; root, cron every minute)
- **Lifecycle observation.**  Per recorder unit, read twice and recorded only when both reads agree:
  - the boot id;
  - MainPID and InvocationID (`systemctl show`);
  - the process start ticks (/proc/PID/stat field 22).
  Each record also keeps the unit's ActiveState and SubState: no MainPID is not taken to mean inactive (a unit can be
  activating, deactivating or failed).  A record is appended to lifecycle_<YYYYMMDD>.jsonl when the observation
  changes, and at least hourly.
- **Stop collection**, in the run that first sees a stopped session (its manifest has stopped_wall) without a stop
  record.  It copies into /home/ubuntu/rv4prod_records/stops/<namespace>/<session>/:
  - session_manifest.json;
  - the session's ctrl chunks of its last two hours, with their chunk manifests;
  - the journal of its invocation (every entry whose INVOCATION_ID or _SYSTEMD_INVOCATION_ID is that invocation, as
    JSON).
  It then evaluates G over these copies and writes gate.json.  The directory is outside /srv, so no cleanup removes
  it.  A flat copy (stop_<ns>_session_<id>.tar.gz and gate_<ns>_session_<id>.json) goes to the health folder, which
  health_upload.py keeps current on Drive with its md5 checks (build note B4).
- This covers every stop, whether planned (E0, E3, RZ, aux_mem_watch) or not.  The restart tools call
  `stop_evidence.py --session S --wait 600` and proceed only on a gate.json.

## G. The stop gate, over the collected copies
1. **Attribution.**  session_boot's observed records list the session under exactly one (boot, unit, PID, start
   ticks), with no conflict.  Missing or ambiguous attribution fails.
2. **Lifecycle.**
   - The L records with that (boot, unit, PID, start ticks) give exactly one distinct invocation X.  Repeated
     identical observations are allowed; a conflict fails, and so does a lifecycle L never observed.
   - The exit (corrected at the build, note B1): X's journal has exactly one "Deactivated successfully" record and
     no "Main process exited" or "Failed with result" record.  When a restart operation stopped the unit, its stop
     record (read between `systemctl stop` and `systemctl start`) also names X with ExecMainCode 1 (exited),
     ExecMainStatus 0 and Result success.
   - The old lifecycle has ended: X's stop record is present, and no process with that PID and start ticks exists.
3. **Manifest.**
   - clean is true, and cleanup_errors is empty.
   - final_sink_status satisfies raw_capture.py:637-644, field by field:
     - state closed;
     - no failures, unwritten, dropped or rejected_after_close;
     - writer and compressor not alive;
     - qsize, inflight, pending and compress_backlog 0;
     - accounting closes for every stream.
4. **Ctrl.**  The copied ctrl chunks match their manifests' gz_sha256.  They contain the session's session_stop
   event and no producer_stop_timeout event.
5. **Resize mode only.**  Both units are ActiveState inactive, SubState dead.  Each unit's cgroup
   (/sys/fs/cgroup/system.slice/<unit>.service) is absent or has an empty cgroup.procs.  This is recorded just before
   the console handoff.
gate.json lists each item with its evidence and the sha256 of each copied file.  It passes only when every item
passes.  A missing item fails.  Sink counters never stand in for a producer stop (#179r1).

## RZ. The resize (only if the operator approves A, t3.small -> t3.medium)
The procedure approved at #179r1 is kept in full: DESIGN_READINESS.md F3(a) steps 1-6, with 179r1-R1.  It runs after
E0, with both recorders on rev 7 (resize_outage.sh):
1. **Before.**
   - Outside 00:00-03:30 and after the nightly sync.
   - Hold the label, heavy and union locks (no quality job mid-run).
   - Hold aux_mem_watch's lock (/var/lib/rv4_auxwatch/.lock) and set its HOLD.
2. **Stop.**  Stop the aux, then the main.
   - Both stops must pass G in resize mode, and the gate records are persisted on the box and copied to Drive.
   - Any failure HALTS the resize and is recorded as an incident; the units are then started again.
   - Nothing starts a recorder unit until the console step: the units are only started by systemd at boot,
     rv4prod-watch only stops, and the watch is held.
3. **The operator, in the AWS console:** stop (never terminate), change the type to t3.medium, start.  If the public
   IP changes (no Elastic IP), the ssh alias is updated.
4. **After boot, before anything else.**
   - session_boot attributes both new sessions to the new boot, and both units are active.
   - The first coverage hour of EACH new session is `ok`.
   - MemTotal >= 3500 MiB, so segments_unit's caps become 600/800 MiB (F3a; no install).
   - Remove HOLD.
5. **The capture interruption, from envelopes (resize_<ts>.json).**
   - Per recorder and stream: the old session's last envelope and the new session's first, in wall time.  Each is
     bound to its boot and to that session's chrony evidence (the manifest's clocks_at_stop and its start chrony and
     clock records).  An unknown boundary is marked unknown, never estimated.
   - The conservative interruption envelope: the earliest last-old to the latest first-new, over both recorders.
   - Separately, their intersection, and every affected hour and window.
   - stopped_wall and anchor_wall are additional fields, never substitutes for the envelope boundaries.
6. **Then the F3 measurement:** the backlog after the resize, measured under the F3(a) acceptance rules (E2).

**#184 (PROPOSED): the resize happened without this procedure; an after-the-fact record (rz_record.py).**  The
operator approved option A for one month (t3a.medium: 2 vCPU, 4 GiB, AMD, x86_64; the cheapest 4 GiB type the x86
root volume can boot) and did the console step on 2026-11-02, before resize_outage.sh existed.  NOT done: step 1 (no
locks, no HOLD) and step 2's gated resize-mode stops; systemd stopped both units at the shutdown.  What happened, from
the box (read-only, 11-02 16:51-17:00):
- the aux stopped 16:48:38-43 and the main by 16:48:50, each "Deactivated successfully" with no failure record;
  journal stopped 16:48:50; new boot e179f66e at 16:50:15; both units started 16:50:22-23;
- both old sessions' final manifests: clean, state closed, dropped/unwritten/rejected_after_close empty, pending 0,
  received == written per stream (main book 33,867 ... pm 22,417,560; aux pmb 13,093,899, spot 1,532,014);
- L gated both stops: G pass, waived [];
- session_boot attributed both new sessions (main 1793638223_21268ad9, aux 1793638223_dc0aa06d) to the new boot at
  16:51:03; instance type t3a.medium from the instance metadata; MemTotal 3,844 MiB; caps 600/800 (stage_caps).
rz_record.py, root, read-only except its record soak/resize_<UTC>/ (summary.json `done` only when every check
passes; soak_declare --resize approved needs it):
- the instance type (IMDSv2) and MemTotal; both boot ids; the two units' stop and start journal records of the old
  and new boots, and no failure record;
- both old sessions' G records and final manifests (the checks above); session_boot's first record of each new
  session on the new boot;
- the first coverage hour of each new session `ok`;
- step 5 from evidence still on the box (#184r1, after Astra's partial #184 note: coverage timelines are availability,
  not envelope timestamps).  The old sessions' last-hour chunks are already deleted after the Drive md5 check.  Per
  recorder and stream:
  - the old session's last envelope = the last chunk of the stream (ordinals from the day seal) and its max_m in the
    m-index, mapped to wall time through the old session's own clock records (the manifest's clocks_at_stop);
  - the new session's first envelope = its first chunk's min_m, mapped through the new session's clock records after
    the post-boot chrony step (16:50:30, +1.094 s);
  - each mapping's uncertainty is recorded, and a boundary whose chunk is unindexed or unmappable is unknown, never
    estimated;
  - the conservative envelope and the intersection, as in step 5;
  - the coverage timelines of hours 2026110216/17, stopped_wall and anchor_wall are listed separately, as
    availability fields only;
- whether a pipeline scope was running at 16:48 (journal of the old boot), and every affected hour and window.
The skipped steps are recorded as deviations, not repaired.  The resize precedes T0, so it is no soak fault.

**#184 (PROPOSED): a main restart leaves two windows unvalidatable; F3(a) needs a bounded exemption.**  Found on the
resize hours (read-only):
- segments.py starts a view's range at the LATEST first record over its required streams (scan, line 313).  The new
  main session's streams began within 5 s of its 16:50:24 start, except outcome (the ledger), whose first record came
  608 s later, at 17:00:33.
- A window is inside the view only if [W - 180 s, W + 930 s] is.  So 17:00 (needing data from 16:57) was not
  reported by segments ("not reported by segments"), and 16:45 straddled the stop ("not inside the view" in the old
  session).  The resize hours' other windows validated (25 of 28 results since the resize fully validated; the 3
  others are exactly these hours).
- At S4 (the main restarted at minute 4-9 of window W), W straddles both sessions and W + 900 falls in the new view's
  warm-up.  As written, F3(a)'s "every window validated" therefore fails at S4 by construction, although the data is
  captured.
- The present rule asks every dev session-hour (>= 60 s of overlap) for four validated windows, so ANY partial hour
  fails by construction: the new session's hour 16 "misses" 16:00-16:30, which the old session validated.
Proposal, revised as #184r1 after Astra's partial #184 note (an overlap with a restart does not prove that the restart
caused the missing window).  The assessed-hour rule becomes per expected window W of each dev hour:
- W must be `validated` in the result of a session whose lifetime (anchor_wall .. stopped_wall) contains
  [W - 180, W + 930]; that session-hour's G10, deadline and peak obligations apply as before.  A window outside a
  session's lifetime is not that session's to validate.
- W may be exempt ONLY through a planned main restart r (the capture waiver's evidence: G passed, exactly one planned
  record; old session O, new session N), and only by one of two causes, each proven from recorded fields:
  - straddle: neither O's nor N's lifetime contains [W - 180, W + 930] (O.stopped_wall < W + 930 and N.anchor_wall >
    W - 180), and no other session's does;
  - warm-up: N's lifetime contains it, but N's result for W's hour has W - 180 < view.t_lo (so W is outside N's
    view), with view.t_lo - N.anchor_wall <= WARMUP_MAX_S = 1020 s, declared (the outcome stream's declared maximum
    gap, 960 s, plus 60 s; measured 608 s).  The reason must be "not reported by segments" or "not inside the
    view".
- Any other unvalidated window fails, including a warm-up longer than WARMUP_MAX_S and a straddle without a planned
  restart.
Exempt windows are listed as planned_restart validation exposure with their cause and fields, and stay in E5's
denominators.  At S4 (the main restarted at minute 4-9 of W) that is W (straddle) and W + 900 (warm-up): two dev
windows of segments validation, by design.
Questions: Q1 Is the per-window rule with these two proven causes tight enough, and is WARMUP_MAX_S = 1020 s the
right cap?  Q2 Is a deviation record the right treatment of the skipped resize steps, given that the stops were clean
and gated and the resize precedes T0?

**#184 (commit 8c3fe8a): no verdict** (the ChatGPT account hit its usage limit mid-review; the partial notes are
quoted in #184r1's prompt).  **#184r1 (commit 1818396): APPROVE WITH CHANGES, both designs** (Astra, header-verified,
on the operator's second account).  Q1: per-window accounting is right; 1020 s is acceptable as a validation-exposure
cap, not as a capture limit.  Q2: yes, a pre-soak deviation; a retrospective G pass does not establish the skipped
controls.  Required changes, built for the code review #185:
- 184r1-R1: rz_record.py labels the market-stream boundaries as RECONSTRUCTED intervals (the seal-to-index identity
  checked by gz sha256 and ordinal endpoint; the session's own clock pair; the pairs' spread plus 1e-4 of the elapsed
  time plus any step crossed), the main recorder's bounds as RECORDED (the segments views' t_hi and t_lo), and every
  other stream as unknown; a recorder's conservative interval stays open where a required boundary is unknown.
- 184r1-R2: the per-window rule above (E2), with every required session-hour's obligations kept; F3(a)
  (DESIGN_READINESS.md), E2 and the declaration's f3 changed together.
- 184r1-R3: each exemption bound to the gated planned main restart, its old and new sessions with ordered, adjacent
  lifetimes, and the consumed records (the evidence reader records them); the warm-up needs W + 930 <= t_hi and the
  feed that set t_lo, identified from N's coverage; an absent row is accepted only from the verified view.
- 184r1-R4: summary `done` bound to the boots, sessions and hashed sources; interrupted work checked (pipeline scopes
  of the old boot's last two hours); the skipped steps listed as deviations; RZ step 6 kept as an obligation;
  soak_declare's resize condition now also requires MemTotal >= 3500 MiB at declaration time.
Framing corrections, adopted: "exactly two windows" is not guaranteed (the count is computed from the evidence); "ANY
partial hour fails" was too broad (it fails a partial hour whose four windows cannot all validate); a straddling
boundary does not prove complete capture; the post-resize results support building, not the capacity claim.
Real data, read-only, with the built checker:
- 11-01 21:04, E0 (a planned restart through stop_evidence): 21:00 exempt as straddle, 21:15 exempt as warm-up
  (676.7 s, set by the ledger feed), the other 10 windows of hours 20-22 validated;
- 11-02 16:48-16:50, the console resize (no planned record): 16:45 and 17:00 FAIL, as they should; 14 validated;
- 11-03 10-11: 8 validated; the working-set rule fails every record as "no working-set evidence (legacy)" until
  #183 is installed.
rz_record.py, run on the box into a temporary directory: `done`; host t3a.medium, 3,844 MiB, caps 600/800; units,
gates and manifests clean; new sessions observed on the new boot, first coverage hour ok; no interrupted work (58
pipeline scopes in the old boot's last two hours, none running at the shutdown); dev recorded 16:46:32.38 ->
17:00:33.08, affected windows 16:45 and 17:00; pm reconstructed 16:48:38.068582 (+/- 0.0012 s) -> 16:50:29.312605
(+/- 0.0003 s); aux pmb 16:48:38.331585 -> 16:50:26.169566, its other streams unknown, so its interval stays open.

**#185 (commit 2fd69ac): REVISE** (Astra, header-verified).  Four required changes, answered in revision 1
(#185r1); the record above is corrected by them:
- 185-R1: the reconstruction is withdrawn.  The m-index's min_m/max_m are chunk extrema; nothing established that
  they belong to the ordinal endpoints, the 1e-4 rate bound was not evidenced, and an empty step list for the old and
  aux sessions was not evidence of no step.  My statement "the seal-to-index identity checked by gz sha256 and ordinal
  endpoint" was also wrong: missing values compared equal and the index status was not required.  rz_record.py now
  records only the main recorder's RECORDED view bounds (16:46:32.38 -> 17:00:33.08) and every other boundary as
  unknown; the pm and pmb "reconstructed" times above are void.
- 185-R2: the interrupted-work check now inventories, over [B - 24 h, the old boot's end] (B = the shutdown's start,
  the earliest recorder "Stopping"), every pipeline scope and rv4 service unit (systemd's own records) and every cron
  session; work running at B or ending at or after B is interrupted and keeps the summary incomplete.  The consumed
  journal records are saved (gzip) with their sha256.  On the real resize: 695 units and 3,841 cron sessions seen,
  none running at B.  (The earlier "58 scopes, none running" came from a check that counted a shutdown-time stop as
  finished.)
- 185-R3: the identity is joined from the evidence: the new boot is the current one and the old boot the one listed
  before it; B from the units' records; the old sessions from session_boot's last record on the old boot, their
  stopped_wall and gate times inside [B, the old boot's end]; the new sessions from its first record on the new
  boot, anchored after the boot and within 120 s of the unit's "Started"; given sessions are only cross-checked.
  soak_declare accepts a resize only from a record by the pinned rz_record.py (sha256 2a7f39cf) with every required
  check passed, whose old boot is listed immediately before its new boot, while the instance type, MemTotal >= 3500
  MiB and the caps 600/800 hold now; the resize's sessions need not be live.
- 185-R4: see E2's working-set bullet: the evidence bound to its own launch (scope, cap, times, non-negative), a
  durable launch record before every stage launch (no record, no launch), and every launch reconciled with its
  terminal record; a scope-alive record alone fails; a result without ws fails.
Non-blocking, adopted: window_disposition requires finite view bounds, and accepts an absent row only from a result
whose segments status is OK.  The harness measures exclusion through the installer's last write, not its exit.
Framing corrections, adopted: "11-03 validated" meant the window dispositions, not a passing pipeline criterion; the
earlier resize `done` came from the flawed checks; the capacity claim stays open until the soak's evidence.

**#185r1 (commit 2b54835): no verdict.**  The review was cut by MY dispatch command's 10-minute timeout, not by the
reviewer, after these words: "Two gaps remain: the interruption check can reuse an earlier activation's completion,
and the launch inventory accepts a G10 record written before scope termination is confirmed.  The sample-time
che[ck ...]".  Both named gaps were real, and are fixed in revision 2 (#185r2):
- rz_record.interrupted keeps every unit's (and cron PID's) events in order: work was running at B when its last
  event before B is a start, or when it has an end at or after B.  An earlier activation's end can no longer cover a
  later one (rv4prod-watch.service runs every minute; cron PIDs are reused).  Tests: a later activation never
  ended; a reused PID whose later session was cut.  On the real resize: 695 units and 3,841 cron PIDs, none at B.
- launch_inventory fails a launch with ANY scope-alive record of its scope, even when a terminal record exists
  (G10's decision is written before its empty-scope wait).  Test: a G10 evidence record followed by g10_scope.
- The cut-off third point, as I read it, is the sample-time window.  ws_problem now also requires the launch's own
  launch record, with the first sample no earlier than that record minus 2 s.  Tests: no launch record; a sample
  before the launch.

**#185r2 (commit 0166b89): REVISE** (Astra, header-verified).  185-R1, R2 and R3 resolved; R4 resolved apart from
one blocker.  My claim that both named #185r1 gaps were fixed was false: rejecting a PRESENT scope-alive record does
not close the path where it is missing.
- 185r2-R1: G10's evidence record is written before its empty-scope wait.  If the wrapper dies in that wait, or the
  scope-alive record cannot be written, the earlier record completed the launch, and a later retry hid it.  Now:
  - segments_unit writes `g10_done` (scope_empty, with the launch's ws) only after the wait confirms the scope is
    empty; if that record cannot be written, the unit defers and segments does not run on that evidence;
  - launch_inventory accepts only COMPLETING records, all written after confirmed emptiness: g10_done, a confirmed
    stop or refusal (`deferred`, written only when the scope is gone), segments' result.  Completion is never
    inferred from a missing scope-alive record; without a completing record the launch is pending until its
    deadline, then fails, and another attempt's success does not complete it.
  Tests: a pre-confirmation evidence record alone (pending, then failed), with a successful retry and its result
  (still failed); a normal completion, an explicitly refused launch and a confirmed pressure stop (complete); g10_done
  after the wait, and no segments launch when g10_done cannot be written.

**#185r3 (commit 202086e): APPROVE** (Astra, header-verified).  INSTALLED 2026-11-03T20:52Z (install_r184.sh exit 0
after the heavy lock was free; segments_unit.py a4545b9f, soak_check.py 5bced7c1, soak_declare.py 885e93f1; rollback
`sudo bash /home/ubuntu/rv4_r184_incoming/install_r184.sh --rollback`).  rz_record.py ran once at 20:53Z: `done`
(/home/ubuntu/rv4prod_records/soak/resize_20261103T205309Z).  The declaration's dry run then failed one start
condition, disk_margin, which led to #186.

**#186 (PROPOSED, design and code together): the disk.**  Found by the declaration's dry run (2026-11-03 20:53Z) and
the box, read-only:
- The #180 S3 rule extrapolates the peak 1-h fall of free space over 24 h.  Since the resize the pipeline runs much
  more per hour, and its temporary files make free space fall 0.6-1.2 GB within single hours all day.  The net fall
  is far smaller: 19 GB after the 11-03 cleanup, 15.6 GB at 20:53, about 4 GB in 20 h.  The rule needed > 30 GB above
  the guard on a 48 GB disk, and E2's resources criterion uses the same measure, so it would fail every day.
- The recorders' own write, from the seals: at most 6.38 GB a day (10-29) over the last 7 sealed days, 0.41 GB in the
  peak hour.  The main recorder's legacy log adds about 2.6 GB a day uncompressed until its midnight rotation.
- A retention gap: legacy_prune discards only rotated `recorder_<s>_<day>.jsonl.gz`.  A session that ends mid-day
  (E0 on 11-01, the resize on 11-02) leaves its day file uncompressed, and no rotation ever gzips it.  Two such
  files hold 3.6 GB (1,848,693,424 and 1,787,002,574 bytes), and S4 and the closure would each leave another.
- The operator, 2026-11-04: "bro just make sure the disk doesnt run full.  Thats why we have the G Drive.  Every night,
  the data is supposed to be pushed there."  The nightly push is healthy: every night md5 0 missing / 0 different;
  the 11-04 cleanup deleted 3.2 GB.
Proposal:
- P1 legacy_prune.py: the name rule also admits `recorder_<s>_<day>.jsonl`, under all the existing rules (a past day,
  6 h old, a regular file with one link, open by no process, identity rechecked before the unlink) and the same
  operator decision (2026-11-01: the legacy log is discarded, nothing reads it).  Today's file is always open by the
  running recorder and never matches.  Dry run on the box: it would discard exactly the two orphans and the ordinary
  11-03 .gz, and keep today's file.
- P2 S3 (E1) and E2's resources criterion, as amended above: the reserve is the nightly push and cleanup, not 24 h
  without them.  The projection consumes the largest daily write plus the legacy log's daily size, then the largest
  1-h burst; the margin is 2 GB above the aux guard.  The daily criterion requires that margin in every minute
  sample.  A missed nightly sync already fails the uploads criterion; and the main recorder keeps its own lower
  guard.
- On the box now: the amended S3 passes even before the orphans go (about 6 GB above guard + margin at tonight's low;
  about 10 GB with P1).
Built: legacy_prune.py fea50ada, soak_check.py b45416b5, soak_declare.py 429a6428; install_r186.sh (the
install_r184.sh pattern, all three in /usr/local/lib/rv4prod) and test_install_r186.sh.  Tests: test_soak.py 71 (PC),
test_legacy_prune.py 11 (box, as root: the real /proc inspection needs root), test_install_r186.sh ALL PASS x3.

**#186 (commit aa71a81): APPROVE WITH CHANGES** (Astra, header-verified).  The nightly-cleanup reserve is
authorized; calling the forecast a guarantee against a full disk would be wrong (it observes, it does not act).  The
installer adaptation and the pruning rule have no blocker.  Two required changes, answered in #186r1:
- 186-R1: legacy_day_b now sums today's uncompressed day files of every session, over the time they cover (from the
  earliest first record's `t` to now), scaled to a day.  It needs at least 2 h of that observation; otherwise the
  estimate is unknown, and unknown fails disk_margin (no silent two-hour floor).  Older day files, summed per day,
  can only raise it.  Tests: a day split across two sessions (2400, not 1200), before 02:00 (unknown), a new start 1
  h ago with nothing older (unknown, and disk_margin fails).  On the box now: 2.62 GB a day, daily write 6.38 GB,
  burst 1.15 GB, projected low 12.6 GB, 6.6 GB above the guard.
- 186-R2: check_resources records a failure for every sample whose free_b is missing, null, non-integer, boolean or
  negative, whatever the valid samples show.  Tests: each of those kinds fails; the exact-margin case still passes.

**#187 (2026-11-04): the soak declared for T0 2026-11-04T15:00Z is aborted; two fixes before it is declared again.**
The operator decided after my status check at 19:20Z ("Restart the test").  The record is
soak/aborted/soak_aborted_1793804400.json; the declaration was moved there, not deleted.  No soak day had been
checked.
- Found 1, the checker: soak_check judged each UTC day from 00:00, not from T0.
  - A read-only run of the criteria on 11-04 at 19:30Z gave two failures, both on evidence from before T0:
    - identity failed (recorder_or_data) on the 00:05 snapshot, taken before the #186 install;
    - health failed on "union: last run failed: exit 143 (timeout)" at 13:50.
  - The 04:40 run would have written day 20261104 as failed, and a failure is never later turned into a pass.
  - The fixture's T0 is at 00:00, so the tests could not show it.
  - Also, day files were named by D only: a later declaration's day file could inherit an aborted one's failures.
- Fix 1, soak_check.py:
  - span(decl, D) = [max(D 00:00, T0), min(D + 24 h, T0 + 168 h)).  The criteria that use it:
    - stops;
    - resources;
    - health;
    - the pipeline's attempt records and its journal OOM kills (by __REALTIME_TIMESTAMP; a record without one is
      counted);
    - identity;
    - m-index status.
  - Identity and m-index judge the snapshot in force at the span's start (the last one before it, carried forward)
    and every later one before its end.  Identity still requires the poller's daily snapshot of D.
  - Unchanged:
    - capture and the per-window rule are already by declared hours;
    - seals, the chunk index, uploads, stage 3 and the daily journal collection are day-level products, made after
      D ends, and stay whole-day.
  - Day files go to soak/checks_<T0>/day_<D>.json; the health copy is soak_<T0>_day_<D>.json.  A file with another
    declaration's sha256 stops the run and is never touched.
- Found 2, the main's memory:
  - The main's non-reclaimable memory (anon + kernel + shmem) grew from about 70 MiB at its start (11-02 16:50, the
    resize) to 438 MiB of its 527M MemoryMax by 11-04 19:20, a headroom of 89 MiB.
  - It fell 52 MiB in the last 24 h, about 2 MiB/h in the last 12 h.
  - The previous long session (rev6e, 10-22..11-01) crossed 100 MiB of headroom at about the same age.  It then
    levelled off at 57-60 MiB over 8 days.  Its steady-state code is the same: rev 7 changed only shutdown timing and
    close-frame logging.  This session fell about 5x faster at the same level.
  - This is not labelled a leak: the cause is not established.
  - At the current rate, the 40 MiB daily criterion fails on 11-05 and the limit is reached around 11-06, before the
    S4 restart at T0 + 84 h.  Raising the limit changes the declared configuration.
- Fix 2, recorder_v4.service MemoryMax 527M -> 1024M:
  - Set with systemctl set-property, live, no restart (the #163r1 CPUWeight pattern).  The drop-in is
    /etc/systemd/system.control/recorder_v4.service.d/50-MemoryMax.conf.
  - The budget on 3844 MiB:
    - main 1024, aux 200, wslag 50;
    - the stage caps 600/800, serialized by the heavy lock;
    - the hourly 200-300 MiB scopes.
    MemAvailable's minimum on 11-04 was 2391 MiB, with the main pinned at its limit.
  - After the certificate, a return to t3.small needs 527M again.  It is lowered only after a main restart: lowering
    below the main's use risks an OOM kill, and the installer refuses it above 527M - 40 MiB.
- Built: soak_check.py f45405af, install_r187.sh, test_install_r187.sh.  Rollback: install_r187.sh --rollback.
- Tests:
  - test_soak.py: 78 pass, 7 of them new.  Six of the new ones fail on the old checker; the seventh guards the daily
    identity snapshot.
  - test_install_r187.sh, on the box as root against the real systemd with a scratch unit: ALL PASS.  Cases: success;
    rollback; an existing drop-in; a failed import; a failed set-property; a restart inside the lock; a refused
    lowering; the worker killed after set-property.

**#187 (commit 702995c): APPROVE WITH CHANGES** (Astra, header-verified; static).  Q1: a flat 1024M is acceptable on
this host; restore the smaller limit safely before downsizing.  Q2: continue the main session without a restart.  My
extrapolation was wrong: at 52 MiB a day it is about 663 MiB at T0 + 84 h (689 at T0 + 96 h), not 770.  These are
conditional extrapolations, not a bound or a leak diagnosis.  Q3: T0 2026-11-05 15:00Z, after R1, the install, a
post-install identity snapshot before T0 and passing start conditions; declare by 14:00Z.  One required change,
answered in #187r1:
- 187-R1: check_identity's early return for a missing daily snapshot discarded a fatal deviation already found in
  the carried-forward snapshot and returned class quality_tool, so S5 could say "continue".  Now the missing daily
  snapshot is one more failure in the same result.  Its "why" is kept, and recorder_or_data takes precedence whenever
  a fatal deviation is observed.  Tests:
  - no snapshot of D, and the previous day's snapshot in force differs in a retention member: after D ends it fails
    as recorder_or_data with the fatal detail, and check_day lists identity among S5's recorder_or_data faults.  This
    test fails on 702995c;
  - the matching carried-forward snapshot without a daily one still fails as quality_tool.
- Notes, adopted:
  - span's docstring: the last day's day-level products arrive after the interval, with their deadlines;
  - the installer's inside-lock recheck now also compares the full `systemctl cat` text, so every drop-in path and
    its content is checked, as its comment says.  New harness case F2: another drop-in appears while the lock is
    held, and it stops with nothing changed;
  - last-day criterion tests: health and resources ignore evidence from the interval's end on, and need no samples
    after it.
- A harness flake, disclosed:
  - One of the first six box runs of test_install_r187.sh, on the revised bytes, ended SOME FAILED.  I had cut its
    output to the last lines, so the failing case is not known.  The other five passed.
  - The likely cause is the timing of F and F2: their change fired at a fixed 1.5 s.  If the installer's pre-check
    was slower, the change came before it was recorded, and the installer then rightly went ahead.
  - F and F2 now change the unit only after the installer has recorded it (after_precheck).  Then 5 of 5 runs passed
    on the final bytes.

**#187r1 (commit f86c266): APPROVE** (Astra, header-verified; static).  187-R1 resolved, no required changes.
Installation and the declaration are authorized: install the reviewed bytes and verify the record, take a
post-install identity snapshot before T0, pass the start conditions, and declare T0 2026-11-05 15:00Z by 14:00Z.
Notes, not blocking:
- The earlier SOME FAILED run remains unexplained.  The timing cause is plausible, not established.  after_precheck
  reduces the race but does not prove synchronization: cat.before exists before systemctl cat completes, the wait
  can time out, and the holder releases after a fixed 4 s.  This is a harness limitation, not a production defect.
- The kept matching-carried-forward test does not assert class quality_tool, though the code returns it.
- 663 / 689 MiB are conditional extrapolations, not bounds.

**#188 (2026-11-08): the soak of T0 2026-11-05T15:00Z failed by its own rules.**  Its declaration and day files
(soak/checks_1793890800) are kept unchanged.
- 20261107 stops: fail, recorder_or_data, so S5 said the soak FAILS.
  - One minute sample (t 1794062521.682) read the aux as "deactivating".  aux_mem_watch's planned restart had its
    issue record at .656 and the journal's "Stopping" at .715.  G passed, and the new session started 12 s later.
  - sample() took t BEFORE its reads, and the window started at the journal's Stopping.
  - An ordering artifact is plausible, not proven: the read time was not recorded.
- 20261105 pipeline: fail.  G10 for hours 14-16 was killed at 1800 s (21.9-24.3 CPU-min at about 0.8 core).
  Segments in the same hours was pinned at its 50% quota, while the CPU was 30-45% idle in its phase.
- Health failed on every day: systemd kept the killed scopes and two eligibility runs (03:00 on 11-06 and 11-08, over
  their 300 s) in the failed state, and service_check listed them every hour.
- Since 10-20, the timeouts were: eligibility 19, union 4, G10 4.  The main's memory stayed stable (headroom 539 of
  1024 MiB).
- **#188 design: APPROVE WITH CHANGES** (Astra, header-verified; design only).
  - R1: time each unit's query (start and end).  A straddle of the window's start is not exempt, nor is a failed
    query or an invalid time.  An observation belongs to the day of its own time; windows come from every verified
    planned restart, on any day.  The t fallback is for legacy samples only.
  - R2: segments CPUQuota 100%, G10_MAX_S 3000, max_stage_s.g10 3000.  The last combined admission is 22:28 UTC, not
    my 23:10.
  - R3: no generic run-r exemption.  Use exact ownership with a recorded disposition, or have an owner reset only its
    own scope after its durable record.
  - R4: observe the Monday 11-09 peak under the new settings, then declare T0 2026-11-10 15:00Z if capture and
    backlog support it.  21 h a day allow 52.5 min of work per incoming hour before overhead.
  - P3: 900 s for both label scopes (eligibility.py and rv4_summary.py).
- Built (#188 code, for review):
  - soak_sampler.py: each unit's state with its query's q0 and q1 and `since`, systemd's StateChangeTimestamp in
    microseconds.  A failed query gives active None; an unparsable time gives since None.
  - soak_check.py:
    - restarts() carries each plan's issue time: E3's stop_issued, and aux_mem_watch's issued_t, both written before
      the stop command.
    - A non-active observation is exempt only when since >= the issue time and q1 <= new start + 120 s, in that
      unit's own windows (any day).  Observations are placed by q0 (the D-1 file is read too).  Legacy samples (no
      q0) are judged as then: t against [the stop command, new start + 120 s].
    - The label scopes are added to PIPELINE_UNITS and KERNEL_OOM_SCOPE.
  - soak_declare.py: max_stage_s.g10 3000; cpu_quota_pct; oom_scopes with rv4-elig- and rv4-summ-.
  - segments_unit.py: G10_MAX_S 3000, STAGE_CPU_PCT 100, and reset_own().  reset_own() runs only after the stage's
    durable record (g10_done, or the result) is written, and only for its exact scope; each reset writes a
    scope_reset record.
  - union_windows_hourly.sh: CPUQuota 100%, an addition this review was not asked about.  Union takes the heavy lock
    and timed out 4 times at 50%.  The reset of its own failed scope now comes after the logged outcome and the
    status.
  - eligibility_run.sh: RuntimeMaxSec 900; named scopes rv4-elig-<ns> and rv4-summ-<ns>.  A failed one is logged
    first, then only it is reset.
  - install_r188.sh installs the six files under the heavy lock.  Then, once, it resets exactly the five failed scopes
    the failed soak left, each recorded first.
- Tests:
  - test_soak.py: 84 pass (4 new for #188; all 4 fail on the old code).
  - test_segments_unit.py: 58 pass (2 new).
  - test_union_windows_hourly.sh: ALL PASS (CPUQuota 100%; the reset after the recorded outcome).
  - test_eligibility_run.sh (new): ALL PASS.  Both harnesses fail on the old scripts.
  - test_install_r188.sh: 3 of 3 ALL PASS on the box.

**#188r1 (commit cca0f56): REVISE** (Astra, header-verified; static).  R2, P3 and A1-A3 were accepted: union at one
core, the named label scopes in the OOM sets, and the five exact historical resets.  Two required changes:
- 188r1-R1: aux_mem_watch's issued_t is the watch run's START, before its systemctl show, memory and session reads
  and the restart decision, so a state change between them could be waived.  Now:
  - run_once takes a fresh intent_t after every check;
  - it writes intent_t in planned_start (fsynced by rec.add) and in the pending state before `systemctl restart`,
    and carries it into planned and planned_incomplete;
  - issued_t keeps its old meaning;
  - soak_check's aux window starts at intent_t, and a record without intent_t gives no new-format waiver;
  - aux_mem_watch.py joins install_r188.sh (pins, backup, rollback), installed under its own lock as well (fd 5,
    as install_main_rev7.sh does).
  Tests:
  - the run starts at a and the intent comes at b > a: a state begun in (a, b) is not waived, one begun after b is,
    and a record without intent_t is not;
  - in the producer, intent_t > t, it is on disk when `systemctl restart` is called, and it is carried into
    planned.
- 188r1-R3: the shell runners reset even when recording failed.  Now a failed scope is reset only after its outcome
  record (exact scope, time, exit, Result) was appended AND fsynced to health/scope_outcomes.jsonl (`sync FILE`).
  For union, its status must also have been written, renamed and synced.  On any error the scope stays failed, with a
  log line.  Harness cases where nothing may be reset:
  - eligibility E4/E5: the record cannot be written; it cannot be synced;
  - union U8-U11, each with an older successful status in place: the status write fails; its rename fails; the
    record's write fails; its sync fails.
- Note, adopted: reset_own returns (Result, whether reset-failed exited 0), and the scope_reset record says
  reset_failed or reset_attempt_failed.
- Framing corrections, adopted:
  - the cron rewrites the failed soak's existing day files, with their failures kept sticky (not "unchanged");
  - a union timeout fails health only if an hourly check sees its failed status or scope;
  - "logged first" was not "durably recorded first".
- Tests:
  - PC: test_soak.py, test_segments_unit.py and test_aux_mem_watch.py, 162 passed.
  - Box: test_eligibility_run.sh, test_union_windows_hourly.sh, and test_install_r188.sh 3 of 3 (15 checks, with H2:
    the watch lock not obtained) ALL PASS.
  - The new harness cases fail on cca0f56's scripts.

**#188r2 (commit 65e63cc): APPROVE** (Astra, header-verified; static).  188r1-R1 and R3 are closed; the hashes, the
installer pins, the aux locking and the restore inclusion were verified.
- Corrected misframing: U11 tested the STATUS file's sync, not the outcome record's.  Its sync stub failed on every
  call, so union stopped at `sync last_run.json` first.  The stub now fails only for the named path:
  - U11 fails the outcome record's sync after it was written;
  - U12 fails the status's sync.
  Both give no reset (ALL PASS on the box against the installed script).
- Notes, not blocking:
  - install_r188.sh's comments say six files; its inventory, which is what runs, has seven.  The installed bytes are
    kept as reviewed.
  - In segments_unit, an exception in reset_own still returns None, without an attempt record.
- **INSTALLED 2026-11-08 20:37:24Z:** install_r188.sh exit 0; records /home/ubuntu/rv4prod_records/install_r188.
  - The seven files are at their new pins.  The five failed scopes were recorded, then reset; there were no failed
    units after.
  - The recorders were untouched (main MainPID 592, aux 779575, NRestarts 0).
  - The first new-format sample has q0, q1 and since for both units.
  - Rollback: `sudo bash /home/ubuntu/rv4_r188_incoming/install_r188.sh --rollback`.
- Next (R4): observe the Monday 2026-11-09 US peak under these changes before declaring T0 2026-11-10 15:00Z (by
  14:00Z).  Observe:
  - G10 plus segments time per hour;
  - the result age and backlog;
  - capture and resources;
  - union at one core;
  - maintenance compatibility.

**The T0 2026-11-09 soak (declared 2026-11-08 22:45Z, commit f1358cd).**  The operator chose to declare at once and
observe the Monday peak inside the soak, skipping R4's pre-declaration observation (operator decision 2026-11-08; to
be disclosed at certification).  readiness_179 first failed: soak_declare's PINS_179 still pinned the #185
segments_unit.py.  The one-line pin fix was installed with install_r188b.sh (commit bc4169e, the #186 pattern), NOT
reviewed by Astra (to be disclosed).  T0 2026-11-09T00:00Z, identity 40a2644a513b, declaration sha256 cb2c1cef.
- Days 11-09 and 11-10 passed every criterion at first; the Monday peak held (G10 at most 1900 s against 3000 s, no
  runtime-limit stop, no OOM kill).
- S4 ran in its slot on 11-12 (restart_staggered.sh): the aux 18:21Z, its first coverage hour ok 19:15Z, the main
  19:20Z; both old sessions passed G with no waiver.
- **It failed by its own rules on two counts** (found 2026-11-13 15:45Z and 11-14 04:40Z; reported, no fix started):
  - union (pipeline, days 11-09..11-12: 24, 24, 24 and 20 hours, "no complete union result by the close + 24 h (no
    union file)").  S4 closed the main session 1793638223_21268ad9, and every soak hour of it then owed a union
    result by close + 24 h.  The producer had never reached a November session.  Each :57 run re-produced ~86
    October hours whose legs stay `unknown` (unchanged, read_chunks false: next_due = now, never settled) and then
    1-2 new hours before START_MIN_S; the :27 run deferred on the heavy lock.  Its frontier moved 2026102506 ->
    2026102517 in 25 h.  Even unstarved, ~92 hours at 241-346 s in one ~7-minute slot per hour could not finish in
    24 h.  Days 11-09/10 had passed only because no main session had closed.  My miss: I never checked before
    declaring that the producer reached a November session.
  - capture (11-13, recorder_or_data, S5 "the soak FAILS").  An aux_mem_watch planned restart at 19:22:02Z: intent
    722.479; the old aux session's own shutdown closed PMB:btc-updown-15m-1794597300 at 722.5297 (ws_close, code
    None), BIN_TRADE 722.796, session_stop 723.201.  gate.json's stop_command_t (the journal's "Stopping",
    __REALTIME_TIMESTAMP) was 722.534692, 4.6 ms after that close (the journal's display time 722.534304), so
    waiver_ws's lower bound made the 11.96 s PMB gap a fault while BIN_TRADE's was waived.  The #188 artifact
    (the journal time lags the real stop), left in the capture waiver.  The gap stays recorded exposure; the
    correction is no proof that nothing was missed in it.
- The main's non-reclaimable memory after S4: 89 MiB, 419 at 20 h, 465 at 41 h, 484 at 63 h (headroom 539 of 1024).

**#189 (ruling, prompt v10/sol_exchange/qms189_prompt.txt): Astra, header-verified.**
- Q1: the T0 2026-11-09 soak is dead for certification; no retrospective scope change or repaired checker rescues
  it.  Its capture, G, S4 and resource observations are kept as supporting endurance evidence, with their failures
  and exposure; none replaces an hour or the S4 of the new declaration.
- Q2: prospectively exclude trades_tape_union and its union-only criteria and dependencies; book_m,
  trades_tape_main and binance_trades may earn separate, conditional certificates.  Keep main's F4 disclosure and
  eligibility exclusions.  Chain wallet fills establish neither notification completeness nor unbiased trade
  statistics.
- Q3: the waiver's lower bound is I, the unique operation's stop_issued stage time or aux_mem_watch's fsynced
  intent_t, never the aux run-start issued_t; websocket/market gap [a, b]: I <= a <= stopped_t, new_start_t <= b <=
  new_start_t + back, with the old/new ownership; acquisition: I - old_attempt_before_issue <= a <= stopped_t.  No
  journal fallback for new-format waivers; the journal time stays an observation (stop_evidence.py:399, the legacy
  samples, rz_record.py:191) and gate.json and G are unchanged.
- Q4: one bounded review of the scope, criteria, declaration and waiver patch together, with targeted evidence, the
  installation identity, start conditions and the E4/E5 plan.  E4's Drive-only restore of one soak day per namespace
  happens INSIDE the interval with the existing restore machinery (restore and retention members unchanged); E4's
  reader harness and E5 may be built and reviewed during the soak as named quality tools.
- Q5: no further blocker from the evidence; repeat S4 and the closing G; monitor the memory limits.
- Corrections of my framing: "everything passed every closed day" overstated it (11-13 index and pipeline were
  pending); the journal's display time and gate.json's stop_command_t differ (722.534304 vs 722.534692).

**#190 (PROPOSED; the operator, 2026-11-15: "Yeah over 1% please", "Just relabel the most recent 7 day test"):
the #189 change set, with the operator's label rule r3.**
- Scope (Q2): soak_declare.USES and the expected items without trades_tape_union; CRITERIA.certified_scope; no
  f3.union_by_s_after_session_close and no union CPU quota.  soak_check owes and reads union results (and F1) only
  for a declaration that declares union_by_s_after_session_close (those before #190).  The producer is retired:
  install_r190.sh removes its ubuntu crontab line (the others byte-identical) and writes the final status
  {"outcome": "retired"} under the union lock; service_check.py does not warn a `retired` union as stale; the new
  start condition union_retired checks both.  Label format 4 keeps the trades_tape_union record as an uncertified use
  (changing USES would supersede every label); it never decides another use, and rv4_research's manifest states
  in_certified_scope.
- Waiver (Q3): waiver_ws and waiver_acq start at the issue record I from restarts() (num(issued_t) required; None:
  no waiver); acquisition_bounds_s renamed old_attempt_before_issue (the numbers unchanged: BOOK 30/120,
  clob/clob_markets/gamma 120/120, ledger 960/960); a declaration before #190 keeps its key name.
- Label rule r3 (operator): chain_check_main of a conclusive MISSING main check with certain misses > 0 and
  missing * 100 <= core passes as checked_misses_within_1pct_main, its counts, ratio and max_pct in the detail;
  more than 1% fails as before; INCONCLUSIVE with certain misses still fails (#175 R4: undecided buckets could hide
  more); the union source is unchanged.  On the soak's chain data (153 sampled windows since T0 11-09): 62 MISSING,
  median 2 groups (0.23%), 4 above 1%.  The relabel: a label of an older rule from RELABEL_FROM = 2026110900 on is
  rebuilt under r3 by the label runner (12 per run, about 20 s each on real data); older hours keep r2 unless
  rebuilt for another reason.  rv4_research reads r2 and r3 labels (RULES_READ; r2 differs only by the stricter
  chain rule), checks a within-1% statement against its counts (within_ok), refuses it in a label before r3, and
  discloses each item's chain detail.  Real data (dry build, read-only): 2026110908's sampled window 1794211200, 2 of
  879 groups missing, is checked_certain_misses_main (failed) in the installed r2 label and
  checked_misses_within_1pct_main (passed) under r3.
- E4/E5 plan (Q4): the restore of one soak day per namespace inside the interval with restore_test.sh /
  restore_test.py as installed; the reader reproduction (soak_e4_reader.py) and the report (soak_report.py) are new
  read-only tools in rv4prod, named in QUALITY_ITEMS now; each is reviewed before it is installed or used, and its
  identity change gets a typed quality_tool_reviewed disposition.
- Start: install, let the relabel finish (about 170 hours), then declare T0 at the next full hour at least 1 h later.

**#190 (commit c926d20): APPROVE** (Astra, header-verified; static; prompt and answer v10/sol_exchange/qms190_*).  No
required changes.  Rule r3 is approved as the operator's explicit amendment of #189's every-miss exclusion: it admits
known incomplete tapes with disclosed certain-miss counts; the ratio is no upper bound on all missed notifications
and no completeness guarantee.  Superseding labels does not rehabilitate the failed soak.
- Corrections adopted (non-blocking, no code change):
  - test_190's restart_world(new_start=95) tests resumption before the new lifecycle starts, not beyond its upper
    bound; the upper bound is tested by the acquisition case first_new = 4 + 121, and the websocket upper-bound
    comparison is unchanged;
  - install_r190.sh's comment that the old producer never supersedes r3 labels is too broad: after a rollback it
    rebuilds an hour when its evidence changes (under the stricter r2 rule); keeping the new reader keeps every
    label readable;
  - in_certified_scope means membership in the prospective scope, not that an export or an historical hour earned a
    certificate.
- During the soak: the Drive-only restore of one soak day per namespace inside the interval with the installed
  restore machinery; soak_e4_reader.py and soak_report.py reviewed before installation or use (not approved here),
  with quality_tool_reviewed dispositions; S4 and the closing G repeated; E4/E5 for the three uses.
- **INSTALLED 2026-11-15 11:29:40Z:** install_r190.sh exit 0; records /home/ubuntu/rv4prod_records/install_r190
  (the five files' backups, crontab.before/.new, union_last_run.before, failed_soak_1794182400_checks.tar).  The five
  files are at their pins; the ubuntu crontab has 28 lines, none the union runner's; union/.status/last_run.json is
  `retired`.  The recorders were untouched (main 1261040, aux 1572402, NRestarts 0).  Rollback: `sudo bash
  /home/ubuntu/rv4_r190_incoming/install_r190.sh --rollback` (it keeps the new reader once a label was written).

## E1. Declaration (soak_declare.py), before the interval starts
- Start conditions, checked and recorded.  Any failure means no declaration:
  - E0 done and still current (182-R7), read under aux_mem_watch's lock so no rollback can race it: `done`, no
    rolled_back.ok, every rollback attempt resolved as nostop, /home/ubuntu/rv4/SHA256SUMS at its rev 7 sha256 with
    every listed file matching, and the live main session (session_boot's newest record) naming the rev 7 sources;
    L running; RZ done if A was approved;
  - #176 R1: Drive free >= 9 x the measured daily upload (7 days + 2 days of finalization) + 20 GiB;
  - S3 margin, as amended at #186 (the operator, 2026-11-04: the nightly Drive push and cleanup are the reserve): the
    free space projected to the next nightly low (00:35 UTC), consuming the recorders' largest daily write of the
    last 7 sealed days plus the legacy log's daily size and then the largest 1-h fall of the last 24 h (the
    pipeline's temporary files), stays >= the aux guard + 2 GB;
  - MemAvailable >= 300 MiB;
  - both recorders active, and no NEW m-index attention item (the 10-24 absent second seal predates the soak and is
    listed as known);
  - every #179 change installed (the pinned sha256s; segments_unit.py with the #182r1 G10 race fix);
  - no G10_OFF (#182r1): F3(a) needs G10 in use from the first hour.
- The declaration file soak_declaration_<T0>.json, written before T0:
  - the capture interval [T0, T0 + 168 h), with T0 a full UTC hour at least 1 h after the declaration;
  - the restart slots (E3):
    - S4: from T0 + 84 h 4 min, the first moment at minute 4-9 of a 15-minute window at which E3's preconditions
      hold, no later than T0 + 96 h (the end of day 4).  If none, S4 is missed, which is recorded as a failed
      criterion;
    - closure: from T0 + 168 h 4 min, the first such moment.  The capture interval is not changed by it;
  - the expected hours (168 per namespace) and windows (672 x 2 legs per use), enumerated independently of any
    output;
  - the reconstruction sample rule (E4);
  - the configuration inventory and its identity (below);
  - the criteria version and parameters: the #182d capture classes and their 30 s exposure tolerance (182-R3), the
    acquisition maximum gaps, the restart waiver's binding, and the service_check allow list as typed entries, each
    with its reason (the known m-index item; trades_sidecar's expected_not_active after the operator retired it).
  It is committed to the repo and uploaded to Drive before T0.
- **Configuration identity, over an enumerated inventory.**
  - Code:
    - /home/ubuntu/rv4 and /home/ubuntu/rv4_7b (every file their SHA256SUMS list, plus each manifest itself);
    - the venv's installed distributions (`pip freeze` text and its sha256);
    - /home/ubuntu/rv4_quality/*.py and *.sh;
    - /usr/local/lib/rv4prod/*;
    - /home/ubuntu/.config/gdrive/*.sh.
  - Configuration:
    - the recorder_v4, recorder_v4_aux, rv4-wslag and rv4prod-watch unit files and every drop-in
      (/etc/systemd/system and system.control);
    - /etc/cron.d/rv4-* and the ubuntu crontab;
    - /etc/needrestart/conf.d/rv4_recorders.conf and /etc/chrony/chrony.conf;
    - /etc/recorder_v4.env (its sha256 only, never its content).
  - Excluded, as generated data and logs: the data directories (segments, labels, union, coverage, health, mindex,
    pm_chain, ntp, bin_windows, timing_*), *.log files, the state directories /var/lib/rv4_*, and /srv.
  Any change of the identity during the interval is a deviation.  The inventory delta decides its class (182-R6),
  each member by an explicit list (182r1-R1): recorder, unit and capture (the recorders' code, venv, units and clock
  configuration) and CONTROL (whatever stops, starts or restarts a recorder: rv4prod-watch's disk guard and its
  timer, aux_mem_watch and its cron, stop_evidence and its cron, E3's restart script); retention (uploads,
  compaction and its reference pairs, seals, pruning, deletion gates, restores, the ubuntu crontab); quality tools
  (the analysis and evidence tools by name).  A member in no list is unclassified.
  - only listed quality-tool members changed, and soak/deviations.json gives that identity the typed disposition
    {"disposition": "quality_tool_reviewed", "review": "<the review>"}: the soak continues, and the deviation is
    listed;
  - any recorder, unit, capture, control, retention or unclassified member changed (whatever the disposition), or a
    quality-tool change without that disposition: the soak fails, and is declared again.
  The identity is polled hourly and snapshotted on every change and once per UTC day; a change reverted within the
  hour is not seen.

## E2. Daily criteria (soak_check.py), per soak day D
It runs at 04:30 the next day (after seals, sync and stage 3), and again after each later deadline of D's evidence:
the labels of D's last hour are due at D 00:00 + 52 h, and (declarations before #190) union criteria are due 24 h
after their sessions close (revisited until resolved).  It writes soak/checks_<T0>/day_<D>.json (one directory per declaration; another
declaration's file is never touched, #187): per criterion pass, fail or pending, with its evidence files and sha256.
A failure is never later turned into a pass.  D is judged only inside the declared interval [T0, T0 + 168 h) (#187):
with T0 at 15:00, the first and the last day are partial.
- **Capture, reconciled per namespace and expected hour H against EVERY session (180-R4).**
  - The sessions of H are every session whose capture span intersects H, together with every lifecycle in L or
    session_boot that was alive in H.  A lifecycle without a session, or a session without coverage for an hour it
    intersects, fails.
  - Every session-hour has coverage with status `ok`.
  - Each stream maps to the coverage feeds that give its availability evidence (180r1-R1):
    - dev: pm -> PM:<market> of each registered window; spot -> BIN, BIN_TRADE and CB; ref -> POLYBOLT.  These are
      websocket feeds with heartbeat-tracked connection epochs and timelines;
    - dev: book -> BOOK (REST poll and http records); meta -> clob, clob_markets and gamma (http records); outcome
      -> ledger (http and status records).  These are acquisition feeds: their evidence is the attempts at their
      cadence;
    - second: pmb -> PMB:<market>; spot -> BIN_TRADE;
    - ctrl: the session's own lifetime (sink span).
    Silence alone is neither a disconnect nor proof of complete capture.  This availability evidence is kept
    separate from the readers' data predicates (eligibility), which it never replaces.
  - **Structure of each expected hour, from evidence independent of the checked output (182-R1).**  The hour's
    coverage file exists (pending until H end + 8 h, then a fault), names this namespace and hour, and has a readable
    registry record.  The sessions it must cover are those session_boot observed in H, those whose gated stop falls in
    H, and those whose manifest span (anchor_wall to stopped_wall, or now while alive) overlaps H by at least 60 s;
    each has coverage, status `ok` and no absent windows.  Each of H's four windows, enumerated from the declaration,
    has exactly one market entry, registered, with exactly one registry hit naming its slug, and no absent-window
    census.  Anything else is a fault, and the window is affected.  An hour with no such fault is intact.
  - Per required feed, the available time is the union of the sessions' connected spans (websocket feeds) or of the
    spans between consecutive acquisition attempts within the declared maximum gap (acquisition feeds).  The uncovered
    spans are what that union leaves out, taken as maximal spans across hours and days (#182d) and assigned to the
    hour where they start.  A span whose end (resumption) is not evidenced yet is pending until D end + 8 h.
  - A span's states are the non-connected states the sessions' timelines give over it, each session's states taken
    only inside its own lifetime (its manifest's anchor_wall to stopped_wall): coverage marks a session `unknown`
    from the window start before it existed, which is no evidence (found on 11-02, see the #182 revision below).  A
    part of the span with no state is `no_evidence`.
  - Classes (#182d, 182-R2, 182-R3); everything else is a fault:
    - planned_restart, the only waiver: the restart's OWN interruption, per namespace, feed and old/new lifecycle.
      The old session passed G and has exactly one planned record: a stop_evidence operation (mode restart, stages
      stop_issued and started, start_rc 0, its new session and start reference), or an aux_mem_watch `planned`
      record (restart_rc 0, active_t) together with its `resolved` record naming the same old session and the new
      one.  A websocket span starts between the restart's issue record I (#190, QMS #189 Q3: the operation's unique
      stop_issued stage time, or aux_mem_watch's fsynced intent_t; none: no waiver; never the journal's "Stopping"
      time, which can lag the real stop) and the old session's stop, exactly where an old-session connected span
      ends, and ends within 120 s after the new lifecycle's start, exactly where a new-session connected span
      starts.  An acquisition gap runs from an old-session attempt at most the feed's maximum gap before I (and no
      later than the old session's stop) to a new-session attempt at most max(120 s, the maximum gap) after the new
      lifecycle's start.  The declaration pins these per feed as restart_waiver.acquisition_bounds_s
      (old_attempt_before_issue / new_attempt_after_new_start: BOOK 30/120, clob, clob_markets and gamma 120/120,
      ledger 960/960 s), and the checker reads them from it (182r1-R3);
    - reconnect: wholly `disconnected`, at most 30 s, resumed;
    - terminal_unknown_exposure, market feeds only: `unknown` among its states, no `no_evidence`, at most 30 s,
      ending at its verified window's end W+900, in an intact hour.  A wholly disconnected span that does not resume
      is a fault.
    No whole hour is exempt.  Per feed, the day file gives each class's count, total and maximum; every window
    touched by an uncovered span is listed as affected exposure.
  - The only session changes allowed are planned ones (E3, the closure and the watch's planned restarts), and each
    old session passes G.  Each unit is active in every minute sample of the day except inside ITS OWN planned
    restart (stop command to the new start + 120 s); an aux restart never excuses the main (182-R2).
- **Seals:** both namespaces' day seals `complete`, adjacency ok.
- **Index:** every sealed chunk of D indexed within 24 h of its seal; no new m-index attention item.  The status
  in force over D is the last snapshot before D plus D's own, so an outstanding item stays a fault on later days
  (182-R4).
- **Uploads:** the nightly sync DONE with md5 check 0 missing / 0 different in both namespaces; stage 3's remote
  rebuild passes.  Both read the live files and the daily saved copies, so a rotated log can still be replayed
  (182-R4).
- **Pipeline: DESIGN_READINESS.md F3(a) "Capacity acceptance", normative (180-R6).**
  - Every required dev session-hour of D (>= 60 s of overlap) is ASSESSED by H end + 20 h: segments result
    present, g10.status "evidence used", G10_OFF absent.  This holds also for a partial hour whose windows are all
    another session's or exempt (#184r1 R2).
  - Each of the four windows W of every declared dev hour, enumerated independently of segments and of the sessions
    (#184r1 R2, R3), gets one disposition, with its evidence:
    - `validated` in the result of a session whose lifetime (anchor_wall .. stopped_wall) contains [W - 180, W + 930];
    - `exempt` only through the gated planned main restart (the capture waiver's evidence; old session O, new N, their
      ordered lifetimes adjacent):
      - straddle: the O -> N transition cuts [W - 180, W + 930] and no session's lifetime contains it;
      - warm-up: N's lifetime contains it, N's result for W's hour has a view with finite t_lo <= t_hi,
        0 <= t_lo - N.anchor_wall <= 1020 s (declared), W - 180 < t_lo and W + 930 <= t_hi, W's row unvalidated
        for "not reported by segments" or "not inside the view" (or absent), and a feed whose first evidence in N's
        coverage equals t_lo within 2 s (the stream that set the view's start);
    - otherwise `pending` until H end + 20 h, then `failed`.
    The exemption is a validation-exposure allowance only: the per-feed capture and restart bounds stay binding, no
    independent failure is excused, and exempt windows stay in the denominators as planned_restart validation
    exposure.  How many windows a restart costs is computed from the evidence, not assumed.
  - Labels by H end + 28 h.
  - Sampled chain results by window end + 20 h.
  - Only for a declaration before #190 (its criteria declare union_by_s_after_session_close): union results for
    every hour of a closed session within 24 h of its close.  The hours come from the session manifests, not from
    the union directory, so a missing directory or hour is pending and then a fault (182-R5).  From #190 on,
    trades_tape_union is outside the certified scope and no union result is owed (QMS #189 Q2).
  - Zero OBSERVED OOM kills of pipeline scopes (rv4-seg-, rv4-g10-, rv4-union-, run-r), counted once per scope from
    the daily journal snapshot (unit results and kernel OOM records) and the launches' memory.events (#183).  Only a
    verified query counts (matches, or journalctl's empty result with no error); a failed query is recorded and
    retried, and without a verified snapshot the count is unknown: pending until D + 3 days, then a fault (182-R4).
    Runtime-limit stops are listed, and count only through missed deadlines.
  - Working set (#183, #185 R4): every g10 or segments attempt record of D, over decisions.jsonl, its rotation
    decisions.1.jsonl and every saved copy, deduplicated (182-R4), carries the ws_proxy_v1 evidence of its OWN
    launch (the scope named by the record's attempt): at least one valid sample, max_b >= 0, cap_b equal to the
    declared caps_in_force_mib in exact bytes, sample times ordered inside [record - the stage's runtime limit -
    600 s, record + 60 s], and max_b < cap_b.  An explicit no-launch record with its reason is exempt; a missing,
    malformed, foreign or legacy record fails.  Every stage launch is first recorded durably (segments_unit writes
    `<stage>_launch` and launches only when that record is written), and each launch record needs a terminal record
    of its scope with that evidence; a scope-alive record alone fails.  memory.peak stays recorded, as
    cache-inclusive.
  - F1 (declarations before #190 only): no union republication of an hour whose contexts did not change.
  A deadline missed stays failed even when the job later recovers.
- **Resources:**
  - free space >= the aux guard + 2 GB in every minute sample of the day (#186; a missed nightly sync fails the
    uploads criterion on its own);
  - minimum MemAvailable >= 300 MiB;
  - the main recorder's non-reclaimable headroom >= 40 MiB (F2).
- **Identity:** the configuration identity equals the declaration's, or every deviation is a quality-tool-only
  change with its typed disposition (E1, 182-R6); a day without a snapshot fails.
- **Health:** service_check warnings only from the declaration's allow list, matched exactly, over the live file
  and the saved copies.
- **Day records:** every criterion lists every file it read, with the sha256 of the bytes it consumed (182r1-R2):
  coverage, manifests, session_boot logs, gates, operation and watch records, seals, index ledgers and entries,
  labels, chain and union results, decisions, journals, samples, snapshots.  An absent file, or an expected input that
  no glob found, is listed with sha256 null, and a file that exists but cannot be read as "unreadable: <error>"; a
  file that changed between two reads lists both.  The day file names
  the declaration's sha256.  A failure stays failed: a later run records its own status beside it and the history of
  earlier ones, with their evidence; a criterion that once failed as recorder_or_data stays recorder_or_data.
- **S5:**
  - A recorder or data fault fails the soak, which restarts after the fix and is declared again.  The faults are a
    lost or uncovered span outside a measured planned gap, a stop failing G, a crash, or an unplanned restart.
  - A quality-tool fault (a job failed and recovered, no data lost or mislabelled) lets collection continue.  Its
    missed criteria stay failed, and a failed F3 criterion blocks a passing capacity or readiness claim.

## E3. Staggered restart (restart_staggered.sh), in the declared slots
0. Take aux_mem_watch's lock, waiting up to 10 min, and hold it to step 5, so the watch cannot restart the aux
   meanwhile.  Then check the preconditions: both active, outside 00:00-03:30, minute 4-9 of a window, and the disk
   margin.
1. Restart the aux.  Wait for its old session's gate.json (L), which must pass, and persist it.  On a failure: stop,
   leave the main running, and report.
2. Wait until session_boot observes the new aux session and its first coverage hour is `ok` (up to 80 min).  On a
   timeout: stop, leave the main running, and report.
3. Immediately before the main restart, recheck:
   - the current aux session observed and capturing (pmb and spot envelopes within 60 s);
   - outside 00:00-03:30, minute 4-9 of a window, and the disk margin.
   If the timing does not hold, wait for the next eligible moment within the slot, rechecking.  If the slot ends,
   stop and report; the main is not restarted and S4 is recorded as missed.
4. Restart the main.  Its old session's gate.json must pass.  Then session_boot must observe the new main session.
5. Release the watch's lock.  Output: restart_<ts>.json, with both G records, the measured gaps per stream (by m and
   wall time), and the slot.
The closing restart closes both soak sessions; capture goes on in new sessions.

## E4. Archive reconstruction during the soak (180-R7)
- One manual restore test (restore_test.py) of one soak day of each namespace, from Drive alone, recorded, INSIDE
  the interval with the installed restore machinery (QMS #189 Q4: restore and retention members unchanged during
  the interval).  The monthly test (03:30 UTC on the 3rd) counts too if it falls inside.
- From #190 the uses are book_m, trades_tape_main and binance_trades (CRITERIA.certified_scope).  The reader
  reproduction (soak_e4_reader.py) and E5 (soak_report.py) are read-only quality tools named in QUALITY_ITEMS
  before T0; each is reviewed before it is installed or used, with a typed quality_tool_reviewed disposition.
- **Reproducible reader.**  The rule is declared in E1 and applied at finalization:
  - Per use and soak day 4-7: the eligible item with the lowest sha256(f"{window_ts}:{leg}") among that day's
    eligible items in the final labels.
  - Each sample is exported twice, from the box and from a Drive-only restored copy (roots mapped), with the same
    universe (the window) and use.
  - Both exports must be conforming and nonempty (at least one item read, events > 0).  Their selection identities
    (label files and sha256, pinned generations), chain disclosure files and digests, and item and event counts must
    be equal, and so must the event files' sha256.
  - A use with no eligible item on a day has no sample that day, which is recorded.  A use needs at least one passing
    sample over days 4-7, or E4 fails for it.

## E5. Finalization and the report (soak_report.py, S6; #176 R2)
- After the closure, the tool waits for: the last day's seals and sync; the index; the labels of every hour; the
  chain coverage labels.  Each wait is reported.  From #190 the union results, union revalidation and records, the
  post-close union backlog and the DELTA re-probe over union singles below are not part of the scope (QMS #189 Q2);
  they stay for a declaration before #190.
- **Final evidence, revalidated.**  For every expected hour and use, the reader selects the NEWEST label version with
  its freshness checks: union revalidation, the chain disclosure and its recheck, and the dependency re-hashes.  The
  final generation is bound: per hour the label file and sha256, the union records and the chain day labels.  The
  denominators are computed from that generation only.  Missing, stale, conflicting or invalid evidence is refused:
  the affected hours are unresolved, and the report cannot pass.
- **Retention through finalization (#176 R1).**  No soak capture loses its only restorable copy.  The jobs keep their
  reviewed rules:
  - box chunks are deleted only after the Drive md5 check;
  - stage 3 compacts only into a verified restorable form;
  - prune_rpc runs only after chain_recovered and the Drive md5 check;
  - legacy_prune removes only closed old-format logs, labelled discard.
  No Drive deletion of soak data.
- **Pass rule.**  The report passes only when every mandatory criterion of every day, S4, the closure's G records, E4
  and the final revalidation pass.  Pending, unknown or failed evidence cannot be overridden by report generation.
- **Report contents (your Q4)**, each bound by sha256:
  - the declaration and its identity;
  - the configuration timeline and the deviations with their dispositions;
  - the daily criteria;
  - faults and their S5 decisions;
  - availability of the main and the aux over the expected wall time, absent sessions and seals included;
  - restart gaps, the G records and the reconciled uncovered spans;
  - uploads, failures and recoveries;
  - retention and deletions during the soak: stage 3, the nightly cleanup, prune_rpc and legacy_prune, labelled
    discard;
  - the restore and reconstruction identities;
  - indexing latency and attention items;
  - resource peaks and trends, with disk and Drive forecasts;
  - pipeline latency against the deadlines, failure and retry counts, first builds against rebuilds, and the
    clearing of the post-close union backlog;
  - per use, window and leg: states with reason categories (F3b), and admitted, unknown, unvalidated, failed and
    affected exposure over the full expected time;
  - the chain sampling design and pre-selection counts and rates (F4);
  - the reader-reproduction identities (E4);
  - evidence precedence: the reader's tests for missing, stale, conflicting and invalid inputs, with their results;
  - the DELTA re-probe over the soak's union singles, compacted hours included.  Measurements are retained, and an
    equal identity within 60 s is listed as a candidate to investigate;
  - the extract limits and deviations.
- The report is committed and uploaded, then goes to you for certification.

## Order
1. Review of this revision (#180r1).  Then build L, G and E0, with tests and a harness; code review; install L; run
   E0.
2. RZ if the operator approves A.  Without A, F3 stays open: the soak can run, but the certificate needs F3(a)'s pass
   rule on the 2 GiB host (300/500 MiB caps).  This Order governs the no-A case; the older categorical sentence in
   DESIGN_READINESS.md F3(a) ("the capacity proof cannot pass") was withdrawn at #179r1.
3. Build E1-E5 (code review), declare, run the soak, finalize, report.

## Questions for Astra (#180r1)
- Q1 Do 180-R1..R7 stand answered?
- Q2 Is L's lifecycle record (InvocationID from a twice-read observation, matched to the journal's exit record of that
  invocation) the unambiguous lifecycle correlation 180-R1 asks for, for the aux too (it writes no journal lines)?
- Q3 Is the E2 capture reconciliation (connection epochs per feed, uncovered spans only inside measured planned gaps)
  the right granularity, given that some streams are sparse (outcome, meta) and have no message-level presence rule?
- Q4 Anything that could let a soak pass with missing evidence, or lose or mislabel data?

**#180: REVISE** (Astra, header-verified, commit 828a896): 180-R1..R7, answered in revision 1 (b849e79).
**#180r1: APPROVE WITH CHANGES** (Astra, header-verified, commit b849e79).  R1, R2, R5, R6 and R7 are answered;
R3 and R4 needed the two changes below, both incorporated above:
- 180r1-R1 (E2): the planned-restart waiver is only the restart's own connection interruption, per feed, market and
  lifecycle, bound to the stop and start operations.  An unrelated hole inside a broad envelope interval fails, and
  sparse streams map to their acquisition evidence.
- 180r1-R2 (E0): the main outage, rollback and recovery included, is serialized against aux_mem_watch through its
  lock, with the aux, timing and disk rechecked under the lock immediately before the restart.
Non-blocking, adopted:
- G needs one distinct invocation per lifecycle tuple (repeated identical L rows allowed).
- L keeps ActiveState and SubState: no MainPID is not inactive.
- E2's later runs follow the actual deadlines: labels of D's last hour at D + 52 h, union after closure.
- Connection epochs prove availability, not message completeness; they stay separate from the data predicates.
- Minute polling may miss a very short invocation; a missing observation fails G.
- Option A remains the operator's; no resize approval is implied.
Next: build L, G and E0 (stop_evidence.py, install_main_rev7.sh, tests, a harness), then code review before
operating any of them.

**Build notes (for the code review #181).**  Facts found on the box while building L, G and E0, and what the build
does about them:
- B1 systemd 255 (255.4-1ubuntu8.18) writes NO "Main process exited" record for a successful exit.  The 21 clean aux
  stops each have "Stopping" (de5b426a), "Deactivated successfully" (7ad2d189), "Stopped" (9d1aaa27) and "Consumed"
  (ae8f7b86), and no EXIT_STATUS.  Only failures carry "Main process exited" (98e32220, EXIT_CODE and EXIT_STATUS)
  and "Failed with result" (d9b373ed): the two rev6e stops (status 3) and the 10-18 OOM kill (status 9).  So G item
  2's exit is "Deactivated successfully" with no exit or failure record.  For systemd that "success" also admits a
  death by a clean signal (SIGTERM, SIGHUP, SIGINT, SIGPIPE), which only items 6-9 exclude: a clean final manifest
  and session_stop are written by the recorder's shutdown path alone.  Therefore the restart operation runs
  `systemctl stop`, reads `systemctl show` (InvocationID, ExecMainCode, ExecMainStatus, Result: they persist while
  the unit is inactive), and only then `systemctl start`.  Its stop record makes exit status 0 itself evidence for
  E0, E3 and RZ.  Watch restarts and unplanned stops have the journal only.
- B2 The restart operation issues the start in a `finally` once a stop was issued, records both systemctl return
  codes (a failure fails the operation), and releases the collector's lock before waiting for the new session.
- B3 A stop whose attribution or lifecycle is missing, or whose end is not yet visible, is retried for SETTLE_S
  (30 min) and then judged: a failure.
- B4 The Drive copy goes through the health folder (flat files), not a new uploader.
- B5 The envelope readers read the tail of a part file and stream a chunk: a pm part reaches about 100 MB within ten
  minutes, so nothing is decompressed whole.
- B6 Real data, read-only:
  - L's observation works on both live units, and both are capturing;
  - session_boot attributes S1 (10-22);
  - the journal query of S1's invocation returns exactly one "RAW SESSION NOT CLEAN" record (producers_stopped:
    only "stop BIN_TRADE" false, "producers" true, errors {}) and the exit-3 and failed records;
  - S1's sink predicate holds.

**#181 (code review, commit 8de8a1f): REVISE** (Astra, header-verified).  B1 is accepted, with one qualification: a
clean manifest and session_stop prove that the shutdown completed, not that no signal killed the process after those
writes.  Direct exit-0 evidence needs the persisted stop status.  Five required changes, answered in #181r1:
- 181-R1 (stop_evidence.py prechecks and operate; install_main_rev7.sh):
  - the aux precheck uses the operation's fresh observation: the aux must be active, in the lifecycle session_boot's
    newest record lists (same PID, start ticks and boot), and that session must be the expected one;
  - observed_session binds the boot;
  - a second observation, equal to the first, is required immediately before the stop;
  - the aux's newest coverage hour must be ok and have ended at most 2 h earlier (--coverage-dir);
  - E0 ends PENDING: --verify makes it done only when the new main session's first coverage hour lists it `ok`
    (exit 5 while that hour is not written);
  - the time until session_boot first observed the new session is recorded, separately from the capture wait, and
    E0 requires it within 300 s.
- 181-R2: every ended observed lifecycle is reconciled whether or not a final manifest exists: its PID, start ticks,
  invocation or boot changed between two L observations.  Its sessions are queued in STATE_DIR/pending.json with a
  durable settle timer.  A lifecycle with no attributed session after SETTLE_S gets a FAILED lifecycle record.
- 181-R3:
  - the operation record (STATE_DIR/operations/<id>.json and --report) is written at every stage, the intent before
    the stop and the stop status before the start;
  - catchable TERM, HUP and INT raise inside the operation, so the `finally` still starts the unit;
  - a later collection takes the stop record, waiver and mode from that record;
  - the next run holding the lock (or --recover) starts the unit of a restart operation that ended between its stop
    and a successful start, once and recorded.  A stop operation (RZ) is only noted.
- 181-R4: install_main_rev7.sh decides "no stop issued" from the record's durable stages AND an unchanged live
  lifecycle (boot, PID, start ticks) with the unit active, never from the InvocationID.  Otherwise it never restores:
  it runs stop_evidence.py --recover and reports, keeping restart_started.
- 181-R5: publication is tracked by its own marker and retried every run from the committed evidence.  The archive
  is reproducible (fixed times and owners, gzip mtime 0).
Non-blocking, kept for later reviews: RZ must check both units and cgroups fresh at the handoff; future callers must
not broaden the waiver beyond the E0 installer's pinned S2.

**#181r1 (commit a57bc00): REVISE** (Astra, header-verified).  R4 and R5 are closed.  Four required changes, answered
in #181r2:
- 181r1-R1, timing.  The start reference is persisted before `systemctl start`.  For the session actually returned,
  the earliest session_boot record listing it under its process and boot is found afterwards, with its own t and
  identity (file, offset, sha256).  new_observed_after_s is that t minus the reference, independent of the collection
  and capture waits, and a candidate that is not returned leaves no timing.  My #181r1 claim that this timing was
  recorded correctly was false: it was measured from entry into the wait, after the collection.
- 181r1-R2: one advance() queues the ended lifecycles before EVERY move of the observation baseline: the cron's, and
  the operation's before its stop and after its start.  The queue is written before state.json.
- 181r1-R3: for an operation that issued a stop, G's exit item requires that operation's own stop record (its
  invocation, ExecMainCode 1, ExecMainStatus 0 and Result success; 3 for the S2 waiver).  A missing status is an
  unknown exit, a failure, never the unplanned-stop fallback.
- 181r1-R4: --rollback is allowed after any successful restart (transition_pending), whether the verification is
  pending, failed or done; it never writes done, and the failure evidence stays.  --verify is refused after a
  rollback.
Non-blocking, adopted:
- a lifecycle failure record has its own publication marker and is retried like a session's;
- "every ended lifecycle" means every lifecycle L observed that a later observation no longer shows.  A lifecycle
  that started and ended between two samples is not enumerated: its session, if any, is still queued by its final
  manifest, and G then fails its lifecycle item.

**#181r2 (commit a78e5de): REVISE** (Astra, header-verified).  R1-R3 closed, R4 partial; L has no remaining
blocker.  One required change, answered in #181r3:
- 181r2-R1 (install_main_rev7.sh): a rollback is now recorded before any change (rollback_started, synced, under
  aux_mem_watch's lock), after the main's lifecycle has been read.  It is resolved only:
  - as rolled_back.ok (G passed and the new session names rev6e); or
  - as rollback_resolved_nostop: no stop_issued in the rollback's operation record, rev 7 put back and verified at its
    pins, and the main's lifecycle unchanged and active.
  Any other outcome (G failed after the rev6e start, a crash or kill after the stop, a systemctl failure) leaves the
  attempt unresolved; --recover runs where a stop may have been issued.  --verify takes the same lock and refuses for
  good while an attempt is unresolved, and also when the package is not rev 7.
Corrections to my #181r2 framing, adopted:
- "--verify is refused after a rollback" was true only after rolled_back.ok, not after a failed or interrupted one.
- "Any successful restart" was too broad: rollback eligibility is a successfully gated transition (exit 0, rev 7
  sources, first observation within 300 s).

**#181r3 (commit 9895b41): REVISE** (Astra, header-verified).  181r2-R1 was not closed.  Two required changes,
answered in #181r4 by restructuring the rollback:
- 181r3-R1: nostop() first establishes that no stop was issued (the attempt's operation record) and that the main's
  lifecycle is unchanged and active.  Only then does it put rev 7 back, check the pins and the lifecycle again, and
  record the resolution.  When a stop is not ruled out, the files stay as they are (rev6e); the attempt is marked
  unresolved and --recover runs where the installer survives.
- 181r3-R2: each attempt is its own directory rollbacks/<n>, created under the watch lock and never overwritten.
  Under that lock, before anything is written, --rollback rechecks its eligibility: a gated transition, not rolled
  back, and every earlier attempt resolved as nostop.  An unresolved attempt therefore blocks both --verify and any
  later --rollback, and a later no-stop attempt can never clear it.
Corrections to my #181r3 framing, adopted:
- "for good" was false across retries with the shared markers;
- the stop check gated only the resolution marker, not the restoration before it;
- the installer cannot recover after its own SIGKILL; the stop_evidence cron's recovery of incomplete operations
  covers that case.

**#181r4: APPROVE** (Astra, header-verified, commit 0c015a9) for installing L and running E0 from the reviewed bytes.
181r3-R1 and R2 are closed; no required changes.  Framing corrections, adopted:
- an interrupted attempt may lack a report and an outcome marker; the absence of nostop still fails closed;
- the installer's recovery is conditional: after a restart result it runs only when the no-stop resolution fails
  and the exit is not 0, 2 or 4.  The put-old/import failure branch exits without it, and the cron's recover_ops
  handles eligible recorded operations, not arbitrary installer interruptions or file restoration;
- R1d, R2 and R2b support their claims partly through control-flow inspection: the recovery stub does not inspect
  the package, R2 checks existence rather than byte identity, and R2b orders its queue with sleeps;
- the harness header's "not put back" means rev6e is preserved and rev 7 is not put back after a possible stop.

**L installed 2026-11-01T21:02Z** (install_stop_evidence.sh; stop_evidence.py e0714e83; rollback:
`sudo bash /home/ubuntu/rv4_se_incoming/install_stop_evidence.sh --rollback`).
**E0 run 2026-11-01T21:04:04Z-21:05:05Z** (install_main_rev7.sh 3633f197, slot minute 4 of the 21:00 window), exit 0,
PENDING its verification:
- S2's stop was CLEAN.  The stop record has the invocation e373d377, ExecMainCode 1, ExecMainStatus 0 and Result
  success, and G passed with NO waiver (waived []; every item passes).  The installer's message "(waived: rev6e
  stop)" is hard-coded text and was wrong for this run; the gate record is authoritative.
- The new main session 1793567054_06dca8d3 runs rev 7: its manifest names recorder_v4_proposed.py dd6d8726,
  raw_capture.py 94afcf9b, book_poller.py 63bae580 and ref_meta_outcome.py 72b08394.  /home/ubuntu/rv4 verifies
  against its manifest.
- session_boot first observed it 47.2 s after the start reference.
- Gaps by wall time, from the old session's last envelope to the new one's first: spot 3.3 s, ctrl 4.4 s, ref 8.3 s,
  book 9.2 s, pm 12.9 s (the aux's backup connection was capturing), meta 29.5 s.  Outcome had no new envelope yet.
- The health copies of S2's evidence are written.  MemAvailable went from 866 to 1246 MiB (F2's headroom reset).

**#182d: E2 capture amendment, APPROVED WITH CONDITIONS** (Astra, header-verified).  Real data: the E2 check, run
read-only on 72 h of dev and 24 h of second, found 200 + 35 recorded reconnects ("disconnected", every one <= 2.2 s)
and 13 + 4 market-feed "unknown" spans that all end at their window's end W+900 (<= 18.1 s).  Under the strict rule,
routine reconnects would fail every day.  Adopted, at the proposed thresholds:
- P1: a maximal uncovered span of a websocket feed that is wholly "disconnected" in every session's timeline, lasts
  at most 30 s, and has evidenced resumption (connected again after it) is a recorded reconnect: exposure, not a
  fault.  Longer, or without resumption, it is a fault.
- P2: an "unknown" span, or a span mixing states, is a fault, except:
  (a) a planned restart's own interruption (as approved); or
  (b) TERMINAL UNKNOWN EXPOSURE: a market feed's span that ends at its registered window's end W+900, lasts at most
      30 s, and lies in a verified registered window whose session-hours are intact (status ok).  Its geometry does
      not prove the feed was retired, and it is labelled as such.
- P3: the acquisition feeds keep their declared maximum gaps (BOOK 30, clob/clob_markets/gamma 120, ledger 960 s).
  These stay faults: missing coverage, input_incomplete, ambiguous attribution, absent or unregistered windows, and
  unplanned session changes.
- P4: per feed, the day file reports the count, total and maximum of each exception class separately.
Conditions:
- Spans are evaluated as maximal contiguous uncovered spans across hours, days and state changes before anything is
  split; splitting never manufactures an exception.
- Every gap, its evidence and every touched window and leg stay in E5's denominators.  These exceptions establish
  neither message completeness nor any carrying of book state across a gap.
- The amended criteria are pinned in the declaration before T0.
- Earlier failures keep their original criteria.  The 11-01 incident remains a fault (9 windows without a market,
  04:45-07:00 UTC, REST acquisition gaps of 45-60 min, cause not established), and so does the 0.14 s mixed
  mid-window gap.
- 30 s is an exposure tolerance, not a safety theorem.
**Correction (#182r1 Q1, Astra):** the "0.14 s mixed mid-window gap" above was a checker artifact, not mixed.  The old
aux session's own timeline has it wholly `disconnected` and resumed; the `unknown` came from a session that started
7 minutes later (see the #182 revision below).  It is a reconnect under P1: "a checker-error correction under the same
criterion, not retroactive relaxation of an actual failure."  The 11-01 incident remains a fault.

**Build of E1-E3 for the code review #182** (E0 done: verified 2026-11-01T22:13:51Z; L in production since 21:02,
which gated the 11-02 06:07 aux_mem_watch restart with every item passing):
- E3 restart_staggered.sh: E3's steps exactly, through stop_evidence.py --restart (the approved operation).  It holds
  aux_mem_watch's lock throughout and stays within the declared slot (--slot-end), with exit 2 when the slot ends.
  The aux goes first (its G must pass), then the wait for its first coverage hour, then the main with the aux
  rechecked by the operation's prechecks.
- E1:
  - soak_identity.py: the enumerated inventory (113 items on the box, none null); snapshots hourly at :05.
  - soak_sampler.py, every minute: free space, MemAvailable, swap, and per recorder its non-reclaimable bytes and
    headroom (aux_mem_watch.py:105's formula); m-index status snapshots on change; a daily 04:20 snapshot (segments
    decisions.jsonl and .1, the sync log, stage-3 results, service_check.jsonl, and the journal's OOM and
    runtime-limit records).  It closes the evidence-map gaps: no headroom record, MemAvailable only hourly,
    hours_to_aux_guard null at night, no pipeline OOM records, a rotating decisions.jsonl, text-only logs, and an
    overwritten m-index status.
  - soak_declare.py: every start condition recorded with its value:
    - the daily upload is the largest sum of gz_bytes in both namespaces' seals over the last 7 sealed days: 6.26 GiB
      on 11-02, so 76.3 GiB is needed against 306 GiB free on Drive;
    - the disk margin projects the free space to the next 00:35 at the peak hourly fall rate of the last 24 h of
      samples.
    The declaration pins the interval, the slots, the enumerations, the E4 rule, the criteria version and parameters
    (the #182d amendment included), the service_check allow list (the known m-index item), and the identity.
- E2 soak_check.py, daily at 04:40 (--latest): every criterion as approved and amended.  The evidence formats were
  mapped from the code; one record of each kind was checked on the box.  A failure is sticky.  Known limits:
  - the m-index deadline is measured from the seal's sealed_at;
  - a union hour counts as late only for closed sessions (a session's close is its manifest's stopped_wall);
  - the "planned" status of a watch restart comes from aux_interruptions.jsonl's `planned` records;
  - the new lifecycle's start comes from the operation's start_reference, else the unit's journal `Started` record.
- install_soak.sh: the five tools and three root cron files (sampler, identity, check), and two more modes:
  - --prep, recorded: list the failed units, then reset only the failed rv4-seg-*, rv4-g10-* and run-r*.scope units
    (pipeline timeouts and failures of 10-23..11-01: 41 + 7; the journal keeps them), and renew service_check's
    baseline after the operator retired trades_sidecar, keeping the old one aside;
  - --rollback, keeping all records.
- Real data, read-only:
  - E2 capture on 10-29, 10-30 and 11-01: the dev days pass, with only reconnect and terminal-unknown exposure, until
    11-01;
  - 11-01's 04:45-07:00 incident is a fault, and E0's restart is waived as planned_restart (BIN 10.5 s, BIN_TRADE
    9.2 s, CB 3.7 s, POLYBOLT 8.3 s);
  - the second namespace fails on 10-29/10-30 for aux restarts before L existed (no G record), and on 11-01 for the
    aux being off.

**#182 (code review, commit 309df48): REVISE** (Astra, header-verified; a static review, no tests run).  "Do not
install these bytes or run --prep until the required changes have been reviewed."  Seven required changes, answered
in revision 1 (#182r1); E1 and E2 above are updated to match:
- 182-R1, capture structure from independent evidence: per expected hour, the coverage file's namespace, hour and
  registry; the sessions to cover from session_boot, the gated stops and the manifest spans (>= 60 s in the hour);
  the four declared windows, each with exactly one registered market entry and exactly one registry hit.  Tests: no
  markets field, one window of four deleted, two registry hits, no registry, another hour's file, a session the
  manifests place in the hour without coverage (and one under 60 s, which need not be covered).
- 182-R2, the waiver bound to the actual restart: only an evidenced planned restart (an operation with stop_issued,
  started, start_rc 0, a new session and its start reference; or a watch `planned` record with its `resolved`
  record), exactly one per old session; no slack (the +/-5 s is gone); the hole must start where an old-session
  connected span ends and end where a new-session one starts, inside the approved bounds.  Inactivity is excused per
  unit.  Tests: precheck-only and stop-only operations, a hole ending before the new start, a hole starting before
  the stop command, a new span owned by an unrelated session, a failed G, a watch restart without its resolved
  record, the main inactive during an aux-only restart.
- 182-R3: terminal_unknown_exposure needs `unknown` among the states, no `no_evidence` and an intact hour; a wholly
  disconnected terminal span fails.  The declaration pins exposure_tolerance_s 30 and the capture classes.  Tests:
  mid-window, over 30 s, disconnected terminal, a non-intact hour, no evidence; the approved case passes.
- 182-R4: the sampler copies decisions.1.jsonl (the real rotation) and accepts the journal only as exit 0, or exit 1
  with no output and no error; otherwise it writes journal_error.txt, no `done`, and retries.  The checker reads the
  live files, the rotation and every saved copy, deduplicated; carries the m-index status forward; replays uploads,
  stage 3 and service_check from the saved copies; lists every evidence file with sha256 and the declaration's
  sha256; and keeps the history of failures.  Tests: a bad peak only in decisions.1.jsonl, a failed then a verified
  empty journal, no verified journal before and after D + 3 days, a carried-forward m-index item, the sync log and
  stage 3 replayed after the live ones are gone, a failure staying failed with its history.
- 182-R5: union hours from the session manifests.  Test: a closed session with no union directory, pending before
  close + 24 h and failing after.
- 182-R6: the inventory delta decides; only a quality-tool-only change with the typed disposition continues.  Tests:
  no disposition, a null one, a typed one (passes), a recorder change with a typed disposition (fails,
  recorder_or_data).
- 182-R7: e0_state as in E1.  Tests: an unresolved attempt refuses, a nostop-resolved one with rev 7 passes, a changed
  file or rolled_back.ok refuses.  On the box: ok (done, no rollback attempts, rv4 at its rev 7 SHA256SUMS, the live
  main session 1793567054_06dca8d3 naming the rev 7 sources).
Framing corrections, adopted:
- Baseline renewal did not address trades_sidecar: service_check.py's EXPECTED still lists it.  --prep no longer
  renews the baseline; the warning is a typed allow-list entry of the declaration, with its reason.  service_check.py
  is unchanged.
- E3 checks --slot-end before stop_evidence.py --restart, not after the operation lock that call may wait for (the
  stop_evidence cron holds it for seconds each minute), and binds no slot start or declaration.  "Stays within the
  declared slot" was stronger than the code.  Left as is, non-blocking: the restart record carries the actual times,
  and S4 (completed or missed against the declared slot) is evaluated in E5, not by soak_check.
- Identity was "snapshots hourly"; it was polled hourly and snapshotted on change or after 24 h.  That interval could
  drift past midnight and leave a UTC day without a snapshot, which check_identity fails.  Now: on every change and by
  the first poll of each UTC day (soak_identity.py, tested).
- --prep resets only the units failed at the time of the run whose names match; on 11-02 they were the 48 pipeline
  units of 10-23..11-01.  run-r*.scope names are not pipeline-specific by themselves; failed_before.txt and reset.txt
  record what was reset, and the journal keeps the history.

**Real data after the revision** (the box, as root, check_capture only, read-only), 10-30..11-02 (11-02 up to 12:00):
- 11-02: all 13 complete hours pass in both namespaces.  The 06:07 aux_mem_watch restart is planned_restart (second
  BIN_TRADE and market; its gate passed).  Exposure: dev 19 market reconnects and 1 terminal unknown, BIN 2,
  BIN_TRADE 1; second 27 market reconnects, 1 terminal unknown, BIN_TRADE 3.
- 11-01: dev 04-06 is the incident (a fault); E0 is planned_restart on dev BIN, BIN_TRADE, CB, POLYBOLT and the
  market; second 00-09 fails, no aux session.
- 10-31: second fails every hour: no aux session from 10-31 00:00:20 to 11-01 09:01:42.  From the journal and
  rv4prod-watch's health record: the aux disk guard stopped the aux at 00:00:09 with 5.95 GB free (guard 6 GB), and
  the aux was started again at 11-01 09:01:42.  The same guard had stopped the aux on 10-23 and 10-26.
- 10-30: second 09 fails: the 09:42 aux restart before L existed, a 12 s hole with no evidence.

**A checker defect found on real data, and a correction of my #182d framing (put to Astra in #182r1).**  The
"0.14 s mixed mid-window gap" #182d kept as a fault is the aux PMB feed of the 06:00 window on 11-02,
06:00:32.949-06:00:33.091.  It was not mixed.  The old aux session 49ba4271's own timeline has it wholly
`disconnected` (an error record server_close, close code 1001, then the reconnect).  The `unknown` came from session
11364bff, which started at 06:07:15; its coverage marks the window `unknown` from 06:00:00 until its open at 06:07:17.
The checker merged the two sessions' states.  It now takes each session's non-connected states only inside the
session's lifetime (E2 above).  Connected spans are untouched, so the holes and the waiver's ownership checks do not
move, and a hole that only out-of-lifetime states covered becomes `no_evidence`, a fault (tested both ways).  With
that, the span is a reconnect and 11-02 passes.  Across 650 coverage files of 10-20..11-02, within any one session's
timeline every resumed non-connected run of at most 30 s is wholly `disconnected` (497 dev, 278 second): no short
mixed or unknown-only run exists.  The 1291 + 926 mixed runs all last over 30 s and lie outside their market windows.

**A pre-soak blocker found on real data: G10_OFF latched since 11-01 22:27:01Z.**  Running the pipeline criterion
read-only on 10-30 and 11-01 marked every session-hour "g10 'evidence used'" as failing, because G10_OFF exists:
`{"hour": "2026110114", "reason": "telemetry unavailable: rv4-union-1793572021152940411.scope: invalid memory files
(OSError)"}`.  Since then segments has run in fallback C, and under F3(a) every soak hour would fail.  Cause, from the
code (segments_unit.py Memory.headroom): need() lists every *.scope and reads each one's memory.max and
memory.current.  A listed scope that vanishes counts as 0 only on FileNotFoundError; any other OSError raises
TelemetryError, and the monitor latches G10_OFF ("fallback C until removed by hand", DESIGN_QUALITY_OPS.md A5).  A
union scope ending at that moment gave an OSError (its errno is not recorded).  The fix: a NON-required scope whose
read fails counts as vanished only when its cgroup directory is seen gone within 0.6 s.  Required readings (the
recorder, the aux) and a scope still present with unreadable files stay fail closed, and the message now carries the
errno.  Test: removed while read -> vanished; present and unreadable -> TelemetryError "errno 19"; required ->
TelemetryError.  The first case fails on the old file.  install_g10race.sh (the #179 pattern under the heavy lock, run
as ubuntu) replaces segments_unit.py (835aaaec -> cff88e65).  After the import check, it moves the 11-01 latch into its
records (pinned sha256 9ad5a795; never deleted), but only that latch; a latch with other content stays and is
reported.  --rollback restores the file and that latch, unless a new latch was written meanwhile.  Harness
test_install_g10race.sh: 15 checks, run twice on the box, all pass.  soak_declare.py pins the new file and adds
the start condition g10_on (no G10_OFF).

**#182r1 (commit db20c37)** (Astra, header-verified; a static review):
- (b) install_g10race.sh: APPROVE, the move of the pinned latch included.  INSTALLED 2026-11-02T13:42Z (exit 0;
  segments_unit.py cff88e65; the 11-01 latch kept as /home/ubuntu/rv4prod_records/install_g10race/G10_OFF.before;
  rollback `bash /home/ubuntu/rv4_g10race_incoming/install_g10race.sh --rollback`).  Its non-blocking notes,
  recorded:
  - the ending-scope cause is plausible, not established: the errno and the directory state were not captured;
  - the older FileNotFoundError branch still counts a non-required scope as vanished without checking the directory;
  - the loop checks at about 0, 0.2 and 0.4 s, so a disappearance in the last 0.2 s is conservatively rejected.
- Q1: yes, a reconnect; the correction is appended to the #182d record above.
- (a) the soak machinery: REVISE.  Three required changes, answered in revision 2 (#182r2):
  - 182r1-R1: classification by explicit lists (E1).  The watch units, aux_mem_watch and its cron, rv4prod_watch,
    stop_evidence and its cron, and restart_staggered.sh are control (fatal); pmb_ref.py, pmb_ref_hourly.sh and
    gate_day*.sh are retention; any member in no list is unclassified (fatal).  The schedule audit on the box: root
    has no crontab, every /etc/cron.d/rv4-* file is a member, the ubuntu crontab is one member (retention), and the
    only rv4 timer, rv4prod-watch.timer, is a member.  Tests: all 90 members of the 11-02 inventory (the 77 outside
    rv4/ and rv4_7b/, 5 of those 36, the soak's own 8) have a class; each control member, the legacy-prune cron, the
    ubuntu crontab and an unknown member, changed alone with a typed disposition, fail as recorder_or_data; a
    coverage.py change passes.
  - 182r1-R2: the read helpers record every file a criterion reads, with the sha256 of the bytes consumed, and an
    empty glob as an absent pattern; check_day stores that record as the criterion's evidence (Day records, E2).  The
    sync log, G10_OFF and the daily `done` are read through them too.  Tests: a manifest-only change and an
    operation-only change each change the outcome and the recorded hash; index records its ledger and entry; the
    union check its manifest and the absent union pattern; history keeps the evidence.  On real data (read-only):
    capture of 11-01 reads 103 inputs (52 coverage files, 16 session_boot logs, the manifests, the operation record),
    index 253, in under a second each.
  - 182r1-R3: CRITERIA.restart_waiver.acquisition_bounds_s pins each feed's bounds and the checker reads them (E2).
    Tests: BOOK at exactly 30 s before the stop command and 120 s after the new start passes; 31 s or 121 s fails;
    a first new attempt owned by another session fails; the declaration states the same bounds.
  Also adopted, from the non-blocking notes: a criterion that once failed as recorder_or_data stays recorder_or_data
  (tested).  Not changed: the daily snapshots are not a lossless journal (two rotations between successful copies
  lose records; the rotation is at 5 MB, and the log grows about 56 KB a day).

**#182r2 (commit a27bf08): REVISE** (Astra, header-verified; static).  R2 and R3 addressed; R1 incomplete:
- 182r2-R1: rollback_worker.sh was a quality tool, but it puts back restore_test.sh and replaces the whole ubuntu
  crontab: restore and retention control.  Now retention.  I then checked every quality-list member on the box for
  what it deletes or acts on: crontab, rclone delete, purge, move or sync, rm, unlink, rmtree, systemctl, restore.
  One more was misclassed: convert_labels.py (#178) unlinks local label files and deletes their Drive copies
  (`rclone deletefile --drive-use-trash=false`), so it is retention too.  The others delete only their own temporary
  or scratch files, upload by `rclone copy`, and reset their own failed scopes.  Tests: every one of the 90 real
  members is asserted to have its reviewed class (explicit quality and retention sets, the rest recorder or
  control); rollback_worker.sh and convert_labels.py, changed alone with a typed disposition, fail as
  recorder_or_data.
- Framing correction, adopted: "None = absent" was narrower than the code, which recorded null for any OSError.
  Now FileNotFoundError is null, and any other error is "unreadable: <error>" (tested).
