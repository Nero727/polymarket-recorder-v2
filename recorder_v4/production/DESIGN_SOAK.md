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

## E1. Declaration (soak_declare.py), before the interval starts
- Start conditions, checked and recorded.  Any failure means no declaration:
  - E0 done, L running, and RZ done if A was approved;
  - #176 R1: Drive free >= 9 x the measured daily upload (7 days + 2 days of finalization) + 20 GiB;
  - S3 margins: the projected box free space at the next nightly low, minus the aux guard, >= 24 h at the measured
    peak write rate;
  - MemAvailable >= 300 MiB;
  - both recorders active, and no NEW m-index attention item (the 10-24 absent second seal predates the soak and is
    listed as known);
  - every #179 change installed (the pinned sha256s).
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
  - the criteria version.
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
  Any change of the identity during the interval is a deviation.  Each deviation is recorded with its disposition:
  - a reviewed quality-tool install: the soak continues, and the deviation is listed;
  - a recorder, unit, capture-configuration or retention change: the soak fails and is declared again.

## E2. Daily criteria (soak_check.py), per soak day D
It runs at 04:30 the next day (after seals, sync and stage 3), and again after each later deadline of D's evidence:
the labels of D's last hour are due at D 00:00 + 52 h, and union criteria are due 24 h after their sessions close
(revisited until resolved).  It writes soak/day_<D>.json: per criterion pass, fail or pending, with its evidence
files and sha256.  A failure is never later turned into a pass.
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
  - Per required feed, the available time is the union of the sessions' connection epochs (websocket feeds) or of
    the spans between consecutive acquisition attempts within the cadence (acquisition feeds), inside the sink span.
    The uncovered spans of H (and of each window) are what that union leaves out, plus any absent window.
  - The only waiver is a planned restart's OWN interruption, per namespace, feed (per market) and old/new lifecycle:
    from the end of the old session's terminal epoch (or last attempt) to the start of the new session's initial
    epoch (or first attempt).  Both must be bound to the restart record:
    - the terminal epoch ends at or after the recorded stop command and before the old lifecycle's exit record;
    - the initial epoch opens after the new lifecycle starts and within 120 s of it, or for a Polymarket market,
      within 120 s of its registration;
    - the old session passed G.
    Any other uncovered span fails as a recorder or data fault, even one inside the restart's envelope interval.  So
    does an unknown epoch or attribution.  No whole hour is exempt.
  - The envelope intervals (each stream's last old envelope to its first new one) are kept for the conservative
    exposure report.  Every window and leg touched by any uncovered span or envelope interval is listed as affected
    exposure.
  - aux_mem_watch's own interruption records are reconciled with the restart records: the same old and new sessions,
    and its envelope gap as a cross-check.  Its record of an E3 aux restart (kind `unplanned`, since the watch did not
    restart it) is matched to restart_<ts>.json, not counted as a fault.
  - The only session changes allowed are planned ones (E3 and the watch's planned restarts), and each old session
    passes G.  Both units are active the whole day apart from those.
- **Seals:** both namespaces' day seals `complete`, adjacency ok.
- **Index:** every sealed chunk of D indexed within 24 h; no new m-index attention item.
- **Uploads:** the nightly sync DONE with md5 check 0 missing / 0 different in both namespaces; stage 3's remote
  rebuild passes.
- **Pipeline: DESIGN_READINESS.md F3(a) "Capacity acceptance", normative (180-R6).**
  - Every expected session-hour of D is ASSESSED by H end + 20 h: segments result present, every window
    `validated`, g10.status "evidence used", G10_OFF absent.
  - Labels by H end + 28 h.
  - Sampled chain results by window end + 20 h.
  - Union results for every hour of a closed session within 24 h of its close.
  - Zero OOM kills of pipeline scopes, counted per scope and stage.
  - Recorded peak_mib below each cap.  A missing reading is unknown, never a pass.
  - F1: no union republication of an hour whose contexts did not change.
  A deadline missed stays failed even when the job later recovers.
- **Resources:**
  - the day's minimum of hours_to_aux_guard >= 24;
  - minimum MemAvailable >= 300 MiB;
  - the main recorder's non-reclaimable headroom >= 40 MiB (F2).
- **Identity:** the configuration identity equals the declaration's, or every deviation has its disposition.
- **Health:** service_check warnings only from a documented allow list.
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
- One manual restore test (restore_test.py) of one soak day of each namespace, from Drive alone, recorded.  The
  monthly test (03:30 UTC on the 3rd) counts too if it falls inside.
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
- After the closure, the tool waits for: the last day's seals and sync; the index; the union results of the closed
  sessions; the labels of every hour; the chain coverage labels.  Each wait is reported.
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
