# The main recorder on rev 7, the stop gate, the resize, and the prospective seven-day soak (design for QMS #180)

Your rulings: #176 R1/R2; #177 Q2 (one common interval, declared in advance; S4 on day 4; safe closure; R2
finalization) and Q4 (the S6 contents); #179r1 (the resize gate, 179r1-R1, and its consequence: the main recorder
moves to rev 7 first).  #179 is installed (DESIGN_READINESS.md, 2026-11-01T19:41:48Z).  The recorder code itself does
not change: the main gets the rev 7 bytes the aux has run since its stage 2.

## E0. The main recorder to rev 7 (first)
**Why.**  rev6e's feed stop waits 2 s, so a stop can end with a feed not confirmed stopped.  Of the main's 5 stopped
rev6e sessions, 3 are clean.  The other 2 (10-15 b24e1484, 10-22 S1) have the same journal record:
- producers_stopped has only "stop BIN_TRADE" false, and "producers" true (every producer thread verified ended);
- errors {} and cleanup_errors {};
- the sink fully closed: accounting closes on every stream, and nothing dropped, unwritten or rejected after close.
rev 7 gives each feed up to STOP_FEED_S 10 s inside SHUTDOWN_TOTAL_S 170 s, with SINK_RESERVE_S 60 s kept for the
sink; the unit's TimeoutStopSec is 180.  All 21 stopped aux sessions ended clean: true, 17 of them on this
recorder_v4_proposed.py (dd6d8726) and 4 on the earlier rev 7 build (b3b33482).
**What changes.**  Only /home/ubuntu/rv4, the main recorder's runtime.  The readers use /home/ubuntu/rv4_7b
(segments_hourly.sh:29, checked against its manifest), and /home/ubuntu/rv4 is only the main's code and the shared
venv.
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
   - both units active;
   - the aux's current session observed by session_boot, and its last coverage hour ok (its backup Polymarket
     connection and Binance trades cover the main's restart gap);
   - outside 00:00-03:30 UTC, and between minutes 4 and 9 of a 15-minute window;
   - box free space above the aux guard plus 2 GB;
   - the six source files in rv4_7b at their pins.
2. Back up the six files and SHA256SUMS, install the pinned bytes, write the manifest, and check it.  Then an import
   check with the unit's interpreter.  Any failure restores and verifies the backups, and nothing is restarted.
3. `systemctl restart recorder_v4`.
4. Evidence (transition_<ts>.json):
   - the old session through the stop gate (G).  For this one rev6e stop, a gate failure is a KNOWN INCIDENT ("rev6e
     stop", #179r1), recorded with its sink evidence, only when ALL of these hold:
     - the only false steps in the journal's producers_stopped are "stop <feed>" steps, and "producers" is true;
     - errors and cleanup_errors are empty;
     - the full sink predicate holds;
     - the exit status is 3.
     Anything else is a recorder fault: stop and report.
   - the new session: its manifest's sources_sha256 equal to the rev 7 pins; observed by session_boot within 5 min;
     its first coverage hour ok;
   - the gap per stream: the old session's last envelope m to the new session's first m (the same boot, so the same
     CLOCK_MONOTONIC).
5. Rollback: restore the backups and restart.  That stop is a rev 7 stop, gated as in E3.
F2: this restart also resets the main's memory headroom (62 MiB on 11-01; the trigger is 40 MiB).

## G. The stop gate (stop_gate.py), one tool for E0, E3 and the resize
For a stopped session (namespace, session, unit):
- the process: session_boot's observed record for the session gives the unit, PID and start time.  The journal's exit
  of that PID gives the exit status, which must be 0.  The unit has no remaining process of that PID.
- the manifest (session_manifest.json):
  - clean true;
  - cleanup_errors empty;
  - final_sink_status satisfying raw_capture.py:637-644, field by field: state closed; no failures, unwritten,
    dropped or rejected_after_close; writer and compressor not alive; qsize, inflight, pending and compress_backlog
    0; accounting closes for every stream;
- the session's ctrl stream: a session_stop event and no producer_stop_timeout event.  G runs right after the stop,
  while the session's last ctrl chunks are on the box (the nightly cleanup removes uploaded chunks), and binds their
  gz_sha256.
Output: gate_<session>.json with each item, its evidence and sha256, and pass only when every item passes.  A missing
item is a failure, never a pass.  Sink counters never stand in for a producer stop (#179r1).

## RZ. The resize (only if the operator approves A, t3.small -> t3.medium)
After E0, with both recorders on rev 7:
1. Hold the label, heavy and union locks (no quality job mid-run), then stop the aux, then the main.  Both must pass
   G, and the gate records are persisted (and copied to Drive).  Any failure HALTS the resize and is recorded as an
   incident (#179r1-R1).
2. The operator, in the AWS console: stop the instance, change its type to t3.medium, start it.  If the public IP
   changes (no Elastic IP), the ssh alias is updated.
3. After boot: both units active (they are enabled; ExecCondition disk checks pass); a new boot id in session_boot;
   both new sessions observed; MemTotal >= 3500 MiB, so segments_unit's caps become 600/800 MiB (F3a, no install).
4. Record resize_<ts>.json:
   - the gate records and the boot ids;
   - the gap per recorder by wall clock, from stopped_wall to the new anchor_wall, with both chrony states.  The boots
     differ, so the monotonic clocks are not comparable.
Then the F3 measurement: the backlog clears (every hour validated within 20 h), with recorded peaks below the caps.

## E1. Declaration (soak_declare.py), before the interval starts
- Start conditions, checked and recorded.  Any failure means no declaration:
  - E0 done; RZ done if A was approved;
  - R1: Drive free >= 9 x the measured daily upload (7 days + 2 days of finalization) + 20 GiB;
  - S3 margins: the projected box free space at the next nightly low, minus the aux guard, >= 24 h at the measured
    peak write rate;
  - MemAvailable >= 300 MiB;
  - both recorders active, and no NEW m-index attention item (the 10-24 absent second seal predates the soak and is
    listed as known);
  - every #179 change installed (the pinned sha256s).
- The declaration file soak_declaration_<T0>.json, written before T0:
  - the interval [T0, T0 + 168 h), with T0 a full UTC hour at least 1 h after the declaration;
  - the S4 restart at T0 + 84 h (outside 00:00-03:30, at minute 4-9 of a window), and the closing restart at
    T0 + 168 h;
  - the expected hours (168 per namespace) and windows (672 x 2 legs per use), enumerated independently of any
    output;
  - the identity of the configuration: sha256 of every file in /home/ubuntu/rv4_quality, /usr/local/lib/rv4prod,
    /home/ubuntu/rv4 and /home/ubuntu/rv4_7b, the unit files and drop-ins, the ubuntu crontab and /etc/cron.d/rv4-*;
  - the criteria version.
  It is committed to the repo and uploaded to Drive before T0.  Any change of that identity during the interval is a
  deviation (S5).

## E2. Daily criteria (soak_check.py), per soak day D
It runs twice: at 04:30 the next day (after seals, sync and stage 3), and again at D + 2 days (labels need the 22 h
deadline).  It writes soak/day_<D>.json: per criterion pass, fail or pending, with its evidence files and sha256.
- Capture:
  - both units active the whole day, with NRestarts unchanged;
  - the only session changes are planned ones, each passing G: an aux_mem_watch "planned restart rc=0", or the S4 or
    closing restart, matched against session_boot;
  - EVERY expected hour of each namespace has a session with coverage `ok`.  An hour without one fails, except the
    measured restart gap of a planned restart, which is recorded.
- Seals: both namespaces' day seals `complete`, adjacency ok.
- Sinks: every session that stopped passes G.  No unexplained loss interval in coverage.
- Index: every sealed chunk of D indexed within 24 h; no new m-index attention item.
- Uploads: the nightly sync DONE with md5 check 0 missing / 0 different in both namespaces; stage 3's remote rebuild
  passes.
- Pipeline (F3):
  - every hour validated within 20 h, with lag median and max;
  - no OOM kill or timeout of a pipeline scope, with peak_mib recorded and a missing reading reported as unknown;
  - a label for every hour by its deadline + 6 h;
  - a chain-check result for every sampled window;
  - union results for the hours of closed sessions (pending until they close), and no union republication of an hour
    whose contexts did not change (F1).
- Resources:
  - the day's minimum of hours_to_aux_guard >= 24;
  - minimum MemAvailable >= 300 MiB;
  - the main recorder's non-reclaimable headroom >= 40 MiB (F2).
- Health: service_check warnings only from a documented allow list.
- S5 classification:
  - a recorder or data fault (a lost or absent hour beyond a restart gap, a stop failing G, a crash, an unplanned
    restart) FAILS the soak: the seven days restart after the fix, declared again;
  - a quality-tool fault (a job failed and was recovered, no data lost or mislabelled) is recorded, and the soak goes
    on.

## E3. Staggered restart (restart_staggered.sh), at T0 + 84 h and at the end
- Preconditions: both active; outside 00:00-03:30; minute 4-9 of a window; disk margin ok.
- Steps:
  1. Restart the aux.  Wait until session_boot observes the new aux session and its first coverage hour is `ok` (up
     to 80 min).  On a timeout, stop and report; the main is not touched.
  2. Restart the main.  Wait until session_boot observes the new main session.
- After it: each old session passes G (both are rev 7 stops: exit 0, clean true, the full predicate).  The gap per
  stream is measured from the old session's last envelope m to the new one's first.
- Output: restart_<ts>.json.  The closing restart at T0 + 168 h closes both soak sessions; capture goes on in new
  sessions.

## E4. Archive reconstruction during the soak
- One manual restore test (restore_test.py) of one soak day of each namespace, from Drive alone, recorded.  The
  monthly test (03:30 UTC on the 3rd) counts too if it falls inside.
- Reproducible reader: 4 windows per use, chosen deterministically (the lowest sha256(str(window_ts)) of soak days 4,
  5, 6 and 7).  Each is exported twice, from the box and from a Drive-only restored copy (roots mapped), with the same
  universe and use.  The sha256 of the two event files must be equal.

## E5. Finalization and the report (soak_report.py, S6)
- After T0 + 168 h, the tool waits for: the last day's seals and sync; the index; the union results of the closed
  sessions; the labels of every hour; the chain coverage labels.  Each wait is reported, and missing required
  evidence means deferred or failed, never a pass.
- Report contents (your Q4), each bound by sha256:
  - the declaration and its identity;
  - the configuration timeline (no change, or the deviations);
  - the daily criteria;
  - faults and their S5 decisions;
  - availability of the main and the aux over the expected wall time, absent sessions and seals included;
  - restart gaps and the G records;
  - uploads, failures and recoveries;
  - retention and deletions during the soak: stage 3, the nightly cleanup, prune_rpc and legacy_prune, labelled
    discard;
  - the restore and reconstruction identities;
  - indexing latency and attention items;
  - resource peaks and trends, with disk and Drive forecasts;
  - pipeline latency against the deadlines, failure and retry counts, first builds against rebuilds, and the
    clearing of the post-close union backlog;
  - per use, window and leg: states with reason categories (F3b), and admitted, unknown and unvalidated exposure over
    the full expected time;
  - the chain sampling design and pre-selection counts and rates (F4);
  - the reader-reproduction identities (E4);
  - evidence precedence: the reader's tests for missing, stale, conflicting and invalid inputs, with their results;
  - the DELTA re-probe over the soak's union singles, compacted hours included.  Measurements are retained, and an
    equal identity within 60 s is listed as a candidate to investigate;
  - the extract limits and deviations.
- The report is committed and uploaded, then goes to you for certification.

## Order
1. Review of this design (#180).  Then build E0 with G, with tests and a harness; code review; run E0.
2. RZ if the operator approves A.  Without A, F3 stays open: the soak can run, but the certificate needs F3's
   throughput proof on the 2 GiB host (300/500 MiB caps).
3. Build E1-E5 (code review), declare, run the soak, finalize, report.

## Questions for Astra (#180)
- Q1 Is E0 (in-place rev 7 bytes in /home/ubuntu/rv4, no unit or ENTRY change, one restart, the rev6e known-incident
  rule) safe and sufficient?
- Q2 Is G the positive stop evidence 179r1-R1 requires, for E3 and RZ alike?
- Q3 Are E1-E5 sufficient for #176 R1/R2 and #177 Q2/Q4?
- Q4 Anything that could let a soak pass with missing evidence, or lose or mislabel data?
