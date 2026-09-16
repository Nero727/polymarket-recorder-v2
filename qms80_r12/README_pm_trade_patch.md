# Recorder v3 deployment package - QMS #80 r11

Astra authored the remaining acceptance and cutover work at the operator's request
(2026-09-16). This revision has not received an independent audit. The production recorder,
sidecar and study repository are untouched on this PC. Dune remains on hold.

Start with **ONBOX_ACCEPTANCE_PROCEDURE.md**, the controlling, sequential AWS procedure.
It contains the capture recheck, isolated tests, stop-before-install cutover and rollback.
Every failed gate means HOLD; an on-box agent must not edit this package to manufacture PASS.
The AWS handoff is in AWS_HANDOFF.txt. Pins are in SHA256SUMS and FILE_PINS_R12.md.

## What is unchanged

`recorder_v3_proposed.py` is the deployable schema3 recorder, not installed yet. It logs
PM_TRADE/PM_TRADE_REJECT with the raw payload, normalized fields, optional transaction
hash, invalid-secondary-field markers and counters. feed_start records tokens_up_dn;
heartbeat/window_reap carry trade counters. The approved patch and replay/checker files
are unchanged. PM_BOOK/BIN/CB formats are unchanged; deterministic replay showed identical
PM_BOOK output under the tested inputs. Live cadence/reconnect timing is not claimed
identical: trades call _touch() and therefore affect staleness supervision.
Transaction linkage is not fill-level identity or venue completeness.

`recorder_v3.service` still directly supervises the venv Python process with the approved
production arguments, Restart=always/5s, SIGINT, control-group, timeout30 and journal
output. Only its comments changed. Start-rate limiting is disabled, not a guarantee of
recovery from every fault. The withdrawn wrapper proposals remain withdrawn.
`trades_sidecar.service` is retained as historical proposal material: DO NOT deploy it.

## What the package finishes

- `onbox_unit_tests.sh` delegates to `onbox_gate.py tests`. Unique paths/unit names,
  ownership-aware cleanup, a shared lock and a nonzero failure verdict replace the old
  print-only shell test. Reports/captures stay in a fresh /tmp/rv3-test-* directory.
- Five systemd cases cover clean stop, startup interruption, restart transitions,
  genuine fast failure plus stop during backoff, and SIGKILL containment. Every stop
  requires successful cgroup/process inspection. The sampler is corroborating evidence,
  not proof between sample times. Cleanup failures prevent PASS.
- `onbox_gate.py capture FILE VERIFY_CAPTURE_PY` verifies the historical on-box file,
  its exact launch arguments, and reruns both pinned checkers. All three verify_capture
  booleans and all eighteen smoke booleans are mandatory. Its exit0 alone is not inferred
  from verify_capture's unconditional exit0. This closes the outstanding gate on AWS;
  another Windows-PC rerun is no longer required. Archive and transfer the evidence.
- `onbox_gate.py effective` verifies the effective production properties before start;
  `empty SAVED_CGROUP` distinguishes empty/removed from inspection failure.
- The checklist saves the actual old unit/wrapper/code, refuses unreviewed drop-ins,
  stops OLD before installation, verifies empty, installs/reloads/verifies then starts.
  A concrete restoration path preserves all captures and the sidecar.

## Validation boundary

Local bash syntax and Python compilation are recorded in the final handover. There is
no systemd/AWS access on this PC: Linux runtime, sudo policy, unit transitions and actual
cutover are required on-box gates, not claimed local successes. The historical record
remains verbatim with updated qualifications beside it. Prior local smoke/replay reports
remain prior evidence, not newly executed results.

## r9 repair and bounded drop-in authorization

The driver now requests systemctl show --all and accepts omitted values ONLY for the
five required-empty list properties. Nonempty lists fail. DropInPaths already accepts
omission/empty and rejects nonempty after cutover. Environment must remain exactly
PYTHONUNBUFFERED=1: omission is a failure. RestartUSec, TimeoutStopUSec and
StartLimitIntervalUSec remain required values (5 s, 30/10 s, 0). R11 accepts known
equivalent unit renderings numerically; unknown/missing values fail, never default.
KillSignal already accepts 2 or SIGINT. Unknown/missing required properties still HOLD.

The direct unit already contains the intended capture flags and is unchanged in r9.
The procedure conditionally authorizes moving only the proven profile-only drop-in out
of the active configuration, AFTER stop/empty. Both wrappers remain unchanged; rollback
restores the original drop-in selecting run_recorder_100ms.sh. Full contents and live
argv equality must be established first. profile-save/effective/profile-compare tie the
old actual argv, proposed unit, effective new unit and new actual argv together.
R11 accepts the on-box content-shape inspection, with remaining backup/equivalence and
stop/empty conditions mandatory. T1 evidence does not establish unrun T2-T5.

## R11 lifecycle evidence repair

ExecMainCode is diagnostic only everywhere. T1/T3 combine successful unit result,
no contradictory nonzero exit, session closure and verified containment. T2 establishes
bounded successful startup interruption, not a complete recording. T4 proves four starts
and nonzero exits in the manager journal and observes backoff; NRestarts is not authority.
T5 requires timeout/SIGKILL manager records targeting the ready stub and verified emptiness;
reset wait-status properties are irrelevant. T3 uses journal ordering, not reset service
timestamps. Missing Result requires positive journal proof; unknown required state fails.
Manager evidence is restricted to PID1 and the unique unit. The 117 pure tests include
absent/empty/unexpected-value fixtures for all 31 requested properties.

Recorded T1 and the pinned capture recheck are accepted evidence. Run the repaired full
five-case systemd suite once because T2-T5 never ran. No new 25-minute smoke or repeat
of its passed recheck is required. Nothing here was executed against AWS; author-reviewed
fixtures cannot guarantee every runtime shape. The approved recorder and unit are unchanged.
