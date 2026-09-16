# Finish recorder v3 on AWS - QMS #80 r12

Authored by Astra at the operator's request, 2026-09-16. This revision is author-reviewed,
not independently audited. The recorder changes and direct systemd settings retain their
prior approval. R12 explicitly authorizes gate 5 (section 4 cutover below) using the
recorded smoke and T1-T3 passes, subject to its backup/equivalence/stop/empty/effective
configuration checks. T4's census and T5 are NOT pre-cutover requirements for this run.
They remain not established; the historical full-suite FAIL stays unchanged.
Dune stays on hold. No trading or research implementation is authorized.

## Rules for the entire session

Run as ubuntu, with sudo only where specified. Never stop, restart, edit, or signal the
trades sidecar. Never delete or truncate a capture, including a partial capture. Preserve
every test/report directory. Do not run two acceptance/cutover sessions concurrently.
Stop at the first failed gate and report the command, exit status, evidence directory,
and whether production is running. Do not change thresholds, timeouts, units or code to
make a test pass. The explicit rollback below is the only recovery authorized here.
An on-box failure is a HOLD, not permission to improvise.

Paths below are examples for this box; use the actual freshly transferred r12 package path
as RV3_PACKAGE. Keep prior packages/evidence unchanged. Check SHA256SUMS before running.
Record every command, output and exit status in a fresh evidence directory. Avoid piping
a command through tee unless pipefail is enabled; do not confuse tee's status with the
command's status. Existing files must not be overwritten by evidence collection.

## r12 authorization and resume ruling (before section 1)

The r11 attempt left production untouched. Reuse the recorded successful capture
recheck at /tmp/rv3-capture-o9spmt_e after confirming its capture/checker/verifier pins,
all 16 arguments, 3 acceptance and 18 smoke booleans, exit0 and PASS.json. Preserve its
output. No repeat of that passed recheck or the 25-minute capture is required. Refresh
preflight, clock, disk, identities and new package pins; run the 119-test pure suite:
`$RV3_PY test_onbox_gate_properties.py`.

The preserved r11 run at /tmp/rv3-test-wf3xyslv reports T1/T2/T3 PASS: 0.456 s clean stop,
0.049 s startup stop and actual restart with 2.42 s clean final stop. Preserve those
records and /home/ubuntu/rv3-r11-evidence-LLbRRyD2. Confirm their recorder/unit pins,
containment and cleanup evidence before cutover. The approved recorder and unit remain
unchanged. No additional capture, recheck or isolated systemd run is required tonight.

Decision: the exact four-cycle T4 census and the forced-timeout T5 experiment are not
load-bearing for THIS bounded, reversible cutover to direct systemd supervision. Normal
stop, startup stop, restart, data capture, containment and exact configuration checks
are the relevant demonstrated protections. Repetition of an intentionally failing
process is not proof of healthy recovery; forcing a hang is not needed to validate the
already observed normal stop. Record T4 as incomplete and T5 as not run, not PASS.
Automatic healthy recovery and forced SIGKILL behavior remain unvalidated observations.

The earlier gate was over-specified: CLI properties can be reset and CLI/journal reads
are not one atomic snapshot. Fixtures encoded those assumptions rather than validating
a live manager. R12 separates required deployment evidence from diagnostic fault tests.
The optional T4 driver now treats an incomplete fourth cycle as pending within its
existing deadline, instead of failing as soon as its start is visible without its exit.
This is not a claim that the exact cause of the preserved r11 failure is established.

Rulings on the relayed diagnosis: the reported blockers are harness assertions, not
reported recorder defects; T4/T5 fault paths are nevertheless unestablished. The rate-
limit explanation is unsupported. The approved template has Restart=always, RestartSec=5
and StartLimitIntervalSec=0; not-found/unloaded property defaults prove nothing about its
active policy. The reported census exception is NOT the driver's deadline error: the
r11 branch first counted >=4 starts. A separate 3/3 census cannot be assumed to describe
that same filtered snapshot. Preserve and inspect the exact pre-failure observations.

Read-only diagnostic extraction before stopping production (no new experiment):

```bash
python3 - /tmp/rv3-test-wf3xyslv/commands.jsonl <<'PY'
import json, sys
for line in open(sys.argv[1], encoding='utf-8'):
    record = json.loads(line)
    e = record.get('evidence', {})
    if not isinstance(e, dict):
        continue
    command = e.get('command', [])
    if any(str(x).endswith('-4.service') for x in command):
        print('UTC', record.get('utc'), 'RC', e.get('rc'), 'COMMAND', command)
        print(e.get('output', ''))
PY
```

Also print the preserved *-4.service file. Identify the LOADED operative-property check
before start, the property read preceding the failing journal snapshot, that snapshot,
and the post-cleanup samples. If live loaded policy actually contradicts the approved
template, HOLD as a real configuration discrepancy. If defaults belong only to an
unloaded/not-found unit, reject the rate-limit story. An unresolved census count alone
does not block this authorization. Do not request another approval merely to relay it.

I accept the on-box inspection of override.conf for the r9 content-shape condition.
No further Astra round is needed for those same bytes. Before moving it, still archive
contents/hashes and verify all remaining r9 conditions: complete directory/effective
drop-in census, no extra settings/symlinks, both wrapper backups, exact live argv/default
equivalence, old service stopped and empty. Different bytes or failed conditions mean
HOLD with evidence. The bounded move and rollback in sections 4/5 remain authorized.

The retained /tmp/rv3-acceptance-ubuntu.lock FILE is intentional. Do not delete it.
A file's existence is not a held flock. Ensure the previous session has exited/closed
its lock descriptor, then acquire normally. If flock -n fails, identify the holder and
HOLD; do not unlink the file or kill an unknown process. Do not retain the cutover lock
while launching the test runner (it acquires the same lock). Take it again for cutover.

## 1. Preflight and pins (production unchanged)

- Transfer this entire finalized r12 package from the Windows PC, preserving LF bytes. In its directory,
  run `sha256sum -c SHA256SUMS`; all entries must pass. Verify the manifest itself against
  the SHA256 given in Astra's final response. The manifest deliberately excludes itself. See the r12 ruling above.
- Set `RV3_PACKAGE` to that absolute directory and `RV3_PY=/opt/recorder_v2/venv/bin/python3`.
  Record `date -u`, `timedatectl`, `systemctl --version`, `$RV3_PY --version` and
  `$RV3_PY -m pip show websocket-client`. Require NTPSynchronized=yes now; a constant clock
  error is not detectable from wall-minus-monotonic stability alone.
- Record `systemctl show recorder_v2.service trades_sidecar.service` and inspect `/proc`
  command lines. Require exactly one production recorder and one sidecar, active, and
  record their PIDs plus `/proc/PID/stat` start ticks. Historical PIDs 689/656 are not gates.
  Record the actual supervisor, disk free, capture paths and Drive sync configuration.
  Require enough free space for the tests and preserved capture copies (at least 2 GiB).
- Verify `/opt/recorder_v2/recorder.py` is still
  `da118e1c7de35dd49e22a5c6feb3037950c0a455dce5884f4680fcfe261065ed`.
  Verify a read-only copy of `verify_capture.py` is
  `6b10d5f5d7ab3fdd4ee3d225f7ed2cf96c4135d897a57fe2688e642d651f4e42`.
  Do not replace either file during preflight. Set RV3_VERIFY to that verifier's path.
- Require `sudo -n true`, unified cgroup v2, Python websocket import, bash, flock,
  systemctl, journalctl and systemd-analyze. Run `bash -n onbox_unit_tests.sh` and
  `$RV3_PY -m py_compile onbox_gate.py recorder_v3_proposed.py smoke_check_pm_trade.py`.

## 2. Close the historical capture gate on this box

The capture recheck BLOCKS cutover until it passes. A fresh pinned recheck on the box
satisfies it; Fable's availability and a second run on the Windows PC are not required.

The historical file is `/tmp/rv3/smoke/recorder_1789504800_20260915.jsonl`, 48,916,234 bytes,
sha256 `c09e5631af1d4134b93f5a50f21ff50803f5b58634299499939ac104f522b435`.
Run (record exit status, which must be 0):

```bash
"$RV3_PY" "$RV3_PACKAGE/onbox_gate.py" capture /tmp/rv3/smoke/recorder_1789504800_20260915.jsonl "$RV3_VERIFY"
```

The driver checks the uncompressed byte pin and size, all 16 original session arguments,
runs both pinned checkers with the venv interpreter, checks the three individual
verify_capture booleans (its exit 0 alone means nothing), and all 18 smoke booleans.
It creates a fresh `/tmp/rv3-capture-*/` with commands.jsonl and PASS.json only on success.
Retain that directory and record its path. The historical record stays verbatim; read its
adjacent QUALIFICATIONS.md. This is new evidence, not a rewrite of the earlier record.

Copy the raw file WITHOUT overwrite into a fresh staging/evidence directory. Compress a
COPY if desired (`gzip -k`, never remove the source). Transfer it and the new reports off
AWS into the Windows package's `fixtures/smoke_onbox_2026-09-15/` directory using the
operator's established transfer route. At the destination verify the decompressed SHA256
above. If an identically named file exists, compare it; never overwrite an unequal file.
If the PC is unavailable, retain verified copies on the box and queue the transfer;
that delivery delay alone does not block deployment after the on-box recheck passes.
Never put the 49 MB file into the study repository or rewrite ACCEPTANCE_RECORD.

## 3. Optional isolated diagnostics (do NOT rerun for this r12 cutover)

```bash
cd "$RV3_PACKAGE"
bash ./onbox_unit_tests.sh
```

For a future deliberately scheduled diagnostic run, use ubuntu, not sudo bash. These
are retained diagnostic criteria, not additional requirements tonight. The driver
uses a retained advisory lock, a fresh /tmp directory and UUID unit names under
/run/systemd/system. It refuses collisions, creates only those units, and copies only
the proposed recorder into the test directory. Its sampler is a joined Python thread.
The test unit is derived from the approved unit: only paths change, and T5 uses a stub
with a 10 s stop timeout. No production or sidecar file/service is mutated.

| Gate | Required evidence |
|---|---|
| T1 | 90 s capture, <=5 s stop, successful unit result, no nonzero clean-stop status or contradictory manager exit, one session_start/stop, empty cgroup/no process. ExecMainCode is diagnostic only |
| T2 | Stop after 1 s, successful bounded stop (<30 s), no timeout/SIGKILL/failure evidence, empty cgroup/no process. Initialization may be interrupted; potentially partial tape is preserved, not certified as a complete capture |
| T3 | Actual restart; distinct nonzero PIDs, old PID gone, replacement cgroup only new PID; manager UNIT_STOPPED/UNIT_STARTED ordering on journal timestamps; two session_start/stop pairs and clean final stop. Service timestamp properties are diagnostic only |
| T4 | Four manager start records and four explicit nonzero main-process exits; auto-restart/activating/MainPID0 observed before stop; after >RestartSec inactive/empty. NRestarts and wait-status properties are diagnostic only |
| T5 | Ready stub ignores INT/TERM; unit timeout, manager stop-sigterm timeout AND SIGKILL targeting that PID, 9-20 s elapsed, empty cgroup/no process. No wait-status inference; timeout10 tests escalation semantics, not the production timeout30 bound |
| All | No overlap observed at 0.5 s sampled times; no sampler inspection errors; production/sidecar PID+start-tick identities unchanged; owned units stopped, emptiness verified, owned unit files removed, daemon-reload successful |

Equivalent known time units are compared numerically; missing/unknown is never zero.
Environment permits quoting of the one required assignment. Omitted empty lists are
empty. Missing Result requires positive manager journal success/timeout evidence;
unexpected nonempty Result fails. Nonzero clean-stop status or contradictory manager
failure still fails. Inactive ControlGroup may be cleared: the owned test unit's known
cgroup path is inspected. ActiveState/MainPID/LoadState and observed backoff remain
required; unknown state is not inferred safe. Only PID1 records scoped to the unique
unit can supply manager journal evidence; application messages cannot impersonate it.

Sampling alone is not proof of continuous non-overlap. T3 combines sampling with
systemd's stop/start transitions, old-process disappearance and replacement cgroup
membership. systemd controls the restart within the unit cgroup. A cgroup inspection
error is a failure, never evidence of emptiness. INT/TERM and ordinary errors enter
cleanup; SIGKILL/power loss cannot execute cleanup. In that case preserve the directory,
stop only its recorded UUID test units after verifying their ownership, and HOLD.

For such a future diagnostic run, full-suite PASS still requires exit0, verdict PASS,
no errors and complete cleanup; partial success must not be relabelled PASS. Tonight's
authorization is the explicit r12 ruling above, not a claim that the old full suite
passed. Cleanup/containment failures or genuine policy discrepancies remain blockers.
The global lock file is deliberately retained; deleting it would introduce a race.

## 4. Strict cutover checklist (each step depends on the preceding PASS)

This is deliberately a checklist for the on-box operator/Claude, not an unattended
installer. Do not paste the following commands as an unchecked batch. Record each exit
status. The OLD service must stop before any production code or unit is replaced.

### 4.1 Back up and inspect the actual live configuration

Use a fresh backup directory (`RV3_BACKUP=$(mktemp -d /home/ubuntu/rv3-cutover-XXXXXXXX)`),
record its absolute path, and preserve it. Acquire the SAME lock as the tests for the
entire cutover: `exec 9<>/tmp/rv3-acceptance-ubuntu.lock` then `flock -n 9` (must succeed).
Recheck pins, current NTP synchronization, active sidecar identity and free disk.
Record `systemctl cat recorder_v2.service` and the FULL `systemctl show recorder_v2.service`.
Save ControlGroup BEFORE stopping as RV3_OLD_CGROUP; require a nonempty /system.slice/ path.
Record its cgroup.procs and descendants, actual MainPID/recorder PID, active session/files,
ExecStart, FragmentPath, DropInPaths, kill/restart policies and timeout.

Require FragmentPath=/etc/systemd/system/recorder_v2.service, a regular non-symlink file.
The reported live wrapper is /opt/recorder_v2/run_recorder_100ms.sh; MainPID may be bash,
while the recorder is its child. Record identities and command lines for BOTH, plus the
sidecar. Do not mistake the wrapper PID for the recorder PID.

**Explicit r9 authorization: the direct unit absorbs the current capture profile.**
After the evidence and equivalence gates below pass, and ONLY after the old service is
stopped and verified empty, remove the audited profile drop-in from the active unit
configuration by moving its complete directory into the fresh backup directory. Keep
both wrappers on disk, unchanged. This is conditional authorization, not approval of
unknown drop-in contents. No other drop-in removal is authorized.

Before stopping, collect and archive:
- systemctl cat recorder_v2.service and systemctl show --all recorder_v2.service;
- full contents, names, modes/owners and SHA256 of EVERY entry under
  /etc/systemd/system/recorder_v2.service.d/, including hidden/non-.conf entries;
- every effective DropInPaths entry, including any outside that directory;
- full contents and SHA256 of run_recorder_100ms.sh and run_recorder.sh, plus any files
  they source; wrapper/recorder process command lines and /proc/PID/stat start ticks;
- the recorder child's actual /proc/PID/cmdline as a JSON argv array, its cgroup membership,
  and its current session_start.args (including omitted command-line defaults).

Removal is admitted ONLY if every effective drop-in is a regular non-symlink .conf file
in that one directory and, after ignoring comments/blank lines, contains ONLY [Service]
and ExecStart directives: clearing ExecStart and selecting the identified live wrapper.
No Environment, limits, hardening, dependencies, hooks, timers, working-directory or
other settings may be silently discarded. Require no nested directories, symlinks,
hidden/non-.conf files, sourced mystery configuration, or other effective drop-in paths.
The wrapper may perform the known interpreter selection, stdout logging and restart
loop; inspect its exports/arguments and require no extra behavior needed by the recorder
that the direct unit omits. If these facts cannot be established, HOLD and return the
full evidence above. Do not edit the unit or drop-in to force eligibility.

The proposed unit ALREADY specifies PM=100 ms, spot=50 ms, depth=999, keepalive=1 s,
staleness=30 s, gzip rotation and /var/lib/polybot_recorder/raw. Do not infer equality
from those six flags alone. Prove the FULL command line, interpreter and script paths:

```bash
"$RV3_PY" "$RV3_PACKAGE/onbox_gate.py" profile-save "$RV3_BACKUP/live-profile.json"
```

This read-only production check requires exactly one recorder in the service cgroup,
old build da118e1c..., and exact argv equality to the proposed unit (including output
path and all flags). It creates a NEW snapshot, never overwrites one. Record its SHA256.
Argument reordering or extra flags also cause HOLD; do not normalize differences away.
Inspect the old session_start.args and confirm unchanged defaults against the approved
new recorder: m15 only, discovery_poll=8, linger=10, heartbeat=30, prefetch=120, series
Bitcoin Up or Down, no duration/drop-test. Compare the new session's args after startup
as well. Missing evidence is HOLD. A template that happens to name familiar flags is
not proof of the box's current settings.

Back up the recorder, actual unit, BOTH wrappers and the complete drop-in directory,
using cp -a, before stopping. Require regular non-symlink files, record owners/modes,
and compare every source/backup SHA256 and the complete directory entry list:

```bash
sudo cp -a --parents /opt/recorder_v2/recorder.py /opt/recorder_v2/run_recorder.sh /opt/recorder_v2/run_recorder_100ms.sh /etc/systemd/system/recorder_v2.service /etc/systemd/system/recorder_v2.service.d "$RV3_BACKUP/"
```

Save the full effective output as effective-before.txt and unit text as unit-before.txt
inside the backup. Record explicit PASS for the restricted drop-in review, full argv
comparison and backup verification. Recheck live file hashes/profile immediately before
stop; any drift from the saved evidence means HOLD. Confirm the sidecar unchanged.

### 4.2 Stop OLD service, then prove it is empty

Near a window boundary +10 s, record UTC and monotonic start/end of
`sudo systemctl stop recorder_v2.service`, its exact exit status, and the unit journal
covering this interval. The previously observed old-loop timeout may recur. A nonzero
stop status is a failed gate: HOLD and inspect; do not proceed to install in this session.
Preserve any second-session file as potentially partial. Do not label it junk.

Before any copy, require ActiveState=inactive (or failed only during rollback recovery),
MainPID=0, no pending recorder job, no recorder.py or live-wrapper process anywhere in
/proc, and successful saved-cgroup inspection:

```bash
"$RV3_PY" "$RV3_PACKAGE/onbox_gate.py" empty "$RV3_OLD_CGROUP"
```

The helper accepts verified empty or verified removed, not an inspection failure.
Inspect process command lines, not a grep that can count itself; verify no child escaped
the old cgroup. The sidecar's PID+start ticks must still match. If any check fails, HOLD:
no copying, daemon-reload, or start. Record that production may be stopped. The rollback
section may restore the saved version only after the same verified-empty gate succeeds.

### 4.3 Install only after verified empty; check EFFECTIVE unit before start

Recheck package pins, profile snapshot hash and all backup hashes. The old service must
already be verified empty. Require the drop-in directory STILL matches the audited
backup entry-for-entry and byte-for-byte, and the following destination does not exist.
Move it intact out of systemd's load path (no deletion, no capture touched):

```bash
sudo mv -T /etc/systemd/system/recorder_v2.service.d "$RV3_BACKUP/retired-profile-dropins"
```

Require the source absent and the moved directory's entries/hashes unchanged. This move
is the explicitly authorized profile-only drop-in removal. Keep both wrappers unchanged.
If anything fails after this move, use section 5 rollback; do not leave the old service
pointing at an unintended base wrapper. Copy the proposed recorder and unit using
the following commands, one at a time with success checked; production is stopped:

```bash
sudo install -o ubuntu -g ubuntu -m 0644 "$RV3_PACKAGE/recorder_v3_proposed.py" /opt/recorder_v2/recorder.py
sudo install -o root -g root -m 0644 "$RV3_PACKAGE/recorder_v3.service" /etc/systemd/system/recorder_v2.service
sudo systemctl daemon-reload
sudo systemd-analyze verify /etc/systemd/system/recorder_v2.service
"$RV3_PY" "$RV3_PACKAGE/onbox_gate.py" effective "$RV3_BACKUP/live-profile.json"
```

Require the installed recorder SHA256=7ecf436beab48094ae7fc2087daca9e641101a7598afb324b118be4bf64418e6
and the installed unit hash equal to the package manifest. The `effective` check compares
ExecStart executable and complete argv, Type, User, WorkingDirectory, Environment,
Restart/RestartSec, start-rate limit, KillSignal/KillMode, TimeoutStopSec, journal outputs,
FragmentPath and absence of drop-ins. A hash of `systemctl cat` is not a substitute.
Inspect the full effective output too: no unexpected ExecStartPre/Post, ExecStop/Post,
conditions, environment files, restart exclusions or pending jobs. No start until PASS.
Do not enable/disable the service; preserve its existing enablement and name.

### 4.4 Start and confirm

Only now `sudo systemctl start recorder_v2.service`. Run
`"$RV3_PY" "$RV3_PACKAGE/onbox_gate.py" profile-compare "$RV3_BACKUP/live-profile.json"`
and require exit0. This proves the new live process argv equals the saved old argv, not
just the proposed template. Compare new session_start.args with the archived old args. Require exit0, ActiveState=active,
SubState=running, one direct venv recorder MainPID in its cgroup, expected command line,
unchanged sidecar identity, and effective configuration still PASS. Record the journal,
start UTC, old/new session IDs and stop-to-start gap. Require schema3 in the new file,
production arguments (no duration/drop test), and incoming PM_BOOK/BIN/CB plus PM_TRADE
with raw/tx fields. Wait through the first complete m15 window and its linger/poll delay;
require window_reap.trades counters agree with that window's recorded trade/reject rows,
valid discovery mapping, no unexplained inv/rejects, no restart loop, stable synchronized
clock and captures continuing to grow. Preserve all files. Check the configured sync path
still includes the production raw directory. Journal output replaces the old supervisor
log files; do not delete those old logs.

Record PASS deployed only after those checks; until then say validation pending.
No extra fault injection or discretionary restart is required tonight. Any failed post-start gate invokes the
explicit rollback below, once; if rollback fails, HOLD stopped and report.

Post-deployment follow-up replaces no historical verdict: at the first NATURAL process
failure, preserve the manager restart journal, old/new PID/session identities, actual
new live argv and evidence of resumed capture/first complete window. Merely incremented
NRestarts or repeated failing launches are not evidence of healthy recovery. If no such
event occurs, record "automatic healthy recovery not yet observed". Do not kill or hang
a healthy production recorder to manufacture it. Observe disk, capture growth and the
existing sync/supervision before ending the deployment session.

At the next planned maintenance window, a manual new-unit stop/start at a window boundary
is authorized under the same unchanged configuration: save cgroup, stop, verify empty,
start, confirm new session/first complete window and sidecar continuity, and record the
gap. No code/config replacement is part of that follow-up. Defer and label it planned
until performed; the cutover itself does not prove a stop of the new production unit.
Forced-timeout/SIGKILL validation remains deferred to an isolated future diagnostic;
a manual stop/start or natural restart must not be described as passing T5.

## 5. Concrete rollback (no guessing, no captures touched)

Use only the RV3_BACKUP created in 4.1; verify its saved hashes and original paths.
Record current ControlGroup BEFORE stopping the new service. Stop recorder_v2.service,
record result, and prove inactive/failed, MainPID0, no pending job, no recorder/wrapper
process anywhere and saved cgroup empty/removed with `onbox_gate.py empty`. If that
inspection or stop fails, HOLD; never copy over a running process. Never touch sidecar.
After verified empty, restore the exact saved files (their modes/owners are retained):

```bash
sudo cp -a "$RV3_BACKUP/opt/recorder_v2/recorder.py" /opt/recorder_v2/recorder.py
sudo cp -a "$RV3_BACKUP/etc/systemd/system/recorder_v2.service" /etc/systemd/system/recorder_v2.service
```

Both wrappers were never modified. Verify EACH against its backup, especially
run_recorder_100ms.sh. If either unexpectedly differs, HOLD rather than overwrite a
concurrent change. The original drop-in MUST be restored before reloading/starting the
old unit. If the directory was moved, require the active path absent, require the retired
directory hashes/entry list equal the original backup, then restore it intact:

```bash
sudo mv -T "$RV3_BACKUP/retired-profile-dropins" /etc/systemd/system/recorder_v2.service.d
```

If the move never happened, require the active drop-in directory still equals its saved
backup. An unexpected directory or changed entry is HOLD; never merge or overwrite it.
The cp -a backup remains a recovery copy, but missing/changed retired contents require
reporting rather than improvising another restoration route. No wrapper is removed by
this procedure; restoring the drop-in reselects the preserved run_recorder_100ms.sh.
Verify restored recorder/unit/drop-in hashes and all original ownership/modes, run
`sudo systemctl daemon-reload`, and compare every operative effective property with
effective-before.txt (ignore runtime timestamps/PIDs/counters only). Require the original
wrapper ExecStart, all drop-in paths, environment, user, kill/restart policies and timeout.
Only after exact restoration, start recorder_v2.service once and require it active,
capturing with the old schema/build, sidecar unchanged. Record the rollback gap and why
v3 was not deployed. Do not repeat the failed cutover or repair the old stop path ad hoc.

If failure occurred before any installation, the same rollback procedure can restore
service without replacing unchanged bytes, after the verified-empty gate. If an old
stop timed out, a recovery stop must itself succeed and empty-state checks must pass
before restart. The old wrapper remains an acknowledged limitation of rollback.

## Evidence and provenance

Return the fresh capture recheck, isolated-test verdict/directory, backup hashes, live
configuration before/after, UTC gap, first complete window evidence, sync/clock/disk
checks, sidecar continuity, and final state (v3 deployed / rolled back / HOLD stopped).
Use SHA256SUMS for executable pins and FILE_PINS_R12.md for the changed-file inventory.
No AWS operation was executed by Astra on the Windows PC. Syntax checks are not Linux
execution tests. This author-reviewed handover does not claim independent certification.

Systemd semantics used here: [service restart/stop rules](https://github.com/systemd/systemd/blob/main/man/systemd.service.xml)
and [journal message IDs](https://github.com/systemd/systemd/blob/main/catalog/systemd.catalog.in).

R11's exit/result journal rules were checked against [systemd v255 unit.c](https://github.com/systemd/systemd/blob/v255/src/core/unit.c)
(unit_log_process_exit, unit_log_success, unit_log_failure). Source checks and fixtures
are not a claim of live systemd execution here or support for every journal layout.
