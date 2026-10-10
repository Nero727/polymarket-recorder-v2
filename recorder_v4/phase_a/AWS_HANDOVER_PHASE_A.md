# Recorder v4 — AWS handover, Phase A (on-box acceptance; NO production change) — revision 6c

For: the agent that executes Phase A on the AWS box -- Opus over SSH from the workstation (operator authorization
2026-10-09: "update the recorder over there when it is finished locally", only after Astra approves this package and
procedure) or a Claude agent on the box, on the operator's instruction. Written 2026-10-08/09 by Opus; requirement text
per section from Astra's QMS #102r1 review (QMS #103/#103r1 for the revision-6 additions, QMS #104 H1-H5/E3-E7/D1 for
revision 6b, QMS #104r2 F3-F5/E3-E4 and (c) for revision 6c, and the two prospectively approved QMS #104r3 H1/H2
guard replacements in `mon_check` and `after`), followed by the exact commands that implement it.
Package: recorder v4 revision 6c, `rv4/` in archive
`rv4_handover_rev6e.tar.gz`, pinned by `rv4/SHA256SUMS`; the archive's own sha256 is supplied separately (the operator,
or the workstation record of it).

## How the commands are run (revision 6b, QMS #104 H2)

Every command block below is a named step script: its opening fence reads `bash step=<NAME>` (runs on the box) or
`bash workstation=<NAME>` (runs on the workstation). Each box step is the PRELUDE followed by that block. Dependencies
are executable guards: a failed prerequisite calls `die`, which ends the step with exit 1 before any dependent command
runs. Statuses that are expected to be nonzero (lock probe, kill test, canary, FAIL/INCOMPLETE analyses) are captured
explicitly into `.exit` files and checked; nothing relies on errexit. Every `<...>` value is nonsecret.

A0 is the bootstrap: the workstation extracts the A0 step from its copy of this file and runs it with
`ssh PolyBot "ARCHIVE_SHA256=$PIN bash -s" < A0.sh`, where `$PIN` is the separately supplied archive sha256 (nonsecret). A0 then writes every later box step from the box's verified copy of this file into
`/home/ubuntu/rv4_steps/` (mode 700), so the box only executes pinned bytes. Later steps run detached from the SSH
session, with stdin closed (no command can consume the script), and the workstation polls for their `.exit` file:

```bash workstation=RUNNER
set -u -o pipefail
run_step() {    # run_step NAME: claim the step atomically on the box, then start it detached (QMS #104r2 F4)
  ssh PolyBot "cd /home/ubuntu/rv4_steps && test -f $1.sh && mkdir $1.claim && \
    setsid -f bash -c 'bash $1.sh > $1.log 2>&1; echo \$? > $1.exit' < /dev/null > /dev/null 2>&1" < /dev/null
}
step_exit() { ssh PolyBot "cat /home/ubuntu/rv4_steps/$1.exit 2>/dev/null" < /dev/null; }   # empty = not finished
```
A step can be launched once: `mkdir NAME.claim` is atomic, so a second start of a running or finished step fails
before anything runs (QMS #104r2 F4). Each box step also enforces its own prerequisites at its first line, on the box,
independently of the runner: `need` requires earlier steps to have exited 0, `after` requires them to have finished
(any status) so heavy private jobs never overlap. A step's own log holds guard messages and tool summaries only (every
private run writes to its own files). Exit 0 means the next step may start; anything else is STOP and report. A
failed step is never re-run silently: the reason is reported first, and its log, claim and exit file are kept.

```bash step=PRELUDE
set -u -o pipefail
umask 077
R=/home/ubuntu/rv4; E=/home/ubuntu/rv4_evidence; SYSPY=/usr/bin/python3; VPY=/home/ubuntu/rv4/.venv/bin/python
die() { echo "STOP: $*" >&2; exit 1; }
if [ -f "$E/A1_env.sh" ]; then . "$E/A1_env.sh"; fi      # MEMMAX, SB, HEALTH_BASELINE, LIVE_PIDS, *_ARGS (A1)
need() {        # need STEP...: every named earlier step exited 0 (QMS #104r2 F4)
  local s; for s in "$@"; do
    [ "$(cat "/home/ubuntu/rv4_steps/$s.exit" 2>/dev/null)" = "0" ] || die "prerequisite $s has not succeeded"; done
}
after() {       # after STEP...: every named earlier step has finished, whatever its status, and no private job
  local s units busy                                # still runs (a step that stopped early may have left one)
  for s in "$@"; do [ -s "/home/ubuntu/rv4_steps/$s.exit" ] || die "step $s has not finished"; done
  units=$(systemctl list-units 'rv4-*' --type=service --state=activating,active,reloading,deactivating --no-legend --plain) \
    || die "cannot list the private units"
  busy=$(printf '%s\n' "$units" | awk '$1 !~ /^rv4-mon-/ && NF && $4 != "exited" {print $1}' | tr '\n' ' ')
  [ -z "$busy" ] || die "private units still running: $busy"
}
mon_start() {   # mon_start NAME MAX_SECONDS UNIT [DIR]: supervise production while private UNIT runs (#104 H1/H3)
  local d="${4:-$E}" avail
  avail=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)       # re-measured before every heavy job
  [ "$avail" -ge $(( ${MEMMAX%M} + 492 )) ] || die "memory headroom shrank since A1 (MemAvailable ${avail} MB)"
  sudo systemd-run --unit="rv4-mon-$1" -r -p RuntimeMaxSec=$(( $2 + 300 )) -p Nice=5 -p MemoryMax=64M /bin/bash -c \
    "$SYSPY -B $R/rv4_tools.py health --duration $2 --interval 20 --grace 60 --until-done $3 --stop-unit $3 \
     $HEALTH_BASELINE --watch-dir /srv --watch-dir /home --min-free-gb 3 --min-mem-mb 300 \
     --log $d/$1_health.jsonl > $d/$1_health.json; echo \$? > $d/$1_health.exit" > /dev/null 2>&1 \
    || die "monitor $1 did not start"
}
mon_check() {   # mon_check NAME SECONDS [DIR]: bounded wait; a breach, an inconclusive or dead monitor = FAIL
  local d="${3:-$E}"
  timeout "$2" bash -c "until [ -s $d/$1_health.exit ]; do sleep 5; done" || die "monitor $1 gave no verdict"
  systemctl show "rv4-mon-$1" -p Result -p ExecMainStatus > "$d/$1_monitor_unit.txt"
  sudo systemctl stop "rv4-mon-$1" > /dev/null 2>&1; sudo systemctl reset-failed "rv4-mon-$1" > /dev/null 2>&1
  [ "$(cat "$d/$1_health.exit")" = "0" ] && jq -e '.result == "OK" and .ended == "unit_done"' "$d/$1_health.json" > /dev/null \
    || die "monitor $1: supervision through unit completion unproven, breach or failure (see $1_health.json)"
}
wait_summary() { # wait_summary FILE [DIR]: a --wait unit's retained systemd verdict; missing figures are unproven
  grep -q "Finished with result" "$1" 2>/dev/null \
    || echo "$1: systemd-run summary missing (result/resource figures unproven, not zero)" >> "${2:-$E}/unproven.txt"
}
cgroup_drained() { # cgroup_drained UNIT CGROUP SECONDS: no process left in the unit's cgroup tree (QMS #104r2 F5)
  case "$2" in "/system.slice/$1.service") ;; *) die "unexpected cgroup '$2' for $1";; esac
  local t=0 ev="/sys/fs/cgroup$2/cgroup.events"
  while :; do
    if [ -e "$ev" ]; then
      grep -qx "populated 0" "$ev" && return 0                          # the kernel's recursive emptiness flag
    elif [ ! -e "/sys/fs/cgroup$2" ] && [ "$(systemctl show -p MainPID --value "$1")" = "0" ] \
         && case "$(systemctl show -p SubState --value "$1")" in failed|dead|exited) true;; *) false;; esac; then
      return 0                                                          # removed, and the unit is verified dead
    fi
    [ "$t" -ge "$3" ] && die "$1: cgroup not verified empty after $3 s"
    sleep 1; t=$(( t + 1 ))
  done
}
unit_wait() {   # unit_wait UNIT SECONDS: bounded wait until the unit's main process has ended
  local t=0
  until case "$(systemctl show -p SubState --value "$1")" in exited|failed|dead) true;; *) false;; esac; do
    [ "$t" -ge "$2" ] && die "$1 still running after $2 s"; sleep 10; t=$(( t + 10 ))
  done
}
unit_keep() {   # unit_keep UNIT FILE: preserve systemd's verdict and resource figures BEFORE the unit is unloaded
  systemctl show "$1" -p Result -p ExecMainCode -p ExecMainStatus -p ActiveState -p SubState -p MemoryPeak \
    -p MemorySwapMax -p CPUUsageNSec -p NRestarts > "$2" || die "cannot record $1"
}
```

## What Phase A does

Phase A collects isolated acceptance evidence. It never starts, stops, restarts, edits or reconfigures the production recorder, sidecar or V3-6 bot, their units, folders or logs. **Preserve each production service's operator-authorized state. recorder_v2.service is currently stopped and must stay stopped during Phase A; verify and protect any live sidecar and V3-6 bot separately.** Phase B is a separate instruction issued after all mandatory evidence is reviewed.

Use a dedicated unprivileged service account, rv4capture, different from every production service account, with no supplementary production groups or sudo rights. Only root provisioning reads the existing bot .env to copy the three authorized API values. Recorder and analysis processes never run as the bot's UID or as root. The /home overlay alone is not an isolation boundary against same-UID /proc access.

Never print credentials, pass them as process arguments, put them in a shell command, or execute a credentials file as shell code. Keep rollback material and unscanned evidence private (umask 077). Capture stdout/stderr privately and scan before displaying or exporting them; report counts, paths and exit codes only on a failed scan.

Use bash with pipefail for every pipeline and check the producing command's exit status, not just tee/tail. Keep exit codes in separate .exit files; JSON outputs must remain valid JSON. Stop dependent work on a failed prerequisite. Preserve failed evidence. Package source bytes may only be regenerated byte-identically in A0; the private .venv is the sole permitted extra package subtree. No fixes on the box.

The corrected package/helper files and this procedure must be pinned together in a rebuilt archive before transfer. These requirements supersede conflicting commands in ONBOX_ACCEPTANCE_V4.md for Phase A. Do not run its cutover or production-hygiene steps. No production credentials may be used until the sandbox and in-process scan helpers are fixture-tested and pinned.

[Revision 6b: no deletion of any file is part of Phase A (QMS #104 H3/H5); the operator's separate decision on the
~14.5 GB of production copies already verified on Drive is not part of it either. `rv4_tools.py sync` is not used in
Phase A (QMS #104 D1).]

Box facts measured read-only on 2026-10-09 15:08 UTC (A1 re-measures them): t3.small, 2 burstable vCPU, 1.86 GiB RAM,
4 GiB swap; MemAvailable 1,050 MB, of which ~0.56 GB is held by the operator's VS Code remote/Claude session on the box;
10 GB free on the root filesystem (/, /srv and /home); systemd 255; Python 3.12.3; jq and chronyc present.
recorder_v2.service inactive (stopped 2026-10-08 04:43 UTC, operator decision); trades_sidecar.service active (one
python3 process, UID 1000, running since 2026-10-01); no V3-6 bot process running; rv4capture, /etc/recorder_v4.env,
/srv/rv4, rv4 and rv4_evidence absent.

## A0. Unpack and verify

Start a private bash session with `umask 077` and `set -o pipefail`. Require that /home/ubuntu/rv4, rv4_evidence and AWS_HANDOVER_PHASE_A.md do not already exist; refuse reuse or extraction over existing files. Check the incoming archive hash against the separately supplied pin before extraction. Inspect its member inventory: only the expected rv4 files/directories and this handover, no absolute paths, parent traversal, symbolic links or hard-link entries.

Create the evidence directory, extract, and require all SHA256SUMS checks to succeed. Run make_v4.py, require its exit status zero and the declared edit count (43 in revision 6b), and then require all manifest checks again. Record both the source/archive hashes and all command exit codes. A revised archive will have a new hash; do not reuse an earlier tarball hash after any repair. Store machine-readable outputs intact, with status in separate files.

[Revision 6b, QMS #104 H2: the inventory exits nonzero on failure and enforces the exact member count (20), types,
names and no duplicates; make_v4.py runs only after all 16 pins pass.]

### A0 commands

From the workstation (the archive carries no credential):
```bash workstation=W0
scp rv4_handover_rev6e.tar.gz PolyBot:/home/ubuntu/ < /dev/null || { echo "STOP: archive transfer"; exit 1; }
ssh PolyBot "ARCHIVE_SHA256=$PIN bash -s" < A0.sh > W0_A0.log 2>&1; echo $? > W0_A0.exit   # A0.sh = PRELUDE + A0 block
```
```bash step=A0
cd /home/ubuntu || die "no home directory"
for x in rv4 rv4_evidence rv4_steps AWS_HANDOVER_PHASE_A.md; do [ ! -e "$x" ] || die "$x already exists: no reuse"; done
[ -f rv4_handover_rev6e.tar.gz ] || die "archive missing"
[[ "${ARCHIVE_SHA256:-}" =~ ^[0-9a-f]{64}$ ]] || die "ARCHIVE_SHA256 (the separately supplied pin) missing or malformed"
echo "$ARCHIVE_SHA256  rv4_handover_rev6e.tar.gz" | sha256sum -c - > /dev/null || die "archive hash"
python3 -I - rv4_handover_rev6e.tar.gz <<'EOF' || die "archive inventory"
import sys, tarfile
dirs = {"rv4", "rv4/reference_v3"}
files = {"AWS_HANDOVER_PHASE_A.md"} | {"rv4/" + n for n in (
    "ONBOX_ACCEPTANCE_V4.md", "SPEC_V4.md", "SHA256SUMS", "analyse_capture.py", "load_test.py", "make_v4.py",
    "raw_capture.py", "raw_replay.py", "recorder_v4_proposed.py", "ref_meta_outcome.py", "rv4_tools.py",
    "test_recorder_v4.py", "reference_v3/recorder_v3_proposed.py", "book_poller.py", "book_verify.py",
    "pair_compare.py", "latency_harness.py")}
with tarfile.open(sys.argv[1]) as t:
    ms = t.getmembers()
names = [m.name.rstrip("/") for m in ms]
bad = [m.name for m in ms if m.name.startswith("/") or ".." in m.name.split("/")
       or not ((m.isdir() and m.name.rstrip("/") in dirs) or (m.isfile() and m.name in files))]
ok = not bad and len(ms) == 20 and len(set(names)) == len(names) and set(names) == dirs | files
print("inventory", "OK" if ok else "FAIL", len(ms), sorted(bad), sorted(set(names) ^ (dirs | files)))
sys.exit(0 if ok else 1)
EOF
mkdir -m 700 rv4_evidence || die "evidence directory"
tar -xzf rv4_handover_rev6e.tar.gz --no-same-owner --no-same-permissions || die "extraction"
sha256sum rv4_handover_rev6e.tar.gz > rv4_evidence/A0_archive.sha256 || die "archive hash record"
(cd rv4 && sha256sum -c SHA256SUMS) > rv4_evidence/A0_sums1.txt || die "pins before regeneration"
[ "$(grep -c ': OK$' rv4_evidence/A0_sums1.txt)" = "16" ] || die "expected 16 pins"
(cd rv4 && python3 -B make_v4.py) > rv4_evidence/A0_regen.txt || die "make_v4.py failed"
grep -q " 43 edits " rv4_evidence/A0_regen.txt || die "edit count is not 43"
(cd rv4 && sha256sum -c SHA256SUMS) > rv4_evidence/A0_sums2.txt || die "pins after regeneration"
python3 -I - AWS_HANDOVER_PHASE_A.md rv4_steps <<'EOF' > rv4_evidence/A0_steps.txt || die "step extraction"
import os, re, sys
fence = "`" * 3
text = open(sys.argv[1], encoding="utf-8").read()
blocks = re.findall("^" + fence + r"bash step=(\w+)\n(.*?)^" + fence + "$", text, re.S | re.M)
names = [n for n, _ in blocks]
if len(names) != len(set(names)) or "PRELUDE" not in names:
    sys.exit(1)
body = dict(blocks)
os.mkdir(sys.argv[2], 0o700)
for n in names:
    if n != "PRELUDE":
        with open(os.path.join(sys.argv[2], n + ".sh"), "w", encoding="utf-8", newline="\n") as f:
            f.write("#!/bin/bash\n" + body["PRELUDE"] + "\n" + body[n])
print(" ".join(n for n in names if n != "PRELUDE"))
EOF
sha256sum rv4_steps/*.sh > rv4_evidence/A0_steps.sha256 || die "step hashes"
mkdir rv4_steps/A0.claim && echo 0 > rv4_steps/A0.exit || die "A0 status record"
```

## A1. Box facts and production health (read-only)

Record CPU count, systemd/kernel/Python versions, MemAvailable, disk space, load, clock status and the actual production interpreter's websocket-client version. Discover production service names without printing full command lines, unit files, environment values or journal tails. A root in-process helper may read unit/configuration text into memory and emit only the required nonsecret projection arguments, output paths, unit/user names, working directory and dependency versions. Allowlist the five recorder configuration values; redact everything else. Any raw rollback backup stays root-owned mode 600 inside a mode-700 directory outside the evidence. Do not display the backup.

Verify production file growth and heartbeat age over 60 s before each heavy step, monitor during it at least once per minute, and repeat afterwards. Record both recorder and bot process/unit health without dumping credentials. If production health deteriorates, stop only the named private acceptance unit, preserve its evidence and report failure.

[Revision 6b, QMS #104 H1: the baseline is the operator-authorized state, recorded first. recorder_v2.service is
STOPPED and must stay stopped (it is never started to satisfy a test); file growth and heartbeat apply only to a
recorder running in the baseline, so none in this Phase A. The live services are trades_sidecar.service (liveness
evidence: the unit stays active and its MainPID keeps its start time; trade notifications are too sparse for a
per-minute file-growth signal) and any live V3-6 bot process (none at the 15:08 UTC check; identified by PID, UID
and start time, never by printing command lines). The monitor (`rv4_tools.py health --expect-inactive/--expect-active/
--expect-pid`, sampled every 20 s) runs throughout every private run and ends when that run's main process has ended;
its death or missing verdict is a failed supervision check. unit-info fails closed on a failed systemctl call, a
missing unit, an unreadable required EnvironmentFile or an unparseable interpreter/program. An absent chronyc is
recorded as "unavailable", not as a failed step.]

Before running anything in parallel, document measured production headroom and explicit Phase-A CPU/I/O/memory/disk budgets. Run the acceptance units with reduced CPU/I/O priority, a cgroup MemoryMax that fits the measured spare capacity while reserving production/OS headroom, and OOMScoreAdjust making the private unit the preferred victim. Record the chosen values and resource events; a killed/throttled test is not PASS. Nice alone provides no memory or disk isolation. If headroom is insufficient, do not run beside production.

Plan space for simultaneous raw spools, compression staging, recovery copies, retained captures, tests and the outgoing evidence copy; monitor a declared minimum-free-space threshold. Five GB is only a provisional floor; the assertion that Phase A always writes under 1 GB is withdrawn. Preselect the first complete 15-minute smoke window for the later two-provider trade check before starting A6.

[Revision 6b budgets (QMS #104 H3; aggregate reserve per QMS #104r2 (c)). Memory: MEMMAX = MemAvailable − 600 MB,
capped at 2 GB; STOP below 400 MB. The 600 MB reserve is the monitor's 300 MB MemAvailable floor + the monitor unit's
own 64 MB cap + the one lightweight ownership probe's 128 MB cap (it runs beside the smoke) + 108 MB for drift; before
every heavy job `mon_start` re-measures and STOPs unless MemAvailable ≥ MEMMAX + 492 MB. At the measured 1,050 MB this
gives about 450 MB. A4 verifies the effective `memory.max` and `memory.swap.max` of a sandboxed unit and the memory
controller. A cgroup's peak includes more than the recorder's standalone RSS (page cache, children), so the
workstation peaks below are planning evidence only. Measured peaks on the
workstation: secret scan of a 46-minute two-connection capture 44 MB (revision 6b streams large files; it was
1,091 MB before), loads 60-139 MB, 71 MB for the test suite (104 tests), 66 MB for the latency
harness at 2x (server process included). The live recorder's peak is first measured here (systemd MemoryPeak in every unit record). Every
private unit also has MemorySwapMax=0, so a run over its budget fails visibly (oom-kill in its Result) instead of
pushing the box into swap. Closing the operator's VS Code remote session for the duration would add ~0.5 GB of
headroom but is not required. Disk: captures are copied to the workstation in A7 and the A9 archive carries evidence
only, so the peak is about 3.4 GB (smoke ≤ 0.5, pilot ≤ 0.8, crash + canary + lock probe 0.2, latency matrix 0.3,
loads 0.4, open chunks and compression staging up to 1.2); A1 requires 8 GiB free, checked in bytes (3.4 + the
monitor's 3 GB floor + margin), and the monitor enforces ≥ 3 GB free throughout. Zero swap allowance constrains the
private units only; it does not stop other host processes from swapping. CPU: every private unit has CPUWeight=20 and Nice=10.
The t3 burst credits are not visible from inside the box; on the default "unlimited" credit mode a CPU-heavy hour
costs a few cents, and on "standard" mode a load may be throttled and FAIL, which is then evidence, not a reason to
repeat it.]

### A1 commands
```bash step=A1
need A0
{ nproc; uname -r; systemctl --version | head -1; python3 --version; grep -E 'MemTotal|MemAvailable|Swap' /proc/meminfo
  df -h / /srv /home 2>/dev/null; uptime; timedatectl show -p NTPSynchronized -p TimeUSec
  if command -v chronyc > /dev/null; then chronyc tracking; else echo "chronyc: unavailable"; fi
} > $E/A1_box.txt 2>&1
systemctl list-units --type=service --all --no-legend --plain | awk '{print $1, $3, $4}' > $E/A1_services.txt \
  || die "service list"
REC_STATE=$(systemctl is-active recorder_v2.service); echo "$REC_STATE" > $E/A1_recorder_state.txt
case "$REC_STATE" in active|activating|reloading) die "recorder_v2 is $REC_STATE: the baseline differs, ask the operator";; esac
[ "$(systemctl is-active trades_sidecar.service)" = "active" ] || die "trades_sidecar is not active: ask the operator"
sudo $SYSPY -B $R/rv4_tools.py unit-info recorder_v2.service > $E/A1_recorder_unit.json || die "unit-info recorder_v2"
SIDE_PID=$(systemctl show -p MainPID --value trades_sidecar.service)
[ "${SIDE_PID:-0}" -gt 0 ] 2>/dev/null || die "sidecar MainPID not found"
BOT_PIDS=""
for p in $(pgrep python); do                                     # PIDs only; command lines are never printed
  [ "$p" = "$SIDE_PID" ] && continue
  c=$(sudo readlink "/proc/$p/cwd" 2>/dev/null || true)
  if [ "${c#/home/ubuntu/V3-6}" != "$c" ] || sudo grep -qa "V3-6" "/proc/$p/cmdline" 2>/dev/null; then
    BOT_PIDS="$BOT_PIDS $p"
  fi
done
LIVE_PIDS="$SIDE_PID$BOT_PIDS"
echo "sidecar=$SIDE_PID bot=${BOT_PIDS:- none}" > $E/A1_live_pids.txt
sudo $SYSPY -B $R/rv4_tools.py pid-check $LIVE_PIDS > $E/A1_pids.json || die "pid-check"
REC_USER=$(jq -r '.user // empty' $E/A1_recorder_unit.json); [ -n "$REC_USER" ] || die "recorder user unknown"
{ echo 0; id -u ubuntu; id -u "$REC_USER"; for p in $LIVE_PIDS; do awk '/^Uid:/ {print $2}' "/proc/$p/status"; done
} | sort -un > $E/A1_production_uids.txt || die "production UIDs"
INTERP=$(jq -r '.interpreter // empty' $E/A1_recorder_unit.json); [ -n "$INTERP" ] || die "interpreter unknown"
sudo -u "$REC_USER" "$INTERP" -c "import websocket; print(websocket.__version__)" > $E/A1_prod_websocket_version.txt \
  || die "production websocket-client version"
LEGACY_ARGS=$(jq -r '.recorder_settings | to_entries | map(select(.key != "--out-dir")) | sort_by(.key)
  | map(.key + " " + .value) | join(" ")' $E/A1_recorder_unit.json) || die "legacy settings"
[[ "$LEGACY_ARGS" =~ ^(--[a-z-]+\ [0-9.]+\ ?){4}$ ]] || die "legacy settings not four numeric values"
HARNESS_ARGS=$(jq -r '.recorder_settings | "--pm-throttle-ms " + .["--pm-throttle-ms"] + " --depth-n " + .["--depth-n"]' \
  $E/A1_recorder_unit.json) || die "harness settings"
MEMAVAIL=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
MEMMAX_MB=$(( MEMAVAIL - 600 )); [ $MEMMAX_MB -gt 2048 ] && MEMMAX_MB=2048
[ $MEMMAX_MB -ge 400 ] || die "insufficient memory headroom (MemAvailable ${MEMAVAIL} MB): ask the operator"
FREE_B=$(df -B1 --output=avail /home | tail -1 | tr -dc 0-9); FREE_GB=$(( FREE_B / 1073741824 ))
[ "$FREE_B" -ge $(( 8 * 1073741824 )) ] || die "free space ${FREE_B} bytes below the 8 GiB budget: ask the operator"
[ "$(systemctl --version | awk 'NR == 1 {print $2}')" -ge 247 ] || die "systemd too old for ProtectProc"
BASE="--expect-inactive recorder_v2.service --expect-active trades_sidecar.service"
for p in $LIVE_PIDS; do BASE="$BASE --expect-pid $p"; done
{ printf 'MEMMAX=%sM\n' "$MEMMAX_MB"
  printf 'SB=(-p User=rv4capture -p Group=rv4capture -p NoNewPrivileges=yes -p CapabilityBoundingSet= -p PrivateTmp=yes'
  printf ' -p ProtectProc=invisible -p TemporaryFileSystem=/home:ro -p BindReadOnlyPaths=/home/ubuntu/rv4'
  printf ' -p ProtectSystem=strict -p Environment=PYTHONDONTWRITEBYTECODE=1 -p MemoryMax=%sM -p MemorySwapMax=0' "$MEMMAX_MB"
  printf ' -p CPUWeight=20 -p IOWeight=20 -p Nice=10 -p OOMScoreAdjust=1000)\n'
  printf 'HEALTH_BASELINE=%q\nLIVE_PIDS=%q\nLEGACY_ARGS=%q\nHARNESS_ARGS=%q\n' "$BASE" "$LIVE_PIDS" "$LEGACY_ARGS" \
    "$HARNESS_ARGS"
} > $E/A1_env.sh || die "budget file"
. $E/A1_env.sh
printf 'MemAvailable %s MB; MEMMAX %s; free %s GB\n' "$MEMAVAIL" "$MEMMAX" "$FREE_GB" > $E/A1_budgets.txt
sudo $SYSPY -B $R/rv4_tools.py health --duration 60 --interval 20 $HEALTH_BASELINE --watch-dir /srv --watch-dir /home \
  --min-free-gb 3 --min-mem-mb 300 --log $E/A1_health.jsonl > $E/A1_health.json || die "baseline health"
sudo install -d -m 700 -o root -g root /root/rv4_rollback || die "rollback directory"
sudo sh -c 'umask 077; systemctl cat recorder_v2.service > /root/rv4_rollback/recorder_unit.txt' || die "unit backup"
```
(The revision-6 source tarball of the recorder directory is dropped: it is Phase-B rollback material, and the
directory may hold production data.)

## A2. Private environment and service identity

Create the .venv inside the verified package, pin websocket-client to the actual production interpreter's version, install pytest and record versions. Check pip's own exit status. Provision rv4capture only if that name is unused, as a system account with no login shell, no home, no sudo rights and no production groups; if an account already exists, stop for an identity check. Do not change production users or permissions.

Make the package and venv readable/executable but not writable by rv4capture. Create each new private capture directory owned by rv4capture with mode 700. These changes affect package staging and private acceptance paths only. The sandbox must be able to import websocket and create a test file inside its bound capture directory while failing to read production secrets or write the package. Set PYTHONDONTWRITEBYTECODE=1 and disable pytest's package-local cache. Do not broaden the mount to the bot directory or the whole user home to repair an import failure.

### A2 commands
```bash step=A2
need A1
cd $R || die "package directory"
python3 -m venv .venv || die "venv"
.venv/bin/pip install --no-cache-dir --disable-pip-version-check \
  "websocket-client==$(cat $E/A1_prod_websocket_version.txt)" pytest > $E/A2_pip.txt 2>&1 || die "pip"
$VPY -c "import websocket, pytest, sys; print(sys.version.split()[0], websocket.__version__, pytest.__version__)" \
  > $E/A2_versions.txt || die "venv versions"
if id rv4capture > /dev/null 2>&1; then die "rv4capture already exists: identity check needed"; fi
sudo useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --user-group rv4capture \
  || die "useradd"
id rv4capture > $E/A2_rv4capture.txt
[ "$(id -Gn rv4capture)" = "rv4capture" ] || die "rv4capture has extra groups"
sudo chmod -R a+rX,go-w $R || die "package permissions"
sudo install -d -m 755 -o root -g root /srv/rv4 || die "/srv/rv4"
```

## A3. Credentials (the authorized three API values only)

Retain the operator's choice to reuse the three V3-6 CLOB API values. Copy no wallet private key, signed order, builder/relayer key or signature material. These API credentials are not read-only: they can cancel that account's orders. They cannot create a fresh wallet signature; submitting an order also needs its wallet-signed payload. The reviewed recorder has no trading/cancellation/transfer path. That is the supported code-and-isolation claim; do not promise that arbitrary software holding these API credentials can never affect trading or submit an already signed order.

A pinned root provisioning helper reads exactly CLOB_API_KEY, CLOB_SECRET and CLOB_PASS_PHRASE from the source file, rejects duplicate/missing/empty fields and unsupported quoting or control characters, and writes only their POLY_API_* mapping to a new root:root mode-600 EnvironmentFile. Do not overwrite an existing target without verifying it privately and retaining a private rollback copy. Correctly quote values for systemd's EnvironmentFile syntax; never source this file in bash. Print only field counts and lengths. Test the encoder/reader with quotes, backslashes, dollar signs and spaces using dummy values before using real ones.

PID 1 supplies the three values to the dedicated sandboxed service through EnvironmentFile; no credential value goes into systemd-run arguments or shell history. No chmod, deletion of editor history or other change to V3-6 is part of Phase A.

### A3 commands
```bash step=A3
need A2
sudo $SYSPY -B $R/rv4_tools.py selftest-creds --systemd > $E/A3_selftest.json || die "credential selftest (dummy values)"
if sudo test -e /etc/recorder_v4.env; then die "/etc/recorder_v4.env exists: ask the operator"; fi
sudo $SYSPY -B $R/rv4_tools.py provision-creds --source /home/ubuntu/V3-6/.env --target /etc/recorder_v4.env \
  > $E/A3_provision.json || die "provisioning"
jq -e '.fields == 3' $E/A3_provision.json > /dev/null || die "provisioning did not report three fields"
```
A3_provision.json shows only: fields 3, lengths (expected 36/44/64 for key/secret/passphrase), mode 0o600, owner 0.

## A4. Prove the actual sandbox without printing file content

Use the SAME dedicated UID and sandbox for the probes and every credentialed run: User=rv4capture, Group=rv4capture, no supplementary production groups, NoNewPrivileges=yes, an empty CapabilityBoundingSet, PrivateTmp=yes, ProtectProc=invisible, TemporaryFileSystem=/home:ro, read-only bind of /home/ubuntu/rv4, and writable binds only of the current private capture directory. Include the recorded Phase-A resource limits. Require the host to apply these settings; unsupported settings do not count as isolation.

Run a pinned in-process probe that attempts to open the bot .env and the identified bot/production processes' /proc/<pid>/environ and /proc/<pid>/root/home/ubuntu/V3-6/.env. It must never read out or print content: a successful open is an immediate FAIL, with only a path/category and count reported. Do not use cat, head, grep with secret values, or commands that reveal the file when the sandbox fails. Check known live process identities immediately before probing; a disappeared PID is inconclusive, not proof of isolation.

In the same sandbox prove websocket imports from the private venv, public DNS/TLS works, the bound data directory is writable, the package is not writable, and the effective UID differs from production. A root helper may inspect namespace/service properties, but the access attempts run as rv4capture. Save only sanitized PASS/FAIL and errors, then require every isolation check to pass before supplying real credentials.

[Revision 6b, QMS #104 H1: only live PIDs from A1 are probed (the stopped recorder has MainPID 0, which is never
probed); the TLS list covers every host the recorder contacts. QMS #104r2 (c): A4 also verifies the cgroup v2 memory
controller and the EFFECTIVE memory.max (= MEMMAX) and memory.swap.max (= 0) of a sandboxed unit.]

### A4 commands
```bash step=A4
need A3
sudo $SYSPY -B $R/rv4_tools.py pid-check $LIVE_PIDS > $E/A4_pids_before.json || die "a live PID vanished before the probe"
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/a4 || die "probe directory"
DENY=""; for p in $LIVE_PIDS; do DENY="$DENY --deny-pid $p"; done
FORBID=""; for u in $(cat $E/A1_production_uids.txt); do FORBID="$FORBID --forbid-uid $u"; done
sudo systemd-run --unit=rv4-a4-probe --wait --pipe "${SB[@]}" -p RuntimeMaxSec=300 -p ReadWritePaths=/srv/rv4/a4 \
  $VPY -B $R/rv4_tools.py probe --deny /home/ubuntu/V3-6/.env --deny /etc/recorder_v4.env $DENY \
  --writable /srv/rv4/a4 --readonly $R --import websocket $FORBID --expect-no-env POLY_API_ \
  --tls ws-subscriptions-clob.polymarket.com:443 --tls ws-live-v2.polymarket.com:443 --tls clob.polymarket.com:443 \
  --tls gamma-api.polymarket.com:443 --tls stream.binance.com:9443 --tls ws-feed.exchange.coinbase.com:443 \
  --tls polygon-bor-rpc.publicnode.com:443 --tls polygon.drpc.org:443 --tls polygon.gateway.tenderly.co:443 \
  > $E/A4_probe.json 2> $E/A4_probe.systemd.txt; echo $? > $E/A4_probe.exit
sudo $SYSPY -B $R/rv4_tools.py pid-check $LIVE_PIDS > $E/A4_pids_after.json || die "a live PID vanished: inconclusive"
cmp -s <(jq -S .pids $E/A4_pids_before.json) <(jq -S .pids $E/A4_pids_after.json) || die "a PID changed: inconclusive"
[ "$(cat $E/A4_probe.exit)" = "0" ] && jq -e '.result == "PASS"' $E/A4_probe.json > /dev/null \
  || die "isolation probe FAILED (see A4_probe.json; no credentials may be used)"
wait_summary $E/A4_probe.systemd.txt
grep -qw memory /sys/fs/cgroup/cgroup.controllers || die "cgroup v2 memory controller unavailable"   # QMS #104r2 (c)
sudo systemd-run --unit=rv4-a4-mem --wait --pipe "${SB[@]}" -p RuntimeMaxSec=60 /bin/sh -c \
  'cg=$(cut -d: -f3 /proc/self/cgroup); cat /sys/fs/cgroup$cg/memory.max /sys/fs/cgroup$cg/memory.swap.max' \
  > $E/A4_memory_limits.txt 2> $E/A4_memory_limits.systemd.txt || die "memory limit probe"
[ "$(sed -n 1p $E/A4_memory_limits.txt)" = "$(( ${MEMMAX%M} * 1048576 ))" ] && [ "$(sed -n 2p $E/A4_memory_limits.txt)" = "0" ] \
  || die "effective memory.max / memory.swap.max differ from the budget (see A4_memory_limits.txt)"
```
Any `"detail": "opened"` is an isolation failure: STOP before A6.

## A5. Offline tests

With all POLY_API_* variables absent, run the pinned suite using the private interpreter, PYTHONDONTWRITEBYTECODE=1, `python -B -m pytest -q test_recorder_v4.py -p no:cacheprovider --basetemp=<new-private-test-directory>`. Save output and its actual exit code separately, under the resource budget. Require all tests to pass; record the test count of the repaired package (58 is the reviewed revision-4 baseline, not a fixed future count; revision 6 has 90; revision 6b had 106; revision 6c has 108). Two tests open loopback sockets (a local HTTP server and the latency harness's local WebSocket server); they need no external network. Preserve failures and never patch the box's copy.

### A5 commands
```bash step=A5
need A4
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/a5 || die "test directory"
mon_start a5 1200 rv4-a5-tests
sudo systemd-run --unit=rv4-a5-tests --wait --pipe "${SB[@]}" -p RuntimeMaxSec=1200 -p ReadWritePaths=/srv/rv4/a5 \
  -p WorkingDirectory=$R $VPY -B -m pytest -q test_recorder_v4.py -p no:cacheprovider --basetemp=/srv/rv4/a5/tmp \
  > $E/A5_tests.txt 2> $E/A5_tests.systemd.txt; echo $? > $E/A5_tests.exit
mon_check a5 600
wait_summary $E/A5_tests.systemd.txt
[ "$(cat $E/A5_tests.exit)" = "0" ] && grep -q "^108 passed" $E/A5_tests.txt || die "tests failed (output kept)"
```

## A6. Credentialed smoke and failure checks

Create fresh private output directories BEFORE redirection. Start roughly three minutes before a quarter-hour boundary. Run the recorder for 3,000 seconds with drop-test-s=1500, the exact production throttle/depth/keepalive arguments, and the A4 dedicated-user sandbox/resource limits. Use EnvironmentFile only for this real-reference run. Set TimeoutStopSec=180. Redirect stdout and stderr to private files. A shell wrapper must save the Python exit code to a separate file and `exit` with that same code; an echo command must not turn failure into success. Retain the transient unit until its Result, ExecMainCode, ExecMainStatus and resource events have been captured. Do not accept a missing status file or disappeared unit as success.

Monitor production health once per minute and stop only the private test on a declared threshold breach. Do not display or copy unscanned stdout/stderr into a returned artifact. A clean run requires exit 0, clean=true and the independent accounting/integrity checks; exit 3 is failure.

Only the lightweight ownership probe runs alongside A6: under the same rv4capture UID and its sandbox, without API variables, attempt a second writer on the smoke raw namespace. Require the specific live-owner refusal and exit 2, not merely a permission error. Never reuse production directories.

After A6, run the crash test and dummy canary SEQUENTIALLY under the same containment and resource limits, never as the bot's UID. The crash-test environment has no POLY_API_* variables. Wait 120 seconds, identify the exact private process/cgroup, send SIGKILL only there and wait for it to be dead before hashing every original part. Restart on that private raw namespace and verify original hashes, recovered-prefix gzip/manifests and original/tail provenance; retain both runs and their statuses.

For the canary, first create its parent/stdout/raw/legacy directories. Supply only the three documented dummy values, run for 300 seconds and retain the unavailable/rejection evidence. Its expected reference failure is not a successful credentialed smoke; G9 alone judges its secret test. None of these steps modifies production or reuses existing evidence paths.

[Revision 6b, QMS #104 H3: every private unit has a finite RuntimeMaxSec and a supervising monitor; its systemd
record (Result, ExecMainCode, ExecMainStatus, MemoryPeak, CPU) is kept before it is unloaded; every wait is bounded;
the crash test waits for the private cgroup to be empty before hashing. QMS #104r2 F5: emptiness is the kernel's
recursive flag `populated 0` in `cgroup.events` of the validated private cgroup (`/system.slice/rv4-kill1.service`,
captured while the unit runs); a removed cgroup counts only for a unit verified dead; anything uncertain runs into
the timeout and fails. QMS #104r2 F3: the canary EnvironmentFile is written by the pinned `rv4_tools.py canary-env`;
no step script, step log or archive contains the public seed values. Wait-mode units are unloaded when they end, so
their retained verdict is systemd-run's own summary in each `*.systemd.txt`; a missing summary is listed in
`unproven.txt` (unproven, never zero).]

### A6 commands

Revision 6 defaults are on and recorded in the session manifest: REST /book verifier every 15 s, PM text heartbeat
10 s, adaptive PM reconnect, the opcode-preserving CPython UTF-8 path (revision 6b), /clob-markets metadata, the
market registry; NO backup connection. A6start waits until three minutes before the next quarter-hour, records the
first complete window (the preselected two-provider check window) and starts the smoke, then runs the lock probe.
```bash step=A6start
need A4 A5
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/smoke || die "smoke directory"
now=$(date +%s); next=$(( (now / 900 + 1) * 900 )); w=$(( next - 180 - now ))
[ $w -lt 0 ] && { next=$(( next + 900 )); w=$(( w + 900 )); }
echo "btc-updown-15m-$next" > $E/A1_pilot_window.txt
sleep $w
mon_start a6 3400 rv4-smoke
sudo systemd-run --unit=rv4-smoke -r "${SB[@]}" -p RuntimeMaxSec=3400 -p TimeoutStopSec=180 \
  -p ReadWritePaths=/srv/rv4/smoke -p EnvironmentFile=/etc/recorder_v4.env -p WorkingDirectory=$R /bin/bash -c \
  "/home/ubuntu/rv4/.venv/bin/python -B /home/ubuntu/rv4/recorder_v4_proposed.py --out-dir /srv/rv4/smoke/legacy \
  --raw-dir /srv/rv4/smoke/raw $LEGACY_ARGS --duration-s 3000 --drop-test-s 1500 \
  > /srv/rv4/smoke/stdout.txt 2> /srv/rv4/smoke/stderr.txt; rc=\$?; echo \$rc > /srv/rv4/smoke/recorder.exit; exit \$rc" \
  > /dev/null 2>&1 || die "smoke did not start"
sleep 120
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/lockprobe || die "lock probe directory"
sudo systemd-run --unit=rv4-lockprobe --wait --pipe "${SB[@]}" -p MemoryMax=128M -p RuntimeMaxSec=120 -p ReadWritePaths=/srv/rv4/lockprobe \
  -p ReadWritePaths=/srv/rv4/smoke/raw $VPY -B $R/recorder_v4_proposed.py --out-dir /srv/rv4/lockprobe/legacy \
  --raw-dir /srv/rv4/smoke/raw --duration-s 30 > $E/A6a_lock.out 2> $E/A6a_lock.err; echo $? > $E/A6a_lock.exit
[ "$(cat $E/A6a_lock.exit)" = "2" ] && cat $E/A6a_lock.out $E/A6a_lock.err | grep -q "owned by another live writer" \
  || die "lock probe was not refused as specified (kept)"
wait_summary $E/A6a_lock.err
```
A6finish runs after the smoke's 3,000 s plus finalisation (about 52 minutes after the smoke started):
```bash step=A6finish
need A6start
unit_wait rv4-smoke 900
unit_keep rv4-smoke $E/A6_unit.txt
sudo cat /srv/rv4/smoke/recorder.exit > $E/A6_recorder.exit || die "no recorder exit file"
mon_check a6 600
sudo systemctl stop rv4-smoke > /dev/null 2>&1; sudo systemctl reset-failed rv4-smoke > /dev/null 2>&1
[ "$(cat $E/A6_recorder.exit)" = "0" ] || die "smoke exit $(cat $E/A6_recorder.exit) (3 = raw session not clean; kept)"
```
Crash test (no credentials):
```bash step=A6kill
after A6finish
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/kill || die "kill directory"
mon_start a6b1 600 rv4-kill1
sudo systemd-run --unit=rv4-kill1 -r "${SB[@]}" -p RuntimeMaxSec=600 -p ReadWritePaths=/srv/rv4/kill /bin/bash -c \
  '/home/ubuntu/rv4/.venv/bin/python -B /home/ubuntu/rv4/recorder_v4_proposed.py --out-dir /srv/rv4/kill/legacy \
  --raw-dir /srv/rv4/kill/raw --duration-s 300 > /srv/rv4/kill/run1.out 2> /srv/rv4/kill/run1.err' \
  > /dev/null 2>&1 || die "kill1 did not start"
sleep 120
CG=$(systemctl show -p ControlGroup --value rv4-kill1)                       # captured while the unit runs
sudo systemctl kill --signal=SIGKILL rv4-kill1 || die "SIGKILL"                  # only this unit's cgroup
timeout 60 bash -c 'until [ "$(systemctl show -p MainPID --value rv4-kill1)" = "0" ]; do sleep 1; done' \
  || die "kill1 main process not dead"
cgroup_drained rv4-kill1 "$CG" 60                              # cgroup.events: populated 0 (QMS #104r2 F5)
unit_keep rv4-kill1 $E/A6b_kill1_unit.txt
mon_check a6b1 300
sudo systemctl stop rv4-kill1 > /dev/null 2>&1; sudo systemctl reset-failed rv4-kill1 > /dev/null 2>&1
sudo find /srv/rv4/kill/raw -name '*.jsonl.part' -exec sha256sum {} + > $E/A6b_parts_before.txt || die "part hashes"
[ -s $E/A6b_parts_before.txt ] || die "no open part file to recover"
mon_start a6b2 400 rv4-kill2
sudo systemd-run --unit=rv4-kill2 --wait --pipe "${SB[@]}" -p RuntimeMaxSec=400 -p ReadWritePaths=/srv/rv4/kill \
  $VPY -B $R/recorder_v4_proposed.py --out-dir /srv/rv4/kill/legacy --raw-dir /srv/rv4/kill/raw --duration-s 60 \
  > /dev/null 2> $E/A6b_kill2.systemd.txt; echo $? > $E/A6b_kill2.exit
mon_check a6b2 300
wait_summary $E/A6b_kill2.systemd.txt
sudo sha256sum -c $E/A6b_parts_before.txt > $E/A6b_parts_after.txt || die "an original part changed"
sudo $SYSPY -I -c "import json, glob; print(json.dumps([json.load(open(f)).get('recovered') for f in glob.glob('/srv/rv4/kill/raw/dev/session_*/session_manifest.json')], indent=1))" \
  > $E/A6b_recovered.json || die "recovery manifests"
sudo find /srv/rv4/kill/raw -name '*.recovered.manifest.json' -exec grep -l '"incomplete_tail"' {} + | wc -l \
  > $E/A6b_recovered_count.txt
[ "$(cat $E/A6b_kill2.exit)" = "0" ] || die "restart run exit $(cat $E/A6b_kill2.exit) (kept)"
[ "$(cat $E/A6b_recovered_count.txt)" -ge 1 ] || die "no recovered-prefix manifest with an incomplete tail"
```
Canary (DUMMY values in a root-only file, never the real ones):
```bash step=A6canary
after A6kill
sudo $SYSPY -B $R/rv4_tools.py canary-env --target /etc/recorder_v4_canary.env > $E/A6c_canary_env.json \
  || die "canary file"                                  # QMS #104r2 F3: the public seeds live only in the pinned package
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/canary || die "canary directory"
mon_start a6c 700 rv4-canary
sudo systemd-run --unit=rv4-canary --wait --pipe "${SB[@]}" -p RuntimeMaxSec=700 -p ReadWritePaths=/srv/rv4/canary \
  -p EnvironmentFile=/etc/recorder_v4_canary.env /bin/bash -c '/home/ubuntu/rv4/.venv/bin/python -B \
  /home/ubuntu/rv4/recorder_v4_proposed.py --out-dir /srv/rv4/canary/legacy --raw-dir /srv/rv4/canary/raw \
  --duration-s 300 > /srv/rv4/canary/stdout.txt 2> /srv/rv4/canary/stderr.txt; rc=$?; echo $rc > /srv/rv4/canary/recorder.exit; exit $rc' \
  2> $E/A6c_canary.systemd.txt; echo $? > $E/A6c_canary.exit
mon_check a6c 300
wait_summary $E/A6c_canary.systemd.txt
sudo cat /srv/rv4/canary/recorder.exit > $E/A6c_recorder.exit || die "no canary exit file"
[ "$(cat $E/A6c_recorder.exit)" = "0" ] || die "canary recorder exit $(cat $E/A6c_recorder.exit) (kept)"
```
Expected: the canary recorder exits 0 (a refused reference login is not a raw-session failure) and its raw ctrl stream
reports `reference_feed_unavailable` with reason `ref_credentials_refused` (or `ref_closed_auth_failed`). In A7 the
canary analysis is expected to exit 1 (G6 fails because the dummy login is refused); only its G9 result counts.

### A6d. Paired pilot of a second PM connection (QMS #103r1 R1, #104 P5) -- after the canary, no credentials

Requirement: a temporary, separately identified raw-only second connection, across at least two complete windows,
with separate forced drops of only the primary, only the backup, and both; report backup-only published changes per
primary-gap second and per window, matched arrival differences, ambiguous identities and added CPU/storage/latency.
A day without natural gaps is not proof of no benefit; ongoing dual capture only if the pilot shows a real gain.
[Revision 6b, QMS #104 P5: pair_compare reports exact event identities with multiplicities, unambiguous backup-only
price changes and trade notifications inside/outside primary gaps, ambiguous excess and the snapshot/BBO/announcement
categories; it attributes no cause. Permanent dual capture still needs the box pilot, a natural soak and the capacity
decision.]
```bash step=A6dstart
after A6canary
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/pilot || die "pilot directory"
now=$(date +%s); next=$(( (now / 900 + 1) * 900 )); w=$(( next - 180 - now ))
[ $w -lt 0 ] && { next=$(( next + 900 )); w=$(( w + 900 )); }
sleep $w
mon_start a6d 3400 rv4-pilot
sudo systemd-run --unit=rv4-pilot -r "${SB[@]}" -p RuntimeMaxSec=3400 -p TimeoutStopSec=180 \
  -p ReadWritePaths=/srv/rv4/pilot -p WorkingDirectory=$R /bin/bash -c \
  "/home/ubuntu/rv4/.venv/bin/python -B /home/ubuntu/rv4/recorder_v4_proposed.py --out-dir /srv/rv4/pilot/legacy \
  --raw-dir /srv/rv4/pilot/raw $LEGACY_ARGS --duration-s 3000 --pm-backup --drop-plan 900:pm,1800:pmb,2400:all \
  > /srv/rv4/pilot/stdout.txt 2> /srv/rv4/pilot/stderr.txt; rc=\$?; echo \$rc > /srv/rv4/pilot/recorder.exit; exit \$rc" \
  > /dev/null 2>&1 || die "pilot did not start"
```
```bash step=A6dfinish
need A6dstart
unit_wait rv4-pilot 900
unit_keep rv4-pilot $E/A6d_unit.txt
sudo cat /srv/rv4/pilot/recorder.exit > $E/A6d_recorder.exit || die "no pilot exit file"
mon_check a6d 600
sudo systemctl stop rv4-pilot > /dev/null 2>&1; sudo systemctl reset-failed rv4-pilot > /dev/null 2>&1
[ "$(cat $E/A6d_recorder.exit)" = "0" ] || die "pilot exit $(cat $E/A6d_recorder.exit) (kept)"
```

### A6e. Receive-path latency harness (QMS #103r1 R6) -- after A6d, no credentials, no external network

Requirement: a paced local WebSocket server with message ids and send times through the real receive path, raw sink,
legacy handler/log, keepalives, fsync, rotation and compression, at the declared 1x/2x rates with bursts; report
received/missing ids, send-to-callback, callback-to-enqueue, admission-lock wait, whole callback and writer queue age
(p50/p95/p99/max). Application delay under load only, not venue-to-host latency. [Revision 6b: the production
legacy throttle and depth from A1; 64 MB chunks and a 60 s fsync, so rotation, compression and periodic fsyncs
happen during each 180-second run (each result reports `chunks_finalised_by_stream` and `periodic_fsyncs`); each
result carries the measured package pins and the websocket-client version.]
```bash step=A6e
after A6dfinish
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/latency || die "latency directory"
fails=0
for cfg in "lib1x --utf8-check library --rate 1316" "codec1x --utf8-check codec --rate 1316" \
           "codec2x --utf8-check codec --rate 2632 --spot-rate 1200" "dual1x --utf8-check codec --rate 1316 --connections 2" \
           "slowlegacy --utf8-check codec --rate 1316 --slow-legacy-ms 5"; do
  set -- $cfg; name=$1; shift
  mon_start a6e_$name 600 rv4-lat-$name
  sudo systemd-run --unit=rv4-lat-$name --wait --pipe "${SB[@]}" -p RuntimeMaxSec=600 -p ReadWritePaths=/srv/rv4/latency \
    $VPY -B $R/latency_harness.py /srv/rv4/latency/$name --seconds 180 --fsync-s 60 --chunk-mb 64 $HARNESS_ARGS "$@" \
    > $E/A6e_$name.txt 2> $E/A6e_$name.systemd.txt; echo $? > $E/A6e_$name.exit
  mon_check a6e_$name 300
  wait_summary $E/A6e_$name.systemd.txt
  sudo cp /srv/rv4/latency/$name/latency_result.json $E/A6e_$name.json || echo "missing result" > $E/A6e_$name.missing
  [ "$(cat $E/A6e_$name.exit)" = "0" ] || fails=$(( fails + 1 ))
done
echo "$fails" > $E/A6e_failures.txt
[ "$fails" = "0" ] || die "$fails latency run(s) failed (all outputs kept)"
```
Each exit must be 0 (no missing or duplicated id, clean sink). The numbers are evidence for the codec/library choice
and for whether the legacy write must move off the WebSocket thread (compare `slowlegacy` with `codec1x`). A failing
configuration does not stop the remaining ones; the step then ends with STOP after all five.

## A7. Analysis and decoded secret scan

Require exactly one explicitly identified smoke session; do not expand an unchecked session_* glob into arguments. Record its identity and pins. Run analyse_capture under the dedicated service UID with the A4 sandbox/resource limits, the same three API values provided by systemd EnvironmentFile, and `--profile reference --expect-drop-test --min-age-for-outcome-s 600`. Select the matching legacy session. Preserve the JSON without appended text and write the true process exit status to a separate file. Require overall PASS and every mandatory gate proven. NA/INCOMPLETE is not PASS. Run the canary with dummy values only and require G9 PASS; its expected G6 failure remains visible.

Before exporting or displaying any capture evidence, run a pinned in-process scanner over ALL raw/recovered/legacy artifacts, both stdout AND stderr, the complete evidence tree and the final archive's member contents. Values are read privately, never passed to another process or interpreted by a shell. Decode gzip, JSON documents/lines, raw text/base64 envelopes and decoded JSON strings, including partially escaped keys/values. Report only counts/paths and return nonzero on hits, unreadable files or unexpected decompression/envelope-decoding errors; ordinary non-JSON public payloads are scanned as text and are not errors. Fixture-test the scanner with the QMS #102 partial-escape canary, binary envelope, a leak only in stderr, a leak only in a tar member, and a forced read/decompression failure. G9's current --stdout option alone does not cover a separate stderr file.

The analyser materializes the capture in memory. If it cannot fit the reserved on-box memory budget, leave this gate pending and analyse a hash-verified copy on the workstation; do not risk the production host or call an aborted run PASS. Complete all remaining gates before Phase B.

[Revision 6b, QMS #104 H4: the hash-verified workstation analysis is the executable default (the analyser peaked at
4.4-7.0 GB on the workstation; the box budget is about 0.55 GB); no analyser is launched on the box. The scanner
streams files above 16 MiB line by line (bounded memory; a multi-line JSON document above that size or a line above
16 MiB is a scan error, never a silent pass); its selftest covers both paths. Order: hash every closed capture file,
scan (real values, then dummy canaries), re-verify the hashes, and only then copy the bytes to the workstation, which
verifies every hash before analysing. The workstation holds no real credential value: the smoke's reference-profile
G9 is therefore NOT PASS there (INCOMPLETE is expected) and is replaced by the bound on-box scan result as a manual
gate. The canary's dummy values are public, so its G9 runs on the workstation (`analyse_capture.py --g9-env-file` with
the file `rv4_tools.py canary-env` writes there). QMS #104r2 F3/F4: the dummy-canary scan covers ALL runtime
evidence, every step script and every step log with no exception, because the seeds exist only in the pinned
package; A7 starts only after every capture step has finished and every capture unit is verified ended; W7 starts
only when the box reports A7 exit 0. G10 FAIL/INCOMPLETE, including the
REST timestamp mismatch and the coverage floors, is retained as evidence; nothing is widened, re-run or re-selected
to obtain a PASS. Phase A may return failed diagnostic evidence; it is not a cutover decision.]

### A7 commands (box)
```bash step=A7
after A6finish A6kill A6canary A6dfinish A6e
for u in rv4-smoke rv4-pilot rv4-kill1 rv4-kill2 rv4-canary rv4-lockprobe; do      # every capture writer ended
  case "$(systemctl show -p SubState --value "$u")" in exited|failed|dead) ;; *) die "$u has not ended";; esac
done
S=$(sudo $SYSPY -B $R/rv4_tools.py select-session /srv/rv4/smoke/raw/dev) || { echo "STOP: not exactly one session"; exit 1; }
C=$(sudo $SYSPY -B $R/rv4_tools.py select-session /srv/rv4/canary/raw/dev) || { echo "STOP: not exactly one canary session"; exit 1; }
P=$(sudo $SYSPY -B $R/rv4_tools.py select-session /srv/rv4/pilot/raw/dev) || { echo "STOP: not exactly one pilot session"; exit 1; }
printf 'smoke %s\ncanary %s\npilot %s\n' "$S" "$C" "$P" > $E/A7_sessions.txt
for d in smoke canary pilot kill; do
  sudo bash -c "cd /srv/rv4 && find $d -type f -print0 | sort -z | xargs -0 sha256sum" > $E/A7_files_$d.sha256 \
    || die "hashing $d"
done
sudo $SYSPY -B $R/rv4_tools.py selftest-scan > $E/A7_scan_selftest.json || die "scanner selftest"
for v in real canary; do
  envf=/etc/recorder_v4.env; [ $v = canary ] && envf=/etc/recorder_v4_canary.env
  mon_start a7_$v 3600 rv4-scan-$v
  sudo systemd-run --unit=rv4-scan-$v --wait --pipe -p MemoryMax=$MEMMAX -p MemorySwapMax=0 -p Nice=10 -p IOWeight=20 \
    -p OOMScoreAdjust=1000 -p RuntimeMaxSec=3600 $SYSPY -B $R/rv4_tools.py scan --env-file $envf \
    /srv/rv4 $E /home/ubuntu/rv4_steps > $E/A7_scan_$v.json 2> $E/A7_scan_$v.systemd.txt; echo $? > $E/A7_scan_$v.exit
  mon_check a7_$v 300
  wait_summary $E/A7_scan_$v.systemd.txt
done
[ "$(cat $E/A7_scan_real.exit)" = "0" ] && [ "$(cat $E/A7_scan_canary.exit)" = "0" ] \
  || die "scan hit or scan error: export blocked (counts and paths only in A7_scan_*.json)"
for d in smoke canary pilot kill; do
  sudo bash -c "cd /srv/rv4 && sha256sum -c --quiet" < $E/A7_files_$d.sha256 || die "$d changed after its scan"
done
```
### A7 commands (workstation, only after A7 exited 0)

`$W` is a new, empty workstation evidence directory; `$PKG` is the workstation's verified copy of the same pinned
package (its SHA256SUMS checked against the box's A0_sums2).
```bash workstation=W7
set -u -o pipefail
[ "$(ssh PolyBot 'cat /home/ubuntu/rv4_steps/A7.exit' < /dev/null)" = "0" ] || { echo "STOP: A7 has not succeeded"; exit 1; }
cd "$W" || exit 1; mkdir captures || { echo "STOP: captures directory exists"; exit 1; }
for d in smoke canary pilot kill; do
  ssh PolyBot "cat /home/ubuntu/rv4_evidence/A7_files_$d.sha256" < /dev/null > A7_files_$d.sha256 || { echo "STOP: manifest $d"; exit 1; }
  ssh PolyBot "sudo tar -C /srv/rv4 -cf - $d" < /dev/null | tar -C captures -xf - || { echo "STOP: transfer $d"; exit 1; }
  (cd captures && sha256sum -c --quiet ../A7_files_$d.sha256) > A7_verify_$d.txt || { echo "STOP: hash mismatch $d"; exit 1; }
  [ "$(cd captures && find $d -type f | wc -l)" = "$(wc -l < A7_files_$d.sha256)" ] || { echo "STOP: file count $d"; exit 1; }
done
python -B "$PKG/rv4_tools.py" canary-env --target canary_public.env > A7_canary_env.json \
  || { echo "STOP: canary file"; exit 1; }              # the public dummy values for the canary's G9 (QMS #104r2 F3)
cd captures || exit 1
for d in smoke pilot canary; do
  S=$(python -B "$PKG/rv4_tools.py" select-session $d/raw/dev) || { echo "STOP: not exactly one $d session"; exit 1; }
  case $d in
    smoke)  python -B "$PKG/analyse_capture.py" $d/legacy "$S" --profile reference --expect-drop-test \
              --min-age-for-outcome-s 600 --stdout $d/stdout.txt > ../A7_analysis_$d.json 2> ../A7_analysis_$d.err ;;
    pilot)  python -B "$PKG/analyse_capture.py" $d/legacy "$S" --profile public \
              --min-age-for-outcome-s 600 --stdout $d/stdout.txt > ../A7_analysis_$d.json 2> ../A7_analysis_$d.err ;;
    canary) python -B "$PKG/analyse_capture.py" $d/legacy "$S" --profile reference --g9-env-file ../canary_public.env \
              --min-age-for-outcome-s 600 --stdout $d/stdout.txt > ../A7_analysis_$d.json 2> ../A7_analysis_$d.err ;;
  esac
  echo $? > ../A7_analysis_$d.exit
  python -B "$PKG/book_verify.py" "$S" --evidence ../A7_g10_$d.evidence.json > ../A7_g10_$d.json 2> ../A7_g10_$d.err
  echo $? > ../A7_g10_$d.exit
done
P=$(python -B "$PKG/rv4_tools.py" select-session pilot/raw/dev) || { echo "STOP: not exactly one pilot session"; exit 1; }
python -B "$PKG/pair_compare.py" "$P" > ../A7_pair_pilot.json 2> ../A7_pair_pilot.err; echo $? > ../A7_pair_pilot.exit
```
Exit codes: analyser and G10 0 PASS / 1 FAIL / 2 INCOMPLETE; every value is retained, none is a reason to repeat a
capture. The smoke's analysis is expected to be INCOMPLETE because of the workstation G9 (manual gate: the on-box
A7_scan_real result); the canary's is expected to FAIL G6 with G9 PASS.

## A8. Load and remaining acceptance evidence

Run the 300-second 1x and 2x loads sequentially AFTER all live tests, with no API credentials, under the declared dedicated-user/resource limits and nice 10 (plus recorded I/O priority). This tests operation under that contention/priority; nice is not an assurance that production cannot be affected. Keep the target message/byte rates, RSS and queue-age limits. Enforce the QMS #102r1 prospective split explicitly: queue catch-up at most 10/20 seconds and clean finalisation at most 60 seconds; report total shutdown as well. [Revision 5: `--max-queue-drain-s` and `--max-finalise-s` are the two gates, and `--finalise-stress` exercises near-full chunks.] [Revision 6: every load includes the REST verifier's `book` records; `--finalise-stress` fills the pm, spot and book chunks; `load1dual` adds the pilot's `pmb` stream at the PM rate (2,632 aggregate PM msg/s) as evidence for the R1 decision.] Exercise near-full chunks/backlog too. A missed rate/resource bound remains FAIL under the declared conditions.

Save each JSON and exit status separately. Preserve failing synthetic evidence; clean up only verified private synthetic directories after their results/hashes have been retained. Recheck production during and after the loads.

[Revision 6b, QMS #104 H5/X1: Phase A deletes nothing; the synthetic outputs (about 0.4 GB) stay in their private
directories until the evidence review. If permanent dual capture is later proposed, dual-2x and four-stream
near-full evidence is still due.]

The nine analyser gates are not all the design gates. Return the preselected complete pilot window's raw and legacy evidence for the independent two-provider chain-to-WS/WS-to-chain check before Phase B. Record a finalized-object copy and destination-hash check before retiring any local sole copy. Keep manual gates, clock/headroom evidence and unresolved outcomes explicit. A 24-hour development soak and measured retention/storage budget remain separate requirements; Phase A is not production cutover approval.

### A8 commands
```bash step=A8
after A7
fails=0
run_load() {    # run_load NAME ARGS...: one supervised 300-second load
  local n=$1; shift
  sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4/$n || die "$n directory"
  mon_start a8_$n 900 rv4-$n
  sudo systemd-run --unit=rv4-$n --wait --pipe "${SB[@]}" -p RuntimeMaxSec=900 -p ReadWritePaths=/srv/rv4/$n \
    $VPY -B $R/load_test.py /srv/rv4/$n/out "$@" > $E/A8_$n.json 2> $E/A8_$n.systemd.txt; echo $? > $E/A8_$n.exit
  mon_check a8_$n 300
  wait_summary $E/A8_$n.systemd.txt
  [ "$(cat $E/A8_$n.exit)" = "0" ] || fails=$(( fails + 1 ))
}
run_load load1 --seconds 300 --rate 1316 --spot-rate 600 --max-queue-age-s 2 --max-queue-drain-s 10 --max-finalise-s 60 --max-rss-mb 512
run_load load2 --seconds 300 --rate 2632 --spot-rate 1200 --max-queue-age-s 5 --max-queue-drain-s 20 --max-finalise-s 60 --max-rss-mb 768
run_load load1dual --seconds 300 --rate 1316 --spot-rate 600 --pm-backup --max-queue-age-s 2 --max-queue-drain-s 10 --max-finalise-s 60 --max-rss-mb 512
run_load stress --finalise-stress --max-queue-drain-s 20 --max-finalise-s 60 --max-rss-mb 768
# No unconditional deletion. Apply QMS #104 H5: retain failing/incomplete runs; clean only verified private synthetic outputs after their successful results and required evidence have been retained.
echo "$fails" > $E/A8_failures.txt
[ "$fails" = "0" ] || die "$fails load(s) failed (all outputs kept)"
```
`--max-rss-mb 768` exceeds MEMMAX on this box; the cgroup limit is then the binding bound (an oom-kill is a FAIL).
Pilot window and copy check: the preselected window's raw and legacy data reached the workstation in A7, hash-bound;
the workstation does the two-provider chain check there.

## Phase B preview (NOT part of Phase A): the Drive upload of the raw tree

Operator decisions (2026-10-09): destination folder `Recorder v4 raw` on the existing rclone remote `drive:`; Drive
capacity (100 GiB, 50.5 GiB free, ~16 days at ~3 GB/day) to be decided later. `rv4_tools.py sync` exists but is NOT
approved for use (QMS #104 D1): it uploads finalised chunk `.jsonl.gz` + `.manifest.json` (with `--immutable`), the
session manifest and `market_registry.json` to `drive:Recorder v4 raw/<namespace>/<session>/`, never `*.part`,
`*.tmp`, `*.orphan-*`, `.writer.lock` or `outcome_ledger.json`; it verifies every uploaded chunk and chunk manifest by
Drive's md5 but uploads the mutable session manifest and registry WITHOUT verifying them; a run with nothing to
verify reports NOTHING_VERIFIED (exit 2), never PASS. Before Phase B: verify stable snapshots of both mutable objects
against the remote, serialize overlapping jobs, validate every manifest-relative path, bind deletion logs to exact
object hashes before retiring local copies, prove failed/tail/recovery evidence stays recoverable, and settle the
UID/token access (the rclone token belongs to ubuntu; the raw tree is rv4capture's mode-700 directory), capacity and
outage runway; until that proof `--prune` stays unused. Open Phase-B points also include the box's free space (10 GB
on a 48 GB root disk at ~3 GB/day gz; the operator decides on local cleanup of files already verified on Drive) and
the t3.small's memory/CPU headroom for the production recorder.

## A9. Return evidence, never credentials

Create one uniquely named evidence archive after scanning the inputs. Include the complete sanitized machine-readable evidence and exit files, package/helper/source pins and inventory, smoke and canary manifests/session logs/stdout/stderr, and sufficient original raw/legacy/recovery inputs to reproduce G4/G5/G8 and the preselected chain check. Keep the full closed captures on the box; an archive of analyser summaries alone is not independent acceptance evidence. Include large required inputs in the archive or supply a hash-bound separately transferred capture. Do not include .env files, raw unit/configuration backups, private keys or the credentials helper's private inputs.

Scan the ACTUAL completed archive member contents in-process as specified in A7, including decompression/decoded payload checks; then hash that unchanged archive. Never run grep with expanded credential values in its argument vector. A hit or scan error blocks export and is reported only by count/path. No scan result may be inferred from an unconditional 'scan-done'.

Return the archive/hash and a concise A0–A8/manual-gate status summary, including FAIL/NA and pending workstation checks. Leave private captures and the root-only API file in place for review. Do not start Phase B, rewrite production units, or claim cutover approval from a smoke PASS alone.

[Revision 6b, QMS #104 H3/H5: the captures already reached the workstation in A7 as hash-bound separately transferred
copies (the per-file manifests are in the evidence), so the archive carries the evidence tree, pins and step scripts
only. It is created privately (UMask 0077) by a constrained, supervised archiver; tar creation and both actual-archive
scans must succeed before any ownership change, hash publication or transfer; the scan and exit files stay outside the
archive and travel with its hash. QMS #104r2 F5: A9's monitors write into the export directory, the running step's
own log and claim are excluded from the archive, and a checksum inventory of the archived tree taken before and
after `tar` must be identical; W9 starts only when the box reports A9 exit 0 (F4).]

### A9 commands
```bash step=A9
need A7; after A8
TS=$(date -u +%Y%m%dT%H%MZ); A=/srv/rv4/rv4_evidence_$TS.tgz; O=/home/ubuntu/rv4_export_$TS
mkdir -m 700 $O || die "export directory"
inventory() {   # the closed source tree of the archive, this running step's own log and claim excluded
  sudo bash -c "cd /home/ubuntu && find rv4_evidence rv4_steps -type f ! -name 'A9.*' -print0 | sort -z | xargs -0 sha256sum"
}
inventory > $O/A9_source_before.sha256 || die "source inventory"
mon_start a9_tar 1800 rv4-archive $O                    # QMS #104r2 F5: supervision output stays outside the archive
sudo systemd-run --unit=rv4-archive --wait --pipe -p UMask=0077 -p MemoryMax=$MEMMAX -p MemorySwapMax=0 -p Nice=10 \
  -p IOWeight=20 -p RuntimeMaxSec=1800 /bin/tar -czf $A -C / --exclude=home/ubuntu/rv4_steps/A9.log \
  --exclude=home/ubuntu/rv4_steps/A9.claim home/ubuntu/rv4_evidence home/ubuntu/rv4/SHA256SUMS \
  home/ubuntu/rv4_steps 2> $O/A9_tar.systemd.txt; echo $? > $O/A9_tar.exit
mon_check a9_tar 300 $O
wait_summary $O/A9_tar.systemd.txt $O
[ "$(cat $O/A9_tar.exit)" = "0" ] || die "archive creation failed"
inventory > $O/A9_source_after.sha256 || die "source inventory"
cmp -s $O/A9_source_before.sha256 $O/A9_source_after.sha256 || die "the archived evidence changed during archive creation"
for v in real canary; do
  envf=/etc/recorder_v4.env; [ $v = canary ] && envf=/etc/recorder_v4_canary.env
  mon_start a9_$v 1800 rv4-scan-archive-$v $O
  sudo systemd-run --unit=rv4-scan-archive-$v --wait --pipe -p MemoryMax=$MEMMAX -p MemorySwapMax=0 -p Nice=10 \
    -p IOWeight=20 -p OOMScoreAdjust=1000 -p RuntimeMaxSec=1800 $SYSPY -B $R/rv4_tools.py scan --env-file $envf $A \
    > $O/A9_archive_scan_$v.json 2> $O/A9_archive_scan_$v.systemd.txt; echo $? > $O/A9_archive_scan_$v.exit
  mon_check a9_$v 300 $O
  wait_summary $O/A9_archive_scan_$v.systemd.txt $O
done
[ "$(cat $O/A9_archive_scan_real.exit)" = "0" ] && [ "$(cat $O/A9_archive_scan_canary.exit)" = "0" ] \
  || die "archive scan hit or scan error: export blocked"
sudo chown ubuntu:ubuntu $A || die "archive ownership"
sha256sum $A > $O/A9_archive.sha256 || die "archive hash"
echo "$A $O" > /home/ubuntu/rv4_steps/A9_paths.txt
```
```bash workstation=W9
set -u -o pipefail
[ "$(ssh PolyBot 'cat /home/ubuntu/rv4_steps/A9.exit' < /dev/null)" = "0" ] || { echo "STOP: A9 has not succeeded"; exit 1; }
read A O < <(ssh PolyBot "cat /home/ubuntu/rv4_steps/A9_paths.txt" < /dev/null) || { echo "STOP: no A9 paths"; exit 1; }
mkdir "$W/export" && cd "$W/export" || exit 1
scp "PolyBot:$A" "PolyBot:$O/*" . < /dev/null || { echo "STOP: transfer"; exit 1; }
sed "s#  /srv/rv4/#  #" A9_archive.sha256 | sha256sum -c - || { echo "STOP: archive hash mismatch"; exit 1; }
```
Give the operator and Astra the archive path, its sha256, the A9 scan JSON files and the A0–A8 summary, including
every FAIL/INCOMPLETE and the manual G9 gate. Never paste stdout/stderr contents into the chat. Do not delete
anything under /srv/rv4 or /etc/recorder_v4.env; the canary file /etc/recorder_v4_canary.env (dummy values) may stay.
