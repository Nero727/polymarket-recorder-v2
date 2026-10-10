#!/bin/bash
# Phase-A run 2, A7 attempt 2 preparation, part 2 (proposed at QMS #104r7). After the approved #104r6 retry script, the
# #104r5 E1 pre-check for A7 STOPPED: rv4-scan-canary.service (A7 attempt 1's canary scan, exit 1 = the staged-copy hit)
# is still loaded as FAILED -- systemd keeps failed transient units -- so A7 was NOT started. This script records that
# unit's allowlisted identity/status/timing fields, keeps the aborted pre-check record, clears ONLY that stale unit, and
# leaves every other unit alone (rv4-lockprobe.service, failed by design with exit 2 in A6start, is never reused).
# Touches no production service. Run as: ssh PolyBot 'bash -s' < phaseA_run2_a7_unit_clear.sh
set -u -o pipefail
umask 077
die() { echo "STOP: $*" >&2; exit 1; }
S=/home/ubuntu/rv4_steps; E=/home/ubuntu/rv4_evidence; R=$E/run2_e1e3; U=rv4-scan-canary.service
[ ! -e $S/A7.claim ] && [ ! -e $S/A7.exit ] || die "A7 has been started since the retry"
[ -d $S/A7.attempt1.claim ] && [ "$(cat $S/A7.attempt1.exit)" = "1" ] || die "A7 attempt 1 is not preserved as expected"
grep -qx "$U LoadState=loaded" $R/E1_A7.txt || die "the stopped pre-check did not record $U as loaded"
[ "$(systemctl show -p ActiveState --value $U)" = "failed" ] || die "$U is not failed"
[ "$(systemctl show -p InvocationID --value $U)" = "9c87298071224a9f9feeb5b60a4caeca" ] || die "$U is not A7 attempt 1's unit"
units=$(systemctl list-units 'rv4-*' --type=service --state=activating,active,reloading,deactivating --no-legend --plain) \
  || die "cannot list the private units"
[ -z "$(printf '%s\n' "$units" | awk 'NF && $4 != "exited" {print $1}')" ] || die "private units are active"
[ ! -e $R/E1_A7.precheck_stopped_stale_unit.txt ] || die "the pre-check record name exists"
systemctl show $U -p Id -p InvocationID -p Result -p ActiveState -p SubState -p ExecMainStatus -p ExecMainCode \
  -p ExecMainStartTimestamp -p ExecMainExitTimestamp -p InactiveEnterTimestamp > $E/A7_attempt1_stale_scan_unit.txt \
  || die "recording the stale unit"
mv $R/E1_A7.txt $R/E1_A7.precheck_stopped_stale_unit.txt || die "keeping the stopped pre-check record"
sudo systemctl reset-failed $U || die "reset-failed"
[ "$(systemctl show -p LoadState --value $U)" = "not-found" ] || die "$U is still loaded"
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] && [ "$(systemctl is-active trades_sidecar.service)" = "active" ] \
  || die "production baseline changed"
echo "ready: $U (A7 attempt 1) recorded and cleared; stopped pre-check kept; A7 may get a fresh E1 and one start"
