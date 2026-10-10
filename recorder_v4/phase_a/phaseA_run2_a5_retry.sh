#!/bin/bash
# Phase-A run 2, A5 retry preparation (proposed at QMS #104r5). Run 2's A5 could not start its test unit because run 1's
# FAILED transient unit rv4-a5-tests.service was still loaded (systemd keeps failed transient units until reset-failed;
# the run-1 reset did not clear it). This script records that unit's state, clears ONLY that stale private unit, and keeps
# the failed run-2 A5 attempt by renaming its files to *.attempt1.*; A5 is then started again with run_step.
# Touches no production service. Run as: ssh PolyBot 'bash -s' < phaseA_run2_a5_retry.sh
set -u -o pipefail
umask 077
die() { echo "STOP: $*" >&2; exit 1; }
S=/home/ubuntu/rv4_steps; E=/home/ubuntu/rv4_evidence
[ "$(cat $S/A5.exit 2>/dev/null)" = "1" ] && [ -d $S/A5.claim ] || die "run-2 A5 is not in the failed-to-start state"
grep -q "rv4-a5-tests.service was already loaded" $E/A5_tests.systemd.txt || die "A5 did not fail for the stale unit"
[ ! -s $E/A5_tests.txt ] || die "A5 tests produced output: not the failed-to-start case"
for s in A6start A6finish A6kill A6canary A6dstart A6dfinish A6e A7 A8 A9; do
  [ ! -e "$S/$s.claim" ] || die "step $s was started"
done
[ "$(systemctl show -p ActiveState --value rv4-a5-tests.service)" = "failed" ] || die "rv4-a5-tests.service is not failed"
[ "$(systemctl show -p InvocationID --value rv4-a5-tests.service)" = "26beea2f85c3419eba12ccc7869c0ac6" ] \
  || die "rv4-a5-tests.service is not run 1's unit"
units=$(systemctl list-units 'rv4-*' --type=service --state=activating,active,reloading,deactivating --no-legend --plain) \
  || die "cannot list the private units"
[ -z "$(printf '%s\n' "$units" | awk 'NF {print $1}')" ] || die "private units are active"
systemctl show rv4-a5-tests.service > $E/A5_run1_stale_unit_show.txt || die "recording the stale unit"
for f in $E/A5_tests.txt $E/A5_tests.exit $E/A5_tests.systemd.txt $E/a5_health.json $E/a5_health.jsonl \
         $E/a5_health.exit $E/a5_monitor_unit.txt $S/A5.log $S/A5.exit; do
  [ -e "$f" ] || continue
  b=$(basename "$f"); d=$(dirname "$f")
  [ ! -e "$d/${b%%.*}.attempt1.${b#*.}" ] || die "attempt-1 name exists for $b"
  mv "$f" "$d/${b%%.*}.attempt1.${b#*.}" || die "keeping $b"
done
mv $S/A5.claim $S/A5.attempt1.claim || die "keeping the A5 claim"
sudo systemctl reset-failed rv4-a5-tests.service || die "reset-failed"
[ "$(systemctl show -p LoadState --value rv4-a5-tests.service)" = "not-found" ] || die "the stale unit is still loaded"
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] && [ "$(systemctl is-active trades_sidecar.service)" = "active" ] \
  || die "production baseline changed"
echo "ready: run-2 A5 attempt 1 kept as *.attempt1.*; stale run-1 unit cleared; A5 may be started again"
