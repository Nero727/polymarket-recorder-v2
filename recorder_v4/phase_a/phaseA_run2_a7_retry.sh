#!/bin/bash
# Phase-A run 2, A7 retry preparation (proposed at QMS #104r6). A7 attempt 1: the real-value scan PASSED (0 hits); the
# dummy-canary scan hit exactly ONE file, /srv/rv4/a5/tmp/test_the_staged_package_is_sel0/pkg/rv4_tools.py -- a
# byte-identical copy of the pinned rv4_tools.py (the F3 seed source) that A5's test suite staged inside its pytest
# basetemp under /srv/rv4/a5. No step exports /srv/rv4/a5. This script keeps that test scratch OUTSIDE the scanned
# capture root (moved, with an inventory; nothing deleted), keeps every A7 attempt-1 file as *.attempt1.*, and leaves
# the scanner and all step scripts unchanged; A7 is then started once more with run_step.
# Touches no production service. Run as: ssh PolyBot 'bash -s' < phaseA_run2_a7_retry.sh
set -u -o pipefail
umask 077
die() { echo "STOP: $*" >&2; exit 1; }
S=/home/ubuntu/rv4_steps; E=/home/ubuntu/rv4_evidence; HIT=/srv/rv4/a5/tmp/test_the_staged_package_is_sel0/pkg/rv4_tools.py
[ "$(cat $S/A7.exit 2>/dev/null)" = "1" ] && [ -d $S/A7.claim ] || die "A7 is not in the stopped attempt-1 state"
[ "$(cat $E/A7_scan_real.exit)" = "0" ] && jq -e '.result == "PASS" and .files_with_hits == 0' $E/A7_scan_real.json > /dev/null \
  || die "the real-value scan did not pass"
[ "$(cat $E/A7_scan_canary.exit)" = "1" ] || die "the canary scan did not stop with a hit"
jq -e --arg h "$HIT" '.hit_paths == [$h] and (.errors | length) == 0' $E/A7_scan_canary.json > /dev/null \
  || die "the canary hits are not exactly the staged package copy"
[ "$(sudo sha256sum "$HIT" | cut -c1-64)" = "$(grep ' \*rv4_tools.py$' /home/ubuntu/rv4/SHA256SUMS | cut -c1-64)" ] \
  || die "the hit file is not byte-identical to the pinned rv4_tools.py"
for s in A8 A9; do [ ! -e "$S/$s.claim" ] || die "step $s was started"; done
units=$(systemctl list-units 'rv4-*' --type=service --state=activating,active,reloading,deactivating --no-legend --plain) \
  || die "cannot list the private units"
[ -z "$(printf '%s\n' "$units" | awk 'NF && $4 != "exited" {print $1}')" ] || die "private units are active"
[ ! -e /srv/rv4_run2_a5_testtmp ] || die "the test-scratch destination exists"
sudo bash -c "cd /srv/rv4 && find a5 -type f -print0 | sort -z | xargs -0 sha256sum" > $E/A7_attempt1_a5_testtmp_inventory.sha256 \
  || die "test-scratch inventory"
sudo mv /srv/rv4/a5 /srv/rv4_run2_a5_testtmp || die "moving the A5 test scratch out of the scanned root"
for f in $E/A7_sessions.txt $E/A7_files_*.sha256 $E/A7_scan_* $E/a7_*_health.* $E/a7_*_monitor_unit.txt \
         $E/run2_e1e3/E1_A7.txt $E/run2_e1e3/E3_A7_* $S/A7.log $S/A7.exit; do
  [ -e "$f" ] || continue
  b=$(basename "$f"); d=$(dirname "$f"); n="$d/${b%%.*}.attempt1.${b#*.}"
  [ ! -e "$n" ] || die "attempt-1 name exists for $b"
  mv "$f" "$n" || die "keeping $b"
done
mv $S/A7.claim $S/A7.attempt1.claim || die "keeping the A7 claim"
sudo test ! -e /srv/rv4/a5 || die "the test scratch is still in the scanned root"
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] && [ "$(systemctl is-active trades_sidecar.service)" = "active" ] \
  || die "production baseline changed"
echo "ready: A7 attempt 1 kept as *.attempt1.*; A5 test scratch kept at /srv/rv4_run2_a5_testtmp; A7 may be started again"
