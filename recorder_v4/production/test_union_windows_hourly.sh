#!/bin/bash
# Harness for union_windows_hourly.sh, on Linux, in a sandbox: the runner with its paths moved into the sandbox and
# the hour fixed at 12 UTC; a sudo stub drops sudo and systemd-run (it records each scope's unit, launch time,
# RuntimeMaxSec, TimeoutStopSec, CPUQuota and MemoryMax), and the real nice, ionice and union_windows.py run (it takes
# the real heavy lock); a systemctl stub gives the Result from $SB/result; a date stub gives `date +%s` from $SB/clock
# when that file exists.
#   U1  a run over an empty segments tree: status done; one scope, 300M, 100% (#188), TimeoutStopSec 10, RuntimeMaxSec 900;
#   U2  the heavy lock is held elsewhere: exit 75, deferred, no attempt recorded;
#   U3  the previous run is still active: skipped, no scope;
#   U4  at 23:45 the scope's enforced end lies before 23:58; at 23:50 nothing is launched (deferred);
#   U5  a result that does not parse: status errors, its attempt record says error, the run goes on;
#   U6  a failed scope (exit 137, Result oom-kill): status failed with the Result, and then the scope is reset;
#   U7  a killed run's leftover scratch is removed under the lock; with the lock busy it is left alone;
#   U8-U12 (#188r1 R3) a failed scope while an older successful status exists, with the status write, the status
#       rename, the outcome record's write, its sync (U11), or the status's sync (U12) failing: never a reset.
# Run on the box from recorder_v4/production:  bash test_union_windows_hourly.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/q; RAW=$SB/raw; mkdir -p $Q/segments $Q/mindex $Q/coverage $Q/health $SB/bin $SB/seals $RAW/dev $RAW/second
  cp $HERE/union_windows.py $HERE/chunk_mindex.py $HERE/session_boot.py $HERE/pmb_ref.py $Q/
  sed -e "s#^Q=/home/ubuntu/rv4_quality; OUT=\$Q/union; RAW=/srv/rv4prod/raw#Q=$Q; OUT=\$Q/union; RAW=$RAW#" \
      -e "s#^SEALS=/var/lib/rv4_seal; DRIVE=.*#SEALS=$SB/seals; DRIVE=$SB/drive#" -e 's#$(date -u +%H)#12#g' \
      $HERE/union_windows_hourly.sh > $SB/run.sh
  grep -q "^Q=$Q;" $SB/run.sh || { echo "sandbox rewrite failed"; exit 1; }
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
unit= rms= tss= cpu= mem=
while [ $# -gt 0 ]; do case $1 in
  -n) shift;; -u) shift 2;; sudo) shift;;
  systemctl) shift; exec $SB/bin/systemctl "$@";;
  systemd-run) shift; while [ $# -gt 0 ]; do case $1 in --quiet|--scope) shift;; --unit) unit=$2; shift 2;;
                 -p) case $2 in RuntimeMaxSec=*) rms=${2#*=};; TimeoutStopSec=*) tss=${2#*=};;
                       CPUQuota=*) cpu=${2#*=};; MemoryMax=*) mem=${2#*=};; esac; shift 2;;
                 *) break;; esac; done
               echo "$unit $(date +%s) $rms $tss $cpu $mem" >> $SB/scopes;;
  *) break;; esac; done
exec "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$*" in show*) cat $SB/result 2>/dev/null || echo success;;
  reset-failed*) echo "$2" >> $SB/resets          # #188 R3: are the status AND the outcome record there first?
    grep -q '"outcome": "failed"' $SB/q/union/.status/last_run.json 2>/dev/null \
      && grep -q "\"scope\": \"$2\"" $SB/q/health/scope_outcomes.jsonl 2>/dev/null && echo recorded >> $SB/order \
      || echo unrecorded >> $SB/order;;
esac
EOF
  # sync fails only for the path named in $SB/sync_fail (#188r2 note: U11 and U12 each fail one of the two syncs)
  printf '#!/bin/bash\n[ -e $SB/sync_fail ] && [[ "$*" == *"$(cat $SB/sync_fail)"* ]] && exit 1\nexec /usr/bin/sync "$@"\n' \
    > $SB/bin/sync
  printf '#!/bin/bash\n[ -e $SB/mv_fail ] && [[ "$*" == *last_run.json* ]] && exit 1\nexec /usr/bin/mv "$@"\n' > $SB/bin/mv
  cat > $SB/bin/date <<'EOF'
#!/bin/bash
if [ -e $SB/clock ]; then case "$*" in +%s) cat $SB/clock; exit;; +%s%N) echo "$(cat $SB/clock)$(/bin/date +%N)"; exit;; esac; fi
exec /bin/date "$@"
EOF
  chmod +x $SB/bin/*
}
run() { env PATH=$SB/bin:$PATH bash $SB/run.sh >> $SB/log 2>&1; }
lastrun() { python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(d['outcome'], d['detail'])" $Q/union/.status/last_run.json; }
nscopes() { [ -e $SB/scopes ] && wc -l < $SB/scopes || echo 0; }

echo "U1 an empty segments tree"
setup; run
check "status done" '[ "$(lastrun)" = "done " ]'
check "one scope: RuntimeMaxSec 900, TimeoutStopSec 10, CPUQuota 100% (#188), MemoryMax 300M" \
  '[ "$(nscopes)" = 1 ] && [ "$(cut -d" " -f3- $SB/scopes)" = "900 10 100% 300M" ]'

echo "U2 the heavy lock is held elsewhere"
setup; ( exec 9> $Q/.heavy.lock; flock 9; touch $SB/held; sleep 30 ) & H=$!
while [ ! -e $SB/held ]; do sleep 0.05; done
run; kill $H 2>/dev/null; wait $H 2>/dev/null
check "deferred: heavy lock busy" '[ "$(lastrun)" = "deferred heavy lock busy" ]'
check "no attempt recorded" '[ ! -d $Q/union/.attempts ]'

echo "U3 the previous run is still active"
setup; ( exec 8> $Q/.union_windows.lock; flock 8; touch $SB/held; sleep 30 ) & H=$!
while [ ! -e $SB/held ]; do sleep 0.05; done
run; kill $H 2>/dev/null; wait $H 2>/dev/null
check "skipped, no scope" 'grep -q "previous run still active; skipped" $SB/log && [ "$(nscopes)" = 0 ]'

echo "U4 near the cutoff"
setup; day=$(( $(/bin/date +%s) / 86400 * 86400 )); echo $(( day + 23 * 3600 + 45 * 60 )) > $SB/clock; run
read -r _ t0 rms tss _ < $SB/scopes
check "23:45: enforced end before 23:58" '[ $(( t0 + rms + tss )) -le $(( day + 86400 - 120 )) ] && [ "$rms" -lt 900 ]'
setup; echo $(( day + 23 * 3600 + 50 * 60 )) > $SB/clock; run
check "23:50: nothing launched, deferred" '[ "$(nscopes)" = 0 ] && [ "$(lastrun)" = "deferred maintenance window" ]'

echo "U5 a result that does not parse"
setup; mkdir -p $Q/segments/session_1792000000_ee
echo "{not json" > $Q/segments/session_1792000000_ee/segments_1792000000_ee_2026101500.json
run
check "status errors" '[ "$(lastrun)" = "errors some results raised" ]'
check "its attempt record says error" 'grep -q "\"outcome\": \"error\"" $Q/union/.attempts/1792000000_ee_2026101500.json'

echo "U6 a failed scope"
setup; printf 'exit 137\n' > $Q/stub.sh; echo oom-kill > $SB/result
sed -i 's#/usr/bin/python3 -I $Q/union_windows.py#/bin/sh $Q/stub.sh#' $SB/run.sh; run
check "status failed with the Result" '[ "$(lastrun)" = "failed exit 137 (oom-kill)" ]'
check "the scope was reset" 'grep -q "^rv4-union-.*\.scope$" $SB/resets'
check "the reset came after the outcome was recorded (#188 R3)" '[ "$(cat $SB/order)" = recorded ]'

echo "U7 a killed run's leftover scratch"
setup; mkdir -p $Q/union/.scratch/u1/work; touch $Q/union/.scratch/u1/work/x; run
check "removed under the lock" '[ ! -e $Q/union/.scratch/u1 ]'
setup; mkdir -p $Q/union/.scratch/u1/work; touch $Q/union/.scratch/u1/work/x
( exec 9> $Q/.heavy.lock; flock 9; touch $SB/held; sleep 30 ) & H=$!
while [ ! -e $SB/held ]; do sleep 0.05; done
run; kill $H 2>/dev/null; wait $H 2>/dev/null
check "left alone while the lock is busy" '[ -e $Q/union/.scratch/u1/work/x ]'

failed_scope() {                        # an older successful status, then a run whose scope fails (exit 137, oom-kill)
  setup; mkdir -p $Q/union/.status
  printf '{"tool": "union_windows_hourly.sh", "at_utc": "x", "outcome": "done", "detail": ""}\n' > $Q/union/.status/last_run.json
  printf 'exit 137\n' > $Q/stub.sh; echo oom-kill > $SB/result
  sed -i 's#/usr/bin/python3 -I $Q/union_windows.py#/bin/sh $Q/stub.sh#' $SB/run.sh
}
nres() { [ -e $SB/resets ] && wc -l < $SB/resets || echo 0; }
echo "U8 the status cannot be written"
failed_scope; chmod 555 $Q/union/.status; run; chmod 755 $Q/union/.status
check "no reset; the older status is still there" '[ "$(nres)" = 0 ] && [ "$(lastrun)" = "done " ] && grep -q "NOT recorded; left failed" $SB/log'
echo "U9 the status cannot be renamed into place"
failed_scope; touch $SB/mv_fail; run
check "no reset; the older status is still there" '[ "$(nres)" = 0 ] && [ "$(lastrun)" = "done " ]'
echo "U10 the outcome record cannot be written"
failed_scope; mkdir $Q/health/scope_outcomes.jsonl; run
check "no reset" '[ "$(nres)" = 0 ] && [ "$(lastrun)" = "failed exit 137 (oom-kill)" ]'
echo "U11 the outcome record cannot be synced (the status can)"
failed_scope; echo scope_outcomes.jsonl > $SB/sync_fail; run
check "no reset, after the outcome record was written" \
  '[ "$(nres)" = 0 ] && grep -q "\"scope\": \"rv4-union-" $Q/health/scope_outcomes.jsonl'
echo "U12 the status cannot be synced"
failed_scope; echo last_run.json > $SB/sync_fail; run
check "no reset, no outcome record appended" '[ "$(nres)" = 0 ] && [ ! -s $Q/health/scope_outcomes.jsonl ]'

[ $fail = 0 ] && echo "ALL PASS" || echo "SOME FAILED"
exit $fail
