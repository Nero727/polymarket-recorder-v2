#!/bin/bash
# Harness for eligibility_run.sh (QMS #188 P3, R3), on Linux, in a sandbox: the runner with its paths moved into the
# sandbox and the hour fixed at 12 UTC; a sudo stub records each systemd-run scope (unit, RuntimeMaxSec, CPUQuota,
# MemoryMax) and exits with $SB/rc_<label> instead of running Python; a systemctl stub gives the Result from
# $SB/result_<label> and records each reset-failed with whether that scope's outcome record was already in
# health/scope_outcomes.jsonl; a sync stub fails while $SB/sync_fail exists.
#   E1  both scopes named rv4-elig-<ns> and rv4-summ-<ns>, RuntimeMaxSec 900, CPUQuota 50%, MemoryMax 200M; no reset;
#   E2  the eligibility scope fails (Result timeout, exit 143): its outcome is recorded, then only that scope is reset;
#   E3  the summary scope fails (Result oom-kill): the same for that scope only;
#   E4  the outcome record cannot be written: no reset, the scope stays failed (#188r1 R3);
#   E5  the outcome record cannot be synced: no reset (#188r1 R3).
# Run from recorder_v4/production:  bash test_eligibility_run.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/q; mkdir -p $Q/labels $Q/health $SB/bin
  printf '#!/bin/bash\n[ -e $SB/sync_fail ] && exit 1\nexec /usr/bin/sync "$@"\n' > $SB/bin/sync
  sed -e "s#^Q=/home/ubuntu/rv4_quality; OUT=\$Q/labels#Q=$Q; OUT=\$Q/labels#" -e 's#$(date -u +%H)#12#g' \
      $HERE/eligibility_run.sh > $SB/run.sh
  grep -q "^Q=$Q;" $SB/run.sh || { echo "sandbox rewrite failed"; exit 1; }
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
unit= rms= cpu= mem=
while [ $# -gt 0 ]; do case $1 in
  -n) shift;; -u) shift 2;; sudo) shift;;
  systemctl) shift; exec $SB/bin/systemctl "$@";;
  systemd-run) shift; while [ $# -gt 0 ]; do case $1 in --quiet|--scope) shift;; --unit) unit=$2; shift 2;;
                 -p) case $2 in RuntimeMaxSec=*) rms=${2#*=};; CPUQuota=*) cpu=${2#*=};; MemoryMax=*) mem=${2#*=};;
                     esac; shift 2;;
                 *) break;; esac; done
               echo "$unit $rms $cpu $mem" >> $SB/scopes
               case $unit in rv4-elig-*) l=eligibility;; rv4-summ-*) l=summary;; *) l=other;; esac
               echo "$unit" > $SB/unit_$l
               exit $(cat $SB/rc_$l 2>/dev/null || echo 0);;
  *) break;; esac; done
exec "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$*" in
  show*) for l in eligibility summary; do
           [ "$(cat $SB/unit_$l 2>/dev/null).scope" = "${@: -1}" ] && { cat $SB/result_$l 2>/dev/null || echo success; exit 0; }
         done; echo success;;
  reset-failed*) grep -q "\"scope\": \"$2\"" $SB/q/health/scope_outcomes.jsonl 2>/dev/null \
                   && echo "$2 recorded-first" >> $SB/resets || echo "$2 unrecorded" >> $SB/resets;;
esac
EOF
  chmod +x $SB/bin/*
}
run() { env PATH=$SB/bin:$PATH bash $SB/run.sh >> $SB/log 2>&1; }
nres() { [ -e $SB/resets ] && wc -l < $SB/resets || echo 0; }

echo "E1 both scopes, no failure"
setup; run
check "two scopes: rv4-elig-, rv4-summ-; 900 50% 200M each" \
  '[ "$(wc -l < $SB/scopes)" = 2 ] && grep -qE "^rv4-elig-[0-9]+ 900 50% 200M$" $SB/scopes && grep -qE "^rv4-summ-[0-9]+ 900 50% 200M$" $SB/scopes'
check "nothing reset" '[ "$(nres)" = 0 ]'
rm -rf $SB

echo "E2 the eligibility scope fails"
setup; echo 143 > $SB/rc_eligibility; echo timeout > $SB/result_eligibility; run
check "its outcome recorded (scope, exit, Result), then only its own scope reset" \
  '[ "$(nres)" = 1 ] && [ "$(cat $SB/resets)" = "$(cat $SB/unit_eligibility).scope recorded-first" ] && grep -q "\"exit\": 143, \"result\": \"timeout\"" $Q/health/scope_outcomes.jsonl && grep -q "eligibility scope .* result timeout (exit 143): recorded; reset-failed" $SB/log'
rm -rf $SB

echo "E3 the summary scope fails"
setup; echo 137 > $SB/rc_summary; echo oom-kill > $SB/result_summary; run
check "only the summary scope, after its outcome record" \
  '[ "$(nres)" = 1 ] && [ "$(cat $SB/resets)" = "$(cat $SB/unit_summary).scope recorded-first" ] && grep -q "summary scope .* result oom-kill (exit 137): recorded; reset-failed" $SB/log'
rm -rf $SB

echo "E4 the outcome record cannot be written"
setup; mkdir $Q/health/scope_outcomes.jsonl; echo 143 > $SB/rc_eligibility; echo timeout > $SB/result_eligibility; run
check "no reset; left failed, said so" '[ "$(nres)" = 0 ] && grep -q "outcome NOT recorded; left failed" $SB/log'
rm -rf $SB

echo "E5 the outcome record cannot be synced"
setup; touch $SB/sync_fail; echo 143 > $SB/rc_eligibility; echo timeout > $SB/result_eligibility; run
check "no reset; left failed" '[ "$(nres)" = 0 ] && grep -q "outcome NOT recorded; left failed" $SB/log'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || echo "SOME FAILED"
exit $fail
