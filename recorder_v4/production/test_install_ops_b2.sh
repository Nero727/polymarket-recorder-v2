#!/bin/bash
# Offline harness for install_ops_b2.sh (QMS #151), in a sandbox (paths and pins set by sed): success; the first
# session_boot run fails; the first run does not observe both units; not the reviewed file; coverage_hourly.sh not the
# expected version; a recorder not active; coverage_hourly.sh changes during the lock wait; the lock not obtained;
# a failure after the cron file is installed (the rollback waits past a minute boundary and moves the state under
# session_boot's lock; #151 R4).
# Stubs: sudo (drops -n, -u and install's -o/-g; can fail the cron file's cmp), flock (logs its lock), sleep (logs),
# systemctl, python3 (the installed session_boot.py writes a scenario record and creates its lock file).  The real
# concurrency of a running invocation with the rollback is not exercised here (no real flock or cron).  Run from recorder_v4/production:  bash test_install_ops_b2.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_ops_b2_incoming
  mkdir -p $SB/bin $Q/health $I $SB/home/rv4prod_records/install_ops_b1 $SB/lib $SB/cron.d $SB/log
  touch $SB/home/rv4prod_records/install_ops_b1/done
  echo "echo old coverage" > $Q/coverage_hourly.sh
  for f in session_boot.py health_upload.py coverage_hourly.sh; do cp $HERE/$f $I/; done
  echo active > $SB/state
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
[ "$1" = -u ] && shift 2
[ "$1" = cmp ] && [ -e $SB/cron_cmp_fails ] && [[ "$*" == *cron.d* ]] && exit 1
if [ "$1" = install ]; then shift; a=(); while [ $# -gt 0 ]; do case $1 in -o|-g) shift 2;; *) a+=("$1"); shift;; esac; done
  exec install "${a[@]}"; fi
exec "$@"
EOF
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
[ -e $SB/no_lock ] && exit 1
echo "$*" >> $SB/flock.log
[ -e $SB/change_in_wait ] && echo "echo changed" > $SB/home/rv4_quality/coverage_hourly.sh
[ "$1" = -w ] && shift 2
shift
exec "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
[ "$1" = is-active ] && { [ "$2" = recorder_v4_aux.service ] && [ -e $SB/aux_inactive ] && echo inactive || cat $SB/state; }
exit 0
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ "${2:-}" = "$SB/lib/session_boot.py" ]; then
  [ -e $SB/first_fails ] && { echo "boom"; exit 1; }
  aux=observed; [ -e $SB/first_raced ] && aux=raced
  touch $SB/sbd.lock
  echo "{\"boot_id\":\"b\",\"units\":{\"recorder_v4\":{\"status\":\"observed\",\"pid\":1,\"sessions\":[\"dev/session_1_ab\"]},\"recorder_v4_aux\":{\"status\":\"$aux\",\"pid\":2,\"sessions\":[\"second/session_2_cd\"]}}}" > $SB/sbd/session_boot_20261018.jsonl
  cp $SB/sbd/session_boot_20261018.jsonl $SB/home/rv4_quality/health/
  exit 0
fi
exec python "$@"
EOF
  printf '#!/bin/bash
echo "$@" >> $SB/slept
exit 0
' > $SB/bin/sleep
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/var/lib/rv4_sessionboot#$SB/sbd#g" \
      -e "s#/etc/cron.d/rv4-session-boot#$SB/cron.d/rv4-session-boot#g" -e "s#/var/log/rv4_session_boot.log#$SB/log/rv4_session_boot.log#g" -e "s#mkdir -p -m 700#mkdir -p#" \
      -e "s#^OLD_COV=.*#OLD_COV=$(sha $Q/coverage_hourly.sh)#" \
      -e "s#^  session_boot.py) echo [0-9a-zA-Z_]*;;#  session_boot.py) echo $(sha $I/session_boot.py);;#" \
      -e "s#^  health_upload.py) echo [0-9a-zA-Z_]*;;#  health_upload.py) echo $(sha $I/health_upload.py);;#" \
      -e "s#^  coverage_hourly.sh) echo [0-9a-zA-Z_]*;;#  coverage_hourly.sh) echo $(sha $I/coverage_hourly.sh);;#" \
      $HERE/install_ops_b2.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_ops_b2; }
untouched() { [ "$(cat $Q/coverage_hourly.sh)" = "echo old coverage" ] && [ ! -e $Q/health_upload.py ] \
  && [ ! -e $SB/lib/session_boot.py ] && [ ! -e $SB/cron.d/rv4-session-boot ] && [ ! -e $SB/sbd ] \
  && [ -z "$(ls $Q/health/session_boot_* 2>/dev/null)" ] && [ ! -e $SB/sbd.lock ] && [ ! -e $SB/log/rv4_session_boot.log ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the files and the cron file installed" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/coverage_hourly.sh $Q/coverage_hourly.sh && cmp -s $I/health_upload.py $Q/health_upload.py && cmp -s $I/session_boot.py $SB/lib/session_boot.py && grep -q "^\* \* \* \* \* root /usr/bin/python3 -I .*session_boot.py" $SB/cron.d/rv4-session-boot'
check "the first observation reported" 'grep -q "recorder_v4 pid 1 dev/session_1_ab" $(L)/first_run.check'
check "the state directory made by the installer, no rollback wait" '[ -d $SB/sbd ] && [ ! -e $SB/slept ]'
rm -rf $SB

echo "B: the first run fails -> everything undone"
setup; touch $SB/first_fails; rc=$(inst)
check "exit 1, restored.ok, untouched" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && untouched'
rm -rf $SB

echo "C: the first run does not observe the aux unit -> undone, its records moved into the run's records"
setup; touch $SB/first_raced; rc=$(inst)
check "exit 1, restored.ok, untouched, records kept aside" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && untouched && [ -e $(L)/sessionboot.added_by_run/session_boot_20261018.jsonl ] && [ -e $(L)/session_boot_20261018.jsonl ]'
rm -rf $SB

echo "D: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/health_upload.py; rc=$(inst)
check "exit 1, untouched" '[ "$rc" = 1 ] && untouched && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: coverage_hourly.sh is not the expected version -> STOP"
setup; echo "echo other" > $Q/coverage_hourly.sh; rc=$(inst)
check "exit 1, nothing installed" '[ "$rc" = 1 ] && [ ! -e $Q/health_upload.py ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: the aux recorder is not active -> STOP"
setup; touch $SB/aux_inactive; rc=$(inst)
check "exit 1, untouched" '[ "$rc" = 1 ] && untouched && grep -q "recorder_v4_aux is not active" $(L)/stopped.txt'
rm -rf $SB

echo "G: coverage_hourly.sh changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $Q/health_upload.py ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "H: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, untouched" '[ "$rc" = 1 ] && untouched && grep -q "not obtained" $SB/out.txt'
rm -rf $SB

echo "I: a failure after the cron file is installed -> rollback waits, then moves the state under session_boot's lock"
setup; touch $SB/cron_cmp_fails; rc=$(inst)
check "exit 1, restored.ok, untouched (cron, state, lock file, log)" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && untouched'
check "waited past a minute boundary, then took session_boot's lock" '[ -s $SB/slept ] && grep -q "^-w 120 $SB/sbd.lock bash -c" $SB/flock.log'
check "the first run's records kept in the run's records" '[ -e $(L)/sessionboot.added_by_run/session_boot_20261018.jsonl ] && [ -e $(L)/session_boot_20261018.jsonl ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
