#!/bin/bash
# Offline harness for install_worker.sh (QMS #137): success (files and the crontab line), a failing last check after
# every change (files and crontab undone), an unknown leftover, a crontab without the expected line, with stub
# flock/python3/crontab.  The memory check reads /proc/meminfo, so on a workstation without it the harness replaces
# that one step.  Run from recorder_v4/production (an LF export):  bash test_install_worker.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="segments_unit.py segments_hourly.sh restore_test.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_worker_incoming $SB/home/rv4_quality $SB/home/rv4prod_records
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_worker_incoming/; done
  : > $SB/home/rv4_quality/segments.py; : > $SB/home/rv4_quality/g10_bound.py
  echo "OLD UNIT" > $SB/home/rv4_quality/segments_unit.py; echo "OLD SH" > $SB/home/rv4_quality/segments_hourly.sh
  echo "OLD RESTORE" > $SB/home/rv4_quality/restore_test.sh
  printf '%s\n' "7 * * * * $SB/home/rv4_quality/timing_hourly.sh >> $SB/home/rv4_quality/timing_hourly.log 2>&1" \
    "50 * * * * $SB/home/rv4_quality/segments_hourly.sh >> $SB/home/rv4_quality/segments_hourly.log 2>&1" \
    "12 * * * * $SB/home/rv4_quality/coverage_hourly.sh >> $SB/home/rv4_quality/coverage_hourly.log 2>&1" > $SB/crontab.txt
  cp $SB/crontab.txt $SB/crontab.orig
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; fi\n' > $SB/bin/crontab
  printf '#!/bin/bash\nif [ -n "${PY_FAIL_ON:-}" ] && [[ "$*" == *"$PY_FAIL_ON"* ]]; then exit 1; fi\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" \
      -e "s#print(U.Memory().need(U.G10_CAP_MIB))#print('memory reading skipped offline')#" $HERE/install_worker.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_worker; }
old() { [ "$(cat $SB/home/rv4_quality/segments_unit.py)" = "OLD UNIT" ] && [ "$(cat $SB/home/rv4_quality/segments_hourly.sh)" = "OLD SH" ] \
  && [ "$(cat $SB/home/rv4_quality/restore_test.sh)" = "OLD RESTORE" ] && cmp -s $SB/crontab.txt $SB/crontab.orig; }

echo "A: success"
setup
rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'for f in $FILES; do cmp -s $SB/home/rv4_quality/$f $HERE/$f || exit 1; done; [ -x $SB/home/rv4_quality/segments_hourly.sh ]'
check "crontab: only the segments line changed, to every 10 min" \
  '[ "$(diff $SB/crontab.orig $SB/crontab.txt | grep -c "^[<>]")" = 2 ] && grep -q "^\*/10 \* \* \* \* $SB/home/rv4_quality/segments_hourly.sh" $SB/crontab.txt'
rm -rf $SB

echo "B: the last check fails after every change -> all undone (files and crontab)"
setup
printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; [ -e $SB/once ] && exit 0; touch $SB/once; sed -i "s#^\*/10 #*/11 #" $SB/crontab.txt; fi\n' > $SB/bin/crontab
rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old'
rm -rf $SB

echo "C: an unknown leftover -> STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "leftover: exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB

echo "D: the crontab lacks the expected line -> STOP before any change"
setup
sed -i 's#^50 #*/10 #' $SB/crontab.txt; cp $SB/crontab.txt $SB/crontab.orig
rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "not exactly one" $SB/out.txt'
rm -rf $SB

echo "E: the memory reading fails -> files undone, crontab never touched"
setup
rc=$(PY_FAIL_ON="memory reading skipped" inst)
check "exit 1, restored.ok, as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && ! grep -q crontab $(L)/mutated'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
