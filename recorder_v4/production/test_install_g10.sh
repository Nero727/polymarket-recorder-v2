#!/bin/bash
# Offline harness for install_g10.sh (QMS #133): success, a failing last check after every change (all undone), and an
# unknown leftover, with stub flock/python3.  The memory check reads /proc/meminfo, so on a workstation without it the
# harness replaces that one step.  Run from recorder_v4/production (an LF export):  bash test_install_g10.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="segments_unit.py segments_hourly.sh g10_bound.py"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_g10_incoming $SB/home/rv4_quality $SB/home/rv4prod_records
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_g10_incoming/; done
  cp $HERE/segments_unit.py $SB/home/rv4_quality/segments.py                      # any module named segments
  echo "OLD UNIT" > $SB/home/rv4_quality/segments_unit.py; echo "OLD SH" > $SB/home/rv4_quality/segments_hourly.sh
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nif [ -n "${PY_FAIL_ON:-}" ] && [[ "$*" == *"$PY_FAIL_ON"* ]]; then exit 1; fi\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" \
      -e "s#print(U.Memory().need(U.G10_CAP_MIB))#print('memory reading skipped offline')#" $HERE/install_g10.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_g10; }
old() { [ "$(cat $SB/home/rv4_quality/segments_unit.py)" = "OLD UNIT" ] && [ "$(cat $SB/home/rv4_quality/segments_hourly.sh)" = "OLD SH" ] \
  && [ ! -e $SB/home/rv4_quality/g10_bound.py ]; }

echo "A: success"
setup
rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'cmp -s $SB/home/rv4_quality/segments_unit.py $HERE/segments_unit.py && cmp -s $SB/home/rv4_quality/g10_bound.py $HERE/g10_bound.py && [ -x $SB/home/rv4_quality/segments_hourly.sh ]'
rm -rf $SB

echo "B: the last check fails after every change -> all undone"
setup
rc=$(PY_FAIL_ON="memory reading skipped" inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && [ -e $(L)/g10_bound.py.added_by_run ]'
rm -rf $SB

echo "C: an unknown leftover -> STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "leftover: exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
