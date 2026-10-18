#!/bin/bash
# Offline harness for install_g10.sh (QMS #133): success, a failing last check after every change (all undone), and an
# unknown leftover, with stub flock/python3.  The memory check reads /proc/meminfo, so on a workstation without it the
# harness replaces that one step.  Run from recorder_v4/production (an LF export):  bash test_install_g10.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
# install_g10.sh is pinned to the files it installed; later rounds changed some of them, so it can only pass at
# 3e2c3b5.
stale=$(for p in segments_unit.py:02097fe420949d94fecc1f8e79d0ac44ef3e0bcd6ec9fad01ec925c2745ea89b segments_hourly.sh:938fa82ae3500ab95ca9e8018454f660a0092380f2fe10255f3b7d1c179e4202 g10_bound.py:83f85d86f14c66534100e7976d3dbb802808c37f526152e14d06134daaa982b7; do
  [ "$(sha256sum $HERE/${p%%:*} | cut -c1-64)" = "${p#*:}" ] || echo -n "${p%%:*} "; done)
if [ -n "$stale" ]; then
  echo "SKIP: install_g10.sh pins files changed since it ran: $stale(check out 3e2c3b5 to rerun this harness)"; exit 0
fi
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
