#!/bin/bash
# Offline harness for install_f12.sh (QMS #141): success (files and the added crontab line), a failing last check after
# every change (files and crontab undone), an unknown leftover, a crontab that already has an ntp line, a file that is
# not the reviewed one.  Stubs: flock, python3, crontab.  Run from recorder_v4/production (an LF export):
#   bash test_install_f12.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="ntp_check.py ntp_hourly.sh pm_completeness.py pm_chain_coverage.py pm_chain_hourly.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_f12_incoming $SB/home/rv4_quality $SB/home/rv4prod_records
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_f12_incoming/; done
  cp $HERE/pm_chain_check.py $SB/home/rv4_quality/
  echo "OLD COV" > $SB/home/rv4_quality/pm_chain_coverage.py; echo "OLD CHAIN SH" > $SB/home/rv4_quality/pm_chain_hourly.sh
  printf '%s\n' "40 * * * * $SB/home/rv4_quality/pm_chain_hourly.sh >> $SB/home/rv4_quality/pm_chain_hourly.log 2>&1" > $SB/crontab.txt
  cp $SB/crontab.txt $SB/crontab.orig
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; fi\n' > $SB/bin/crontab
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_f12.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_f12; }
old() { [ "$(cat $SB/home/rv4_quality/pm_chain_coverage.py)" = "OLD COV" ] && [ "$(cat $SB/home/rv4_quality/pm_chain_hourly.sh)" = "OLD CHAIN SH" ] \
  && [ ! -e $SB/home/rv4_quality/ntp_check.py ] && [ ! -e $SB/home/rv4_quality/pm_completeness.py ] && cmp -s $SB/crontab.txt $SB/crontab.orig; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'for f in $FILES; do cmp -s $SB/home/rv4_quality/$f $HERE/$f || exit 1; done; [ -x $SB/home/rv4_quality/ntp_hourly.sh ]'
check "crontab: one line added at :03, the rest unchanged" \
  '[ "$(diff $SB/crontab.orig $SB/crontab.txt | grep -c "^[<>]")" = 1 ] && grep -q "^3 \* \* \* \* $SB/home/rv4_quality/ntp_hourly.sh" $SB/crontab.txt'
rm -rf $SB

echo "B: the last check fails after every change -> all undone"
setup
printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; [ -e $SB/once ] && exit 0; touch $SB/once; sed -i "s#^3 #4 #" $SB/crontab.txt; fi\n' > $SB/bin/crontab
rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old'
rm -rf $SB

echo "C: an unknown leftover -> STOP"
setup; mkdir -p $(L); rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB

echo "D: the crontab already has an ntp line -> STOP before any change"
setup; echo "5 * * * * $SB/home/rv4_quality/ntp_hourly.sh" >> $SB/crontab.txt; cp $SB/crontab.txt $SB/crontab.orig; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "already has an ntp_hourly.sh line" $SB/out.txt'
rm -rf $SB

echo "E: not the reviewed file -> STOP"
setup; echo "# x" >> $SB/home/rv4_f12_incoming/pm_completeness.py; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "not the reviewed file" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
