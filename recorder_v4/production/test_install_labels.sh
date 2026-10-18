#!/bin/bash
# Offline harness for install_labels.sh (QMS #142): success (files and the added crontab line), a failing last check
# after every change (files and crontab undone), an unknown leftover, a crontab that already has an eligibility line, a
# file that is not the reviewed one.  Stubs: flock, python3, crontab.  Run from recorder_v4/production (an LF export):
#   bash test_install_labels.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="eligibility.py rv4_research.py eligibility_run.sh"
# install_labels.sh is pinned to the part 1 files (installed 2026-10-18 12:52:59 UTC); part 2 changes all three.
if [ "$(sha256sum $HERE/eligibility.py | cut -c1-64)" != ed8cab6bf5de1089cc07804d874857892c659ed3c7132126a4dbb48eafd9746d ]; then
  echo "SKIP: the files are no longer those of part 1 (check out 7d43650 to rerun this harness)"; exit 0
fi
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_labels_incoming $SB/home/rv4_quality $SB/home/rv4prod_records
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_labels_incoming/; done
  echo "OLD READER" > $SB/home/rv4_quality/rv4_research.py
  printf '%s\n' "50 * * * * $SB/home/rv4_quality/other.sh >> $SB/home/rv4_quality/other.log 2>&1" > $SB/crontab.txt
  cp $SB/crontab.txt $SB/crontab.orig
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; fi\n' > $SB/bin/crontab
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_labels.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_labels; }
old() { [ "$(cat $SB/home/rv4_quality/rv4_research.py)" = "OLD READER" ] && [ ! -e $SB/home/rv4_quality/eligibility.py ] \
  && [ ! -e $SB/home/rv4_quality/eligibility_run.sh ] && cmp -s $SB/crontab.txt $SB/crontab.orig; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'for f in $FILES; do cmp -s $SB/home/rv4_quality/$f $HERE/$f || exit 1; done; [ -x $SB/home/rv4_quality/eligibility_run.sh ]'
check "crontab: one line added, every 10 min, the rest unchanged" \
  '[ "$(diff $SB/crontab.orig $SB/crontab.txt | grep -c "^[<>]")" = 1 ] && grep -qF "*/10 * * * * $SB/home/rv4_quality/eligibility_run.sh" $SB/crontab.txt'
rm -rf $SB

echo "B: the last check fails after every change -> all undone"
setup
printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; [ -e $SB/once ] && exit 0; touch $SB/once; echo broken >> $SB/crontab.txt; sed -i "/eligibility_run/d" $SB/crontab.txt; fi\n' > $SB/bin/crontab
rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old'
rm -rf $SB

echo "C: an unknown leftover -> STOP"
setup; mkdir -p $(L); rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB

echo "D: the crontab already has an eligibility line -> STOP before any change"
setup; echo "5 * * * * $SB/home/rv4_quality/eligibility_run.sh" >> $SB/crontab.txt; cp $SB/crontab.txt $SB/crontab.orig; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "already has an eligibility_run.sh line" $SB/out.txt'
rm -rf $SB

echo "E: not the reviewed file -> STOP"
setup; echo "# x" >> $SB/home/rv4_labels_incoming/eligibility.py; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "not the reviewed file" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
