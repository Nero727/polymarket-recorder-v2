#!/bin/bash
# Harness for install_mindex_r3.sh (QMS #170), on Linux with the real flock and setsid, in a sandbox with a
# file-backed crontab stub.  The installed files are the #166r2 chunk_mindex.py and the #168 runner (passed as
# $OLDPY / $OLDSH, default chunk_mindex_166r2.py / chunk_mindex_hourly_168.sh next to this script).  Cases:
#   A  success: both new files at their pins and modes, the crontab unchanged, done;
#   B  an incoming file is not the reviewed one: STOP, nothing changed (unchanged.ok);
#   C  an installed file is not the expected one: STOP, nothing changed;
#   D  the crontab lacks the #168 line: STOP, nothing changed;
#   E  an m-index run holds its lock past WAIT: STOP, nothing changed;
#   F  installing the runner fails after the tool was installed: both old files back, restored.ok;
#   G  every restore fails: RESTORE INCOMPLETE, no restored.ok, 3 attempts recorded.
# Run on the box from recorder_v4/production:  bash test_install_mindex_r3.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OLDPY=${OLDPY:-$HERE/chunk_mindex_166r2.py}; OLDSH=${OLDSH:-$HERE/chunk_mindex_hourly_168.sh}
[ -e $OLDPY ] && [ -e $OLDSH ] || { echo "the installed (old) files are missing: $OLDPY $OLDSH"; exit 1; }
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
TAIL='/home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1'
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_mindex_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  cp $HERE/chunk_mindex.py $HERE/chunk_mindex_hourly.sh $I/
  install -m 644 $OLDPY $Q/chunk_mindex.py; install -m 755 $OLDSH $Q/chunk_mindex_hourly.sh
  printf '30 1 * * * /x/prune.sh\n17,47 * * * * %s\n' "$(echo "$TAIL" | sed "s#/home/ubuntu#$SB/home#g")" > $SB/crontab.cur
  cp $SB/crontab.cur $SB/crontab.orig
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
[ "$1" = -l ] && { cat $SB/crontab.cur; exit 0; }
exit 1
EOF
  cat > $SB/bin/install <<'EOF'
#!/bin/bash
for a in "$@"; do case $a in *.chunk_mindex_hourly.sh.new) [ -e $SB/sh_fails ] && exit 1;; esac; done
if [ -e $SB/restore_fails ]; then for a in "$@"; do case $a in *.restore) exit 1;; esac; done; fi
exec /usr/bin/install "$@"
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -m 700#mkdir#" -e "s#^\(L=.*WAIT=\)1200#\12#" $HERE/install_mindex_r3.sh > $SB/install.sh
  grep -q "WAIT=2$" $SB/install.sh || { echo "sandbox rewrite failed"; exit 1; }
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_mindex_r3; }
old_in_place() { cmp -s $OLDPY $Q/chunk_mindex.py && cmp -s $OLDSH $Q/chunk_mindex_hourly.sh && cmp -s $SB/crontab.orig $SB/crontab.cur; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, both new files with their modes, the crontab unchanged" \
  '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/chunk_mindex.py $Q/chunk_mindex.py && cmp -s $I/chunk_mindex_hourly.sh $Q/chunk_mindex_hourly.sh && [ "$(stat -c %a $Q/chunk_mindex.py)" = 644 ] && [ "$(stat -c %a $Q/chunk_mindex_hourly.sh)" = 755 ] && cmp -s $SB/crontab.orig $SB/crontab.cur'
rm -rf $SB

echo "B: an incoming file is not the reviewed one"
setup; echo "# x" >> $I/chunk_mindex_hourly.sh; rc=$(inst)
check "exit 1, unchanged.ok, the old files" '[ "$rc" = 1 ] && [ -e $(L)/unchanged.ok ] && old_in_place'
rm -rf $SB

echo "C: an installed file is not the expected one"
setup; echo "# y" >> $Q/chunk_mindex.py; cp $Q/chunk_mindex.py $SB/edited; rc=$(inst)
check "exit 1, the reason, unchanged.ok, the file untouched" '[ "$rc" = 1 ] && grep -q "is not the expected" $(L)/stopped.txt && [ -e $(L)/unchanged.ok ] && cmp -s $SB/edited $Q/chunk_mindex.py'
rm -rf $SB

echo "D: the crontab lacks the #168 line"
setup; sed -i 2d $SB/crontab.cur; cp $SB/crontab.cur $SB/crontab.orig; rc=$(inst)
check "exit 1, the reason, nothing changed" '[ "$rc" = 1 ] && grep -q "#168 line" $(L)/stopped.txt && old_in_place'
rm -rf $SB

echo "E: an m-index run holds its lock past WAIT"
setup; ( exec 9> $Q/.chunk_mindex.lock; flock 9; touch $SB/held; sleep 8 ) & h=$!
while [ ! -e $SB/held ]; do sleep 0.1; done
rc=$(inst); kill $h 2>/dev/null; wait
check "exit 1, the reason, nothing changed" '[ "$rc" = 1 ] && grep -q "held its lock" $(L)/stopped.txt && old_in_place'
rm -rf $SB

echo "F: installing the runner fails after the tool was installed -> restored"
setup; touch $SB/sh_fails; rc=$(inst)
check "exit 1, restored.ok, both old files" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old_in_place'
rm -rf $SB

echo "G: every restore fails -> RESTORE INCOMPLETE"
setup; touch $SB/sh_fails $SB/restore_fails; rc=$(inst)
check "exit 1, RESTORE INCOMPLETE, no restored.ok, 3 attempts" '[ "$rc" = 1 ] && grep -q "RESTORE INCOMPLETE" $SB/out.txt && [ ! -e $(L)/restored.ok ] && [ "$(grep -c "^restore attempt" $(L)/stopped.txt)" = 3 ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
