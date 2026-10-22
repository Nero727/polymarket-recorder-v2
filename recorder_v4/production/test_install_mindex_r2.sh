#!/bin/bash
# Harness for install_mindex_r2.sh (QMS #168), on Linux with the real flock and setsid, in a sandbox with a
# file-backed crontab stub (as test_install_mindex.sh).  The installed runner is the #166r2 file (from git, passed as
# $OLDFILE or found next to this script as chunk_mindex_hourly_166r2.sh).  Cases:
#   A  success: the new runner at its pin (755), the line now 17,47, every other line unchanged, done;
#   B  the incoming runner is not the reviewed file: STOP, nothing changed (unchanged.ok);
#   C  the installed runner is not the #166r2 file: STOP, nothing changed;
#   D  the crontab does not hold the old line: STOP, nothing changed;
#   E  an m-index run holds its lock past WAIT: STOP, nothing changed;
#   F  the crontab install fails: the old runner back, the crontab as before, restored.ok;
#   G  every restore fails: RESTORE INCOMPLETE, no restored.ok, 3 attempts recorded.
# Run on the box from recorder_v4/production:  bash test_install_mindex_r2.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OLDFILE=${OLDFILE:-$HERE/chunk_mindex_hourly_166r2.sh}
[ -e $OLDFILE ] || { echo "the #166r2 runner is missing: $OLDFILE"; exit 1; }
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
TAIL='/home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1'
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_mindex_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  cp $HERE/chunk_mindex_hourly.sh $I/; install -m 755 $OLDFILE $Q/chunk_mindex_hourly.sh
  printf '30 1 * * * /x/prune.sh\n47 * * * * %s\n*/10 * * * * /x/worker.sh\n' "$(echo "$TAIL" | sed "s#/home/ubuntu#$SB/home#g")" > $SB/crontab.cur
  cp $SB/crontab.cur $SB/crontab.orig
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
if [ "$1" = -l ]; then cat $SB/crontab.cur; exit 0; fi
if [ -e $SB/restore_fails ] && [ -e $SB/home/rv4prod_records/install_mindex_r2/stopped.txt ]; then exit 1; fi
[ -e $SB/cron_fails ] && { rm -f $SB/cron_fails; exit 1; }
cp "$1" $SB/crontab.cur
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -m 700#mkdir#" -e "s#^\(L=.*WAIT=\)1200#\12#" $HERE/install_mindex_r2.sh > $SB/install.sh
  grep -q "WAIT=2$" $SB/install.sh || { echo "sandbox rewrite failed"; exit 1; }
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_mindex_r2; }
old_in_place() { cmp -s $OLDFILE $Q/chunk_mindex_hourly.sh && cmp -s $SB/crontab.orig $SB/crontab.cur; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new runner (755), the line 17,47, the other lines unchanged" \
  '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/chunk_mindex_hourly.sh $Q/chunk_mindex_hourly.sh && [ "$(stat -c %a $Q/chunk_mindex_hourly.sh)" = 755 ] && [ "$(sed -n 2p $SB/crontab.cur | cut -d" " -f1)" = 17,47 ] && [ "$(sed -n 1p $SB/crontab.cur)" = "$(sed -n 1p $SB/crontab.orig)" ] && [ "$(sed -n 3p $SB/crontab.cur)" = "$(sed -n 3p $SB/crontab.orig)" ] && [ "$(wc -l < $SB/crontab.cur)" = 3 ]'
rm -rf $SB

echo "B: the incoming runner is not the reviewed file"
setup; echo "# x" >> $I/chunk_mindex_hourly.sh; rc=$(inst)
check "exit 1, unchanged.ok, the old runner and crontab" '[ "$rc" = 1 ] && [ -e $(L)/unchanged.ok ] && old_in_place'
rm -rf $SB

echo "C: the installed runner is not the #166r2 file"
setup; echo "# y" >> $Q/chunk_mindex_hourly.sh; cp $Q/chunk_mindex_hourly.sh $SB/edited; rc=$(inst)
check "exit 1, the reason, unchanged.ok, the file untouched" '[ "$rc" = 1 ] && grep -q "is not the #166r2 file" $(L)/stopped.txt && [ -e $(L)/unchanged.ok ] && cmp -s $SB/edited $Q/chunk_mindex_hourly.sh && cmp -s $SB/crontab.orig $SB/crontab.cur'
rm -rf $SB

echo "D: the crontab does not hold the old line"
setup; sed -i 2d $SB/crontab.cur; cp $SB/crontab.cur $SB/crontab.orig; rc=$(inst)
check "exit 1, the reason, nothing changed" '[ "$rc" = 1 ] && grep -q "exactly once" $(L)/stopped.txt && old_in_place'
rm -rf $SB

echo "E: an m-index run holds its lock past WAIT"
setup; ( exec 9> $Q/.chunk_mindex.lock; flock 9; touch $SB/held; sleep 8 ) & h=$!
while [ ! -e $SB/held ]; do sleep 0.1; done
rc=$(inst); kill $h 2>/dev/null; wait
check "exit 1, the reason, nothing changed" '[ "$rc" = 1 ] && grep -q "held its lock" $(L)/stopped.txt && old_in_place'
rm -rf $SB

echo "F: the crontab install fails -> restored"
setup; touch $SB/cron_fails; rc=$(inst)
check "exit 1, restored.ok, the old runner, the crontab as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old_in_place'
rm -rf $SB

echo "G: every restore fails -> RESTORE INCOMPLETE"
setup; touch $SB/cron_fails $SB/restore_fails; rc=$(inst)
check "exit 1, RESTORE INCOMPLETE, no restored.ok, 3 attempts" '[ "$rc" = 1 ] && grep -q "RESTORE INCOMPLETE" $SB/out.txt && [ ! -e $(L)/restored.ok ] && [ "$(grep -c "^restore attempt" $(L)/stopped.txt)" = 3 ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
