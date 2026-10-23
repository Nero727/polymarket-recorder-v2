#!/bin/bash
# Harness for install_union.sh (QMS #173r2), on Linux with the real flock and setsid, in a sandbox.  A file-backed
# crontab stub keeps the real crontab untouched: `crontab -l` prints $SB/crontab.cur, `crontab FILE` installs FILE;
# flags make it fail an install, write something else, or fail the restore.  The symlink target
# /usr/local/lib/rv4prod/session_boot.py is moved into the sandbox ($SB/lib) as a copy of this directory's file.
# Cases:
#   A  success: both files at their pins and modes, the session_boot.py link to its pinned target, the producer
#      imports with its helpers, the crontab line once, every earlier line unchanged;
#   B  not the reviewed file: STOP, nothing changed (unchanged.ok);
#   C  a target file already exists: STOP, nothing changed;
#   D  the crontab already names the runner: STOP, nothing changed;
#   E  the crontab install fails: both files and the link removed again, the crontab as before, restored.ok;
#   F  the installed crontab does not verify: restored, restored.ok;
#   G  every restore fails: RESTORE INCOMPLETE, no restored.ok, the records kept;
#   H  a second invocation during a run: STOP at the installer lock; the run completes;
#   I  the link target is not the reviewed session_boot.py: STOP, nothing changed.
# Run on the box from recorder_v4/production:  bash test_install_union.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="union_windows.py union_windows_hourly.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_union_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records $SB/lib
  for f in $FILES; do cp $HERE/$f $I/; done
  cp $HERE/chunk_mindex.py $Q/                          # installed already (imported)
  cp $HERE/session_boot.py $SB/lib/
  printf '30 1 * * * /x/prune.sh\n*/10 * * * * /x/worker.sh\n' > $SB/crontab.cur
  cp $SB/crontab.cur $SB/crontab.orig
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
if [ "$1" = -l ]; then cat $SB/crontab.cur; exit 0; fi
if [ -e $SB/restore_fails ] && [ -e $SB/home/rv4prod_records/install_union/stopped.txt ]; then exit 1; fi
[ -e $SB/cron_fails ] && { rm -f $SB/cron_fails; exit 1; }
if [ -e $SB/cron_garbles ]; then rm -f $SB/cron_garbles; { cat "$1"; echo "# extra"; } > $SB/crontab.cur; exit 0; fi
if [ -e $SB/pause ]; then touch $SB/paused; while [ -e $SB/pause ]; do sleep 0.1; done; fi
cp "$1" $SB/crontab.cur
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#mkdir -m 700#mkdir#" \
    $HERE/install_union.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_union; }
LINE_RE='^27,57 \* \* \* \* .*/rv4_quality/union_windows_hourly.sh >> .*/rv4_quality/union_windows_hourly.log 2>&1$'
installed() { cmp -s $I/union_windows.py $Q/union_windows.py && cmp -s $I/union_windows_hourly.sh $Q/union_windows_hourly.sh \
  && [ "$(stat -c %a $Q/union_windows.py)" = 644 ] && [ "$(stat -c %a $Q/union_windows_hourly.sh)" = 755 ] \
  && [ "$(readlink $Q/session_boot.py)" = "$SB/lib/session_boot.py" ]; }
none() { [ ! -e $Q/union_windows.py ] && [ ! -e $Q/union_windows_hourly.sh ] && [ ! -L $Q/session_boot.py ]; }
cron_as_before() { cmp -s $SB/crontab.orig $SB/crontab.cur; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, both files and the link, the line once and the earlier lines unchanged" \
  '[ "$rc" = 0 ] && [ -e $(L)/done ] && installed && [ "$(grep -cE "$LINE_RE" $SB/crontab.cur)" = 1 ] && [ "$(head -2 $SB/crontab.cur)" = "$(cat $SB/crontab.orig)" ] && [ "$(wc -l < $SB/crontab.cur)" = 3 ]'
rm -rf $SB

echo "B: not the reviewed file -> STOP, nothing changed"
setup; echo "# x" >> $I/union_windows.py; rc=$(inst)
check "exit 1, unchanged.ok, no file, the crontab as before" '[ "$rc" = 1 ] && [ -e $(L)/unchanged.ok ] && none && cron_as_before'
rm -rf $SB

echo "C: a target file already exists -> STOP, nothing changed"
setup; echo "x" > $Q/union_windows_hourly.sh; rc=$(inst)
check "exit 1, the reason, unchanged.ok, the crontab as before" '[ "$rc" = 1 ] && grep -q "already exists" $(L)/stopped.txt && [ -e $(L)/unchanged.ok ] && cron_as_before'
rm -rf $SB

echo "D: the crontab already names the runner -> STOP, nothing changed"
setup; echo "5 * * * * /y/union_windows_hourly.sh" >> $SB/crontab.cur; cp $SB/crontab.cur $SB/crontab.orig; rc=$(inst)
check "exit 1, the reason, no file, the crontab as before" '[ "$rc" = 1 ] && grep -q "already names" $(L)/stopped.txt && none && cron_as_before'
rm -rf $SB

echo "E: the crontab install fails -> restored"
setup; touch $SB/cron_fails; rc=$(inst)
check "exit 1, restored.ok, no file and no link, the crontab as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && none && cron_as_before'
rm -rf $SB

echo "F: the installed crontab does not verify -> restored"
setup; touch $SB/cron_garbles; rc=$(inst)
check "exit 1, the reason, restored.ok, no file, the crontab as before" '[ "$rc" = 1 ] && grep -q "does not verify" $(L)/stopped.txt && [ -e $(L)/restored.ok ] && none && cron_as_before'
rm -rf $SB

echo "G: every restore fails -> RESTORE INCOMPLETE, the records kept"
setup; touch $SB/cron_garbles $SB/restore_fails; rc=$(inst)
check "exit 1, RESTORE INCOMPLETE, no restored.ok, 3 attempts recorded" '[ "$rc" = 1 ] && grep -q "RESTORE INCOMPLETE" $SB/out.txt && [ ! -e $(L)/restored.ok ] && [ "$(grep -c "^restore attempt" $(L)/stopped.txt)" = 3 ] && [ -e $(L)/crontab.before ]'
rm -rf $SB

echo "H: a second invocation during a run -> STOP at the installer lock; the run completes"
setup; touch $SB/pause
( PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out_a.txt 2>&1; echo $? > $SB/rc_a ) &
k=0; while [ ! -e $SB/paused ] && [ $k -lt 300 ]; do sleep 0.1; k=$((k+1)); done
rc_b=$(inst); rm -f $SB/pause; wait
check "the second exits 1 at the lock; the first completes" '[ "$rc_b" = 1 ] && grep -q "another install_union.sh run holds" $SB/out.txt && [ "$(cat $SB/rc_a)" = 0 ] && installed'
rm -rf $SB

echo "I: the link target is not the reviewed session_boot.py -> STOP, nothing changed"
setup; echo "# x" >> $SB/lib/session_boot.py; rc=$(inst)
check "exit 1, the reason, unchanged.ok, no file, the crontab as before" '[ "$rc" = 1 ] && grep -q "not the reviewed session_boot.py" $(L)/stopped.txt && [ -e $(L)/unchanged.ok ] && none && cron_as_before'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
