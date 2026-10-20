#!/bin/bash
# Harness for install_unit_g10cpu.sh (QMS #162), derived from test_install_worker_pkgcheck.sh (#160r2-r5), on Linux
# with the real flock and setsid, in a sandbox: the old segments_unit.py is OLD_FILE, the new one is this directory's.
# The installer's verification imports the installed file.  Stubs:
#   install  can pause, write a corrupt copy, or kill the supervisor (this child goes on);
#   cp       can kill the locked phase inside a restore, fail every restore copy, or fail the backup;
#   sha256sum  can kill the locked phase at its verification, after the change;
#   flock    a wrapper: it can fail, or change the installed file while waiting.
# Cases:
#   A  success;
#   B  not the reviewed file;
#   C  the installed file is not the expected version;
#   E  the file changes during the lock wait;
#   F  the lock is not obtained;
#   G  the locked phase is killed after the change;
#   H  die() is killed inside its restore;
#   J  a second invocation during a run;
#   K  the supervisor is killed and the locked phase completes: nothing undone;
#   N  every restore fails: RESTORE INCOMPLETE, a rerun refuses, --rescue restores;
#   Q  the backup fails: STOP, unchanged.ok and no restored.ok (nothing was changed).
# Run on the box:  OLD_FILE=<the old segments_unit.py> bash test_install_unit_g10cpu.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
F=segments_unit.py
: "${OLD_FILE:?set OLD_FILE to the old segments_unit.py}"
REAL_FLOCK=$(command -v flock); REAL_CP=$(command -v cp); REAL_INSTALL=$(command -v install); REAL_SHA=$(command -v sha256sum)
export REAL_FLOCK REAL_CP REAL_INSTALL REAL_SHA
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_unit_g10cpu_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  cp $OLD_FILE $Q/$F; cp $HERE/$F $I/$F
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
if [ "$1" = -w ]; then
  [ -e $SB/no_lock ] && exit 1
  [ -e $SB/change_in_wait ] && echo "# x" >> $SB/home/rv4_quality/segments_unit.py
fi
exec $REAL_FLOCK "$@"
EOF
  cat > $SB/bin/install <<'EOF'
#!/bin/bash
if [[ "$*" == *.segments_unit.py.new* ]]; then
  if [ -e $SB/pause ]; then touch $SB/paused; while [ -e $SB/pause ]; do sleep 0.1; done; fi
  if [ -e $SB/kill_supervisor ]; then kill -9 $(ps -o ppid= -p $PPID | tr -d ' '); sleep 2; fi
  if [ -e $SB/corrupt ]; then out="${@: -1}"; echo "corrupt" > "$out"; exit 0; fi
fi
exec $REAL_INSTALL "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
if [ -e $SB/restore_fails ] && [[ "$*" == *.restore* ]]; then exit 1; fi
if [ -e $SB/backup_fails ] && [[ "$*" == *segments_unit.py.tmp* ]]; then exit 1; fi
exec $REAL_CP "$@"
EOF
  cat > $SB/bin/sha256sum <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [ -e $SB/home/rv4prod_records/install_unit_g10cpu/mutated ]; then
  rm -f $SB/kill_child                                             # the first check after the change: the verification
  p=$PPID; pp=$(ps -o ppid= -p $p | tr -d ' ')                     # a $(...) subshell has the same command line:
  until tr '\0' ' ' < /proc/$pp/cmdline | grep -q -- "--supervise"; do p=$pp; pp=$(ps -o ppid= -p $p | tr -d ' '); done
  kill -9 $p; exit 1                                               # the supervisor's child: the locked phase itself
fi
exec $REAL_SHA "$@"
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -m 700#mkdir#" \
      -e "s#^OLD=[0-9a-f]\{64\}#OLD=$(sha256sum $OLD_FILE | cut -c1-64)#" \
      -e "s#^NEW=[0-9a-f]\{64\}#NEW=$(sha256sum $HERE/$F | cut -c1-64)#" $HERE/install_unit_g10cpu.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_unit_g10cpu; }
old_in() { cmp -s $OLD_FILE $Q/$F; }
new_in() { cmp -s $HERE/$F $Q/$F && [ "$(stat -c %a $Q/$F)" = 644 ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new file (mode 644)" '[ "$rc" = 0 ] && [ -e $(L)/done ] && new_in'
rm -rf $SB

echo "B: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/$F; rc=$(inst)
check "exit 1, the old file, no mutation" '[ "$rc" = 1 ] && old_in && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "C: the installed file is not the expected version -> STOP"
setup; echo "# y" >> $Q/$F; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "not the expected version" $(L)/stopped.txt'
rm -rf $SB

echo "E: the file changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old file, nothing changed" '[ "$rc" = 1 ] && old_in && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the locked phase is killed after the change -> restored by the supervisor under the same lock"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old file, restored.ok" '[ "$rc" = 1 ] && old_in && [ -e $(L)/restored.ok ] && grep -q "restoring under the same lock" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the supervisor restores"
setup; touch $SB/corrupt $SB/kill_in_restore; rc=$(inst)
check "exit 1, the old file, restored.ok" '[ "$rc" = 1 ] && old_in && [ -e $(L)/restored.ok ] && grep -q "does not verify" $(L)/stopped.txt'
rm -rf $SB

echo "J: a second invocation during a run -> it stops at the installer lock; the run completes"
setup; touch $SB/pause
( PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out_a.txt 2>&1; echo $? > $SB/rc_a ) &
while [ ! -e $SB/paused ]; do sleep 0.1; done
rc_b=$(inst); rm -f $SB/pause; wait
check "the second exits 1 at the installer lock; the first completes" '[ "$rc_b" = 1 ] && grep -q "another install_unit_g10cpu.sh run holds" $SB/out.txt && [ "$(cat $SB/rc_a)" = 0 ] && new_in && [ ! -e $(L)/stopped.txt ]'
rm -rf $SB

echo "K: the supervisor is killed, the locked phase completes -> nothing undone"
setup; touch $SB/kill_supervisor; rc=$(inst)
check "exit 0, done, the new file kept" '[ "$rc" = 0 ] && [ -e $(L)/done ] && new_in && grep -q "recovering under the lock again" $(L)/stopped.txt'
rm -rf $SB

echo "N: every restore fails -> RESTORE INCOMPLETE, the records kept, a rerun refuses; --rescue restores"
setup; touch $SB/corrupt $SB/restore_fails; rc=$(inst)
check "exit 1, RESTORE INCOMPLETE, no restored.ok, 9 failed attempts recorded" '[ "$rc" = 1 ] && grep -q "RESTORE INCOMPLETE" $SB/out.txt && [ ! -e $(L)/restored.ok ] && [ -e $(L)/$F.before ] && [ "$(grep -c "^restore attempt" $(L)/stopped.txt)" = 9 ]'
rc2=$(inst)
check "a rerun refuses" '[ "$rc2" = 1 ] && grep -q "is not a restored or unchanged failed run" $SB/out.txt'
rm -f $SB/restore_fails; rc3=$(inst --rescue)
check "--rescue restores and verifies" '[ "$rc3" = 0 ] && grep -q "old segments_unit.py is back" $SB/out.txt && old_in && [ -e $(L)/restored.ok ]'
rm -rf $SB

echo "Q: the backup fails -> STOP; unchanged.ok, no restored.ok (nothing was changed)"
setup; touch $SB/backup_fails; rc=$(inst)
check "exit 1, the old file, unchanged.ok, no restored.ok, no mutation" '[ "$rc" = 1 ] && old_in && [ -e $(L)/unchanged.ok ] && [ ! -e $(L)/restored.ok ] && [ ! -e $(L)/mutated ] && grep -q "nothing was changed" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
