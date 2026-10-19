#!/bin/bash
# Offline harness for install_summary_mem.sh (QMS #155) in a sandbox (paths and pins set by sed): success; the new file does
# not import (restored); not the reviewed file; the installed file not the expected version; the installed file
# changes during the lock wait; the lock not obtained; the locked phase killed after the change (restored), and killed
# with its backup gone (no restored.ok; a rerun refuses).  Stubs: flock (can fail, or change the file while
# waiting), python3 (can kill the locked phase at its import check, after the change).
# Run from recorder_v4/production:  bash test_install_summary_mem.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: the new file to install (default: the real rv4_summary.py)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_summary_mem_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  echo "x = 'old rv4_summary'" > $Q/rv4_summary.py
  cp ${1:-$HERE/rv4_summary.py} $I/rv4_summary.py; cp $HERE/rv4_research.py $Q/   # the module it imports
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
[ -e $SB/no_lock ] && exit 1
[ -e $SB/change_in_wait ] && echo "x = 'changed'" > $SB/home/rv4_quality/rv4_summary.py
[ "$1" = -w ] && shift 2
shift
exec "$@"
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *SLIM* ]]; then      # the locked phase is killed after the change
  [ -e $SB/drop_backup ] && rm -f $SB/home/rv4prod_records/install_summary_mem/rv4_summary.py.before
  kill -9 $PPID; exit 1
fi
exec python "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then  # die() wrote stopped.txt, then dies in its restore
  rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1
fi
exec /usr/bin/cp "$@"
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" -e "s#^OLD=.*#OLD=$(sha $Q/rv4_summary.py)#" \
      -e "s#^NEW=.*#NEW=$(sha $I/rv4_summary.py)#" $HERE/install_summary_mem.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_summary_mem; }
old() { [ "$(cat $Q/rv4_summary.py)" = "x = 'old rv4_summary'" ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new file installed" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/rv4_summary.py $Q/rv4_summary.py'
rm -rf $SB

echo "B: the new file does not import -> the old file restored"
T=$(mktemp -d); printf '"""no marker"""\nraise SystemExit(3)\n' > $T/rv4_summary.py
setup $T/rv4_summary.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old file back" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && grep -q "does not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; sed -i -e "s#^NEW=.*#NEW=$(printf 0%.0s {1..64})#" $SB/install.sh; rc=$(inst)
check "exit 1, the old file, no mutation" '[ "$rc" = 1 ] && old && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: the installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/rv4_summary.py; rc=$(inst)
check "exit 1, untouched, no mutation" '[ "$rc" = 1 ] && [ "$(cat $Q/rv4_summary.py)" = "x = '"'"'other'"'"'" ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: the installed file changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old file, nothing changed" '[ "$rc" = 1 ] && old && grep -q "nothing changed" $SB/out.txt && [ -e $(L)/restored.ok ]'
rm -rf $SB

echo "G: the locked phase is killed after the change -> restored and verified under the lock (#152 R1)"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old file back, restored.ok, the lost outcome recorded" '[ "$rc" = 1 ] && old && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt && ! grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "H: killed after the change and the restore fails -> no restored.ok, a rerun refuses"
setup; touch $SB/kill_child $SB/drop_backup; rc=$(inst)
check "exit 1, no restored.ok, RESTORE INCOMPLETE" '[ "$rc" = 1 ] && [ ! -e $(L)/restored.ok ] && grep -q "RESTORE INCOMPLETE" $SB/out.txt'
rm -f $SB/kill_child; rc=$(inst)
check "the rerun refuses" '[ "$rc" = 1 ] && grep -q "is not a restored failed run" $SB/out.txt'
rm -rf $SB

echo "I: die() wrote stopped.txt and is killed inside its restore -> the parent still restores and verifies (#154 R1)"
T=$(mktemp -d); printf '"""no marker"""\nraise SystemExit(3)\n' > $T/rv4_summary.py
setup $T/rv4_summary.py; touch $SB/kill_in_restore; rc=$(inst); rm -rf $T
check "exit 1, the old file back, restored.ok, recovery recorded" '[ "$rc" = 1 ] && old && [ -e $(L)/restored.ok ] && grep -q "does not import" $(L)/stopped.txt && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
