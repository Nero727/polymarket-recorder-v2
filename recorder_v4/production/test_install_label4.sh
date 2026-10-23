#!/bin/bash
# Offline harness for install_label4.sh (QMS #175) in a sandbox (paths and pins set by sed): success; a new file does
# not import (all three restored); not the reviewed file; an installed file not the expected version; a file changes
# during the lock wait; the lock not obtained; the locked phase killed after a change; die() killed inside its restore.
# Stubs: flock (can fail, or change a file while waiting), python3 (can kill the locked phase at its import check), cp
# (can kill it inside the restore).  Run from recorder_v4/production:  bash test_install_labels_p3.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="eligibility.py rv4_research.py rv4_summary.py union_windows.py"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: an alternative rv4_research.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_label4_incoming
  mkdir -p $SB/bin $Q/bin_windows $I $SB/home/rv4prod_records
  cp $HERE/session_boot.py $HERE/chunk_mindex.py $Q/
  for f in $FILES; do echo "x = 'old $f'" > $Q/$f; cp $HERE/$f $I/; done
  [ -n "${1:-}" ] && cp $1 $I/rv4_research.py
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
if [ -e $SB/kill_child ] && [[ "$*" == *trades_tape_union* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  chmod +x $SB/bin/*
  local s=(-e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#")
  for f in $FILES; do
    s+=(-e "s#^  $f) echo [0-9a-f]\{64\};;#  $f) echo $(sha $Q/$f);;#")                 # old(): the sandbox's old file
    s+=(-e "s#^  $f) echo [A-Z_]*PIN;;#  $f) echo $(sha $I/$f);;#")                     # new(): before pinning
  done
  sed "${s[@]}" $HERE/install_label4.sh > $SB/install.sh
  python3 - $SB/install.sh $I <<'EOF'
import sys, re, hashlib, pathlib
p, inc = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
s = p.read_text()
new = s[s.index("new() { case"):s.index("esac; }", s.index("new() { case"))]
for f in ("eligibility.py", "rv4_research.py", "rv4_summary.py", "union_windows.py"):
    h = hashlib.sha256((inc / f).read_bytes()).hexdigest()
    new2 = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", new)
    s = s.replace(new, new2); new = new2
p.write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_label4; }
olds() { for f in $FILES; do [ "$(cat $Q/$f)" = "x = 'old $f'" ] || return 1; done; }
news() { for f in $FILES; do cmp -s $I/$f $Q/$f || return 1; done; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, all four new files" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "B: a new file does not import -> all four restored"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old files" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "do not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/eligibility.py; rc=$(inst)
check "exit 1, the old files, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: an installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/rv4_research.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a file changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old files, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the locked phase is killed after the changes -> restored and verified by the parent"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the parent still restores and verifies"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; touch $SB/kill_in_restore; rc=$(inst); rm -rf $T
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
