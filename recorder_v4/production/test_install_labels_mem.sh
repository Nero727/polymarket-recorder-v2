#!/bin/bash
# Offline harness for install_labels_mem.sh (QMS #161) in a sandbox (paths and pins set by sed): success; the new file
# does not import (restored); not the reviewed file; the installed file not the expected version; the file changes
# during the lock wait; the lock not obtained; the locked phase killed after the change; die() killed inside its
# restore.  Stubs: flock (can fail, or change the file while waiting), python3 (can kill the locked phase at its import
# check), cp (can kill it inside the restore).  Run from recorder_v4/production:  bash test_install_labels_mem.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
F=eligibility.py
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: an alternative eligibility.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_labels_mem_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  echo "x = 'old $F'" > $Q/$F; cp $HERE/$F $I/
  [ -n "${1:-}" ] && cp $1 $I/$F
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
[ -e $SB/no_lock ] && exit 1
[ -e $SB/change_in_wait ] && echo "x = 'changed'" > $SB/home/rv4_quality/eligibility.py
[ "$1" = -w ] && shift 2
shift
exec "$@"
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *LABEL_FORMAT* ]]; then kill -9 $PPID; exit 1; fi
exec python "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  chmod +x $SB/bin/*
  local s=(-e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#")
  sed "${s[@]}" $HERE/install_labels_mem.sh > $SB/install.sh
  python - $SB/install.sh $Q/$F $I/$F <<'EOF'
import sys, re, hashlib, pathlib
p, old, new = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
s = p.read_text()
for fn, f in (("old() { case", old), ("new() { case", new)):
    i = s.index(fn); j = s.index("esac; }", i)
    h = hashlib.sha256(f.read_bytes()).hexdigest()
    s = s[:i] + re.sub(r"(  eligibility\.py\) echo )[0-9a-f]{64};;", rf"\g<1>{h};;", s[i:j]) + s[j:]
p.write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_labels_mem; }
olds() { [ "$(cat $Q/$F)" = "x = 'old $F'" ]; }
news() { cmp -s $I/$F $Q/$F; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new file" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "B: the new file does not import -> restored"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/$F
setup $T/$F; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old file" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "does not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/$F; rc=$(inst)
check "exit 1, the old file, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: the installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/$F; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "not the expected version" $(L)/stopped.txt'
rm -rf $SB

echo "E: the file changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old file, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the locked phase is killed after the change -> restored and verified by the parent"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old file, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the parent still restores and verifies"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/$F
setup $T/$F; touch $SB/kill_in_restore; rc=$(inst); rm -rf $T
check "exit 1, the old file, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
