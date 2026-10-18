#!/bin/bash
# Offline harness for install_cov_m.sh (QMS #152) in a sandbox (paths and pins set by sed): success; the new file does
# not import (restored); not the reviewed file; the installed file not the expected version; the installed file
# changes during the lock wait; the lock not obtained.  Stub: flock (can fail, or change the file while waiting).
# Run from recorder_v4/production:  bash test_install_cov_m.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: the new file to install (default: the real coverage.py)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_cov_m_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  echo "x = 'old coverage'" > $Q/coverage.py
  cp ${1:-$HERE/coverage.py} $I/coverage.py
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
[ -e $SB/no_lock ] && exit 1
[ -e $SB/change_in_wait ] && echo "x = 'changed'" > $SB/home/rv4_quality/coverage.py
[ "$1" = -w ] && shift 2
shift
exec "$@"
EOF
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" -e "s#^OLD=.*#OLD=$(sha $Q/coverage.py)#" \
      -e "s#^NEW=.*#NEW=$(sha $I/coverage.py)#" $HERE/install_cov_m.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_cov_m; }
old() { [ "$(cat $Q/coverage.py)" = "x = 'old coverage'" ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new file installed" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/coverage.py $Q/coverage.py'
rm -rf $SB

echo "B: the new file does not import -> the old file restored"
T=$(mktemp -d); printf '"""no marker"""\nraise SystemExit(3)\n' > $T/coverage.py
setup $T/coverage.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old file back" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && grep -q "does not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; sed -i -e "s#^NEW=.*#NEW=$(printf 0%.0s {1..64})#" $SB/install.sh; rc=$(inst)
check "exit 1, the old file, no mutation" '[ "$rc" = 1 ] && old && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: the installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/coverage.py; rc=$(inst)
check "exit 1, untouched, no mutation" '[ "$rc" = 1 ] && [ "$(cat $Q/coverage.py)" = "x = '"'"'other'"'"'" ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: the installed file changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old file" '[ "$rc" = 1 ] && old && grep -q "not obtained" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
