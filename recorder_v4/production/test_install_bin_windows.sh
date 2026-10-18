#!/bin/bash
# Offline harness for install_bin_windows.sh (QMS #153) in a sandbox (paths and pins set by sed): success; the new
# module does not import (undone); not the reviewed file; a file exists already; the crontab already has the line;
# the apply phase killed after a change (undone and verified by --recover); the crontab install fails (undone).
# Stubs: crontab (a file), python3 (can kill the apply phase at its import check).
# Run from recorder_v4/production:  bash test_install_bin_windows.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: the bin_windows.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_bin_windows_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  cp ${1:-$HERE/bin_windows.py} $I/bin_windows.py; cp $HERE/bin_windows_hourly.sh $I/
  echo "0 0 * * * /bin/true" > $SB/crontab
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
[ "$1" = -l ] && { cat $SB/crontab; exit 0; }
[ -e $SB/crontab_fails ] && exit 1
cp "$1" $SB/crontab
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_apply ] && [[ "$*" == *"import bin_windows"* ]]; then kill -9 $PPID; exit 1; fi
exec python "$@"
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" \
      -e "s#^  bin_windows.py) echo [0-9a-zA-Z_]*;;#  bin_windows.py) echo $(sha $I/bin_windows.py);;#" \
      -e "s#^  bin_windows_hourly.sh) echo [0-9a-zA-Z_]*;;#  bin_windows_hourly.sh) echo $(sha $I/bin_windows_hourly.sh);;#" \
      $HERE/install_bin_windows.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_bin_windows; }
none() { [ ! -e $Q/bin_windows.py ] && [ ! -e $Q/bin_windows_hourly.sh ] && [ "$(cat $SB/crontab)" = "0 0 * * * /bin/true" ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, both files and one crontab line" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/bin_windows.py $Q/bin_windows.py && cmp -s $I/bin_windows_hourly.sh $Q/bin_windows_hourly.sh && [ "$(grep -c "^32 \* \* \* \* .*bin_windows_hourly.sh" $SB/crontab)" = 1 ] && [ "$(wc -l < $SB/crontab)" = 2 ]'
rm -rf $SB

echo "B: the new module does not import -> undone"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/bin_windows.py
setup $T/bin_windows.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, nothing left" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && none'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/bin_windows_hourly.sh; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && none && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: a file exists already -> STOP"
setup; echo "old" > $Q/bin_windows.py; rc=$(inst)
check "exit 1, the existing file kept, no mutation" '[ "$rc" = 1 ] && [ "$(cat $Q/bin_windows.py)" = old ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: the crontab already has a bin_windows line -> STOP"
setup; echo "32 * * * * x/bin_windows_hourly.sh" >> $SB/crontab; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $Q/bin_windows.py ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: the apply phase is killed after a change -> undone and verified"
setup; touch $SB/kill_apply; rc=$(inst)
check "exit 1, restored.ok, nothing left, the lost outcome recorded" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && none && grep -q "without an outcome" $(L)/stopped.txt'
rm -rf $SB

echo "G: the crontab install fails -> undone"
setup; touch $SB/crontab_fails; rc=$(inst)
check "exit 1, restored.ok, nothing left" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && none'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
