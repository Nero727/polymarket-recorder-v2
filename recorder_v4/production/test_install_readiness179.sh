#!/bin/bash
# Offline harness for install_readiness179.sh (QMS #179r1) in a sandbox with the REAL flock: paths and pins set by
# sed; python3 and cp stubbed only to kill at a chosen point.  Cases: A success; B a new file does not import;
# C not the reviewed file; D an installed file not the expected version; E a file changes while another process
# holds a lock; F a lock not obtained in time; G the worker killed after its changes; H die() killed inside its
# restore; K --rollback after a success; M --rollback with competitors.  G, H, M: competing lock clients (flock -n
# on the label lock and on the heavy lock, every few ms) must never hold a lock between the installer taking its
# locks and its exit.  Linux (the box): bash test_install_readiness179.sh, beside the four files and the installer.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="union_windows.py rv4_research.py rv4_summary.py segments_unit.py"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: an alternative rv4_research.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_r179_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records
  for f in $FILES; do echo "x = 'old $f'" > $Q/$f; cp $HERE/$f $I/; done
  cp $HERE/chunk_mindex.py $HERE/session_boot.py $Q/ 2>/dev/null || true
  [ -n "${1:-}" ] && cp $1 $I/rv4_research.py
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *classify_reason* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_readiness179.sh > $SB/install.sh
  python3 - $SB/install.sh $I $Q <<'EOF'
import sys, re, hashlib, pathlib
p, inc, q = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
s = p.read_text()
for name, d in (("old", q), ("new", inc)):
    a = s.index(f"{name}() {{ case"); b = s.index("esac; }", a); body = s[a:b]
    for f in ("union_windows.py", "rv4_research.py", "rv4_summary.py", "segments_unit.py"):
        h = hashlib.sha256((d / f).read_bytes()).hexdigest()
        body = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", body)
    s = s[:a] + body + s[b:]
p.write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_readiness179; }
olds() { for f in $FILES; do [ "$(cat $Q/$f)" = "x = 'old $f'" ] || return 1; done; }
news() { for f in $FILES; do cmp -s $I/$f $Q/$f || return 1; done; }
competitors() {                         # producers' lock clients on the label lock and the heavy lock
  ( while [ ! -e $SB/stop_comp ]; do flock -n $Q/.eligibility.lock -c "date +%s%N >> $SB/comp_e"
      flock -n $Q/.heavy.lock -c "date +%s%N >> $SB/comp_h"; sleep 0.005; done ) &
  CP=$!
}
no_gap() {                              # $1: the installer's lock time file; END: after the installer exited
  local a f; a=$(cat $1)
  for f in $SB/comp_e $SB/comp_h; do
    [ -s $f ] && awk -v a=$a -v e=$END '($1 > a && $1 < e) {bad=1} ($1 > e) {late=1} END {exit !(late && !bad)}' $f \
      || return 1
  done
}

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the four new files" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "B: a new file does not import -> all restored"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old files" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "do not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/segments_unit.py; rc=$(inst)
check "exit 1, the old files, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: an installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/union_windows.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a file changes while another process holds the heavy lock -> STOP inside the locks"
setup; ( flock 5; sleep 3 ) 5>>$Q/.heavy.lock &
( sleep 1; echo "x = 'changed'" > $Q/rv4_summary.py ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: a lock is not obtained in time -> STOP"
setup; ( flock 5; sleep 6 ) 5>>$Q/.union_windows.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old files, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the worker is killed after its changes -> restored under the same locks, no competitor in between"
setup; touch $SB/kill_child; competitors; sleep 0.3; rc=$(inst); END=$(date +%s%N); sleep 0.3; touch $SB/stop_comp
wait $CP
check "exit 1, the old files, restored.ok, recovered by the parent" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held a lock between the lock and the exit" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "H: die() is killed inside its restore -> the parent still restores, no competitor in between"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; touch $SB/kill_in_restore; competitors; sleep 0.3; rc=$(inst); END=$(date +%s%N); sleep 0.3
touch $SB/stop_comp; wait $CP; rm -rf $T
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held a lock between the lock and the exit" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "K: --rollback after a success"
setup; rc=$(inst); rc2=$(inst --rollback)
check "installed, then the old files back" '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && [ -e $(L)/rolled_back.ok ] && olds'
rm -rf $SB

echo "M: --rollback with competitors -> no competitor between the lock and the exit"
setup; rc=$(inst); competitors; sleep 0.3; rc2=$(inst --rollback); END=$(date +%s%N); sleep 0.3; touch $SB/stop_comp
wait $CP
check "rolled back" '[ "$rc2" = 0 ] && olds'
check "no competitor held a lock during the rollback" 'no_gap $(L)/rollback_locked_at'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
