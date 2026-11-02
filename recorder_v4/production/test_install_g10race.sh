#!/bin/bash
# Offline harness for install_g10race.sh (QMS #182r1) in a sandbox with the REAL flock: paths and pins set by sed;
# python3, cp and sha256sum stubbed only to kill at a chosen point.  Cases: A success with the 11-01 latch (moved aside);
# B a latch with other content (left); C no latch; D the new file does not import; E not the reviewed file; F the
# installed file not the expected version; G the file changes while another process holds the heavy lock; H the lock
# not obtained in time; I the worker killed after installing; J die() killed inside its restore; N the worker killed
# after moving the latch; K --rollback after a success; P --rollback with a new latch meanwhile; M --rollback with a
# competitor.  I, J, M: a competing client (flock -n on the heavy lock, every few ms) must never hold it between the
# installer taking it and its exit.  Linux (the box): bash test_install_g10race.sh, beside segments_unit.py and the
# installer.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
F=segments_unit.py
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
LATCH='{"at": 1793572021.7466803, "hour": "2026110114", "reason": "telemetry unavailable: rv4-union-1.scope: invalid memory files (OSError)"}'
setup() {                               # $1: an alternative segments_unit.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_g10race_incoming
  mkdir -p $SB/bin $Q/segments $I $SB/home/rv4prod_records
  echo "x = 'old'" > $Q/$F; cp ${1:-$HERE/$F} $I/$F
  printf '%s' "$LATCH" > $Q/segments/G10_OFF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *"seen gone"* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  cat > $SB/bin/sha256sum <<'EOF'
#!/bin/bash
if [ -e $SB/kill_at_latch ] && [[ "$*" == *G10_OFF.before* ]]; then
  rm -f $SB/kill_at_latch; pkill -9 -f "$SB/install.sh --locked"; exit 1; fi
exec /usr/bin/sha256sum "$@"
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" \
      -e "s#^OLD=.*#OLD=$(sha $Q/$F)#" -e "s#^NEW=.*#NEW=$(sha $I/$F)#" \
      -e "s#^OFF_1101=.*#OFF_1101=$(sha $Q/segments/G10_OFF)#" $HERE/install_g10race.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_g10race; }
old() { [ "$(cat $Q/$F)" = "x = 'old'" ]; }
latch() { [ "$(cat $Q/segments/G10_OFF 2>/dev/null)" = "$LATCH" ]; }
competitor() {
  ( while [ ! -e $SB/stop_comp ]; do flock -n $Q/.heavy.lock -c "date +%s%N >> $SB/comp_h"; sleep 0.005; done ) &
  CP=$!
}
no_gap() {                              # $1: the installer's lock time file; END: after the installer exited
  local a; a=$(cat $1)
  [ -s $SB/comp_h ] && awk -v a=$a -v e=$END '($1 > a && $1 < e) {bad=1} ($1 > e) {late=1} END {exit !(late && !bad)}' \
    $SB/comp_h
}

echo "A: success with the 11-01 latch"
setup; rc=$(inst)
check "exit 0, done, the new file, the latch moved into the records unchanged" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/$F $Q/$F && [ ! -e $Q/segments/G10_OFF ] && [ "$(cat $(L)/G10_OFF.before)" = "$LATCH" ] && grep -q "moved aside" $(L)/g10_off.txt'
rm -rf $SB

echo "B: a latch with other content stays"
setup; echo '{"reason": "MemAvailable 250 MiB below the 300 MiB reserve"}' > $Q/segments/G10_OFF; rc=$(inst)
check "exit 0, the new file, the other latch in place and reported" '[ "$rc" = 0 ] && cmp -s $I/$F $Q/$F && grep -q reserve $Q/segments/G10_OFF && [ ! -e $(L)/G10_OFF.before ] && grep -q "left in place" $(L)/g10_off.txt'
rm -rf $SB

echo "C: no latch"
setup; rm $Q/segments/G10_OFF; rc=$(inst)
check "exit 0, the new file, no latch" '[ "$rc" = 0 ] && cmp -s $I/$F $Q/$F && [ ! -e $Q/segments/G10_OFF ] && grep -q "no G10_OFF" $(L)/g10_off.txt'
rm -rf $SB

echo "D: the new file does not import -> restored, the latch untouched"
T=$(mktemp -d); printf '# seen gone\nraise SystemExit(3)\n' > $T/$F
setup $T/$F; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old file, the latch" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && latch && grep -q "does not import" $(L)/stopped.txt'
rm -rf $SB

echo "E: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/$F; rc=$(inst)
check "exit 1, the old file, the latch, no mutation" '[ "$rc" = 1 ] && old && latch && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: the installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/$F; rc=$(inst)
check "exit 1, no mutation, the latch" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && latch'
rm -rf $SB

echo "G: the file changes while another process holds the heavy lock -> STOP inside the lock"
setup; ( flock 5; sleep 3 ) 5>>$Q/.heavy.lock &
( sleep 1; echo "x = 'changed'" > $Q/$F ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && latch && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "H: the lock is not obtained in time -> STOP"
setup; ( flock 5; sleep 6 ) 5>>$Q/.heavy.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old file, the latch, nothing changed" '[ "$rc" = 1 ] && old && latch && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "I: the worker is killed after installing -> restored under the same lock, no competitor in between"
setup; touch $SB/kill_child; competitor; sleep 0.3; rc=$(inst); END=$(date +%s%N); sleep 0.3; touch $SB/stop_comp
wait $CP
check "exit 1, the old file, the latch, restored.ok, recovered by the parent" '[ "$rc" = 1 ] && old && latch && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held the lock between the lock and the exit" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "J: die() is killed inside its restore -> the parent still restores, no competitor in between"
T=$(mktemp -d); printf '# seen gone\nraise SystemExit(3)\n' > $T/$F
setup $T/$F; touch $SB/kill_in_restore; competitor; sleep 0.3; rc=$(inst); END=$(date +%s%N); sleep 0.3
touch $SB/stop_comp; wait $CP; rm -rf $T
check "exit 1, the old file, the latch, restored.ok" '[ "$rc" = 1 ] && old && latch && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held the lock between the lock and the exit" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "N: the worker is killed after moving the latch -> the file and the latch put back"
setup; touch $SB/kill_at_latch; rc=$(inst)
check "exit 1, the old file, the latch back, restored.ok" '[ "$rc" = 1 ] && old && latch && [ -e $(L)/restored.ok ] && [ ! -e $(L)/done ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "K: --rollback after a success"
setup; rc=$(inst); rc2=$(inst --rollback)
check "installed, then the old file and the latch back" '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && [ -e $(L)/rolled_back.ok ] && old && latch'
rm -rf $SB

echo "P: --rollback with a new latch written meanwhile -> the new latch stays"
setup; rc=$(inst); echo '{"reason": "new"}' > $Q/segments/G10_OFF; rc2=$(inst --rollback)
check "the old file back, the new latch kept, the 11-01 one still in the records" '[ "$rc2" = 0 ] && old && grep -q new $Q/segments/G10_OFF && [ -e $(L)/G10_OFF.before ]'
rm -rf $SB

echo "M: --rollback with a competitor -> none between the lock and the exit"
setup; rc=$(inst); competitor; sleep 0.3; rc2=$(inst --rollback); END=$(date +%s%N); sleep 0.3; touch $SB/stop_comp
wait $CP
check "rolled back" '[ "$rc2" = 0 ] && old && latch'
check "no competitor held the lock during the rollback" 'no_gap $(L)/rollback_locked_at'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
