#!/bin/bash
# Offline harness for install_disk178.sh (QMS #178r1) in a sandbox, with the REAL flock (#178r1-2): paths and pins set
# by sed; sudo and root ownership stripped; crontab stubbed (reads all input first, like crontab); python3 and cp
# stubbed only to kill at a chosen point.  Cases:
#   A success;  B a new file does not import (every change undone);  C not the reviewed file;  D an installed file not
#   the expected version;  E a file changes while another process holds the lock;  F the lock not obtained in time;
#   G the worker killed after its changes, a competing lock client spinning;  H die() killed inside its restore, the
#   same competitor;  I a new file exists already;  J the crontab write fails;  K --rollback after the new producer
#   published a .gz-only label (before any bulk conversion);  L --rollback refused for lack of space (the new code
#   stays);  M --rollback with a competing lock client;  N --recover after a lost lock and a .gz-only label;
#   O --rollback with a crontab read failing, read partially, or its read-back failing (#178r2-2).
# G/H/M: the competitor (flock -n on the label lock, every few ms) must never hold the lock between the installer
# taking it and its exit.  Linux (the box): bash test_install_disk178.sh, beside the seven files and the installer.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="eligibility.py rv4_research.py eligibility_run.sh"
ADDED="convert_labels.py prune_rpc.py prune_rpc.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: an alternative rv4_research.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_disk178_incoming
  mkdir -p $SB/bin $Q/labels $I $SB/home/rv4prod_records $SB/rl $SB/cron.d
  for f in $FILES; do echo "x = 'old $f'" > $Q/$f; cp $HERE/$f $I/; done
  for f in $ADDED legacy_prune.py; do cp $HERE/$f $I/; done
  [ -n "${1:-}" ] && cp $1 $I/rv4_research.py
  printf '30 1 * * * /home/ubuntu/.config/gdrive/prune_csv.sh\n35 0 * * * /home/ubuntu/.config/gdrive/sync_rv4raw.sh\n*/10 * * * * /home/ubuntu/rv4_quality/eligibility_run.sh\n' > $SB/crontab
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *write_label* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
case "${1:-}" in
  -l) n=$(( $(cat $SB/cron_n 2>/dev/null || echo 0) + 1 )); echo $n > $SB/cron_n
      if [ -e $SB/cron_fail ] && grep -qx $n $SB/cron_fail; then         # a chosen read fails (#178r2-2)
        [ -e $SB/cron_partial ] && head -1 $SB/crontab; echo "read error" >&2; exit 1; fi
      [ -e $SB/crontab ] && cat $SB/crontab || { echo "no crontab" >&2; exit 1; };;
  -) [ -e $SB/crontab_fail ] && { rm -f $SB/crontab_fail; exit 1; }; t=$(mktemp); cat > $t; mv $t $SB/crontab;;
  *) cat "$1" > $SB/crontab;;
esac
EOF
  chmod +x $SB/bin/*
  local s=(-e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" -e "s#sudo -n ##g"
           -e "s#-o root -g root ##g" -e "s#RL=/usr/local/lib/rv4prod#RL=$SB/rl#" -e "s#CD=/etc/cron.d/#CD=$SB/cron.d/#")
  sed "${s[@]}" $HERE/install_disk178.sh > $SB/install.sh
  python3 - $SB/install.sh $I $Q <<'EOF'
import sys, re, hashlib, pathlib
p, inc, q = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
s = p.read_text()
def section(name):
    a = s.index(f"{name}() {{ case"); return s[a:s.index("esac; }", a)]
old, new = section("old"), section("new")
for f in ("eligibility.py", "rv4_research.py", "eligibility_run.sh"):          # old(): the sandbox's old files
    h = hashlib.sha256((q / f).read_bytes()).hexdigest()
    old2 = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", old); s = s.replace(old, old2); old = old2
for f in ("eligibility.py", "rv4_research.py", "eligibility_run.sh", "convert_labels.py", "prune_rpc.py",
          "prune_rpc.sh", "legacy_prune.py"):                                  # new(): the incoming files
    h = hashlib.sha256((inc / f).read_bytes()).hexdigest()
    new2 = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", new); s = s.replace(new, new2); new = new2
p.write_text(s)
EOF
  CRON0=$(cat $SB/crontab)
}
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} RESERVE_GB=${RG:-0} bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_disk178; }
olds() { for f in $FILES; do [ "$(cat $Q/$f)" = "x = 'old $f'" ] || return 1; done
         for f in $ADDED; do [ ! -e $Q/$f ] || return 1; done
         [ ! -e $SB/rl/legacy_prune.py ] && [ ! -e $SB/cron.d/rv4-legacy-prune ] && [ "$(cat $SB/crontab)" = "$CRON0" ]; }
news() { for f in $FILES $ADDED; do cmp -s $I/$f $Q/$f || return 1; done
         cmp -s $I/legacy_prune.py $SB/rl/legacy_prune.py && grep -q legacy_prune.py $SB/cron.d/rv4-legacy-prune \
           && grep -q prune_rpc.sh $SB/crontab && grep -q prune_csv $SB/crontab; }
competitor() {                          # a producer's lock client: flock -n on the label lock, every few ms
  ( while [ ! -e $SB/stop_comp ]; do flock -n $Q/.eligibility.lock -c "date +%s%N >> $SB/comp"; sleep 0.005; done ) &
  CP=$!
}
no_gap() {                              # $1: the file holding the installer's lock time; END: after the installer exited
  local a; a=$(cat $1)
  [ -s $SB/comp ] && awk -v a=$a -v e=$END '($1 > a && $1 < e) {bad=1} ($1 > e) {late=1} END {exit !(late && !bad)}' $SB/comp
}
gz_label() {                            # a label the NEW producer publishes as .gz only
  /usr/bin/python3 -I -c "import sys; from pathlib import Path; sys.path.insert(0, sys.argv[1]); import eligibility as E
E.write_label(Path(sys.argv[1]) / 'labels', '2026110100', 1, {'x': 1})" $Q
}
plain_equal() {
  local g=$Q/labels/eligibility_2026110100_v1.json.gz j=$Q/labels/eligibility_2026110100_v1.json
  [ -f $g ] && [ -f $j ] && [ "$(gzip -dc $g | sha256sum | cut -c1-64)" = "$(sha $j)" ]
}

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, every file, the cron.d file and the crontab line" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "B: a new file does not import -> every change undone"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old state" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "do not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/prune_rpc.py; rc=$(inst)
check "exit 1, the old state, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: an installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/eligibility.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a file changes while another process holds the lock -> STOP inside the lock"
setup; ( flock 7; sleep 3 ) 7>>$Q/.eligibility.lock & H1=$!
( sleep 1; echo "x = 'changed'" > $Q/rv4_research.py ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained in time -> STOP"
setup; ( flock 7; sleep 6 ) 7>>$Q/.eligibility.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old state, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the worker is killed after its changes -> restored under the same locks, no competitor in between"
setup; touch $SB/kill_child; competitor; sleep 0.3; rc=$(inst); END=$(date +%s%N); sleep 0.3; touch $SB/stop_comp; wait $CP
check "exit 1, the old state, restored.ok, recovered by the parent" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "the competitor never held the lock between the lock and the exit" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "H: die() is killed inside its restore -> the parent still restores, no competitor in between"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; touch $SB/kill_in_restore; competitor; sleep 0.3; rc=$(inst); END=$(date +%s%N); sleep 0.3
touch $SB/stop_comp; wait $CP; rm -rf $T
check "exit 1, the old state, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "the competitor never held the lock between the lock and the exit" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "I: a new file exists already -> STOP before any change"
setup; echo "x = 1" > $Q/prune_rpc.py; rc=$(inst)
check "exit 1, no mutation, the existing file untouched" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && [ "$(cat $Q/prune_rpc.py)" = "x = 1" ]'
rm -rf $SB

echo "J: the crontab write fails -> every change undone"
setup; touch $SB/crontab_fail; rc=$(inst)
check "exit 1, the old state, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "crontab line" $(L)/stopped.txt'
rm -rf $SB

echo "K: --rollback after the new producer published a .gz-only label (no bulk conversion yet)"
setup; rc=$(inst); gz_label; echo '{}' > $Q/labels/eligibility_2026110101_v1.json; rc2=$(inst --rollback)
check "installed, then rolled back: the old state, the label materialized and equal" '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && [ -e $(L)/rolled_back.ok ] && olds && plain_equal && [ "$(cat $Q/labels/eligibility_2026110101_v1.json)" = "{}" ]'
rm -rf $SB

echo "L: --rollback without the space to materialize -> REFUSED, the new code stays"
setup; rc=$(inst); gz_label; rc2=$(RG=1000000 inst --rollback)
check "refused: the new code and the .gz label stay, no plain form written" '[ "$rc" = 0 ] && [ "$rc2" = 1 ] && news && [ ! -e $(L)/rolled_back.ok ] && [ ! -e $Q/labels/eligibility_2026110100_v1.json ] && grep -q "RESTORE REFUSED" $(L)/stopped.txt'
rm -rf $SB

echo "M: --rollback with a competing lock client -> no competitor between the lock and the exit"
setup; rc=$(inst); gz_label; competitor; sleep 0.3; rc2=$(inst --rollback); END=$(date +%s%N); sleep 0.3
touch $SB/stop_comp; wait $CP
check "rolled back, materialized" '[ "$rc2" = 0 ] && olds && plain_equal'
check "the competitor never held the lock during the rollback" 'no_gap $(L)/rollback_locked_at'
rm -rf $SB

echo "N: --recover after a lost lock and a .gz-only label -> materialized before the old code returns"
setup; rc=$(inst); rm -f $(L)/done; gz_label; rc2=$(inst --recover)
check "recovered: the old state and the label's plain form" '[ "$rc2" = 0 ] && [ -e $(L)/restored.ok ] && olds && plain_equal'
rm -rf $SB

for mode in read partial verify; do
  echo "O-$mode: --rollback with a crontab read failing ($mode) -> no restored.ok, unrelated jobs kept"
  setup; rc=$(inst); CRON1=$(cat $SB/crontab); echo 0 > $SB/cron_n
  case $mode in read) echo 1 > $SB/cron_fail;; partial) echo 1 > $SB/cron_fail; touch $SB/cron_partial;;
                verify) echo 2 > $SB/cron_fail;; esac
  rc2=$(inst --rollback)
  check "no restored.ok, no rolled_back.ok" '[ "$rc" = 0 ] && [ "$rc2" = 1 ] && [ ! -e $(L)/restored.ok ] && [ ! -e $(L)/rolled_back.ok ]'
  if [ $mode = verify ]; then
    check "every unrelated job kept, only ours removed" '[ "$(cat $SB/crontab)" = "$CRON0" ]'
  else
    check "the crontab unchanged" '[ "$(cat $SB/crontab)" = "$CRON1" ]'
  fi
  rm -rf $SB
done

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
