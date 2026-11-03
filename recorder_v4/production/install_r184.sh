#!/bin/bash
# QMS #183 + #184r1 (the code review #185): replaces
#   segments_unit.py in /home/ubuntu/rv4_quality (ubuntu, 644): the working-set record of every stage launch (#183);
#   soak_check.py and soak_declare.py in /usr/local/lib/rv4prod (root, 644): the per-window F3(a) rule with the
#   bounded planned-restart exemption (#184r1), the working-set and per-scope OOM criteria (#183), the declaration's
#   pinned parameters and the resize condition bound to the record and the host now (#184r1 R4).
# No recorder, service or schedule change.  rz_record.py is not installed: it runs once from the incoming directory.
# Lock: THIS process opens and holds fd 7 = $Q/.heavy.lock (segments_hourly.sh and rollback_worker.sh run
# segments_unit.py under it) from before the first change until it exits (the #179 / install_g10race.sh pattern); the
# worker (--locked) and the recovery (--recover) inherit it.  Pinned old and new files, every replaced file backed up
# and validated; on any failure the old files are restored and verified.  --rollback restores them under the same lock.
# The workstation first copies the three files and this script into /home/ubuntu/rv4_r184_incoming/.
# Run as root: bash /home/ubuntu/rv4_r184_incoming/install_r184.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_r184_incoming; Q=/home/ubuntu/rv4_quality; RL=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_r184
LOCK_WAIT=${LOCK_WAIT:-3600}
FILES="segments_unit.py soak_check.py soak_declare.py"
dir() { case $1 in segments_unit.py) echo $Q;; *) echo $RL;; esac; }
own() { case $1 in segments_unit.py) echo ubuntu;; *) echo root;; esac; }
old() { case $1 in
  segments_unit.py) echo cff88e65c034326ecf9566d0ae44880b37e9b15c009ab8b116c8dbe39668df28;;
  soak_check.py) echo 8cffeb0b78adb2837ba051f88123e8a2376dcd8c826558954288e754e468571a;;
  soak_declare.py) echo 81ebf8960f4c3c946262f41fd4860025a3582002572e8e38427d9ec0d4a3aff8;;
  esac; }
new() { case $1 in
  segments_unit.py) echo a4545b9fe255682801d85d09a9860f2430e37d5712684ebf34ccc537c099065b;;
  soak_check.py) echo 5bced7c11058c2851ed77cb380fd42ed81a9df172c504e2c6559c09eaf53c766;;
  soak_declare.py) echo 885e93f157adb2fbf1e23d512038417053bc114ba0af56b07d27221ff6a6b89f;;
  esac; }
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }

take_lock() {           # fd 7 (see above); an inherited one is re-checked
  { : >&7; } 2>/dev/null || exec 7>>$Q/.heavy.lock || return 1
  flock -w $LOCK_WAIT 7 || return 1
}
restore() {
  local ok=1 f d
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      d=$(dir $f)
      cp -p $L/$f.before $d/.$f.restore && mv -f $d/.$f.restore $d/$f && [ "$(sha $d/$f)" = "$(old $f)" ] || ok=0
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old files are back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then
  take_lock || { echo "STOP: the lock was not obtained for the recovery; nothing changed" >&2; exit 1; }
  restore && exit 0
  exit 1
fi
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  take_lock || { echo "STOP: the lock was not obtained; nothing changed" >&2; exit 1; }
  date +%s%N > $L/rollback_locked_at
  rm -f $L/restored.ok
  restore && { date -u +%FT%TZ > $L/rolled_back.ok; echo "rolled back: the old files are back"; exit 0; }
  echo "ROLLBACK INCOMPLETE: see $L" >&2; exit 1
fi
if [ "${1:-}" = --locked ]; then
  flock -n 7 || { echo "STOP: the worker does not hold the inherited lock" >&2
    echo "the worker did not hold the lock" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
  for f in $FILES; do
    if [ "$(sha $(dir $f)/$f)" != "$(old $f)" ]; then
      echo "STOP: $f changed (re-checked inside the lock); nothing changed" >&2
      echo "$f changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
    fi
  done
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    d=$(dir $f)
    cp -p $d/$f $L/$f.tmp && cmp -s $d/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    echo $f >> $L/mutated || die "record of $f"
    install -m 644 -o $(own $f) -g $(own $f) $I/$f $d/.$f.new && mv -f $d/.$f.new $d/$f \
      && [ "$(sha $d/$f)" = "$(new $f)" ] || die "installing $f"
  done
  ( cd /tmp && /usr/bin/python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[2])
import segments_unit as G, soak_check as C, soak_declare as SD
assert G.WS_METRIC == 'ws_proxy_v1' and callable(G.ws_rec) and callable(C.window_disposition)
assert SD.CRITERIA['f3']['working_set']['metric'] == G.WS_METRIC" $Q $RL ) || die "the new files do not import"
  date -u +%FT%TZ > $L/done
  exit 0
fi
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
for f in $FILES; do
  [ "$(sha $I/$f)" = "$(new $f)" ] || stop "$f is not the reviewed file"
  /usr/bin/python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f || stop "syntax of $f"
  [ "$(sha $(dir $f)/$f)" = "$(old $f)" ] || stop "the installed $f is not the expected version"
done
take_lock || stop "the lock was not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the lock is ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fd 7: a killed worker cannot release it
rc=$?
[ -e $L/done ] && { echo "QMS #183/#184r1 installed; records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover                        # still under this process's lock
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
