#!/bin/bash
# QMS #187 (the operator, 2026-11-04: "Restart the test"; the soak declared for T0 1793804400 was aborted before any
# day was checked, soak/aborted/soak_aborted_1793804400.json).  Before the soak is declared again:
#   1. soak_check.py (/usr/local/lib/rv4prod, root, 644): each UTC day judged only inside the declared interval
#      [T0, T0 + 168 h) -- with T0 at 15:00 the first and the last day are partial, and the aborted declaration's day 1
#      would have failed on pre-T0 evidence (the 00:05 identity snapshot before the #186 install; a 13:50 union
#      timeout warning) -- and its day files kept per declaration (soak/checks_<T0>/day_<D>.json; another
#      declaration's file is never touched);
#   2. recorder_v4.service MemoryMax 527M -> 1024M, live and without a restart (systemctl set-property: the cgroup's
#      memory.max now, and a persistent drop-in /etc/systemd/system.control/recorder_v4.service.d/50-MemoryMax.conf;
#      the pattern of apply_recorder_cpuweight.sh, #163r1).  On this t3a.medium (3844 MiB) the main's non-reclaimable
#      memory (anon + kernel + shmem) reached 438 MiB of 527 MiB 2.1 days after its start (2026-11-04 19:20Z).
# Before any change: the main is active; its MainPID, InvocationID, ActiveEnterTimestamp and NRestarts, its MemoryMax
# setting, its live memory.max (both OLD_B), its drop-in paths (no 50-MemoryMax) and its `systemctl cat` text are
# read and recorded; otherwise nothing changes.  Inside the lock, before the first change, it is active again with
# the same identity, setting, live value and `systemctl cat` text (every drop-in path and its content), and no
# 50-MemoryMax drop-in; otherwise nothing changes (187 note).  After: the live
# memory.max and the setting read NEW_B, the drop-in holds MemoryMax=NEW_B, and the main's identity is unchanged.
# The #186 pattern for the file: THIS process holds fd 7 = $Q/.heavy.lock from before the first change until it
# exits; pinned old and new files, the replaced file backed up and verified.  Any failure after the first change, or
# INT/TERM/HUP, restores both: the file, and MemoryMax = OLD_B live (set-property), then the drop-in removed and the
# unit's configuration reloaded (daemon-reload), verified by the live value, the setting, no drop-in, and
# `systemctl cat` equal to the recorded text.  Lowering is refused while the main's non-reclaimable memory is above
# OLD_B - GUARD_B (an OOM-kill risk): the record says so, the limit stays NEW_B, and the exit is 2 (lower it after the
# next planned main restart).  Exit 2 also means any other incomplete restore (see $L).
# --rollback: the same restore for a completed run, under the same lock.
# The workstation first copies soak_check.py and this script into /home/ubuntu/rv4_r187_incoming/.
# Run as root: bash /home/ubuntu/rv4_r187_incoming/install_r187.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_r187_incoming; Q=/home/ubuntu/rv4_quality; RL=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_r187
LOCK_WAIT=${LOCK_WAIT:-3600}
UNIT=recorder_v4.service
OLD_B=552599552; NEW_B=1073741824; GUARD_B=41943040          # 527 MiB, 1024 MiB, 40 MiB
DROPIN=/etc/systemd/system.control/$UNIT.d/50-MemoryMax.conf
FILES="soak_check.py"
dir() { echo $RL; }
own() { echo root; }
old() { case $1 in
  soak_check.py) echo eeaf61cc1d8ad45a5ff7300d727546670154af8f6bddb8a508a588f9e66667d9;;
  esac; }
new() { case $1 in
  soak_check.py) echo 3171480ac3149015c54f81130686aa4bcd7aeb3ff4df04caf7445a907513cbc8;;
  esac; }
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
ident() { systemctl show $UNIT -p MainPID -p InvocationID -p ActiveEnterTimestamp -p NRestarts; }
setting() { systemctl show $UNIT -p MemoryMax --value; }
cgdir() { local cg; cg=$(systemctl show $UNIT -p ControlGroup --value) && [ -n "$cg" ] && echo /sys/fs/cgroup$cg; }
live() { local d; d=$(cgdir) && cat $d/memory.max; }
used() { local d; d=$(cgdir) && awk '$1 == "anon" || $1 == "kernel" || $1 == "shmem" {s += $2; n++}
  END {if (n == 3) print s; else exit 1}' $d/memory.stat; }
unit_as_before() {      # the main as recorded before any change (identity, setting, live value, configuration text)
  [ "$(systemctl is-active $UNIT)" = active ] && [ "$(ident)" = "$(cat $L/ident.before)" ] \
    && [ "$(setting)" = $OLD_B ] && [ "$(live)" = $OLD_B ] && [ ! -e $DROPIN ] \
    && systemctl cat $UNIT 2>/dev/null | cmp -s - $L/cat.before
}

take_lock() {           # fd 7 (see above); an inherited one is re-checked
  { : >&7; } 2>/dev/null || exec 7>>$Q/.heavy.lock || return 1
  flock -w $LOCK_WAIT 7 || return 1
}
mm_restore() {          # 0 restored (or never changed); 1 failed; 2 refused (the main uses too much to lower it)
  [ -e $L/mm_mutated ] || return 0
  [ -e $L/mm_restored.ok ] && return 0
  local u
  if [ "$(live)" != $OLD_B ]; then
    u=$(used) || { echo "the main's memory could not be read: MemoryMax left as it is" >> $L/stopped.txt; return 2; }
    if [ "$u" -gt $((OLD_B - GUARD_B)) ]; then
      echo "the main's non-reclaimable memory is $u B, above $OLD_B - $GUARD_B: lowering MemoryMax now risks an OOM kill; left at $(live) (lower it after the next planned main restart)" >> $L/stopped.txt
      return 2
    fi
  fi
  systemctl set-property $UNIT MemoryMax=$OLD_B || return 1
  rm -f $DROPIN && systemctl daemon-reload || return 1
  [ "$(live)" = $OLD_B ] && [ "$(setting)" = $OLD_B ] && [ ! -e $DROPIN ] || return 1
  systemctl cat $UNIT > $L/cat.restored 2>/dev/null && cmp -s $L/cat.restored $L/cat.before || return 1
  date -u +%FT%TZ > $L/mm_restored.ok
}
restore() {             # 0 both restored; 1 failed; 2 MemoryMax refused or not verified
  local ok=1 f d rc
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      d=$(dir $f)
      cp -p $L/$f.before $d/.$f.restore && mv -f $d/.$f.restore $d/$f && [ "$(sha $d/$f)" = "$(old $f)" ] || ok=0
    done
  fi
  mm_restore; rc=$?
  [ $ok = 1 ] && [ $rc = 0 ] && { date -u +%FT%TZ > $L/restored.ok; return 0; }
  [ $ok = 1 ] && return 2
  return 1
}
die() {
  trap '' INT TERM HUP
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore; local rc=$?
  [ $rc = 0 ] && { echo "the old file and MemoryMax are back; a rerun may follow" >&2; exit 1; }
  echo "RESTORE INCOMPLETE: see $L" >&2; exit 2
}
if [ "${1:-}" = --recover ]; then
  take_lock || { echo "STOP: the lock was not obtained for the recovery; nothing changed" >&2; exit 1; }
  restore; exit $?
fi
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  take_lock || { echo "STOP: the lock was not obtained; nothing changed" >&2; exit 1; }
  date +%s%N > $L/rollback_locked_at
  rm -f $L/restored.ok $L/mm_restored.ok
  restore; rc=$?
  [ $rc = 0 ] && { date -u +%FT%TZ > $L/rolled_back.ok; echo "rolled back: the old file and MemoryMax=$OLD_B"; exit 0; }
  echo "ROLLBACK INCOMPLETE: see $L" >&2; exit 2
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
  if ! unit_as_before; then
    echo "STOP: $UNIT changed (re-checked inside the lock); nothing changed" >&2
    echo "$UNIT changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
  fi
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    d=$(dir $f)
    cp -p $d/$f $L/$f.tmp && cmp -s $d/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    echo $f >> $L/mutated || die "record of $f"
    install -m 644 -o $(own $f) -g $(own $f) $I/$f $d/.$f.new && mv -f $d/.$f.new $d/$f \
      && [ "$(sha $d/$f)" = "$(new $f)" ] || die "installing $f"
  done
  ( cd /tmp && /usr/bin/python3 -I -c "import sys; sys.path.insert(0, sys.argv[1])
import soak_check as C
assert C.SOAK_S == 168 * 3600 and C.span({'t0': 1793804400}, '20261104') == (1793804400, 1793836800)" $RL ) \
    || die "the new file does not import"
  date -u +%FT%TZ > $L/mm_mutated || die "record of the MemoryMax change"
  systemctl set-property $UNIT MemoryMax=$NEW_B || die "set-property MemoryMax=$NEW_B failed"
  [ "$(live)" = $NEW_B ] || die "the live memory.max is not $NEW_B"
  [ "$(setting)" = $NEW_B ] || die "the MemoryMax setting is not $NEW_B"
  grep -qx "MemoryMax=$NEW_B" $DROPIN || die "no drop-in $DROPIN with MemoryMax=$NEW_B"
  [ "$(ident)" = "$(cat $L/ident.before)" ] && [ "$(systemctl is-active $UNIT)" = active ] \
    || die "$UNIT restarted or changed identity"
  { ident; echo "memory.max=$(live)"; echo "MemoryMax=$(setting)"; echo "used_b=$(used)"; } > $L/after.txt \
    && systemctl cat $UNIT > $L/cat.after 2>/dev/null || die "the record after the change"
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
[ "$(systemctl is-active $UNIT)" = active ] || stop "$UNIT is not active"
ident > $L/ident.before && grep -q "^MainPID=[1-9]" $L/ident.before && grep -q "^InvocationID=." $L/ident.before \
  || stop "cannot read $UNIT's identity"
s=$(setting) && v=$(live) && u=$(used) && p=$(systemctl show $UNIT -p DropInPaths --value) \
  || stop "cannot read $UNIT's MemoryMax, memory.max, memory.stat or drop-in paths"
printf 'MemoryMax=%s\nmemory.max=%s\nused_b=%s\nDropInPaths=%s\n' "$s" "$v" "$u" "$p" > $L/before.txt \
  || stop "cannot record $UNIT"
[ "$s" = $OLD_B ] && [ "$v" = $OLD_B ] || stop "$UNIT's MemoryMax is $s (live $v), not $OLD_B"
echo "$p" | tr ' ' '\n' | grep -q "50-MemoryMax" && stop "$UNIT already has a MemoryMax control drop-in"
[ -e $DROPIN ] && stop "$DROPIN exists"
systemctl cat $UNIT > $L/cat.before 2>/dev/null || stop "cannot record $UNIT's configuration"
take_lock || stop "the lock was not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the lock is ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fd 7: a killed worker cannot release it
rc=$?
[ -e $L/done ] && { echo "QMS #187 installed; records in $L"; exit 0; }
if { [ -e $L/mutated ] || [ -e $L/mm_mutated ]; } && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover                        # still under this process's lock
  r=$?
  [ $r = 0 ] && exit 1
  echo "RESTORE INCOMPLETE: see $L" >&2; exit 2
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
