#!/bin/bash
# G10 telemetry race (QMS #182r1, a pre-soak blocker found on real data): replaces segments_unit.py in
# /home/ubuntu/rv4_quality.  A listed scope removed while need() reads its memory files counts as vanished only when its
# cgroup is seen gone within 0.6 s (11-01 22:27: a union scope ending raised OSError and latched G10_OFF); required
# readings and a scope still present stay fail closed.  No recorder, service or schedule change.
# G10_OFF ("fallback C until removed by hand", DESIGN_QUALITY_OPS.md A5): after the new file is in place and imports,
# the 11-01 latch is moved aside into the records (never deleted), and only when it is that latch (pinned sha256);
# a latch with any other content stays and is reported.
# Lock: THIS process opens and holds fd 7 = $Q/.heavy.lock (segments_hourly.sh and rollback_worker.sh run
# segments_unit.py under it) from before the first change until it exits (the #179 pattern); the worker (--locked) and
# the recovery (--recover) inherit it.  Pinned old and new file, the old one backed up and validated; on any failure the
# old file (and the latch) are restored and verified.  --rollback restores both under the same lock; a latch written
# meanwhile stays.
# The workstation first copies segments_unit.py and this script into /home/ubuntu/rv4_g10race_incoming/.
# Run as ubuntu: bash /home/ubuntu/rv4_g10race_incoming/install_g10race.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_g10race_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_g10race
OFF=$Q/segments/G10_OFF
LOCK_WAIT=${LOCK_WAIT:-3600}
F=segments_unit.py
OLD=835aaaecc04b770ba2fe3c0aef179a954d59cfc91d19998533556df86474a339
NEW=cff88e65c034326ecf9566d0ae44880b37e9b15c009ab8b116c8dbe39668df28
OFF_1101=9ad5a7954edaf6c87e3bcc37e3b1d6506dcf7eefebf268760bc76aa9527808b3
sha() { sha256sum "$1" | cut -c1-64; }

take_lock() {           # fd 7 (see above); an inherited one is re-checked
  { : >&7; } 2>/dev/null || exec 7>>$Q/.heavy.lock || return 1
  flock -w $LOCK_WAIT 7 || return 1
}
restore() {
  local ok=1
  if [ -e $L/mutated ]; then
    cp -p $L/$F.before $Q/.$F.restore && mv -f $Q/.$F.restore $Q/$F && [ "$(sha $Q/$F)" = $OLD ] || ok=0
  fi
  if [ -e $L/G10_OFF.before ] && [ ! -e $OFF ]; then                 # the latch back, unless a new one exists
    cp -p $L/G10_OFF.before $OFF.restore && mv -f $OFF.restore $OFF && [ "$(sha $OFF)" = $OFF_1101 ] || ok=0
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old file is back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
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
  restore && { date -u +%FT%TZ > $L/rolled_back.ok; echo "rolled back: the old file (and the 11-01 latch) are back"
    exit 0; }
  echo "ROLLBACK INCOMPLETE: see $L" >&2; exit 1
fi
if [ "${1:-}" = --locked ]; then
  flock -n 7 || { echo "STOP: the worker does not hold the inherited lock" >&2
    echo "the worker did not hold the lock" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
  if [ "$(sha $Q/$F)" != $OLD ]; then
    echo "STOP: $F changed (re-checked inside the lock); nothing changed" >&2
    echo "$F changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
  fi
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  cp -p $Q/$F $L/$F.tmp && cmp -s $Q/$F $L/$F.tmp && mv $L/$F.tmp $L/$F.before || die "backup of $F"
  echo $F >> $L/mutated || die "record of $F"
  install -m 644 $I/$F $Q/.$F.new && mv -f $Q/.$F.new $Q/$F && [ "$(sha $Q/$F)" = $NEW ] || die "installing $F"
  ( cd /tmp && python3 -I -c "import sys, inspect; sys.path.insert(0, sys.argv[1]); import segments_unit as G
assert G.stage_caps(1900) == (300, 500) and 'seen gone' in inspect.getsource(G.Memory.headroom)" $Q ) \
    || die "the new file does not import"
  if [ -e $OFF ]; then
    if [ "$(sha $OFF)" = $OFF_1101 ]; then
      mv $OFF $L/G10_OFF.before && [ ! -e $OFF ] && [ "$(sha $L/G10_OFF.before)" = $OFF_1101 ] \
        || die "moving the 11-01 G10_OFF aside"
      echo "G10_OFF of 11-01 moved aside (kept as $L/G10_OFF.before)" > $L/g10_off.txt
    else
      echo "G10_OFF has other content (sha256 $(sha $OFF)); left in place: $(head -c 300 $OFF)" > $L/g10_off.txt
    fi
  else
    echo "no G10_OFF" > $L/g10_off.txt
  fi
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
[ "$(sha $I/$F)" = $NEW ] || stop "$F is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$F || stop "syntax of $F"
[ "$(sha $Q/$F)" = $OLD ] || stop "the installed $F is not the expected version"
take_lock || stop "the lock was not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the lock is ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fd 7: a killed worker cannot release it
rc=$?
[ -e $L/done ] && { echo "G10 telemetry race fix installed; $(cat $L/g10_off.txt); records in $L"; exit 0; }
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
