#!/bin/bash
# bin_windows.py memory fix (QMS #154): replaces /home/ubuntu/rv4_quality/bin_windows.py (installed at #153r1) with
# the compact-array version, under the runner's own lock ($Q/.bin_windows.lock: no bin_windows run meanwhile).
# Pinned old and new file; backup validated; restore verified.  #154 R1: whenever a change was recorded and neither
# done nor a verified restore (restored.ok) exists -- also when die() had already written stopped.txt and was killed
# before its restore finished -- the parent takes the lock again, restores and verifies, or reports RESTORE
# INCOMPLETE.  The runner, the cron line and the outputs stay.
# The workstation first copies bin_windows.py and this script into /home/ubuntu/rv4_bin_windows_mem_incoming/.
# Run as: bash /home/ubuntu/rv4_bin_windows_mem_incoming/install_bin_windows_mem.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_bin_windows_mem_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_bin_windows_mem
OLD=1f4e42cf3d84e695eb22a65392d5b3f5349691916ce5e51af3d518129f500c50
NEW=2209c84a8f439cd8aeeb5172b440c51c78cded0c9a22fa77f4fcc59b71363386
F=bin_windows.py

restore() {
  if [ -e $L/mutated ]; then
    cp -p $L/$F.before $Q/.$F.restore && mv -f $Q/.$F.restore $Q/$F && [ "$(sha256sum $Q/$F | cut -c1-64)" = $OLD ] || return 1
  fi
  date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old $F is back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then restore && exit 0; exit 1; fi
if [ "${1:-}" = --locked ]; then
  if [ "$(sha256sum $Q/$F | cut -c1-64)" != $OLD ]; then
    echo "STOP: $F changed (re-checked inside the lock); nothing changed" >&2
    echo "$F changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
  fi
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  cp -p $Q/$F $L/$F.tmp && cmp -s $Q/$F $L/$F.tmp && mv $L/$F.tmp $L/$F.before || die "backup of $F"
  echo $F >> $L/mutated || die "record of $F"
  install -m 644 $I/$F $Q/.$F.new && mv -f $Q/.$F.new $Q/$F && [ "$(sha256sum $Q/$F | cut -c1-64)" = $NEW ] \
    || die "installing $F"
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import bin_windows as B; assert hasattr(B.Trades, 'span')" $Q \
    || die "the new $F does not import"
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
[ "$(sha256sum $I/$F | cut -c1-64)" = $NEW ] || stop "$F is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$F || stop "syntax of $F"
[ "$(sha256sum $Q/$F | cut -c1-64)" = $OLD ] || stop "the installed $F is not the expected version"
SELF=$(readlink -f "$0")
flock -w 1800 $Q/.bin_windows.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "$F (compact arrays) installed; records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then   # #154 R1: a change without a verified restore, stopped.txt or not
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  flock -w 1800 $Q/.bin_windows.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1                     # its outcome is recorded: no change, or a verified restore
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
