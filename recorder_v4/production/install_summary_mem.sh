#!/bin/bash
# rv4_summary.py memory fix (QMS #155): replaces /home/ubuntu/rv4_quality/rv4_summary.py (QMS #148) with the version
# that reads hour by hour with slim items, under the label runner's lock ($Q/.eligibility.lock: no eligibility_run.sh
# run, which calls rv4_summary.py, meanwhile).
# Pinned old and new file; backup validated; restore verified.  #154 R1: whenever a change was recorded and neither
# done nor a verified restore (restored.ok) exists -- also when die() had already written stopped.txt and was killed
# before its restore finished -- the parent takes the lock again, restores and verifies, or reports RESTORE
# INCOMPLETE.  eligibility_run.sh, its cron line and the labels stay.
# The workstation first copies rv4_summary.py and this script into /home/ubuntu/rv4_summary_mem_incoming/.
# Run as: bash /home/ubuntu/rv4_summary_mem_incoming/install_summary_mem.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_summary_mem_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_summary_mem
OLD=7b5e59958775784a57ddb53577bdffd9cdec9e21cc29ea10e16672b71f419cf1
NEW=3372e76064c5388d2fc1423ea7f4d9ce202bb12a6539230867d34d2625701f5f
F=rv4_summary.py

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
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import rv4_summary as B; assert hasattr(B, 'SLIM')" $Q \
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
flock -w 1800 $Q/.eligibility.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "$F (hour-by-hour reads) installed; records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then   # #154 R1: a change without a verified restore, stopped.txt or not
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  flock -w 1800 $Q/.eligibility.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1                     # its outcome is recorded: no change, or a verified restore
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
