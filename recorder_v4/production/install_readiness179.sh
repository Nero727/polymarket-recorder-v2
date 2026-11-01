#!/bin/bash
# Research readiness (QMS #179r1, revised at #179r3; DESIGN_READINESS.md F1, F3, F4, B3): replaces union_windows.py
# (F1), rv4_research.py (F3b classifier, F4 chain disclosure, B3), rv4_summary.py (F3b categories) and
# segments_unit.py (F3a: caps by host memory, stage peaks recorded) in /home/ubuntu/rv4_quality.  No recorder, service
# or schedule change.
# Locks: THIS process opens and holds, from before the first change until it exits (the #178r1 pattern):
#   fd 8 = $Q/.eligibility.lock (the label runner and the summary, which import the reader),
#   fd 7 = $Q/.heavy.lock (segments_unit.py and the union producer's process),
#   fd 6 = $Q/.union_windows.lock (the union runner).
# The worker (--locked) and the recovery (--recover) inherit them.  Pinned old and new files, every replaced file
# backed up and validated; on any failure the old files are restored and verified.  A rollback after a successful
# install (--rollback) restores the same backups under the same three locks: union results written meanwhile by the
# new producer stay (the old one recomputes them, a different tool), and the reader of the old code refuses their
# legs until recomputed (fail closed); summaries and decisions with the new fields stay readable.
# The workstation first copies the four files and this script into /home/ubuntu/rv4_r179_incoming/.
# Run as: bash /home/ubuntu/rv4_r179_incoming/install_readiness179.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_r179_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_readiness179
LOCK_WAIT=${LOCK_WAIT:-3600}
FILES="union_windows.py rv4_research.py rv4_summary.py segments_unit.py"
old() { case $1 in
  union_windows.py) echo b4b101137687bc6e4b005d39c979d94260b1dcb4cc005f6b30c598f87bfa5536;;
  rv4_research.py) echo b13eef2d9f0f093e91c7162f9cd1b0f50018f30399398a624c91283f318f7019;;
  rv4_summary.py) echo 90e382918b59a0871d6aa576043a4eedee64a4e256e0cd116a05904222047aee;;
  segments_unit.py) echo b11086c12a0038e8f9c6d34ee918e4bb2c344304062f36e32ccaf7867b9fd73f;;
  esac; }
new() { case $1 in
  union_windows.py) echo a2407f205de2392dce4787abc662790a552a245b4db0c111bc3556f43fa81d86;;
  rv4_research.py) echo 8165316387a2837b2f857e89bf53f8e5f38f086a6e1d02cf6f957c82b0b9388d;;
  rv4_summary.py) echo be31dd8914d685fd0f0344e076585f732de403886c72d811ccd97df00bc7fc06;;
  segments_unit.py) echo 835aaaecc04b770ba2fe3c0aef179a954d59cfc91d19998533556df86474a339;;
  esac; }

take_locks() {          # fds 8, 7, 6 (see above); inherited ones are re-checked
  { : >&8; } 2>/dev/null || exec 8>>$Q/.eligibility.lock || return 1
  flock -w $LOCK_WAIT 8 || return 1
  { : >&7; } 2>/dev/null || exec 7>>$Q/.heavy.lock || return 1
  flock -w $LOCK_WAIT 7 || return 1
  { : >&6; } 2>/dev/null || exec 6>>$Q/.union_windows.lock || return 1
  flock -w $LOCK_WAIT 6 || return 1
}
restore() {
  local ok=1 f
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      cp -p $L/$f.before $Q/.$f.restore && mv -f $Q/.$f.restore $Q/$f \
        && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(old $f)" ] || ok=0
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
  take_locks || { echo "STOP: the locks were not obtained for the recovery; nothing changed" >&2; exit 1; }
  restore && exit 0
  exit 1
fi
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  take_locks || { echo "STOP: the locks were not obtained; nothing changed" >&2; exit 1; }
  date +%s%N > $L/rollback_locked_at
  rm -f $L/restored.ok
  restore && { date -u +%FT%TZ > $L/rolled_back.ok; echo "rolled back: the old files are back"; exit 0; }
  echo "ROLLBACK INCOMPLETE: see $L" >&2; exit 1
fi
if [ "${1:-}" = --locked ]; then
  flock -n 8 && flock -n 7 && flock -n 6 || { echo "STOP: the worker does not hold the inherited locks" >&2
    echo "the worker did not hold the locks" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
  for f in $FILES; do
    if [ "$(sha256sum $Q/$f | cut -c1-64)" != "$(old $f)" ]; then
      echo "STOP: $f changed (re-checked inside the lock); nothing changed" >&2
      echo "$f changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
    fi
  done
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    cp -p $Q/$f $L/$f.tmp && cmp -s $Q/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    echo $f >> $L/mutated || die "record of $f"
    install -m 644 $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(new $f)" ] \
      || die "installing $f"
  done
  ( cd /tmp && python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import union_windows as U, rv4_research as R, rv4_summary, segments_unit as G
assert callable(U.prune) and callable(R.classify_reason) and callable(R.chain_disclosure) and R.CLASSIFICATION_VERSION == 1
assert callable(R.chain_row_problem) and callable(R.reason_classes) and 'use' in R.export.__code__.co_varnames
assert 'binance_trades' in R.CLAIM_SCOPES and G.stage_caps(1900) == (300, 500)" $Q ) || die "the new files do not import"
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
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(new $f)" ] || stop "$f is not the reviewed file"
  python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f || stop "syntax of $f"
  [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(old $f)" ] || stop "the installed $f is not the expected version"
done
take_locks || stop "the locks were not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the locks are ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fds 8, 7, 6: a killed worker cannot release them
rc=$?
[ -e $L/done ] && { echo "QMS #179 F1, F3, F4, B3 installed; records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover                        # still under this process's locks
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
