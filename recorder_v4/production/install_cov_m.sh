#!/bin/bash
# coverage.py epoch-interval evidence in m (QMS #152; DESIGN_RESEARCH_READY.md H1 step 1, approved design #150r2):
# replaces /home/ubuntu/rv4_quality/coverage.py with the version whose epochs also carry open_m, term_m / term_kind,
# first_env_m / last_env_m and m_missing, every record its m and every error record its detail.  Additive: no field
# of the old output changes.  Coverage files are written once per hour, so only hours run after this install have
# the new fields (earlier hours stay as they are, union-ineligible).
#   - pinned: the new file, and the installed old file (it must be the expected version);
#   - under coverage_hourly.sh's lock (no coverage run meanwhile): the old file is checked again, backed up
#     (validated), replaced atomically and checked by an import; any failure restores the old file under the same lock;
#   - #152 R1: when the locked phase ends after a change without recording an outcome (e.g. killed), the parent takes
#     the lock again and restores and verifies the old file before restored.ok; a failed restore leaves no
#     restored.ok (a rerun then refuses).  "Nothing changed" is recorded only when no change was recorded.
# No recorder, unit, cron or package change.
# The workstation first copies coverage.py and this script into /home/ubuntu/rv4_cov_m_incoming/.
# Run as: bash /home/ubuntu/rv4_cov_m_incoming/install_cov_m.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_cov_m_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_cov_m
OLD=c2c1d6638b8f4c40cb7c2fb9e34c02c76712870153cad6085fe55376e4fc7775
NEW=7f020086e36f37ef24a8c58e599db2522355773f97b46f6407ac568259e60451

restore() {
  if [ -e $L/mutated ]; then
    cp -p $L/coverage.py.before $Q/.coverage.py.restore && mv -f $Q/.coverage.py.restore $Q/coverage.py \
      && [ "$(sha256sum $Q/coverage.py | cut -c1-64)" = $OLD ] || return 1
  fi
  date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old coverage.py is back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}

if [ "${1:-}" = --recover ]; then                              # #152 R1: under the lock again, after a lost outcome
  restore && { echo "the old coverage.py was restored and verified after the locked phase ended without an outcome" >&2
               exit 0; }
  echo "RESTORE INCOMPLETE: the locked phase ended without an outcome and the restore failed; see $L" >&2
  exit 1
fi

if [ "${1:-}" = --locked ]; then
  if [ "$(sha256sum $Q/coverage.py | cut -c1-64)" != $OLD ]; then
    echo "STOP: coverage.py changed (re-checked inside the lock); nothing changed" >&2
    echo "coverage.py changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
  fi
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  cp -p $Q/coverage.py $L/coverage.py.tmp && cmp -s $Q/coverage.py $L/coverage.py.tmp \
    && mv $L/coverage.py.tmp $L/coverage.py.before || die "backup of coverage.py"
  echo coverage.py >> $L/mutated || die "record of coverage.py"
  install -m 644 $I/coverage.py $Q/.coverage.py.new && mv -f $Q/.coverage.py.new $Q/coverage.py \
    && [ "$(sha256sum $Q/coverage.py | cut -c1-64)" = $NEW ] || die "installing coverage.py"
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import coverage as V; assert 'term_kind' in V.__doc__" $Q \
    || die "the new coverage.py does not import"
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
[ "$(sha256sum $I/coverage.py | cut -c1-64)" = $NEW ] || stop "coverage.py is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/coverage.py || stop "syntax of coverage.py"
[ "$(sha256sum $Q/coverage.py | cut -c1-64)" = $OLD ] || stop "the installed coverage.py is not the expected version"
SELF=$(readlink -f "$0")
flock -w 900 $Q/.coverage.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "coverage.py with epoch-interval evidence installed; records in $L"; exit 0; }
[ -e $L/stopped.txt ] && exit 1                     # the locked phase recorded its outcome (restored.ok only if true)
if [ -e $L/mutated ]; then                          # #152 R1: it ended after a change without an outcome (e.g. killed)
  echo "the locked phase ended without an outcome after a change (exit $rc)" >> $L/stopped.txt
  flock -w 900 $Q/.coverage.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2   # no change recorded
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
