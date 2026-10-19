#!/bin/bash
# bin_windows (QMS #153; DESIGN_RESEARCH_READY.md H4 evidence, design approved at #150r1/#150r2): installs
# bin_windows.py and bin_windows_hourly.sh into /home/ubuntu/rv4_quality and adds one ubuntu crontab line (:32 hourly).
# New files only: no existing tool, unit, recorder or package changes.  Files pinned by sha256.
#   - checks first (nothing changes): the pins, syntax, that neither file nor a crontab line exists yet;
#   - then: each file installed atomically (recorded first), the crontab line added last (recorded first);
#   - any failure undoes exactly the recorded changes; restored.ok only after the undo verified (the corrected parent
#     pattern of QMS #152 R1: a lost outcome after a recorded change is undone again and verified, never "nothing
#     changed").  No lock is needed: no running job uses these files before the crontab line exists.
# The workstation first copies the files into /home/ubuntu/rv4_bin_windows_incoming/.
# Run as: bash /home/ubuntu/rv4_bin_windows_incoming/install_bin_windows.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_bin_windows_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_bin_windows
CRON='32 * * * * /home/ubuntu/rv4_quality/bin_windows_hourly.sh >> /home/ubuntu/rv4_quality/bin_windows_hourly.log 2>&1'
FILES="bin_windows.py bin_windows_hourly.sh"
pin() { case $1 in
  bin_windows.py) echo 2209c84a8f439cd8aeeb5172b440c51c78cded0c9a22fa77f4fcc59b71363386;;
  bin_windows_hourly.sh) echo d0501741c2f19ca59ce5e419d02b6511e6b35e4ab1eebbd6c2e5b325d303d1c9;;
  esac; }

restore() {                                    # undo the recorded changes, verified; restored.ok only when all held
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      case $n in
        crontab) { crontab -l | cmp -s - $L/crontab.before || crontab $L/crontab.before; } \
                   && crontab -l | cmp -s - $L/crontab.before || ok=0;;      # rewritten only if it differs; verified
        *) [ ! -e $Q/$n ] || mv $Q/$n $L/$n.added_by_run || ok=0;;
      esac
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the recorded changes were undone; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}

if [ "${1:-}" = --apply ]; then
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    echo $f >> $L/mutated || die "record of $f"
    case $f in *.py) m=644;; *) m=755;; esac
    install -m $m $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f && cmp -s $I/$f $Q/$f || die "installing $f"
  done
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import bin_windows" $Q && bash -n $Q/bin_windows_hourly.sh \
    || die "the new files do not import or parse"
  echo crontab >> $L/mutated || die "record of the crontab"
  crontab $L/crontab.new && [ "$(crontab -l | grep -cxF "$CRON")" = 1 ] || die "installing the crontab line"
  date -u +%FT%TZ > $L/done
  exit 0
fi
if [ "${1:-}" = --recover ]; then
  restore && exit 0
  exit 1
fi

ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
for f in $FILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || stop "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || stop "syntax of $f"
  [ ! -e $Q/$f ] || stop "$Q/$f exists already"
done
crontab -l > $L/crontab.before || stop "reading the crontab"
[ "$(grep -cF bin_windows_hourly.sh $L/crontab.before)" = 0 ] || stop "the crontab already has a bin_windows line"
{ cat $L/crontab.before; echo "$CRON"; } > $L/crontab.new \
  && [ "$(wc -l < $L/crontab.new)" = "$(( $(wc -l < $L/crontab.before) + 1 ))" ] || stop "preparing the new crontab"
SELF=$(readlink -f "$0")
bash "$SELF" --apply
rc=$?
[ -e $L/done ] && { echo "bin_windows installed (hourly at :32); records in $L"; exit 0; }
[ -e $L/stopped.txt ] && exit 1                     # the apply phase recorded its outcome
if [ -e $L/mutated ]; then                          # a change was recorded but no outcome (e.g. killed): undo, verified
  echo "the apply phase ended without an outcome after a change (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
fi
echo "STOP: the apply phase changed nothing (exit $rc)" >&2
echo "apply phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
