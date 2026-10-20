#!/bin/bash
# Research labels part 3, binance_trades (QMS #158; DESIGN_RESEARCH_READY.md H4): replaces eligibility.py (label format
# 3, USES + binance_trades), rv4_research.py (the binance_trades reader) and rv4_summary.py (the bw root) in
# /home/ubuntu/rv4_quality, under the label runner's lock ($Q/.eligibility.lock: no eligibility_run.sh run meanwhile).
# Every existing label (format 2) is then superseded as v(k+1) by the runner (at most 12 per run, deadline-first).
# Pinned old and new files; backups validated; restore verified.  Whenever a change was recorded and neither done nor a
# verified restore exists -- also after die() wrote stopped.txt -- the parent takes the lock again, restores and
# verifies, or reports RESTORE INCOMPLETE (the corrected parent of QMS #154 R1).
# The workstation first copies the three files and this script into /home/ubuntu/rv4_labels_p3_incoming/.
# Run as: bash /home/ubuntu/rv4_labels_p3_incoming/install_labels_p3.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_labels_p3_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_labels_p3
FILES="eligibility.py rv4_research.py rv4_summary.py"
old() { case $1 in
  eligibility.py) echo d82790d6957b0fe1ddc7dfbd3972300be8b367bcf62faf7e30db0b74ce7b0b03;;
  rv4_research.py) echo daf39a5362b4023e614078e2521c118d52775fded4c111f9d2b8b232d5d482cd;;
  rv4_summary.py) echo 3372e76064c5388d2fc1423ea7f4d9ce202bb12a6539230867d34d2625701f5f;;
  esac; }
new() { case $1 in
  eligibility.py) echo c587555c467cce3c7ee189b6c4a465ef35c8b0f10f1da2c0c0efc549fc153ffa;;
  rv4_research.py) echo 2ada844a9d7b1c449fe7d32153b69cfb18243fb8d4960b2923c0eb7d0135ba62;;
  rv4_summary.py) echo 969cedf00f756d172db8033c4f379fdddcb584c066065f87689b2844fc2e9a62;;
  esac; }

restore() {
  local ok=1 f
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      cp -p $L/$f.before $Q/.$f.restore && mv -f $Q/.$f.restore $Q/$f && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(old $f)" ] \
        || ok=0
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
if [ "${1:-}" = --recover ]; then restore && exit 0; exit 1; fi
if [ "${1:-}" = --locked ]; then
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
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import eligibility as E, rv4_research as R, rv4_summary
assert 'binance_trades' in E.USES and 'binance_trades' in R.USES and E.LABEL_FORMAT == 3" $Q \
    || die "the new files do not import"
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
[ -d $Q/bin_windows ] || stop "the bin_windows evidence directory is missing"
SELF=$(readlink -f "$0")
flock -w 1800 $Q/.eligibility.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "labels part 3 (binance_trades) installed; records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  flock -w 1800 $Q/.eligibility.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
