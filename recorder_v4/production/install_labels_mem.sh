#!/bin/bash
# The label build's memory fix (QMS #161; DESIGN_QUALITY_OPS.md A19): replaces eligibility.py in /home/ubuntu/rv4_quality
# under the label runner's lock ($Q/.eligibility.lock: no eligibility_run.sh run meanwhile).  The label format, rule and
# uses are unchanged, so no existing label is superseded by the install; the blocked hours are then built by the runner
# (at most 12 per run, deadline-first).  Pinned old and new file; backup validated; restore verified.  Whenever a change
# was recorded and neither done nor a verified restore exists -- also after die() wrote stopped.txt -- the parent takes
# the lock again, restores and verifies, or reports RESTORE INCOMPLETE (the corrected parent of QMS #154 R1).
# The workstation first copies eligibility.py and this script into /home/ubuntu/rv4_labels_mem_incoming/.
# Run as: bash /home/ubuntu/rv4_labels_mem_incoming/install_labels_mem.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_labels_mem_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_labels_mem
FILES="eligibility.py"
old() { case $1 in
  eligibility.py) echo c587555c467cce3c7ee189b6c4a465ef35c8b0f10f1da2c0c0efc549fc153ffa;;
  esac; }
new() { case $1 in
  eligibility.py) echo 7dcc2725d798d509dc92685b6cda6ef9d084866d92580d1a1a16858db9d7fc77;;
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
  [ -e $L/restored.ok ] && echo "the old file is back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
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
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import eligibility as E
assert E.LABEL_FORMAT == 3 and 'binance_trades' in E.USES" $Q || die "the new file does not import"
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
SELF=$(readlink -f "$0")
flock -w 1800 $Q/.eligibility.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "the label build's memory fix installed; records in $L"; exit 0; }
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
