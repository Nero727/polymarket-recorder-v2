#!/bin/bash
# Label format 4 (QMS #175; DESIGN_RESEARCH_READY.md H1-H3, #174): replaces eligibility.py (format 4: trades_tape_union
# and H2's boundary_clock), rv4_research.py (the trades_tape_union reader), rv4_summary.py (its statements) and
# union_windows.py (leg_tape for the reader; one new tool_sha256, so every union result is recomputed once) in
# /home/ubuntu/rv4_quality, under the label runner's lock ($Q/.eligibility.lock) AND the union runner's lock
# ($Q/.union_windows.lock): no label run and no union batch meanwhile (a union batch reads its own file for its
# tool_sha256).  Every existing label (format 3) is then superseded as v(k+1) by the label runner (at most 12 per run).
# Pinned old and new files; backups validated; restore verified.  Whenever a change was recorded and neither done nor a
# verified restore exists -- also after die() wrote stopped.txt -- the parent takes both locks again, restores and
# verifies, or reports RESTORE INCOMPLETE (the pattern of install_labels_p3.sh, QMS #154 R1, #158).
# The workstation first copies the four files and this script into /home/ubuntu/rv4_label4_incoming/.
# Run as: bash /home/ubuntu/rv4_label4_incoming/install_label4.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_label4_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_label4
FILES="eligibility.py rv4_research.py rv4_summary.py union_windows.py"
old() { case $1 in
  eligibility.py) echo 7dcc2725d798d509dc92685b6cda6ef9d084866d92580d1a1a16858db9d7fc77;;
  rv4_research.py) echo 2ada844a9d7b1c449fe7d32153b69cfb18243fb8d4960b2923c0eb7d0135ba62;;
  rv4_summary.py) echo 969cedf00f756d172db8033c4f379fdddcb584c066065f87689b2844fc2e9a62;;
  union_windows.py) echo 880c8272d53690b029968d25a8d4401e380a7ffd83c936838d5ee091fb26cb3f;;
  esac; }
new() { case $1 in
  eligibility.py) echo 8506da9d6af22b087a0420bbed8fc56a88e653fa8012c0b220efb3015806a02f;;
  rv4_research.py) echo 17caaf59610a4cc01cb9e77461f0fe47c06eeccd7b9fc26d2ad991a77f2ef0c3;;
  rv4_summary.py) echo 90e382918b59a0871d6aa576043a4eedee64a4e256e0cd116a05904222047aee;;
  union_windows.py) echo b4b101137687bc6e4b005d39c979d94260b1dcb4cc005f6b30c598f87bfa5536;;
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
  ( cd /tmp && python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import eligibility as E, rv4_research as R, rv4_summary
import union_windows as U
assert 'trades_tape_union' in E.USES and 'trades_tape_union' in R.USES and E.LABEL_FORMAT == 4 and callable(U.leg_tape)" $Q ) \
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
[ -e $Q/session_boot.py ] && [ -f $Q/chunk_mindex.py ] || stop "the union producer's helpers are not installed"
SELF=$(readlink -f "$0")
flock -w 1800 $Q/.eligibility.lock flock -w 1800 $Q/.union_windows.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "label format 4 installed (eligibility, the reader, the summary, union_windows); records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  flock -w 1800 $Q/.eligibility.lock flock -w 1800 $Q/.union_windows.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
