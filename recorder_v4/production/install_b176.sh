#!/bin/bash
# Before the soak (QMS #176; DESIGN_RESEARCH_READY.md B1-B3): replaces pm_chain_check.py (an abandoned spool accounted
# for by its verified recovery is the recovered chunk), service_check.py (the research pipeline) and rv4_research.py
# (H3's claim text in the export) in /home/ubuntu/rv4_quality, under the label runner's lock ($Q/.eligibility.lock: the
# summary imports the reader) AND the chain runner's lock ($Q/.pm_chain.lock).  service_check runs from cron with no
# lock; its replacement is one rename.  Pinned old and new files; backups validated; restore verified (the pattern of
# the format-4 installer and install_labels_p3.sh, QMS #154 R1, #158, #175r2).
# The workstation first copies the three files and this script into /home/ubuntu/rv4_b176_incoming/.
# Run as: bash /home/ubuntu/rv4_b176_incoming/install_b176.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_b176_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_b176
FILES="pm_chain_check.py service_check.py rv4_research.py"
old() { case $1 in
  pm_chain_check.py) echo 1142f19232daa704276ada57a0827cc2e7401237634e6088b5c76fcd83df0550;;
  service_check.py) echo 4f2f917efaeb22197a5be2f81c27527d22d8ead5d144490bc698ad7d1641c43d;;
  rv4_research.py) echo 17caaf59610a4cc01cb9e77461f0fe47c06eeccd7b9fc26d2ad991a77f2ef0c3;;
  esac; }
new() { case $1 in
  pm_chain_check.py) echo d38b2bf6c9d832ca414203f58bc7c1f55eafb767986de572a07da721c61cbdfb;;
  service_check.py) echo b5181d1cbf3e64ee47274a52295cd39004f57cc5b08aca66526c57586933d635;;
  rv4_research.py) echo 292772de7df5f9d2620bc8c55b8100468b7ba908ac7f5ac75c07499d076738d7;;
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
  ( cd /tmp && python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import pm_chain_check as C, service_check as S, rv4_research as R
assert callable(C.recovered_spool) and callable(S.pipeline) and 'trades_tape_union' in R.CLAIMS" $Q )     || die "the new files do not import"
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
flock -w 1800 $Q/.eligibility.lock flock -w 1800 $Q/.pm_chain.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "B1-B3 installed (pm_chain_check, service_check, rv4_research); records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  flock -w 1800 $Q/.eligibility.lock flock -w 1800 $Q/.pm_chain.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
