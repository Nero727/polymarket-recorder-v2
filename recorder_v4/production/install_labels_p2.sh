#!/bin/bash
# Research labels, part 2 (DESIGN_RESEARCH_READY.md C4 trades_tape_main; QMS #143r1): installs the new
# eligibility.py, rv4_research.py and eligibility_run.sh over part 1 (install_labels.sh).  No crontab, service or
# recorder change.  Files pinned by sha256; every file is backed up (validated) and recorded before it changes; any
# failure restores exactly the recorded files (install_f12 pattern).  The label lock is held, so no label run is active
# meanwhile (a run that starts then skips).  The labels of part 1 stay; the next runs supersede them in the new format
# (12 hours per run, deadline-first).
# The workstation first copies the files into /home/ubuntu/rv4_labels_p2_incoming/.
# Run as: bash /home/ubuntu/rv4_labels_p2_incoming/install_labels_p2.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_labels_p2_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_labels_p2
FILES="eligibility.py rv4_research.py eligibility_run.sh"
pin() { case $1 in
  eligibility.py) echo d82790d6957b0fe1ddc7dfbd3972300be8b367bcf62faf7e30db0b74ce7b0b03;; rv4_research.py) echo daf39a5362b4023e614078e2521c118d52775fded4c111f9d2b8b232d5d482cd;; eligibility_run.sh) echo f039fa320b2f5cd59848bc863635eb77c879b2fd90f387f5e250772ca1dea558;; esac; }
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
restore() {
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      cp -p $L/$n.before $Q/$n.restore && mv -f $Q/$n.restore $Q/$n || ok=0
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "restored; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
for f in $FILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || die "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || die "syntax of $f"
  [ -e $Q/$f ] || die "$f of part 1 is not installed"
done
[ -e $L/../install_labels/done ] || die "part 1 (install_labels.sh) is not installed"
[ -d $Q/pm_chain ] || die "the chain-check directory is missing"
exec 9> $Q/.eligibility.lock && flock -w 600 9 || die "the label lock (a label run still active after 10 min)"
for f in $FILES; do
  cp -p $Q/$f $L/$f.tmp && cmp -s $Q/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
  echo $f >> $L/mutated || die "record of $f"
  case $f in *.py) install -m 644 $I/$f $Q/$f;; *) install -m 755 $I/$f $Q/$f;; esac && cmp -s $I/$f $Q/$f \
    || die "installing $f"
done
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import eligibility, rv4_research
assert eligibility.USES == ['book_m', 'trades_tape_main']" $Q || die "the tools do not import"
date -u +%FT%TZ > $L/done
echo "research labels part 2 installed; records in $L"
