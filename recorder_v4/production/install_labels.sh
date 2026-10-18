#!/bin/bash
# Research labels, part 1 (DESIGN_RESEARCH_READY.md E1-E4; QMS #142): installs eligibility.py (the label producer),
# eligibility_run.sh (every 10 min) and rv4_research.py (the enforced reader, a library) into /home/ubuntu/rv4_quality,
# and adds the ubuntu crontab line of eligibility_run.sh.  No service or recorder change.  Files pinned by sha256; every
# change (each file, then the crontab) is backed up (validated) and recorded first; any failure undoes exactly the
# recorded changes (install_f12 pattern).
# The workstation first copies the files into /home/ubuntu/rv4_labels_incoming/.
# Run as: bash /home/ubuntu/rv4_labels_incoming/install_labels.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_labels_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_labels
FILES="eligibility.py rv4_research.py eligibility_run.sh"
CRON='*/10 * * * * /home/ubuntu/rv4_quality/eligibility_run.sh >> /home/ubuntu/rv4_quality/eligibility_run.log 2>&1'
pin() { case $1 in
  eligibility.py) echo 81d8e53bbb9634f3840c6b56af69f289df4e50d4da01db01c80afe5fac237252;; rv4_research.py) echo 7d8c8655e812b803dbfb9d735ffe7792050f0eeeb46d4e50887b0fdbd223832e;; eligibility_run.sh) echo 2d0a6053d6db9fcf0a4210eb572b2246748da7e89b73b17d69f42ddb7e52a788;; esac; }
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
backup() {
  if [ -e $Q/$1 ]; then cp -p $Q/$1 $L/$1.tmp && cmp -s $Q/$1 $L/$1.tmp && mv $L/$1.tmp $L/$1.before
  else touch $L/$1.absent; fi
}
change() { backup $1 || die "backup of $1"; echo $1 >> $L/mutated || die "record of $1"; }
restore() {
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      if [ $n = crontab ]; then crontab $L/crontab.before || ok=0
      elif [ -e $L/$n.before ]; then cp -p $L/$n.before $Q/$n.restore && mv -f $Q/$n.restore $Q/$n || ok=0
      elif [ -e $L/$n.absent ]; then [ ! -e $Q/$n ] || mv $Q/$n $L/$n.added_by_run || ok=0
      else ok=0; fi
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
done
crontab -l > $L/crontab.before || die "reading the crontab"
[ "$(grep -cF eligibility_run.sh $L/crontab.before)" = 0 ] || die "the crontab already has an eligibility_run.sh line"
{ cat $L/crontab.before; echo "$CRON"; } > $L/crontab.new \
  && [ "$(grep -cxF "$CRON" $L/crontab.new)" = 1 ] \
  && [ "$(wc -l < $L/crontab.new)" = "$(( $(wc -l < $L/crontab.before) + 1 ))" ] || die "preparing the new crontab"
for f in $FILES; do
  change $f
  case $f in *.py) install -m 644 $I/$f $Q/$f;; *) install -m 755 $I/$f $Q/$f;; esac || die "installing $f"
done
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import eligibility, rv4_research" $Q || die "the tools do not import"
echo crontab >> $L/mutated || die "record of the crontab"
crontab $L/crontab.new || die "installing the crontab"
[ "$(crontab -l | grep -cxF "$CRON")" = 1 ] || die "the new crontab line is not active"
date -u +%FT%TZ > $L/done
echo "research labels part 1 installed (every 10 min); records in $L"
