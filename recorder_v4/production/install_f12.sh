#!/bin/bash
# F1 + F2 (DESIGN_RESEARCH_READY.md F1, F2; QMS #139r2, #141): installs into /home/ubuntu/rv4_quality
#   ntp_check.py + ntp_hourly.sh     the hourly independent-reference clock consistency measurement (report only),
#   pm_completeness.py               the daily trade-notification completeness report,
#   pm_chain_coverage.py             the day is final only when every hour is enqueued; an early label is superseded,
#   pm_chain_hourly.sh               also runs pm_completeness for the same days and uploads its reports,
# and adds the ubuntu crontab line of ntp_hourly.sh at :03.  No service or recorder change.  Files pinned by sha256;
# every change (each file, then the crontab) is backed up (validated) and recorded first; any failure undoes exactly the
# recorded changes (install_worker pattern).  The chain check's lock is held while its files change.
# The workstation first copies the files into /home/ubuntu/rv4_f12_incoming/.
# Run as: bash /home/ubuntu/rv4_f12_incoming/install_f12.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_f12_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_f12
FILES="ntp_check.py ntp_hourly.sh pm_completeness.py pm_chain_coverage.py pm_chain_hourly.sh"
CRON='3 * * * * /home/ubuntu/rv4_quality/ntp_hourly.sh >> /home/ubuntu/rv4_quality/ntp_hourly.log 2>&1'
pin() { case $1 in
  ntp_check.py) echo 0af904ca365d78efde9dc75fd4aff2374d6042bccfb666572ca4de806e4ba08f;; ntp_hourly.sh) echo f3455d8ba33c6e8eef4feaac90d5e47e3ebc69193159b3eff3713af32b12f187;; pm_completeness.py) echo 29685758ec69e3fca43dd7fa780ec3b5f340ea582c8b3dd3f6e1e01a4d4e2c40;;
  pm_chain_coverage.py) echo 2d2dbf314cd6ecbc8c6e9dc84055a2ffd523cb0c76b8832dc8d3ae5b5c65b554;; pm_chain_hourly.sh) echo 41ef6422dbebeab4504b62692c8c2a58a44befb1e70c200d1d70c2710c67adb1;; esac; }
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
[ -e $Q/pm_chain_check.py ] || die "pm_chain_check.py (approved, unchanged) is missing"
crontab -l > $L/crontab.before || die "reading the crontab"
[ "$(grep -cF ntp_hourly.sh $L/crontab.before)" = 0 ] || die "the crontab already has an ntp_hourly.sh line"
{ cat $L/crontab.before; echo "$CRON"; } > $L/crontab.new \
  && [ "$(grep -cxF "$CRON" $L/crontab.new)" = 1 ] \
  && [ "$(wc -l < $L/crontab.new)" = "$(( $(wc -l < $L/crontab.before) + 1 ))" ] || die "preparing the new crontab"
exec 9> $Q/.pm_chain.lock && flock -w 1800 9 || die "the chain check's lock (a run still active after 30 min)"
for f in $FILES; do
  change $f
  case $f in *.py) install -m 644 $I/$f $Q/$f;; *) install -m 755 $I/$f $Q/$f;; esac || die "installing $f"
done
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import ntp_check, pm_completeness, pm_chain_coverage" $Q \
  || die "the tools do not import"
echo crontab >> $L/mutated || die "record of the crontab"
crontab $L/crontab.new || die "installing the crontab"
[ "$(crontab -l | grep -cxF "$CRON")" = 1 ] || die "the new crontab line is not active"
date -u +%FT%TZ > $L/done
echo "F1 + F2 installed (ntp at :03; completeness with the chain check); records in $L"
