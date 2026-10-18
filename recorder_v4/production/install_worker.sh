#!/bin/bash
# Validation worker (DESIGN_QUALITY_OPS.md A6; QMS #137): installs segments_unit.py (decision log, bounded post-G10 wait,
# re-checks of inputs, disk, pressure and cutoff, the sweep of aged-out hours), segments_hourly.sh (the worker) and
# restore_test.sh (announces a waiting restore) and rollback_worker.sh (quiesce, then restore the saved runner and
# crontab; QMS #138) into /home/ubuntu/rv4_quality, and changes the ubuntu crontab line of
# segments_hourly.sh from "50 * * * *" to "*/10 * * * *".  No service or recorder change.  Files pinned by sha256; every
# change (each file, then the crontab) is backed up (validated) and recorded first; any failure undoes exactly the
# recorded changes (install_g10 pattern).  The heavy lock is held throughout, so no validation or restore runs meanwhile.
# The workstation first copies the files into /home/ubuntu/rv4_worker_incoming/.
# Run as: bash /home/ubuntu/rv4_worker_incoming/install_worker.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_worker_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_worker
FILES="segments_unit.py segments_hourly.sh restore_test.sh rollback_worker.sh"
OLDCRON='50 * * * * /home/ubuntu/rv4_quality/segments_hourly.sh >> /home/ubuntu/rv4_quality/segments_hourly.log 2>&1'
NEWCRON='*/10 * * * * /home/ubuntu/rv4_quality/segments_hourly.sh >> /home/ubuntu/rv4_quality/segments_hourly.log 2>&1'
pin() { case $1 in
  segments_unit.py) echo 254c674b7410f625b693e6d1e655e854c277d5df2d5ca2f1da7f0c3f29edbbc5;; segments_hourly.sh) echo 6f03d2a550befb64fdf0dcf7fa76d118dcfaa6313a7398a0592e69cf3e4ff287;; restore_test.sh) echo 97824190cfebda7cecb8186736a0818b97e5743e50d36e6702fcafa8b377eefe;;
  rollback_worker.sh) echo 5ee48f39edb69a18feaba04060cbff89d75d45de6134b12f2cce8c3277b84ecd;; esac; }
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
for f in segments.py g10_bound.py; do [ -e $Q/$f ] || die "$f (approved, unchanged) is missing"; done
[ ! -e $Q/.worker_off ] || die "$Q/.worker_off exists (a rollback ran or is running); remove it by hand after a review"
crontab -l > $L/crontab.before || die "reading the crontab"
[ "$(grep -cxF "$OLDCRON" $L/crontab.before)" = 1 ] || die "the crontab has not exactly one expected segments_hourly.sh line"
awk -v o="$OLDCRON" -v n="$NEWCRON" '$0 == o {print n; next} {print}' $L/crontab.before > $L/crontab.new \
  && [ "$(grep -cxF "$NEWCRON" $L/crontab.new)" = 1 ] && [ "$(grep -cF segments_hourly.sh $L/crontab.new)" = 1 ] \
  && [ "$(wc -l < $L/crontab.new)" = "$(wc -l < $L/crontab.before)" ] || die "preparing the new crontab"
exec 9> $Q/.heavy.lock && flock -w 3600 9 || die "the heavy lock (a validation or restore still runs after 1 h)"
for f in $FILES; do
  change $f
  case $f in *.py) install -m 644 $I/$f $Q/$f;; *) install -m 755 $I/$f $Q/$f;; esac || die "installing $f"
done
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import segments_unit" $Q || die "the unit does not import"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import segments_unit as U; print(U.Memory().need(U.G10_CAP_MIB))" $Q \
  > $L/admission_now.txt 2>&1 || die "the memory reading fails: $(head -c 300 $L/admission_now.txt)"
echo crontab >> $L/mutated || die "record of the crontab"
crontab $L/crontab.new || die "installing the crontab"
[ "$(crontab -l | grep -cxF "$NEWCRON")" = 1 ] || die "the new crontab line is not active"
date -u +%FT%TZ > $L/done
echo "validation worker installed (cron every 10 min); admission now: $(cat $L/admission_now.txt); records in $L"
