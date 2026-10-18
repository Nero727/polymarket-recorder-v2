#!/bin/bash
# Operations batch 1 (QMS #148; QMS #147 Q2 b, f, g and the added items "safe aux disk-guard recovery" and "local
# retention margin"):
#   - aux_mem_watch.py (root, /usr/local/lib/rv4prod): its disk-guard recovery is present but OFF (GUARD_RECOVERY =
#     False, QMS #148r1 R1: a guard record cannot prove who stopped the unit); the installer checks that it is off;
#   - service_check.py (new): service drift against a baseline and the local storage margin, hourly at :50 and after
#     every boot (ubuntu crontab), report only; the baseline is written once here from the live state at install;
#   - rv4_summary.py (new) and eligibility_run.sh: the E1 daily label summary;
#   - worker_report.py (new): the worker's daily report with catch-up, 23:30 UTC (ubuntu crontab).
# No recorder unit, limit or service change.  Files pinned by sha256.
# #148 R3: every change AND any rollback run in one locked phase -- `sudo flock AUXLOCK sudo -u ubuntu flock LABEL_LOCK
# bash install_ops_b1.sh --locked` -- so neither the aux watch nor the label runner (the jobs whose files change) can
# run from before the first replacement until the batch is committed or completely rolled back.  The new crontab lines
# (report-only tools) are installed last and removed first; a report already launched by cron is not stopped by a
# rollback (it reads only, and writes only its own output -- a service_check.jsonl line or a worker_report file --
# which is left in place).  A lock that cannot be obtained changes nothing.
# Every change is backed up (validated) and recorded first; a failure undoes exactly the recorded file and crontab
# changes, under the same locks (the excluded jobs could not have acted on the new files meanwhile).
# The workstation first copies the files into /home/ubuntu/rv4_ops_b1_incoming/.
# Run as: bash /home/ubuntu/rv4_ops_b1_incoming/install_ops_b1.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_ops_b1_incoming; Q=/home/ubuntu/rv4_quality; LIB=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_ops_b1; AUXLOCK=/var/lib/rv4_auxwatch/.lock
QFILES="service_check.py rv4_summary.py worker_report.py eligibility_run.sh"
CRON1='50 * * * * /usr/bin/python3 -I /home/ubuntu/rv4_quality/service_check.py >> /home/ubuntu/rv4_quality/service_check.log 2>&1'
CRON2='@reboot sleep 300; /usr/bin/python3 -I /home/ubuntu/rv4_quality/service_check.py >> /home/ubuntu/rv4_quality/service_check.log 2>&1'
CRON3='30 23 * * * /usr/bin/python3 -I /home/ubuntu/rv4_quality/worker_report.py /home/ubuntu/rv4_quality/segments --seals /var/lib/rv4_seal/dev --catchup 20261016 >> /home/ubuntu/rv4_quality/worker_report.log 2>&1'
pin() { case $1 in
  aux_mem_watch.py) echo c96c2564005cfbc62c8b6c74aa5be4523ff389a175bbecf9721a4e663dc0ab87;;
  service_check.py) echo 4f2f917efaeb22197a5be2f81c27527d22d8ead5d144490bc698ad7d1641c43d;;
  rv4_summary.py) echo 7b5e59958775784a57ddb53577bdffd9cdec9e21cc29ea10e16672b71f419cf1;;
  worker_report.py) echo 1a3705d9848a8af6d6ac699102a52c00fdbc789268b5e27a88e7f8ca5072cf9e;;
  eligibility_run.sh) echo ef709ad9725211f9f1333d803985aaadde5393ec97f7a2000d6fc5bfe5fe67b6;;
  esac; }

restore() {                                                   # only in the locked phase
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      case $n in
        crontab) crontab $L/crontab.before || ok=0;;
        baseline) [ ! -e $Q/health/service_baseline.json ] || mv $Q/health/service_baseline.json $L/baseline.added_by_run \
                    || ok=0;;
        aux_mem_watch.py) sudo -n cp -p $L/$n.before $LIB/.$n.restore && sudo -n mv -f $LIB/.$n.restore $LIB/$n || ok=0;;
        *) if [ -e $L/$n.before ]; then cp -p $L/$n.before $Q/.$n.restore && mv -f $Q/.$n.restore $Q/$n || ok=0
           elif [ -e $L/$n.absent ]; then [ ! -e $Q/$n ] || mv $Q/$n $L/$n.added_by_run || ok=0
           else ok=0; fi;;
      esac
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the recorded file and crontab changes were undone under the locks; a rerun may follow" >&2 \
    || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}

if [ "${1:-}" = --locked ]; then
  # ------------------------------------------------------------------ the locked phase (both locks held)
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  sudo -n cp -p $LIB/aux_mem_watch.py $L/aux_mem_watch.py.before \
    && sudo -n cmp -s $LIB/aux_mem_watch.py $L/aux_mem_watch.py.before || die "backup of aux_mem_watch.py"
  echo aux_mem_watch.py >> $L/mutated || die "record of aux_mem_watch.py"
  sudo -n install -m 644 -o root -g root $I/aux_mem_watch.py $LIB/.aux_mem_watch.py.new \
    && sudo -n mv -f $LIB/.aux_mem_watch.py.new $LIB/aux_mem_watch.py && sudo -n cmp -s $I/aux_mem_watch.py $LIB/aux_mem_watch.py \
    || die "installing aux_mem_watch.py"
  for f in $QFILES; do
    if [ -e $Q/$f ]; then cp -p $Q/$f $L/$f.tmp && cmp -s $Q/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    else touch $L/$f.absent || die "record of $f"; fi
    echo $f >> $L/mutated || die "record of $f"
    case $f in *.py) m=644;; *) m=755;; esac
    install -m $m $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f && cmp -s $I/$f $Q/$f || die "installing $f"
  done
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import service_check, rv4_summary, worker_report" $Q \
    || die "the new tools do not import"
  sudo -n python3 -I -c "import ast, sys; t = open(sys.argv[1]).read(); ast.parse(t); assert 'GUARD_RECOVERY = False' in t" \
    $LIB/aux_mem_watch.py || die "the installed watch (or its guard recovery is not off)"
  echo baseline >> $L/mutated || die "record of the baseline"
  python3 -I $Q/service_check.py --baseline > $L/baseline.out 2>&1 || die "writing the baseline: $(tail -1 $L/baseline.out)"
  echo crontab >> $L/mutated || die "record of the crontab"
  crontab $L/crontab.new || die "installing the crontab"
  for c in "$CRON1" "$CRON2" "$CRON3"; do [ "$(crontab -l | grep -cxF "$c")" = 1 ] || die "a new crontab line is not active"; done
  date -u +%FT%TZ > $L/done
  exit 0
fi

# -------------------------------------------------------------------- checks (nothing changes here)
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
for f in aux_mem_watch.py $QFILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || stop "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || stop "syntax of $f"
done
[ -e $L/../install_aux_watch/done ] && [ -e $L/../install_labels_p2/done ] || stop "the aux watch or labels part 2 is not installed"
[ -e $LIB/aux_mem_watch.py ] && [ -e $Q/eligibility_run.sh ] && [ -e $Q/rv4_research.py ] || stop "files of earlier rounds are missing"
[ ! -e $Q/health/service_baseline.json ] || stop "a service baseline exists already (a new one is a reviewed change)"
crontab -l > $L/crontab.before || stop "reading the crontab"
for c in service_check.py worker_report.py; do
  [ "$(grep -cF $c $L/crontab.before)" = 0 ] || stop "the crontab already has a $c line"
done
{ cat $L/crontab.before; echo "$CRON1"; echo "$CRON2"; echo "$CRON3"; } > $L/crontab.new \
  && [ "$(wc -l < $L/crontab.new)" = "$(( $(wc -l < $L/crontab.before) + 3 ))" ] || stop "preparing the new crontab"
SELF=$(readlink -f "$0")
sudo -n flock -w 600 $AUXLOCK sudo -n -u ubuntu flock -w 600 $Q/.eligibility.lock bash "$SELF" --locked
rc=$?
if [ -e $L/done ]; then
  echo "operations batch 1 installed; $(cat $L/baseline.out); records in $L"; exit 0
fi
[ -e $L/stopped.txt ] || { echo "STOP: the locks were not obtained (exit $rc); nothing changed" >&2
                           echo "locks not obtained" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; }
exit 1
