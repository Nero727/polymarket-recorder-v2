#!/bin/bash
# Operations batch 1 (QMS #148; QMS #147 Q2 b, f, g and the missing items "safe aux disk-guard recovery" and "local
# retention margin"):
#   - aux_mem_watch.py (root, /usr/local/lib/rv4prod): also starts an aux unit the disk guard stopped, once 8 GB are free
#     (replaced atomically while holding the watch's own lock);
#   - service_check.py (new): service drift against a baseline and the local storage margin, hourly at :50 and after
#     every boot (ubuntu crontab), report only; the baseline is written once here from the reviewed state;
#   - rv4_summary.py (new) and eligibility_run.sh (replaced under the label lock): the E1 daily label summary;
#   - worker_report.py (new): the worker's daily report, 23:30 UTC (ubuntu crontab).
# No recorder unit, limit or service change.  Files pinned by sha256; every change is backed up (validated) and
# recorded first; any failure undoes exactly the recorded changes (install_labels pattern).
# The workstation first copies the files into /home/ubuntu/rv4_ops_b1_incoming/.
# Run as: bash /home/ubuntu/rv4_ops_b1_incoming/install_ops_b1.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_ops_b1_incoming; Q=/home/ubuntu/rv4_quality; LIB=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_ops_b1; AUXLOCK=/var/lib/rv4_auxwatch/.lock
QFILES="service_check.py rv4_summary.py worker_report.py eligibility_run.sh"
CRON1='50 * * * * /usr/bin/python3 -I /home/ubuntu/rv4_quality/service_check.py >> /home/ubuntu/rv4_quality/service_check.log 2>&1'
CRON2='@reboot sleep 300; /usr/bin/python3 -I /home/ubuntu/rv4_quality/service_check.py >> /home/ubuntu/rv4_quality/service_check.log 2>&1'
CRON3='30 23 * * * /usr/bin/python3 -I /home/ubuntu/rv4_quality/worker_report.py /home/ubuntu/rv4_quality/segments --seals /var/lib/rv4_seal/dev >> /home/ubuntu/rv4_quality/worker_report.log 2>&1'
pin() { case $1 in
  aux_mem_watch.py) echo 4c45fde19b2ab950f500c152fea159e06c0ca10a5b3516199c8e8cfbfd45b5d1;;
  service_check.py) echo 4f2f917efaeb22197a5be2f81c27527d22d8ead5d144490bc698ad7d1641c43d;;
  rv4_summary.py) echo 3584f65537e60a0865e8714a4ab89eee5e037e3288602022d3c90c1faa1a8267;;
  worker_report.py) echo 500a67a54f7aa30fdd67d199ae4f43fb01ecbc4db82975734abb5c40545fb56a;;
  eligibility_run.sh) echo ef709ad9725211f9f1333d803985aaadde5393ec97f7a2000d6fc5bfe5fe67b6;;
  esac; }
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
  [ -e $L/restored.ok ] && echo "restored; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
for f in aux_mem_watch.py $QFILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || die "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || die "syntax of $f"
done
[ -e $L/../install_aux_watch/done ] && [ -e $L/../install_labels_p2/done ] || die "the aux watch or labels part 2 is not installed"
[ -e $LIB/aux_mem_watch.py ] && [ -e $Q/eligibility_run.sh ] || die "the files to be replaced are missing"
[ ! -e $Q/health/service_baseline.json ] || die "a service baseline exists already (a new one is a reviewed change)"
crontab -l > $L/crontab.before || die "reading the crontab"
for c in service_check.py worker_report.py; do
  [ "$(grep -cF $c $L/crontab.before)" = 0 ] || die "the crontab already has a $c line"
done
{ cat $L/crontab.before; echo "$CRON1"; echo "$CRON2"; echo "$CRON3"; } > $L/crontab.new \
  && [ "$(wc -l < $L/crontab.new)" = "$(( $(wc -l < $L/crontab.before) + 3 ))" ] || die "preparing the new crontab"
# 1. the aux watch, under its own lock (no run of the watch meanwhile)
sudo -n flock -w 600 $AUXLOCK true || die "the aux watch's lock (a run still active after 10 min)"
sudo -n cp -p $LIB/aux_mem_watch.py $L/aux_mem_watch.py.before && sudo -n cmp -s $LIB/aux_mem_watch.py $L/aux_mem_watch.py.before \
  || die "backup of aux_mem_watch.py"
echo aux_mem_watch.py >> $L/mutated || die "record of aux_mem_watch.py"
sudo -n flock -w 600 $AUXLOCK sh -c "install -m 644 -o root -g root $I/aux_mem_watch.py $LIB/.aux_mem_watch.py.new \
  && mv -f $LIB/.aux_mem_watch.py.new $LIB/aux_mem_watch.py" && sudo -n cmp -s $I/aux_mem_watch.py $LIB/aux_mem_watch.py \
  || die "installing aux_mem_watch.py"
# 2. the quality files; eligibility_run.sh under the label lock
exec 9> $Q/.eligibility.lock && flock -w 600 9 || die "the label lock (a label run still active after 10 min)"
for f in $QFILES; do
  if [ -e $Q/$f ]; then cp -p $Q/$f $L/$f.tmp && cmp -s $Q/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
  else touch $L/$f.absent || die "record of $f"; fi
  echo $f >> $L/mutated || die "record of $f"
  case $f in *.py) m=644;; *) m=755;; esac
  install -m $m $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f && cmp -s $I/$f $Q/$f || die "installing $f"
done
exec 9>&-
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import service_check, rv4_summary, worker_report" $Q \
  || die "the new tools do not import"
sudo -n python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $LIB/aux_mem_watch.py || die "the installed watch"
# 3. the service baseline, from the reviewed state (QMS #147 Q3)
echo baseline >> $L/mutated || die "record of the baseline"
python3 -I $Q/service_check.py --baseline > $L/baseline.out 2>&1 || die "writing the baseline: $(tail -1 $L/baseline.out)"
# 4. the crontab
echo crontab >> $L/mutated || die "record of the crontab"
crontab $L/crontab.new || die "installing the crontab"
for c in "$CRON1" "$CRON2" "$CRON3"; do [ "$(crontab -l | grep -cxF "$c")" = 1 ] || die "a new crontab line is not active"; done
date -u +%FT%TZ > $L/done
echo "operations batch 1 installed; $(cat $L/baseline.out); records in $L"
